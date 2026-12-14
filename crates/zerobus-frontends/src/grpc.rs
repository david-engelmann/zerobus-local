use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use futures::Stream;
use prost_types::Duration as ProstDuration;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;
use zerobus_proto::pb::databricks::zerobus::zerobus_server::Zerobus;
use zerobus_proto::pb::databricks::zerobus::{
    ephemeral_stream_request, ephemeral_stream_response, ingest_record_batch_request,
    ingest_record_request, persistent_stream_request, persistent_stream_response,
    retire_stream_request, CloseStreamSignal, CreateIngestStreamRequest,
    CreateIngestStreamResponse, EphemeralStreamRequest, EphemeralStreamResponse,
    IngestRecordBatchRequest, IngestRecordRequest, IngestRecordResponse, InsertRecordsRequest,
    InsertRecordsResponse, PersistentStreamRequest, PersistentStreamResponse, RecordType,
    ResumeIngestStreamResponse, RetireStreamRequest, RetireStreamResponse,
};
use zerobus_proto::TableIdentifier;
use zerobus_sink::{validate_avro_schema, CommitAck, NewPersistentStream};

use crate::fault::FaultMode;
use crate::metrics::MetricsRegistry;
use crate::pipeline::{IngestPipeline, PipelineError};

const MAX_INSERT_RECORDS_BYTES: usize = 10 * 1024 * 1024;

/// Zerobus gRPC bidirectional streaming server (`databricks.zerobus.Zerobus`).
#[derive(Clone)]
pub struct ZerobusGrpcService {
    pipeline: Arc<IngestPipeline>,
}

impl ZerobusGrpcService {
    pub fn new(pipeline: Arc<IngestPipeline>) -> Self {
        Self { pipeline }
    }
}

struct StreamGuard {
    metrics: Arc<MetricsRegistry>,
}

impl StreamGuard {
    fn enter(metrics: Arc<MetricsRegistry>) -> Self {
        metrics.active_grpc_streams.fetch_add(1, Ordering::Relaxed);
        Self { metrics }
    }
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.metrics
            .active_grpc_streams
            .fetch_sub(1, Ordering::Relaxed);
    }
}

type ResponseStream = Pin<Box<dyn Stream<Item = Result<EphemeralStreamResponse, Status>> + Send>>;
type PersistentResponseStream =
    Pin<Box<dyn Stream<Item = Result<PersistentStreamResponse, Status>> + Send>>;

#[tonic::async_trait]
impl Zerobus for ZerobusGrpcService {
    type EphemeralStreamStream = ResponseStream;
    type PersistentStreamStream = PersistentResponseStream;

    async fn ephemeral_stream(
        &self,
        request: Request<Streaming<EphemeralStreamRequest>>,
    ) -> Result<Response<Self::EphemeralStreamStream>, Status> {
        let bearer = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let header_table = request
            .metadata()
            .get("x-databricks-zerobus-table-name")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);

        if self.pipeline.auth.require_auth() {
            self.pipeline
                .auth
                .authenticate_bearer(bearer.as_deref())
                .map_err(|e| {
                    self.pipeline.metrics.inc_auth_failure();
                    e.to_grpc_status()
                })?;
        }

        if let Some(ref hdr_tbl_name) = header_table {
            let hdr_tbl = TableIdentifier::parse(hdr_tbl_name)
                .map_err(|e| PipelineError::from(e).to_grpc_status())?;
            self.pipeline
                .authorize_ingest(bearer.as_deref(), &hdr_tbl)
                .map_err(|e| e.to_grpc_status())?;
            self.pipeline
                .sink
                .get_table_schema(&hdr_tbl)
                .await
                .map_err(|e| PipelineError::from(e).to_grpc_status())?;
        }

        if self.pipeline.fault.get() == FaultMode::DropStream {
            self.pipeline.metrics.inc_fault_injection();
            return Err(Status::unavailable("stream dropped by fault injector"));
        }

        let mut inbound = request.into_inner();
        let pipeline = Arc::clone(&self.pipeline);
        let guard = StreamGuard::enter(Arc::clone(&pipeline.metrics));

        let (tx, rx) = mpsc::channel::<Result<EphemeralStreamResponse, Status>>(64);
        tokio::spawn(async move {
            let _stream_guard = guard;

            let first = match inbound.next().await {
                Some(Ok(frame)) => frame,
                Some(Err(e)) => {
                    let _ = tx
                        .send(Err(Status::internal(format!("stream read error: {e}"))))
                        .await;
                    return;
                }
                None => {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "stream closed before CreateIngestStreamRequest",
                        )))
                        .await;
                    return;
                }
            };

            let create = match first.payload {
                Some(ephemeral_stream_request::Payload::CreateStream(c)) => c,
                _ => {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "first EphemeralStream frame must be CreateIngestStreamRequest",
                        )))
                        .await;
                    return;
                }
            };

            let table_name_str = match (create.table_name.as_deref(), header_table.as_deref()) {
                (Some(body_tbl), Some(hdr_tbl)) => {
                    if body_tbl != hdr_tbl {
                        let _ = tx
                            .send(Err(Status::invalid_argument(format!(
                                "table name mismatch between metadata '{hdr_tbl}' and CreateIngestStreamRequest '{body_tbl}'"
                            ))))
                            .await;
                        return;
                    }
                    body_tbl
                }
                (Some(body_tbl), None) => body_tbl,
                (None, Some(hdr_tbl)) => hdr_tbl,
                (None, None) => {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "CreateIngestStreamRequest.table_name is required",
                        )))
                        .await;
                    return;
                }
            };

            let table = match TableIdentifier::parse(table_name_str) {
                Ok(t) => t,
                Err(e) => {
                    let _ = tx.send(Err(PipelineError::from(e).to_grpc_status())).await;
                    return;
                }
            };

            if let Err(e) = pipeline.authorize_ingest(bearer.as_deref(), &table) {
                let _ = tx.send(Err(e.to_grpc_status())).await;
                return;
            }

            let record_type = match create.record_type {
                None => RecordType::Proto,
                Some(raw) => match RecordType::try_from(raw) {
                    Ok(rt) => rt,
                    Err(_) => {
                        let _ = tx
                            .send(Err(Status::invalid_argument(format!(
                                "unknown RecordType value {raw}"
                            ))))
                            .await;
                        return;
                    }
                },
            };
            if record_type == RecordType::Unspecified {
                let _ = tx
                    .send(Err(Status::invalid_argument(
                        "CreateIngestStreamRequest.record_type cannot be RECORD_TYPE_UNSPECIFIED",
                    )))
                    .await;
                return;
            }

            if let Err(e) = pipeline.sink.get_table_schema(&table).await {
                let _ = tx.send(Err(PipelineError::from(e).to_grpc_status())).await;
                return;
            }

            if pipeline.fault.get() == FaultMode::DropStream {
                pipeline.metrics.inc_fault_injection();
                let _ = tx
                    .send(Err(Status::unavailable("stream dropped by fault injector")))
                    .await;
                return;
            }

            let avro_schema_json = match record_type {
                RecordType::Avro => {
                    let avro_str = create.avro_schema_json.unwrap_or_default();
                    let table_schema = match pipeline.sink.get_table_schema(&table).await {
                        Ok(s) => s,
                        Err(e) => {
                            let _ = tx.send(Err(PipelineError::from(e).to_grpc_status())).await;
                            return;
                        }
                    };
                    if let Err(e) = validate_avro_schema(&table_schema, &avro_str) {
                        let _ = tx.send(Err(PipelineError::from(e).to_grpc_status())).await;
                        return;
                    }
                    Some(avro_str)
                }
                _ => None,
            };

            let stream_id = Uuid::new_v4().to_string();
            let descriptor_bytes = create.descriptor_proto;

            let create_ack = EphemeralStreamResponse {
                payload: Some(ephemeral_stream_response::Payload::CreateStreamResponse(
                    CreateIngestStreamResponse {
                        stream_id: Some(stream_id),
                    },
                )),
            };
            if tx.send(Ok(create_ack)).await.is_err() {
                return;
            }

            let mut shutdown_rx = pipeline.shutdown_rx.get().cloned();
            let mut close_poll = tokio::time::interval(Duration::from_millis(50));
            close_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                if let FaultMode::CloseStreamMs(ms) = pipeline.fault.get() {
                    pipeline.metrics.inc_fault_injection();
                    let _ = tx.send(Ok(ephemeral_close_signal(ms))).await;
                    return;
                }

                let next_frame = tokio::select! {
                    item = inbound.next() => match item {
                        Some(v) => v,
                        None => return,
                    },
                    _ = async {
                        match shutdown_rx.as_mut() {
                            Some(rx) => { let _ = rx.changed().await; }
                            None => std::future::pending::<()>().await,
                        }
                    } => {
                        let _ = tx.send(Ok(ephemeral_close_signal(0))).await;
                        return;
                    }
                    _ = close_poll.tick() => {
                        if let FaultMode::CloseStreamMs(ms) = pipeline.fault.get() {
                            pipeline.metrics.inc_fault_injection();
                            let _ = tx.send(Ok(ephemeral_close_signal(ms))).await;
                            return;
                        }
                        continue;
                    }
                };

                let frame = match next_frame {
                    Ok(f) => f,
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                        return;
                    }
                };

                if pipeline.fault.get() == FaultMode::DropStream {
                    pipeline.metrics.inc_fault_injection();
                    let _ = tx
                        .send(Err(Status::unavailable(
                            "mid-stream drop injected by fault controller",
                        )))
                        .await;
                    return;
                }

                let ctx = StreamContext {
                    pipeline: &pipeline,
                    bearer: bearer.as_deref(),
                    table: &table,
                    descriptor_bytes: descriptor_bytes.as_deref(),
                    avro_schema_json: avro_schema_json.as_deref(),
                };
                let ack_result = match frame.payload {
                    Some(ephemeral_stream_request::Payload::IngestRecord(req)) => {
                        let client_offset = req.offset_id;
                        ingest_single_record(&ctx, req)
                            .await
                            .map(|ack| client_offset.unwrap_or(ack.durable_offset as i64))
                    }
                    Some(ephemeral_stream_request::Payload::IngestRecordBatch(req)) => {
                        let client_offset = req.offset_id;
                        ingest_batch_records(&ctx, req)
                            .await
                            .map(|ack| client_offset.unwrap_or(ack.durable_offset as i64))
                    }
                    Some(ephemeral_stream_request::Payload::CreateStream(_)) => Err(
                        PipelineError::BadRequest("duplicate CreateIngestStreamRequest".into()),
                    ),
                    None => Err(PipelineError::BadRequest(
                        "empty EphemeralStreamRequest".into(),
                    )),
                };

                match ack_result {
                    Ok(ack_offset) => {
                        let resp = EphemeralStreamResponse {
                            payload: Some(
                                ephemeral_stream_response::Payload::IngestRecordResponse(
                                    IngestRecordResponse {
                                        durability_ack_up_to_offset: Some(ack_offset),
                                    },
                                ),
                            ),
                        };
                        if tx.send(Ok(resp)).await.is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err.to_grpc_status())).await;
                        return;
                    }
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn persistent_stream(
        &self,
        request: Request<Streaming<PersistentStreamRequest>>,
    ) -> Result<Response<Self::PersistentStreamStream>, Status> {
        let bearer = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let header_table = request
            .metadata()
            .get("x-databricks-zerobus-table-name")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);

        if self.pipeline.auth.require_auth() {
            self.pipeline
                .auth
                .authenticate_bearer(bearer.as_deref())
                .map_err(|e| {
                    self.pipeline.metrics.inc_auth_failure();
                    e.to_grpc_status()
                })?;
        }

        if let Some(ref hdr_tbl_name) = header_table {
            let hdr_tbl = TableIdentifier::parse(hdr_tbl_name)
                .map_err(|e| PipelineError::from(e).to_grpc_status())?;
            self.pipeline
                .authorize_ingest(bearer.as_deref(), &hdr_tbl)
                .map_err(|e| e.to_grpc_status())?;
            self.pipeline
                .sink
                .get_table_schema(&hdr_tbl)
                .await
                .map_err(|e| PipelineError::from(e).to_grpc_status())?;
        }

        if self.pipeline.fault.get() == FaultMode::DropStream {
            self.pipeline.metrics.inc_fault_injection();
            return Err(Status::unavailable("stream dropped by fault injector"));
        }

        let mut inbound = request.into_inner();
        let pipeline = Arc::clone(&self.pipeline);
        let guard = StreamGuard::enter(Arc::clone(&pipeline.metrics));

        let (tx, rx) = mpsc::channel::<Result<PersistentStreamResponse, Status>>(64);
        tokio::spawn(async move {
            let _stream_guard = guard;

            let first = match inbound.next().await {
                Some(Ok(frame)) => frame,
                Some(Err(e)) => {
                    let _ = tx
                        .send(Err(Status::internal(format!("stream read error: {e}"))))
                        .await;
                    return;
                }
                None => {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "stream closed before CreatePersistentStreamRequest or ResumeIngestStreamRequest",
                        )))
                        .await;
                    return;
                }
            };

            let (stream_id, table, descriptor_bytes, avro_schema_json, mut last_committed_offset) =
                match first.payload {
                    Some(persistent_stream_request::Payload::CreateStream(wrapper)) => {
                        let create = match wrapper.create_stream {
                            Some(c) => c,
                            None => {
                                let _ = tx
                                    .send(Err(Status::invalid_argument(
                                        "CreatePersistentStreamRequest.create_stream is required",
                                    )))
                                    .await;
                                return;
                            }
                        };
                        let setup = match prepare_stream_creation(
                            &pipeline,
                            bearer.as_deref(),
                            header_table.as_deref(),
                            create,
                        )
                        .await
                        {
                            Ok(s) => s,
                            Err(status) => {
                                let _ = tx.send(Err(status)).await;
                                return;
                            }
                        };

                        let record = match pipeline
                            .streams
                            .create_stream(NewPersistentStream {
                                table_name: setup.table.full_name(),
                                record_type: setup.record_type as i32,
                                descriptor_proto: setup.descriptor_bytes.clone(),
                                avro_schema_json: setup.avro_schema_json.clone(),
                            })
                            .await
                        {
                            Ok(r) => r,
                            Err(e) => {
                                let _ = tx.send(Err(PipelineError::from(e).to_grpc_status())).await;
                                return;
                            }
                        };

                        let ack = PersistentStreamResponse {
                            payload: Some(
                                persistent_stream_response::Payload::CreateStreamResponse(
                                    CreateIngestStreamResponse {
                                        stream_id: Some(record.stream_id.clone()),
                                    },
                                ),
                            ),
                        };
                        if tx.send(Ok(ack)).await.is_err() {
                            return;
                        }
                        (
                            record.stream_id,
                            setup.table,
                            setup.descriptor_bytes,
                            setup.avro_schema_json,
                            record.last_committed_offset,
                        )
                    }
                    Some(persistent_stream_request::Payload::ResumeStream(resume)) => {
                        let stream_id = match resume.identifier {
                            Some(zerobus_proto::pb::databricks::zerobus::resume_ingest_stream_request::Identifier::StreamId(id))
                                if !id.trim().is_empty() =>
                            {
                                id
                            }
                            _ => {
                                let _ = tx
                                    .send(Err(Status::invalid_argument(
                                        "ResumeIngestStreamRequest.stream_id is required",
                                    )))
                                    .await;
                                return;
                            }
                        };
                        let Some(record) = pipeline.streams.get_stream(&stream_id).await else {
                            let _ = tx
                                .send(Err(Status::not_found(format!(
                                    "persistent stream '{stream_id}' not found"
                                ))))
                                .await;
                            return;
                        };
                        if record.retired {
                            let _ = tx
                                .send(Err(Status::failed_precondition(format!(
                                    "persistent stream '{stream_id}' has been retired"
                                ))))
                                .await;
                            return;
                        }
                        let table = match TableIdentifier::parse(&record.table_name) {
                            Ok(t) => t,
                            Err(e) => {
                                let _ = tx.send(Err(PipelineError::from(e).to_grpc_status())).await;
                                return;
                            }
                        };
                        if let Some(ref hdr) = header_table {
                            if hdr != &record.table_name {
                                let _ = tx
                                    .send(Err(Status::invalid_argument(format!(
                                        "stream '{stream_id}' belongs to '{}', not '{hdr}'",
                                        record.table_name
                                    ))))
                                    .await;
                                return;
                            }
                        }
                        if let Err(e) = pipeline.authorize_ingest(bearer.as_deref(), &table) {
                            let _ = tx.send(Err(e.to_grpc_status())).await;
                            return;
                        }
                        if let Some(rt) = resume.record_type {
                            if rt != record.record_type {
                                let _ = tx
                                    .send(Err(Status::invalid_argument(format!(
                                        "ResumeIngestStreamRequest.record_type ({rt}) does not match stream record_type ({})",
                                        record.record_type
                                    ))))
                                    .await;
                                return;
                            }
                        }
                        let table_schema = match pipeline.sink.get_table_schema(&table).await {
                            Ok(s) => s,
                            Err(e) => {
                                let _ = tx.send(Err(PipelineError::from(e).to_grpc_status())).await;
                                return;
                            }
                        };
                        if record.record_type == RecordType::Avro as i32 {
                            let avro_str = record.avro_schema_json.as_deref().unwrap_or_default();
                            if let Err(e) = validate_avro_schema(&table_schema, avro_str) {
                                let _ = tx.send(Err(PipelineError::from(e).to_grpc_status())).await;
                                return;
                            }
                        }
                        let descriptor_bytes = resume.descriptor_proto.or(record.descriptor_proto);
                        let ack = PersistentStreamResponse {
                            payload: Some(
                                persistent_stream_response::Payload::ResumeStreamResponse(
                                    ResumeIngestStreamResponse {
                                        last_committed_offset: record.last_committed_offset,
                                    },
                                ),
                            ),
                        };
                        if tx.send(Ok(ack)).await.is_err() {
                            return;
                        }
                        (
                            stream_id,
                            table,
                            descriptor_bytes,
                            record.avro_schema_json,
                            record.last_committed_offset,
                        )
                    }
                    _ => {
                        let _ = tx
                            .send(Err(Status::invalid_argument(
                                "first PersistentStream frame must be CreatePersistentStreamRequest or ResumeIngestStreamRequest",
                            )))
                            .await;
                        return;
                    }
                };

            let mut shutdown_rx = pipeline.shutdown_rx.get().cloned();
            let mut close_poll = tokio::time::interval(Duration::from_millis(50));
            close_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                if let FaultMode::CloseStreamMs(ms) = pipeline.fault.get() {
                    pipeline.metrics.inc_fault_injection();
                    let _ = tx.send(Ok(persistent_close_signal(ms))).await;
                    return;
                }

                let next_frame = tokio::select! {
                    item = inbound.next() => match item {
                        Some(v) => v,
                        None => return,
                    },
                    _ = async {
                        match shutdown_rx.as_mut() {
                            Some(rx) => { let _ = rx.changed().await; }
                            None => std::future::pending::<()>().await,
                        }
                    } => {
                        let _ = tx.send(Ok(persistent_close_signal(0))).await;
                        return;
                    }
                    _ = close_poll.tick() => {
                        if let FaultMode::CloseStreamMs(ms) = pipeline.fault.get() {
                            pipeline.metrics.inc_fault_injection();
                            let _ = tx.send(Ok(persistent_close_signal(ms))).await;
                            return;
                        }
                        continue;
                    }
                };

                let frame = match next_frame {
                    Ok(f) => f,
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                        return;
                    }
                };

                if pipeline.fault.get() == FaultMode::DropStream {
                    pipeline.metrics.inc_fault_injection();
                    let _ = tx
                        .send(Err(Status::unavailable(
                            "mid-stream drop injected by fault controller",
                        )))
                        .await;
                    return;
                }

                let ctx = StreamContext {
                    pipeline: &pipeline,
                    bearer: bearer.as_deref(),
                    table: &table,
                    descriptor_bytes: descriptor_bytes.as_deref(),
                    avro_schema_json: avro_schema_json.as_deref(),
                };

                let ack_result: Result<i64, PipelineError> = match frame.payload {
                    Some(persistent_stream_request::Payload::IngestRecord(req)) => {
                        let Some(offset_id) = req.offset_id else {
                            let _ = tx
                                .send(Err(Status::invalid_argument(
                                    "IngestRecordRequest.offset_id is required on PersistentStream",
                                )))
                                .await;
                            return;
                        };
                        if let Some(last) = last_committed_offset {
                            if offset_id <= last {
                                Ok(last)
                            } else {
                                match ingest_single_record(&ctx, req).await {
                                    Ok(_) => match pipeline
                                        .streams
                                        .commit_offset(&stream_id, offset_id)
                                        .await
                                    {
                                        Ok(_) => {
                                            last_committed_offset = Some(offset_id);
                                            Ok(offset_id)
                                        }
                                        Err(e) => Err(PipelineError::from(e)),
                                    },
                                    Err(e) => Err(e),
                                }
                            }
                        } else {
                            match ingest_single_record(&ctx, req).await {
                                Ok(_) => match pipeline
                                    .streams
                                    .commit_offset(&stream_id, offset_id)
                                    .await
                                {
                                    Ok(_) => {
                                        last_committed_offset = Some(offset_id);
                                        Ok(offset_id)
                                    }
                                    Err(e) => Err(PipelineError::from(e)),
                                },
                                Err(e) => Err(e),
                            }
                        }
                    }
                    Some(persistent_stream_request::Payload::IngestRecordBatch(req)) => {
                        let Some(offset_id) = req.offset_id else {
                            let _ = tx
                                .send(Err(Status::invalid_argument(
                                    "IngestRecordBatchRequest.offset_id is required on PersistentStream",
                                )))
                                .await;
                            return;
                        };
                        if let Some(last) = last_committed_offset {
                            if offset_id <= last {
                                Ok(last)
                            } else {
                                match ingest_batch_records(&ctx, req).await {
                                    Ok(_) => match pipeline
                                        .streams
                                        .commit_offset(&stream_id, offset_id)
                                        .await
                                    {
                                        Ok(_) => {
                                            last_committed_offset = Some(offset_id);
                                            Ok(offset_id)
                                        }
                                        Err(e) => Err(PipelineError::from(e)),
                                    },
                                    Err(e) => Err(e),
                                }
                            }
                        } else {
                            match ingest_batch_records(&ctx, req).await {
                                Ok(_) => match pipeline
                                    .streams
                                    .commit_offset(&stream_id, offset_id)
                                    .await
                                {
                                    Ok(_) => {
                                        last_committed_offset = Some(offset_id);
                                        Ok(offset_id)
                                    }
                                    Err(e) => Err(PipelineError::from(e)),
                                },
                                Err(e) => Err(e),
                            }
                        }
                    }
                    Some(
                        persistent_stream_request::Payload::CreateStream(_)
                        | persistent_stream_request::Payload::ResumeStream(_),
                    ) => Err(PipelineError::BadRequest(
                        "duplicate stream initialization frame on PersistentStream".into(),
                    )),
                    None => Err(PipelineError::BadRequest(
                        "empty PersistentStreamRequest".into(),
                    )),
                };

                match ack_result {
                    Ok(ack_offset) => {
                        let resp = PersistentStreamResponse {
                            payload: Some(
                                persistent_stream_response::Payload::IngestRecordResponse(
                                    IngestRecordResponse {
                                        durability_ack_up_to_offset: Some(ack_offset),
                                    },
                                ),
                            ),
                        };
                        if tx.send(Ok(resp)).await.is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err.to_grpc_status())).await;
                        return;
                    }
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn retire_stream(
        &self,
        request: Request<RetireStreamRequest>,
    ) -> Result<Response<RetireStreamResponse>, Status> {
        let bearer = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        if self.pipeline.auth.require_auth() {
            self.pipeline
                .auth
                .authenticate_bearer(bearer.as_deref())
                .map_err(|e| {
                    self.pipeline.metrics.inc_auth_failure();
                    e.to_grpc_status()
                })?;
        }
        let req = request.into_inner();
        let stream_id = match req.identifier {
            Some(retire_stream_request::Identifier::StreamId(id)) if !id.trim().is_empty() => id,
            _ => {
                return Err(Status::invalid_argument(
                    "RetireStreamRequest.stream_id is required",
                ));
            }
        };

        let Some(rec) = self.pipeline.streams.get_stream(&stream_id).await else {
            return Err(Status::not_found(format!(
                "persistent stream '{stream_id}' not found"
            )));
        };

        let table_to_check = req.table_name.as_deref().unwrap_or(&rec.table_name);
        let parsed_table = TableIdentifier::parse(table_to_check)
            .map_err(|e| PipelineError::from(e).to_grpc_status())?;
        self.pipeline
            .authorize_ingest(bearer.as_deref(), &parsed_table)
            .map_err(|e| e.to_grpc_status())?;

        let retired = self
            .pipeline
            .streams
            .retire_stream(&stream_id, req.table_name.as_deref())
            .await
            .map_err(|e| PipelineError::from(e).to_grpc_status())?;
        if !retired {
            return Err(Status::not_found(format!(
                "persistent stream '{stream_id}' not found"
            )));
        }

        Ok(Response::new(RetireStreamResponse {}))
    }

    async fn insert_records(
        &self,
        request: Request<InsertRecordsRequest>,
    ) -> Result<Response<InsertRecordsResponse>, Status> {
        let bearer = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let req = request.into_inner();
        let table_name = req.table_name.as_deref().ok_or_else(|| {
            Status::invalid_argument("InsertRecordsRequest.table_name is required")
        })?;
        let table = TableIdentifier::parse(table_name)
            .map_err(|e| PipelineError::from(e).to_grpc_status())?;

        self.pipeline
            .authorize_ingest(bearer.as_deref(), &table)
            .map_err(|e| e.to_grpc_status())?;

        let raw = req.records_json.ok_or_else(|| {
            Status::invalid_argument("InsertRecordsRequest.records_json is required")
        })?;
        if raw.len() > MAX_INSERT_RECORDS_BYTES {
            return Err(Status::invalid_argument(format!(
                "InsertRecordsRequest.records_json exceeds {MAX_INSERT_RECORDS_BYTES} byte limit"
            )));
        }

        let rows = parse_records_json_or_ndjson(&raw)
            .map_err(|e| PipelineError::BadRequest(e).to_grpc_status())?;

        self.pipeline
            .ingest_json(bearer.as_deref(), &table, &rows)
            .await
            .map_err(|e| e.to_grpc_status())?;

        Ok(Response::new(InsertRecordsResponse {}))
    }
}

/// Parse JSON array of objects OR JSON Lines (NDJSON) into row objects, matching Databricks InsertRecords semantics.
pub fn parse_records_json_or_ndjson(raw: &[u8]) -> Result<Vec<Value>, String> {
    let text = std::str::from_utf8(raw).map_err(|e| format!("payload is not valid UTF-8: {e}"))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err("records payload must not be empty".to_string());
    }

    if trimmed.starts_with('[') {
        let arr: Vec<Value> =
            serde_json::from_str(trimmed).map_err(|e| format!("invalid JSON array: {e}"))?;
        if arr.is_empty() {
            return Err("records array must not be empty".to_string());
        }
        if !arr.iter().all(Value::is_object) {
            return Err("every item in records array must be a JSON object".to_string());
        }
        return Ok(arr);
    }

    if trimmed.starts_with('{') {
        if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed) {
            if let Some(arr) = map.get("records").and_then(Value::as_array) {
                if !arr.iter().all(Value::is_object) {
                    return Err("every item in 'records' must be a JSON object".to_string());
                }
                return Ok(arr.clone());
            }
            return Ok(vec![Value::Object(map)]);
        }
    }

    let mut rows = Vec::new();
    for line in trimmed.lines() {
        let l = line.trim();
        if l.is_empty() {
            continue;
        }
        let val: Value =
            serde_json::from_str(l).map_err(|e| format!("invalid JSON Lines record: {e}"))?;
        if !val.is_object() {
            return Err("every JSON Lines entry must be a JSON object".to_string());
        }
        rows.push(val);
    }
    if rows.is_empty() {
        return Err("records payload contained no objects".to_string());
    }
    Ok(rows)
}

struct PreparedStreamSetup {
    table: TableIdentifier,
    record_type: RecordType,
    descriptor_bytes: Option<Vec<u8>>,
    avro_schema_json: Option<String>,
}

async fn prepare_stream_creation(
    pipeline: &IngestPipeline,
    bearer: Option<&str>,
    header_table: Option<&str>,
    create: CreateIngestStreamRequest,
) -> Result<PreparedStreamSetup, Status> {
    let table_name_str = match (create.table_name.as_deref(), header_table) {
        (Some(body_tbl), Some(hdr_tbl)) => {
            if body_tbl != hdr_tbl {
                return Err(Status::invalid_argument(format!(
                    "table name mismatch between metadata '{hdr_tbl}' and CreateIngestStreamRequest '{body_tbl}'"
                )));
            }
            body_tbl
        }
        (Some(body_tbl), None) => body_tbl,
        (None, Some(hdr_tbl)) => hdr_tbl,
        (None, None) => {
            return Err(Status::invalid_argument(
                "CreateIngestStreamRequest.table_name is required",
            ));
        }
    };
    let table = TableIdentifier::parse(table_name_str)
        .map_err(|e| PipelineError::from(e).to_grpc_status())?;
    pipeline
        .authorize_ingest(bearer, &table)
        .map_err(|e| e.to_grpc_status())?;

    let record_type = match create.record_type {
        None => RecordType::Proto,
        Some(raw) => RecordType::try_from(raw)
            .map_err(|_| Status::invalid_argument(format!("unknown RecordType value {raw}")))?,
    };
    if record_type == RecordType::Unspecified {
        return Err(Status::invalid_argument(
            "CreateIngestStreamRequest.record_type cannot be RECORD_TYPE_UNSPECIFIED",
        ));
    }

    let table_schema = pipeline
        .sink
        .get_table_schema(&table)
        .await
        .map_err(|e| PipelineError::from(e).to_grpc_status())?;

    let avro_schema_json = match record_type {
        RecordType::Avro => {
            let avro_str = create.avro_schema_json.unwrap_or_default();
            validate_avro_schema(&table_schema, &avro_str)
                .map_err(|e| PipelineError::from(e).to_grpc_status())?;
            Some(avro_str)
        }
        _ => None,
    };

    Ok(PreparedStreamSetup {
        table,
        record_type,
        descriptor_bytes: create.descriptor_proto,
        avro_schema_json,
    })
}

struct StreamContext<'a> {
    pipeline: &'a IngestPipeline,
    bearer: Option<&'a str>,
    table: &'a TableIdentifier,
    descriptor_bytes: Option<&'a [u8]>,
    avro_schema_json: Option<&'a str>,
}

async fn ingest_single_record(
    ctx: &StreamContext<'_>,
    req: IngestRecordRequest,
) -> Result<CommitAck, PipelineError> {
    match req.record {
        Some(ingest_record_request::Record::JsonRecord(json_str)) => {
            let val = serde_json::from_str::<Value>(&json_str)
                .map_err(|e| PipelineError::BadRequest(format!("invalid JSON record: {e}")))?;
            ctx.pipeline
                .ingest_json(ctx.bearer, ctx.table, &[val])
                .await
        }
        Some(ingest_record_request::Record::ProtoEncodedRecord(bytes)) => {
            ctx.pipeline
                .ingest_proto(ctx.bearer, ctx.table, ctx.descriptor_bytes, &[bytes])
                .await
        }
        Some(ingest_record_request::Record::AvroEncodedRecord(bytes)) => {
            let Some(avro_schema) = ctx.avro_schema_json else {
                return Err(PipelineError::BadRequest(
                    "stream was not opened with RecordType::AVRO and avro_schema_json".into(),
                ));
            };
            ctx.pipeline
                .ingest_avro(ctx.bearer, ctx.table, avro_schema, &[bytes])
                .await
        }
        None => Err(PipelineError::BadRequest(
            "IngestRecordRequest missing record payload".into(),
        )),
    }
}

async fn ingest_batch_records(
    ctx: &StreamContext<'_>,
    req: IngestRecordBatchRequest,
) -> Result<CommitAck, PipelineError> {
    match req.batch {
        Some(ingest_record_batch_request::Batch::JsonBatch(batch)) => {
            if batch.records.is_empty() {
                return Err(PipelineError::BadRequest(
                    "JsonRecordBatch contained no records".into(),
                ));
            }
            let parsed: Result<Vec<Value>, PipelineError> = batch
                .records
                .iter()
                .map(|s| {
                    serde_json::from_str::<Value>(s)
                        .map_err(|e| PipelineError::BadRequest(format!("invalid JSON record: {e}")))
                })
                .collect();
            ctx.pipeline
                .ingest_json(ctx.bearer, ctx.table, &parsed?)
                .await
        }
        Some(ingest_record_batch_request::Batch::ProtoEncodedBatch(batch)) => {
            if batch.records.is_empty() {
                return Err(PipelineError::BadRequest(
                    "ProtoEncodedRecordBatch contained no records".into(),
                ));
            }
            ctx.pipeline
                .ingest_proto(ctx.bearer, ctx.table, ctx.descriptor_bytes, &batch.records)
                .await
        }
        Some(ingest_record_batch_request::Batch::AvroBatch(batch)) => {
            if batch.records.is_empty() {
                return Err(PipelineError::BadRequest(
                    "AvroRecordBatch contained no records".into(),
                ));
            }
            let Some(avro_schema) = ctx.avro_schema_json else {
                return Err(PipelineError::BadRequest(
                    "stream was not opened with RecordType::AVRO and avro_schema_json".into(),
                ));
            };
            ctx.pipeline
                .ingest_avro(ctx.bearer, ctx.table, avro_schema, &batch.records)
                .await
        }
        None => Err(PipelineError::BadRequest(
            "IngestRecordBatchRequest missing batch payload".into(),
        )),
    }
}

fn ephemeral_close_signal(ms: u64) -> EphemeralStreamResponse {
    EphemeralStreamResponse {
        payload: Some(ephemeral_stream_response::Payload::CloseStreamSignal(
            CloseStreamSignal {
                duration: Some(ProstDuration {
                    seconds: (ms / 1000) as i64,
                    nanos: ((ms % 1000) * 1_000_000) as i32,
                }),
            },
        )),
    }
}

fn persistent_close_signal(ms: u64) -> PersistentStreamResponse {
    PersistentStreamResponse {
        payload: Some(persistent_stream_response::Payload::CloseStreamSignal(
            CloseStreamSignal {
                duration: Some(ProstDuration {
                    seconds: (ms / 1000) as i64,
                    nanos: ((ms % 1000) * 1_000_000) as i32,
                }),
            },
        )),
    }
}
