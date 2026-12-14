use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use futures::Stream;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;
use zerobus_proto::pb::databricks::zerobus::zerobus_server::Zerobus;
use zerobus_proto::pb::databricks::zerobus::{
    ephemeral_stream_request, ephemeral_stream_response, ingest_record_batch_request,
    ingest_record_request, CreateIngestStreamResponse, EphemeralStreamRequest,
    EphemeralStreamResponse, IngestRecordResponse, InsertRecordsRequest, InsertRecordsResponse,
    PersistentStreamRequest, PersistentStreamResponse, RecordType, RetireStreamRequest,
    RetireStreamResponse,
};
use zerobus_proto::TableIdentifier;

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

            while let Some(item) = inbound.next().await {
                let frame = match item {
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

                let ack_result = match frame.payload {
                    Some(ephemeral_stream_request::Payload::IngestRecord(req)) => {
                        let client_offset = req.offset_id;
                        let res = match req.record {
                            Some(ingest_record_request::Record::JsonRecord(json_str)) => {
                                match serde_json::from_str::<Value>(&json_str) {
                                    Ok(v) => {
                                        pipeline.ingest_json(bearer.as_deref(), &table, &[v]).await
                                    }
                                    Err(e) => Err(PipelineError::BadRequest(format!(
                                        "invalid JSON record: {e}"
                                    ))),
                                }
                            }
                            Some(ingest_record_request::Record::ProtoEncodedRecord(bytes)) => {
                                pipeline
                                    .ingest_proto(
                                        bearer.as_deref(),
                                        &table,
                                        descriptor_bytes.as_deref(),
                                        &[bytes],
                                    )
                                    .await
                            }
                            Some(ingest_record_request::Record::AvroEncodedRecord(bytes)) => {
                                match serde_json::from_slice::<Value>(&bytes) {
                                    Ok(v) => {
                                        pipeline.ingest_json(bearer.as_deref(), &table, &[v]).await
                                    }
                                    Err(e) => Err(PipelineError::BadRequest(format!(
                                        "invalid Avro payload for {record_type:?}: {e}"
                                    ))),
                                }
                            }
                            None => Err(PipelineError::BadRequest(
                                "IngestRecordRequest missing record payload".into(),
                            )),
                        };
                        res.map(|ack| client_offset.unwrap_or(ack.durable_offset as i64))
                    }
                    Some(ephemeral_stream_request::Payload::IngestRecordBatch(req)) => {
                        let client_offset = req.offset_id;
                        let res = match req.batch {
                            Some(ingest_record_batch_request::Batch::JsonBatch(batch)) => {
                                if batch.records.is_empty() {
                                    Err(PipelineError::BadRequest(
                                        "JsonRecordBatch contained no records".into(),
                                    ))
                                } else {
                                    let parsed: Result<Vec<Value>, PipelineError> = batch
                                        .records
                                        .iter()
                                        .map(|s| {
                                            serde_json::from_str::<Value>(s).map_err(|e| {
                                                PipelineError::BadRequest(format!(
                                                    "invalid JSON record: {e}"
                                                ))
                                            })
                                        })
                                        .collect();
                                    match parsed {
                                        Ok(rows) => {
                                            pipeline
                                                .ingest_json(bearer.as_deref(), &table, &rows)
                                                .await
                                        }
                                        Err(e) => Err(e),
                                    }
                                }
                            }
                            Some(ingest_record_batch_request::Batch::ProtoEncodedBatch(batch)) => {
                                if batch.records.is_empty() {
                                    Err(PipelineError::BadRequest(
                                        "ProtoEncodedRecordBatch contained no records".into(),
                                    ))
                                } else {
                                    pipeline
                                        .ingest_proto(
                                            bearer.as_deref(),
                                            &table,
                                            descriptor_bytes.as_deref(),
                                            &batch.records,
                                        )
                                        .await
                                }
                            }
                            Some(ingest_record_batch_request::Batch::AvroBatch(batch)) => {
                                if batch.records.is_empty() {
                                    Err(PipelineError::BadRequest(
                                        "AvroRecordBatch contained no records".into(),
                                    ))
                                } else {
                                    let parsed: Result<Vec<Value>, PipelineError> = batch
                                        .records
                                        .iter()
                                        .map(|b| {
                                            serde_json::from_slice::<Value>(b).map_err(|e| {
                                                PipelineError::BadRequest(format!(
                                                    "invalid Avro/JSON record: {e}"
                                                ))
                                            })
                                        })
                                        .collect();
                                    match parsed {
                                        Ok(rows) => {
                                            pipeline
                                                .ingest_json(bearer.as_deref(), &table, &rows)
                                                .await
                                        }
                                        Err(e) => Err(e),
                                    }
                                }
                            }
                            None => Err(PipelineError::BadRequest(
                                "IngestRecordBatchRequest missing batch payload".into(),
                            )),
                        };
                        res.map(|ack| client_offset.unwrap_or(ack.durable_offset as i64))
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
        _request: Request<Streaming<PersistentStreamRequest>>,
    ) -> Result<Response<Self::PersistentStreamStream>, Status> {
        Err(Status::unimplemented(
            "PersistentStream is in development and not yet implemented in zerobusd",
        ))
    }

    async fn retire_stream(
        &self,
        _request: Request<RetireStreamRequest>,
    ) -> Result<Response<RetireStreamResponse>, Status> {
        Err(Status::unimplemented(
            "RetireStream is in development and not yet implemented in zerobusd",
        ))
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
