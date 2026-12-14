use std::pin::Pin;
use std::sync::Arc;

use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures::Stream;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};
use zerobus_proto::{FlightIngestAck, FlightIngestMetadata, TableIdentifier};

use crate::fault::FaultMode;
use crate::pipeline::{IngestPipeline, PipelineError};

/// Apache Arrow Flight service supporting `MultiplexedArrowStream` concurrent `DoPut` lanes.
#[derive(Clone)]
pub struct ZerobusFlightService {
    pipeline: Arc<IngestPipeline>,
}

impl ZerobusFlightService {
    pub fn new(pipeline: Arc<IngestPipeline>) -> Self {
        Self { pipeline }
    }
}

fn parse_descriptor(
    desc: &FlightDescriptor,
) -> Result<(TableIdentifier, Option<u32>), PipelineError> {
    if !desc.cmd.is_empty() {
        if let Ok(meta) = serde_json::from_slice::<FlightIngestMetadata>(&desc.cmd) {
            let table = TableIdentifier::parse(&meta.table_name)?;
            return Ok((table, meta.lane_id));
        }
        if let Ok(raw) = std::str::from_utf8(&desc.cmd) {
            if let Ok(table) = TableIdentifier::parse(raw) {
                return Ok((table, None));
            }
        }
    }
    if desc.path.len() == 3 {
        let joined = format!("{}.{}.{}", desc.path[0], desc.path[1], desc.path[2]);
        return Ok((TableIdentifier::parse(&joined)?, None));
    }
    if desc.path.len() == 1 {
        return Ok((TableIdentifier::parse(&desc.path[0])?, None));
    }
    Err(PipelineError::BadRequest(
        "FlightDescriptor must specify catalog.schema.table via path or cmd".into(),
    ))
}

#[tonic::async_trait]
impl FlightService for ZerobusFlightService {
    type HandshakeStream =
        Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send + 'static>>;
    type ListFlightsStream =
        Pin<Box<dyn Stream<Item = Result<FlightInfo, Status>> + Send + 'static>>;
    type DoGetStream = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send + 'static>>;
    type DoPutStream = Pin<Box<dyn Stream<Item = Result<PutResult, Status>> + Send + 'static>>;
    type DoExchangeStream =
        Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send + 'static>>;
    type DoActionStream =
        Pin<Box<dyn Stream<Item = Result<arrow_flight::Result, Status>> + Send + 'static>>;
    type ListActionsStream =
        Pin<Box<dyn Stream<Item = Result<ActionType, Status>> + Send + 'static>>;

    async fn handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        let bearer = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(4);
        let auth = Arc::clone(&self.pipeline.auth);
        tokio::spawn(async move {
            while let Some(msg) = inbound.next().await {
                match msg {
                    Ok(req) => {
                        let token_str = if !req.payload.is_empty() {
                            String::from_utf8(req.payload.to_vec()).ok()
                        } else {
                            bearer.clone()
                        };
                        if auth.require_auth() {
                            if let Err(e) = auth.authenticate_bearer(token_str.as_deref()) {
                                let _ = tx.send(Err(e.to_grpc_status())).await;
                                return;
                            }
                        }
                        let resp = HandshakeResponse {
                            protocol_version: req.protocol_version,
                            payload: req.payload,
                        };
                        if tx.send(Ok(resp)).await.is_err() {
                            return;
                        }
                    }
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                        return;
                    }
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn list_flights(
        &self,
        request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        let bearer = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        if self.pipeline.auth.require_auth() {
            if let Err(err) = self.pipeline.auth.authenticate_bearer(bearer.as_deref()) {
                self.pipeline.metrics.inc_auth_failure();
                return Err(err.to_grpc_status());
            }
        }

        let tables = self.pipeline.sink.list_tables().await;
        let mut infos = Vec::new();
        for table in tables {
            if self
                .pipeline
                .authorize_read(bearer.as_deref(), &table)
                .is_err()
            {
                continue;
            }
            if let Ok(schema) = self.pipeline.sink.get_table_schema(&table).await {
                let arrow_schema = schema.to_arrow_schema();
                let desc = FlightDescriptor::new_path(vec![
                    table.catalog.clone(),
                    table.schema.clone(),
                    table.table.clone(),
                ]);
                if let Ok(info) = FlightInfo::new().try_with_schema(&arrow_schema) {
                    infos.push(Ok(info
                        .with_descriptor(desc)
                        .with_endpoint(FlightEndpoint::new())));
                }
            }
        }
        Ok(Response::new(Box::pin(futures::stream::iter(infos))))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let bearer = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let header_table = match request
            .metadata()
            .get("x-databricks-zerobus-table-name")
            .or_else(|| request.metadata().get("x-zerobus-table"))
            .and_then(|v| v.to_str().ok())
        {
            Some(name) => Some(
                TableIdentifier::parse(name)
                    .map_err(|e| PipelineError::from(e).to_grpc_status())?,
            ),
            None => None,
        };
        let descriptor = request.into_inner();
        let table = match parse_descriptor(&descriptor) {
            Ok((t, _)) => t,
            Err(err) => header_table.ok_or_else(|| err.to_grpc_status())?,
        };
        self.pipeline
            .authorize_read(bearer.as_deref(), &table)
            .map_err(|e| e.to_grpc_status())?;
        let schema = self
            .pipeline
            .sink
            .get_table_schema(&table)
            .await
            .map_err(|e| PipelineError::from(e).to_grpc_status())?;
        let arrow_schema = schema.to_arrow_schema();
        let info = FlightInfo::new()
            .try_with_schema(&arrow_schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_descriptor(descriptor)
            .with_endpoint(FlightEndpoint::new());
        Ok(Response::new(info))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info not implemented"))
    }

    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented(
            "get_schema not implemented. Error Code: 4052, Error State: 0.",
        ))
    }

    async fn do_get(
        &self,
        _request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        Err(Status::unimplemented(
            "do_get is read-disabled on ingest server",
        ))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let bearer = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let header_table = match request
            .metadata()
            .get("x-databricks-zerobus-table-name")
            .or_else(|| request.metadata().get("x-zerobus-table"))
            .and_then(|v| v.to_str().ok())
        {
            Some(name) => Some(
                TableIdentifier::parse(name)
                    .map_err(|e| PipelineError::from(e).to_grpc_status())?,
            ),
            None => None,
        };

        if self.pipeline.fault.get() == FaultMode::DropStream {
            return Err(Status::unavailable(
                "Flight DoPut stream dropped by fault injector",
            ));
        }

        let inbound = request
            .into_inner()
            .map(|r| r.map_err(arrow_flight::error::FlightError::from));
        let mut decoder = FlightDataDecoder::new(inbound);
        let pipeline = Arc::clone(&self.pipeline);
        let (tx, rx) = mpsc::channel::<Result<PutResult, Status>>(64);

        tokio::spawn(async move {
            let mut active_target: Option<(TableIdentifier, Option<u32>)> =
                header_table.map(|t| (t, None));

            while let Some(item) = decoder.next().await {
                if pipeline.fault.get() == FaultMode::DropStream {
                    let _ = tx
                        .send(Err(Status::unavailable(
                            "Flight DoPut mid-stream drop injected",
                        )))
                        .await;
                    return;
                }

                let decoded = match item {
                    Ok(d) => d,
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::invalid_argument(format!(
                                "invalid FlightData IPC frame: {e}"
                            ))))
                            .await;
                        return;
                    }
                };

                if let Some(desc) = decoded.inner.flight_descriptor.as_ref() {
                    match parse_descriptor(desc) {
                        Ok((tbl, lane)) => {
                            if let Err(err) = pipeline.authorize_ingest(bearer.as_deref(), &tbl) {
                                let _ = tx.send(Err(err.to_grpc_status())).await;
                                return;
                            }
                            active_target = Some((tbl, lane));
                        }
                        Err(err) => {
                            let _ = tx.send(Err(err.to_grpc_status())).await;
                            return;
                        }
                    }
                }

                if let DecodedPayload::RecordBatch(batch) = decoded.payload {
                    let Some((ref table, lane_id)) = active_target else {
                        let _ = tx
                            .send(Err(Status::invalid_argument(
                                "FlightData RecordBatch arrived before FlightDescriptor",
                            )))
                            .await;
                        return;
                    };
                    match pipeline.ingest_arrow(bearer.as_deref(), table, batch).await {
                        Ok(ack) => {
                            let payload = FlightIngestAck {
                                table_name: ack.table.full_name(),
                                rows_committed: ack.rows_committed,
                                durable_offset: ack.durable_offset,
                                delta_version: ack.delta_version,
                                lane_id,
                            };
                            let app_metadata =
                                serde_json::to_vec(&payload).unwrap_or_default().into();
                            if tx.send(Ok(PutResult { app_metadata })).await.is_err() {
                                return;
                            }
                        }
                        Err(err) => {
                            let _ = tx.send(Err(err.to_grpc_status())).await;
                            return;
                        }
                    }
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange not implemented"))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("do_action not implemented"))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented("list_actions not implemented"))
    }
}
