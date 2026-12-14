//! Protocol frontends: gRPC, Arrow Flight, REST/UC, OTLP, Kafka producer, and MQTT v5.

pub mod fault;
pub mod flight;
pub mod grpc;
pub mod http;
pub mod kafka;
pub mod metrics;
pub mod mqtt;
pub mod otlp;
pub mod pipeline;
pub mod server;
pub mod testkit;

pub use fault::{FaultController, FaultMode, FaultParseError};
pub use metrics::MetricsRegistry;
pub use pipeline::{IngestPipeline, PipelineError};
pub use server::{
    load_configured_tables, start_zerobus_server, start_zerobus_server_with_vcr, BoundAddresses,
    RunningZerobusServer,
};
pub use testkit::{ZerobusTestServer, ZerobusTestServerBuilder};
