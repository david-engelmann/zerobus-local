use std::io::Read;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use bytes::{BufMut, BytesMut};
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tracing::{debug, warn};
use zerobus_proto::TableIdentifier;

use crate::pipeline::{IngestPipeline, PipelineError};

const API_KEY_PRODUCE: i16 = 0;
const API_KEY_METADATA: i16 = 3;
const API_KEY_SASL_HANDSHAKE: i16 = 17;
const API_KEY_API_VERSIONS: i16 = 18;
const API_KEY_INIT_PRODUCER_ID: i16 = 22;
const API_KEY_SASL_AUTHENTICATE: i16 = 36;

static NEXT_PRODUCER_ID: AtomicI64 = AtomicI64::new(1);

const ERR_NONE: i16 = 0;
const ERR_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const ERR_TOPIC_AUTHORIZATION_FAILED: i16 = 29;
const ERR_UNSUPPORTED_SASL_MECHANISM: i16 = 33;
const ERR_SASL_AUTHENTICATION_FAILED: i16 = 58;
const ERR_INVALID_RECORD: i16 = 87;

/// Serve the minimal Kafka write-only producer TCP protocol (`ApiVersions`, `Metadata`, `Produce`, `SASL/OAUTHBEARER`).
pub async fn serve_kafka(
    listener: TcpListener,
    advertised_addr: SocketAddr,
    pipeline: Arc<IngestPipeline>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), std::io::Error> {
    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        warn!(error = %e, "Kafka accept error");
                        continue;
                    }
                };
                let pipe = Arc::clone(&pipeline);
                tokio::spawn(async move {
                    if let Err(e) = handle_kafka_conn(stream, advertised_addr, pipe).await {
                        debug!(%peer, error = %e, "Kafka connection closed");
                    }
                });
            }
        }
    }
    Ok(())
}

async fn handle_kafka_conn(
    mut stream: TcpStream,
    advertised_addr: SocketAddr,
    pipeline: Arc<IngestPipeline>,
) -> Result<(), std::io::Error> {
    let mut sasl_mechanism: Option<String> = None;
    let mut bearer_token: Option<String> = None;

    loop {
        let mut len_buf = [0u8; 4];
        match stream.read_exact(&mut len_buf).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        }
        let frame_len = i32::from_be_bytes(len_buf);
        if frame_len <= 0 || frame_len > 16 * 1024 * 1024 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid kafka frame length",
            ));
        }
        let mut buf = vec![0u8; frame_len as usize];
        stream.read_exact(&mut buf).await?;

        let mut cur = Cursor::new(&buf);
        let api_key = cur.read_i16()?;
        let api_version = cur.read_i16()?;
        let correlation_id = cur.read_i32()?;
        let _client_id = cur.read_nullable_string()?;

        let mut resp = BytesMut::new();
        resp.put_i32(correlation_id);

        match api_key {
            API_KEY_API_VERSIONS => {
                if api_version >= 3 {
                    // Signal client to fall back to non-flexible ApiVersions (v0..=2).
                    resp.put_i16(35);
                    resp.put_i32(0);
                } else {
                    write_api_versions_body(&mut resp, api_version);
                }
            }
            API_KEY_SASL_HANDSHAKE => {
                let mech = cur.read_string()?;
                if mech == "OAUTHBEARER" || mech == "PLAIN" {
                    sasl_mechanism = Some(mech);
                    resp.put_i16(ERR_NONE);
                    resp.put_i32(2);
                    write_string(&mut resp, "OAUTHBEARER");
                    write_string(&mut resp, "PLAIN");
                } else {
                    resp.put_i16(ERR_UNSUPPORTED_SASL_MECHANISM);
                    resp.put_i32(2);
                    write_string(&mut resp, "OAUTHBEARER");
                    write_string(&mut resp, "PLAIN");
                }
            }
            API_KEY_SASL_AUTHENTICATE => {
                let auth_bytes = cur.read_bytes()?;
                let raw = String::from_utf8_lossy(auth_bytes);
                let extracted = match sasl_mechanism.as_deref() {
                    Some("OAUTHBEARER") => extract_oauthbearer_token(&raw),
                    Some("PLAIN") => extract_sasl_plain_token(&raw),
                    _ => None,
                };
                let auth_ok = sasl_mechanism.is_some()
                    && (!pipeline.auth.require_auth()
                        || pipeline
                            .auth
                            .authenticate_bearer(extracted.as_deref())
                            .is_ok());
                if auth_ok {
                    bearer_token = extracted;
                    resp.put_i16(ERR_NONE);
                    write_nullable_string(&mut resp, None);
                    write_bytes(&mut resp, &[]);
                } else {
                    resp.put_i16(ERR_SASL_AUTHENTICATION_FAILED);
                    write_nullable_string(&mut resp, Some("invalid SASL token"));
                    write_bytes(&mut resp, &[]);
                }
                if api_version >= 1 {
                    resp.put_i64(0); // session_lifetime_ms
                }
            }
            API_KEY_METADATA => {
                let topic_count = cur.read_i32()?;
                let mut topics = Vec::new();
                if topic_count >= 0 {
                    for _ in 0..topic_count {
                        topics.push(cur.read_string()?);
                    }
                } else {
                    for t in pipeline.sink.list_tables().await {
                        topics.push(t.full_name());
                    }
                }
                let allow_auto_create = if api_version >= 4 {
                    cur.read_u8()? != 0
                } else {
                    false
                };
                let _ = allow_auto_create;

                if api_version >= 3 {
                    resp.put_i32(0); // throttle_time_ms
                }

                // Brokers array (1 broker)
                resp.put_i32(1);
                resp.put_i32(0); // node_id = 0
                write_string(&mut resp, &advertised_addr.ip().to_string());
                resp.put_i32(advertised_addr.port() as i32);
                if api_version >= 1 {
                    write_nullable_string(&mut resp, None); // rack
                }
                if api_version >= 2 {
                    write_nullable_string(&mut resp, Some("zerobus-local")); // cluster_id
                }
                if api_version >= 1 {
                    resp.put_i32(0); // controller_id
                }

                // Topic metadata
                resp.put_i32(topics.len() as i32);
                for topic in topics {
                    let exists = match TableIdentifier::parse(&topic) {
                        Ok(tbl) => pipeline.sink.get_table_schema(&tbl).await.is_ok(),
                        Err(_) => false,
                    };
                    if exists {
                        resp.put_i16(ERR_NONE);
                        write_string(&mut resp, &topic);
                        if api_version >= 1 {
                            resp.put_u8(0); // is_internal = false
                        }
                        // Partition 0 only
                        resp.put_i32(1);
                        resp.put_i16(ERR_NONE);
                        resp.put_i32(0); // partition_id = 0
                        resp.put_i32(0); // leader = 0
                        resp.put_i32(1);
                        resp.put_i32(0); // replicas = [0]
                        resp.put_i32(1);
                        resp.put_i32(0); // isr = [0]
                    } else {
                        resp.put_i16(ERR_UNKNOWN_TOPIC_OR_PARTITION);
                        write_string(&mut resp, &topic);
                        if api_version >= 1 {
                            resp.put_u8(0);
                        }
                        resp.put_i32(0);
                    }
                }
            }
            API_KEY_PRODUCE => {
                if api_version >= 3 {
                    let _transactional_id = cur.read_nullable_string()?;
                }
                let _acks = cur.read_i16()?;
                let _timeout_ms = cur.read_i32()?;
                let topic_count = cur.read_i32()?;

                let mut topic_results = Vec::with_capacity(topic_count.max(0) as usize);
                for _ in 0..topic_count.max(0) {
                    let topic = cur.read_string()?;
                    let part_count = cur.read_i32()?;
                    let mut part_results = Vec::with_capacity(part_count.max(0) as usize);
                    for _ in 0..part_count.max(0) {
                        let partition = cur.read_i32()?;
                        let record_set = cur.read_nullable_bytes()?.unwrap_or(&[]);
                        let res = handle_produce_partition(
                            &pipeline,
                            bearer_token.as_deref(),
                            &topic,
                            partition,
                            record_set,
                        )
                        .await;
                        part_results.push((partition, res));
                    }
                    topic_results.push((topic, part_results));
                }

                resp.put_i32(topic_results.len() as i32);
                for (topic, parts) in topic_results {
                    write_string(&mut resp, &topic);
                    resp.put_i32(parts.len() as i32);
                    for (partition, res) in parts {
                        resp.put_i32(partition);
                        match res {
                            Ok(base_offset) => {
                                resp.put_i16(ERR_NONE);
                                resp.put_i64(base_offset as i64);
                            }
                            Err(err_code) => {
                                resp.put_i16(err_code);
                                resp.put_i64(-1);
                            }
                        }
                        if api_version >= 2 {
                            resp.put_i64(-1); // log_append_time_ms
                        }
                        if api_version >= 5 {
                            resp.put_i64(0); // log_start_offset
                        }
                    }
                }
                if api_version >= 1 {
                    resp.put_i32(0); // throttle_time_ms
                }
            }
            API_KEY_INIT_PRODUCER_ID => {
                let _transactional_id = cur.read_nullable_string()?;
                let _transaction_timeout_ms = cur.read_i32()?;
                let producer_id = NEXT_PRODUCER_ID.fetch_add(1, Ordering::Relaxed);
                resp.put_i32(0); // throttle_time_ms
                resp.put_i16(ERR_NONE);
                resp.put_i64(producer_id);
                resp.put_i16(0); // producer_epoch
            }
            _ => {
                // Unknown API key: return empty body with correlation_id
            }
        }

        write_framed(&mut stream, &resp).await?;
    }
}

async fn handle_produce_partition(
    pipeline: &IngestPipeline,
    bearer: Option<&str>,
    topic: &str,
    partition: i32,
    record_set: &[u8],
) -> Result<u64, i16> {
    if partition != 0 {
        return Err(ERR_UNKNOWN_TOPIC_OR_PARTITION);
    }
    let table = TableIdentifier::parse(topic).map_err(|_| ERR_UNKNOWN_TOPIC_OR_PARTITION)?;
    let payloads = decode_kafka_record_set(record_set).map_err(|e| {
        warn!(%topic, error = %e, len = record_set.len(), "failed to decode Kafka RecordSet");
        ERR_INVALID_RECORD
    })?;
    if payloads.is_empty() {
        return Ok(0);
    }
    let mut rows = Vec::with_capacity(payloads.len());
    for raw in payloads {
        let val: Value = serde_json::from_slice(&raw).map_err(|e| {
            warn!(%topic, error = %e, "Kafka record is not valid JSON");
            ERR_INVALID_RECORD
        })?;
        rows.push(val);
    }
    match pipeline.ingest_json(bearer, &table, &rows).await {
        Ok(ack) => Ok(ack.durable_offset.saturating_sub(ack.rows_committed as u64)),
        Err(PipelineError::Auth(_)) => Err(ERR_TOPIC_AUTHORIZATION_FAILED),
        Err(PipelineError::TableNotFound(_)) => Err(ERR_UNKNOWN_TOPIC_OR_PARTITION),
        Err(e) => {
            warn!(%topic, error = %e, "Kafka ingest failed");
            Err(ERR_INVALID_RECORD)
        }
    }
}

/// Decode a Kafka RecordBatch v2, legacy MessageSet v0/v1, or raw JSON/NDJSON payload into record values.
pub fn decode_kafka_record_set(bytes: &[u8]) -> Result<Vec<Vec<u8>>, std::io::Error> {
    if bytes.is_empty() {
        return Ok(vec![]);
    }
    // Kafka RecordBatch v2 header is >= 61 bytes with magic byte = 2 at offset 16.
    if bytes.len() >= 61 && bytes[16] == 2 {
        let attrs = i16::from_be_bytes(
            bytes[21..23]
                .try_into()
                .map_err(|_| std::io::Error::other("bad attributes"))?,
        );
        let compression = attrs & 0x07;
        let count = i32::from_be_bytes(
            bytes[57..61]
                .try_into()
                .map_err(|_| std::io::Error::other("bad count"))?,
        );
        if count < 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "negative Kafka RecordBatch record count",
            ));
        }
        let raw_records = &bytes[61..];
        let decompressed: Vec<u8> = decompress_kafka_bytes(compression, raw_records)?;

        let mut cur = Cursor::new(&decompressed);
        let mut records = Vec::with_capacity((count as usize).min(1024));
        for _ in 0..count {
            let _record_len = cur.read_varint_zigzag()?;
            let _attrs = cur.read_u8()?;
            let _ts_delta = cur.read_varint_zigzag()?;
            let _off_delta = cur.read_varint_zigzag()?;
            let key_len = cur.read_varint_zigzag()?;
            if key_len > 0 {
                cur.skip(key_len as usize)?;
            }
            let val_len = cur.read_varint_zigzag()?;
            if val_len >= 0 {
                let val = cur.read_exact_slice(val_len as usize)?;
                records.push(val.to_vec());
            }
            let hdr_count = cur.read_varint_zigzag()?;
            for _ in 0..hdr_count.clamp(0, 1024) {
                let hk_len = cur.read_varint_zigzag()?;
                if hk_len > 0 {
                    cur.skip(hk_len as usize)?;
                }
                let hv_len = cur.read_varint_zigzag()?;
                if hv_len > 0 {
                    cur.skip(hv_len as usize)?;
                }
            }
        }
        return Ok(records);
    }

    // Legacy Kafka MessageSet (magic = 0 or 1 at offset 16: offset i64 + size i32 + crc i32 + magic u8).
    if bytes.len() >= 26 && (bytes[16] == 0 || bytes[16] == 1) {
        return decode_kafka_message_set(bytes, 0);
    }

    // Fallback: raw JSON / NDJSON payload
    if let Ok(val) = serde_json::from_slice::<Value>(bytes) {
        if let Some(arr) = val.as_array() {
            return Ok(arr
                .iter()
                .filter_map(|v| serde_json::to_vec(v).ok())
                .collect());
        }
        return Ok(vec![bytes.to_vec()]);
    }

    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!(
            "unrecognized Kafka RecordSet encoding (len={})",
            bytes.len()
        ),
    ))
}

fn decompress_kafka_bytes(compression: i16, raw: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    match compression {
        0 => Ok(raw.to_vec()),
        1 => {
            let mut dec = GzDecoder::new(raw);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)?;
            Ok(out)
        }
        2 => snap::raw::Decoder::new()
            .decompress_vec(raw)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e)),
        3 => zstd::stream::decode_all(raw),
        other => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unsupported Kafka compression codec {other}"),
        )),
    }
}

fn decode_kafka_message_set(bytes: &[u8], depth: u8) -> Result<Vec<Vec<u8>>, std::io::Error> {
    if depth > 2 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "nested Kafka MessageSet exceeds maximum compression depth",
        ));
    }
    let mut cur = Cursor::new(bytes);
    let mut records = Vec::new();
    while cur.pos < bytes.len() {
        if bytes.len() - cur.pos < 12 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated Kafka MessageSet entry header",
            ));
        }
        let _offset = cur.read_exact_slice(8)?;
        let msg_size = cur.read_i32()?;
        if msg_size < 14 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid Kafka MessageSet message size",
            ));
        }
        let msg_bytes = cur.read_exact_slice(msg_size as usize)?;
        let mut mcur = Cursor::new(msg_bytes);
        let _crc = mcur.read_i32()?;
        let magic = mcur.read_u8()?;
        let attrs = mcur.read_u8()?;
        if magic == 1 {
            let _timestamp = mcur.read_exact_slice(8)?;
        } else if magic != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("unsupported Kafka MessageSet magic byte {magic}"),
            ));
        }
        let key_len = mcur.read_i32()?;
        if key_len > 0 {
            mcur.skip(key_len as usize)?;
        }
        let val_len = mcur.read_i32()?;
        if val_len >= 0 {
            let val = mcur.read_exact_slice(val_len as usize)?;
            let compression = i16::from(attrs & 0x07);
            if compression == 0 {
                records.push(val.to_vec());
            } else {
                let inner = decompress_kafka_bytes(compression, val)?;
                records.extend(decode_kafka_message_set(&inner, depth + 1)?);
            }
        }
    }
    Ok(records)
}

/// Encode a single Kafka RecordBatch (magic = 2) containing JSON message values.
pub fn encode_kafka_record_batch(records: &[Vec<u8>]) -> Vec<u8> {
    encode_kafka_record_batch_with_codec(records, false)
}

/// Encode a single Kafka RecordBatch (magic = 2) with optional gzip compression (`attributes = 1`).
pub fn encode_kafka_record_batch_gzip(records: &[Vec<u8>]) -> Vec<u8> {
    encode_kafka_record_batch_with_codec(records, true)
}

fn encode_kafka_record_batch_with_codec(records: &[Vec<u8>], gzip: bool) -> Vec<u8> {
    let mut rec_buf = BytesMut::new();
    for (idx, payload) in records.iter().enumerate() {
        let mut single = BytesMut::new();
        single.put_u8(0); // attributes
        write_varint_zigzag(&mut single, 0); // timestamp delta
        write_varint_zigzag(&mut single, idx as i64); // offset delta
        write_varint_zigzag(&mut single, -1); // null key
        write_varint_zigzag(&mut single, payload.len() as i64);
        single.extend_from_slice(payload);
        write_varint_zigzag(&mut single, 0); // 0 headers

        write_varint_zigzag(&mut rec_buf, single.len() as i64);
        rec_buf.extend_from_slice(&single);
    }

    let (attrs, body_bytes): (i16, Vec<u8>) = if gzip {
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        use std::io::Write;
        let _ = enc.write_all(&rec_buf);
        let compressed = enc.finish().unwrap_or_else(|_| rec_buf.to_vec());
        (1, compressed)
    } else {
        (0, rec_buf.to_vec())
    };

    let batch_length = 49 + body_bytes.len(); // bytes after batchLength field
    let mut out = BytesMut::with_capacity(12 + batch_length);
    out.put_i64(0); // baseOffset
    out.put_i32(batch_length as i32);
    out.put_i32(0); // partitionLeaderEpoch
    out.put_u8(2); // magic = 2
    out.put_u32(0); // crc (unvalidated in local mode)
    out.put_i16(attrs);
    out.put_i32((records.len().saturating_sub(1)) as i32); // lastOffsetDelta
    out.put_i64(0); // firstTimestamp
    out.put_i64(0); // maxTimestamp
    out.put_i64(-1); // producerId
    out.put_i16(-1); // producerEpoch
    out.put_i32(-1); // baseSequence
    out.put_i32(records.len() as i32);
    out.extend_from_slice(&body_bytes);
    out.to_vec()
}

fn write_api_versions_body(buf: &mut BytesMut, api_version: i16) {
    buf.put_i16(ERR_NONE);
    let versions: &[(i16, i16, i16)] = &[
        (API_KEY_PRODUCE, 0, 7),
        (API_KEY_METADATA, 0, 4),
        (API_KEY_SASL_HANDSHAKE, 0, 1),
        (API_KEY_API_VERSIONS, 0, 2),
        (API_KEY_INIT_PRODUCER_ID, 0, 1),
        (API_KEY_SASL_AUTHENTICATE, 0, 1),
    ];
    buf.put_i32(versions.len() as i32);
    for &(key, min_v, max_v) in versions {
        buf.put_i16(key);
        buf.put_i16(min_v);
        buf.put_i16(max_v);
    }
    if api_version >= 1 {
        buf.put_i32(0); // throttle_time_ms
    }
}

fn extract_oauthbearer_token(raw: &str) -> Option<String> {
    if let Some(idx) = raw.find("auth=Bearer ") {
        let rest = &raw[idx + "auth=Bearer ".len()..];
        let tok = rest.split('\x01').next().unwrap_or(rest).trim();
        return Some(tok.to_string());
    }
    if let Some(rest) = raw.strip_prefix("Bearer ") {
        return Some(rest.trim().to_string());
    }
    let trimmed = raw.trim_matches('\x01').trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn extract_sasl_plain_token(raw: &str) -> Option<String> {
    // SASL PLAIN format: [authzid]\0<username>\0<password>
    let mut parts = raw.split('\0');
    let _authzid = parts.next()?;
    let _username = parts.next()?;
    let password = parts.next()?.trim();
    if password.is_empty() {
        None
    } else {
        Some(password.to_string())
    }
}

async fn write_framed(stream: &mut TcpStream, body: &[u8]) -> Result<(), std::io::Error> {
    stream.write_all(&(body.len() as i32).to_be_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

fn write_string(buf: &mut BytesMut, s: &str) {
    buf.put_i16(s.len() as i16);
    buf.extend_from_slice(s.as_bytes());
}

fn write_nullable_string(buf: &mut BytesMut, s: Option<&str>) {
    match s {
        Some(v) => write_string(buf, v),
        None => buf.put_i16(-1),
    }
}

fn write_bytes(buf: &mut BytesMut, b: &[u8]) {
    buf.put_i32(b.len() as i32);
    buf.extend_from_slice(b);
}

fn write_varint_zigzag(buf: &mut BytesMut, v: i64) {
    let mut zz = ((v << 1) ^ (v >> 63)) as u64;
    loop {
        if (zz & !0x7f) == 0 {
            buf.put_u8(zz as u8);
            break;
        }
        buf.put_u8(((zz & 0x7f) as u8) | 0x80);
        zz >>= 7;
    }
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_exact_slice(&mut self, len: usize) -> Result<&'a [u8], std::io::Error> {
        if len > self.buf.len().saturating_sub(self.pos) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated kafka frame",
            ));
        }
        let s = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(s)
    }

    fn skip(&mut self, len: usize) -> Result<(), std::io::Error> {
        let _ = self.read_exact_slice(len)?;
        Ok(())
    }

    fn read_u8(&mut self) -> Result<u8, std::io::Error> {
        Ok(self.read_exact_slice(1)?[0])
    }

    fn read_i16(&mut self) -> Result<i16, std::io::Error> {
        let b: [u8; 2] = self
            .read_exact_slice(2)?
            .try_into()
            .map_err(|_| std::io::Error::other("i16"))?;
        Ok(i16::from_be_bytes(b))
    }

    fn read_i32(&mut self) -> Result<i32, std::io::Error> {
        let b: [u8; 4] = self
            .read_exact_slice(4)?
            .try_into()
            .map_err(|_| std::io::Error::other("i32"))?;
        Ok(i32::from_be_bytes(b))
    }

    fn read_string(&mut self) -> Result<String, std::io::Error> {
        let len = self.read_i16()?;
        if len < 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "unexpected null kafka string",
            ));
        }
        let bytes = self.read_exact_slice(len as usize)?;
        Ok(String::from_utf8_lossy(bytes).to_string())
    }

    fn read_nullable_string(&mut self) -> Result<Option<String>, std::io::Error> {
        let len = self.read_i16()?;
        if len < 0 {
            return Ok(None);
        }
        let bytes = self.read_exact_slice(len as usize)?;
        Ok(Some(String::from_utf8_lossy(bytes).to_string()))
    }

    fn read_bytes(&mut self) -> Result<&'a [u8], std::io::Error> {
        let len = self.read_i32()?;
        if len < 0 {
            return Ok(&[]);
        }
        self.read_exact_slice(len as usize)
    }

    fn read_nullable_bytes(&mut self) -> Result<Option<&'a [u8]>, std::io::Error> {
        let len = self.read_i32()?;
        if len < 0 {
            return Ok(None);
        }
        Ok(Some(self.read_exact_slice(len as usize)?))
    }

    fn read_varint_zigzag(&mut self) -> Result<i64, std::io::Error> {
        let mut res = 0u64;
        let mut shift = 0u32;
        loop {
            let b = self.read_u8()?;
            res |= ((b & 0x7f) as u64) << shift;
            if (b & 0x80) == 0 {
                break;
            }
            shift += 7;
            if shift >= 64 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "overflowed varint",
                ));
            }
        }
        Ok(((res >> 1) as i64) ^ (-((res & 1) as i64)))
    }
}

/// Minimal Kafka binary wire client for E2E verification (`ApiVersions`, `SASL/OAUTHBEARER`, `Metadata`, `Produce`).
pub mod client {
    use super::*;

    pub struct KafkaTestProducer {
        stream: TcpStream,
        corr: i32,
    }

    impl KafkaTestProducer {
        pub async fn connect(addr: SocketAddr) -> Result<Self, std::io::Error> {
            let stream = TcpStream::connect(addr).await?;
            Ok(Self { stream, corr: 1 })
        }

        async fn roundtrip(
            &mut self,
            api_key: i16,
            api_version: i16,
            body: &[u8],
        ) -> Result<Vec<u8>, std::io::Error> {
            let corr = self.corr;
            self.corr += 1;
            let mut req = BytesMut::new();
            req.put_i16(api_key);
            req.put_i16(api_version);
            req.put_i32(corr);
            write_nullable_string(&mut req, Some("zerobus-kafka-test"));
            req.extend_from_slice(body);
            write_framed(&mut self.stream, &req).await?;

            let mut len_buf = [0u8; 4];
            self.stream.read_exact(&mut len_buf).await?;
            let len = i32::from_be_bytes(len_buf) as usize;
            let mut resp = vec![0u8; len];
            self.stream.read_exact(&mut resp).await?;
            Ok(resp)
        }

        pub async fn api_versions(&mut self) -> Result<i16, std::io::Error> {
            let resp = self.roundtrip(API_KEY_API_VERSIONS, 1, &[]).await?;
            let mut cur = Cursor::new(&resp);
            let _corr = cur.read_i32()?;
            cur.read_i16()
        }

        pub async fn authenticate_oauthbearer(&mut self, jwt: &str) -> Result<i16, std::io::Error> {
            let mut hs = BytesMut::new();
            write_string(&mut hs, "OAUTHBEARER");
            let hs_resp = self.roundtrip(API_KEY_SASL_HANDSHAKE, 1, &hs).await?;
            let mut cur = Cursor::new(&hs_resp);
            let _corr = cur.read_i32()?;
            let err = cur.read_i16()?;
            if err != ERR_NONE {
                return Ok(err);
            }

            let sasl_payload = format!("n,,\x01auth=Bearer {jwt}\x01\x01");
            let mut auth = BytesMut::new();
            write_bytes(&mut auth, sasl_payload.as_bytes());
            let auth_resp = self.roundtrip(API_KEY_SASL_AUTHENTICATE, 0, &auth).await?;
            let mut acur = Cursor::new(&auth_resp);
            let _corr = acur.read_i32()?;
            acur.read_i16()
        }

        pub async fn metadata_partitions(&mut self, topic: &str) -> Result<i16, std::io::Error> {
            let mut body = BytesMut::new();
            body.put_i32(1);
            write_string(&mut body, topic);
            body.put_u8(0);
            let resp = self.roundtrip(API_KEY_METADATA, 4, &body).await?;
            let mut cur = Cursor::new(&resp);
            let _corr = cur.read_i32()?;
            let _throttle = cur.read_i32()?;
            let broker_cnt = cur.read_i32()?;
            for _ in 0..broker_cnt {
                let _node = cur.read_i32()?;
                let _host = cur.read_string()?;
                let _port = cur.read_i32()?;
                let _rack = cur.read_nullable_string()?;
            }
            let _cluster = cur.read_nullable_string()?;
            let _ctrl = cur.read_i32()?;
            let _topic_cnt = cur.read_i32()?;
            cur.read_i16()
        }

        pub async fn init_producer_id(&mut self) -> Result<(i16, i64), std::io::Error> {
            let mut body = BytesMut::new();
            write_nullable_string(&mut body, None);
            body.put_i32(60_000);
            let resp = self.roundtrip(API_KEY_INIT_PRODUCER_ID, 0, &body).await?;
            let mut cur = Cursor::new(&resp);
            let _corr = cur.read_i32()?;
            let _throttle = cur.read_i32()?;
            let err = cur.read_i16()?;
            let pid = i64::from_be_bytes(
                cur.read_exact_slice(8)?
                    .try_into()
                    .map_err(|_| std::io::Error::other("producer_id"))?,
            );
            Ok((err, pid))
        }

        pub async fn produce_json(
            &mut self,
            topic: &str,
            records: &[Vec<u8>],
        ) -> Result<(i16, i64), std::io::Error> {
            self.produce_batch(topic, &encode_kafka_record_batch(records))
                .await
        }

        pub async fn produce_json_gzip(
            &mut self,
            topic: &str,
            records: &[Vec<u8>],
        ) -> Result<(i16, i64), std::io::Error> {
            self.produce_batch(topic, &encode_kafka_record_batch_gzip(records))
                .await
        }

        async fn produce_batch(
            &mut self,
            topic: &str,
            record_batch: &[u8],
        ) -> Result<(i16, i64), std::io::Error> {
            let mut body = BytesMut::new();
            write_nullable_string(&mut body, None); // transactional_id
            body.put_i16(1); // acks = 1
            body.put_i32(5000); // timeout_ms
            body.put_i32(1); // 1 topic
            write_string(&mut body, topic);
            body.put_i32(1); // 1 partition
            body.put_i32(0); // partition 0
            write_bytes(&mut body, record_batch);

            let resp = self.roundtrip(API_KEY_PRODUCE, 5, &body).await?;
            let mut cur = Cursor::new(&resp);
            let _corr = cur.read_i32()?;
            let _t_cnt = cur.read_i32()?;
            let _t_name = cur.read_string()?;
            let _p_cnt = cur.read_i32()?;
            let _part = cur.read_i32()?;
            let err = cur.read_i16()?;
            let base_offset = i64::from_be_bytes(
                cur.read_exact_slice(8)?
                    .try_into()
                    .map_err(|_| std::io::Error::other("offset"))?,
            );
            Ok((err, base_offset))
        }
    }
}
