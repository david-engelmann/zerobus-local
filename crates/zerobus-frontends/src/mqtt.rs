use std::net::SocketAddr;
use std::sync::Arc;

use bytes::{BufMut, BytesMut};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tracing::{debug, warn};
use zerobus_proto::TableIdentifier;

use crate::pipeline::{IngestPipeline, PipelineError};

const PKT_CONNECT: u8 = 1;
const PKT_CONNACK: u8 = 2;
const PKT_PUBLISH: u8 = 3;
const PKT_PUBACK: u8 = 4;
const PKT_PINGREQ: u8 = 12;
const PKT_PINGRESP: u8 = 13;
const PKT_DISCONNECT: u8 = 14;

const REASON_SUCCESS: u8 = 0x00;
const REASON_NOT_AUTHORIZED: u8 = 0x87;
const REASON_TOPIC_NAME_INVALID: u8 = 0x90;
const REASON_PAYLOAD_FORMAT_INVALID: u8 = 0x99;

/// Serve the MQTT v5.0 publish frontend routing messages to Unity Catalog Delta tables.
pub async fn serve_mqtt(
    listener: TcpListener,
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
                        warn!(error = %e, "MQTT accept error");
                        continue;
                    }
                };
                let pipe = Arc::clone(&pipeline);
                tokio::spawn(async move {
                    if let Err(e) = handle_mqtt_conn(stream, pipe).await {
                        debug!(%peer, error = %e, "MQTT connection closed");
                    }
                });
            }
        }
    }
    Ok(())
}

async fn handle_mqtt_conn(
    mut stream: TcpStream,
    pipeline: Arc<IngestPipeline>,
) -> Result<(), std::io::Error> {
    let mut bearer_token: Option<String> = None;

    loop {
        let Some((header, payload)) = read_mqtt_packet(&mut stream).await? else {
            return Ok(());
        };
        let pkt_type = header >> 4;
        match pkt_type {
            PKT_CONNECT => {
                let (token, auth_ok) = parse_connect_v5(&payload, &pipeline);
                bearer_token = token;
                let reason = if auth_ok {
                    REASON_SUCCESS
                } else {
                    REASON_NOT_AUTHORIZED
                };
                // MQTT v5 CONNACK: flags=0, reason, properties_len=0
                let ack = [PKT_CONNACK << 4, 3, 0x00, reason, 0x00];
                stream.write_all(&ack).await?;
                stream.flush().await?;
                if !auth_ok {
                    return Ok(());
                }
            }
            PKT_PUBLISH => {
                let qos = (header >> 1) & 0x03;
                let (topic, packet_id, body) = parse_publish_v5(&payload, qos)?;
                let reason =
                    handle_mqtt_publish(&pipeline, bearer_token.as_deref(), &topic, body).await;
                if qos == 1 {
                    let pid = packet_id.unwrap_or(0);
                    let mut puback = BytesMut::new();
                    puback.put_u8(PKT_PUBACK << 4);
                    puback.put_u8(4); // remaining length
                    puback.put_u16(pid);
                    puback.put_u8(reason);
                    puback.put_u8(0); // 0 properties
                    stream.write_all(&puback).await?;
                    stream.flush().await?;
                }
            }
            PKT_PINGREQ => {
                stream.write_all(&[PKT_PINGRESP << 4, 0]).await?;
                stream.flush().await?;
            }
            PKT_DISCONNECT => return Ok(()),
            _ => {}
        }
    }
}

async fn handle_mqtt_publish(
    pipeline: &IngestPipeline,
    bearer: Option<&str>,
    topic: &str,
    body: &[u8],
) -> u8 {
    let normalized = topic.trim_matches('/').replace('/', ".");
    let Ok(table) = TableIdentifier::parse(&normalized) else {
        return REASON_TOPIC_NAME_INVALID;
    };
    let rows: Vec<Value> = match serde_json::from_slice::<Value>(body) {
        Ok(Value::Array(arr)) => arr,
        Ok(v) if v.is_object() => vec![v],
        _ => return REASON_PAYLOAD_FORMAT_INVALID,
    };
    match pipeline.ingest_json(bearer, &table, &rows).await {
        Ok(_) => REASON_SUCCESS,
        Err(PipelineError::Auth(_)) => REASON_NOT_AUTHORIZED,
        Err(PipelineError::TableNotFound(_)) => REASON_TOPIC_NAME_INVALID,
        Err(_) => REASON_PAYLOAD_FORMAT_INVALID,
    }
}

/// Parse a single MQTT fixed-header + remaining-length frame into `(header_byte, variable_header_and_payload)`.
pub fn parse_mqtt_packet(bytes: &[u8]) -> Result<(u8, &[u8]), std::io::Error> {
    if bytes.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "empty MQTT packet",
        ));
    }
    let header = bytes[0];
    let mut pos = 1usize;
    let rem_len = read_var_int(bytes, &mut pos)?;
    if rem_len > bytes.len().saturating_sub(pos) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "truncated MQTT packet payload",
        ));
    }
    Ok((header, &bytes[pos..pos + rem_len]))
}

/// Extract the MQTT v5/v3.1.1 CONNECT credentials token (`password` preferred, else `username`).
pub fn parse_mqtt_connect_credentials(payload: &[u8]) -> Option<String> {
    let mut pos = 0usize;
    let proto = read_utf8_str(payload, &mut pos).ok()?;
    if proto != "MQTT" || payload.len().saturating_sub(pos) < 4 {
        return None;
    }
    let level = payload[pos];
    let connect_flags = payload[pos + 1];
    pos += 4; // level + flags + keep_alive(2)

    if level == 5 {
        let prop_len = read_var_int(payload, &mut pos).ok()?;
        if prop_len > payload.len().saturating_sub(pos) {
            return None;
        }
        pos += prop_len;
    }
    // Client ID
    let _client_id = read_utf8_str(payload, &mut pos).ok()?;
    // Will flag (bit 2)
    if (connect_flags & 0x04) != 0 {
        if level == 5 {
            let will_props = read_var_int(payload, &mut pos).ok()?;
            pos = pos.saturating_add(will_props).min(payload.len());
        }
        let _ = read_utf8_str(payload, &mut pos);
        let _ = read_bin(payload, &mut pos);
    }
    let username = if (connect_flags & 0x80) != 0 {
        read_utf8_str(payload, &mut pos).ok()
    } else {
        None
    };
    let password = if (connect_flags & 0x40) != 0 {
        read_bin(payload, &mut pos)
            .ok()
            .map(|b| String::from_utf8_lossy(b).to_string())
    } else {
        None
    };

    password.or(username)
}

fn parse_connect_v5(payload: &[u8], pipeline: &IngestPipeline) -> (Option<String>, bool) {
    let token = parse_mqtt_connect_credentials(payload);
    if token.is_none() && payload.is_empty() {
        return (None, false);
    }
    // Verify the header begins with valid "MQTT" protocol name before accepting unauthenticated connect
    let mut pos = 0usize;
    if read_utf8_str(payload, &mut pos).ok().as_deref() != Some("MQTT") {
        return (None, false);
    }
    if !pipeline.auth.require_auth() {
        return (token, true);
    }
    let ok = pipeline.auth.authenticate_bearer(token.as_deref()).is_ok();
    (token, ok)
}

/// Parse an MQTT v5.0 PUBLISH packet payload into `(topic, packet_id, body)`.
pub fn parse_publish_v5(
    payload: &[u8],
    qos: u8,
) -> Result<(String, Option<u16>, &[u8]), std::io::Error> {
    let mut pos = 0usize;
    let topic = read_utf8_str(payload, &mut pos)?;
    let packet_id = if qos > 0 {
        if payload.len().saturating_sub(pos) < 2 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated MQTT packet_id",
            ));
        }
        let pid = u16::from_be_bytes([payload[pos], payload[pos + 1]]);
        pos += 2;
        Some(pid)
    } else {
        None
    };
    let prop_len = read_var_int(payload, &mut pos)?;
    if prop_len > payload.len().saturating_sub(pos) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid MQTT v5 properties length",
        ));
    }
    pos += prop_len;
    Ok((topic, packet_id, &payload[pos..]))
}

async fn read_mqtt_packet(stream: &mut TcpStream) -> Result<Option<(u8, Vec<u8>)>, std::io::Error> {
    let mut header = [0u8; 1];
    match stream.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }

    let mut mult = 1usize;
    let mut rem_len = 0usize;
    loop {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b).await?;
        rem_len += ((b[0] & 0x7f) as usize) * mult;
        if (b[0] & 0x80) == 0 {
            break;
        }
        mult *= 128;
        if mult > 128 * 128 * 128 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "malformed MQTT remaining length",
            ));
        }
    }

    let mut payload = vec![0u8; rem_len];
    stream.read_exact(&mut payload).await?;
    Ok(Some((header[0], payload)))
}

fn read_utf8_str(buf: &[u8], pos: &mut usize) -> Result<String, std::io::Error> {
    let bytes = read_bin(buf, pos)?;
    Ok(String::from_utf8_lossy(bytes).to_string())
}

fn read_bin<'a>(buf: &'a [u8], pos: &mut usize) -> Result<&'a [u8], std::io::Error> {
    if buf.len().saturating_sub(*pos) < 2 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "truncated MQTT length",
        ));
    }
    let len = u16::from_be_bytes([buf[*pos], buf[*pos + 1]]) as usize;
    *pos += 2;
    if len > buf.len().saturating_sub(*pos) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "truncated MQTT binary field",
        ));
    }
    let slice = &buf[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

fn read_var_int(buf: &[u8], pos: &mut usize) -> Result<usize, std::io::Error> {
    let mut mult = 1usize;
    let mut val = 0usize;
    loop {
        if *pos >= buf.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated MQTT varint",
            ));
        }
        let b = buf[*pos];
        *pos += 1;
        val += ((b & 0x7f) as usize) * mult;
        if (b & 0x80) == 0 {
            return Ok(val);
        }
        if mult >= 128 * 128 * 128 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "malformed MQTT variable byte integer",
            ));
        }
        mult *= 128;
    }
}

fn write_var_int(buf: &mut BytesMut, mut val: usize) {
    loop {
        let mut encoded = (val % 128) as u8;
        val /= 128;
        if val > 0 {
            encoded |= 0x80;
        }
        buf.put_u8(encoded);
        if val == 0 {
            break;
        }
    }
}

fn write_mqtt_str(buf: &mut BytesMut, s: &str) {
    buf.put_u16(s.len() as u16);
    buf.extend_from_slice(s.as_bytes());
}

/// Minimal MQTT v5.0 client for offline integration testing.
pub mod client {
    use super::*;

    pub struct MqttV5TestClient {
        stream: TcpStream,
        next_packet_id: u16,
    }

    impl MqttV5TestClient {
        pub async fn connect_with_jwt(
            addr: SocketAddr,
            client_id: &str,
            jwt: Option<&str>,
        ) -> Result<(Self, u8), std::io::Error> {
            let mut stream = TcpStream::connect(addr).await?;
            let mut body = BytesMut::new();
            write_mqtt_str(&mut body, "MQTT");
            body.put_u8(5); // protocol level = 5 (MQTT v5)
            let flags = if jwt.is_some() { 0x42 } else { 0x02 }; // CleanStart + optional Password
            body.put_u8(flags);
            body.put_u16(30); // keep_alive
            body.put_u8(0); // 0 connect properties
            write_mqtt_str(&mut body, client_id);
            if let Some(tok) = jwt {
                write_mqtt_str(&mut body, tok);
            }

            let mut pkt = BytesMut::new();
            pkt.put_u8(PKT_CONNECT << 4);
            write_var_int(&mut pkt, body.len());
            pkt.extend_from_slice(&body);
            stream.write_all(&pkt).await?;
            stream.flush().await?;

            let (_, ack) = read_mqtt_packet(&mut stream)
                .await?
                .ok_or_else(|| std::io::Error::other("missing CONNACK"))?;
            let reason = ack.get(1).copied().unwrap_or(0xff);
            Ok((
                Self {
                    stream,
                    next_packet_id: 1,
                },
                reason,
            ))
        }

        pub async fn publish_qos1(
            &mut self,
            topic: &str,
            payload: &[u8],
        ) -> Result<u8, std::io::Error> {
            let pid = self.next_packet_id;
            self.next_packet_id = self.next_packet_id.wrapping_add(1).max(1);

            let mut body = BytesMut::new();
            write_mqtt_str(&mut body, topic);
            body.put_u16(pid);
            body.put_u8(0); // 0 publish properties
            body.extend_from_slice(payload);

            let mut pkt = BytesMut::new();
            pkt.put_u8((PKT_PUBLISH << 4) | 0x02); // QoS 1
            write_var_int(&mut pkt, body.len());
            pkt.extend_from_slice(&body);
            self.stream.write_all(&pkt).await?;
            self.stream.flush().await?;

            let (_, ack) = read_mqtt_packet(&mut self.stream)
                .await?
                .ok_or_else(|| std::io::Error::other("missing PUBACK"))?;
            Ok(ack.get(2).copied().unwrap_or(0xff))
        }

        pub async fn disconnect(mut self) -> Result<(), std::io::Error> {
            self.stream.write_all(&[PKT_DISCONNECT << 4, 0]).await?;
            self.stream.flush().await
        }
    }
}
