//! The one call an apiserver makes to Karavel's etcd door that none of the
//! Kubernetes paths does: delete an object if it is still at the version that
//! was read. One gRPC call on a connection of its own, written out like `http`
//! is, so that it is plain what was sent and what a missing answer means.

use crate::http::Failed;
use karavel_gateway::etcd::pb::etcdserverpb::{compare, request_op, Compare, DeleteRangeRequest, RequestOp, TxnRequest, TxnResponse};
use prost::Message;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

// HTTP/2 frame types and flags.
const DATA: u8 = 0;
const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const SETTINGS: u8 = 4;
const GOAWAY: u8 = 7;
const END_STREAM: u8 = 1;
const END_HEADERS: u8 = 4;
const ACK: u8 = 1;

fn frame(out: &mut Vec<u8>, kind: u8, flags: u8, stream: u32, body: &[u8]) {
    out.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
    out.extend([kind, flags]);
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(body);
}

/// Whether the object at `key` was at version `rv`, and so is deleted now.
pub fn delete_at(addr: &str, key: &str, rv: u64, patience: Duration) -> Result<bool, Failed> {
    let addr: SocketAddr = addr.parse().expect("address");
    let mut s = TcpStream::connect_timeout(&addr, patience).map_err(|_| Failed::NotSent)?;
    s.set_read_timeout(Some(patience)).map_err(|_| Failed::NotSent)?;
    let delete = DeleteRangeRequest { key: key.into(), ..Default::default() };
    let txn = TxnRequest {
        compare: vec![Compare {
            result: compare::CompareResult::Equal as i32,
            target: compare::CompareTarget::Mod as i32,
            key: key.into(),
            target_union: Some(compare::TargetUnion::ModRevision(rv as i64)),
            ..Default::default()
        }],
        success: vec![RequestOp { request: Some(request_op::Request::RequestDeleteRange(delete)) }],
        failure: vec![],
    };
    exchange(&mut s, &txn.encode_to_vec()).map_err(|_| Failed::Lost)
}

fn exchange(s: &mut TcpStream, message: &[u8]) -> io::Result<bool> {
    let bad = |w: &str| io::Error::new(io::ErrorKind::InvalidData, w.to_string());
    let mut head = Vec::new();
    for (k, v) in [
        (":method", "POST"),
        (":scheme", "http"),
        (":path", "/etcdserverpb.KV/Txn"),
        (":authority", "sim"),
        ("content-type", "application/grpc"),
        ("te", "trailers"),
    ] {
        // A literal, not to be remembered; both lengths are below 127.
        head.extend([0, k.len() as u8]);
        head.extend_from_slice(k.as_bytes());
        head.push(v.len() as u8);
        head.extend_from_slice(v.as_bytes());
    }
    let mut body = vec![0];
    body.extend_from_slice(&(message.len() as u32).to_be_bytes());
    body.extend_from_slice(message);
    let mut out = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    frame(&mut out, SETTINGS, 0, 0, &[]);
    frame(&mut out, HEADERS, END_HEADERS, 1, &head);
    frame(&mut out, DATA, END_STREAM, 1, &body);
    s.write_all(&out)?;

    // An error comes as headers alone, so what the headers say need not be
    // read: either there is a whole message, or nothing is known.
    let mut got = Vec::new();
    loop {
        let mut h = [0; 9];
        s.read_exact(&mut h)?;
        let len = u32::from_be_bytes([0, h[0], h[1], h[2]]) as usize;
        let (kind, flags) = (h[3], h[4]);
        let mut b = vec![0; len];
        s.read_exact(&mut b)?;
        match kind {
            SETTINGS if flags & ACK == 0 => {
                let mut ack = Vec::new();
                frame(&mut ack, SETTINGS, ACK, 0, &[]);
                s.write_all(&ack)?;
            }
            DATA => got.extend_from_slice(&b),
            RST_STREAM | GOAWAY => return Err(bad("turned away")),
            _ => {}
        }
        if matches!(kind, DATA | HEADERS) && flags & END_STREAM != 0 {
            let m = got.get(5..).ok_or_else(|| bad("no message"))?;
            return Ok(TxnResponse::decode(m).map_err(|_| bad("message"))?.succeeded);
        }
    }
}
