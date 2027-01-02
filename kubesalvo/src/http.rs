//! A small blocking HTTP/1.1 client over `std::net`, one connection to a
//! server, kept open. Written out rather than taken from a crate so that what
//! a timeout means is plain: the request may or may not have been carried out.

use serde_json::Value;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

pub struct Client {
    addr: SocketAddr,
    timeout: Duration,
    conn: Option<BufReader<TcpStream>>,
}

pub struct Answer {
    pub status: u16,
    pub body: Value,
}

pub enum Failed {
    /// Nothing was sent: the server cannot have acted on it.
    NotSent,
    /// No answer came. What became of the request is not known.
    Lost,
}

impl Client {
    pub fn new(addr: &str, timeout: Duration) -> Client {
        Client { addr: addr.parse().expect("address"), timeout, conn: None }
    }

    /// Wait this long for answers from now on.
    pub fn patience(&mut self, timeout: Duration) {
        if self.timeout != timeout {
            self.timeout = timeout;
            if let Some(c) = &self.conn {
                let _ = c.get_ref().set_read_timeout(Some(timeout));
            }
        }
    }

    pub fn call(&mut self, method: &str, path: &str, ctype: &str, body: Option<&Value>) -> Result<Answer, Failed> {
        if self.conn.is_none() {
            let s = TcpStream::connect_timeout(&self.addr, self.timeout).map_err(|_| Failed::NotSent)?;
            s.set_read_timeout(Some(self.timeout)).map_err(|_| Failed::NotSent)?;
            self.conn = Some(BufReader::new(s));
        }
        let c = self.conn.as_mut().unwrap();
        let payload = body.map(|b| b.to_string()).unwrap_or_default();
        let r = exchange(c, method, path, ctype, &payload);
        if r.is_err() {
            self.conn = None;
        }
        r.map_err(|_| Failed::Lost)
    }
}

fn exchange(c: &mut BufReader<TcpStream>, method: &str, path: &str, ctype: &str, body: &str) -> io::Result<Answer> {
    let bad = |w: &str| io::Error::new(io::ErrorKind::InvalidData, w.to_string());
    let mut req = format!("{method} {path} HTTP/1.1\r\nhost: sim\r\naccept: application/json\r\n");
    if !body.is_empty() {
        req.push_str(&format!("content-type: {ctype}\r\n"));
    }
    req.push_str(&format!("content-length: {}\r\n\r\n{body}", body.len()));
    c.get_mut().write_all(req.as_bytes())?;

    let mut line = String::new();
    if c.read_line(&mut line)? == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    let status = line.split(' ').nth(1).and_then(|s| s.parse().ok()).ok_or_else(|| bad("status line"))?;
    let (mut len, mut chunked) = (0usize, false);
    loop {
        line.clear();
        if c.read_line(&mut line)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let l = line.trim_end();
        if l.is_empty() {
            break;
        }
        let (k, v) = l.split_once(':').ok_or_else(|| bad("header"))?;
        match k.to_ascii_lowercase().as_str() {
            "content-length" => len = v.trim().parse().map_err(|_| bad("length"))?,
            "transfer-encoding" => chunked = v.contains("chunked"),
            _ => {}
        }
    }
    let mut raw = Vec::new();
    if chunked {
        loop {
            line.clear();
            c.read_line(&mut line)?;
            let n = usize::from_str_radix(line.trim(), 16).map_err(|_| bad("chunk"))?;
            let at = raw.len();
            raw.resize(at + n + 2, 0);
            c.read_exact(&mut raw[at..])?;
            raw.truncate(at + n);
            if n == 0 {
                break;
            }
        }
    } else {
        raw.resize(len, 0);
        c.read_exact(&mut raw)?;
    }
    let body = serde_json::from_slice(&raw).unwrap_or(Value::Null);
    Ok(Answer { status, body })
}
