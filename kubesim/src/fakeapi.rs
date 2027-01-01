//! A Kubernetes API with nothing wrong with it: objects by URL, one counter
//! for versions, compare-and-swap on update, merge patch, list, delete. One
//! host, in memory. It stands in for a control plane where the thing under
//! test is on the other side of it (a controller, a database), and is the
//! control for runs on the real one.
//!
//! Not modelled: watches, validation, defaulting, admission, server-side
//! apply, status subresources, TTLs.

use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct State {
    rv: u64,
    objects: BTreeMap<String, Value>,
}

/// Serve on `port` of the calling host, for ever.
pub fn serve(port: u16) {
    let st: Arc<Mutex<State>> = Default::default();
    let l = TcpListener::bind(("0.0.0.0", port)).expect("bind");
    for c in l.incoming().flatten() {
        let st = st.clone();
        std::thread::spawn(move || {
            let _ = connection(c, &st);
        });
    }
}

fn connection(c: TcpStream, st: &Mutex<State>) -> std::io::Result<()> {
    let mut c = BufReader::new(c);
    loop {
        let (mut line, mut len) = (String::new(), 0);
        if c.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let mut parts = line.split(' ');
        let (method, url) = (parts.next().unwrap_or("").to_string(), parts.next().unwrap_or("").to_string());
        loop {
            line.clear();
            c.read_line(&mut line)?;
            if line.trim().is_empty() {
                break;
            }
            if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                len = v.trim().parse().unwrap_or(0);
            }
        }
        let mut body = vec![0; len];
        c.read_exact(&mut body)?;
        let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let (code, out) = act(&mut st.lock().unwrap(), &method, &url, body);
        let out = out.to_string();
        let head = format!("HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n", out.len());
        c.get_mut().write_all((head + &out).as_bytes())?;
    }
}

fn act(s: &mut State, method: &str, url: &str, body: Value) -> (u16, Value) {
    let fail = |code: u16, why: &str| (code, json!({"kind": "Status", "status": "Failure", "reason": why, "code": code}));
    let sent = body["metadata"]["resourceVersion"].as_str().and_then(|v| v.parse::<u64>().ok());
    let put = |s: &mut State, url: String, mut o: Value| {
        s.rv += 1;
        o["metadata"]["resourceVersion"] = json!(s.rv.to_string());
        s.objects.insert(url, o.clone());
        o
    };
    match method {
        "POST" => {
            let at = format!("{url}/{}", body["metadata"]["name"].as_str().unwrap_or(""));
            if s.objects.contains_key(&at) {
                return fail(409, "AlreadyExists");
            }
            (201, put(s, at, body))
        }
        "GET" => match s.objects.get(url) {
            Some(o) => (200, o.clone()),
            // A collection is a path somebody posts to: no trailing name.
            None => {
                let under = format!("{url}/");
                let items: Vec<&Value> =
                    s.objects.iter().filter(|(k, _)| k.strip_prefix(&under).is_some_and(|n| !n.contains('/'))).map(|(_, v)| v).collect();
                if items.is_empty() && !url.ends_with('s') {
                    return fail(404, "NotFound");
                }
                (200, json!({"kind": "List", "metadata": {"resourceVersion": s.rv.to_string()}, "items": items}))
            }
        },
        "PUT" | "PATCH" => {
            let Some(old) = s.objects.get(url) else { return fail(404, "NotFound") };
            let have = old["metadata"]["resourceVersion"].as_str().and_then(|v| v.parse::<u64>().ok());
            if sent.is_some() && sent != have {
                return fail(409, "Conflict");
            }
            let o = if method == "PUT" { body } else { patched(old.clone(), &body) };
            (200, put(s, url.to_string(), o))
        }
        "DELETE" => match s.objects.remove(url) {
            Some(o) => {
                s.rv += 1;
                (200, o)
            }
            None => fail(404, "NotFound"),
        },
        _ => fail(405, "MethodNotAllowed"),
    }
}

fn patched(mut o: Value, p: &Value) -> Value {
    let Value::Object(p) = p else { return p.clone() };
    if !o.is_object() {
        o = Value::Object(Map::new());
    }
    for (k, v) in p {
        if v.is_null() {
            o.as_object_mut().unwrap().remove(k);
        } else {
            let old = o[k].take();
            o[k] = patched(old, v);
        }
    }
    o
}
