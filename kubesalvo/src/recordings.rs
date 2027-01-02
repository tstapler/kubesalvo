//! What a leader knows of itself. A Karavel with the Lease recorder writes
//! down, when `KARAVEL_LEASE_TRACE` names a directory, each Lease change that
//! went to the log, what came of it, and the map it rebuilt when it began to
//! lead. That shows a fault that answers alone seldom give away: a change that
//! was logged while the leader's map, rebuilt in the meantime, still had the
//! Lease as it was before, and was then used.

use crate::check::Violation;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;

/// Where the replicas write, in the run's own directory.
pub const DIR: &str = "recordings";

struct Change {
    kind: String,
    key: String,
    /// What the Lease was to become.
    to: Value,
    /// What a map rebuilt since has for it, if one was.
    rebuilt: Option<Value>,
}

/// `None` if there are no recordings: this Karavel has no recorder.
pub fn check() -> Option<Vec<Violation>> {
    let mut files: Vec<_> = std::fs::read_dir(Path::new(DIR)).ok()?.flatten().map(|f| f.path()).collect();
    files.sort();
    let mut out = Vec::new();
    for f in &files {
        let text = std::fs::read_to_string(f).expect("recording");
        // A crash may have cut the last line short.
        let events: Vec<Value> = text.lines().filter_map(|l| serde_json::from_str(l).ok()).collect();
        one(&f.file_stem().unwrap_or_default().to_string_lossy(), &events, &mut out);
    }
    (!files.is_empty()).then_some(out)
}

fn holder(is: &Value) -> &str {
    is["holder"].as_str().unwrap_or("nobody")
}

fn one(replica: &str, events: &[Value], out: &mut Vec<Violation>) {
    let mut waiting: BTreeMap<u64, Change> = BTreeMap::new();
    for (i, e) in events.iter().enumerate() {
        let key = e["key"].as_str().unwrap_or_default();
        let id = e["id"].as_u64().unwrap_or(0);
        match e["e"].as_str().unwrap_or_default() {
            "start" => waiting.clear(),
            "lead" => {
                for c in waiting.values_mut() {
                    c.rebuilt = Some(e["leases"][&c.key]["is"].clone());
                }
            }
            "change" => {
                let kind = e["kind"].as_str().unwrap_or_default().to_string();
                waiting.insert(id, Change { kind, key: key.into(), to: e["is"].clone(), rebuilt: None });
            }
            "done" => {
                let Some(c) = waiting.remove(&id) else { continue };
                let Some(had) = c.rebuilt.filter(|had| e["answer"] == "ok" && *had != c.to) else { continue };
                // Until that map was made again, or the process was.
                let same_map = events[i + 1..].iter().take_while(|x| x["e"] != "lead" && x["e"] != "start");
                let used = same_map.filter(|x| (x["e"] == "renew" || x["e"] == "change") && x["key"] == c.key).count();
                if used > 0 {
                    let text = format!(
                        "replica {replica} logged a {} that left it with {}, at {:.3}s of its clock; its own map went on with {}, and was used {used} times",
                        c.kind,
                        holder(&c.to),
                        e["t"].as_u64().unwrap_or(0) as f64 / 1e9,
                        holder(&had),
                    );
                    out.push(Violation { rule: "logged but not in the map".into(), object: format!("Lease {}", c.key), text, ops: vec![] });
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_change_the_rebuilt_map_lacks_is_found_once_it_matters() {
        let is = |h: &str| json!({"holder": h});
        let lead = |h: &str| json!({"e": "lead", "leases": {"l": {"rv": 1, "is": is(h)}}});
        let change = json!({"e": "change", "id": 7, "kind": "modify", "key": "l", "is": is("b")});
        let done = json!({"e": "done", "id": 7, "key": "l", "answer": "ok", "t": 5});
        let renew = json!({"e": "renew", "key": "l"});
        let found = |events: &[&Value]| {
            let (mut out, events) = (Vec::new(), events.iter().map(|e| (*e).clone()).collect::<Vec<_>>());
            one("1", &events, &mut out);
            out.len()
        };
        let (a, b) = (&lead("a"), &lead("b"));
        assert_eq!(found(&[a, &change, a, &done, &renew]), 1);
        // The map was not rebuilt, has the change, was not used, or was
        // rebuilt once more before it was.
        assert_eq!(found(&[a, &change, &done, &renew]), 0);
        assert_eq!(found(&[a, &change, b, &done, &renew]), 0);
        assert_eq!(found(&[a, &change, a, &done]), 0);
        assert_eq!(found(&[a, &change, a, &done, b, &renew]), 0);
    }
}
