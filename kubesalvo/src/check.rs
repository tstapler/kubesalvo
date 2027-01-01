//! What must be true of any history, whatever the store is.
//!
//! Every write carries a value of its own, so each read names the write it
//! saw. From when calls started and ended alone:
//!
//! - **Nothing confirmed is undone.** If a write was confirmed, and a later
//!   write (begun after that) was confirmed too, a read begun after that may
//!   not show the earlier one; nor an object whose delete was confirmed; nor
//!   nothing at all, unless somebody may have deleted it.
//! - **Nothing is made up.** A value read was written by somebody.
//! - **Versions go forward.** Of two reads of an object one after the other,
//!   the second has no lower `resourceVersion`.
//!
//! A call that got no answer, or a 5xx, may have been carried out at any time
//! after it began, and nothing is concluded from it. So each report is a real
//! violation; not every violation is reported (a full linearizability search
//! would find more).

use crate::kinds::KINDS;
use detsim::Ns;
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Did {
    Write,
    Delete,
    Read,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Outcome {
    Yes,
    /// Refused: it had no effect.
    No,
    Unknown,
}

#[derive(Clone, Debug, Serialize)]
pub struct Op {
    pub client: String,
    pub replica: usize,
    pub kind: usize,
    pub name: usize,
    pub did: Did,
    pub verb: &'static str,
    pub start: Ns,
    pub end: Ns,
    pub status: u16,
    pub outcome: Outcome,
    /// Write: the value written. Read: the value seen, `None` if there was no
    /// such object.
    pub value: Option<String>,
    pub rv: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct Violation {
    pub rule: String,
    pub object: String,
    pub text: String,
    /// The calls it follows from, in order.
    pub ops: Vec<Op>,
}

fn sec(n: Ns) -> String {
    format!("{:.3}s", n as f64 / 1e9)
}

fn object(o: &Op) -> String {
    format!("{} {}", KINDS[o.kind].kind, crate::kinds::name(o.name))
}

pub fn check(history: &[Op]) -> Vec<Violation> {
    let mut by: BTreeMap<(usize, usize), Vec<&Op>> = BTreeMap::new();
    for o in history {
        by.entry((o.kind, o.name)).or_default().push(o);
    }
    let mut out = Vec::new();
    for ops in by.values() {
        one(ops, &mut out);
    }
    out
}

fn one(ops: &[&Op], out: &mut Vec<Violation>) {
    let writes: BTreeMap<&str, &Op> = ops.iter().filter(|o| o.did == Did::Write).map(|o| (o.value.as_deref().unwrap(), *o)).collect();
    let mut reads: Vec<&Op> = ops.iter().filter(|o| o.did == Did::Read && o.outcome == Outcome::Yes).copied().collect();
    reads.sort_by_key(|o| (o.start, o.end));
    let confirmed = |did: Did| ops.iter().filter(move |o| o.did == did && o.outcome == Outcome::Yes).copied();
    // One report of each rule for an object is enough: the first read.
    let mut said: Vec<&str> = Vec::new();
    let mut report = |rule: &'static str, text: String, of: Vec<&Op>| {
        if !said.contains(&rule) {
            said.push(rule);
            out.push(Violation { rule: rule.into(), object: object(of[0]), text, ops: of.into_iter().cloned().collect() });
        }
    };
    for r in &reads {
        let Some(v) = &r.value else {
            let lost = confirmed(Did::Write).filter(|w| w.end < r.start).find(|w| {
                !ops.iter().any(|d| {
                    d.did == Did::Delete
                        && d.outcome != Outcome::No
                        && d.start < r.end
                        && (d.outcome == Outcome::Unknown || d.end > w.start)
                })
            });
            if let Some(w) = lost {
                let t =
                    format!("{} confirmed at {} is gone at {}, and nobody deleted it", w.value.as_ref().unwrap(), sec(w.end), sec(r.start));
                report("confirmed write lost", t, vec![w, r]);
            }
            continue;
        };
        let Some(w) = writes.get(v.as_str()) else {
            report("value nobody wrote", format!("{v} read at {}", sec(r.start)), vec![r]);
            continue;
        };
        if w.outcome == Outcome::No {
            report("refused write took effect", format!("{v} was refused ({}) and read at {}", w.status, sec(r.start)), vec![w, r]);
        }
        if w.outcome != Outcome::Yes {
            continue;
        }
        // The last one that certainly came between.
        let later = confirmed(Did::Write).chain(confirmed(Did::Delete));
        let later = later.filter(|x| w.end < x.start && x.end < r.start).max_by_key(|x| x.end);
        if let Some(x) = later {
            let (rule, what) = match x.did {
                Did::Write => ("confirmed write undone", format!("{} replaced it", x.value.as_ref().unwrap())),
                _ => ("deleted object came back", "it was deleted".to_string()),
            };
            let t = format!("read at {}: {v}, though {what}, confirmed at {}", sec(r.start), sec(x.end));
            report(rule, t, vec![w, x, r]);
        }
    }
    let mut high: Option<&Op> = None;
    for r in reads.iter().filter(|r| r.value.is_some()) {
        if let Some(h) = reads.iter().filter(|h| h.end < r.start).max_by_key(|h| h.rv) {
            high = Some(h);
        }
        if let Some(h) = high.filter(|h| h.rv > r.rv) {
            let t = format!("version {} read at {}, then {} at {}", h.rv, sec(h.end), r.rv, sec(r.start));
            report("version went backwards", t, vec![h, r]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(did: Did, t: (u64, u64), outcome: Outcome, value: Option<&str>, rv: u64) -> Op {
        let value = value.map(str::to_string);
        Op { client: "c".into(), replica: 0, kind: 0, name: 0, did, verb: "", start: t.0, end: t.1, status: 0, outcome, value, rv }
    }
    fn rules(h: &[Op]) -> Vec<String> {
        check(h).into_iter().map(|v| v.rule).collect()
    }
    use Did::*;
    use Outcome::*;

    #[test]
    fn what_is_allowed_passes() {
        // Overlapping writes in either order, a write with no answer seen or
        // not, a delete that raced a read.
        let h = [
            op(Write, (1, 5), Yes, Some("a"), 1),
            op(Write, (2, 6), Yes, Some("b"), 2),
            op(Read, (7, 8), Yes, Some("a"), 3),
            op(Write, (9, 99), Unknown, Some("c"), 0),
            op(Read, (10, 11), Yes, Some("c"), 4),
            op(Delete, (12, 20), Yes, None, 0),
            op(Read, (13, 14), Yes, Some("c"), 4),
            op(Read, (21, 22), Yes, None, 0),
        ];
        assert_eq!(rules(&h), Vec::<String>::new());
    }

    #[test]
    fn what_is_not_is_reported() {
        let w = |t, v| op(Write, t, Yes, Some(v), 1);
        let undone = [w((1, 2), "a"), w((3, 4), "b"), op(Read, (5, 6), Yes, Some("a"), 9)];
        assert_eq!(rules(&undone), ["confirmed write undone"]);
        let lost = [w((1, 2), "a"), op(Read, (5, 6), Yes, None, 0)];
        assert_eq!(rules(&lost), ["confirmed write lost"]);
        let back = [w((1, 2), "a"), op(Delete, (3, 4), Yes, None, 0), op(Read, (5, 6), Yes, Some("a"), 9)];
        assert_eq!(rules(&back), ["deleted object came back"]);
        let made_up = [op(Read, (5, 6), Yes, Some("z"), 9)];
        assert_eq!(rules(&made_up), ["value nobody wrote"]);
        let refused = [op(Write, (1, 2), No, Some("a"), 0), op(Read, (5, 6), Yes, Some("a"), 9)];
        assert_eq!(rules(&refused), ["refused write took effect"]);
        let older = [w((1, 2), "a"), op(Read, (3, 4), Yes, Some("a"), 9), op(Read, (5, 6), Yes, Some("a"), 8)];
        assert_eq!(rules(&older), ["version went backwards"]);
    }

    #[test]
    fn a_delete_before_the_write_excuses_nothing() {
        let h = [op(Delete, (1, 2), Yes, None, 0), op(Write, (3, 4), Yes, Some("a"), 1), op(Read, (5, 6), Yes, None, 0)];
        assert_eq!(rules(&h), ["confirmed write lost"]);
    }
}
