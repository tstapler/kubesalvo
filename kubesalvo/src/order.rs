//! Was there an order? The rules in `check` each name one thing that must not
//! happen, and look at reads. This asks of one object's whole history whether
//! some order of its calls, each taking effect at one moment between its start
//! and its end, explains every answer: refusals, "not found" and renewals too
//! (Wing and Gong's search, with Lowe's memory of the places already tried). A
//! call nobody answered may have taken effect at any later moment, or never.
//!
//! What an object is, here, is the value it carries and its label. Both are
//! used once, so a state cannot come back by accident. Versions are not part
//! of it: a conflict is always believed.

use crate::check::{Did, Op, Outcome, Violation};
use std::collections::HashSet;

/// What an object carries: the value of its last write, and its label.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize)]
pub struct Val {
    pub value: String,
    pub label: String,
}

type State = Option<Val>;

#[derive(Clone, Debug, PartialEq)]
enum Call {
    Get,
    Create(Val),
    /// A PUT at the version the first was seen at.
    Change(Val, Val),
    /// A PUT without a version: the object must be there.
    Put(Val),
    /// A patch of the value, which leaves the label.
    Patch(String),
    /// A patch of the label, which leaves the value.
    Label(String),
    Delete,
    /// A delete at the version this was seen at.
    DeleteAt(Val),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Answer {
    /// Done, and the object as the answer shows it.
    Ok(State),
    NotFound,
    Exists,
    /// Refused for a reason that says nothing of the object here.
    Refused,
    /// None, or one that does not say whether it was done.
    Unknown,
}

#[derive(Clone, Debug)]
struct Step<'a> {
    call: Call,
    answer: Answer,
    called: u64,
    answered: u64,
    op: &'a Op,
}

fn step_of(o: &Op) -> Option<Step<'_>> {
    // Never sent, or a look nobody answered: nothing happened.
    if o.status == 0 && o.outcome == Outcome::No || o.did == Did::Read && o.outcome != Outcome::Yes {
        return None;
    }
    let to = || Val { value: o.value.clone().unwrap_or_default(), label: o.from.as_ref().map(|f| f.label.clone()).unwrap_or_default() };
    let call = match (o.did, &o.from) {
        (Did::Read, _) => Call::Get,
        (Did::Write, _) if o.verb == "create" => Call::Create(to()),
        (Did::Write, _) if o.verb == "patch" => Call::Patch(o.value.clone()?),
        (Did::Write, None) => Call::Put(to()),
        (Did::Write, Some(f)) => Call::Change(f.clone(), to()),
        (Did::Renew, f) => Call::Change(f.clone()?, f.clone()?),
        (Did::Label, _) => Call::Label(o.value.clone()?),
        (Did::Delete, None) => Call::Delete,
        (Did::Delete, Some(f)) => Call::DeleteAt(f.clone()),
    };
    let answer = match (o.outcome, o.status) {
        (Outcome::Unknown, _) => Answer::Unknown,
        (_, 404) => Answer::NotFound,
        (Outcome::No, 409) if o.verb == "create" => Answer::Exists,
        (Outcome::No, _) => Answer::Refused,
        (Outcome::Yes, _) => Answer::Ok(o.seen.clone()),
    };
    let answered = if answer == Answer::Unknown { u64::MAX } else { o.end };
    Some(Step { call, answer, called: o.start, answered, op: o })
}

impl Step<'_> {
    fn is_renewal(&self) -> bool {
        matches!(&self.call, Call::Change(from, to) if from == to)
    }

    /// Told that the object is not there, or is: an answer that says nothing
    /// of what it carries.
    fn is_about_existence(&self) -> bool {
        matches!(self.answer, Answer::NotFound | Answer::Exists)
    }

    /// A write refused because its object was not there.
    fn is_not_found(&self) -> bool {
        self.answer == Answer::NotFound && self.call != Call::Get
    }

    /// What this call leaves behind if it takes effect in `s`, or `None` if it
    /// cannot have taken effect there with this answer.
    fn after(&self, s: &State) -> Option<State> {
        // What an answer shows has to be what the call left.
        let shown = |next: Val| match &self.answer {
            Answer::Ok(Some(v)) if *v != next => None,
            _ => Some(Some(next)),
        };
        match (&self.call, &self.answer) {
            (_, Answer::NotFound) => s.is_none().then(|| s.clone()),
            (_, Answer::Exists) => s.is_some().then(|| s.clone()),
            (_, Answer::Refused) => Some(s.clone()),
            (Call::Get, Answer::Ok(v)) => (v == s).then(|| s.clone()),
            (Call::Get, _) => None,
            (Call::Create(to), _) => s.is_none().then(|| shown(to.clone()))?,
            (Call::Change(from, to), _) => (s.as_ref() == Some(from)).then(|| shown(to.clone()))?,
            (Call::Put(to), _) => s.as_ref().and_then(|_| shown(to.clone())),
            (Call::Patch(v), _) => shown(Val { value: v.clone(), label: s.as_ref()?.label.clone() }),
            (Call::Label(l), _) => shown(Val { value: s.as_ref()?.value.clone(), label: l.clone() }),
            (Call::Delete, _) => s.as_ref().map(|_| None),
            (Call::DeleteAt(from), _) => (s.as_ref() == Some(from)).then_some(None),
        }
    }

    /// Whether taking effect changes nothing, wherever it can.
    fn only_looks(&self) -> bool {
        self.call == Call::Get || self.is_renewal() || matches!(self.answer, Answer::NotFound | Answer::Exists | Answer::Refused)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Order {
    Found,
    None,
    /// Too much to try.
    GaveUp,
}

const MOST: usize = 30_000_000;

/// The steps an order has to have a place for, or may need one for, by when
/// they were made. A change nobody confirmed, to a value nobody ever saw, may
/// as well not have happened: whatever worked after it works without it.
fn that_matter<'a, 'b>(steps: &'b [Step<'a>]) -> Vec<&'b Step<'a>> {
    let (mut values, mut labels) = (HashSet::new(), HashSet::new());
    let mut labelled = false;
    for s in steps {
        let seen = match &s.answer {
            Answer::Ok(v) => v.as_ref(),
            _ => None,
        };
        let from = match &s.call {
            Call::Change(f, _) | Call::DeleteAt(f) => Some(f),
            _ => None,
        };
        for v in seen.into_iter().chain(from) {
            values.insert(v.value.as_str());
            labels.insert(v.label.as_str());
        }
        labelled |= matches!(s.call, Call::Label(_));
    }
    let matters = |s: &&Step| {
        s.answer != Answer::Unknown
            || match &s.call {
                Call::Get => false,
                Call::Change(from, to) => from != to && values.contains(to.value.as_str()),
                Call::Patch(v) => values.contains(v.as_str()),
                // This one takes the label away as well.
                Call::Put(to) => labelled || values.contains(to.value.as_str()),
                Call::Label(l) => labels.contains(l.as_str()),
                _ => true,
            }
    };
    let mut out: Vec<&Step> = steps.iter().filter(matters).collect();
    out.sort_by_key(|s| s.called);
    out
}

/// Whether some order explains `steps`, all of one object, which did not exist
/// before the first.
fn order(steps: &[Step]) -> Order {
    let ops = that_matter(steps);
    let n = ops.len();
    // Places: which steps have had their turn (all before `first`, and those
    // after it that the list names), and what they left.
    type Place = (usize, Vec<usize>, State);
    let mut tried: HashSet<Place> = HashSet::new();
    let mut todo: Vec<Place> = vec![(0, Vec::new(), None)];
    let mut work = 0;
    while let Some((mut first, mut done, state)) = todo.pop() {
        // Whatever can take effect now and changes nothing may as well: that
        // forbids no order that was possible before it.
        let next = loop {
            while let Ok(i) = done.binary_search(&first) {
                done.remove(i);
                first += 1;
            }
            // The steps made before the first answer still to come.
            let mut limit = u64::MAX;
            let mut next = Vec::new();
            for (i, o) in ops.iter().enumerate().skip(first) {
                if o.called > limit {
                    break;
                }
                if done.binary_search(&i).is_err() {
                    limit = limit.min(o.answered);
                    next.push(i);
                }
            }
            work += next.len() + done.len();
            let before = done.len();
            for &i in &next {
                if ops[i].only_looks() && ops[i].after(&state).is_some() {
                    let at = done.binary_search(&i).unwrap_err();
                    done.insert(at, i);
                }
            }
            if done.len() == before {
                break next;
            }
        };
        if (first..n).all(|i| ops[i].answered == u64::MAX || done.binary_search(&i).is_ok()) {
            return Order::Found;
        }
        if !tried.insert((first, done.clone(), state.clone())) {
            continue;
        }
        if work > MOST {
            return Order::GaveUp;
        }
        // The last one pushed is the first one tried: an answered step before
        // an unanswered one, and an earlier before a later.
        let mut go = |i: usize| {
            if let Some(s) = ops[i].after(&state) {
                let mut d = done.clone();
                d.insert(d.binary_search(&i).unwrap_err(), i);
                todo.push((first, d, s));
            }
        };
        let (known, unknown): (Vec<usize>, Vec<usize>) = next.iter().partition(|&&i| ops[i].answered != u64::MAX);
        // One unanswered delete is as good as another.
        let mut delete = None;
        for &i in &unknown {
            if ops[i].call == Call::Delete {
                delete = delete.or(Some(i));
            } else {
                go(i);
            }
        }
        delete.into_iter().for_each(&mut go);
        known.into_iter().rev().for_each(&mut go);
    }
    Order::None
}

/// `steps` as they stood at time `at`: what was not answered by then is
/// unknown, what was not called is not there.
fn until<'a>(steps: &[Step<'a>], at: u64) -> Vec<Step<'a>> {
    let mut out: Vec<Step> = steps.iter().filter(|s| s.called <= at).cloned().collect();
    for s in out.iter_mut().filter(|s| s.answered > at) {
        s.answered = u64::MAX;
        s.answer = Answer::Unknown;
    }
    out
}

/// The first answer that no order explains.
fn first_wrong<'a>(steps: &[Step<'a>]) -> Option<&'a Op> {
    let mut ends: Vec<u64> = steps.iter().map(|s| s.answered).filter(|e| *e != u64::MAX).collect();
    ends.sort();
    // No order for a history means none for any longer one.
    let i = ends.partition_point(|&e| order(&until(steps, e)) != Order::None);
    let at = *ends.get(i)?;
    steps.iter().find(|s| s.answered == at).map(|s| s.op)
}

/// Which steps of a history to look at.
type Keep = fn(&Step) -> bool;

fn part<'a>(steps: &[Step<'a>], keep: Keep) -> Vec<Step<'a>> {
    steps.iter().filter(|s| keep(s)).cloned().collect()
}

/// What is wrong with one object's history, if anything, and how many of the
/// questions were too much to answer.
///
/// What was confirmed comes first. The rest is looked at only if that holds,
/// so that a lesser wrong neither hides a greater one nor passes for it.
pub fn check(object: &str, ops: &[&Op]) -> (Vec<Violation>, usize) {
    let mut steps: Vec<Step> = ops.iter().filter_map(|o| step_of(o)).collect();
    let mut undecided = 0;
    let mut out = Vec::new();
    let sure: Keep = |s| !s.is_renewal() && !s.is_about_existence();

    // A delete at a version that took whatever was there is known by the order
    // that appears when it is let do that.
    if steps.iter().any(|s| matches!(s.call, Call::DeleteAt(_))) {
        let was = part(&steps, sure);
        if order(&was) == Order::None {
            let mut any = steps.clone();
            for s in any.iter_mut().filter(|s| matches!(s.call, Call::DeleteAt(_))) {
                s.call = Call::Delete;
            }
            if order(&part(&any, sure)) == Order::Found {
                out.push(report("delete took a later version", object, &was));
                steps = any;
            }
        }
    }
    let looks: [(&str, Keep); 4] = [
        ("no order explains it", sure),
        ("there for some and not for others", |s| !s.is_renewal() && !s.is_not_found()),
        ("renewed after it was replaced", |s| !s.is_about_existence()),
        ("wrongly not found", |s| !s.is_renewal()),
    ];
    let mut bad = false;
    for (i, (rule, keep)) in looks.into_iter().enumerate() {
        if bad && i != 2 {
            continue;
        }
        let part = part(&steps, keep);
        match order(&part) {
            Order::Found => {}
            Order::GaveUp => undecided += 1,
            Order::None => {
                out.push(report(rule, object, &part));
                bad = true;
                if i == 0 {
                    break;
                }
            }
        }
    }
    (out, undecided)
}

fn report(rule: &str, object: &str, steps: &[Step]) -> Violation {
    let text = match first_wrong(steps) {
        Some(o) => {
            let v = o.value.as_deref().unwrap_or("");
            let sep = if v.is_empty() { "" } else { " " };
            format!(
                "{}'s {}{sep}{v} via replica {}, asked at {:.3}s and answered {} at {:.3}s, fits no order of the calls",
                o.client,
                o.verb,
                o.replica + 1,
                o.start as f64 / 1e9,
                o.status,
                o.end as f64 / 1e9
            )
        }
        None => "no order of its calls explains its history".to_string(),
    };
    let ops = first_wrong(steps).or(steps.first().map(|s| s.op)).into_iter().cloned().collect();
    Violation { rule: rule.into(), object: object.into(), text, ops }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(h: &str) -> Val {
        Val { value: h.into(), label: String::new() }
    }

    fn base(verb: &'static str, did: Did, t: (u64, u64)) -> Op {
        let (start, end) = t;
        let (status, outcome) = (200, Outcome::Yes);
        Op {
            client: "c".into(),
            replica: 0,
            kind: 0,
            name: 0,
            did,
            verb,
            start,
            end,
            status,
            outcome,
            value: None,
            rv: 0,
            from: None,
            seen: None,
        }
    }
    fn create(t: (u64, u64), x: &str) -> Op {
        Op { value: Some(x.into()), seen: Some(v(x)), ..base("create", Did::Write, t) }
    }
    fn put(t: (u64, u64), from: &str, to: &str) -> Op {
        Op { value: Some(to.into()), from: Some(v(from)), seen: Some(v(to)), ..base("take", Did::Write, t) }
    }
    fn get(t: (u64, u64), x: &str) -> Op {
        Op { value: Some(x.into()), seen: Some(v(x)), ..base("get", Did::Read, t) }
    }
    fn unanswered(o: Op) -> Op {
        Op { status: 0, outcome: Outcome::Unknown, seen: None, ..o }
    }
    fn refused(o: Op, status: u16) -> Op {
        let outcome = if o.did == Did::Read { Outcome::Yes } else { Outcome::No };
        Op { status, outcome, seen: None, value: o.value.filter(|_| o.did != Did::Read), ..o }
    }
    fn delete(t: (u64, u64)) -> Op {
        base("delete", Did::Delete, t)
    }
    fn rules(h: &[Op]) -> Vec<String> {
        let h: Vec<&Op> = h.iter().collect();
        let (bad, undecided) = check("x", &h);
        assert_eq!(undecided, 0);
        bad.into_iter().map(|v| v.rule).collect()
    }
    const NONE: [&str; 0] = [];

    #[test]
    fn a_change_that_is_undone_has_no_order() {
        let mut h = vec![create((1, 2), "a"), put((3, 4), "a", "b"), get((5, 6), "b")];
        assert_eq!(rules(&h), NONE);
        h.push(get((7, 8), "a"));
        assert_eq!(rules(&h), ["no order explains it"]);
        let h: Vec<&Op> = h.iter().collect();
        assert_eq!(check("x", &h).0[0].ops[0].start, 7);
    }

    #[test]
    fn an_unanswered_change_may_come_late_but_once() {
        let mut h = vec![create((1, 2), "a"), unanswered(put((3, 4), "a", "b")), get((5, 6), "a"), get((7, 8), "b")];
        assert_eq!(rules(&h), NONE);
        h.push(get((9, 10), "a"));
        assert_eq!(rules(&h), ["no order explains it"]);
    }

    #[test]
    fn overlapping_calls_may_go_either_way_but_not_back() {
        let h = [create((1, 2), "a"), put((3, 10), "a", "b"), get((4, 5), "a"), get((6, 7), "b")];
        assert_eq!(rules(&h), NONE);
        let h = [create((1, 2), "a"), put((3, 10), "a", "b"), get((4, 5), "b"), get((6, 7), "a")];
        assert_eq!(rules(&h), ["no order explains it"]);
        // At the same moment counts as overlapping.
        let h = [create((1, 2), "a"), put((3, 5), "a", "b"), get((5, 6), "a")];
        assert_eq!(rules(&h), NONE);
    }

    #[test]
    fn many_unanswered_calls_are_no_trouble() {
        let mut h = vec![create((1, 2), "a")];
        for i in 0..40 {
            h.push(unanswered(delete((3 + i, 0))));
            h.push(unanswered(put((3 + i, 0), "a", "never seen")));
        }
        h.push(get((100, 101), "a"));
        h.push(refused(get((102, 103), "a"), 404));
        assert_eq!(rules(&h), NONE);
        h.push(get((104, 105), "a"));
        assert_eq!(rules(&h), ["there for some and not for others"]);
    }

    #[test]
    fn two_takers_at_one_version_have_no_order() {
        let h = [create((1, 2), "a"), put((3, 6), "a", "b"), put((4, 5), "a", "c")];
        assert_eq!(rules(&h), ["no order explains it"]);
    }

    #[test]
    fn a_renewal_needs_its_holder() {
        let renew = Op { from: Some(v("a")), seen: Some(v("a")), ..base("renew", Did::Renew, (5, 6)) };
        let h = [create((1, 2), "a"), put((3, 4), "a", "b"), renew];
        assert_eq!(rules(&h), ["renewed after it was replaced"]);
    }

    #[test]
    fn a_write_told_not_found_needs_the_object_gone() {
        let mut h = vec![create((1, 2), "a"), refused(put((3, 4), "a", "b"), 404)];
        assert_eq!(rules(&h), ["wrongly not found"]);
        h.insert(1, unanswered(delete((1, 0))));
        assert_eq!(rules(&h), NONE);
        // A conflict says nothing.
        let h = [create((1, 2), "a"), refused(put((3, 4), "a", "b"), 409)];
        assert_eq!(rules(&h), NONE);
        // To a create it says that there is one.
        let h = [refused(create((1, 2), "a"), 409)];
        assert_eq!(rules(&h), ["there for some and not for others"]);
    }

    #[test]
    fn a_delete_at_a_version_takes_only_that_one() {
        let at = |t, x: &str| Op { from: Some(v(x)), ..base("delete@", Did::Delete, t) };
        let gone = refused(get((7, 8), ""), 404);
        let h = [create((1, 2), "a"), put((3, 4), "a", "b"), at((5, 6), "b"), gone.clone()];
        assert_eq!(rules(&h), NONE);
        let h = [create((1, 2), "a"), put((3, 4), "a", "b"), at((5, 6), "a"), gone];
        assert_eq!(rules(&h), ["delete took a later version"]);
    }

    #[test]
    fn a_patch_keeps_what_it_does_not_name() {
        let l = |x: &str, l: &str| Some(Val { value: x.into(), label: l.into() });
        let label = Op { value: Some("l".into()), seen: l("a", "l"), ..base("label", Did::Label, (3, 4)) };
        let patch = |seen| Op { value: Some("b".into()), seen, ..base("patch", Did::Write, (5, 6)) };
        let h = [create((1, 2), "a"), label.clone(), patch(l("b", "l"))];
        assert_eq!(rules(&h), NONE);
        let h = [create((1, 2), "a"), label.clone(), patch(l("b", ""))];
        assert_eq!(rules(&h), ["no order explains it"]);
        // A put without a version takes the label away, answered or not.
        let put = Op { value: Some("z".into()), ..base("put", Did::Write, (5, 0)) };
        let h = [create((1, 2), "a"), label, unanswered(put), Op { start: 7, end: 8, ..patch(l("b", "")) }];
        assert_eq!(rules(&h), NONE);
    }
}
