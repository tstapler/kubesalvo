//! Carry out a plan and check what came of it.

use crate::check::{check, Did, Op, Outcome, Violation};
use crate::cluster::{Cluster, ClusterOpts};
use crate::http::{Client, Failed};
use crate::kinds::{rv_of, value_of, KINDS};
use crate::plan::{Plan, Step, Verb, What, REPLICAS};
use detsim::{Crash, LogLine, Ns, MS, SEC, US};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Bugs put in on purpose, to see that they are found.
#[derive(Clone, Debug, Default)]
pub struct Planted {
    /// Karavel's own `--unsafe-local-reads`.
    pub local_reads: bool,
    /// Karavel's own `--fsync false`.
    pub no_fsync: bool,
    /// Disks that report a sync they did not do.
    pub lying_disk: bool,
}

pub struct Outcome_ {
    pub violations: Vec<Violation>,
    pub history: Vec<Op>,
    pub faults: Vec<(Ns, String)>,
    pub log: Vec<LogLine>,
    pub trace: Vec<String>,
    pub digest: u64,
    pub now: Ns,
    pub switches: u64,
    pub threads: usize,
    pub segments: u64,
    pub records_lost: u64,
}

const JSON: &str = "application/json";
type History = Arc<Mutex<Vec<Op>>>;

struct Actor {
    name: String,
    conns: Vec<Client>,
    history: History,
    made: u64,
}

impl Actor {
    fn new(name: String, c: &Cluster, history: &History) -> Actor {
        let conns = (0..c.hosts.len()).map(|i| Client::new(&c.url(i), Duration::from_secs(3))).collect();
        Actor { name, conns, history: history.clone(), made: 0 }
    }

    /// One request, one line of history; returns the object answered with.
    #[allow(clippy::too_many_arguments)]
    fn call(
        &mut self,
        replica: usize,
        k: usize,
        n: usize,
        did: Did,
        verb: &'static str,
        http: (&str, &str, &str),
        body: Option<&Value>,
        value: Option<String>,
    ) -> Option<Value> {
        let start = detsim::now();
        let r = self.conns[replica].call(http.0, http.1, http.2, body);
        let end = detsim::now();
        let (status, answer, outcome) = match r {
            Ok(a) => {
                let o = match a.status {
                    200..=299 => Outcome::Yes,
                    404 if did == Did::Read => Outcome::Yes,
                    400..=499 => Outcome::No,
                    _ => Outcome::Unknown,
                };
                (a.status, a.body, o)
            }
            Err(Failed::NotSent) => (0, Value::Null, Outcome::No),
            Err(Failed::Lost) => (0, Value::Null, Outcome::Unknown),
        };
        let found = (200..300).contains(&status);
        let value = if did == Did::Read { found.then(|| value_of(&answer).unwrap_or_default()) } else { value };
        let op =
            Op { client: self.name.clone(), replica, kind: k, name: n, did, verb, start, end, status, outcome, value, rv: rv_of(&answer) };
        self.history.lock().unwrap().push(op);
        found.then_some(answer)
    }

    fn get(&mut self, replica: usize, k: usize, n: usize) -> Option<Value> {
        self.call(replica, k, n, Did::Read, "get", ("GET", &KINDS[k].url(n), JSON), None, None)
    }

    fn step(&mut self, s: &Step) {
        let (k, n, r) = (s.kind, s.name, s.replica);
        let kind = &KINDS[k];
        let url = kind.url(n);
        self.made += 1;
        let v = format!("{}-{}", self.name, self.made);
        match s.verb {
            Verb::Get => {
                self.get(r, k, n);
            }
            Verb::List => {
                // A read of every object of the kind at once.
                let start = detsim::now();
                let a = self.conns[r].call("GET", &kind.collection(), JSON, None);
                let end = detsim::now();
                let Ok(a) = a else { return };
                if a.status != 200 {
                    return;
                }
                let items = a.body["items"].as_array().cloned().unwrap_or_default();
                for o in items {
                    let name = o["metadata"]["name"].as_str().unwrap_or("");
                    let Some(name) = name.strip_prefix("obj-").and_then(|n| n.parse().ok()) else { continue };
                    let op = Op {
                        client: self.name.clone(),
                        replica: r,
                        kind: k,
                        name,
                        did: Did::Read,
                        verb: "list",
                        start,
                        end,
                        status: 200,
                        outcome: Outcome::Yes,
                        value: Some(value_of(&o).unwrap_or_default()),
                        rv: rv_of(&o),
                    };
                    self.history.lock().unwrap().push(op);
                }
            }
            Verb::Create => {
                let b = kind.body(n, &v);
                self.call(r, k, n, Did::Write, "create", ("POST", &kind.collection(), JSON), Some(&b), Some(v));
            }
            Verb::Update => {
                let Some(mut o) = self.get(r, k, n) else { return };
                merge(&mut o, &kind.change(&v));
                self.call(r, k, n, Did::Write, "update", ("PUT", &url, JSON), Some(&o), Some(v));
            }
            Verb::Put => {
                let b = kind.body(n, &v);
                self.call(r, k, n, Did::Write, "put", ("PUT", &url, JSON), Some(&b), Some(v));
            }
            Verb::Patch => {
                let b = kind.change(&v);
                let ct = "application/merge-patch+json";
                self.call(r, k, n, Did::Write, "patch", ("PATCH", &url, ct), Some(&b), Some(v));
            }
            Verb::Delete => {
                let b = json!({"kind": "DeleteOptions", "apiVersion": "v1", "gracePeriodSeconds": 0});
                self.call(r, k, n, Did::Delete, "delete", ("DELETE", &url, JSON), Some(&b), None);
            }
        }
    }
}

fn merge(o: &mut Value, p: &Value) {
    match (o, p) {
        (Value::Object(o), Value::Object(p)) => {
            for (k, v) in p {
                merge(o.entry(k.clone()).or_insert(Value::Null), v);
            }
        }
        (o, p) => *o = p.clone(),
    }
}

/// The faults in force, and making the simulator agree with them.
struct Nemesis<'a> {
    c: &'a Cluster,
    plan: &'a Plan,
    on: Vec<&'a What>,
}

impl Nemesis<'_> {
    fn settle(&self) {
        let h = &self.c.hosts;
        detsim::heal_network();
        let both = |a: usize, b: usize| {
            detsim::cut(h[a], h[b], true);
            detsim::cut(h[b], h[a], true);
        };
        let mut loss = 0;
        for i in 0..h.len() {
            let mut skew = 0;
            let mut disk = rocksdb::DiskOpts::default();
            for w in &self.on {
                match w {
                    What::ClockJump(a, ms) if *a == i => skew += ms * MS as i64,
                    What::SlowDisk(a, ms) if *a == i => disk.sync = (ms * MS, ms * MS * 2),
                    _ => {}
                }
            }
            detsim::set_clock(h[i], skew, self.plan.drift_ppm.get(i).copied().unwrap_or(0));
            rocksdb::set_disk(h[i], disk);
        }
        for w in &self.on {
            match w {
                What::OneWay(a, b) => detsim::cut(h[*a], h[*b], true),
                What::Link(a, b) => both(*a, *b),
                What::Isolate(a) => (0..h.len()).filter(|b| b != a).for_each(|b| both(*a, b)),
                What::Loss(p) => loss = loss.max(*p),
                _ => {}
            }
        }
        let (lo, hi) = self.plan.latency;
        detsim::set_network((lo * US, hi * US), loss);
    }
}

/// How long the cluster has to answer again once nothing is wrong any more.
const RECOVERY: Ns = 60 * SEC;

fn director(plan: &Plan, planted: &Planted, history: &History, faults: &mut Vec<(Ns, String)>, extra: &mut Vec<Violation>) {
    let c = Cluster::start(ClusterOpts {
        controllers: plan.controllers,
        snapshot_bytes: plan.snapshot_bytes,
        keep_entries: plan.keep_entries,
        unsafe_local_reads: planted.local_reads,
        fsync: !planted.no_fsync,
        ..Default::default()
    });
    let mut nemesis = Nemesis { c: &c, plan, on: Vec::new() };
    let settle = |n: &Nemesis| {
        n.settle();
        if planted.lying_disk {
            for h in &c.hosts {
                rocksdb::set_disk(*h, rocksdb::DiskOpts { lies: true, ..Default::default() });
            }
        }
    };
    settle(&nemesis);

    let desk = detsim::add_host("clients");
    let left = Arc::new(Mutex::new(plan.clients.len()));
    for (i, steps) in plan.clients.iter().enumerate() {
        let (steps, left) = (steps.clone(), left.clone());
        let mut a = Actor::new(format!("c{i}"), &c, history);
        detsim::spawn_on(desk, &format!("client-{i}"), move || {
            for s in &steps {
                std::thread::sleep(Duration::from_millis(s.wait));
                a.step(s);
            }
            *left.lock().unwrap() -= 1;
        });
    }

    // Starts and ends of faults, in time order (ends first at a tie).
    let mut line: Vec<(u64, bool, usize)> = Vec::new();
    for (i, f) in plan.faults.iter().enumerate() {
        line.push((f.at, true, i));
        line.push((f.at + f.lasts, false, i));
    }
    line.sort();
    for (at, starts, i) in line {
        let now = detsim::now();
        if at * MS > now {
            detsim::sleep(at * MS - now);
        }
        let what = &plan.faults[i].what;
        if starts {
            match what {
                What::Kill(a) => detsim::crash(c.hosts[*a], Crash::Kill),
                What::PowerLoss(a) => detsim::crash(c.hosts[*a], Crash::PowerLoss),
                What::Pause(a) => detsim::pause(c.hosts[*a], true),
                _ => nemesis.on.push(what),
            }
        } else {
            match what {
                What::Kill(a) | What::PowerLoss(a) => {
                    // Another fault may have it down, or back already.
                    if !detsim::is_up(c.hosts[*a]) {
                        c.boot(*a);
                    }
                }
                What::Pause(a) => detsim::pause(c.hosts[*a], false),
                _ => {
                    let at = nemesis.on.iter().position(|w| std::ptr::eq(*w, what)).unwrap();
                    nemesis.on.remove(at);
                }
            }
        }
        faults.push((detsim::now(), format!("{} {what:?}", if starts { "begins" } else { "ends" })));
        settle(&nemesis);
    }
    while *left.lock().unwrap() > 0 {
        std::thread::sleep(Duration::from_millis(100));
    }

    // Everything is well again. What every replica answers now is what there is.
    let done = detsim::now();
    faults.push((done, "all clients done, no fault left".into()));
    let keys: BTreeSet<(usize, usize)> = plan.clients.iter().flatten().map(|s| (s.kind, s.name)).collect();
    let history = history.clone();
    let end = Arc::new(Mutex::new(None::<Vec<Violation>>));
    let (e, c2) = (end.clone(), c.clone());
    detsim::spawn_on(desk, "final", move || {
        let mut a = Actor::new("final".into(), &c2, &history);
        let mut bad = Vec::new();
        for (k, n) in keys {
            // A write that got no answer may still be waiting in the log and
            // land between two of these reads, which is no fault. So a
            // difference counts only when it is there again later.
            let mut again = true;
            let seen = loop {
                let mut seen: Vec<(u64, Option<String>)> = Vec::new();
                for r in 0..REPLICAS {
                    loop {
                        a.get(r, k, n);
                        let (ok, rv, value) = {
                            let h = history.lock().unwrap();
                            let o = h.last().unwrap();
                            (o.outcome == Outcome::Yes, o.rv, o.value.clone())
                        };
                        if ok {
                            seen.push((rv, value));
                            break;
                        }
                        if detsim::now() > done + RECOVERY {
                            let text = format!("replica {} does not answer a minute after the last fault", r + 1);
                            bad.push(Violation { rule: "no recovery".into(), object: "cluster".into(), text, ops: vec![] });
                            *e.lock().unwrap() = Some(bad);
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(200));
                    }
                }
                if !again || seen.iter().all(|s| s.1 == seen[0].1) {
                    break seen;
                }
                again = false;
                std::thread::sleep(Duration::from_secs(5));
            };
            if seen.iter().any(|s| s.1 != seen[0].1) {
                bad.push(Violation {
                    rule: "replicas differ".into(),
                    object: format!("{} obj-{n}", KINDS[k].kind),
                    text: format!("{seen:?}"),
                    ops: vec![],
                });
            }
        }
        *e.lock().unwrap() = Some(bad);
    });
    loop {
        std::thread::sleep(Duration::from_millis(100));
        if let Some(bad) = end.lock().unwrap().take() {
            extra.extend(bad);
            return;
        }
    }
}

pub fn execute(plan: &Plan, planted: &Planted, trace: bool) -> Outcome_ {
    let history: History = Default::default();
    let (mut faults, mut extra) = (Vec::new(), Vec::new());
    let cfg = detsim::Config { seed: plan.seed, preempt_per_mille: plan.preempt_per_mille, limit: 1_200 * SEC, trace };
    let r = detsim::run(cfg, || director(plan, planted, &history, &mut faults, &mut extra));
    for (at, h, code) in &r.exits {
        let text = format!("replica {h} ended itself with code {code} at {:.3}s", *at as f64 / 1e9);
        extra.push(Violation { rule: "replica stopped itself".into(), object: "cluster".into(), text, ops: vec![] });
    }
    for l in r.log.iter().filter(|l| l.text.contains("panicked at")) {
        let text = format!("host {} at {:.3}s: {}", l.host, l.at as f64 / 1e9, l.text);
        extra.push(Violation { rule: "panic".into(), object: "cluster".into(), text, ops: vec![] });
    }
    let history = history.lock().unwrap().clone();
    let mut violations = check(&history);
    violations.extend(extra);
    Outcome_ {
        violations,
        history,
        faults,
        log: r.log,
        trace: r.trace,
        digest: r.digest,
        now: r.now,
        switches: r.switches,
        threads: r.threads,
        segments: r.segments,
        records_lost: rocksdb::records_lost(),
    }
}
