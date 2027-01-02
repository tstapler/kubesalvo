//! The command line: run a seed, sweep many, shrink a failure.

use crate::exec::{execute, Outcome_, Planted};
use crate::kinds;
use crate::pg::Mode;
use crate::plan::{Crowd, Limits, Plan, Step};
use crate::recordings;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const HELP: &str = "\
Three replicas of Karavel, a Kubernetes-compatible control plane, in one process,
under faults, replayable from a seed.

kubesalvo run --seed N | --plan FILE one run: what happened and what was wrong (exit 1 if a rule broke)
        --save FILE                  write the plan down
        --story                      every call on the objects concerned, faults, and what replicas said
        --trace FILE                 every scheduling decision
kubesalvo sweep --from N --count N   many seeds, one process each
        --jobs N  --seconds N        at a time (default: cores); stop after
        --repeat                     run each seed twice and compare the two
        --out FILE                   one line of JSON for each seed
                                     (exits 0 whether or not a rule broke)
kubesalvo shrink --seed N | --plan FILE --out FILE [--rule RULE]
                                     the smallest plan found that still breaks the same rule
kubesalvo kept DIR [--tries N]       every plan kept in DIR, each under N simulator seeds:
                                     which still break a rule (exit 1 if any does)
kubesalvo pair --mode async|strict --fault cut|pause --count N | --story --seed N
                                     a Postgres pair on two sites, modelled
kubesalvo stack --api karavel|fake [--switch no] --count N | --story --seed N
                                     that pair as pods on two nodes, its lease in the real
                                     Karavel or in an API with nothing wrong, and faults on the
                                     control plane only, after a planned switch of primary
                                     (or none)
Any of run, sweep and shrink:
        --without lease,pod          kinds left out of drawn plans
        --crowd scattered|contending a few clients with calls of every sort, or many after the
                                     same few objects (default: every fourth seed contends)
        --no-faults
        --planted local-reads|no-fsync|lying-disk
                                     a bug put in on purpose
        --recordings                 look too at what the replicas record of their Leases,
                                     if this Karavel has the recorder
";

struct Args(Vec<String>);
impl Args {
    fn has(&self, k: &str) -> bool {
        self.0.iter().any(|a| a == k)
    }
    fn get(&self, k: &str) -> Option<&str> {
        let i = self.0.iter().position(|a| a == k)?;
        self.0.get(i + 1).map(String::as_str)
    }
    fn num(&self, k: &str, d: u64) -> u64 {
        self.get(k).map_or(d, |v| v.parse().unwrap_or_else(|_| panic!("{k} needs a number")))
    }
    fn limits(&self) -> Limits {
        let without_kinds = self.get("--without").map_or(vec![], |w| w.split(',').map(kinds::index).collect());
        let crowd = self.get("--crowd").map(|c| match c {
            "scattered" => Crowd::Scattered,
            "contending" => Crowd::Contending,
            _ => panic!("--crowd scattered or contending"),
        });
        Limits { without_kinds, no_faults: self.has("--no-faults"), crowd }
    }
    fn planted(&self) -> Planted {
        let w = self.get("--planted").unwrap_or("");
        Planted { local_reads: w == "local-reads", no_fsync: w == "no-fsync", lying_disk: w == "lying-disk" }
    }
    fn plan(&self) -> Plan {
        match self.get("--plan") {
            Some(f) => serde_json::from_slice(&std::fs::read(f).expect("plan file")).expect("plan"),
            None => Plan::draw(self.num("--seed", 1), &self.limits()),
        }
    }
    /// What a child needs to do the same thing.
    fn passed_on(&self) -> Vec<String> {
        let mut out = Vec::new();
        for k in ["--without", "--planted", "--crowd"] {
            if let Some(v) = self.get(k) {
                out.extend([k.to_string(), v.to_string()]);
            }
        }
        for k in ["--no-faults", "--recordings"] {
            if self.has(k) {
                out.push(k.into());
            }
        }
        out
    }
}

pub fn main() {
    let a = Args(std::env::args().skip(1).collect());
    match a.0.first().map(String::as_str) {
        Some("run") => run(&a),
        Some("one") => one(&a),
        Some("sweep") => sweep(&a),
        Some("shrink") => shrink(&a),
        Some("kept") => kept(&a),
        Some("pair") => batch(&a, "pair", &["--mode", "--fault"]),
        Some("stack") => batch(&a, "stack", &["--api", "--switch"]),
        Some("one-pair") => lab_one(&a, |a, seed| {
            let mode = if a.get("--mode") == Some("strict") { Mode::Strict } else { Mode::Async };
            crate::lab::pair(seed, mode, a.get("--fault") == Some("pause"))
        }),
        Some("one-stack") => {
            lab_one(&a, |a, seed| crate::lab::stack(seed, a.get("--api") != Some("fake"), a.get("--switch") != Some("no")))
        }
        _ => print!("{HELP}"),
    }
}

fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// A directory of its own for what a run's replicas write with plain file
/// calls, entered, so that the paths they use are the same in every run.
fn in_own_dir<R>(f: impl FnOnce() -> R) -> R {
    let d = format!("/dev/shm/kubesalvo-{:010}", std::process::id());
    let back = std::env::current_dir().unwrap();
    std::fs::create_dir_all(&d).expect("run directory");
    std::env::set_current_dir(&d).unwrap();
    let r = f();
    std::env::set_current_dir(back).unwrap();
    let _ = std::fs::remove_dir_all(&d);
    r
}

fn play(a: &Args, plan: &Plan, trace: bool) -> Outcome_ {
    in_own_dir(|| {
        if a.has("--recordings") {
            std::env::set_var("KARAVEL_LEASE_TRACE", recordings::DIR);
        }
        let mut o = execute(plan, &a.planted(), trace);
        if a.has("--recordings") {
            o.violations.extend(recordings::check().expect("this Karavel has no Lease recorder"));
        }
        o
    })
}

fn peak_kib() -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    s.lines().find_map(|l| l.strip_prefix("VmHWM:")?.trim().strip_suffix(" kB")?.parse().ok()).unwrap_or(0)
}

fn summary(seed: u64, o: &Outcome_, took: Duration) -> Value {
    json!({
        "seed": seed,
        "digest": format!("{:016x}", o.digest),
        "sim_s": o.now as f64 / 1e9,
        "real_ms": took.as_secs_f64() * 1e3,
        "switches": o.switches, "threads": o.threads, "messages": o.segments,
        "calls": o.history.len(), "undecided": o.undecided, "records_lost": o.records_lost, "peak_kib": peak_kib(),
        "violations": o.violations.iter().map(|v| json!({"rule": v.rule, "object": v.object, "text": v.text})).collect::<Vec<_>>(),
    })
}

/// A run for another process to read: one line of JSON.
fn one(a: &Args) {
    detsim::prepare(a.num("--cpu", 0) as usize);
    let plan = a.plan();
    let t = Instant::now();
    let o = play(a, &plan, false);
    println!("{}", summary(plan.seed, &o, t.elapsed()));
    detsim::leave(0);
}

fn run(a: &Args) {
    detsim::prepare(0);
    let plan = a.plan();
    if let Some(f) = a.get("--save") {
        std::fs::write(f, serde_json::to_string_pretty(&plan).unwrap()).unwrap();
    }
    let t = Instant::now();
    let o = play(a, &plan, a.has("--trace"));
    let took = t.elapsed();
    if let Some(f) = a.get("--trace") {
        std::fs::write(f, o.trace.join("\n")).unwrap();
    }
    if a.has("--story") {
        story(&o);
    }
    println!(
        "seed {}: {:.1}s simulated in {:.0} ms, {} switches, {} threads, {} messages, {} calls, {} log records lost, peak {} MiB, digest {:016x}",
        plan.seed, o.now as f64 / 1e9, took.as_secs_f64() * 1e3, o.switches, o.threads, o.segments,
        o.history.len(), o.records_lost, peak_kib() >> 10, o.digest
    );
    for v in &o.violations {
        println!("VIOLATION {}: {}: {}", v.rule, v.object, v.text);
    }
    if o.undecided > 0 {
        println!("{} questions about the history were too much to answer", o.undecided);
    }
    if o.violations.is_empty() {
        println!("nothing wrong");
    }
    detsim::leave(if o.violations.is_empty() { 0 } else { 1 });
}

/// Faults, what the replicas printed, and the calls on the objects a
/// violation is about, in order.
fn story(o: &Outcome_) {
    use crate::check::{Did, Outcome};
    let about: Vec<(usize, usize)> = o.violations.iter().flat_map(|v| &v.ops).map(|p| (p.kind, p.name)).collect();
    let mut l: Vec<(u64, String)> = Vec::new();
    l.extend(o.faults.iter().map(|(t, s)| (*t, format!("-- {s}"))));
    l.extend(o.log.iter().filter(|x| !x.text.starts_with("FAULTS")).map(|x| (x.at, format!("   {}", x.text))));
    for p in o.history.iter().filter(|p| about.is_empty() || about.contains(&(p.kind, p.name))) {
        let v = match (&p.value, p.did) {
            (Some(v), _) => v.as_str(),
            (None, Did::Read) => "(none)",
            (None, Did::Renew) => p.from.as_ref().map_or("", |f| f.value.as_str()),
            _ => "",
        };
        let how = match p.outcome {
            Outcome::Yes => "ok",
            Outcome::No => "refused",
            Outcome::Unknown => "no answer",
        };
        let slow = if p.end - p.start > 500_000_000 { format!(" (asked at {:.3}s)", p.start as f64 / 1e9) } else { String::new() };
        l.push((
            p.end,
            format!(
                "{:>6} {:<7} {} {} via replica {} -> {} {} {}{}{slow}",
                p.client,
                p.verb,
                kinds::KINDS[p.kind].kind,
                kinds::name(p.name),
                p.replica + 1,
                how,
                p.status,
                v,
                if p.rv > 0 { format!(" @{}", p.rv) } else { String::new() }
            ),
        ));
    }
    l.sort();
    for (t, s) in l {
        println!("{:>10.3}s {s}", t as f64 / 1e9);
    }
}

fn lab_one(a: &Args, f: impl FnOnce(&Args, u64) -> (Value, Vec<detsim::LogLine>)) {
    detsim::prepare(a.num("--cpu", 0) as usize);
    let t = Instant::now();
    let (mut v, log) = in_own_dir(|| f(a, a.num("--seed", 1)));
    if a.has("--story") {
        for l in log.iter().filter(|l| !l.text.starts_with("FAULTS")) {
            println!("{:>9.3}s host {} {}", l.at as f64 / 1e9, l.host, l.text);
        }
    }
    v["real_ms"] = json!(t.elapsed().as_secs_f64() * 1e3);
    v["peak_kib"] = json!(peak_kib());
    println!("{v}");
    detsim::leave(0);
}

/// Many seeds of one of the labs, and how each number came out.
fn batch(a: &Args, what: &str, keep: &[&str]) {
    let mut pass: Vec<String> = Vec::new();
    for k in keep {
        if let Some(v) = a.get(k) {
            pass.extend([k.to_string(), v.to_string()]);
        }
    }
    if a.has("--story") {
        let s = Command::new("/proc/self/exe")
            .arg(format!("one-{what}"))
            .args(&pass)
            .args(["--story", "--seed", &a.num("--seed", 1).to_string()])
            .status();
        std::process::exit(s.map_or(1, |s| s.code().unwrap_or(1)));
    }
    let (from, count) = (a.num("--from", 1), a.num("--count", 100));
    let next = AtomicU64::new(from);
    let all: Mutex<BTreeMap<u64, Value>> = Default::default();
    let broken: Mutex<Vec<String>> = Default::default();
    let t = Instant::now();
    std::thread::scope(|s| {
        for cpu in 0..cores() {
            let (next, all, broken, pass) = (&next, &all, &broken, &pass);
            s.spawn(move || loop {
                let seed = next.fetch_add(1, Relaxed);
                if seed >= from + count {
                    return;
                }
                let mut args = pass.clone();
                args.extend(["--seed".into(), format!("{seed:020}")]);
                match child_of(&format!("one-{what}"), &args, cpu) {
                    Ok(v) => drop(all.lock().unwrap().insert(seed, v)),
                    Err(e) => broken.lock().unwrap().push(format!("seed {seed}: {e}")),
                }
            });
        }
    });
    let (all, broken) = (all.into_inner().unwrap(), broken.into_inner().unwrap());
    println!("{what} {}: {} seeds in {:.1}s", pass.join(" "), all.len(), t.elapsed().as_secs_f64());
    let keys: std::collections::BTreeSet<&String> = all.values().flat_map(|v| v.as_object().unwrap().keys()).collect();
    for k in keys {
        let mut xs: Vec<f64> = all.values().filter_map(|v| v[k].as_f64().or(v[k].as_bool().map(|b| b as u8 as f64))).collect();
        xs.sort_by(f64::total_cmp);
        if xs.is_empty() {
            continue;
        }
        let at = |q: f64| xs[((xs.len() - 1) as f64 * q) as usize];
        let some = xs.iter().filter(|x| **x != 0.0).count();
        println!("  {k:<28} least {:>9.2}  median {:>9.2}  most {:>9.2}   not zero in {some} of {}", at(0.0), at(0.5), at(1.0), xs.len());
    }
    for b in broken.iter().take(3) {
        println!("did not finish: {b}");
    }
}

/// Run one plan or seed in a process of its own.
fn child(args: &[String], cpu: usize) -> Result<Value, String> {
    child_of("one", args, cpu)
}

fn child_of(what: &str, args: &[String], cpu: usize) -> Result<Value, String> {
    let out = Command::new("/proc/self/exe")
        .arg(what)
        .args(args)
        .args(["--cpu", &cpu.to_string()])
        .stdin(Stdio::null())
        .output()
        .map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&out.stdout);
    serde_json::from_str(text.trim())
        .map_err(|_| format!("{}: {}", out.status, String::from_utf8_lossy(&out.stderr).chars().take(1500).collect::<String>()))
}

fn sweep(a: &Args) {
    let (from, count) = (a.num("--from", 1), a.num("--count", 1000));
    let limit = Duration::from_secs(a.num("--seconds", 3600));
    let jobs = a.num("--jobs", cores() as u64) as usize;
    let pass = a.passed_on();
    let next = AtomicU64::new(from);
    let done: Mutex<BTreeMap<u64, Value>> = Default::default();
    let broken: Mutex<Vec<(u64, String)>> = Default::default();
    let differ: Mutex<Vec<u64>> = Default::default();
    let t = Instant::now();
    std::thread::scope(|s| {
        for cpu in 0..jobs {
            let (next, done, broken, differ, pass) = (&next, &done, &broken, &differ, &pass);
            s.spawn(move || loop {
                let seed = next.fetch_add(1, Relaxed);
                if seed >= from + count || t.elapsed() > limit {
                    return;
                }
                let mut args = vec!["--seed".to_string(), format!("{seed:020}")];
                args.extend(pass.iter().cloned());
                match child(&args, cpu) {
                    Ok(v) => {
                        if a.has("--repeat") {
                            match child(&args, (cpu + 1) % jobs) {
                                Ok(w) if w["digest"] == v["digest"] && w["violations"] == v["violations"] => {}
                                _ => differ.lock().unwrap().push(seed),
                            }
                        }
                        done.lock().unwrap().insert(seed, v);
                    }
                    Err(e) => broken.lock().unwrap().push((seed, e)),
                }
            });
        }
    });
    let took = t.elapsed().as_secs_f64();
    let (done, broken, differ) = (done.into_inner().unwrap(), broken.into_inner().unwrap(), differ.into_inner().unwrap());
    if let Some(f) = a.get("--out") {
        let lines: Vec<String> = done.values().map(Value::to_string).collect();
        std::fs::write(f, lines.join("\n") + "\n").unwrap();
    }
    let sum = |k: &str| done.values().map(|v| v[k].as_f64().unwrap_or(0.0)).sum::<f64>();
    let most = |k: &str| done.values().map(|v| v[k].as_f64().unwrap_or(0.0)).fold(0.0, f64::max);
    println!(
        "{} seeds in {took:.1}s on {jobs} cores ({:.0} a minute): {:.1} hours simulated, {:.0}x real time a core, {} calls, {} log records lost, peak {:.0} MiB",
        done.len(), done.len() as f64 / took * 60.0, sum("sim_s") / 3600.0, sum("sim_s") / (sum("real_ms") / 1e3),
        sum("calls"), sum("records_lost"), most("peak_kib") / 1024.0
    );
    if a.has("--repeat") {
        println!("run twice: {} differed {differ:?}", differ.len());
    }
    let mut rules: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for (s, v) in &done {
        for x in v["violations"].as_array().unwrap() {
            let what = x["object"].as_str().unwrap().split(' ').next().unwrap();
            let e = rules.entry(format!("{} ({what})", x["rule"].as_str().unwrap())).or_default();
            if e.last() != Some(s) {
                e.push(*s);
            }
        }
    }
    if sum("undecided") > 0.0 {
        println!("{} questions about histories were too much to answer", sum("undecided"));
    }
    let bad = done.values().filter(|v| !v["violations"].as_array().unwrap().is_empty()).count();
    println!("{bad} seeds broke a rule");
    for (r, seeds) in rules {
        println!("  {:>5}  {r}: first {:?}", seeds.len(), &seeds[..seeds.len().min(6)]);
    }
    for (s, e) in broken.iter().take(5) {
        println!("seed {s} did not finish: {e}");
    }
    if !broken.is_empty() {
        println!("{} did not finish", broken.len());
    }
}

/// Each rule a run broke, with the kind of object it broke it on.
fn rules_of(v: &Value) -> impl Iterator<Item = String> + '_ {
    v["violations"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|x| format!("{} {}", x["rule"].as_str().unwrap(), x["object"].as_str().unwrap().split(' ').next().unwrap()))
}

/// Keeps the time the steps took, so that what follows still meets the faults
/// it met.
fn drop_steps(steps: &mut Vec<Step>, mut out: impl FnMut(&Step) -> bool) {
    let mut gone = 0;
    steps.retain_mut(|s| {
        let drop = out(s);
        if drop {
            gone += s.wait;
        } else {
            s.wait += std::mem::take(&mut gone);
        }
        !drop
    });
}

fn plan_or_seed(a: &Args) -> Vec<String> {
    let mut out = match a.get("--plan") {
        Some(f) => vec!["--plan".into(), f.into()],
        None => vec!["--seed".into(), a.num("--seed", 1).to_string()],
    };
    out.extend(a.passed_on());
    out
}

/// Kept plans as regression tests. Changing the program moves every later
/// random draw, so a plan is worth trying under several seeds, not only the
/// one it failed under.
fn kept(a: &Args) {
    let dir = a.0.get(1).expect("a directory");
    let tries = a.num("--tries", 12);
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .expect("directory")
        .flatten()
        .map(|f| f.path())
        .filter(|f| f.extension().is_some_and(|e| e == "json"))
        .collect();
    files.sort();
    let mut bad = 0;
    for f in files {
        let plan: Plan = serde_json::from_slice(&std::fs::read(&f).unwrap()).expect("plan");
        let tmp = format!("/dev/shm/kubesalvo-kept-{}", std::process::id());
        let mut broke: BTreeMap<String, u64> = BTreeMap::new();
        // A run that did not finish is not a pass.
        let mut lost = 0;
        let pass = a.passed_on();
        for i in 0..tries {
            let p = Plan { seed: plan.seed.wrapping_add(i), ..plan.clone() };
            std::fs::write(&tmp, serde_json::to_vec(&p).unwrap()).unwrap();
            let args = [vec!["--plan".into(), tmp.clone()], pass.clone()].concat();
            if let Ok(v) = child(&args, i as usize) {
                let mut r: Vec<String> = rules_of(&v).collect();
                r.sort();
                r.dedup();
                r.into_iter().for_each(|r| *broke.entry(r).or_default() += 1);
            } else {
                lost += 1;
            }
        }
        let _ = std::fs::remove_file(tmp);
        bad += (!broke.is_empty() || lost > 0) as i32;
        let mut what: Vec<String> = broke.iter().map(|(r, n)| format!("{r}: {n} of {tries}")).collect();
        if lost > 0 {
            what.push(format!("did not finish: {lost} of {tries}"));
        }
        println!("{}: {}", f.file_name().unwrap().to_string_lossy(), if what.is_empty() { "passes".into() } else { what.join(", ") });
    }
    std::process::exit((bad > 0) as i32);
}

/// Take things out of the plan for as long as some run of what is left still
/// breaks the same rule. What is left decides the run's timing too, so each
/// candidate is tried under a few simulator seeds.
fn shrink(a: &Args) {
    // A plan with hundreds of calls takes long to play and has many others to
    // be tried after it; most of them fail under few seeds or none.
    let tries = |p: &Plan| if p.size() > 300 { cores().max(4) as u64 } else { 12 };
    let mut plan = a.plan();
    let pass = a.passed_on();
    let file = format!("/dev/shm/kubesalvo-shrink-{}", std::process::id());
    let t = Instant::now();
    let runs = AtomicU64::new(0);
    // The rules a plan breaks, and the seed it broke them under.
    let fails = |p: &Plan, want: Option<&str>| -> Option<(u64, String)> {
        let found: Mutex<BTreeMap<u64, String>> = Default::default();
        let next = AtomicU64::new(0);
        std::thread::scope(|s| {
            for cpu in 0..cores() {
                let (found, next, file, pass, runs) = (&found, &next, &file, &pass, &runs);
                s.spawn(move || loop {
                    let i = next.fetch_add(1, Relaxed);
                    if i >= tries(p) || !found.lock().unwrap().is_empty() {
                        return;
                    }
                    let mut p = p.clone();
                    p.seed = p.seed.wrapping_add(i);
                    let f = format!("{file}-{cpu}");
                    std::fs::write(&f, serde_json::to_vec(&p).unwrap()).unwrap();
                    let mut args = vec!["--plan".to_string(), f];
                    args.extend(pass.iter().cloned());
                    runs.fetch_add(1, Relaxed);
                    let Ok(v) = child(&args, cpu) else { continue };
                    let rule = rules_of(&v).find(|r| want.is_none_or(|w| w == r));
                    if let Some(rule) = rule {
                        found.lock().unwrap().insert(p.seed, rule);
                        return;
                    }
                });
            }
        });
        found.into_inner().unwrap().into_iter().next()
    };
    let asked = a.get("--rule").map(|r| format!("{r} "));
    let first = child(&plan_or_seed(a), 0).ok().and_then(|v| {
        let all: Vec<String> = rules_of(&v).collect();
        all.into_iter().find(|r| asked.as_ref().is_none_or(|a| r.starts_with(a.as_str())))
    });
    let Some((seed, rule)) = first.and_then(|r| fails(&plan, Some(&r))) else {
        println!("this plan breaks nothing");
        return;
    };
    plan.seed = seed;
    println!("breaks \"{rule}\" with {} steps and faults", plan.size());
    let attempt = |plan: &mut Plan, smaller: Plan| -> bool {
        if smaller == *plan {
            return false;
        }
        match fails(&smaller, Some(&rule)) {
            Some((seed, _)) => {
                *plan = Plan { seed, ..smaller };
                true
            }
            None => false,
        }
    };
    loop {
        let before = plan.clone();
        // Whole objects, whole clients, then runs of steps, then single ones.
        let objects: BTreeSet<(usize, usize)> = plan.clients.iter().flatten().map(|s| (s.kind, s.name)).collect();
        for o in objects {
            let mut p = plan.clone();
            p.clients.iter_mut().for_each(|c| drop_steps(c, |s| (s.kind, s.name) == o));
            attempt(&mut plan, p);
        }
        let mut i = 0;
        while i < plan.clients.len() {
            let mut p = plan.clone();
            p.clients.remove(i);
            if !attempt(&mut plan, p) {
                i += 1;
            }
        }
        for c in 0..plan.clients.len() {
            let mut n = plan.clients[c].len().div_ceil(2);
            while n > 0 {
                let mut i = 0;
                while i < plan.clients[c].len() {
                    let mut p = plan.clone();
                    let to = (i + n).min(p.clients[c].len());
                    let mut at = 0..;
                    drop_steps(&mut p.clients[c], |_| (i..to).contains(&at.next().unwrap()));
                    if !attempt(&mut plan, p) {
                        i += n;
                    }
                }
                n = if n == 1 { 0 } else { n.div_ceil(2) };
            }
        }
        let mut i = 0;
        while i < plan.faults.len() {
            let mut p = plan.clone();
            p.faults.remove(i);
            if !attempt(&mut plan, p) {
                i += 1;
            }
        }
        // Then the settings, towards the plain ones.
        for f in [
            |p: &mut Plan| p.restart_all = false,
            |p: &mut Plan| p.sync = (0, 0),
            |p: &mut Plan| p.controllers = false,
            |p: &mut Plan| p.preempt_per_mille = 0,
            |p: &mut Plan| p.drift_ppm = vec![0; 3],
            |p: &mut Plan| p.snapshot_bytes = 1 << 30,
            |p: &mut Plan| p.keep_entries = 2000,
            |p: &mut Plan| p.latency = (50, 300),
            |p: &mut Plan| p.clients.iter_mut().flatten().for_each(|s| s.patience = 0),
        ] {
            let mut p = plan.clone();
            f(&mut p);
            attempt(&mut plan, p);
        }
        if plan.size() == before.size() {
            break;
        }
    }
    let out = a.get("--out").unwrap_or("shrunk.json");
    std::fs::write(out, serde_json::to_string_pretty(&plan).unwrap()).unwrap();
    for cpu in 0..cores() {
        let _ = std::fs::remove_file(format!("{file}-{cpu}"));
    }
    println!(
        "{} steps and {} faults left after {} runs in {:.0}s: {out}",
        plan.clients.iter().map(Vec::len).sum::<usize>(),
        plan.faults.len(),
        runs.load(Relaxed),
        t.elapsed().as_secs_f64()
    );
}
