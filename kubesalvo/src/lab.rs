//! Two fixed scenes around the Postgres pair.

use crate::cluster::{Cluster, ClusterOpts, API};
use crate::node::{kubelet, Api, Program};
use crate::pg::{postgres, Events, Mode, Opts, LEASE, SQL};
use detsim::{Crash, HostId, LogLine, Ns, MS, SEC};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// A confirmed insert: when, which member confirmed it, its row.
type Acks = Arc<Mutex<Vec<(Ns, String, u64)>>>;

struct Sql(Option<BufReader<TcpStream>>, String, Duration);
impl Sql {
    fn new(h: HostId, timeout: Duration) -> Sql {
        Sql(None, format!("{}:{SQL}", detsim::ip(h)), timeout)
    }
    fn ask(&mut self, q: &str) -> Option<String> {
        if self.0.is_none() {
            let c = TcpStream::connect_timeout(&self.1.parse().unwrap(), self.2).ok()?;
            c.set_read_timeout(Some(self.2)).ok()?;
            self.0 = Some(BufReader::new(c));
        }
        let c = self.0.as_mut().unwrap();
        let mut l = String::new();
        let r = c.get_mut().write_all(format!("{q}\n").as_bytes()).and_then(|_| c.read_line(&mut l));
        if !matches!(r, Ok(n) if n > 0) {
            self.0 = None;
            return None;
        }
        l.trim().strip_prefix("OK ").map(str::to_string)
    }
}

/// Insert rows into one member, as fast as the writer of the real test did, for ever.
fn writer(name: String, h: HostId, first: u64, timeout: Duration, acks: Acks) {
    let mut c = Sql::new(h, timeout);
    let mut row = first;
    loop {
        row += 1;
        match c.ask(&format!("W {row}")) {
            Some(_) => {
                acks.lock().unwrap().push((detsim::now(), name.clone(), row));
                std::thread::sleep(Duration::from_millis(10));
            }
            None => std::thread::sleep(Duration::from_millis(250)),
        }
    }
}

fn rows(h: HostId) -> Option<(String, Vec<u64>)> {
    let a = Sql::new(h, Duration::from_secs(3)).ask("R")?;
    let (role, rows) = a.split_once(' ').unwrap_or((&a, ""));
    Some((role.to_string(), rows.split(',').filter_map(|r| r.parse().ok()).collect()))
}

/// Ask from a host of its own: the director has no address others answer to.
fn from<R: Send + 'static>(h: HostId, f: impl FnOnce() -> R + Send + 'static) -> R {
    let out = Arc::new(Mutex::new(None));
    let o = out.clone();
    detsim::spawn_on(h, "ask", move || {
        let r = f();
        *o.lock().unwrap() = Some(r);
    });
    loop {
        if let Some(r) = out.lock().unwrap().take() {
            return r;
        }
        detsim::sleep(5 * MS);
    }
}

fn until(limit: Ns, f: impl Fn() -> bool) -> bool {
    let end = detsim::now() + limit;
    while detsim::now() < end {
        if f() {
            return true;
        }
        detsim::sleep(20 * MS);
    }
    false
}

fn last(ev: &Events, who: &str, what: &str) -> Option<Ns> {
    ev.lock().unwrap().iter().rev().find(|e| e.1 == who && e.2 == what).map(|e| e.0)
}

fn cfg(seed: u64) -> detsim::Config {
    detsim::Config { limit: 1_200 * SEC, ..detsim::Config::seed(seed) }
}

/// Time both members thought they were the primary.
fn both(ev: &Events, end: Ns) -> Ns {
    let ev = ev.lock().unwrap();
    let (mut on, mut since, mut sum) = (std::collections::BTreeSet::new(), None, 0);
    for (t, who, what) in ev.iter() {
        match *what {
            "promoted" => drop(on.insert(who.clone())),
            "demoted" => drop(on.remove(who)),
            _ => {}
        }
        match (on.len(), since) {
            (2, None) => since = Some(*t),
            (0 | 1, Some(s)) => {
                sum += t - s;
                since = None;
            }
            _ => {}
        }
    }
    sum + since.map_or(0, |s| end - s)
}

/// The run the real test made: the rack's member is the primary, the cloud has the
/// other and the API; then the link between them is cut, or the primary's
/// machine is frozen until three seconds after the other has taken over.
pub fn pair(seed: u64, mode: Mode, pause: bool) -> (Value, Vec<LogLine>) {
    let (acks, ev): (Acks, Events) = Default::default();
    let mut out = json!({});
    let r = detsim::run(cfg(seed), || {
        detsim::set_network((50_000, 400_000), 0);
        let (rack, cloud) = (detsim::add_host("rack"), detsim::add_host("cloud"));
        let (api, app) = (detsim::add_host("api"), detsim::add_host("rack-app"));
        detsim::boot(api, "api", || crate::fakeapi::serve(API));
        let member = |name: &str, h: HostId, other: HostId| {
            let o = Opts {
                name: name.into(),
                mode,
                other: detsim::ip(other),
                api: vec![format!("{}:{API}", detsim::ip(api))],
                seen: ev.clone(),
                step_down: Default::default(),
            };
            detsim::boot(h, name, move || postgres(o));
        };
        member("rack", rack, cloud);
        assert!(until(30 * SEC, || last(&ev, "rack", "promoted").is_some()));
        detsim::sleep(detsim::with_rng(|r| r.range(0, 5_000)) * MS);
        member("cloud", cloud, rack);
        detsim::sleep(6 * SEC);
        let a = acks.clone();
        detsim::spawn_on(app, "writer", move || writer("rack".into(), rack, 0, Duration::from_secs(3_600), a));
        // At any point of the agents' five-second round.
        detsim::sleep(6 * SEC + detsim::with_rng(|r| r.range(0, 5_000)) * MS);

        let t0 = detsim::now();
        out["steady_writes"] = json!(acks.lock().unwrap().len());
        if pause {
            detsim::pause(rack, true);
        } else {
            for a in [rack, app] {
                for b in [cloud, api] {
                    detsim::cut(a, b, true);
                    detsim::cut(b, a, true);
                }
            }
        }
        assert!(until(90 * SEC, || last(&ev, "cloud", "promoted").is_some()), "nobody took over");
        let over = last(&ev, "cloud", "promoted").unwrap();
        out["takeover_s"] = json!((over - t0) as f64 / 1e9);
        if pause {
            detsim::sleep(3 * SEC);
            let woke = detsim::now();
            detsim::pause(rack, false);
            detsim::sleep(8 * SEC);
            let late: Vec<Ns> = acks.lock().unwrap().iter().filter(|a| a.0 >= woke && a.1 == "rack").map(|a| a.0).collect();
            out["confirmed_after_replaced"] = json!(late.len());
            out["last_of_them_s"] = json!(late.last().map(|t| (t - woke) as f64 / 1e9));
        } else {
            let a = acks.lock().unwrap();
            let after: Vec<Ns> = a.iter().filter(|a| a.0 >= t0).map(|a| a.0).collect();
            out["confirmed_after_cut"] = json!(after.len());
            out["last_after_cut_s"] = json!(after.last().map_or(0.0, |t| (t - t0) as f64 / 1e9));
        }
        let a = acks.clone();
        detsim::spawn_on(api, "writer", move || writer("cloud".into(), cloud, 1_000_000, Duration::from_secs(3_600), a));
        detsim::sleep(4 * SEC);
        out["new_primary_takes_writes"] = json!(acks.lock().unwrap().iter().any(|a| a.1 == "cloud"));
        let (_, have) = from(api, move || rows(cloud)).expect("the new primary answers");
        let mine: Vec<u64> = acks.lock().unwrap().iter().filter(|a| a.1 == "rack").map(|a| a.2).collect();
        out["confirmed_lost"] = json!(mine.iter().filter(|r| !have.contains(r)).count());
        out["confirmed_total"] = json!(mine.len());
        out["two_primaries_s"] = json!(both(&ev, detsim::now()) as f64 / 1e9);
    });
    out["seed"] = json!(seed);
    (out, r.log)
}

/// The pair as pods on two nodes, its lease in the control plane. A planned
/// switch hands the primary from `pg-0`, which made the lease, to `pg-1`.
/// After that nothing happens to the nodes or their network, only to the
/// control plane, one fault at a time. A pair whose lease is kept properly has
/// one primary throughout and loses nothing. Without the switch (`moved`
/// false) the lease stays with the member that made it.
pub fn stack(seed: u64, real: bool, moved: bool) -> (Value, Vec<LogLine>) {
    let (acks, ev): (Acks, Events) = Default::default();
    let mut out = json!({});
    let r = detsim::run(cfg(seed), || {
        detsim::set_network((50_000, 400_000), 0);
        let (urls, control) = if real {
            let c = Cluster::start(ClusterOpts::default());
            ((0..3).map(|i| c.url(i)).collect::<Vec<_>>(), Some(c))
        } else {
            let h = detsim::add_host("api");
            detsim::boot(h, "api", || crate::fakeapi::serve(API));
            (vec![format!("{}:{API}", detsim::ip(h))], None)
        };
        let nodes = [detsim::add_host("node-1"), detsim::add_host("node-2")];
        let app = detsim::add_host("app");
        let down: [Arc<Mutex<bool>>; 2] = Default::default();
        let program: Program = {
            let (urls, ev, down) = (urls.clone(), ev.clone(), down.clone());
            Arc::new(move |pod| {
                let name = pod["metadata"]["name"].as_str().unwrap().to_string();
                let i = (name == "pg-1") as usize;
                postgres(Opts {
                    name,
                    mode: Mode::Async,
                    other: detsim::ip(nodes[1 - i]),
                    api: urls.clone(),
                    seen: ev.clone(),
                    step_down: down[i].clone(),
                })
            })
        };
        let idle: Program = Arc::new(|_| loop {
            std::thread::sleep(Duration::from_secs(3600));
        });
        for (i, n) in nodes.iter().enumerate() {
            let (urls, images) = (urls.clone(), vec![("pg", program.clone()), ("idle", idle.clone())]);
            detsim::boot(*n, "kubelet", move || kubelet(&format!("node-{}", i + 1), &urls, &images));
        }
        let pods = |list: Vec<(String, Value)>| {
            let urls = urls.clone();
            from(app, move || {
                let mut api = Api::new(&urls, Duration::from_secs(3));
                for (name, spec) in list {
                    let p = json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "default"}, "spec": spec});
                    while !matches!(api.call("POST", "/api/v1/namespaces/default/pods", Some(&p)), Some((201 | 409, _))) {
                        std::thread::sleep(Duration::from_secs(1));
                    }
                }
            })
        };
        let pg =
            |i: usize| (format!("pg-{i}"), json!({"nodeName": format!("node-{}", i + 1), "containers": [{"name": "pg", "image": "pg"}]}));
        pods(vec![pg(0)]);
        assert!(until(60 * SEC, || last(&ev, "pg-0", "promoted").is_some()), "pg-0 never led");
        // Four pods for the real scheduler to place.
        let spare = |i: usize| (format!("idle-{i}"), json!({"containers": [{"name": "c", "image": "idle"}]}));
        pods(std::iter::once(pg(1)).chain((0..4 * real as usize).map(spare)).collect());
        detsim::sleep(8 * SEC);
        for (i, n) in nodes.into_iter().enumerate() {
            let a = acks.clone();
            detsim::spawn_on(app, "writer", move || writer(format!("pg-{i}"), n, 1_000_000 * i as u64, Duration::from_secs(3), a));
        }
        detsim::sleep(3 * SEC);

        if moved {
            *down[0].lock().unwrap() = true;
            assert!(until(60 * SEC, || last(&ev, "pg-1", "promoted").is_some()), "the planned switch failed");
            *down[0].lock().unwrap() = false;
        }
        detsim::sleep(10 * SEC);
        let quiet = both(&ev, detsim::now());
        let switched = detsim::now();

        for _ in 0..3 {
            let (kind, lasts) = detsim::with_rng(|r| (r.below(4), r.range(500, 8_000) * MS));
            match &control {
                Some(c) => {
                    let i = detsim::with_rng(|r| r.below(3)) as usize;
                    let h = c.hosts[i];
                    let others: Vec<HostId> = c.hosts.iter().copied().filter(|x| *x != h).collect();
                    let cut = |yes| {
                        others.iter().for_each(|o| {
                            detsim::cut(h, *o, yes);
                            detsim::cut(*o, h, yes);
                        })
                    };
                    match kind {
                        0 => detsim::crash(h, Crash::Kill),
                        1 => detsim::crash(h, Crash::PowerLoss),
                        2 => detsim::pause(h, true),
                        _ => cut(true),
                    }
                    detsim::sleep(lasts);
                    match kind {
                        0 | 1 => c.boot(i),
                        2 => detsim::pause(h, false),
                        _ => cut(false),
                    }
                }
                // The same outage as a client sees it: no answer for a while.
                None => {
                    detsim::pause(1, true);
                    detsim::sleep(lasts.min(4 * SEC));
                    detsim::pause(1, false);
                }
            }
            detsim::sleep(6 * SEC);
        }
        detsim::sleep(2 * LEASE.as_nanos() as u64 + 10 * SEC);

        // Promotions nobody asked for, and how many were of the lease's maker.
        let back = ev.lock().unwrap().iter().filter(|e| e.0 > switched && e.2 == "promoted" && e.1 == "pg-0").count();
        out["promotions_of_the_maker"] = json!(back);
        let moves = ev.lock().unwrap().iter().filter(|e| e.0 > switched && e.2 == "promoted").count();
        out["unplanned_promotions"] = json!(moves);
        out["two_primaries_s"] = json!((both(&ev, detsim::now()) - quiet) as f64 / 1e9);
        // The writers go on: only what was confirmed before the question counts.
        let asked = detsim::now();
        let state = from(app, move || nodes.map(rows));
        let primary = state.iter().flatten().find(|s| s.0 == "Primary").map(|s| s.1.clone()).unwrap_or_default();
        let a = acks.lock().unwrap();
        out["confirmed_total"] = json!(a.len());
        out["confirmed_lost"] = json!(a.iter().filter(|a| a.0 < asked && !primary.contains(&a.2)).count());
        if real {
            let urls = urls.clone();
            let bound = from(app, move || {
                let l = Api::new(&urls, Duration::from_secs(3)).call("GET", "/api/v1/namespaces/default/pods", None);
                let l = l.map(|l| l.1["items"].as_array().cloned().unwrap_or_default()).unwrap_or_default();
                l.iter()
                    .filter(|p| p["metadata"]["name"].as_str().unwrap().starts_with("idle") && p["status"]["phase"] == "Running")
                    .count()
            });
            out["spare_pods_running"] = json!(bound);
        }
    });
    out["seed"] = json!(seed);
    out["sim_s"] = json!(r.now as f64 / 1e9);
    (out, r.log)
}
