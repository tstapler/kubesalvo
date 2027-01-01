//! A Postgres pair, as small as it can be and still go wrong the way one does.
//!
//! Each member has a log, a disk and sessions. The primary appends, syncs,
//! and answers; in `Strict` mode it answers only once the other member has
//! the write on disk too. The standby follows the primary's log. Beside them
//! runs an agent that holds a write lease in the Kubernetes API, with the
//! rules client-go's leader election has (`tryAcquireOrRenew`): the holder
//! renews every `RETRY` and steps down if it could not for `DEADLINE`; the
//! other takes the lease once it has seen no change in it for `LEASE`, by its
//! own clock. Patroni's rules come to the same with its `ttl`, `loop_wait` and
//! `retry_timeout`; the numbers are those of a small test of two
//! real Postgres servers, which is not in this repository.
//!
//! Nothing here knows about frozen or cut off primaries. Whether one goes on
//! confirming writes is what the model is asked.
//!
//! Not modelled: transactions, queries, checkpoints, more than one standby,
//! delayed apply, slots; rewinding a returned primary takes no time.

use crate::node::{stamp, Api};
use detsim::{Ns, MS};
use rocksdb::{ColumnFamilyDescriptor, DBWithThreadMode, MultiThreaded, Options, WriteBatch, WriteOptions};
use serde_json::{json, Value};
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

pub const SQL: u16 = 5432;
const WAL: u16 = 5433;
pub const LEASE: Duration = Duration::from_secs(20);
pub const RETRY: Duration = Duration::from_secs(5);
pub const DEADLINE: Duration = Duration::from_secs(10);
/// From the decision to stop until the last session is gone: a fast shutdown.
pub const STOPPING: (Ns, Ns) = (50 * MS, 300 * MS);
pub const LEASES: &str = "/apis/coordination.k8s.io/v1/namespaces/default/leases";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Async,
    Strict,
}

#[derive(Clone)]
pub struct Opts {
    pub name: String,
    pub mode: Mode,
    /// The other member's address.
    pub other: String,
    pub api: Vec<String>,
    pub seen: Events,
    /// Set to hand the lease over on purpose (a planned switch).
    pub step_down: Arc<Mutex<bool>>,
}

/// What happened, for the checker: (when, member, what). Written outside the
/// model's own messages, and read by nothing in the model.
pub type Events = Arc<Mutex<Vec<(Ns, String, &'static str)>>>;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Role {
    Standby,
    Primary,
}

/// One insert: the timeline it was written on, and its row.
type Entry = (u64, u64);
type Db = DBWithThreadMode<MultiThreaded>;

struct State {
    role: Role,
    timeline: u64,
    log: Vec<Entry>,
    /// Entries the other member has on disk, while it follows this one.
    confirmed: usize,
    /// Counts demotions: a session from before one is cut off.
    life: u64,
}

struct Pg {
    o: Opts,
    db: Db,
    st: Mutex<State>,
    cv: Condvar,
}

/// The pod's program.
pub fn postgres(o: Opts) {
    let opts = Options::default();
    let db = Db::open_cf_descriptors(&opts, format!("pg-{}", o.name), vec![ColumnFamilyDescriptor::new("wal", Options::default())])
        .expect("data directory");
    let log: Vec<Entry> = {
        let cf = db.cf_handle("wal").unwrap();
        db.iterator_cf(&cf, rocksdb::IteratorMode::Start).map(|i| decode(&i.unwrap().1)).collect()
    };
    let timeline = log.last().map_or(0, |e| e.0);
    let st = State { role: Role::Standby, timeline, log, confirmed: 0, life: 0 };
    let pg = Arc::new(Pg { o, db, st: Mutex::new(st), cv: Condvar::new() });
    let spawn = |name: &str, f: fn(&Arc<Pg>)| {
        let pg = pg.clone();
        std::thread::Builder::new().name(name.into()).spawn(move || f(&pg)).unwrap();
    };
    spawn("pg-sessions", |pg| listen(pg, SQL, session));
    spawn("pg-walsender", |pg| listen(pg, WAL, send_wal));
    spawn("pg-walreceiver", receive_wal);
    agent(&pg);
}

fn decode(b: &[u8]) -> Entry {
    (u64::from_be_bytes(b[..8].try_into().unwrap()), u64::from_be_bytes(b[8..].try_into().unwrap()))
}

fn listen(pg: &Arc<Pg>, port: u16, f: fn(&Arc<Pg>, BufReader<TcpStream>) -> io::Result<()>) {
    let l = TcpListener::bind(("0.0.0.0", port)).expect("bind");
    for c in l.incoming().flatten() {
        let pg = pg.clone();
        std::thread::spawn(move || f(&pg, BufReader::new(c)));
    }
}

fn line(c: &mut BufReader<TcpStream>) -> io::Result<Vec<String>> {
    let mut l = String::new();
    if c.read_line(&mut l)? == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(l.split_whitespace().map(str::to_string).collect())
}

fn num(w: &[String], i: usize) -> u64 {
    w.get(i).and_then(|s| s.parse().ok()).unwrap_or(0)
}

impl Pg {
    fn st(&self) -> MutexGuard<'_, State> {
        self.st.lock().unwrap()
    }

    fn event(&self, what: &'static str) {
        self.o.seen.lock().unwrap().push((detsim::now(), self.o.name.clone(), what));
        detsim::say(format!("{}: {what}", self.o.name));
    }

    /// Put entries `from..` on disk; `cut` drops what was there from `from`.
    fn persist(&self, from: usize, entries: &[Entry], cut: bool) {
        let cf = self.db.cf_handle("wal").unwrap();
        let mut b = WriteBatch::default();
        if cut {
            b.delete_range_cf(&cf, (from as u64).to_be_bytes(), u64::MAX.to_be_bytes());
        }
        for (i, e) in entries.iter().enumerate() {
            let v = [e.0.to_be_bytes(), e.1.to_be_bytes()].concat();
            b.put_cf(&cf, ((from + i) as u64).to_be_bytes(), v);
        }
        let mut sync = WriteOptions::default();
        sync.set_sync(true);
        self.db.write_opt(b, &sync).expect("wal write");
    }
}

/// `W <row>` inserts; `R` reads every row.
fn session(pg: &Arc<Pg>, mut c: BufReader<TcpStream>) -> io::Result<()> {
    let life = pg.st().life;
    loop {
        let w = line(&mut c)?;
        let answer = match w[0].as_str() {
            "W" => insert(pg, num(&w, 1), life),
            _ => {
                let st = pg.st();
                let rows: Vec<String> = st.log.iter().map(|e| e.1.to_string()).collect();
                Ok(format!("{:?} {}", st.role, rows.join(",")))
            }
        };
        match answer {
            Ok(a) => c.get_mut().write_all(format!("OK {a}\n").as_bytes())?,
            Err(why) => c.get_mut().write_all(format!("ERR {why}\n").as_bytes())?,
        }
        if pg.st().life != life {
            return Ok(()); // the server was shut down under this session
        }
    }
}

fn insert(pg: &Arc<Pg>, row: u64, life: u64) -> Result<String, &'static str> {
    let (at, entry) = {
        let mut st = pg.st();
        if st.role != Role::Primary || st.life != life {
            return Err("read-only");
        }
        let e = (st.timeline, row);
        st.log.push(e);
        (st.log.len() - 1, e)
    };
    pg.cv.notify_all();
    pg.persist(at, &[entry], false);
    let mut st = pg.st();
    while pg.o.mode == Mode::Strict && st.confirmed <= at && st.life == life {
        st = pg.cv.wait(st).unwrap();
    }
    if st.life != life {
        return Err("terminating connection due to administrator command");
    }
    Ok(at.to_string())
}

/// Stream the log to a standby: first where its own stops agreeing, then
/// everything after, then whatever comes.
fn send_wal(pg: &Arc<Pg>, mut c: BufReader<TcpStream>) -> io::Result<()> {
    let hello = line(&mut c)?;
    let theirs: Vec<Entry> =
        hello.iter().skip(1).filter_map(|e| e.split_once(':')).map(|(a, b)| (a.parse().unwrap(), b.parse().unwrap())).collect();
    let (mut at, life) = {
        let mut st = pg.st();
        if st.role != Role::Primary {
            return Ok(());
        }
        let same = st.log.iter().zip(&theirs).take_while(|(a, b)| a == b).count();
        st.confirmed = same;
        (same, st.life)
    };
    c.get_mut().write_all(format!("AT {at}\n").as_bytes())?;
    {
        // Confirmations come back on the same connection.
        let (pg, mut c) = (pg.clone(), BufReader::new(c.get_ref().try_clone()?));
        std::thread::spawn(move || {
            while let Ok(w) = line(&mut c) {
                let mut st = pg.st();
                if st.life != life {
                    return;
                }
                st.confirmed = st.confirmed.max(num(&w, 1) as usize);
                drop(st);
                pg.cv.notify_all();
            }
        });
    }
    loop {
        let new: Vec<Entry> = {
            let mut st = pg.st();
            loop {
                if st.life != life {
                    return Ok(());
                }
                if st.log.len() > at {
                    break st.log[at..].to_vec();
                }
                let (back, idle) = pg.cv.wait_timeout(st, Duration::from_secs(1)).unwrap();
                st = back;
                if idle.timed_out() {
                    break vec![]; // a keepalive
                }
            }
        };
        at += new.len();
        let text: Vec<String> = new.iter().map(|e| format!("{}:{}", e.0, e.1)).collect();
        c.get_mut().write_all(format!("LOG {}\n", text.join(" ")).as_bytes())?;
    }
}

fn receive_wal(pg: &Arc<Pg>) {
    loop {
        if pg.st().role == Role::Standby {
            let _ = follow(pg);
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn follow(pg: &Arc<Pg>) -> io::Result<()> {
    let to = format!("{}:{WAL}", pg.o.other).parse().unwrap();
    let c = TcpStream::connect_timeout(&to, Duration::from_secs(3))?;
    // As wal_receiver_timeout: a primary that says nothing is not there.
    c.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut c = BufReader::new(c);
    let (mine, life) = {
        let st = pg.st();
        (st.log.iter().map(|e| format!("{}:{}", e.0, e.1)).collect::<Vec<_>>(), st.life)
    };
    c.get_mut().write_all(format!("FROM {}\n", mine.join(" ")).as_bytes())?;
    let w = line(&mut c)?;
    let mut at = num(&w, 1) as usize;
    {
        // What this member wrote alone goes (pg_rewind).
        let mut st = pg.st();
        if st.role != Role::Standby || st.life != life {
            return Ok(());
        }
        st.log.truncate(at);
    }
    pg.persist(at, &[], true);
    loop {
        let w = line(&mut c)?;
        let new: Vec<Entry> =
            w.iter().skip(1).filter_map(|e| e.split_once(':')).map(|(a, b)| (a.parse().unwrap(), b.parse().unwrap())).collect();
        {
            let mut st = pg.st();
            if st.role != Role::Standby || st.life != life {
                return Ok(());
            }
            st.log.extend(&new);
        }
        pg.persist(at, &new, false);
        at += new.len();
        c.get_mut().write_all(format!("HAVE {at}\n").as_bytes())?;
    }
}

// ---- The agent -----------------------------------------------------------------

struct Elector {
    api: Api,
    me: String,
    /// The lease as last read, and when it was last seen to change.
    observed: Option<(Value, Instant)>,
}

impl Elector {
    fn holds(&self) -> bool {
        self.observed.as_ref().is_some_and(|(l, _)| l["spec"]["holderIdentity"] == self.me.as_str())
    }

    fn observe(&mut self, l: Value) {
        if self.observed.as_ref().is_none_or(|(o, _)| o["spec"] != l["spec"]) {
            self.observed = Some((l, Instant::now()));
        } else if let Some((o, _)) = &mut self.observed {
            *o = l;
        }
    }

    fn write(&mut self, mut l: Value, holder: &str) -> bool {
        let spec = json!({"holderIdentity": holder, "leaseDurationSeconds": LEASE.as_secs(), "renewTime": stamp()});
        l["spec"] = spec;
        match self.api.call("PUT", &format!("{LEASES}/pg"), Some(&l)) {
            Some((200, l)) => {
                self.observe(l);
                true
            }
            _ => false,
        }
    }

    /// client-go's `tryAcquireOrRenew`.
    fn try_hold(&mut self) -> bool {
        let l = match self.api.call("GET", &format!("{LEASES}/pg"), None) {
            Some((200, l)) => l,
            Some((404, _)) => {
                let l = json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": {"name": "pg", "namespace": "default"},
                    "spec": {"holderIdentity": self.me, "leaseDurationSeconds": LEASE.as_secs(), "renewTime": stamp()}});
                return match self.api.call("POST", LEASES, Some(&l)) {
                    Some((201, l)) => {
                        self.observe(l);
                        true
                    }
                    _ => false,
                };
            }
            _ => return false,
        };
        self.observe(l.clone());
        let held = l["spec"]["holderIdentity"].as_str().is_some_and(|h| !h.is_empty());
        let fresh = self.observed.as_ref().is_some_and(|(_, at)| at.elapsed() < LEASE);
        if held && fresh && !self.holds() {
            return false;
        }
        let me = self.me.clone();
        self.write(l, &me)
    }
}

fn agent(pg: &Arc<Pg>) {
    let mut e = Elector { api: Api::new(&pg.o.api, Duration::from_secs(3)), me: pg.o.name.clone(), observed: None };
    loop {
        // Standing by: client-go's `acquire`.
        while *pg.o.step_down.lock().unwrap() || !e.try_hold() {
            std::thread::sleep(RETRY);
        }
        promote(pg);
        // Leading: client-go's `renew`.
        let mut good = Instant::now();
        loop {
            std::thread::sleep(RETRY);
            if *pg.o.step_down.lock().unwrap() {
                demote(pg, true);
                if let Some((l, _)) = e.observed.clone() {
                    e.write(l, ""); // released, as ReleaseOnCancel does
                }
                break;
            }
            let ok = loop {
                if e.try_hold() {
                    break true;
                }
                // Somebody else has it, or there was no renewing it in time.
                let lost = !e.holds();
                if lost || good.elapsed() >= DEADLINE {
                    break false;
                }
                std::thread::sleep(Duration::from_millis(500));
            };
            if !ok {
                demote(pg, false);
                break;
            }
            good = Instant::now();
        }
    }
}

fn promote(pg: &Arc<Pg>) {
    let mut st = pg.st();
    st.role = Role::Primary;
    st.timeline = st.timeline.max(st.log.last().map_or(0, |e| e.0)) + 1;
    st.life += 1;
    st.confirmed = 0;
    drop(st);
    pg.cv.notify_all();
    pg.event("promoted");
}

/// Stop being the primary. A planned stop refuses new writes first and waits
/// for the standby to have the rest, as Postgres does on a clean shutdown; one
/// forced by a lost lease cannot wait.
fn demote(pg: &Arc<Pg>, planned: bool) {
    pg.event("stopping");
    let t = detsim::with_rng(|r| r.range(STOPPING.0, STOPPING.1));
    std::thread::sleep(Duration::from_nanos(t));
    let mut st = pg.st();
    st.role = Role::Standby;
    if planned {
        let end = Instant::now() + Duration::from_secs(3);
        while st.confirmed < st.log.len() && Instant::now() < end {
            st = pg.cv.wait_timeout(st, Duration::from_millis(100)).unwrap().0;
        }
    }
    st.life += 1;
    drop(st);
    pg.cv.notify_all();
    pg.event("demoted");
}
