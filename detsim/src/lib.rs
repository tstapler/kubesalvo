//! Deterministic simulation of ordinary threaded Linux programs.
//!
//! Several "hosts" run in one process. Each is a program as it is: its own
//! threads, its own tokio runtimes, `std::thread::sleep`, `std::net`, std and
//! tokio locks and channels, none of them changed or aware. What is simulated
//! sits under them, at the system calls they end in: the clock, the scheduler,
//! the network and the source of randomness. All of it follows from one seed,
//! so a run can be had again exactly.
//!
//! ```no_run
//! let report = detsim::run(detsim::Config::seed(7), || {
//!     let a = detsim::add_host("a");
//!     detsim::spawn_on(a, "server", || { /* any blocking code */ });
//!     std::thread::sleep(std::time::Duration::from_secs(5)); // takes no time
//!     detsim::crash(a, detsim::Crash::PowerLoss);
//! });
//! ```
//!
//! The thread that calls [`run`] becomes the *director*: it is on host 0,
//! outside every fault, and does to the others what the functions here offer.

mod interpose;
mod net;
mod raw;
mod rng;
mod sched;

pub use net::unix_port;
pub use rng::Rng;
pub use sched::{Config, HostId, LogLine, Ns, MS, SEC, US};

use sched::{sim, Sim};
use std::collections::BTreeSet;
use std::sync::Mutex;

impl Config {
    pub fn seed(seed: u64) -> Config {
        Config { seed, preempt_per_mille: 50, limit: 3_600 * SEC, trace: false }
    }
}

#[derive(Debug)]
pub struct Report {
    pub digest: u64,
    /// Simulated time the run covered.
    pub now: Ns,
    pub switches: u64,
    pub threads: usize,
    pub segments: u64,
    pub net_bytes: u64,
    pub log: Vec<LogLine>,
    pub trace: Vec<String>,
    /// Hosts that ended their own process: when, which, exit code.
    pub exits: Vec<(Ns, HostId, i32)>,
}

/// Run `f` as the director of a new simulation. One to a process: threads of
/// hosts that crashed, and of those still up at the end, are left asleep.
pub fn run(cfg: Config, f: impl FnOnce()) -> Report {
    sched::start(cfg);
    f();
    // From here on this is an ordinary program again; the others sleep.
    sched::end();
    let s = unsafe { sim() };
    Report {
        digest: s.digest,
        now: s.now,
        switches: s.switches,
        threads: s.threads.len(),
        segments: s.net.segments,
        net_bytes: s.net.bytes,
        log: std::mem::take(&mut s.log),
        trace: std::mem::take(&mut s.trace),
        exits: std::mem::take(&mut s.exits),
    }
}

/// Leave at once, without running anything of the program's.
pub fn leave(code: i32) -> ! {
    unsafe { raw::syscall6(libc::SYS_exit_group, code as usize, 0, 0, 0, 0, 0) };
    unreachable!()
}

/// Start this program again with what would make two runs of a seed differ
/// taken away: address randomisation, the environment, a heap that depends on
/// how many cores there are, and migration between cores (which only costs
/// time). Call first thing in `main`; returns in the prepared process.
pub fn prepare(cpu: usize) {
    unsafe {
        const MARK: &str = "DETSIM_PREPARED";
        if std::env::var_os(MARK).is_none() {
            libc::personality(libc::ADDR_NO_RANDOMIZE as libc::c_ulong);
            use std::os::unix::process::CommandExt;
            let e = std::process::Command::new("/proc/self/exe").args(std::env::args_os().skip(1)).env_clear().env(MARK, "1").exec();
            panic!("cannot start again: {e}");
        }
        libc::mallopt(libc::M_ARENA_MAX, 1);
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        let n = std::thread::available_parallelism().map_or(1, |n| n.get());
        libc::CPU_SET(cpu % n, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set);
    }
}

pub fn now() -> Ns {
    unsafe { sim() }.now
}

/// Whether the caller is a simulated thread.
pub fn simulated() -> bool {
    sched::me().is_some()
}

/// The host the calling thread is on.
pub fn here() -> HostId {
    let s = unsafe { sim() };
    s.host_of(s.running)
}

/// Draw from the run's randomness.
pub fn with_rng<R>(f: impl FnOnce(&mut Rng) -> R) -> R {
    f(&mut unsafe { sim() }.rng)
}

/// Let the calling thread step aside where the seed says so: for a model of
/// something that would otherwise never let go (a disk, say).
pub fn yield_point() {
    sched::maybe_preempt();
}

pub fn sleep(ns: Ns) {
    let until = unsafe { sim() }.now + ns;
    sched::sleep_until(until);
}

/// A line in the run's log, as the calling thread's host.
pub fn say(text: impl Into<String>) {
    let h = here();
    unsafe { sim() }.say(h, text.into());
}

pub fn add_host(name: &str) -> HostId {
    let s = unsafe { sim() };
    assert!(s.hosts.len() < 250, "a host's address is one byte");
    s.hosts.push(sched::new_host(name));
    s.hosts.len() - 1
}

pub fn host_name(h: HostId) -> String {
    unsafe { sim() }.hosts[h].name.clone()
}

pub fn ip(h: HostId) -> String {
    std::net::Ipv4Addr::from(net::ip_of(h)).to_string()
}

/// Start a thread on `h`; the threads it starts are on `h` too.
pub fn spawn_on(h: HostId, name: &str, f: impl FnOnce() + Send + 'static) {
    unsafe { sim() }.next_host = Some(h);
    std::thread::Builder::new().name(name.into()).spawn(f).expect("spawn");
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Crash {
    /// As SIGKILL: what the process had written is in the page cache and
    /// survives, and its kernel resets its connections.
    Kill,
    /// The machine lost power: writes not synced may be gone, and its peers
    /// hear nothing.
    PowerLoss,
}

type Hook = Box<dyn Fn(HostId, bool) + Send>;
static ON_CRASH: Mutex<Vec<Hook>> = Mutex::new(Vec::new());

/// Be told when a host crashes, and whether it lost power: for models of what
/// a host keeps (its disk).
pub fn on_crash(f: impl Fn(HostId, bool) + Send + 'static) {
    ON_CRASH.lock().unwrap().push(Box::new(f));
}

pub(crate) fn crash_host(s: &mut Sim, h: HostId, powered: bool) {
    s.hosts[h].up = false;
    s.hosts[h].powered = powered;
    s.hosts[h].paused = false;
    s.hosts[h].life += 1;
    sched::stop_threads(s, h);
    net::host_down(s, h);
    for f in ON_CRASH.lock().unwrap().iter() {
        f(h, !powered);
    }
}

/// Crash `h` where it stands. Nothing of it runs again until [`boot`].
pub fn crash(h: HostId, how: Crash) {
    let s = unsafe { sim() };
    assert!(h != 0 && h != s.host_of(s.running), "the caller cannot crash itself");
    if s.hosts[h].up {
        crash_host(s, h, how == Crash::Kill);
    }
}

/// Bring `h` back with `main` as its first thread.
pub fn boot(h: HostId, name: &str, main: impl FnOnce() + Send + 'static) {
    let s = unsafe { sim() };
    s.hosts[h].up = true;
    s.hosts[h].powered = true;
    spawn_on(h, name, main);
}

pub fn is_up(h: HostId) -> bool {
    unsafe { sim() }.hosts[h].up
}

/// As SIGSTOP and SIGCONT.
pub fn pause(h: HostId, yes: bool) {
    let s = unsafe { sim() };
    assert!(h != s.host_of(s.running));
    s.hosts[h].paused = yes;
}

/// Cut or mend the link from `a` to `b`, that direction only.
pub fn cut(a: HostId, b: HostId, yes: bool) {
    let cuts: &mut BTreeSet<_> = &mut unsafe { sim() }.net.cut;
    if yes {
        cuts.insert((a, b));
    } else {
        cuts.remove(&(a, b));
    }
}

pub fn heal_network() {
    unsafe { sim() }.net.cut.clear();
}

/// Latency range for every message, and how many in a thousand are lost (and
/// so arrive late, after TCP's retransmission).
pub fn set_network(latency: (Ns, Ns), loss_per_mille: u32) {
    let n = &mut unsafe { sim() }.net;
    n.latency = latency;
    n.loss_per_mille = loss_per_mille;
}

/// How far `h`'s wall clock is from true time, and how many parts per million
/// its clocks run fast.
pub fn set_clock(h: HostId, wall_skew: i64, drift_ppm: i64) {
    let s = unsafe { sim() };
    let since = (s.now, s.mono(h, s.now));
    let host = &mut s.hosts[h];
    host.since = since;
    host.wall_skew = wall_skew;
    host.drift_ppm = drift_ppm;
}
