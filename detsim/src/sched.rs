//! Threads, hosts and virtual time.
//!
//! Every thread of the simulated program is a real OS thread, but only the one
//! holding the baton runs. A thread gives the baton up at the points where the
//! program talks to the operating system: waiting on a futex (which is what
//! every std and tokio lock, channel and park comes down to), sleeping,
//! polling, reading a socket, and, with a probability the seed picks, right
//! after doing something another thread could react to. Who gets it next is
//! drawn from the seed. When nobody can run, the clock jumps to the next
//! timer or message.
//!
//! What that does not explore: two threads racing on plain memory or atomics
//! between such points. They run one after the other here, in an order the
//! seed picks, never interleaved instruction by instruction.

use crate::net::{Net, NetEvent};
use crate::raw;
use crate::rng::Rng;
use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::atomic::{AtomicPtr, AtomicU32, Ordering::*};

pub type Tid = usize;
pub type HostId = usize;
/// Nanoseconds since the run began.
pub type Ns = u64;

pub const US: Ns = 1_000;
pub const MS: Ns = 1_000_000;
pub const SEC: Ns = 1_000_000_000;

/// 2026-01-01T00:00:00Z: where every host's wall clock starts.
const EPOCH: Ns = 1_767_225_600 * SEC;
/// Monotonic clocks start a while after "boot", so that subtracting a little
/// from `Instant::now()` does not underflow.
const UPTIME: Ns = 1_000 * SEC;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum State {
    Runnable,
    Blocked,
    /// Finished, or on a host that crashed: never runs again.
    Gone,
}

pub struct Thread {
    pub host: HostId,
    pub name: String,
    pub baton: AtomicU32,
    pub state: State,
    /// Which wait the thread is in. A waker names the wait it means to end,
    /// so a timer left over from an earlier one does nothing.
    pub wait: u64,
    pub timed_out: bool,
    pub finished: bool,
    pub joiners: Vec<(Tid, u64)>,
    /// What it has printed of a line not yet ended.
    pub line: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct Host {
    pub name: String,
    /// The process is running (not crashed).
    pub up: bool,
    /// The machine answers on the network. A killed process leaves its kernel
    /// behind, which refuses connections; a machine without power does not.
    pub powered: bool,
    /// As SIGSTOP: its threads get no baton, its kernel still receives.
    pub paused: bool,
    /// Counts crashes, so that what a dead incarnation left behind is known.
    pub life: u32,
    /// Wall clock minus true time.
    pub wall_skew: i64,
    /// Parts per million this host's clocks run fast.
    pub drift_ppm: i64,
    /// True time and monotonic reading when the drift was last set.
    pub since: (Ns, Ns),
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Event {
    Wake(Tid, u64),
    Net(NetEvent),
}

#[derive(Clone, Debug)]
pub struct LogLine {
    pub at: Ns,
    pub host: HostId,
    pub text: String,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub seed: u64,
    /// Chance in a thousand that a thread is made to step aside after a call
    /// another thread could react to.
    pub preempt_per_mille: u32,
    /// Stop with an error after this much simulated time.
    pub limit: Ns,
    /// Keep a line for every scheduling decision (slow, large).
    pub trace: bool,
}

pub struct Sim {
    pub cfg: Config,
    pub now: Ns,
    pub rng: Rng,
    pub threads: Vec<Box<Thread>>,
    pub runnable: Vec<Tid>,
    pub running: Tid,
    pub events: BinaryHeap<Reverse<(Ns, u64, Event)>>,
    seq: u64,
    pub futexes: BTreeMap<usize, Vec<(Tid, u64)>>,
    pub pthreads: BTreeMap<u64, Tid>,
    pub hosts: Vec<Host>,
    pub net: Net,
    /// Folds in every decision and every byte delivered: two runs with equal
    /// digests did the same things in the same order.
    pub digest: u64,
    pub switches: u64,
    pub log: Vec<LogLine>,
    pub trace: Vec<String>,
    /// Hosts that ended their own process: exit code, or -1 for an abort.
    pub exits: Vec<(Ns, HostId, i32)>,
    /// The host the next thread created belongs to, if not its creator's.
    pub next_host: Option<HostId>,
}

static SIM: AtomicPtr<Sim> = AtomicPtr::new(std::ptr::null_mut());

thread_local! {
    /// This thread's id plus one; 0 for a thread outside the simulation.
    static ME: Cell<usize> = const { Cell::new(0) };
}

/// The calling thread, if it is a simulated one.
#[inline]
pub fn me() -> Option<Tid> {
    ME.with(|m| m.get().checked_sub(1))
}

/// The simulation's state.
///
/// # Safety
/// Only for the thread holding the baton, and the reference must not be used
/// after the thread has given the baton away ([`reschedule`] and everything
/// that calls it).
#[allow(clippy::mut_from_ref)]
pub unsafe fn sim<'a>() -> &'a mut Sim {
    &mut *SIM.load(Relaxed)
}

pub fn active() -> bool {
    !SIM.load(Relaxed).is_null()
}

fn mix(mut h: u64, v: u64) -> u64 {
    h ^= v.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    h = h.rotate_left(29).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^ (h >> 32)
}

impl Sim {
    pub fn note(&mut self, v: u64) {
        self.digest = mix(self.digest, v);
    }

    pub fn note_bytes(&mut self, b: &[u8]) {
        let mut h = self.digest;
        for c in b.chunks(8) {
            let mut w = [0u8; 8];
            w[..c.len()].copy_from_slice(c);
            h = mix(h, u64::from_le_bytes(w));
        }
        self.digest = mix(h, b.len() as u64);
    }

    pub fn at(&mut self, when: Ns, e: Event) {
        self.seq += 1;
        self.events.push(Reverse((when.max(self.now), self.seq, e)));
    }

    pub fn say(&mut self, host: HostId, text: String) {
        self.log.push(LogLine { at: self.now, host, text });
    }

    pub fn host_of(&self, t: Tid) -> HostId {
        self.threads[t].host
    }

    pub fn mono(&self, h: HostId, at: Ns) -> Ns {
        let h = &self.hosts[h];
        let run = at.saturating_sub(h.since.0) as i128;
        h.since.1 + (run + run * h.drift_ppm as i128 / 1_000_000) as u64
    }

    pub fn wall(&self, h: HostId, at: Ns) -> Ns {
        let skew = self.hosts[h].wall_skew;
        (self.mono(h, at) - UPTIME + EPOCH).saturating_add_signed(skew)
    }

    /// True time at which host `h`'s monotonic clock reads `t`.
    pub fn from_mono(&self, h: HostId, t: Ns) -> Ns {
        let (at, reading) = self.hosts[h].since;
        at + self.span(h, t.saturating_sub(reading))
    }

    /// A span on host `h`'s clock as true time, rounded up: a sleeper never
    /// wakes before its deadline.
    pub fn span(&self, h: HostId, d: Ns) -> Ns {
        let ppm = self.hosts[h].drift_ppm as i128;
        if ppm == 0 {
            return d;
        }
        ((d as i128 * 1_000_000 + 1_000_000 + ppm - 1) / (1_000_000 + ppm)) as u64
    }

    pub fn from_wall(&self, h: HostId, t: Ns) -> Ns {
        let skew = self.hosts[h].wall_skew;
        self.from_mono(h, t.saturating_add_signed(-skew).saturating_sub(EPOCH) + UPTIME)
    }

    /// Put the running thread into a new wait, ended by [`Sim::wake`] with
    /// the number returned or by the deadline.
    pub fn block(&mut self, deadline: Option<Ns>) -> (Tid, u64) {
        let t = self.running;
        let th = &mut self.threads[t];
        debug_assert_eq!(th.state, State::Runnable);
        th.state = State::Blocked;
        th.wait += 1;
        th.timed_out = false;
        let w = th.wait;
        if let Some(d) = deadline {
            self.at(d, Event::Wake(t, w));
        }
        (t, w)
    }

    pub fn wake(&mut self, t: Tid, wait: u64) -> bool {
        let th = &mut self.threads[t];
        if th.state != State::Blocked || th.wait != wait {
            return false;
        }
        th.state = State::Runnable;
        self.runnable.push(t);
        true
    }

    fn fire(&mut self, e: Event) {
        match e {
            Event::Wake(t, w) => {
                if self.wake(t, w) {
                    self.threads[t].timed_out = true;
                }
            }
            Event::Net(e) => crate::net::fire(self, e),
        }
    }

    /// Choose who runs next, moving time forward if nobody can.
    fn next(&mut self) -> Tid {
        loop {
            while let Some(Reverse((when, _, _))) = self.events.peek() {
                if *when > self.now {
                    break;
                }
                let Reverse((_, _, e)) = self.events.pop().unwrap();
                self.fire(e);
            }
            // Threads of a paused host stay in the list and are passed over.
            let hosts = &self.hosts;
            let threads = &self.threads;
            let can = |t: &Tid| !hosts[threads[*t].host].paused;
            let n = self.runnable.iter().filter(|t| can(t)).count();
            if n > 0 {
                let k = self.rng.below(n as u64) as usize;
                let at = (0..self.runnable.len()).filter(|i| can(&self.runnable[*i])).nth(k).unwrap();
                return self.runnable.swap_remove(at);
            }
            match self.events.peek() {
                Some(Reverse((when, _, _))) => self.now = self.now.max(*when),
                None => fatal(self, "deadlock: no thread can run and nothing is due"),
            }
            if self.now > self.cfg.limit {
                fatal(self, "the run passed its time limit");
            }
        }
    }
}

/// The simulation cannot go on. That is a finding about the harness or the
/// program, never something to carry on from.
pub fn fatal(s: &mut Sim, why: &str) -> ! {
    use std::fmt::Write;
    let mut out = format!("detsim: {why} at {:.6}s, seed {}\n", s.now as f64 / 1e9, s.cfg.seed);
    for (i, t) in s.threads.iter().enumerate() {
        if t.state != State::Gone {
            let _ = writeln!(out, "  {i} {:?} host {} {}", t.state, t.host, t.name);
        }
    }
    for l in s.log.iter().rev().take(20).rev() {
        let _ = writeln!(out, "  log {:.6} [{}] {}", l.at as f64 / 1e9, l.host, l.text);
    }
    unsafe {
        raw::syscall6(libc::SYS_write, 2, out.as_ptr() as usize, out.len(), 0, 0, 0);
        raw::syscall6(libc::SYS_exit_group, 101, 0, 0, 0, 0, 0);
    }
    unreachable!()
}

/// Give the baton to whoever the seed says is next and return when it comes
/// back. The caller has either blocked itself ([`Sim::block`]) or wants to
/// step aside, in which case it is still runnable and may be chosen again.
pub fn reschedule() {
    let (mine, theirs): (*const AtomicU32, *const AtomicU32);
    {
        let s = unsafe { sim() };
        let cur = s.running;
        if s.threads[cur].state == State::Runnable {
            s.runnable.push(cur);
        }
        let next = s.next();
        s.switches += 1;
        // Running costs a little: a program that spins on the clock moves it.
        s.now += s.rng.range(200, 2_000);
        s.note(s.now ^ (next as u64) << 48);
        if s.cfg.trace {
            let th = &s.threads[next];
            let line = format!("{} run {next} h{} {}", s.now, th.host, th.name);
            s.trace.push(line);
        }
        s.running = next;
        if next == cur {
            return;
        }
        mine = &s.threads[cur].baton;
        theirs = &s.threads[next].baton;
    }
    // A `Thread` is boxed and never freed, so both stay valid.
    unsafe {
        raw::baton_give(&*theirs);
        raw::baton_wait(&*mine);
    }
}

/// A point where another thread could have got in first.
pub fn maybe_preempt() {
    let s = unsafe { sim() };
    let p = s.cfg.preempt_per_mille;
    if s.rng.chance(p) {
        reschedule();
    }
}

/// Sleep until `deadline` (true time).
pub fn sleep_until(deadline: Ns) {
    unsafe { sim() }.block(Some(deadline));
    reschedule();
}

pub fn new_thread(s: &mut Sim, host: HostId, name: String) -> Tid {
    s.threads.push(Box::new(Thread {
        host,
        name,
        baton: AtomicU32::new(0),
        state: State::Runnable,
        wait: 0,
        timed_out: false,
        finished: false,
        joiners: Vec::new(),
        line: Vec::new(),
    }));
    s.threads.len() - 1
}

/// Called by a new thread before anything else: become `t` and wait to run.
pub fn begin(t: Tid, baton: *const AtomicU32) {
    unsafe { raw::baton_wait(&*baton) };
    ME.with(|m| m.set(t + 1));
}

/// The running thread is done. It hands the baton on and then sleeps for ever
/// instead of exiting: glibc's exit path touches the heap and the stack cache
/// without the baton, which would make addresses differ from run to run.
pub fn finish() -> ! {
    {
        let s = unsafe { sim() };
        let t = s.running;
        s.threads[t].finished = true;
        s.threads[t].state = State::Gone;
        for (j, w) in std::mem::take(&mut s.threads[t].joiners) {
            s.wake(j, w);
        }
    }
    leave()
}

/// Hand the baton on without ever wanting it back.
pub fn leave() -> ! {
    let theirs: *const AtomicU32;
    {
        let s = unsafe { sim() };
        let next = s.next();
        s.switches += 1;
        s.now += s.rng.range(200, 2_000);
        s.note(s.now ^ (next as u64) << 48);
        s.running = next;
        theirs = &s.threads[next].baton;
    }
    raw::baton_give(unsafe { &*theirs });
    raw::park_forever()
}

/// Every thread of `h` stops where it is, for good.
pub fn stop_threads(s: &mut Sim, h: HostId) {
    for t in s.threads.iter_mut().filter(|t| t.host == h) {
        t.state = State::Gone;
    }
    let threads = &s.threads;
    s.runnable.retain(|t| threads[*t].state == State::Runnable);
    for q in s.futexes.values_mut() {
        q.retain(|(t, _)| threads[*t].state != State::Gone);
    }
}

/// Make the calling thread the first of a new simulation, on host 0.
pub fn start(cfg: Config) {
    assert!(!active(), "one simulation to a process");
    let seed = cfg.seed;
    let s = Box::new(Sim {
        cfg,
        now: 0,
        rng: Rng::new(seed),
        threads: Vec::with_capacity(4096),
        runnable: Vec::with_capacity(256),
        running: 0,
        events: BinaryHeap::with_capacity(4096),
        seq: 0,
        futexes: BTreeMap::new(),
        pthreads: BTreeMap::new(),
        hosts: Vec::new(),
        net: Net::default(),
        digest: seed,
        switches: 0,
        log: Vec::new(),
        trace: Vec::new(),
        exits: Vec::new(),
        next_host: None,
    });
    let p = Box::into_raw(s);
    let s = unsafe { &mut *p };
    s.hosts.push(new_host("director"));
    new_thread(s, 0, "main".into());
    SIM.store(p, Release);
    ME.with(|m| m.set(1));
}

/// The calling thread is no longer part of the simulation.
pub fn end() {
    ME.with(|m| m.set(0));
}

pub fn new_host(name: &str) -> Host {
    Host { name: name.into(), up: true, powered: true, paused: false, life: 0, wall_skew: 0, drift_ppm: 0, since: (0, UPTIME) }
}
