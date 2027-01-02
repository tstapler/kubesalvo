//! File descriptors that are not the kernel's: TCP between simulated hosts,
//! eventfds and epoll.
//!
//! The network is modelled where TCP meets the application. A write is a
//! segment that arrives after a latency drawn from the seed, in order. A
//! packet that is lost, or sent into a cut link, is a segment that arrives
//! after the retransmissions it took, as TCP would have it: an application
//! over TCP never sees a gap or a reordering inside a connection, it sees
//! silence, then everything, or a reset. Messages on different connections
//! overtake each other freely.
//!
//! Links are cut one direction at a time. Host `h` is `10.0.0.h`.
//!
//! A unix socket a host listens on is a port of that host, which
//! [`unix_port`] names: others reach it as they would a small proxy beside it.

use crate::sched::{Event, HostId, Ns, Sim, State, Tid, MS, SEC, US};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Simulated descriptors start here; anything below is the real kernel's.
pub const FD_BASE: i32 = 1 << 20;
/// Bytes a connection holds in flight before a writer has to wait.
const WINDOW: usize = 1 << 18;
const RTO: Ns = 200 * MS;
const RTO_MAX: Ns = 2 * SEC;

pub type Id = u64;
pub type Addr = (u32, u16);

pub fn ip_of(h: HostId) -> u32 {
    u32::from_be_bytes([10, 0, 0, h as u8])
}

/// The port that stands for the unix socket at `path`, out of the way of the
/// ports programs choose and of those the system hands out.
pub fn unix_port(path: &str) -> u16 {
    let h = path.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100_0000_01b3));
    20_000 + (h % 10_000) as u16
}

fn host_at(s: &Sim, from: HostId, ip: u32) -> Option<HostId> {
    let b = ip.to_be_bytes();
    match b {
        [127, ..] | [0, 0, 0, 0] => Some(from),
        [10, 0, 0, h] if (h as usize) < s.hosts.len() => Some(h as usize),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum NetEvent {
    /// A connection request reaches where it was going (attempt number).
    Syn(Id, u32),
    /// The answer reaches the caller.
    Connected(Id),
    Refused(Id),
    /// The head of this stream's outgoing queue is due at the other end.
    Deliver(Id),
}

#[derive(Debug)]
pub enum What {
    Data(Vec<u8>),
    Fin,
    Rst,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Conn {
    New,
    Connecting,
    Up,
    Failed(i32),
}

pub struct Stream {
    pub conn: Conn,
    pub local: Addr,
    pub remote: Addr,
    pub peer: Option<Id>,
    pub rx: VecDeque<u8>,
    pub rx_fin: bool,
    pub rst: bool,
    /// The reset was reported once; after that reads are end of file.
    pub rst_seen: bool,
    pub out: VecDeque<(Ns, What)>,
    pub inflight: usize,
    pub pump: bool,
    pub backoff: u32,
    pub wr_shut: bool,
    /// Made as a unix socket.
    pub unix: bool,
    pub rcv_timeo: Option<Ns>,
}

pub enum Kind {
    Stream(Stream),
    Listener { addr: Addr, backlog: VecDeque<Id>, cap: usize, unix: bool },
    EventFd(u64),
    Epoll(Epoll),
}

#[derive(Default)]
pub struct Epoll {
    /// Registrations by descriptor: the object, the events asked for, the
    /// caller's token.
    pub regs: BTreeMap<i32, (Id, u32, u64)>,
    /// Descriptors something happened on since they were last reported.
    pub ready: VecDeque<i32>,
}

pub struct Obj {
    pub host: HostId,
    pub kind: Kind,
    pub nonblock: bool,
    /// Descriptors open on it. At 0 the program is done with it, though a
    /// stream lives on until what it sent has arrived.
    pub refs: u32,
    pub waiters: Vec<(Tid, u64)>,
    /// The epolls it is registered with: (epoll, descriptor).
    pub watched: BTreeSet<(Id, i32)>,
}

pub struct Net {
    pub objs: BTreeMap<Id, Obj>,
    pub fds: BTreeMap<i32, Id>,
    next_id: Id,
    next_fd: i32,
    next_port: u16,
    pub listeners: BTreeMap<(HostId, u16), Id>,
    /// Directed links that carry nothing.
    pub cut: BTreeSet<(HostId, HostId)>,
    pub latency: (Ns, Ns),
    /// Chance in a thousand that a segment needs retransmitting.
    pub loss_per_mille: u32,
    pub segments: u64,
    pub bytes: u64,
}

impl Default for Net {
    fn default() -> Net {
        Net {
            objs: BTreeMap::new(),
            fds: BTreeMap::new(),
            next_id: 1,
            next_fd: FD_BASE,
            next_port: 32_768,
            listeners: BTreeMap::new(),
            cut: BTreeSet::new(),
            latency: (50 * US, 500 * US),
            loss_per_mille: 0,
            segments: 0,
            bytes: 0,
        }
    }
}

pub fn stream(port: u16, host: HostId) -> Kind {
    Kind::Stream(Stream {
        conn: Conn::New,
        local: (ip_of(host), port),
        remote: (0, 0),
        peer: None,
        rx: VecDeque::new(),
        rx_fin: false,
        rst: false,
        rst_seen: false,
        out: VecDeque::new(),
        inflight: 0,
        pump: false,
        backoff: 0,
        wr_shut: false,
        unix: false,
        rcv_timeo: None,
    })
}

impl Net {
    pub fn insert(&mut self, host: HostId, kind: Kind, nonblock: bool) -> Id {
        let id = self.next_id;
        self.next_id += 1;
        let obj = Obj { host, kind, nonblock, refs: 0, waiters: Vec::new(), watched: BTreeSet::new() };
        self.objs.insert(id, obj);
        id
    }

    pub fn open(&mut self, id: Id) -> i32 {
        let fd = self.next_fd;
        self.next_fd += 1;
        self.fds.insert(fd, id);
        self.objs.get_mut(&id).unwrap().refs += 1;
        fd
    }

    pub fn port(&mut self) -> u16 {
        self.next_port = if self.next_port >= 60_999 { 32_768 } else { self.next_port + 1 };
        self.next_port
    }

    pub fn obj(&mut self, fd: i32) -> Option<(Id, &mut Obj)> {
        let id = *self.fds.get(&fd)?;
        Some((id, self.objs.get_mut(&id)?))
    }

    pub fn st(&mut self, id: Id) -> Option<&mut Stream> {
        match self.objs.get_mut(&id) {
            Some(Obj { kind: Kind::Stream(s), .. }) => Some(s),
            _ => None,
        }
    }
}

/// What `epoll` and `poll` would report of an object now.
pub fn readiness(o: &Obj) -> u32 {
    let (i, out, rdhup, hup, err) =
        (libc::EPOLLIN as u32, libc::EPOLLOUT as u32, libc::EPOLLRDHUP as u32, libc::EPOLLHUP as u32, libc::EPOLLERR as u32);
    match &o.kind {
        Kind::EventFd(n) => out | if *n > 0 { i } else { 0 },
        Kind::Listener { backlog, .. } => {
            if backlog.is_empty() {
                0
            } else {
                i
            }
        }
        Kind::Epoll(e) => {
            if e.ready.is_empty() {
                0
            } else {
                i
            }
        }
        Kind::Stream(s) => match s.conn {
            Conn::New => out | hup,
            Conn::Connecting => 0,
            Conn::Failed(_) => i | out | rdhup | hup | err,
            Conn::Up => {
                let mut m = 0;
                if !s.rx.is_empty() || s.rx_fin || s.rst {
                    m |= i;
                }
                if s.rx_fin || s.rst {
                    m |= rdhup;
                }
                if s.rst || (s.rx_fin && s.wr_shut) {
                    m |= hup;
                }
                if s.rst {
                    m |= err;
                }
                if s.inflight < WINDOW || s.rst {
                    m |= out;
                }
                m
            }
        },
    }
}

/// Something happened on `id`: whoever waits on it looks again, and every
/// epoll watching it has an edge.
pub fn notify(s: &mut Sim, id: Id) {
    let Some(o) = s.net.objs.get_mut(&id) else { return };
    let waiters = std::mem::take(&mut o.waiters);
    let watched: Vec<_> = o.watched.iter().copied().collect();
    let now = readiness(o);
    for (t, w) in waiters {
        s.wake(t, w);
    }
    for (ep, fd) in watched {
        mark(s, ep, fd, now);
    }
}

pub fn mark(s: &mut Sim, ep: Id, fd: i32, now: u32) {
    let Some(Obj { kind: Kind::Epoll(e), waiters, .. }) = s.net.objs.get_mut(&ep) else { return };
    let Some((_, want, _)) = e.regs.get(&fd) else { return };
    let want = want | (libc::EPOLLHUP | libc::EPOLLERR) as u32;
    if now & want == 0 || e.ready.contains(&fd) {
        return;
    }
    e.ready.push_back(fd);
    for (t, w) in std::mem::take(waiters) {
        s.wake(t, w);
    }
}

fn latency(s: &mut Sim) -> Ns {
    let (lo, hi) = s.net.latency;
    let mut l = s.rng.range(lo, hi);
    let mut rto = RTO;
    while s.rng.chance(s.net.loss_per_mille) {
        l += rto;
        rto = (rto * 2).min(RTO_MAX);
    }
    l
}

fn blocked(s: &Sim, from: HostId, to: HostId) -> bool {
    from != to && (s.net.cut.contains(&(from, to)) || !s.hosts[to].powered || !s.hosts[from].powered)
}

pub fn connect(s: &mut Sim, id: Id, to: Addr) {
    let o = s.net.objs.get(&id).unwrap();
    let from = o.host;
    let port = s.net.port();
    let st = s.net.st(id).unwrap();
    st.local = (ip_of(from), port);
    st.remote = to;
    st.conn = Conn::Connecting;
    let when = s.now + latency(s);
    s.at(when, Event::Net(NetEvent::Syn(id, 0)));
}

/// Queue something for the other end.
pub fn send(s: &mut Sim, id: Id, what: What) {
    let lat = latency(s);
    let now = s.now;
    let st = s.net.st(id).unwrap();
    // In order: never due before what was sent earlier.
    let due = (now + lat).max(st.out.back().map_or(0, |(t, _)| *t));
    if let What::Data(d) = &what {
        st.inflight += d.len();
    }
    st.out.push_back((due, what));
    if !st.pump {
        st.pump = true;
        s.at(due, Event::Net(NetEvent::Deliver(id)));
    }
}

/// How many bytes a writer may send now.
pub fn room(st: &Stream) -> usize {
    WINDOW.saturating_sub(st.inflight)
}

pub fn fire(s: &mut Sim, e: NetEvent) {
    match e {
        NetEvent::Syn(id, attempt) => syn(s, id, attempt),
        NetEvent::Connected(id) => {
            if let Some(st) = s.net.st(id) {
                if st.conn == Conn::Connecting {
                    st.conn = Conn::Up;
                    notify(s, id);
                }
            }
        }
        NetEvent::Refused(id) => {
            if let Some(st) = s.net.st(id) {
                if st.conn == Conn::Connecting {
                    st.conn = Conn::Failed(libc::ECONNREFUSED);
                    notify(s, id);
                }
            }
        }
        NetEvent::Deliver(id) => deliver(s, id),
    }
}

fn syn(s: &mut Sim, id: Id, attempt: u32) {
    let Some(o) = s.net.objs.get(&id) else { return };
    let from = o.host;
    let Some(st) = s.net.st(id) else { return };
    if st.conn != Conn::Connecting {
        return;
    }
    let (local, remote) = (st.local, st.remote);
    let Some(to) = host_at(s, from, remote.0) else {
        s.net.st(id).unwrap().conn = Conn::Failed(libc::EHOSTUNREACH);
        return notify(s, id);
    };
    let full = match s.net.listeners.get(&(to, remote.1)).and_then(|l| s.net.objs.get(l)) {
        Some(Obj { kind: Kind::Listener { backlog, cap, .. }, .. }) => backlog.len() >= *cap,
        _ => false,
    };
    if full || blocked(s, from, to) || blocked(s, to, from) {
        // Unanswered. Linux asks again after 1, 3, 7, 15... seconds.
        if attempt >= 6 {
            s.net.st(id).unwrap().conn = Conn::Failed(libc::ETIMEDOUT);
            return notify(s, id);
        }
        let when = s.now + (SEC << attempt);
        return s.at(when, Event::Net(NetEvent::Syn(id, attempt + 1)));
    }
    let back = s.now + latency(s);
    let Some(l) = s.net.listeners.get(&(to, remote.1)).copied() else {
        return s.at(back, Event::Net(NetEvent::Refused(id)));
    };
    let srv = s.net.insert(to, stream(remote.1, to), false);
    {
        let sv = s.net.st(srv).unwrap();
        sv.conn = Conn::Up;
        sv.remote = local;
        sv.peer = Some(id);
    }
    s.net.st(id).unwrap().peer = Some(srv);
    if let Some(Obj { kind: Kind::Listener { backlog, .. }, .. }) = s.net.objs.get_mut(&l) {
        backlog.push_back(srv);
    }
    notify(s, l);
    s.at(back, Event::Net(NetEvent::Connected(id)));
}

fn deliver(s: &mut Sim, id: Id) {
    loop {
        let Some(o) = s.net.objs.get(&id) else { return };
        let from = o.host;
        let st = s.net.st(id).unwrap();
        let Some(&(due, _)) = st.out.front() else {
            st.pump = false;
            reap(s, id);
            return;
        };
        if due > s.now {
            return s.at(due, Event::Net(NetEvent::Deliver(id)));
        }
        let (peer, remote, tries) = (st.peer, st.remote, st.backoff);
        let to = host_at(s, from, remote.0).unwrap_or(from);
        if blocked(s, from, to) {
            s.net.st(id).unwrap().backoff = (tries + 1).min(8);
            let wait = (RTO << tries).min(RTO_MAX);
            let when = s.now + s.rng.range(wait / 2, wait);
            return s.at(when, Event::Net(NetEvent::Deliver(id)));
        }
        let st = s.net.st(id).unwrap();
        st.backoff = 0;
        let (_, what) = st.out.pop_front().unwrap();
        if let What::Data(d) = &what {
            st.inflight -= d.len();
        }
        notify(s, id);
        s.net.segments += 1;
        let there = peer.is_some_and(|p| s.net.objs.get(&p).is_some_and(|o| o.refs > 0 || queued(s, p)));
        if !there {
            // Nobody has this connection any more: the other kernel says so.
            if matches!(what, What::Data(_) | What::Fin) {
                if let Some(st) = s.net.st(id) {
                    st.rst = true;
                    st.out.clear();
                    st.inflight = 0;
                }
                notify(s, id);
            }
            continue;
        }
        let p = peer.unwrap();
        if let What::Data(d) = &what {
            s.net.bytes += d.len() as u64;
            s.note_bytes(d);
        }
        s.note(p);
        let ps = s.net.st(p).unwrap();
        match what {
            What::Data(d) => ps.rx.extend(d),
            What::Fin => ps.rx_fin = true,
            What::Rst => {
                // What arrived before it can still be read, as in Linux.
                ps.rst = true;
                ps.out.clear();
                ps.inflight = 0;
            }
        }
        notify(s, p);
    }
}

/// Accepted by a kernel, not yet by a program.
fn queued(s: &Sim, id: Id) -> bool {
    let port = match &s.net.objs[&id].kind {
        Kind::Stream(st) => st.local.1,
        _ => return false,
    };
    let host = s.net.objs[&id].host;
    s.net
        .listeners
        .get(&(host, port))
        .and_then(|l| s.net.objs.get(l))
        .is_some_and(|o| matches!(&o.kind, Kind::Listener { backlog, .. } if backlog.contains(&id)))
}

/// Forget a stream nobody has open and nothing is left to send on.
fn reap(s: &mut Sim, id: Id) {
    if let Some(o) = s.net.objs.get(&id) {
        if o.refs == 0 && !queued(s, id) {
            s.net.objs.remove(&id);
        }
    }
}

/// The program closed a descriptor.
pub fn close(s: &mut Sim, fd: i32) -> bool {
    let Some(id) = s.net.fds.remove(&fd) else { return false };
    let o = s.net.objs.get_mut(&id).unwrap();
    o.refs -= 1;
    // Closing takes the descriptor out of every epoll it is in.
    let gone: Vec<_> = o.watched.iter().copied().filter(|(_, f)| *f == fd).collect();
    for k in &gone {
        o.watched.remove(k);
    }
    let last = o.refs == 0;
    let host = o.host;
    for (ep, fd) in gone {
        if let Some(Obj { kind: Kind::Epoll(e), .. }) = s.net.objs.get_mut(&ep) {
            e.regs.remove(&fd);
            e.ready.retain(|f| *f != fd);
        }
    }
    if !last {
        return true;
    }
    match &mut s.net.objs.get_mut(&id).unwrap().kind {
        Kind::Stream(st) => {
            let unread = !st.rx.is_empty();
            if st.conn == Conn::Up && !st.rst && !st.wr_shut {
                st.wr_shut = true;
                // Unread data thrown away is a reset, as in Linux.
                send(s, id, if unread { What::Rst } else { What::Fin });
            } else if st.out.is_empty() {
                s.net.objs.remove(&id);
            }
        }
        Kind::Listener { addr, backlog, .. } => {
            let port = addr.1;
            let waiting: Vec<Id> = backlog.drain(..).collect();
            s.net.listeners.remove(&(host, port));
            s.net.objs.remove(&id);
            for w in waiting {
                send(s, w, What::Rst);
            }
        }
        Kind::Epoll(e) => {
            let regs = std::mem::take(&mut e.regs);
            s.net.objs.remove(&id);
            for (fd, (o, _, _)) in regs {
                if let Some(o) = s.net.objs.get_mut(&o) {
                    o.watched.remove(&(id, fd));
                }
            }
        }
        Kind::EventFd(_) => {
            s.net.objs.remove(&id);
        }
    }
    true
}

/// A host's process is gone. With its kernel still there (`powered`) every
/// connection is reset; without, the others hear nothing at all.
pub fn host_down(s: &mut Sim, h: HostId) {
    let mine: Vec<Id> = s.net.objs.iter().filter(|(_, o)| o.host == h).map(|(i, _)| *i).collect();
    let powered = s.hosts[h].powered;
    for id in mine {
        let fds: Vec<i32> = s.net.fds.iter().filter(|(_, i)| **i == id).map(|(f, _)| *f).collect();
        for fd in fds {
            s.net.fds.remove(&fd);
        }
        let Some(o) = s.net.objs.get_mut(&id) else { continue };
        o.refs = 0;
        o.watched.clear();
        o.waiters.clear();
        match &mut o.kind {
            Kind::Stream(st) if powered && st.conn == Conn::Up && !st.rst => {
                if !st.wr_shut {
                    st.wr_shut = true;
                    send(s, id, What::Rst);
                }
            }
            _ => {
                s.net.objs.remove(&id);
            }
        }
    }
    s.net.listeners.retain(|(host, _), _| *host != h);
}

/// Wait until something happens on `id`. Returns false if `deadline` passed.
pub fn wait(id: Id, deadline: Option<Ns>) -> bool {
    {
        let s = unsafe { crate::sched::sim() };
        let w = s.block(deadline);
        match s.net.objs.get_mut(&id) {
            Some(o) => o.waiters.push(w),
            None => {
                s.wake(w.0, w.1);
            }
        }
    }
    crate::sched::reschedule();
    let s = unsafe { crate::sched::sim() };
    let t = s.running;
    debug_assert_eq!(s.threads[t].state, State::Runnable);
    !s.threads[t].timed_out
}
