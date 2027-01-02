//! The libc symbols a Rust program reaches the operating system through.
//!
//! These definitions take the place of glibc's for everything linked into the
//! executable: std, tokio, mio and the program under test alike. A thread that
//! is not part of a simulation goes straight to the kernel (or to the real
//! glibc), so the same binary can also do ordinary things.
//!
//! Variadic functions are defined with a fixed list of word-sized arguments:
//! on x86-64 the caller passes those the same way.

#![allow(clippy::missing_safety_doc)]

use crate::net::{self, Conn, Epoll, Id, Kind, Obj, What, FD_BASE};
use crate::raw::{self, wrapped, Real};
use crate::sched::{self, me, sim, Ns, Sim, SEC};
use libc::{c_char, c_int, c_long, c_void, size_t, ssize_t, timespec};
use std::collections::VecDeque;

#[inline]
fn in_sim() -> bool {
    me().is_some()
}

fn fail(e: c_int) -> isize {
    unsafe { *libc::__errno_location() = e };
    -1
}

/// Every call costs a little time, so that no program can run for ever in none.
fn tick(s: &mut Sim) {
    s.now += 50;
}

fn ns(t: &timespec) -> Ns {
    t.tv_sec as u64 * SEC + t.tv_nsec as u64
}

fn to_ts(n: Ns) -> timespec {
    timespec { tv_sec: (n / SEC) as i64, tv_nsec: (n % SEC) as i64 }
}

// ---- Clocks and sleep ----------------------------------------------------

#[no_mangle]
pub unsafe extern "C" fn clock_gettime(clk: c_int, ts: *mut timespec) -> c_int {
    if !in_sim() {
        return wrapped(libc::SYS_clock_gettime, clk as usize, ts as usize, 0, 0, 0, 0) as c_int;
    }
    let s = sim();
    tick(s);
    let h = s.host_of(s.running);
    let t = match clk {
        libc::CLOCK_REALTIME | libc::CLOCK_REALTIME_COARSE => s.wall(h, s.now),
        _ => s.mono(h, s.now),
    };
    *ts = to_ts(t);
    0
}

#[no_mangle]
pub unsafe extern "C" fn clock_nanosleep(clk: c_int, flags: c_int, req: *const timespec, _rem: *mut timespec) -> c_int {
    if !in_sim() {
        let r = raw::syscall6(libc::SYS_clock_nanosleep, clk as usize, flags as usize, req as usize, _rem as usize, 0, 0);
        return -r as c_int;
    }
    let s = sim();
    let h = s.host_of(s.running);
    let t = ns(&*req);
    let until = match (flags & libc::TIMER_ABSTIME != 0, clk) {
        (false, _) => s.now + s.span(h, t),
        (true, libc::CLOCK_REALTIME) => s.from_wall(h, t),
        (true, _) => s.from_mono(h, t),
    };
    sched::sleep_until(until);
    0
}

#[no_mangle]
pub unsafe extern "C" fn nanosleep(req: *const timespec, rem: *mut timespec) -> c_int {
    if !in_sim() {
        return wrapped(libc::SYS_nanosleep, req as usize, rem as usize, 0, 0, 0, 0) as c_int;
    }
    clock_nanosleep(libc::CLOCK_MONOTONIC, 0, req, rem)
}

#[no_mangle]
pub unsafe extern "C" fn sched_yield() -> c_int {
    if !in_sim() {
        return wrapped(libc::SYS_sched_yield, 0, 0, 0, 0, 0, 0) as c_int;
    }
    sim().now += 1_000;
    sched::reschedule();
    0
}

// ---- Randomness and the machine ------------------------------------------

#[no_mangle]
pub unsafe extern "C" fn getrandom(buf: *mut c_void, len: size_t, flags: u32) -> ssize_t {
    if !in_sim() {
        return wrapped(libc::SYS_getrandom, buf as usize, len, flags as usize, 0, 0, 0);
    }
    sim().rng.fill(std::slice::from_raw_parts_mut(buf as *mut u8, len));
    len as ssize_t
}

#[no_mangle]
pub unsafe extern "C" fn sched_getaffinity(pid: c_int, len: size_t, set: *mut libc::cpu_set_t) -> c_int {
    if !in_sim() {
        let r = wrapped(libc::SYS_sched_getaffinity, pid as usize, len, set as usize, 0, 0, 0);
        return if r < 0 { -1 } else { 0 };
    }
    // Four, whatever this machine has: a seed means the same everywhere.
    std::ptr::write_bytes(set as *mut u8, 0, len);
    (0..4).for_each(|c| libc::CPU_SET(c, &mut *set));
    0
}

// ---- Futexes ---------------------------------------------------------------

unsafe fn futex(addr: usize, op: c_int, val: u32, timeout: *const timespec) -> isize {
    let cmd = op & !(libc::FUTEX_PRIVATE_FLAG | libc::FUTEX_CLOCK_REALTIME);
    match cmd {
        libc::FUTEX_WAIT | libc::FUTEX_WAIT_BITSET => {
            let s = sim();
            tick(s);
            if *(addr as *const u32) != val {
                return fail(libc::EAGAIN);
            }
            let h = s.host_of(s.running);
            let deadline = timeout.as_ref().map(|t| match (cmd, op & libc::FUTEX_CLOCK_REALTIME) {
                (libc::FUTEX_WAIT, _) => s.now + s.span(h, ns(t)),
                (_, 0) => s.from_mono(h, ns(t)),
                _ => s.from_wall(h, ns(t)),
            });
            if deadline.is_some_and(|d| d <= s.now) {
                // Even a wait that is over already lets others in.
                sched::reschedule();
                return fail(libc::ETIMEDOUT);
            }
            let w = s.block(deadline);
            s.futexes.entry(addr).or_default().push(w);
            sched::reschedule();
            let s = sim();
            if s.threads[w.0].timed_out {
                if let Some(q) = s.futexes.get_mut(&addr) {
                    q.retain(|x| *x != w);
                    if q.is_empty() {
                        s.futexes.remove(&addr);
                    }
                }
                return fail(libc::ETIMEDOUT);
            }
            0
        }
        libc::FUTEX_WAKE | libc::FUTEX_WAKE_BITSET => {
            let s = sim();
            tick(s);
            let mut woken = 0;
            while woken < val as isize {
                // Linux promises no order among waiters of equal priority.
                let Some(q) = s.futexes.get_mut(&addr) else { break };
                let k = s.rng.below(q.len() as u64) as usize;
                let (t, w) = q.remove(k);
                if q.is_empty() {
                    s.futexes.remove(&addr);
                }
                if s.wake(t, w) {
                    woken += 1;
                }
            }
            if woken > 0 {
                sched::maybe_preempt();
            }
            woken
        }
        _ => sched::fatal(sim(), &format!("futex operation {cmd} is not simulated")),
    }
}

#[no_mangle]
pub unsafe extern "C" fn syscall(n: c_long, a: usize, b: usize, c: usize, d: usize, e: usize, f: usize) -> c_long {
    if in_sim() {
        match n {
            libc::SYS_futex => return futex(a, b as c_int, c as u32, d as *const timespec) as c_long,
            libc::SYS_getrandom => return getrandom(a as *mut c_void, b, c as u32) as c_long,
            libc::SYS_gettid => return 1000 + me().unwrap() as c_long,
            _ => {}
        }
    }
    wrapped(n, a, b, c, d, e, f) as c_long
}

// ---- Threads ---------------------------------------------------------------

type Start = extern "C" fn(*mut c_void) -> *mut c_void;

struct Born {
    tid: usize,
    baton: *const std::sync::atomic::AtomicU32,
    start: Start,
    arg: *mut c_void,
}

extern "C" {
    fn __cxa_thread_atexit_impl(f: unsafe extern "C" fn(*mut c_void), obj: *mut c_void, dso: *mut c_void) -> c_int;
    static __dso_handle: c_void;
}

unsafe extern "C" fn thread_gone(_: *mut c_void) {
    sched::finish()
}

extern "C" fn thread_main(p: *mut c_void) -> *mut c_void {
    unsafe {
        let b = p as *mut Born;
        sched::begin((*b).tid, (*b).baton);
        let b = Box::from_raw(b);
        // Destructors of thread-locals run last registered first, so this one
        // runs after all of the program's own, still holding the baton.
        __cxa_thread_atexit_impl(thread_gone, std::ptr::null_mut(), &__dso_handle as *const _ as *mut c_void);
        let (start, arg) = (b.start, b.arg);
        drop(b);
        start(arg)
    }
}

#[no_mangle]
pub unsafe extern "C" fn pthread_create(
    out: *mut libc::pthread_t,
    attr: *const libc::pthread_attr_t,
    start: Start,
    arg: *mut c_void,
) -> c_int {
    static REAL: Real = Real::new(c"pthread_create");
    let real: unsafe extern "C" fn(*mut libc::pthread_t, *const libc::pthread_attr_t, Start, *mut c_void) -> c_int =
        std::mem::transmute(REAL.get());
    if !in_sim() {
        return real(out, attr, start, arg);
    }
    let s = sim();
    let host = s.next_host.take().unwrap_or(s.host_of(s.running));
    let tid = sched::new_thread(s, host, String::new());
    let born = Box::new(Born { tid, baton: &s.threads[tid].baton, start, arg });
    let r = real(out, attr, thread_main, Box::into_raw(born) as *mut c_void);
    if r != 0 {
        sched::fatal(s, &format!("pthread_create failed: {r} ({} threads)", s.threads.len()));
    }
    s.pthreads.insert(*out, tid);
    s.runnable.push(tid);
    sched::maybe_preempt();
    0
}

#[no_mangle]
pub unsafe extern "C" fn pthread_join(t: libc::pthread_t, ret: *mut *mut c_void) -> c_int {
    if !in_sim() {
        static REAL: Real = Real::new(c"pthread_join");
        let real: unsafe extern "C" fn(libc::pthread_t, *mut *mut c_void) -> c_int = std::mem::transmute(REAL.get());
        return real(t, ret);
    }
    let s = sim();
    let Some(&tid) = s.pthreads.get(&t) else { return libc::ESRCH };
    if !s.threads[tid].finished {
        let w = s.block(None);
        s.threads[tid].joiners.push(w);
        sched::reschedule();
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn pthread_detach(t: libc::pthread_t) -> c_int {
    if !in_sim() {
        static REAL: Real = Real::new(c"pthread_detach");
        let real: unsafe extern "C" fn(libc::pthread_t) -> c_int = std::mem::transmute(REAL.get());
        return real(t);
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn pthread_setname_np(t: libc::pthread_t, name: *const c_char) -> c_int {
    if in_sim() {
        let s = sim();
        let cur = s.running;
        s.threads[cur].name = std::ffi::CStr::from_ptr(name).to_string_lossy().into_owned();
    }
    let _ = t;
    0
}

// ---- The end of a process ----------------------------------------------------

/// A simulated host ended its own process: the others go on.
unsafe fn host_exit(code: c_int) -> ! {
    let s = sim();
    let h = s.host_of(s.running);
    if h == 0 {
        sched::fatal(s, &format!("the director ended the process ({code})"));
    }
    let now = s.now;
    s.exits.push((now, h, code));
    s.say(h, format!("process exited with {code}"));
    crate::crash_host(s, h, true);
    sched::leave()
}

#[no_mangle]
pub unsafe extern "C" fn exit(code: c_int) -> ! {
    if in_sim() {
        host_exit(code)
    }
    static REAL: Real = Real::new(c"exit");
    let real: unsafe extern "C" fn(c_int) -> ! = std::mem::transmute(REAL.get());
    real(code)
}

#[no_mangle]
pub unsafe extern "C" fn abort() -> ! {
    if in_sim() {
        host_exit(-1)
    }
    static REAL: Real = Real::new(c"abort");
    let real: unsafe extern "C" fn() -> ! = std::mem::transmute(REAL.get());
    real()
}

// ---- Descriptors ---------------------------------------------------------------

fn virt(fd: c_int) -> bool {
    fd >= FD_BASE && in_sim()
}

fn obj<'a>(s: &'a mut Sim, fd: c_int) -> Option<(Id, &'a mut Obj)> {
    s.net.obj(fd)
}

/// Take up to `buf.len()` bytes that have arrived.
unsafe fn vread(fd: c_int, buf: &mut [u8], peek: bool, dontwait: bool) -> isize {
    let mut deadline = None;
    loop {
        let s = sim();
        tick(s);
        let now = s.now;
        let Some((id, o)) = obj(s, fd) else { return fail(libc::EBADF) };
        let nonblock = o.nonblock || dontwait;
        match &mut o.kind {
            Kind::EventFd(n) => {
                if *n > 0 {
                    buf[..8].copy_from_slice(&n.to_ne_bytes());
                    *n = 0;
                    return 8;
                }
            }
            Kind::Stream(st) => {
                if let Conn::Failed(e) = st.conn {
                    return fail(e);
                }
                if !st.rx.is_empty() {
                    let n = buf.len().min(st.rx.len());
                    let (a, b) = st.rx.as_slices();
                    let k = n.min(a.len());
                    buf[..k].copy_from_slice(&a[..k]);
                    buf[k..n].copy_from_slice(&b[..n - k]);
                    if !peek {
                        st.rx.drain(..n);
                    }
                    return n as isize;
                }
                if st.rst && !st.rst_seen {
                    st.rst_seen = true;
                    return fail(libc::ECONNRESET);
                }
                if st.rx_fin || st.rst || buf.is_empty() {
                    return 0;
                }
                if deadline.is_none() {
                    deadline = st.rcv_timeo.map(|t| now + t);
                }
            }
            _ => return fail(libc::EINVAL),
        }
        if nonblock || !net::wait(id, deadline) {
            return fail(libc::EAGAIN);
        }
    }
}

unsafe fn vwrite(fd: c_int, parts: &[libc::iovec], dontwait: bool) -> isize {
    loop {
        let s = sim();
        tick(s);
        let Some((id, o)) = obj(s, fd) else { return fail(libc::EBADF) };
        let nonblock = o.nonblock || dontwait;
        match &mut o.kind {
            Kind::EventFd(n) => {
                *n += std::ptr::read_unaligned(parts[0].iov_base as *const u64);
                net::notify(s, id);
                sched::maybe_preempt();
                return 8;
            }
            Kind::Stream(st) => {
                match st.conn {
                    Conn::Failed(e) => return fail(e),
                    Conn::New | Conn::Connecting => return fail(libc::ENOTCONN),
                    Conn::Up => {}
                }
                if st.rst || st.wr_shut {
                    return fail(libc::EPIPE);
                }
                let room = net::room(st);
                let want: usize = parts.iter().map(|p| p.iov_len).sum();
                if want == 0 {
                    return 0;
                }
                if room > 0 {
                    let mut data = Vec::with_capacity(want.min(room));
                    for p in parts {
                        let k = p.iov_len.min(room - data.len());
                        data.extend_from_slice(std::slice::from_raw_parts(p.iov_base as *const u8, k));
                    }
                    let n = data.len() as isize;
                    net::send(s, id, What::Data(data));
                    sched::maybe_preempt();
                    return n;
                }
            }
            _ => return fail(libc::EINVAL),
        }
        if nonblock {
            return fail(libc::EAGAIN);
        }
        net::wait(id, None);
    }
}

fn iov(buf: *const c_void, n: size_t) -> libc::iovec {
    libc::iovec { iov_base: buf as *mut c_void, iov_len: n }
}

#[no_mangle]
pub unsafe extern "C" fn read(fd: c_int, buf: *mut c_void, n: size_t) -> ssize_t {
    if virt(fd) {
        return vread(fd, std::slice::from_raw_parts_mut(buf as *mut u8, n), false, false);
    }
    wrapped(libc::SYS_read, fd as usize, buf as usize, n, 0, 0, 0)
}

#[no_mangle]
pub unsafe extern "C" fn recv(fd: c_int, buf: *mut c_void, n: size_t, flags: c_int) -> ssize_t {
    if virt(fd) {
        let b = std::slice::from_raw_parts_mut(buf as *mut u8, n);
        return vread(fd, b, flags & libc::MSG_PEEK != 0, flags & libc::MSG_DONTWAIT != 0);
    }
    wrapped(libc::SYS_recvfrom, fd as usize, buf as usize, n, flags as usize, 0, 0)
}

#[no_mangle]
pub unsafe extern "C" fn readv(fd: c_int, v: *const libc::iovec, n: c_int) -> ssize_t {
    if virt(fd) {
        let parts = std::slice::from_raw_parts(v, n as usize);
        let Some(p) = parts.iter().find(|p| p.iov_len > 0) else { return 0 };
        return read(fd, p.iov_base, p.iov_len);
    }
    wrapped(libc::SYS_readv, fd as usize, v as usize, n as usize, 0, 0, 0)
}

/// What a host prints goes to the run's log with its time, a line at a time
/// (stderr is unbuffered: a line comes in pieces).
unsafe fn console(parts: &[libc::iovec]) -> isize {
    let s = sim();
    let (cur, h) = (s.running, s.host_of(s.running));
    let mut line = std::mem::take(&mut s.threads[cur].line);
    let mut n = 0;
    for p in parts {
        line.extend_from_slice(std::slice::from_raw_parts(p.iov_base as *const u8, p.iov_len));
        n += p.iov_len;
    }
    while let Some(at) = line.iter().position(|b| *b == b'\n') {
        let rest = line.split_off(at + 1);
        s.say(h, String::from_utf8_lossy(&line[..at]).into_owned());
        line = rest;
    }
    s.threads[cur].line = line;
    n as isize
}

#[no_mangle]
pub unsafe extern "C" fn write(fd: c_int, buf: *const c_void, n: size_t) -> ssize_t {
    if virt(fd) {
        return vwrite(fd, &[iov(buf, n)], false);
    }
    if in_sim() && (fd == 1 || fd == 2) {
        return console(&[iov(buf, n)]);
    }
    wrapped(libc::SYS_write, fd as usize, buf as usize, n, 0, 0, 0)
}

#[no_mangle]
pub unsafe extern "C" fn send(fd: c_int, buf: *const c_void, n: size_t, flags: c_int) -> ssize_t {
    if virt(fd) {
        return vwrite(fd, &[iov(buf, n)], flags & libc::MSG_DONTWAIT != 0);
    }
    wrapped(libc::SYS_sendto, fd as usize, buf as usize, n, flags as usize, 0, 0)
}

#[no_mangle]
pub unsafe extern "C" fn writev(fd: c_int, v: *const libc::iovec, n: c_int) -> ssize_t {
    if virt(fd) {
        return vwrite(fd, std::slice::from_raw_parts(v, n as usize), false);
    }
    if in_sim() && (fd == 1 || fd == 2) {
        return console(std::slice::from_raw_parts(v, n as usize));
    }
    wrapped(libc::SYS_writev, fd as usize, v as usize, n as usize, 0, 0, 0)
}

#[no_mangle]
pub unsafe extern "C" fn sendmsg(fd: c_int, m: *const libc::msghdr, flags: c_int) -> ssize_t {
    if virt(fd) {
        let m = &*m;
        let v = std::slice::from_raw_parts(m.msg_iov, m.msg_iovlen);
        return vwrite(fd, v, flags & libc::MSG_DONTWAIT != 0);
    }
    wrapped(libc::SYS_sendmsg, fd as usize, m as usize, flags as usize, 0, 0, 0)
}

#[no_mangle]
pub unsafe extern "C" fn close(fd: c_int) -> c_int {
    if virt(fd) {
        let s = sim();
        tick(s);
        return if net::close(s, fd) { 0 } else { fail(libc::EBADF) as c_int };
    }
    wrapped(libc::SYS_close, fd as usize, 0, 0, 0, 0, 0) as c_int
}

#[no_mangle]
pub unsafe extern "C" fn fcntl(fd: c_int, cmd: c_int, arg: usize) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_fcntl, fd as usize, cmd as usize, arg, 0, 0, 0) as c_int;
    }
    let s = sim();
    let Some((id, o)) = obj(s, fd) else { return fail(libc::EBADF) as c_int };
    match cmd {
        libc::F_GETFL => libc::O_RDWR | if o.nonblock { libc::O_NONBLOCK } else { 0 },
        libc::F_SETFL => {
            o.nonblock = arg as c_int & libc::O_NONBLOCK != 0;
            0
        }
        libc::F_GETFD => libc::FD_CLOEXEC,
        libc::F_SETFD => 0,
        libc::F_DUPFD | libc::F_DUPFD_CLOEXEC => s.net.open(id),
        _ => sched::fatal(s, &format!("fcntl {cmd} is not simulated")),
    }
}

#[no_mangle]
pub unsafe extern "C" fn ioctl(fd: c_int, req: u64, arg: usize) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_ioctl, fd as usize, req as usize, arg, 0, 0, 0) as c_int;
    }
    let s = sim();
    let Some((_, o)) = obj(s, fd) else { return fail(libc::EBADF) as c_int };
    if req == libc::FIONBIO {
        o.nonblock = *(arg as *const c_int) != 0;
        return 0;
    }
    sched::fatal(s, &format!("ioctl {req:#x} is not simulated"))
}

#[no_mangle]
pub unsafe extern "C" fn eventfd(init: u32, flags: c_int) -> c_int {
    if !in_sim() {
        return wrapped(libc::SYS_eventfd2, init as usize, flags as usize, 0, 0, 0, 0) as c_int;
    }
    let s = sim();
    let h = s.host_of(s.running);
    let id = s.net.insert(h, Kind::EventFd(init as u64), flags & libc::EFD_NONBLOCK != 0);
    s.net.open(id)
}

// ---- Sockets ---------------------------------------------------------------------

unsafe fn addr_in(a: *const libc::sockaddr) -> Option<net::Addr> {
    if (*a).sa_family as c_int != libc::AF_INET {
        return None;
    }
    let a = &*(a as *const libc::sockaddr_in);
    Some((u32::from_be(a.sin_addr.s_addr), u16::from_be(a.sin_port)))
}

/// The path in a unix socket's address.
unsafe fn unix_path(a: *const libc::sockaddr, len: libc::socklen_t) -> Option<String> {
    if (*a).sa_family as c_int != libc::AF_UNIX {
        return None;
    }
    let from = std::mem::size_of::<libc::sa_family_t>();
    let path = std::slice::from_raw_parts((a as *const u8).add(from), (len as usize).saturating_sub(from));
    let path = path.split(|b| *b == 0).next().unwrap_or_default();
    Some(String::from_utf8_lossy(path).into_owned())
}

unsafe fn addr_out(addr: net::Addr, a: *mut libc::sockaddr, len: *mut libc::socklen_t) {
    if a.is_null() {
        return;
    }
    let out = &mut *(a as *mut libc::sockaddr_in);
    std::ptr::write_bytes(out as *mut _ as *mut u8, 0, std::mem::size_of::<libc::sockaddr_in>());
    out.sin_family = libc::AF_INET as u16;
    out.sin_port = addr.1.to_be();
    out.sin_addr.s_addr = addr.0.to_be();
    *len = std::mem::size_of::<libc::sockaddr_in>() as u32;
}

#[no_mangle]
pub unsafe extern "C" fn socket(domain: c_int, ty: c_int, proto: c_int) -> c_int {
    if !in_sim() {
        return wrapped(libc::SYS_socket, domain as usize, ty as usize, proto as usize, 0, 0, 0) as c_int;
    }
    let s = sim();
    let h = s.host_of(s.running);
    let unix = domain == libc::AF_UNIX;
    if !unix && domain != libc::AF_INET || ty & 0xf != libc::SOCK_STREAM {
        sched::fatal(s, &format!("socket({domain}, {ty:#x}) is not simulated: TCP over IPv4 and unix streams only"));
    }
    let id = s.net.insert(h, net::stream(0, h), ty & libc::SOCK_NONBLOCK != 0);
    s.net.st(id).unwrap().unix = unix;
    s.net.open(id)
}

#[no_mangle]
pub unsafe extern "C" fn bind(fd: c_int, a: *const libc::sockaddr, len: libc::socklen_t) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_bind, fd as usize, a as usize, len as usize, 0, 0, 0) as c_int;
    }
    let s = sim();
    let h = s.host_of(s.running);
    let unix = unix_path(a, len).map(|p| (net::ip_of(h), net::unix_port(&p)));
    let Some((ip, mut port)) = unix.or_else(|| addr_in(a)) else { return fail(libc::EAFNOSUPPORT) as c_int };
    if port == 0 {
        port = s.net.port();
    }
    if s.net.listeners.contains_key(&(h, port)) {
        return fail(libc::EADDRINUSE) as c_int;
    }
    match obj(s, fd) {
        Some((_, Obj { kind: Kind::Stream(st), .. })) => st.local = (ip, port),
        _ => return fail(libc::EBADF) as c_int,
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn listen(fd: c_int, backlog: c_int) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_listen, fd as usize, backlog as usize, 0, 0, 0, 0) as c_int;
    }
    let s = sim();
    let Some((id, o)) = obj(s, fd) else { return fail(libc::EBADF) as c_int };
    let h = o.host;
    let Kind::Stream(st) = &o.kind else { return fail(libc::EINVAL) as c_int };
    let (addr, unix) = (st.local, st.unix);
    o.kind = Kind::Listener { addr, backlog: VecDeque::new(), cap: backlog.clamp(1, 4096) as usize, unix };
    s.net.listeners.insert((h, addr.1), id);
    0
}

#[no_mangle]
pub unsafe extern "C" fn accept4(fd: c_int, a: *mut libc::sockaddr, len: *mut libc::socklen_t, flags: c_int) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_accept4, fd as usize, a as usize, len as usize, flags as usize, 0, 0) as c_int;
    }
    loop {
        let s = sim();
        tick(s);
        let Some((id, o)) = obj(s, fd) else { return fail(libc::EBADF) as c_int };
        let nonblock = o.nonblock;
        let Kind::Listener { backlog, unix, .. } = &mut o.kind else { return fail(libc::EINVAL) as c_int };
        let unix = *unix;
        if let Some(c) = backlog.pop_front() {
            let Some(st) = s.net.st(c) else { continue };
            if unix {
                // A caller without a name of its own, as most are.
                if !a.is_null() {
                    (*a).sa_family = libc::AF_UNIX as u16;
                    *len = std::mem::size_of::<libc::sa_family_t>() as u32;
                }
            } else {
                addr_out(st.remote, a, len);
            }
            s.net.objs.get_mut(&c).unwrap().nonblock = flags & libc::SOCK_NONBLOCK != 0;
            return s.net.open(c);
        }
        if nonblock {
            return fail(libc::EAGAIN) as c_int;
        }
        net::wait(id, None);
    }
}

#[no_mangle]
pub unsafe extern "C" fn connect(fd: c_int, a: *const libc::sockaddr, len: libc::socklen_t) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_connect, fd as usize, a as usize, len as usize, 0, 0, 0) as c_int;
    }
    let Some(to) = addr_in(a) else { return fail(libc::EAFNOSUPPORT) as c_int };
    let (id, nonblock) = {
        let s = sim();
        let Some((id, o)) = obj(s, fd) else { return fail(libc::EBADF) as c_int };
        let nonblock = o.nonblock;
        net::connect(s, id, to);
        (id, nonblock)
    };
    if nonblock {
        return fail(libc::EINPROGRESS) as c_int;
    }
    loop {
        net::wait(id, None);
        match sim().net.st(id).map(|st| st.conn) {
            Some(Conn::Connecting) => {}
            Some(Conn::Up) => return 0,
            Some(Conn::Failed(e)) => return fail(e) as c_int,
            _ => return fail(libc::EBADF) as c_int,
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn shutdown(fd: c_int, how: c_int) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_shutdown, fd as usize, how as usize, 0, 0, 0, 0) as c_int;
    }
    let s = sim();
    let Some((id, Obj { kind: Kind::Stream(st), .. })) = obj(s, fd) else {
        return fail(libc::ENOTCONN) as c_int;
    };
    if st.conn != Conn::Up {
        return fail(libc::ENOTCONN) as c_int;
    }
    if how != libc::SHUT_RD && !st.wr_shut {
        st.wr_shut = true;
        if !st.rst {
            net::send(s, id, What::Fin);
        }
    }
    if how != libc::SHUT_WR {
        s.net.st(id).unwrap().rx_fin = true;
        net::notify(s, id);
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn getsockname(fd: c_int, a: *mut libc::sockaddr, len: *mut libc::socklen_t) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_getsockname, fd as usize, a as usize, len as usize, 0, 0, 0) as c_int;
    }
    match obj(sim(), fd) {
        Some((_, Obj { kind: Kind::Stream(st), .. })) => addr_out(st.local, a, len),
        Some((_, Obj { kind: Kind::Listener { addr, .. }, .. })) => addr_out(*addr, a, len),
        _ => return fail(libc::EBADF) as c_int,
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn getpeername(fd: c_int, a: *mut libc::sockaddr, len: *mut libc::socklen_t) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_getpeername, fd as usize, a as usize, len as usize, 0, 0, 0) as c_int;
    }
    match obj(sim(), fd) {
        Some((_, Obj { kind: Kind::Stream(st), .. })) if st.conn == Conn::Up => addr_out(st.remote, a, len),
        _ => return fail(libc::ENOTCONN) as c_int,
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn setsockopt(fd: c_int, level: c_int, opt: c_int, v: *const c_void, len: libc::socklen_t) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_setsockopt, fd as usize, level as usize, opt as usize, v as usize, len as usize, 0) as c_int;
    }
    if (level, opt) == (libc::SOL_SOCKET, libc::SO_RCVTIMEO) {
        let tv = &*(v as *const libc::timeval);
        let t = tv.tv_sec as u64 * SEC + tv.tv_usec as u64 * 1000;
        if let Some((_, Obj { kind: Kind::Stream(st), .. })) = obj(sim(), fd) {
            st.rcv_timeo = (t > 0).then_some(t);
        }
    }
    // The rest (NODELAY, REUSEADDR, KEEPALIVE, buffer sizes) changes nothing
    // the model has.
    0
}

#[no_mangle]
pub unsafe extern "C" fn getsockopt(fd: c_int, level: c_int, opt: c_int, v: *mut c_void, len: *mut libc::socklen_t) -> c_int {
    if !virt(fd) {
        return wrapped(libc::SYS_getsockopt, fd as usize, level as usize, opt as usize, v as usize, len as usize, 0) as c_int;
    }
    let mut out: c_int = 0;
    if let ((libc::SOL_SOCKET, libc::SO_ERROR), Some((_, Obj { kind: Kind::Stream(st), .. }))) = ((level, opt), obj(sim(), fd)) {
        out = match st.conn {
            Conn::Failed(e) => e,
            _ if st.rst && !st.rst_seen => {
                st.rst_seen = true;
                libc::ECONNRESET
            }
            _ => 0,
        };
    }
    if *len as usize >= 4 {
        *(v as *mut c_int) = out;
        *len = 4;
    }
    0
}

// ---- Waiting for descriptors -------------------------------------------------------

#[no_mangle]
pub unsafe extern "C" fn poll(fds: *mut libc::pollfd, n: libc::nfds_t, timeout: c_int) -> c_int {
    let fds_ = std::slice::from_raw_parts_mut(fds, n as usize);
    if !in_sim() || !fds_.iter().any(|f| f.fd >= FD_BASE) {
        return wrapped(libc::SYS_poll, fds as usize, n as usize, timeout as usize, 0, 0, 0) as c_int;
    }
    let deadline = (timeout >= 0).then(|| sim().now + timeout as u64 * 1_000_000);
    loop {
        let s = sim();
        tick(s);
        let mut hits = 0;
        for f in fds_.iter_mut() {
            let now = s.net.obj(f.fd).map_or(libc::POLLNVAL as u32, |(_, o)| net::readiness(o));
            // The EPOLL* and POLL* bits have the same values.
            let want = f.events as u32 | (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) as u32;
            f.revents = (now & want) as i16;
            hits += (f.revents != 0) as c_int;
        }
        if hits > 0 || deadline.is_some_and(|d| s.now >= d) {
            return hits;
        }
        let w = s.block(deadline);
        for f in fds_.iter() {
            if let Some((_, o)) = s.net.obj(f.fd) {
                o.waiters.push(w);
            }
        }
        sched::reschedule();
    }
}

#[no_mangle]
pub unsafe extern "C" fn epoll_create1(flags: c_int) -> c_int {
    if !in_sim() {
        return wrapped(libc::SYS_epoll_create1, flags as usize, 0, 0, 0, 0, 0) as c_int;
    }
    let s = sim();
    let h = s.host_of(s.running);
    let id = s.net.insert(h, Kind::Epoll(Epoll::default()), false);
    s.net.open(id)
}

#[no_mangle]
pub unsafe extern "C" fn epoll_ctl(ep: c_int, op: c_int, fd: c_int, ev: *mut libc::epoll_event) -> c_int {
    if !virt(ep) {
        return wrapped(libc::SYS_epoll_ctl, ep as usize, op as usize, fd as usize, ev as usize, 0, 0) as c_int;
    }
    let s = sim();
    tick(s);
    let (Some((eid, _)), Some((id, o))) = (obj(s, ep).map(|(i, _)| (i, ())), obj(s, fd)) else {
        return fail(libc::EBADF) as c_int;
    };
    let now = net::readiness(o);
    match op {
        libc::EPOLL_CTL_DEL => {
            o.watched.remove(&(eid, fd));
        }
        _ => {
            o.watched.insert((eid, fd));
        }
    }
    let Some(Obj { kind: Kind::Epoll(e), .. }) = s.net.objs.get_mut(&eid) else {
        return fail(libc::EINVAL) as c_int;
    };
    if op == libc::EPOLL_CTL_DEL {
        e.ready.retain(|f| *f != fd);
        return if e.regs.remove(&fd).is_some() { 0 } else { fail(libc::ENOENT) as c_int };
    }
    e.regs.insert(fd, (id, (*ev).events, (*ev).u64));
    net::mark(s, eid, fd, now);
    0
}

#[no_mangle]
pub unsafe extern "C" fn epoll_wait(ep: c_int, out: *mut libc::epoll_event, max: c_int, timeout: c_int) -> c_int {
    if !virt(ep) {
        return wrapped(libc::SYS_epoll_wait, ep as usize, out as usize, max as usize, timeout as usize, 0, 0) as c_int;
    }
    let deadline = (timeout >= 0).then(|| {
        let s = sim();
        let h = s.host_of(s.running);
        s.now + s.span(h, timeout as u64 * 1_000_000)
    });
    loop {
        let s = sim();
        tick(s);
        let Some((eid, _)) = obj(s, ep) else { return fail(libc::EBADF) as c_int };
        let Some(Obj { kind: Kind::Epoll(e), .. }) = s.net.objs.get_mut(&eid) else {
            return fail(libc::EINVAL) as c_int;
        };
        let mut n = 0;
        let marked: Vec<(i32, Id, u32, u64)> = std::mem::take(&mut e.ready)
            .into_iter()
            .filter_map(|fd| e.regs.get(&fd).map(|(id, want, tok)| (fd, *id, *want, *tok)))
            .collect();
        for (fd, id, want, tok) in marked {
            let now = s.net.objs.get(&id).map_or(0, net::readiness);
            let hits = now & (want | (libc::EPOLLHUP | libc::EPOLLERR) as u32);
            let again = hits != 0 && (n >= max || want & libc::EPOLLET as u32 == 0);
            if again {
                if let Some(Obj { kind: Kind::Epoll(e), .. }) = s.net.objs.get_mut(&eid) {
                    e.ready.push_back(fd);
                }
            }
            if hits != 0 && n < max {
                *out.add(n as usize) = libc::epoll_event { events: hits, u64: tok };
                n += 1;
            }
        }
        if n > 0 {
            sched::maybe_preempt();
            return n;
        }
        if deadline.is_some_and(|d| s.now >= d) {
            // A poll that does not wait is still a place others get in.
            sched::maybe_preempt();
            return 0;
        }
        net::wait(eid, deadline);
    }
}
