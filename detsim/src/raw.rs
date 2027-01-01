//! The real kernel and the real libc, for the simulator's own use.
//!
//! Everything in `interpose` shadows a libc symbol for the whole program, this
//! crate included, so what the simulator itself needs from the kernel goes
//! through an inline `syscall` instruction, and what it needs from libc is
//! looked up past our own definitions with `RTLD_NEXT`.

use std::arch::asm;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::*};

#[cfg(not(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu")))]
compile_error!("detsim interposes glibc on x86-64 Linux; nothing else is supported");

/// A raw system call. Returns the kernel's value (`-errno` on failure).
#[inline]
pub unsafe fn syscall6(n: i64, a: usize, b: usize, c: usize, d: usize, e: usize, f: usize) -> isize {
    let r: isize;
    asm!("syscall",
        inlateout("rax") n as isize => r,
        in("rdi") a, in("rsi") b, in("rdx") c, in("r10") d, in("r8") e, in("r9") f,
        lateout("rcx") _, lateout("r11") _, options(nostack));
    r
}

/// As libc wraps one: -1 and `errno`.
pub unsafe fn wrapped(n: i64, a: usize, b: usize, c: usize, d: usize, e: usize, f: usize) -> isize {
    let r = syscall6(n, a, b, c, d, e, f);
    if (-4095..0).contains(&r) {
        *libc::__errno_location() = -r as i32;
        -1
    } else {
        r
    }
}

const WAIT: usize = (libc::FUTEX_WAIT | libc::FUTEX_PRIVATE_FLAG) as usize;
const WAKE: usize = (libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG) as usize;

/// Hand the baton to whoever sleeps in [`baton_wait`] on `b`.
pub fn baton_give(b: &AtomicU32) {
    b.store(1, Release);
    unsafe { syscall6(libc::SYS_futex, b as *const _ as usize, WAKE, 1, 0, 0, 0) };
}

pub fn baton_wait(b: &AtomicU32) {
    while b.swap(0, Acquire) == 0 {
        unsafe { syscall6(libc::SYS_futex, b as *const _ as usize, WAIT, 0, 0, 0, 0) };
    }
}

/// Sleep for ever: what becomes of a thread whose machine has crashed, and of
/// one that has finished (see `sched::finish`).
pub fn park_forever() -> ! {
    let never = AtomicU32::new(0);
    loop {
        unsafe { syscall6(libc::SYS_futex, &never as *const _ as usize, WAIT, 0, 0, 0, 0) };
    }
}

/// A libc function past our own definition of it.
pub struct Real {
    name: &'static std::ffi::CStr,
    at: AtomicUsize,
}

impl Real {
    pub const fn new(name: &'static std::ffi::CStr) -> Real {
        Real { name, at: AtomicUsize::new(0) }
    }
    pub fn get(&self) -> usize {
        let p = self.at.load(Relaxed);
        if p != 0 {
            return p;
        }
        let p = unsafe { libc::dlsym(libc::RTLD_NEXT, self.name.as_ptr()) } as usize;
        assert!(p != 0, "libc has no {:?}", self.name);
        self.at.store(p, Relaxed);
        p
    }
}
