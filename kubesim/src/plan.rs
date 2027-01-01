//! What a run does, written down: which clients send what when, and which
//! faults happen when. A plan is drawn from a seed, and is a plain JSON file,
//! so a failing one can be cut down by hand or by `shrink` and kept as a test.

use detsim::Rng;
use serde::{Deserialize, Serialize};

pub const REPLICAS: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Verb {
    Get,
    List,
    Create,
    /// Read, change, write back at the version read: what client-go does.
    Update,
    /// Write without a version.
    Put,
    /// A merge patch.
    Patch,
    Delete,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Step {
    /// Milliseconds to wait before it.
    pub wait: u64,
    pub replica: usize,
    /// Index into [`crate::kinds::KINDS`].
    pub kind: usize,
    pub name: usize,
    pub verb: Verb,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum What {
    /// SIGKILL, started again when the fault ends.
    Kill(usize),
    /// As `Kill`, but the disk may lose what was not synced and the others
    /// hear nothing.
    PowerLoss(usize),
    /// SIGSTOP, then SIGCONT.
    Pause(usize),
    /// One direction of a link carries nothing.
    OneWay(usize, usize),
    /// Both directions.
    Link(usize, usize),
    /// Everything between this replica and the other two.
    Isolate(usize),
    /// The wall clock is this many milliseconds off while the fault lasts.
    ClockJump(usize, i64),
    /// Every sync takes this many milliseconds.
    SlowDisk(usize, u64),
    /// So many messages in a thousand are lost and come late.
    Loss(u32),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Fault {
    /// Milliseconds from the start of the run, and for how long.
    pub at: u64,
    pub lasts: u64,
    pub what: What,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// Seeds the scheduler, the network, the disks and every random number the
    /// programs ask for.
    pub seed: u64,
    pub preempt_per_mille: u32,
    /// Microseconds, least and most.
    pub latency: (u64, u64),
    pub controllers: bool,
    pub snapshot_bytes: u64,
    pub keep_entries: u64,
    /// Parts per million each replica's clock runs fast.
    pub drift_ppm: Vec<i64>,
    pub clients: Vec<Vec<Step>>,
    pub faults: Vec<Fault>,
}

/// What may be left out of generated plans, for controls.
#[derive(Clone, Debug, Default)]
pub struct Limits {
    pub without_kinds: Vec<usize>,
    pub no_faults: bool,
}

impl Plan {
    /// Every run is made differently, not only a different draw from one mix:
    /// each uses a few kinds of fault, a few kinds of object and rates of its
    /// own ("swarm testing"), because features left out let others show.
    pub fn draw(seed: u64, limits: &Limits) -> Plan {
        let r = &mut Rng::new(seed ^ 0x706c_616e); // not the simulator's own stream
        let kinds: Vec<usize> = (0..crate::kinds::KINDS.len()).filter(|k| !limits.without_kinds.contains(k)).collect();
        let mine: Vec<usize> = (0..r.range(1, 4)).map(|_| *r.pick(&kinds)).collect();
        let names = r.range(1, 3);
        let span = 30_000;
        let mut verbs = vec![Verb::Get, Verb::Create];
        for v in [Verb::Get, Verb::List, Verb::Create, Verb::Update, Verb::Update, Verb::Put, Verb::Patch, Verb::Delete] {
            if r.chance(700) {
                verbs.push(v);
            }
        }
        let clients = (0..r.range(2, 5))
            .map(|_| {
                let n = r.range(10, 60);
                let pace = 2 * span / n;
                (0..n)
                    .map(|_| Step {
                        wait: r.range(0, pace),
                        replica: r.below(REPLICAS as u64) as usize,
                        kind: *r.pick(&mine),
                        name: r.below(names) as usize,
                        verb: *r.pick(&verbs),
                    })
                    .collect()
            })
            .collect();
        let count = if limits.no_faults { 0 } else { r.range(1, 8) };
        let menu: Vec<u64> = (0..r.range(1, 4)).map(|_| r.below(9)).collect();
        let faults = (0..count)
            .map(|_| {
                let a = r.below(REPLICAS as u64) as usize;
                let b = (a + 1 + r.below(REPLICAS as u64 - 1) as usize) % REPLICAS;
                let what = match *r.pick(&menu) {
                    0 => What::Kill(a),
                    1 => What::PowerLoss(a),
                    2 => What::Pause(a),
                    3 => What::OneWay(a, b),
                    4 => What::Link(a, b),
                    5 => What::Isolate(a),
                    6 => What::ClockJump(a, r.range(0, 120_000) as i64 - 60_000),
                    7 => What::SlowDisk(a, r.range(20, 400)),
                    _ => What::Loss(r.range(10, 200) as u32),
                };
                Fault { at: r.range(1_000, span), lasts: r.range(50, 8_000), what }
            })
            .collect();
        Plan {
            seed,
            preempt_per_mille: *r.pick(&[0, 20, 100, 400]),
            latency: *r.pick(&[(50, 300), (200, 2_000), (1_000, 20_000)]),
            controllers: r.chance(500),
            snapshot_bytes: *r.pick(&[1 << 30, 1 << 14, 1 << 11]),
            keep_entries: *r.pick(&[2000, 10]),
            drift_ppm: (0..REPLICAS).map(|_| r.range(0, 400) as i64 - 200).collect(),
            clients,
            faults,
        }
    }

    pub fn size(&self) -> usize {
        self.faults.len() + self.clients.iter().map(Vec::len).sum::<usize>()
    }
}
