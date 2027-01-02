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
    /// Write a new value at the version this client saw last, old as that may
    /// be; look first if it has seen none, and create the object if it is not
    /// there. How a controller takes a Lease.
    Take,
    /// Write back what this client saw last, at its version, with a new
    /// `renewTime` if it is a Lease.
    Renew,
    /// A merge patch of the label alone.
    Label,
    /// The apiserver's delete, through the etcd door: only at the version this
    /// client saw last.
    DeleteAt,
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
    /// Milliseconds the client waits for an answer before it hangs up; 0 for
    /// three seconds.
    #[serde(default, skip_serializing_if = "is_default")]
    pub patience: u64,
}

fn is_default<T: Default + PartialEq>(v: &T) -> bool {
    *v == T::default()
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

impl What {
    /// One of the sorts on the menu, which are numbers below 9.
    fn draw(r: &mut Rng, menu: &[u64]) -> What {
        let a = r.below(REPLICAS as u64) as usize;
        let b = (a + 1 + r.below(REPLICAS as u64 - 1) as usize) % REPLICAS;
        match *r.pick(menu) {
            0 => What::Kill(a),
            1 => What::PowerLoss(a),
            2 => What::Pause(a),
            3 => What::OneWay(a, b),
            4 => What::Link(a, b),
            5 => What::Isolate(a),
            6 => What::ClockJump(a, r.range(0, 120_000) as i64 - 60_000),
            7 => What::SlowDisk(a, r.range(20, 400)),
            _ => What::Loss(r.range(10, 200) as u32),
        }
    }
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
    /// When all is well again and every object was read, take the power from
    /// one replica after another, and read again: what the cluster says has to
    /// outlive one more leader.
    #[serde(default, skip_serializing_if = "is_default")]
    pub restart_all: bool,
    /// Microseconds a sync takes on a disk with nothing wrong, least and most;
    /// (0, 0) for the disk model's own.
    #[serde(default, skip_serializing_if = "is_default")]
    pub sync: (u64, u64),
    /// Memory for each replica's objects, in MiB; 0 for 64.
    #[serde(default, skip_serializing_if = "is_default")]
    pub arena_mib: u64,
}

/// How the clients of a drawn plan behave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Crowd {
    /// Two to five clients, each with a few dozen calls of every sort.
    Scattered,
    /// Up to eleven after the same few objects, acting on what they saw last
    /// and hanging up early, and more faults.
    Contending,
}

/// What may be left out of generated plans, for controls.
#[derive(Clone, Debug, Default)]
pub struct Limits {
    pub without_kinds: Vec<usize>,
    pub no_faults: bool,
    /// `None`: every fourth seed contends.
    pub crowd: Option<Crowd>,
}

impl Plan {
    /// Every run is made differently, not only a different draw from one mix:
    /// each uses a few kinds of fault, a few kinds of object and rates of its
    /// own ("swarm testing"), because features left out let others show.
    pub fn draw(seed: u64, limits: &Limits) -> Plan {
        let usual = if seed % 4 == 0 { Crowd::Contending } else { Crowd::Scattered };
        match limits.crowd.unwrap_or(usual) {
            Crowd::Scattered => Plan::scattered(seed, limits),
            Crowd::Contending => Plan::contending(seed, limits),
        }
    }

    fn scattered(seed: u64, limits: &Limits) -> Plan {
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
                        patience: 0,
                    })
                    .collect()
            })
            .collect();
        let count = if limits.no_faults { 0 } else { r.range(1, 8) };
        let menu: Vec<u64> = (0..r.range(1, 4)).map(|_| r.below(9)).collect();
        let faults = (0..count)
            .map(|_| {
                let what = What::draw(r, &menu);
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
            restart_all: false,
            sync: (0, 0),
            arena_mib: 0,
        }
    }

    /// Many clients after the same few objects, mostly Leases, which is what
    /// clients contend for. The mix is a run's own: what needs many deletes, or
    /// none at all, gets its turn.
    fn contending(seed: u64, limits: &Limits) -> Plan {
        let r = &mut Rng::new(seed ^ 0x0063_726f_7764); // nor the scattered plans'
        let kinds: Vec<usize> = (0..crate::kinds::KINDS.len()).filter(|k| !limits.without_kinds.contains(k)).collect();
        let lease = crate::kinds::index("Lease");
        let most = if kinds.contains(&lease) && r.chance(750) { lease } else { *r.pick(&kinds) };
        let mut objects: Vec<(usize, usize)> = (0..r.range(1, 3)).map(|n| (most, n as usize)).collect();
        if r.chance(500) {
            objects.push((*r.pick(&kinds), 0));
        }
        let span = 30_000;
        let (look, fresh) = (*r.pick(&[200, 500, 800]), *r.pick(&[100, 500, 900]));
        let (renew, label) = (*r.pick(&[0, 300, 600]), *r.pick(&[0, 0, 100]));
        let (delete, delete_at) = (*r.pick(&[0, 0, 50, 150]), *r.pick(&[0, 0, 50, 150]));
        let least = r.range(200, 3_000);
        let longest = least + r.range(500, 12_000);
        let count = r.range(2, 11);
        let each = r.range(300, 3_000) / count;
        let clients = (0..count)
            .map(|_| {
                let mut steps = Vec::new();
                for _ in 0..each {
                    let (kind, name) = *r.pick(&objects);
                    let mut what = r.below(1_000);
                    let mut is = |share: u64| {
                        let yes = what < share;
                        what = what.saturating_sub(share);
                        yes
                    };
                    let verb = if is(renew) {
                        Verb::Renew
                    } else if is(label) {
                        Verb::Label
                    } else if is(delete) {
                        Verb::Delete
                    } else if is(delete_at) {
                        Verb::DeleteAt
                    } else {
                        Verb::Take
                    };
                    let (replica, patience) = (r.below(REPLICAS as u64) as usize, r.range(least, longest));
                    let step = |wait, verb| Step { wait, replica, kind, name, verb, patience };
                    let wait = r.range(0, 2 * span / each);
                    // A look for its own sake, a look and then the call, or the
                    // call on what was seen before.
                    if r.chance(look) {
                        steps.push(step(wait, Verb::Get));
                    } else if r.chance(fresh) {
                        steps.extend([step(wait, Verb::Get), step(0, verb)]);
                    } else {
                        steps.push(step(wait, verb));
                    }
                }
                steps
            })
            .collect();
        let menu: Vec<u64> = (0..r.range(1, 4)).map(|_| r.below(9)).collect();
        let (gap, longest) = (*r.pick(&[500, 2_000, 6_000]), *r.pick(&[1_000, 3_000, 8_000]));
        let mut faults = Vec::new();
        let mut at = r.range(1_000, 3_000);
        while at < span && !limits.no_faults {
            let lasts = r.range(50, longest);
            faults.push(Fault { at, lasts, what: What::draw(r, &menu) });
            // Often the next begins before this one is over.
            at += r.range(50, gap) + if r.chance(500) { lasts } else { 0 };
        }
        Plan {
            seed,
            preempt_per_mille: *r.pick(&[0, 20, 100]),
            latency: *r.pick(&[(50, 300), (200, 2_000), (1_000, 20_000)]),
            controllers: false,
            snapshot_bytes: *r.pick(&[1 << 30, 1 << 14]),
            keep_entries: *r.pick(&[2000, 20]),
            drift_ppm: (0..REPLICAS).map(|_| r.range(0, 400) as i64 - 200).collect(),
            clients,
            faults,
            restart_all: !limits.no_faults,
            sync: *r.pick(&[(0, 0), (200, 3_000), (1_000, 20_000)]),
            // Enough for a store that gives back what it no longer needs; at
            // times not enough for one that does not.
            arena_mib: if r.chance(100) { 64 } else { 256 },
        }
    }

    pub fn size(&self) -> usize {
        self.faults.len() + self.clients.iter().map(Vec::len).sum::<usize>()
    }
}
