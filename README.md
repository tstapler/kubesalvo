# kubesalvo

Three replicas of a Kubernetes-compatible control plane in one Linux process,
bombarded with faults and replayable from one number.

It does not run stock Kubernetes. That is written in Go, and this can only run
Rust.

What it runs is [Karavel](https://github.com/solarkennedy/karavel), a
research prototype written in Rust. Its code runs as it is: its threads, its
tokio runtimes, its HTTP and its Raft. What is simulated sits under it, at the
C library: the clock, the order threads run in, the network, the disk and the
source of randomness. All of it follows from a seed, so a run that went wrong
can be had again exactly, to the last thread switch.

The idea is [FoundationDB's](https://apple.github.io/foundationdb/testing.html).
On four cores this gets through about 1,500 runs a minute, each about 40
seconds of cluster time, in about 50 MB a cluster.

The name comes from Salvo, a
[1931 board game](https://en.wikipedia.org/wiki/Battleship_%28game%29) of ships
under fire.

This is an experiment. It was written with an AI assistant, and it is not part
of Karavel or of Kubernetes.

## Set up

Linux on x86-64 with glibc, [rustup](https://rustup.rs), and `protoc` (Debian
and Ubuntu: `protobuf-compiler`). Karavel is not included. Check it out inside
this folder:

    git clone https://github.com/solarkennedy/karavel karavel
    git -C karavel checkout 265c1f352219b278e0de0a4c6270df0fb2a6c71e
    cargo build --release -p kubesalvo    # a few minutes the first time

Karavel needs no change. `Cargo.toml` replaces two of its dependencies:
`rocksdb` with the disk model in `simrocks/`, and `prost-reflect` with the copy
Karavel itself vendors.

## Run one seed

    target/release/kubesalvo run --seed 25 --story

A run draws a plan from the seed (some clients, some calls, some faults), plays
it, heals everything, reads every object from every replica, and checks what
the clients saw. `--story` prints the calls on the object concerned, the faults
and who was leading, and then what was wrong. Run it twice and the digest on
the summary line is the same. The exit status is 1 when a rule was broken.

## The rest

    kubesalvo sweep --from 1 --count 1000           many seeds, a process each
    kubesalvo sweep --from 1 --count 200 --repeat   each twice, compared
    kubesalvo sweep --from 1 --count 1000 --without lease
    kubesalvo sweep --from 1 --count 300 --without lease --planted local-reads
    kubesalvo shrink --seed 25 --out small.json     smallest plan, same rule broken
    kubesalvo run --plan small.json --story
    kubesalvo kept kept                             replay every kept plan
    kubesalvo pair --mode async --fault pause --count 200
    kubesalvo stack --api karavel --count 200

`kubesalvo` with no arguments lists the options. `--planted` puts a bug in on
purpose, to see that the checker notices.

## Keeping a failure as a regression test

A seed is good only for as long as the code makes the same system calls in the
same order, so a seed is the wrong thing to keep. Shrink it and keep the plan:
a small file with the calls and the faults in it. `kubesalvo kept DIR` plays each
plan under a dozen different schedules and says how often it breaks a rule.

## What it has found

At the commit above, about 1 run in 20 breaks a rule, and always for a Lease.
No other kind of object was affected in 10,000 runs. Both causes are dealt with
in [Karavel pull request 2](https://github.com/solarkennedy/karavel/pull/2):

- A Lease that changed hands names its earlier holder again after the leader
  is lost (`kept/lease-holder-reverts.json`).
- A leader that has just been replaced confirms Lease creates and deletes that
  the new leader does not learn of (`kept/lease-created-by-deposed-leader.json`
  and `kept/lease-deleted-by-deposed-leader.json`).

With that pull request at `46995a2`, 1,000 runs kept every confirmed
write. In three of them, and in the kept plan for deletes, a leader that had been
paused still answered reads from its old memory for up to a second. The checker
reports that as "version went backwards" or "confirmed write undone".

## What is in here

| Folder | What it is |
|---|---|
| `detsim/` | The simulator. Takes the place of 38 C library calls. Knows nothing of Kubernetes. |
| `simrocks/` | A stand-in for the `rocksdb` crate: one log, and a power cut loses what was not synced. |
| `kubesalvo/src/plan.rs`, `kinds.rs` | What a run does. Lease is one of eleven kinds, drawn like the others. |
| `kubesalvo/src/exec.rs`, `cluster.rs` | Playing it against three real replicas over real HTTP. |
| `kubesalvo/src/check.rs` | The rules, with their own tests. |
| `kubesalvo/src/node.rs`, `pg.rs`, `fakeapi.rs`, `lab.rs` | Models: a node that runs pods, a Postgres pair with a write lease, an API with nothing wrong. |
| `kept/` | Shrunk failures. |

## The rules

1. A confirmed write is not lost.
2. A confirmed write is not undone: once a write that followed another is
   confirmed, no later read shows the earlier value.
3. A deleted object does not come back.
4. An object's version never goes backwards.
5. When everything has healed, all replicas agree, and the cluster answers.
6. No replica panics.

They are sound but not complete. What they report is wrong; what they pass is
not proven right. This is not a full search for a linear order.

## What it does not cover

- Races on plain memory between two system calls. Threads switch only at
  system calls, so a missing lock that never blocks would not show.
- RocksDB itself, which is a model here. Nor I/O errors, full disks or bit rot.
- Drops inside a connection show as delay, as TCP would make them.
- Watches, TLS, adding and removing members, and Karavel's etcd door.
- Anything written in Go. The kubelet, scheduler, controller manager and etcd
  of stock Kubernetes can only be modelled here.

Why not [turmoil](https://crates.io/crates/turmoil) or
[madsim](https://crates.io/crates/madsim)? turmoil runs its hosts on one
single-threaded runtime and wants its own network types in the code, and madsim
does not allow system threads. Karavel uses several runtimes and plain threads.

## License

Apache 2.0, as Karavel is.
