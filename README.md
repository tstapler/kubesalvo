# kubesalvo

Three replicas of a Kubernetes-compatible control plane in one Linux process,
bombarded with faults and replayable from one number.

A bug that needs a crash and a cut link at the wrong moment may show once in
a thousand runs and then never again. Here every run follows from a seed, so
the run that went wrong can be had again exactly, to the last thread switch,
and then cut down to the few calls and faults that matter.

The control plane is [Karavel](https://github.com/solarkennedy/karavel), a
research prototype written in Rust. kubesalvo is for people who work on it, and
for anyone curious how far this way of testing goes with a program that was not
written for it.

It does not run stock Kubernetes. That is written in Go, and this can only run
Rust.

- **Nothing in Karavel is changed.** Its threads, its tokio runtimes, its HTTP
  and its Raft run as they are. What is simulated sits under them, at the C
  library: the clock, the order threads run in, the network, the disk and the
  source of randomness.
- **It is quick.** Four cores get through about 900 runs a minute, each about
  45 seconds of cluster time. Three in four are small, with some 150 calls;
  the fourth has about 2,000, and can take up to 1 GB.
- **It has found two bugs.** At the commit below, about 1 small run in 20 loses or
  undoes a confirmed write to a Lease. See [what it has found](#what-it-has-found).

The idea is [FoundationDB's](https://apple.github.io/foundationdb/testing.html).
The name comes from Salvo, a
[1931 game](https://en.wikipedia.org/wiki/Battleship_%28game%29) of ships under
fire.

This is an experiment. It was written with an AI assistant, and it is not part
of Karavel, of Kubernetes or of the Salvo web framework.

## Set up

Linux on x86-64 with glibc, a C compiler, [rustup](https://rustup.rs), and
`protoc` (Debian and Ubuntu: `build-essential` and `protobuf-compiler`).
Karavel is not included. Check it out inside this folder:

    git clone https://github.com/tstapler/kubesalvo
    cd kubesalvo
    git clone https://github.com/solarkennedy/karavel karavel
    git -C karavel checkout 265c1f352219b278e0de0a4c6270df0fb2a6c71e
    cargo build --release -p kubesalvo    # a few minutes the first time
    export PATH="$PWD/target/release:$PATH"

`Cargo.toml` replaces two of Karavel's dependencies:
`rocksdb` with the disk model in `simrocks/`, and `prost-reflect` with the copy
Karavel itself vendors.

## Run one seed

    kubesalvo run --seed 25 --story

A run draws a plan from the seed (some clients, some calls, some faults), plays
it, heals everything, reads every object from every replica, and checks what
the clients saw. `--story` prints the calls on the object concerned, the faults
and who was leading, and then what was wrong. Run it twice and the digest on
the summary line is the same. The exit status is 1 when a rule was broken.

Seed 25 breaks one, with 108 calls in the way of seeing why. Cut it down and
play what is left:

    kubesalvo shrink --seed 25 --out small.json
    kubesalvo run --plan small.json --story

Two writes and two cut links remain:

         0.021s    replica 3: leading
         4.597s     c0 create  Lease obj-2 via replica 2 -> ok 201 c0-1 @17592186044417
        21.983s     c0 put     Lease obj-2 via replica 1 -> ok 200 c0-2 @17592186044418
        27.055s -- begins Link(2, 0)
        28.986s -- begins Link(1, 2)
        30.080s    replica 3: no longer leading (no leader with a quorum)
        30.783s    replica 2: leading
        31.644s -- ends Link(1, 2)
        32.076s -- all clients done, no fault left
        32.076s -- ends Link(2, 0)
        32.078s  final get     Lease obj-2 via replica 1 -> ok 200 c0-1 @35184372088833
        32.080s  final get     Lease obj-2 via replica 2 -> ok 200 c0-1 @35184372088833
        32.081s  final get     Lease obj-2 via replica 3 -> ok 200 c0-1 @35184372088833
    seed 25: 32.2s simulated ... digest 5a16d09fd5a66191
    VIOLATION confirmed write undone: Lease obj-2: read at 32.076s:
        c0-1, though c0-2 replaced it, confirmed at 21.983s

Client 0 changed the Lease to `c0-2` and was told it was done. Then replica 3
lost the other two, replica 2 took over, and all three replicas now say `c0-1`.
Faults count replicas from zero, so `Link(2, 0)` is the link between replicas 3
and 1.

## The rest

    kubesalvo sweep --from 1 --count 1000           many seeds, a process each
    kubesalvo sweep --from 1 --count 200 --repeat   each twice, compared
    kubesalvo sweep --from 1 --count 1000 --without lease
    kubesalvo sweep --from 1 --count 200 --crowd contending
    kubesalvo sweep --from 1 --count 300 --without lease --planted local-reads
    kubesalvo kept kept                             replay every kept plan
    kubesalvo pair --mode async --fault pause --count 200     a model of a Postgres pair
    kubesalvo stack --api karavel --count 200       that pair, its lease in Karavel

`kubesalvo` with no arguments lists the options. `--planted` puts a bug in on
purpose, to see that the checker notices. A sweep prints which seeds broke a
rule and exits with 0 all the same; `run` and `kept` exit with 1.

## Two crowds

Three seeds in four draw two to five clients that send calls of every sort to
any kind of object. Every fourth seed (or all, with `--crowd contending`) draws
up to eleven clients after the same one to four objects, mostly Leases, as
controllers go after a lock: they act on what they saw last, old as that may be,
renew, take over, label, delete, and hang up early. Some of their deletes go
through the door that an apiserver uses in place of etcd, and name a version.
When that is over and everything was read, one replica after another loses power
and everything is read again, since what the cluster says has to outlive one
more leader.

A crowd finds more in a run, takes more memory (`--jobs` says how many run at a
time), and its plan takes longer to shrink. Give `shrink` the same `--crowd` as the sweep.

## Keeping a failure as a regression test

A seed is good only for as long as the code makes the same system calls in the
same order, so a seed is the wrong thing to keep. Shrink it and keep the plan:
a small file with the calls and the faults in it. `kubesalvo kept DIR` plays each
plan under a dozen different schedules and says how often it breaks a rule.
At the commit above all three plans in `kept/` do, every time.

## What it has found

At the commit above, about 1 run in 20 of the small crowd breaks one of the first
six rules, and always for a Lease.
In 10,000 runs of the small crowd, rules 1 to 6 reported no other kind of object.
Both causes are dealt with
in [Karavel pull request 2](https://github.com/solarkennedy/karavel/pull/2),
which was not merged as of January 1, 2027:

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
| `kubesalvo/src/check.rs`, `order.rs` | The rules, and the search for an order, with their own tests. |
| `kubesalvo/src/etcd.rs` | The apiserver's delete at a version. |
| `kubesalvo/src/recordings.rs` | The look at what leaders record of their Leases. |
| `kubesalvo/src/node.rs`, `pg.rs`, `fakeapi.rs`, `lab.rs` | Models: a node that runs pods, a Postgres pair with a write lease, an API with nothing wrong. |
| `kept/` | Shrunk failures. |

## The rules

1. A confirmed write is not lost.
2. A confirmed write is not undone: once a write that followed another is
   confirmed, no later read shows the earlier value.
3. A deleted object does not come back.
4. An object's version never goes backwards.
5. When everything has healed, all replicas agree, and the cluster answers.
6. No replica panics or stops by itself.

What these pass goes on to a search, one object at a time, for an order of all
its calls that explains every answer: refusals, "not found" and renewals too. So
it also reports:

7. No order explains what was confirmed.
8. A delete at a version took a later one.
9. Something was there for some calls and not for others.
10. A Lease was renewed for a holder that had been replaced.
11. A write was told "not found" of an object that was there.

What they report is wrong; what they pass is not proven right. A conflict is
always believed, and a call nobody answered proves nothing. Now and then a
history is too much to search, and the summary says so.

With `--recordings`, and a Karavel that has the Lease recorder, there is one
more: a Lease change that went to the log is in the map of the leader that logged
it. Answers alone seldom give that away.

## What it does not cover

- Races on plain memory between two system calls. Threads switch only at
  system calls, so a missing lock that never blocks would not show.
- RocksDB itself, which is a model here. Nor I/O errors, full disks or bit rot.
- Drops inside a connection show as delay, as TCP would make them.
- Watches, TLS, adding and removing members, and all of Karavel's etcd door but
  the delete at a version. That door is a unix socket, which the clients here
  reach over the network, as if through an apiserver beside each replica.
- Anything written in Go. The kubelet, scheduler, controller manager and etcd
  of stock Kubernetes can only be modelled here.

Why not [turmoil](https://crates.io/crates/turmoil) or
[madsim](https://crates.io/crates/madsim)? turmoil runs its hosts on one
single-threaded runtime and wants its own network types in the code, and madsim
does not allow system threads. Karavel uses several runtimes and plain threads.

## Tests

    cargo test --release -p kubesalvo -p detsim -p rocksdb

`rocksdb` is the name `simrocks/` has to go by. openraft's own storage suite,
which Karavel runs against the real RocksDB, passes on it too. This changes
Karavel's `Cargo.lock`, which the last line puts back:

    cargo test --manifest-path karavel/Cargo.toml -p karavel-repl --lib storage_suite \
        --target-dir target/suite --config 'patch.crates-io.rocksdb.path="simrocks"'
    git -C karavel checkout Cargo.lock

## License

Apache 2.0, as Karavel is.
