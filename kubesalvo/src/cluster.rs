//! Karavel as it runs: three (or so) gateways, each a host of its own, put
//! together from Karavel's public functions in the order its own `gateway`
//! command does it (`karavel-bench/src/gateway.rs`), over plain HTTP.

use detsim::HostId;
use karavel_gateway::{spawn_server, Controllers, LifecycleOpts, LiveOpts, Replica, Store, StoreOpts, NAMESPACE};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

pub const API: u16 = 6443;
const RAFT: u16 = 7443;

#[derive(Clone, Debug)]
pub struct ClusterOpts {
    pub replicas: usize,
    /// The scheduler and the node lifecycle controller.
    pub controllers: bool,
    /// Karavel's own negative control: reads without the read barrier.
    pub unsafe_local_reads: bool,
    /// Karavel's own switch for measurements: acknowledge before fsync.
    pub fsync: bool,
    /// Snapshot (and purge the log) after this many bytes.
    pub snapshot_bytes: u64,
    pub keep_entries: u64,
    /// Open the door that an apiserver uses in place of etcd.
    pub etcd: bool,
    pub arena_mib: u64,
}

impl Default for ClusterOpts {
    fn default() -> Self {
        ClusterOpts {
            replicas: 3,
            controllers: true,
            unsafe_local_reads: false,
            fsync: true,
            snapshot_bytes: 1 << 30,
            keep_entries: 2000,
            etcd: false,
            arena_mib: 64,
        }
    }
}

#[derive(Clone)]
pub struct Cluster {
    pub opts: ClusterOpts,
    pub hosts: Vec<HostId>,
}

impl Cluster {
    /// Add the hosts and start every replica.
    pub fn start(opts: ClusterOpts) -> Cluster {
        let hosts = (1..=opts.replicas).map(|i| detsim::add_host(&format!("replica-{i}"))).collect();
        let c = Cluster { opts, hosts };
        for i in 0..c.hosts.len() {
            c.boot(i);
        }
        c
    }

    pub fn url(&self, i: usize) -> String {
        format!("{}:{API}", detsim::ip(self.hosts[i]))
    }

    /// Replica `i`'s etcd door, for a caller on another host.
    pub fn etcd_url(&self, i: usize) -> String {
        format!("{}:{}", detsim::ip(self.hosts[i]), detsim::unix_port(&socket(i as u64 + 1)))
    }

    /// Start replica `i` (from 0) on whatever its disk holds.
    pub fn boot(&self, i: usize) {
        let peers: BTreeMap<u64, String> =
            self.hosts.iter().enumerate().map(|(i, h)| (i as u64 + 1, format!("{}:{RAFT}", detsim::ip(*h)))).collect();
        let o = self.opts.clone();
        let id = i as u64 + 1;
        detsim::boot(self.hosts[i], "gateway", move || gateway(id, peers, o));
    }
}

fn socket(id: u64) -> String {
    format!("etcd-{id}.sock")
}

fn gateway(id: u64, peers: BTreeMap<u64, String>, o: ClusterOpts) {
    let listen = peers[&id].clone();
    let store = Arc::new(Store::with_opts(StoreOpts {
        capacity: 1 << 12,
        arena_chunk_bytes: 1 << 22,
        arena_chunks: (o.arena_mib / 4) as usize,
        ring_capacity: 1 << 12,
        // Relative: `main` gives every run a directory of its own.
        data_dir: Some(PathBuf::from(format!("data-{id}"))),
        fsync: o.fsync,
        snapshot_log_bytes: o.snapshot_bytes,
        unsafe_local_reads: o.unsafe_local_reads,
        repl: Some(Replica { id, listen, peers, keep_entries: Some(o.keep_entries), check_ms: None, join: false, tls: None }),
        ..Default::default()
    }));
    karavel_gateway::serve_replica_calls(&store);
    {
        let store = store.clone();
        std::thread::spawn(move || {
            while !store.leading() {
                std::thread::sleep(Duration::from_millis(50));
            }
            for ns in ["default", "kube-system", "kube-node-lease", "kube-public"] {
                if store.get(NAMESPACE, "", ns).is_none() {
                    let _ = store.create(NAMESPACE, "", serde_json::json!({"metadata": {"name": ns}}));
                }
            }
        });
    }
    let _controllers = o.controllers.then(|| {
        Controllers::spawn(
            store.clone(),
            || {
                let mut l = LiveOpts::default();
                l.cfg.threads = 2;
                l
            },
            LifecycleOpts::default,
        )
    });
    let _etcd = o.etcd.then(|| karavel_gateway::spawn_etcd(socket(id).as_ref(), store.clone(), 1));
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], API));
    let server = spawn_server(addr, store, 2);
    server.join();
}
