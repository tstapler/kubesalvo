//! A node: it registers itself, keeps its Lease renewed, asks which pods are
//! its own and runs them. What kubelet does, as far as a workload that only
//! wants to be started can tell.
//!
//! A pod is the threads of a Rust function with the node's address and a name
//! of its own. It lives and dies with its host: the simulator's unit of
//! failure is the machine. Not modelled: containers, images, probes, volumes,
//! the pod network, evictions, resource use, restarts of a pod alone.

use crate::http::Client;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

/// What a pod's `image` names.
pub type Program = Arc<dyn Fn(&Value) + Send + Sync>;

/// A client of whichever API server answers.
pub struct Api {
    servers: Vec<Client>,
    at: usize,
}

impl Api {
    pub fn new(urls: &[String], timeout: Duration) -> Api {
        Api { servers: urls.iter().map(|u| Client::new(u, timeout)).collect(), at: 0 }
    }

    /// The status and body of the first answer that is not "not now". `None`
    /// if nobody gave one: the request may have been carried out.
    pub fn call(&mut self, method: &str, path: &str, body: Option<&Value>) -> Option<(u16, Value)> {
        let ctype = if method == "PATCH" { "application/merge-patch+json" } else { "application/json" };
        for _ in 0..self.servers.len() {
            match self.servers[self.at].call(method, path, ctype, body) {
                Ok(a) if a.status < 500 => return Some((a.status, a.body)),
                _ => self.at = (self.at + 1) % self.servers.len(),
            }
        }
        None
    }
}

/// Run as node `name` until the host goes down.
pub fn kubelet(name: &str, urls: &[String], images: &[(&'static str, Program)]) {
    let mut api = Api::new(urls, Duration::from_secs(3));
    let node = json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": name},
        "status": {
            "capacity": {"cpu": "4", "memory": "8Gi", "pods": "110"},
            "allocatable": {"cpu": "4", "memory": "8Gi", "pods": "110"},
            "conditions": [{"type": "Ready", "status": "True", "reason": "KubeletReady"}],
        },
    });
    while !matches!(api.call("POST", "/api/v1/nodes", Some(&node)), Some((201 | 409, _))) {
        std::thread::sleep(Duration::from_secs(1));
    }
    {
        let (name, urls) = (name.to_string(), urls.to_vec());
        std::thread::spawn(move || heartbeat(&name, &urls));
    }
    let mut running: BTreeSet<String> = BTreeSet::new();
    loop {
        if let Some((200, pods)) = api.call("GET", "/api/v1/namespaces/default/pods", None) {
            for p in pods["items"].as_array().into_iter().flatten().filter(|p| p["spec"]["nodeName"] == name) {
                let pod = p["metadata"]["name"].as_str().unwrap_or("").to_string();
                let image = p["spec"]["containers"][0]["image"].as_str().unwrap_or("");
                let Some((_, program)) = images.iter().find(|(i, _)| *i == image) else { continue };
                if running.insert(pod.clone()) {
                    let (program, spec) = (program.clone(), p.clone());
                    std::thread::Builder::new().name(pod.clone()).spawn(move || program(&spec)).unwrap();
                    detsim::say(format!("{name}: started {pod}"));
                    let status = json!({"status": {"phase": "Running", "hostIP": detsim::ip(detsim::here())}});
                    api.call("PATCH", &format!("/api/v1/namespaces/default/pods/{pod}/status"), Some(&status));
                }
            }
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

fn heartbeat(name: &str, urls: &[String]) {
    const PATH: &str = "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases";
    let mut api = Api::new(urls, Duration::from_secs(3));
    loop {
        let spec = json!({"holderIdentity": name, "leaseDurationSeconds": 40, "renewTime": stamp()});
        match api.call("GET", &format!("{PATH}/{name}"), None) {
            Some((200, mut l)) => {
                l["spec"] = spec;
                api.call("PUT", &format!("{PATH}/{name}"), Some(&l));
            }
            Some((404, _)) => {
                let l = json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": {"name": name, "namespace": "kube-node-lease"}, "spec": spec});
                api.call("POST", PATH, Some(&l));
            }
            _ => {}
        }
        std::thread::sleep(Duration::from_secs(10));
    }
}

/// Now, by this host's wall clock, as a Lease's `renewTime`.
pub fn stamp() -> String {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    // Within the day the simulated clock starts on, which is as far as runs go.
    let s = t.as_secs() % 86_400;
    format!("2026-01-01T{:02}:{:02}:{:02}.{:06}Z", s / 3600, s / 60 % 60, s % 60, t.subsec_micros())
}
