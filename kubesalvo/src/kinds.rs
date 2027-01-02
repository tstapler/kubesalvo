//! The kinds of object the workload writes: everything Karavel's gateway
//! serves that a client can create with a small body. None is treated
//! differently from another by the workload or the checker.
//!
//! Every write puts a value never used before into an annotation, and into
//! one field the kind is *for*, where it has one that takes a string.

use serde_json::{json, Value};

pub struct Kind {
    pub kind: &'static str,
    pub api: &'static str,
    pub path: &'static str,
    pub ns: Option<&'static str>,
}

pub const KINDS: &[Kind] = &[
    Kind { kind: "ConfigMap", api: "v1", path: "/api/v1", ns: Some("default") },
    Kind { kind: "Secret", api: "v1", path: "/api/v1", ns: Some("default") },
    Kind { kind: "Service", api: "v1", path: "/api/v1", ns: Some("default") },
    Kind { kind: "ServiceAccount", api: "v1", path: "/api/v1", ns: Some("default") },
    Kind { kind: "Event", api: "v1", path: "/api/v1", ns: Some("default") },
    Kind { kind: "Pod", api: "v1", path: "/api/v1", ns: Some("default") },
    Kind { kind: "Node", api: "v1", path: "/api/v1", ns: None },
    Kind { kind: "Lease", api: "coordination.k8s.io/v1", path: "/apis/coordination.k8s.io/v1", ns: Some("default") },
    Kind { kind: "RuntimeClass", api: "node.k8s.io/v1", path: "/apis/node.k8s.io/v1", ns: None },
    Kind { kind: "CSIDriver", api: "storage.k8s.io/v1", path: "/apis/storage.k8s.io/v1", ns: None },
    Kind { kind: "CSINode", api: "storage.k8s.io/v1", path: "/apis/storage.k8s.io/v1", ns: None },
];

pub const MARK: &str = "sim/value";
pub const LABEL: &str = "sim/label";

pub fn index(kind: &str) -> usize {
    KINDS.iter().position(|k| k.kind.eq_ignore_ascii_case(kind)).unwrap_or_else(|| panic!("no kind {kind}"))
}

pub fn name(n: usize) -> String {
    format!("obj-{n}")
}

impl Kind {
    pub fn collection(&self) -> String {
        let plural = match self.kind {
            "RuntimeClass" => "runtimeclasses".into(),
            k => format!("{}s", k.to_ascii_lowercase()),
        };
        match self.ns {
            Some(ns) => format!("{}/namespaces/{ns}/{plural}", self.path),
            None => format!("{}/{plural}", self.path),
        }
    }

    pub fn url(&self, n: usize) -> String {
        format!("{}/{}", self.collection(), name(n))
    }

    /// Where an apiserver keeps object `n` in etcd.
    pub fn etcd_key(&self, n: usize) -> String {
        let resource = match self.kind {
            "Node" => "minions".into(),
            "Service" => "services/specs".into(),
            "RuntimeClass" => "runtimeclasses".into(),
            k => format!("{}s", k.to_ascii_lowercase()),
        };
        let ns = self.ns.map(|ns| format!("{ns}/")).unwrap_or_default();
        format!("/registry/{resource}/{ns}{}", name(n))
    }

    /// The fields that carry `v`, as a merge patch.
    pub fn change(&self, v: &str) -> Value {
        let mut o = match self.kind {
            "ConfigMap" => json!({"data": {"value": v}}),
            "Event" => json!({"message": v}),
            "Lease" => json!({"spec": {"holderIdentity": v}}),
            "Service" => json!({"spec": {"externalName": v}}),
            _ => json!({}),
        };
        o["metadata"] = json!({"annotations": {MARK: v}});
        o
    }

    /// A whole object carrying `v`.
    pub fn body(&self, n: usize, v: &str) -> Value {
        let mut o = self.change(v);
        o["apiVersion"] = json!(self.api);
        o["kind"] = json!(self.kind);
        o["metadata"]["name"] = json!(name(n));
        if let Some(ns) = self.ns {
            o["metadata"]["namespace"] = json!(ns);
        }
        match self.kind {
            "Pod" => o["spec"] = json!({"containers": [{"name": "c", "image": "registry.example/app:1"}]}),
            "Lease" => o["spec"]["leaseDurationSeconds"] = json!(15),
            "Service" => o["spec"]["type"] = json!("ExternalName"),
            "Event" => {
                o["reason"] = json!("Simulated");
                o["type"] = json!("Normal");
                o["involvedObject"] = json!({"kind": "Pod", "namespace": "default", "name": "p"});
            }
            "RuntimeClass" => o["handler"] = json!("runc"),
            "CSIDriver" => o["spec"] = json!({"attachRequired": false}),
            "CSINode" => o["spec"] = json!({"drivers": []}),
            _ => {}
        }
        o
    }
}

/// The value an object carries.
pub fn value_of(o: &Value) -> Option<String> {
    Some(o["metadata"]["annotations"][MARK].as_str()?.to_string())
}

pub fn label_of(o: &Value) -> String {
    o["metadata"]["labels"][LABEL].as_str().unwrap_or_default().to_string()
}

pub fn rv_of(o: &Value) -> u64 {
    o["metadata"]["resourceVersion"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0)
}
