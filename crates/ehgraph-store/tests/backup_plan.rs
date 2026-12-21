//! The backup plan (piece 3, section 4.1): every published field is derived from the
//! durable `manifest.json` bytes captured under the store lock, v3 snapshots ship
//! `graph.csr`, and a `BackupPin` defers every leaf deletion until the last pin drops.

mod common;

use std::fs;
use std::path::PathBuf;

use common::*;
use ehgraph_core::{ErrorCode, Scope};
use ehgraph_store::Store;
use serde_json::Value;

fn rel_paths(files: &[(PathBuf, PathBuf)]) -> Vec<String> {
    files
        .iter()
        .map(|(_, rel)| rel.to_string_lossy().replace('\\', "/"))
        .collect()
}

#[test]
fn a_v3_backup_plan_ships_graph_csr_and_the_durable_manifest_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    let prepared = store.prepare_backup().unwrap();
    let ns = prepared
        .plan
        .namespaces
        .iter()
        .find(|ns| ns.namespace == NS)
        .unwrap();
    let rel = rel_paths(&ns.files);
    let snap = format!("namespaces/{NS}/snapshots/{id}");
    for leaf in ["nodes.arrow", "edges.arrow", "graph.csr", "meta.json"] {
        assert!(
            rel.contains(&format!("{snap}/{leaf}")),
            "{leaf} missing from {rel:?}"
        );
    }
    // Every leaf exists; the manifest is shipped from the captured bytes, not a path.
    for (src, _) in &ns.files {
        assert!(src.is_file(), "{}", src.display());
    }
    assert!(!rel.iter().any(|r| r.ends_with("manifest.json")), "{rel:?}");
    assert_eq!(
        ns.manifest_relative.to_string_lossy().replace('\\', "/"),
        format!("namespaces/{NS}/manifest.json")
    );
    assert_eq!(
        ns.manifest_json,
        fs::read(manifest_path(dir.path())).unwrap()
    );
    assert_eq!(ns.manifest_format, 3);
    assert_eq!(prepared.plan.max_manifest_format(), 3);

    // Head and sealed version come from the decoded durable manifest.
    let manifest: Value = serde_json::from_slice(&ns.manifest_json).unwrap();
    let head: Value = serde_json::from_str(&ns.head_json).unwrap();
    assert_eq!(head["manifest_version"], manifest["version"]);
    assert_eq!(ns.manifest_version, manifest["version"].as_u64().unwrap());
    let cover = manifest["parts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["last_version"].as_u64().unwrap())
        .max()
        .unwrap_or(0)
        .max(
            manifest
                .get("floor_version")
                .and_then(Value::as_u64)
                .unwrap_or(0),
        );
    assert_eq!(ns.sealed_version, cover);
    assert_eq!(head["sealed_version"].as_u64(), Some(cover));
    assert_eq!(head["graph_version"].as_u64(), Some(cover));
    // Exactly the leaves the manifest names: its parts and four files per v3 snapshot.
    let parts = manifest["parts"].as_array().unwrap().len();
    let snapshots = manifest["snapshots"].as_array().unwrap().len();
    assert_eq!(ns.files.len(), parts + 4 * snapshots);
    drop(prepared);
    assert_eq!(store.testing_backup_pins(), 0);
}

#[test]
fn a_v2_snapshot_ships_without_graph_csr() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    make_v2(dir.path(), &id);
    let store = Store::open(cfg(dir.path())).unwrap();
    let prepared = store.prepare_backup().unwrap();
    let ns = &prepared.plan.namespaces[0];
    let rel = rel_paths(&ns.files);
    let snap = format!("namespaces/{NS}/snapshots/{id}");
    assert!(rel.contains(&format!("{snap}/nodes.arrow")), "{rel:?}");
    assert!(!rel.iter().any(|r| r.ends_with("graph.csr")), "{rel:?}");
    assert_eq!(ns.manifest_format, 1);
}

#[test]
fn a_plan_is_refused_when_the_durable_manifest_differs_from_memory() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _id) = store_with_snapshot(dir.path());
    let path = manifest_path(dir.path());
    let original = fs::read(&path).unwrap();
    let mut manifest: Value = serde_json::from_slice(&original).unwrap();
    manifest["version"] = Value::from(manifest["version"].as_u64().unwrap() + 7);
    put_json(&path, &manifest);
    let err = match store.prepare_backup() {
        Ok(_) => panic!("a plan must be refused when the durable manifest differs from memory"),
        Err(err) => err,
    };
    assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
    assert!(
        err.message.contains("differs from durable manifest.json"),
        "{}",
        err.message
    );
    assert_eq!(
        store.testing_backup_pins(),
        0,
        "a refused plan leaves no pin"
    );
    // Whitespace alone is not a divergence (decoded-value equality), and the shipped
    // bytes are exactly the file's.
    let mut spaced = original.clone();
    spaced.extend_from_slice(b"\n\n");
    fs::write(&path, &spaced).unwrap();
    let prepared = store.prepare_backup().unwrap();
    assert_eq!(prepared.plan.namespaces[0].manifest_json, spaced);
}

#[test]
fn retired_snapshots_wait_for_the_last_backup_pin() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = cfg(dir.path());
    c.snapshot_keep = 1;
    let store = Store::open(c).unwrap();
    seed(&store);
    let first = store.create_snapshot(NS, &Scope::Full).unwrap().snapshot_id;
    let a = store.prepare_backup().unwrap();
    let b = store.prepare_backup().unwrap();
    assert_eq!(store.testing_backup_pins(), 2);
    let planned: Vec<PathBuf> = a.plan.namespaces[0]
        .files
        .iter()
        .map(|(src, _)| src.clone())
        .collect();

    write(&store, vec![node_input(100)], vec![], 30);
    let second = store.create_snapshot(NS, &Scope::Full).unwrap().snapshot_id;
    assert_ne!(first, second);
    // Retired from the manifest, but kept on disk while any pin is held.
    let listed = json(&manifest_path(dir.path()));
    assert!(!listed["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["snapshot_id"] == first.as_str()));
    assert!(snap_dir(dir.path(), &first).is_dir());
    assert_eq!(
        store.testing_deferred_removals(),
        vec![snap_dir(dir.path(), &first)]
    );
    for src in &planned {
        assert!(
            src.exists(),
            "planned leaf {} deleted under a pin",
            src.display()
        );
    }
    drop(a);
    assert!(
        snap_dir(dir.path(), &first).is_dir(),
        "dropped before the last pin"
    );
    drop(b);
    assert!(
        !snap_dir(dir.path(), &first).exists(),
        "kept after the last pin"
    );
    assert!(store.testing_deferred_removals().is_empty());
    assert_eq!(store.testing_backup_pins(), 0);

    // Without a pin, retention removes at once.
    write(&store, vec![node_input(101)], vec![], 40);
    store.create_snapshot(NS, &Scope::Full).unwrap();
    assert!(!snap_dir(dir.path(), &second).exists());
}

#[test]
fn compacted_parts_wait_for_the_last_backup_pin() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(cfg(dir.path())).unwrap();
    for i in 0..4 {
        write(&store, vec![node_input(i)], vec![], 10 + i as i64);
    }
    let pin = store.prepare_backup().unwrap();
    let parts: Vec<PathBuf> = pin.plan.namespaces[0]
        .files
        .iter()
        .filter(|(_, rel)| rel.to_string_lossy().contains("changelog"))
        .map(|(src, _)| src.clone())
        .collect();
    assert!(parts.len() >= 2, "{parts:?}");
    let head = store.head(NS).unwrap();
    let report = store.compact(NS, head, 1).unwrap();
    assert!(report.dropped_parts >= 1, "{report:?}");
    // Folded out of the manifest, still on disk while the pin is held.
    for part in &parts {
        assert!(part.exists(), "{} deleted under a pin", part.display());
    }
    assert_eq!(
        store.testing_deferred_removals().len() as u64,
        report.dropped_parts
    );
    drop(pin);
    let gone = parts.iter().filter(|p| !p.exists()).count() as u64;
    assert_eq!(gone, report.dropped_parts);
    assert!(store.testing_deferred_removals().is_empty());
    // The store reopens over the compacted state.
    drop(store);
    let store = Store::open(cfg(dir.path())).unwrap();
    assert_eq!(store.head(NS).unwrap(), head);
}
