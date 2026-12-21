//! v3 metadata and manifest rules (piece 3, section 4): the canonical manifest format
//! (3 iff any snapshot has `csr`, back to 2 after retention), the write-side
//! metadata limit, the `full`/`scope` invariant, digest algorithm tags.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use common::*;
use ehgraph_core::{ErrorCode, PropPredicate, PropValue, Scope};
use ehgraph_store::format::{CSR_DIGEST_ALG, CSR_SNAPSHOT_FORMAT};
use ehgraph_store::vdigest::{fsverity_digest, hex};
use ehgraph_store::{
    DigestAlg, ExpectedSnapshot, SnapshotFiles, SnapshotSelector, Store, StoreConfig,
    DEFAULT_SNAPSHOT_META_BYTES, MIN_SNAPSHOT_META_BYTES,
};
use serde_json::Value;

#[test]
fn a_v3_snapshot_writes_the_flat_csr_block_in_meta_and_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    assert_eq!(manifest_format(dir.path()), u64::from(CSR_SNAPSHOT_FORMAT));
    let sdir = snap_dir(dir.path(), &id);
    let meta = json(&sdir.join("meta.json"));
    assert_eq!(meta["format"], Value::from(3));
    assert_eq!(meta["namespace"], Value::from(NS));
    let csr = meta["csr"].as_object().unwrap();
    let keys: Vec<&str> = csr.keys().map(String::as_str).collect();
    assert_eq!(
        keys.iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>(),
        [
            "bytes",
            "csr_digest",
            "digest_alg",
            "edges_digest",
            "layout",
            "nodes_digest"
        ]
        .into_iter()
        .collect()
    );
    assert_eq!(csr["layout"], Value::from(1));
    assert_eq!(csr["digest_alg"], Value::from(CSR_DIGEST_ALG));
    for (key, file) in [
        ("csr_digest", "graph.csr"),
        ("nodes_digest", "nodes.arrow"),
        ("edges_digest", "edges.arrow"),
    ] {
        let want = hex(&fsverity_digest(&fs::read(sdir.join(file)).unwrap()));
        assert_eq!(csr[key], Value::from(want.clone()), "{key}");
        assert_eq!(want.len(), 64);
        assert!(want
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
    }
    assert_eq!(
        csr["bytes"],
        Value::from(fs::metadata(sdir.join("graph.csr")).unwrap().len())
    );
    let arrow = fs::metadata(sdir.join("nodes.arrow")).unwrap().len()
        + fs::metadata(sdir.join("edges.arrow")).unwrap().len();
    assert_eq!(
        meta["bytes"],
        Value::from(arrow),
        "bytes keeps its meaning: Arrow only"
    );
    let manifest = json(&manifest_path(dir.path()));
    assert_eq!(manifest["snapshots"][0]["csr"], meta["csr"]);
    assert!(manifest["snapshots"][0].get("namespace").is_none());
}

fn populate(store: &Store, n: usize) -> u64 {
    let mut head = 0;
    for i in 0..n {
        head = write(store, vec![node_input(i % 5)], vec![], 100 + i as i64);
    }
    head
}

#[test]
fn the_manifest_returns_to_format_2_when_retention_drops_the_last_csr_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = Store::open(cfg(dir.path())).unwrap();
        let head = populate(&store, 12);
        store.compact(NS, head, 1).unwrap();
    }
    assert_eq!(
        manifest_format(dir.path()),
        3,
        "the compaction floor snapshot is v3"
    );
    // Turn the floor into a v2 snapshot (as left by a format-2 build, O10).
    let manifest = json(&manifest_path(dir.path()));
    let floor = manifest["floor_snapshot"].as_str().unwrap().to_string();
    make_v2(dir.path(), &floor);
    assert_eq!(manifest_format(dir.path()), 2);
    let mut c = cfg(dir.path());
    c.snapshot_keep = 1;
    let store = Store::open(c).unwrap();
    // A new v3 snapshot: retention with keep = 1 drops it again (the floor is pinned),
    // so nothing with `csr` is listed and the manifest is written at format 2.
    store.create_snapshot(NS, &Scope::Full).unwrap();
    assert_eq!(manifest_format(dir.path()), 2);
    drop(store);
    Store::open(cfg(dir.path())).unwrap();
}

#[test]
fn the_writer_refuses_oversized_or_too_deep_metadata_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = cfg(dir.path());
    c.max_snapshot_meta_bytes = MIN_SNAPSHOT_META_BYTES;
    let store = Store::open(c).unwrap();
    write(&store, (0..3).map(node_input).collect(), vec![], 1);
    let before_manifest = fs::read(manifest_path(dir.path())).ok();
    let before_dirs = fs::read_dir(ns_dir(dir.path()).join("snapshots"))
        .map(|d| d.count())
        .unwrap_or(0);
    let big = Scope::Filter {
        type_name: Some("T".repeat(MIN_SNAPSHOT_META_BYTES as usize)),
        props: BTreeMap::new(),
    };
    let err = store.create_snapshot(NS, &big).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument, "{}", err.message);
    assert!(
        err.message.contains("above max_snapshot_meta_bytes"),
        "{}",
        err.message
    );
    let mut nested = PropValue::Int(0);
    for _ in 0..130 {
        nested = PropValue::List(vec![nested]);
    }
    let mut props = BTreeMap::new();
    props.insert("p".to_string(), PropPredicate::Eq(nested));
    let deep = Scope::Filter {
        type_name: None,
        props,
    };
    let err = store.create_snapshot(NS, &deep).unwrap_err();
    assert!(err.message.contains("nested too deeply"), "{}", err.message);
    assert_eq!(
        fs::read(manifest_path(dir.path())).ok(),
        before_manifest,
        "manifest unchanged"
    );
    let after_dirs = fs::read_dir(ns_dir(dir.path()).join("snapshots"))
        .map(|d| d.count())
        .unwrap_or(0);
    assert_eq!(before_dirs, after_dirs, "no snapshot files written");
    // A small scope still snapshots.
    store.create_snapshot(NS, &Scope::Full).unwrap();
}

#[test]
fn max_snapshot_meta_bytes_outside_its_range_is_rejected_at_open() {
    for bad in [0, MIN_SNAPSHOT_META_BYTES - 1, (16 << 20) + 1] {
        let dir = tempfile::tempdir().unwrap();
        let mut c: StoreConfig = cfg(dir.path());
        c.max_snapshot_meta_bytes = bad;
        let Err(err) = Store::open(c) else {
            panic!("{bad} accepted")
        };
        assert_eq!(
            err.code,
            ErrorCode::InvalidArgument,
            "{bad}: {}",
            err.message
        );
    }
    assert_eq!(DEFAULT_SNAPSHOT_META_BYTES, 1 << 20);
}

fn edit_json(path: &Path, f: impl FnOnce(&mut Value)) {
    let mut v = json(path);
    f(&mut v);
    put_json(path, &v);
}

#[test]
fn full_must_equal_scope_full_in_meta_and_format_3_manifests() {
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    // meta.json: full = false with Scope::Full.
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    edit_json(&sdir.join("meta.json"), |m| m["full"] = Value::from(false));
    let err = SnapshotFiles::open_dir(&sdir, &expect, &opts()).unwrap_err();
    assert!(err.message.contains("full"), "{}", err.message);
    // A stored `snapshot` scope.
    edit_json(&sdir.join("meta.json"), |m| {
        m["full"] = Value::from(false);
        m["scope"] = serde_json::json!({"kind": "snapshot", "snapshot_id": "snap-1-1"});
    });
    assert!(SnapshotFiles::open_dir(&sdir, &expect, &opts()).is_err());

    // Format-3 manifest entry: full = true with a non-Full scope.
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    edit_json(&manifest_path(dir.path()), |m| {
        m["snapshots"][0]["scope"] = serde_json::json!({"kind": "khop", "seeds": ["x"], "k": 1});
    });
    let err = SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id), &opts())
        .unwrap_err();
    assert!(err.message.contains("damaged"), "{}", err.message);
    let Err(err) = Store::open(cfg(dir.path())) else {
        panic!("writable open accepted it")
    };
    assert!(err.message.contains("damaged"), "{}", err.message);
}

#[test]
fn a_csr_block_in_a_format_2_manifest_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _id) = store_with_snapshot(dir.path());
    drop(store);
    edit_json(&manifest_path(dir.path()), |m| m["format"] = Value::from(2));
    let Err(err) = Store::open(cfg(dir.path())) else {
        panic!("accepted")
    };
    assert!(err.message.contains("csr"), "{}", err.message);
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &opts())
            .unwrap_err();
    assert!(err.message.contains("csr"), "{}", err.message);
}

#[test]
fn digest_algorithm_tags_are_exact() {
    assert_eq!(
        serde_json::from_str::<DigestAlg>("\"fsverity-sha256-4k\"").unwrap(),
        DigestAlg::FsVeritySha256_4k
    );
    assert!(serde_json::from_str::<DigestAlg>("\"sha256\"").is_err());
    assert!(serde_json::from_str::<DigestAlg>("\"FsVeritySha256_4k\"").is_err());
}

#[test]
fn meta_bytes_must_equal_the_arrow_sizes() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    for path in [sdir.join("meta.json")] {
        edit_json(&path, |m| {
            let b = m["bytes"].as_u64().unwrap();
            m["bytes"] = Value::from(b + 1);
        });
    }
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let err = SnapshotFiles::open_dir(&sdir, &expect, &opts()).unwrap_err();
    assert!(err.message.contains("damaged"), "{}", err.message);
}

/// `csr.layout` must be 1 and `csr.digest_alg` must be `fsverity-sha256-4k` in every
/// manifest, checked by the one rule set both manifest readers apply: the writable
/// `Store::open` and the streaming read-only reader.
#[test]
fn manifests_with_unsupported_csr_metadata_are_refused_by_both_readers() {
    for (field, value) in [
        ("layout", Value::from(2)),
        ("layout", Value::from(0)),
        ("digest_alg", Value::from("sha256")),
        ("digest_alg", Value::from("FsVeritySha256_4k")),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (store, id) = store_with_snapshot(dir.path());
        drop(store);
        edit_json(&manifest_path(dir.path()), |m| {
            for snap in m["snapshots"].as_array_mut().unwrap() {
                if snap["snapshot_id"] == id.as_str() {
                    snap["csr"][field] = value.clone();
                }
            }
        });
        // Writable path.
        let Err(err) = Store::open(cfg(dir.path())) else {
            panic!("Store::open accepted csr {field} = {value}");
        };
        assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
        assert!(
            err.message.contains("unsupported csr"),
            "{field}: {}",
            err.message
        );
        // Streaming read-only path (data-dir mode), with either selector.
        for selector in [
            SnapshotSelector::Id(id.clone()),
            SnapshotSelector::LatestFull,
        ] {
            let err =
                SnapshotFiles::open_in_data_dir(dir.path(), NS, selector, &opts()).unwrap_err();
            assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
            assert!(
                err.message.contains("unsupported csr"),
                "{field}: {}",
                err.message
            );
        }
    }
}
