# Operations

## Health and metrics

`GET /healthz` returns `instance_id`, `domain`, `role`, and `state` (`serving` once the process holds the lock). The lifecycle `status` playbook reads this URL with the NoETL `http` tool.

`GET /metrics` is Prometheus text. Every series has `instance_id` and `domain`.

| Series | Meaning |
|---|---|
| `ehgraph_sessions{state}` | Sessions in that state |
| `ehgraph_resident_bytes` | Bytes held by session graphs |
| `ehgraph_load_seconds` | Most recent session load, in seconds |
| `ehgraph_evictions_total{reason}` | Sessions dropped under budget pressure (`budget`) |
| `ehgraph_resident_graph_bytes{namespace}` | Estimated resident bytes of the materialized graph |
| `ehgraph_budget_bytes{kind}` | Resolved budgets: `resident_graph` (0 = unlimited), `sessions_global`, `session` |
| `ehgraph_graph_version{namespace}` | Durable head |
| `ehgraph_backup_lag_versions{namespace}` | Head minus the last shipped sealed version |
| `ehgraph_backup_lag_seconds{namespace}` | Time since that ship, when the lag is non-zero |
| `ehgraph_backup_failures_total` | Ships that failed since open |
| `ehgraph_backup_last_shipped_timestamp_seconds` | Unix time of the last checkpoint; 0 if never shipped |
| `ehgraph_idempotency_keys{namespace}` | Idempotency keys remembered (bounded, C23) |
| `ehgraph_idempotency_key_bytes{namespace}` | Their estimated resident bytes |
| `ehgraph_idempotency_keys_evicted{namespace}` | Keys forgotten since open (replay included) |

Session lifecycle is also written to the process log: opened, loaded, refreshed, closed, expired, evicted, load failed. The fields are session id, owner, namespace, version, and bytes.

## Kubernetes

`deploy/template/statefulset.yaml` is one StatefulSet and Service. `replicas` is 1. The volume is ReadWriteOnce. Render it with:

```bash
scripts/render-deploy.sh network
```

This is for standalone domains only. `noetl-cluster` is embedded in noetl-server (E4), so it has no StatefulSet. The script and the mutating lifecycle playbooks refuse it, and `deploy/instances/ehgraph-noetl-cluster/README.md` explains why. Its graph is served at `http://noetl.noetl.svc.cluster.local:8082/ehgraph/noetl-cluster`.

The rendered copy for `network` is under `deploy/instances/`. CI checks that it matches the template. The container image is built from the repository `Dockerfile` (`ehgraph serve --config /etc/ehgraph/config.toml`).

The Service DNS used by a standalone domain's catalog resource is `ehgraph-<domain>.ehgraph.svc.cluster.local:8080`.

## Lifecycle playbooks

Each instance is a `kind: Mcp` catalog resource (`playbooks/automation/agents/ehgraph/resources/`). Its `spec.lifecycle` names one shared playbook per verb. The playbooks are written for the Rust runtime: noetl/server >= 3.166.0 and noetl/worker >= 6.19.2 (noetl-tools shell tool with one `command:` string).

Nothing dispatches by verb. The Python server's `POST /api/mcp/{path}/lifecycle/{verb}` (noetl 2.26) is gone from the Rust server, so you run the playbook yourself and pass the resource as `workload.mcp_resource`. Register the resources and playbooks once (`POST /api/catalog/register`), then:

```bash
NOETL=http://localhost:8082
R=playbooks/automation/agents/ehgraph/resources
L=automation/agents/ehgraph/lifecycle

# status, discover, backup, contract: http / mcp steps, any worker.
run() {  # run <playbook path> <resource file>
  jq -n --arg p "$1" --argjson r "$(yq -o=json "$2")" \
    '{path: $p, workload: {mcp_resource: $r}}' |
  curl -sS -X POST "$NOETL/api/execute" -H 'content-type: application/json' -d @-
}
run $L/status   $R/ehgraph-network.yaml
run $L/discover $R/ehgraph-noetl-cluster.yaml

# deploy, undeploy, redeploy, restart, restore: kubectl, on the ehgraph-ops pool.
run_ops() {  # run_ops <playbook path> <domain>
  jq -n --arg p "$1" --argjson r "$(yq -o=json "$R/ehgraph-$2.yaml")" \
       --rawfile m "deploy/instances/ehgraph-$2/statefulset.yaml" \
    '{path: $p, execution_pool: ($r.spec.deployment.ops_pool // "ehgraph-ops"),
      workload: {mcp_resource: $r, manifest: $m}}' |
  curl -sS -X POST "$NOETL/api/execute" -H 'content-type: application/json' -d @-
}
run_ops $L/deploy network
```

`manifest` is read by `deploy` only; the other kubectl verbs ignore it. For an embedded domain there is no `deploy/instances/` manifest, so use `run` (and expect the refusal).

| Verb | Playbook | Tool | Standalone | Embedded |
|---|---|---|---|---|
| `status` | `lifecycle/status` | `http` GET `spec.discovery.initialize_url` | yes | yes |
| `discover` | `lifecycle/discover` | `http` GET `spec.discovery.tools_list_url` | yes | yes |
| `deploy` | `lifecycle/deploy` | `shell` + kubectl: apply `workload.manifest`, wait for the rollout | yes | refused (exit 2) |
| `undeploy` | `lifecycle/undeploy` | `shell` + kubectl | yes | refused (exit 2) |
| `redeploy` | `lifecycle/redeploy` | `shell` + kubectl | yes | refused (exit 2) |
| `restart` | `lifecycle/restart` | `shell` + kubectl | yes | refused (exit 2) |
| backup | `ops/backup` | `http` POST `<base>/v1/admin/backup`, bearer credential `ehgraph_admin` | yes | yes |
| restore | `ops/restore` | `shell` + kubectl | yes | refused (exit 2); restore with the host |
| contract | `contract/graph_tools` | `kind: mcp` (`NOETL_TOOL_KIND_MCP=true`), bearer credential `ehgraph_contract` | yes | yes |

### deploy

`deploy` applies the rendered StatefulSet and Service, then waits for the rollout. The manifest is the file `scripts/render-deploy.sh <domain>` writes and CI checks against the template (`deploy/instances/ehgraph-<domain>/statefulset.yaml`). The worker has no repo checkout, so the caller passes its content as `workload.manifest`. The playbook refuses (exit 2, before any kubectl call) when the manifest is empty, is not a `StatefulSet` named after the resource, or is not `replicas: 1`. It then checks that the namespace and a ConfigMap named after the instance (see `deploy/config.example.toml`) exist, runs `kubectl apply -n <namespace> -f -`, and runs `kubectl rollout status --timeout=300s`. It does not create the namespace or the ConfigMap, and it does not change the manifests.

### Embedded domains

`deploy`, `undeploy`, `redeploy`, `restart` and `restore` refuse an embedded domain twice: in their `start` step, before any step that can reach kubectl, and again inside the kubectl step. A resource with `spec.deployment.mode: embedded`, a domain listed in `EMBEDDED_DOMAINS` (`noetl-cluster`), or no resource at all exits 2 and the execution fails. `crates/ehgraph/tests/deploy_manifests.rs` runs every shell block under `sh` with a fake kubectl to pin that, and checks that every playbook keeps the server dialect (`start` step, unique steps, known `next` targets, no `cmds:`).

### The `ehgraph-ops` worker pool

The stock noetl-worker image is Alpine with busybox `sh` and no kubectl, and the server chooses a pool per execution, not per step. So the five kubectl playbooks run, as whole executions, on a pool named `ehgraph-ops`:

- The caller sets `execution_pool` on `POST /api/execute` (the `run_ops` helper above reads it from `spec.deployment.ops_pool` on the resource, default `ehgraph-ops`). Alternatively the server can route these paths itself with `NOETL_POOL_ROUTES`, for example `automation/agents/ehgraph/lifecycle/deploy=ehgraph-ops,...` (one `prefix=pool` pair per kubectl playbook).
- The pool's workers run an image built from `deploy/ops-worker/Containerfile`: the stock worker (`ghcr.io/noetl/worker:6.19.2`) plus a checksum-pinned `kubectl` (v1.33.13). Build it on the AMD box or the Mac Studio, not in GitHub Actions or Cloud Build.
- The pool itself is defined in noetl/ops, not here. It needs a Deployment with `WORKER_POOL_NAME=ehgraph-ops` and `NOETL_FEED_FILTER_SUBJECT=noetl.commands.ehgraph-ops.>` plus the usual server and command-bus settings, and a ServiceAccount whose Role in the `ehgraph` namespace allows what the playbooks do: `get`/`list`/`watch` on StatefulSets, Services, Pods and ConfigMaps; `create`/`patch`/`update` on StatefulSets and Services (apply, rollout restart, scale); `delete` on StatefulSets, Services and Pods; and `get` on the `ehgraph` Namespace object (cluster-scoped, so a ClusterRole limited with `resourceNames: [ehgraph]`).

### Credentials

Two NoETL bearer credentials are expected by name. Register them in the NoETL credential store; the playbooks never see the token value.

| Name | Used by | What it is |
|---|---|---|
| `ehgraph_admin` | `ops/backup` (`workload.admin_credential`) | An ehgraph token with an operator grant (`namespace = "*"`) on the target instance |
| `ehgraph_contract` | `contract/graph_tools` (`workload.credential`) | An ehgraph token with a read/write grant on `workload.namespace` (default `lab`) |

Override the name per run with the workload field if you keep several.

[Lifecycle end to end on kind](Lifecycle-E2E-Kind) is the runbook for validating all of this on a local cluster.

## Change-log compaction

The change log is the authority, so without compaction it grows for the life of a namespace, and so does replay on open. With compaction on, sealed parts are folded into a full snapshot after each successful backup:

```toml
[store]
compaction = true      # off by default
compact_min_parts = 8  # compact only when at least this many parts can go
```

A prefix of sealed parts is dropped only when every part in it meets all three conditions:

- it is **shipped**: at or below the backup checkpoint's `backed_up_version`. A part that was never backed up is never dropped;
- it is **covered** by a full snapshot written exactly at the new floor version;
- it is **outside the idempotency window**, or records no idempotency key. Its keys are already forgotten (C23), so the key window is unchanged.

Compaction is crash-safe. The steps run in this order:

1. the floor snapshot is made durable;
2. the new manifest, carrying `floor_version` and the pinned `floor_snapshot`, is written;
3. only then are the part files deleted.

A crash before step 2 leaves the old log in force. A crash after it leaves part files that the next open removes rather than re-adopts. The same applies to a restore from a backup prefix, which keeps every part it ever received.

What changes for readers and operators:

- **History:** `graph_at` / `graph.version.info` at a version **below the floor** returns `NOT_FOUND`. The floor itself and everything after it stay readable.
- **Snapshot retention** (`snapshot_keep`) never removes the floor snapshot. It now retires snapshots only after the new manifest is durable.
- **Format:** a compacted manifest is format 2. Older builds refuse it (E9).
- **Metrics** (per namespace): `ehgraph_log_parts`, `ehgraph_log_bytes`, `ehgraph_log_floor_version` and `ehgraph_open_replay_seconds`.

Compaction runs under the backup's ship lock, so it never deletes a part that a ship is still copying.

## Memory

An instance holds three kinds of memory:

| Memory | Budget | On overflow |
|---|---|---|
| Materialized graph, every namespace, always resident | `[budgets] resident_graph_bytes` | A growing write is refused with `MEMORY_BUDGET_EXCEEDED` before it is logged. Writes that don't grow it, and opening, are never refused. |
| Sessions (Arrow batches) | `global_bytes`, `per_session_bytes` | Ended sessions are evicted first, then the open fails with `MEMORY_BUDGET_EXCEEDED` |
| Idempotency keys | `[store] idempotency_max_keys` | The oldest keys are forgotten (C23) |

Defaults:

- **Standalone:** 256 MiB for sessions in total, 64 MiB per session, and an unlimited graph.
- **Embedded:** derived from the host's limit (see the Embedding page). Open refuses budgets that would take more than half the host.

Measured resident sizes come from `ehgraph-store/tests/resident_bytes.rs`, which counts allocations and checks that the estimates stay within 25%. The figures are requested heap; budget about 20% more for allocator overhead.

| Shape | Bytes per element |
|---|---|
| `noetl-cluster`-like: 6 properties including a 2-entry label map; edges carry 1 property | about 1,660 |
| Bare: no properties | about 670 |

So 10^4 cluster elements take about 16 MiB, and 10^6 take about 1.6 GiB. Each non-empty property map costs a whole `BTreeMap` leaf, about 630 B, so nested maps are the expensive part.

Writes plan against the live graph by reference. Earlier builds cloned the whole namespace on every upsert, which doubled peak memory per write.

## Backup and restore

`backup_prefix` picks the target:

| `backup_prefix` | Target |
|---|---|
| `/var/backups/ehgraph/ehgraph-network` | a directory (a mounted volume) |
| `gs://noetl-ehgraph/ehgraph-network` | a Google Cloud Storage prefix |

Both targets follow the same rules:

- **Immutable objects** are put-if-absent. These are sealed parts, snapshots, `instance.json` and schema files. On GCS that is an upload with `ifGenerationMatch=0`, so a retried or racing ship never rewrites one.
- **Per namespace**, the manifest is written after the parts it names, and the head after the manifest.
- **`checkpoint.json` is written last.** A crash mid-ship leaves the previous checkpoint, and every object it names exists.

A GCS target is configured in `[backup]`:

```toml
[backup]
endpoint = "https://storage.googleapis.com"   # override only for an emulator
auth = "metadata"                             # or "env:VAR", or "none"
timeout_s = 60
```

- **`auth = "metadata"`** (the default) uses the GKE metadata server, which is Workload Identity. The pod's Kubernetes service account needs `roles/storage.objectCreator` and `roles/storage.objectViewer` on the bucket. `storage.objects.delete` is not needed: ehgraph never deletes from a backup prefix.
- **Embedded:** inside noetl-server the graph uses the same pod identity that noetl-server's own `gcp_auth` uses, so there is no second credential. A host can also pass its own token source through `ehgraph::OpenOptions::backup_token`.
- **Retries:** transient errors (timeouts, 408, 429, 5xx) are retried 4 times with backoff. A 401 or 403 is reported as `UNAUTHORIZED` and names the missing permissions.

**RPO and RTO.**

- **RPO:** the unshipped tail is bounded by `backup_interval_s + seal_max_age_s`. That is 60 s with the example config, and it is the RPO target.
- **RTO:** the time to list and download the prefix, plus replay on open. The target is 15 minutes for one domain at the planning size of about 10^6 elements. It has not been measured against a real bucket yet (C17).
- **Alerting:** `deploy/alerts/ehgraph-backup.rules.yaml` alerts on lag (more than 5 times the RPO), on repeated failures (`ehgraph_backup_failures_total`), and on an instance that has never shipped (`ehgraph_backup_last_shipped_timestamp_seconds == 0`).

Ship from inside the running process:

- `backup_interval_s` in the config, or
- `POST /v1/admin/backup` with an operator token, or
- the playbook `automation/agents/ehgraph/ops/backup`

Ship from a stopped process:

```bash
ehgraph backup --config /etc/ehgraph/config.toml
```

The second form takes the data-directory lock, so it fails while the server is up. That is the single-writer rule.

Restore is offline, from either target. It reads and format-checks `checkpoint.json` before it writes anything (E9), and it only reads objects under its own prefix. Empty the volume, then:

```bash
ehgraph restore --config /etc/ehgraph/config.toml
```

Then start the server. The playbook `automation/agents/ehgraph/ops/restore` scales the StatefulSet to 0 and back to 1 around that command. A restored instance comes up at the backed-up version. Later writes continue from there. Restoring one instance does not touch another instance's directory or prefix.

## What the lag means

Backup lag is the versions still in an unsealed part, plus anything sealed but not yet copied. Age seal (default 30s) bounds how long a record can sit unsealed. The reported lag is the RPO. There is no numeric RTO in this release. Restore time is the copy plus the rebuild.

## Failure you should see, not infer

- A second process on the same `data_dir` exits with a lock error.
- A crash after the frame is on disk and before acknowledgement comes back as a fully applied batch, or not at all.
- Deleting derived cache files does not change query results after restart.
- An active session is never dropped to free memory. The caller gets `MEMORY_BUDGET_EXCEEDED`.
