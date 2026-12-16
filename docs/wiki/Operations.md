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

Each instance is a `kind: Mcp` catalog resource (`playbooks/automation/agents/ehgraph/resources/`). Its `spec.lifecycle` names one shared playbook per verb. The playbooks are written for the Rust runtime: noetl/server >= 3.166.0 and noetl/worker >= 6.19.2 (noetl-tools shell tool with one `command:` string). The dialect was checked with server 3.166.0 and worker 6.19.2; the latest releases as of 2026-12-07 are server 4.10.0 and worker 7.0.3.

Nothing dispatches by verb. The Python server's `POST /api/mcp/{path}/lifecycle/{verb}` (noetl 2.26) is gone from the Rust server, so you run the playbook yourself with `POST /api/execute` and pass the resource as `workload.mcp_resource`. Register the resources and playbooks once (`POST /api/catalog/register`), then:

```bash
NOETL=http://localhost:8082
R=playbooks/automation/agents/ehgraph/resources
L=automation/agents/ehgraph/lifecycle
run() {  # run <playbook path> <domain> [pool]
  jq -n --arg p "$1" --argjson r "$(yq -o=json "$R/ehgraph-$2.yaml")" --arg pool "${3:-}" \
    '{path: $p, workload: {mcp_resource: $r}} + (if $pool == "" then {} else {execution_pool: $pool} end)' |
  curl -sS -X POST "$NOETL/api/execute" -H 'content-type: application/json' -d @-
}
# status, discover, backup, contract: http / mcp steps, any worker.
run $L/status   network
run $L/discover noetl-cluster
# deploy, undeploy, redeploy, restart: kubectl, on the ehgraph-ops pool.
run $L/deploy network ehgraph-ops      # the pool is spec.deployment.ops_pool of the resource
```

| Verb | Playbook | Tool | Standalone | Embedded |
|---|---|---|---|---|
| `status` | `lifecycle/status` | `http` GET `spec.discovery.initialize_url` | yes | yes |
| `discover` | `lifecycle/discover` | `http` GET `spec.discovery.tools_list_url` | yes | yes |
| `deploy` | `lifecycle/deploy` | `shell` + kubectl: render the image's template, dry run, apply, wait for the rollout | yes | refused (exit 2) |
| `undeploy` | `lifecycle/undeploy` | `shell` + kubectl | yes | refused (exit 2) |
| `redeploy` | `lifecycle/redeploy` | `shell` + kubectl | yes | refused (exit 2) |
| `restart` | `lifecycle/restart` | `shell` + kubectl | yes | refused (exit 2) |
| backup | `ops/backup` | `http` POST `<base>/v1/admin/backup`, bearer credential `ehgraph_admin` | yes | yes |
| restore | `ops/restore` | `shell` + kubectl: scale to 0, one-shot restore Job on the data volume, scale to 1, wait. Needs `workload.confirm: restore-<domain>`. See [Backup and restore](#backup-and-restore) | yes | refused (exit 2) |
| contract | `contract/graph_tools` | `kind: mcp` (`NOETL_TOOL_KIND_MCP=true`), bearer credential `ehgraph_contract` | yes | yes |

### deploy

`deploy` renders the template baked into the `ehgraph-ops` worker image (`/opt/ehgraph/statefulset.yaml`, a copy of `deploy/template/statefulset.yaml`) for the resource's domain with the same `sed` that `scripts/render-deploy.sh` uses, so what it applies is what CI checks against `deploy/instances/ehgraph-<domain>/statefulset.yaml`. The caller does not pass a manifest: a caller-supplied one could carry extra YAML documents or duplicate keys that a text check cannot see. It then checks that a ConfigMap named after the instance exists (see `deploy/config.example.toml`), runs `kubectl apply --dry-run=server -n ehgraph -f -` so an immutable-field change fails before anything is applied, runs the real `kubectl apply`, and waits with `kubectl rollout status --timeout=300s`. It does not create the namespace or the ConfigMap and does not change the manifests. `replicas` stays 1.

### What the guards accept

`deploy`, `undeploy`, `redeploy`, `restart` and `restore` refuse, in their `start` step and again inside the kubectl step, anything that is not exactly a standalone ehgraph instance. The caller sends the whole resource, so nothing in it is trusted for what kubectl touches:

- the domain (`spec.deployment.domain`, else the last path segment) is a lowercase DNS label and is not in `EMBEDDED_DOMAINS` (`noetl-cluster`);
- `spec.deployment.mode` is exactly `standalone` (any other spelling of `embedded`, an empty value, or an unknown one is refused);
- the resource path is `mcp/ehgraph/<domain>`, `metadata.name` is `ehgraph-<domain>`, and the namespace is `ehgraph`;
- no resource at all is refused.

A refusal exits 2 before any kubectl call. `crates/ehgraph/tests/deploy_manifests.rs` runs every shell block under `sh` with a fake kubectl, including forged names, namespaces, domains and modes, and checks that every playbook keeps the server dialect (`start` step, unique steps, known `next` targets, no `cmds:`).

### Failure reporting

The worker turns a failing step into a failed execution only when it runs with `NOETL_EXECUTION_FAIL_ON_STEP_ERROR=true` (default off). The `ehgraph-ops` pool must set it, and so must any pool that runs `status`, `discover`, `backup` or `contract` if you want an HTTP or MCP error to show as FAILED. With the flag off a refused `deploy` still cannot reach kubectl, but the execution ends COMPLETED. Read the step output, not just the status. The `kind: mcp` steps of the contract playbook also set `on_provider_error: fail`, because an MCP `isError` result is otherwise a success.

### Who may call these

The server merges the request over the playbook's defaults and gives a request's `execution_pool` priority over `NOETL_POOL_ROUTES`. So any caller allowed to run these playbook paths can pass any resource, credential name or pool. The guards above limit what kubectl can touch; they do not authenticate the caller. Limit who may execute `automation/agents/ehgraph/**` in the gateway, give the pool a narrow RBAC Role, and do not hand `ehgraph_admin` to callers who should not back up.

### The `ehgraph-ops` worker pool

The stock noetl-worker image is Alpine with busybox `sh` and no kubectl, and the server chooses a pool per execution, not per step. So the four kubectl playbooks run on a pool named `ehgraph-ops`: every user step of those executions runs there. The server's own orchestration still runs on the `system` pool.

- The caller sets `execution_pool` on `POST /api/execute` (the `run` helper above takes it as its third argument; the resource names it in `spec.deployment.ops_pool`). Alternatively the server routes these paths itself with `NOETL_POOL_ROUTES`, one `prefix=pool` pair per kubectl playbook.
- The pool's workers run an image built from `deploy/ops-worker/Containerfile`: the stock worker (`ghcr.io/noetl/worker:6.19.2`), a checksum-pinned `kubectl` (v1.33.13) and the StatefulSet template. Build it from the repository root on the AMD box or the Mac Studio, not in GitHub Actions or Cloud Build, and publish it by digest.
- The pool itself is defined in noetl/ops, not here. It needs a Deployment with `WORKER_POOL_NAME=ehgraph-ops`, `NOETL_FEED_FILTER_SUBJECT=noetl.commands.ehgraph-ops.>`, `NOETL_EXECUTION_FAIL_ON_STEP_ERROR=true` and the usual server and command-bus settings, and a ServiceAccount whose Role in the `ehgraph` namespace allows what the playbooks do and nothing else: `get`/`list`/`watch` on StatefulSets, Services, Pods; `get` on ConfigMaps; `create`/`patch`/`update` on StatefulSets and Services (apply, rollout restart); `delete` on StatefulSets, Services and Pods. For `restore` also: `get` on `statefulsets/scale` and `update`/`patch` on `statefulsets/scale` (kubectl scale), `get`/`create` on PersistentVolumeClaims (never `delete`), `get`/`list`/`watch`/`create`/`delete` on `batch` Jobs, and `get` on `pods/log`. No ClusterRole, no Secrets, no Deployment access.

### Credentials

Two NoETL bearer credentials are expected by name. Register them in the NoETL credential store; the playbooks never see the token value.

| Name | Used by | What it is |
|---|---|---|
| `ehgraph_admin` | `ops/backup` (`workload.admin_credential`) | An ehgraph token with an operator grant (`namespace = "*"`) on the target instance |
| `ehgraph_contract` | `contract/graph_tools` (`workload.credential`) | An ehgraph token with a read/write grant on `workload.namespace` (default `lab`) |

Override the name per run with the workload field if you keep several. Register each as a `bearer` credential, for example `POST /api/credentials` with `{"name": "ehgraph_admin", "type": "bearer", "data": {"token": "<token>"}}`. The playbooks reference it as a keychain alias, `auth: '{{ workload.admin_credential }}'`: worker 6.19.2 resolves only that string form. The struct form `auth: {type: bearer, credential: ...}` reads secrets already in the execution context and fails with "Credential '...' not found in context".

### Template rules found on kind

Checked with server 3.166.0 and worker 6.19.2 (see the runbook):

- The caller passes the resource file as JSON, so its path is `metadata.path`. There is no top-level `path`.
- A shell `env:` value that renders to nothing, a missing field or an empty string, becomes null, and the worker rejects the whole step ("invalid type: null, expected a string") before the script runs. Every `env:` value ends in a non-empty `default(...)`. A missing field arrives as `-`, and the guard treats `-` as missing.
- A bare `'{{ execution_id }}'` renders as a number. Prefix it when the target wants a string.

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
| Head views (one cached query view per namespace, for sessionless reads) | `per_session_bytes` each | Not cached: each sessionless read or Cypher write builds a temporary copy (`ehgraph_head_view_uncached_total`, a warning per namespace at most once a minute) |
| Transaction snapshots the head-view cache does not hold (the namespace's view is over `per_session_bytes`, or the cache has since replaced the base a transaction began on) | `global_bytes`, together with open sessions | `graph.tx.begin` fails with `MEMORY_BUDGET_EXCEEDED` once sessions plus pinned bytes pass `global_bytes`, until open transactions end (`ehgraph_tx_pinned_bytes`) |
| Idempotency keys | `[store] idempotency_max_keys` | The oldest keys are forgotten (C23) |

Defaults:

- **Standalone:** 256 MiB for sessions in total, 64 MiB per session, and an unlimited graph.
- **Embedded:** derived from the host's limit (see the Embedding page). Open refuses budgets that would take more than half the host.

A session's or head view's size counts all the memory it holds: the elements with their strings and properties, the Arrow batches, the id indexes and the CSR (noetl/ehgraph#43). A view took 0.7–1.3x the namespace's `ehgraph_resident_graph_bytes` for the graph shapes measured in `ehgraph-memory/tests/view_bytes.rs`; other shapes may differ, so size `per_session_bytes` from that with some headroom. A namespace whose view does not fit is still served, just without a cached view (see Performance).

> **Upgrade note (noetl/ehgraph#43).** Sessions and the head-view cache now use this corrected, larger estimate. Earlier builds counted only the Arrow batches, ids and CSR, about 15x less, so the default 64 MiB `per_session_bytes` (and 256 MiB `global_bytes`) now fit graphs about 15x smaller than before: a session on a graph that used to open may now fail with `MEMORY_BUDGET_EXCEEDED`, its head view may stop being cached (watch `ehgraph_head_view_uncached_total`), and a `graph.tx.begin` on such a namespace is charged against `global_bytes`. The real memory use did not change; raise the budgets to keep the old behavior where the host has room.

> **Upgrade note (noetl/ehgraph#43): `graph.snapshot.info` `bytes`.** `bytes` is now the estimated resident size of the graph at that version, the same measure as `ehgraph_resident_graph_bytes` and the `resident_graph_bytes` budget. It used to be the in-memory size of Arrow batches built for the call, so values differ from earlier builds; the on-disk size of a snapshot is still its `snapshot.bytes`. At head the call no longer copies the graph: it reads counters the store keeps, in O(1) in graph size (the snapshot list is scanned). Before, each call briefly held more than twice the graph in copies, and the allocator often kept that memory as RSS afterwards. An older version is still rebuilt from snapshots and the log, then dropped.

Transaction snapshots are counted from the open transactions at each BEGIN, not by a running total. A snapshot is a flat base plus a small delta of the commits after it, and the two are counted apart: every distinct base an open transaction pins counts once (transactions sharing one snapshot do not add up), except the base the head-view cache holds for that namespace, which the cache already accounts for; and every distinct delta counts once, added up, except the cached view's own (the cache copies the delta at each commit, so transactions that began at different versions of one cached base each pin their own delta). A transaction that began on the cached view is counted from the moment a compaction, a rebuild or an eviction replaces that base. A BEGIN fails once sessions plus pinned bytes pass `global_bytes`, even one on the cached view that adds nothing today (a later replacement would turn it into one more pinned base), and also when its own snapshot would push the sum past `global_bytes`. The error names what fills the budget (sessions, and the bases and deltas open transactions pin); it mentions `per_session_bytes` only when the new snapshot is itself an uncached copy. The fresh empty graph of a namespace that does not exist yet is never refused. `ehgraph_tx_pinned_bytes` (a gauge, computed at scrape time) reports the total.

### Known limits

The memory bounds above are not exact in these cases:

- **Sync-rebuild eviction uses a low prediction.** Before a synchronous head-view rebuild, the cached view is evicted only when it and the new view's predicted size would not fit `per_session_bytes` together. That prediction is deliberately low (about 0.7–0.95x of the built view) and is taken before the build, so the built view, or a write that lands in between, can leave cached plus new slightly over the budget while the build runs.
- **An in-flight compaction is sized when it is scheduled.** The check that the cached view, a parked view and the compaction's output fit `per_session_bytes` together runs once, when the job is queued. It is not re-checked as the cached view's delta grows while the job runs. The result is still checked exactly when it is offered to the cache, and discarded if it does not fit.
- **One namespace can overshoot `global_bytes` by about one displaced view.** BEGINs admitted while the sum was under `global_bytes` share the cached view for free; when the cache then replaces that view, its old base becomes pinned memory at once, before any BEGIN is checked. From then on BEGINs fail until transactions end, so the overshoot is about one displaced view per namespace, plus the deltas of the live snapshots.
- **Sessions do not consult pinned transaction bytes.** BEGIN counts open sessions, but opening a session does not count transaction snapshots, so sessions plus transaction snapshots can together reach about 2x `global_bytes`.
- **A committing transaction leaves the count first.** A transaction is removed from the registry when its commit starts, so for the duration of that commit (while it waits for the transaction or store lock) its snapshot is not counted by BEGIN's admission check or by the 256-open limit.
- **Closed or expired sessions in their grace period count as resident.** BEGIN's check includes them although opening a session would evict them, so a BEGIN can be refused for a short time while that memory is about to be reclaimed.

Measured resident sizes come from `ehgraph-store/tests/resident_bytes.rs`, which counts allocations and checks that the estimates stay within 25%. The figures are requested heap; budget about 20% more for allocator overhead.

| Shape | Bytes per element |
|---|---|
| `noetl-cluster`-like: 6 properties including a 2-entry label map; edges carry 1 property | about 1,660 |
| Bare: no properties | about 670 |

So 10^4 cluster elements take about 16 MiB, and 10^6 take about 1.6 GiB. Each non-empty property map costs a whole `BTreeMap` leaf, about 630 B, so nested maps are the expensive part.

Writes plan against the live graph by reference. Earlier builds cloned the whole namespace on every upsert, which doubled peak memory per write.

## Backup and restore

`backup_prefix` picks the target. The standalone template (`deploy/template/config.toml`, rendered into `deploy/instances/ehgraph-<domain>/config.toml`) defaults to a GCS prefix. The bucket name `noetl-ehgraph` is the conventional default; **the owner creates the bucket** (or changes the prefix). This repository does not create buckets, service accounts, or secrets.

| `backup_prefix` | Target |
|---|---|
| `gs://noetl-ehgraph/ehgraph/ehgraph-network` | a Google Cloud Storage prefix (the standalone default) |
| `/var/lib/ehgraph/backups` | a directory on the data volume (local fallback; the container user can write it) |

`/var/backups/ehgraph/...` is not mounted in the pod and is not writable by the container user; it is no longer the default.

Both targets follow the same rules:

- **Immutable objects** are put-if-absent. These are sealed parts, snapshots, `instance.json` and schema files. On GCS that is an upload with `ifGenerationMatch=0`, so a retried or racing ship never rewrites one.
- **Per namespace**, the manifest is written after the parts it names, and the head after the manifest.
- **`checkpoint.json` is written last.** A crash mid-ship leaves the previous checkpoint, and every object it names exists.

A GCS target is configured in `[backup]`:

```toml
[backup]
endpoint = "https://storage.googleapis.com"   # override only for an emulator
auth = "adc"                                  # or "metadata", "env:VAR", "file:PATH", "none"
timeout_s = 60
```

- **`auth = "adc"`** (the default) is the mode that works on both kind and GKE. If the file at `GOOGLE_APPLICATION_CREDENTIALS` (or, if that env is unset, `/var/run/secrets/ehgraph-gcs/key.json`) exists, ehgraph mints a token from that Google service-account key. Otherwise it uses the GKE metadata server (Workload Identity).
- **The Kubernetes secret is referenced, not created.** The StatefulSet and the restore Job mount an *optional* secret named `ehgraph-gcs` in namespace `ehgraph`, key `key.json`, at that path, and set `GOOGLE_APPLICATION_CREDENTIALS`. If the secret is absent the volume is empty and `adc` falls through to Workload Identity. This repository does not create the secret or the key.
- **`auth = "metadata"`** uses only the GKE metadata server (Workload Identity). The pod's Kubernetes service account needs `roles/storage.objectCreator` and `roles/storage.objectViewer` on the bucket. `storage.objects.delete` is not needed: ehgraph never deletes from a backup prefix.
- **`auth = "file:PATH"`** uses only the key file, with no metadata fallback. A service-account private key is a long-lived credential; prefer Workload Identity on GKE and keep the key for kind or other clusters that have no metadata server.
- **`auth = "env:VAR"`** reads a bearer token from an environment variable on every request. Access tokens expire in about an hour, so this is a poor fit for a long-running server. The restore Job does not copy an arbitrary `env:VAR` into its pod; use `adc` or `metadata` for restore.
- **Owner-provisioned IAM, one of:**
  1. **GKE Workload Identity** (preferred in GKE): bind the pod's Kubernetes service account (the StatefulSet uses `default` unless you set one) to a Google service account that has `roles/storage.objectCreator` and `roles/storage.objectViewer` on the bucket, and do not create `ehgraph-gcs`.
  2. **Service-account key** (kind, or GKE without Workload Identity): create a Google service account with those two roles, put its JSON key in a secret `kubectl -n ehgraph create secret generic ehgraph-gcs --from-file=key.json=...` (do not commit the key), and leave `auth = "adc"`.
- **Embedded:** inside noetl-server the graph uses the same pod identity that noetl-server's own `gcp_auth` uses when no key file is present, so there is no second credential. A host can also pass its own token source through `ehgraph::OpenOptions::backup_token`.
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

Then start the server. A restored instance comes up at the backed-up version.

### Restore playbook

`automation/agents/ehgraph/ops/restore` restores a standalone instance onto an **empty** volume. It never deletes data. Embedded domains and `noetl-cluster` are refused like any other mutating verb; an embedded graph restores with its host.

1. The operator decides the old volume is lost: `kubectl scale statefulset ehgraph-<domain> -n ehgraph --replicas=0`, then `kubectl delete pvc data-ehgraph-<domain>-0 -n ehgraph`. This is a manual step on purpose: it destroys the instance's local data, which is then recoverable only from the backup prefix. The playbook has no `delete pvc` permission.
2. Run the playbook with `workload.confirm: restore-<domain>` next to `mcp_resource` (without it the step refuses with exit 2 before any kubectl call).
3. It reads the StatefulSet's image, service account and claim size, scales the StatefulSet to 0 and waits for the pod to go, creates the empty claim `data-ehgraph-<domain>-0` if it is missing, and runs the Job from `deploy/template/restore-job.yaml` (carried in the `ehgraph-ops` worker image). The Job uses the pod's image, service account (so a Workload Identity backup target is reachable), config, the same optional `ehgraph-gcs` secret, and volume, and runs `ehgraph restore --config /etc/ehgraph/config.toml`. The prefix and `[backup]` auth come from the instance ConfigMap, not from the playbook.
4. On success it prints the Job log, deletes the Job, scales to 1 and waits for the rollout. Later writes continue from the restored version.
5. On failure it prints the Job log, deletes the Job (its pod would otherwise keep the claim mounted, and `kubectl delete pvc` would wait forever on `pvc-protection`), and exits 1, leaving the StatefulSet at 0. If the volume still held data, the Job failed with "not empty" and the data is untouched; go back to step 1 or scale to 1. If the Job is still running after 15 minutes the playbook gives up waiting and leaves it running.

`ehgraph restore` treats a directory holding only the `lost+found` that a freshly formatted ext4 volume carries as empty; anything else, including a file named `lost+found`, is content and is refused. The Job reaches the same backup target as the StatefulSet: `auth = "adc"` (optional `ehgraph-gcs` secret or Workload Identity), `"metadata"`, `"file:PATH"` (if the path is in the image/volume), or `"none"`. An `env:VAR` token is still not copied into the Job. The restore RTO has not been measured.

## What the lag means

Backup lag is the versions still in an unsealed part, plus anything sealed but not yet copied. Age seal (default 30s) bounds how long a record can sit unsealed. The reported lag is the RPO. There is no numeric RTO in this release. Restore time is the copy plus the rebuild.

## Failure you should see, not infer

- A second process on the same `data_dir` exits with a lock error.
- A crash after the frame is on disk and before acknowledgement comes back as a fully applied batch, or not at all.
- Deleting derived cache files does not change query results after restart.
- An active session is never dropped to free memory. The caller gets `MEMORY_BUDGET_EXCEEDED`.
