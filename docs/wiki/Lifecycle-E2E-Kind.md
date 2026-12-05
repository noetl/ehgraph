# Lifecycle end to end on kind

Runbook for the first real run of the ported lifecycle playbooks (noetl/ehgraph#9, C25, T016). It has not been run yet. Use a throwaway local kind cluster on the AMD box (`kadyapam-MS-A2`, linux/amd64, rootless Podman). Never point it at GKE or any shared cluster.

## 0. What you need

- noetl/server >= 3.166.0 and noetl/worker >= 6.19.2 images, plus an `ehgraph` image, built on the AMD box (not in GitHub Actions or Cloud Build).
- A local kind cluster with the NoETL stack. Follow noetl/docs `docs/operations/mcp/end-to-end-local-kind.md` steps 1 to 6 (its step 7 uses the removed dispatcher; skip it).
- `jq` and mikefarah `yq` on the machine you run `curl` from.
- `kubectl config current-context` is `kind-<your cluster>`. Stop if it is anything else.

## 1. Server flags

- `NOETL_TOOL_KIND_MCP=true` on noetl-server, only for the contract playbook. The lifecycle and ops playbooks do not need it.
- noetl-server must embed `noetl-cluster` (`NOETL_EHGRAPH_CONFIG`) for the embedded checks in step 4.

## 2. The `ehgraph-ops` worker pool

deploy, undeploy, redeploy, restart and restore run kubectl, so they run on the `ehgraph-ops` pool, whole executions at a time (the server picks a pool per execution, not per step; see Operations).

1. Build the worker image on the AMD box: `podman build -f deploy/ops-worker/Containerfile -t localhost/ehgraph-ops-worker:6.19.2 deploy/ops-worker`, then `kind load image-archive` it into the throwaway cluster.
2. Run a worker Deployment from it in the kind cluster: copy the existing worker pool manifest from noetl/ops (`ci/manifests/dev/`) and set `WORKER_POOL_NAME=ehgraph-ops` and `NOETL_FEED_FILTER_SUBJECT=noetl.commands.ehgraph-ops.>`. Give its ServiceAccount the Role from Operations (namespace `ehgraph` only).
3. If the real pool definition is not in noetl/ops yet, keep these manifests out of the repo and note exactly what you used on #9.

Confirm the pool is live before step 4: a `deploy` execution that sits in `PENDING` and never starts means no worker is consuming `noetl.commands.ehgraph-ops.>`.

## 3. Register

```bash
NOETL=http://localhost:8082
for f in playbooks/automation/agents/ehgraph/{resources,lifecycle,ops,contract}/*.yaml; do
  jq -n --rawfile c "$f" '{content: $c}' |
  curl -fsS -X POST "$NOETL/api/catalog/register" -H 'content-type: application/json' -d @- \
    | jq -c '{path, version, kind}'
done
```

Every file must register. A 400 here is a dialect bug: fix the playbook and add a check to `crates/ehgraph/tests/deploy_manifests.rs`.

## 4. Run every verb

```bash
run() {  # run <playbook path> <resource file>; prints the execution id
  jq -n --arg p "$1" --argjson r "$(yq -o=json "$2")" \
    '{path: $p, workload: {mcp_resource: $r}}' |
  curl -fsS -X POST "$NOETL/api/execute" -H 'content-type: application/json' -d @- | jq -r .execution_id
}
R=playbooks/automation/agents/ehgraph/resources
L=automation/agents/ehgraph/lifecycle
run_ops() {  # run_ops <playbook path> <domain>: whole execution on the ehgraph-ops pool
  jq -n --arg p "$1" --argjson r "$(yq -o=json "$R/ehgraph-$2.yaml")" \
       --rawfile m "deploy/instances/ehgraph-$2/statefulset.yaml" \
    '{path: $p, execution_pool: ($r.spec.deployment.ops_pool // "ehgraph-ops"),
      workload: {mcp_resource: $r, manifest: $m}}' |
  curl -fsS -X POST "$NOETL/api/execute" -H 'content-type: application/json' -d @- | jq -r .execution_id
}
```

Rows 8 and 9 use plain `run` on purpose: the refusal happens in the `start` step, so it must not depend on the kubectl pool.

Watch each execution until it is terminal (`noetl status <id> --json`, or the GUI) and record the result.

| # | Run | Expect |
|---|---|---|
| 1 | `run_ops $L/deploy network` (create the `ehgraph` namespace and a ConfigMap `ehgraph-network` from `deploy/config.example.toml` first) | COMPLETED. `kubectl apply` of `deploy/instances/ehgraph-network/statefulset.yaml`, then `rollout status` finishes with pod `ehgraph-network-0` ready |
| 2 | `run $L/status $R/ehgraph-network.yaml` | COMPLETED, `/healthz` body with `state: serving` |
| 3 | `run $L/discover $R/ehgraph-network.yaml` | COMPLETED, tool list |
| 4 | `run_ops $L/restart network` | COMPLETED, pod `ehgraph-network-0` recreated, data intact |
| 5 | `run_ops $L/redeploy network` | COMPLETED, rollout finished |
| 6 | `run $L/status $R/ehgraph-noetl-cluster.yaml` | COMPLETED (embedded mount) |
| 7 | `run $L/discover $R/ehgraph-noetl-cluster.yaml` | COMPLETED |
| 8 | `run` of `$L/{deploy,undeploy,redeploy,restart}` and `ops/restore` with `$R/ehgraph-noetl-cluster.yaml` | FAILED at step `start`, stderr `refusing ...`, no kubectl call, nothing changes in the `noetl` namespace |
| 9 | same five with the network resource edited to `spec.deployment.domain: noetl-cluster` and no `mode` | FAILED at `start` |
| 10 | `run automation/agents/ehgraph/ops/backup $R/ehgraph-network.yaml` (credential `ehgraph_admin` registered as a bearer token with an operator grant) | COMPLETED, `graph.backup.status` lag 0 |
| 11 | `run_ops automation/agents/ehgraph/ops/restore network` | COMPLETED; see the restore steps in [Operations](Operations) |
| 12 | `run automation/agents/ehgraph/contract/graph_tools $R/ehgraph-network.yaml` (credential `ehgraph_contract`, grant on `lab`) | COMPLETED, three `tools/call` results with `ok: true` |
| 13 | `run_ops $L/undeploy network` | COMPLETED, StatefulSet and Service gone, PVC kept |
| 14 | `run_ops $L/deploy network` with an empty or edited `manifest` (wrong name, `replicas: 2`) | FAILED at `deploy`, `refusing deploy`, nothing applied |

## 5. Record

Post the results table on noetl/ehgraph#9 (server, worker and ehgraph image digests, kind node image, worker pool). Then close C25 in `specs/001-ehgraph-mvp/research.md` and tick T016 in `tasks.md` if step 12 passed. Delete the kind cluster when done.
