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

## 2. A worker that can run the shell verbs

The stock worker image has busybox `sh`, no `kubectl`. For deploy, undeploy, redeploy, restart and restore, run a worker whose image adds `kubectl`, with a ServiceAccount that may manage StatefulSets, Services and Pods in the `ehgraph` namespace only. Record which pool you used; this is an open question in #9.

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
```

Watch each execution until it is terminal (`noetl status <id> --json`, or the GUI) and record the result.

| # | Run | Expect |
|---|---|---|
| 1 | `run $L/deploy $R/ehgraph-network.yaml` | COMPLETED. Today it only prints and checks for the StatefulSet; apply `deploy/instances/ehgraph-network/` by hand first |
| 2 | `run $L/status $R/ehgraph-network.yaml` | COMPLETED, `/healthz` body with `state: serving` |
| 3 | `run $L/discover $R/ehgraph-network.yaml` | COMPLETED, tool list |
| 4 | `run $L/restart $R/ehgraph-network.yaml` | COMPLETED, pod `ehgraph-network-0` recreated, data intact |
| 5 | `run $L/redeploy $R/ehgraph-network.yaml` | COMPLETED, rollout finished |
| 6 | `run $L/status $R/ehgraph-noetl-cluster.yaml` | COMPLETED (embedded mount) |
| 7 | `run $L/discover $R/ehgraph-noetl-cluster.yaml` | COMPLETED |
| 8 | `run $L/{deploy,undeploy,redeploy,restart} $R/ehgraph-noetl-cluster.yaml` | FAILED at step `start`, stderr `refusing ...`, no kubectl call, nothing changes in the `noetl` namespace |
| 9 | same four with the network resource edited to `spec.deployment.domain: noetl-cluster` and no `mode` | FAILED at `start` |
| 10 | `run automation/agents/ehgraph/ops/backup $R/ehgraph-network.yaml` (credential `ehgraph_admin` registered as a bearer token with an operator grant) | COMPLETED, `graph.backup.status` lag 0 |
| 11 | `run automation/agents/ehgraph/ops/restore $R/ehgraph-network.yaml` | COMPLETED; see the restore steps in [Operations](Operations) |
| 12 | `run automation/agents/ehgraph/contract/graph_tools $R/ehgraph-network.yaml` (credential `ehgraph_contract`, grant on `lab`) | COMPLETED, three `tools/call` results with `ok: true` |
| 13 | `run $L/undeploy $R/ehgraph-network.yaml` | COMPLETED, StatefulSet and Service gone, PVC kept |

## 5. Record

Post the results table on noetl/ehgraph#9 (server, worker and ehgraph image digests, kind node image, worker pool). Then close C25 in `specs/001-ehgraph-mvp/research.md` and tick T016 in `tasks.md` if step 12 passed. Delete the kind cluster when done.
