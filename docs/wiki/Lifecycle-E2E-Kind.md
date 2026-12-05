# Lifecycle end to end on kind

Runbook for the first real run of the ported lifecycle playbooks (noetl/ehgraph#9, C25, T016). It has not been run yet. Run it on a throwaway local kind cluster, never on GKE or any shared or production cluster.

On the AMD box (`kadyapam-MS-A2`, linux/amd64, rootless Podman) you may build the image in your own checkout. Do not create, recreate, load into or delete the box's existing kind cluster without the owner's OK. Create a separate cluster with its own name for this run, and delete only that one when you are done.

## 0. What you need

- noetl/server >= 3.166.0 and noetl/worker >= 6.19.2 images, plus an `ehgraph` image, built on the AMD box (not in GitHub Actions or Cloud Build).
- A local kind cluster with the NoETL stack. Follow noetl/docs `docs/operations/mcp/end-to-end-local-kind.md` steps 1 to 6 (its step 7 uses the removed dispatcher; skip it).
- `jq` and mikefarah `yq` on the machine you run `curl` from.
- `kubectl config current-context` is `kind-<your cluster>`. Stop if it is anything else.
- A backup prefix with at least one shipped checkpoint for the instance (step 10), the `ehgraph` namespace and a ConfigMap `ehgraph-network` built from `deploy/config.example.toml` (`deploy` does not create them).

## 1. Server and worker settings

- `NOETL_TOOL_KIND_MCP=true` on noetl-server, only for the contract playbook.
- `NOETL_EXECUTION_FAIL_ON_STEP_ERROR=true` on every worker pool that runs these playbooks. Without it a refused or failing step still ends COMPLETED (see Operations, Failure reporting), and the expectations below for FAILED will not hold.
- noetl-server must embed `noetl-cluster` (`NOETL_EHGRAPH_CONFIG`) for the embedded checks.

## 2. The `ehgraph-ops` worker pool

deploy, undeploy, redeploy and restart run kubectl, so they run on the `ehgraph-ops` pool (the server picks a pool per execution, not per step; see Operations).

1. Build the worker image from the repository root: `podman build -f deploy/ops-worker/Containerfile -t localhost/ehgraph-ops-worker:6.19.2-kubectl-v1.33.13 .`, then load it into the throwaway cluster.
2. Run a worker Deployment from it: copy a worker pool manifest from noetl/ops (`ci/manifests/dev/`) and set `WORKER_POOL_NAME=ehgraph-ops`, `NOETL_FEED_FILTER_SUBJECT=noetl.commands.ehgraph-ops.>` and `NOETL_EXECUTION_FAIL_ON_STEP_ERROR=true`. Give its ServiceAccount the Role from Operations (namespace `ehgraph` only; it includes the restore permissions).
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
R=playbooks/automation/agents/ehgraph/resources
L=automation/agents/ehgraph/lifecycle
run() {  # run <playbook path> <domain> [pool]; prints the execution id
  jq -n --arg p "$1" --argjson r "$(yq -o=json "$R/ehgraph-$2.yaml")" --arg pool "${3:-}" \
    '{path: $p, workload: {mcp_resource: $r}} + (if $pool == "" then {} else {execution_pool: $pool} end)' |
  curl -fsS -X POST "$NOETL/api/execute" -H 'content-type: application/json' -d @- | jq -r .execution_id
}
```

Watch each execution until it is terminal (`noetl status <id> --json`, or the GUI) and record the result and the step output.

| # | Run | Expect |
|---|---|---|
| 1 | `run $L/deploy network ehgraph-ops` | COMPLETED. `kubectl apply --dry-run=server`, `kubectl apply` of the image's rendered template, then `rollout status` finishes with pod `ehgraph-network-0` ready. The result matches `deploy/instances/ehgraph-network/statefulset.yaml` |
| 2 | `run $L/status network` | COMPLETED, `/healthz` body with `state: serving` |
| 3 | `run $L/discover network` | COMPLETED, tool list |
| 4 | `run $L/restart network ehgraph-ops` | COMPLETED, pod `ehgraph-network-0` recreated and Ready, data intact |
| 5 | `run $L/redeploy network ehgraph-ops` | COMPLETED, rollout finished |
| 6 | `run $L/status noetl-cluster` | COMPLETED (embedded mount) |
| 7 | `run $L/discover noetl-cluster` | COMPLETED |
| 8 | `run` of `$L/{deploy,undeploy,redeploy,restart}` and `automation/agents/ehgraph/ops/restore` with `noetl-cluster` and no pool | FAILED at step `start` (COMPLETED if the flag is off, but stderr says `refusing ...`), no kubectl call, nothing changes in the `noetl` namespace |
| 9 | the same five with a hand-edited network resource: `spec.deployment.domain: noetl-cluster`, or `mode: Embedded`, or `metadata.name: noetl`, or `namespace: noetl` | the same refusal |
| 10 | `run automation/agents/ehgraph/ops/backup network` (credential `ehgraph_admin` registered as a bearer token with an operator grant) | COMPLETED, `graph.backup.status` lag 0 |
| 11 | with the claim of a throwaway instance deleted (scale to 0, `kubectl delete pvc data-ehgraph-network-0 -n ehgraph`): `run automation/agents/ehgraph/ops/restore network ehgraph-ops` with `workload.confirm: restore-network` added | COMPLETED. An empty claim is created, the restore Job completes, the pod comes back at the backed-up `graph_version`. Without `confirm`: FAILED exit 2, nothing scaled. With the claim still holding data: the Job FAILS with "not empty", the StatefulSet stays at 0 and the data is intact |
| 12 | `run automation/agents/ehgraph/contract/graph_tools network` (credential `ehgraph_contract`, grant on `lab`) | COMPLETED, three `tools/call` results with `ok: true`; a wrong token must FAIL the step |
| 13 | `run $L/undeploy network ehgraph-ops` | COMPLETED, StatefulSet and Service gone, PVC kept |

## 5. Record

Post the results table on noetl/ehgraph#9 (server, worker and ehgraph image digests, kind node image, worker pool, flag state). Then close C25 in `specs/001-ehgraph-mvp/research.md` and tick T016 in `tasks.md` if step 12 passed. Delete the cluster you created for this run, and only that one.
