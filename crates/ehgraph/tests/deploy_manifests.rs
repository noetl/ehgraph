//! Deploy manifests and catalog resources agree with the embedded/standalone split
//! (decisions E2/E4, noetl/ehgraph#10).
//!
//! The failure this guards: `noetl-cluster` is embedded in noetl-server, but a
//! standalone StatefulSet for it stayed in the repo, and its `kind: Mcp` resource still
//! pointed at that standalone Service with a `deploy` verb. Applying either would open
//! a second primary for the domain on its own volume. The data-dir lock is per volume
//! and the embedded domain claim is per process, so nothing would refuse it.
//!
//! The resources under `playbooks/automation/agents/ehgraph/resources/` are the source
//! of truth: a resource with `spec.deployment.mode: embedded` is an embedded domain.
//! Everything else here is checked against them.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

/// noetl-server's in-cluster Service (the gateway and workers use the same URL).
const HOST_BASE: &str = "http://noetl.noetl.svc.cluster.local:8082";
const MUTATING_VERBS: [&str; 4] = ["deploy", "undeploy", "redeploy", "restart"];
const READ_VERBS: [&str; 2] = ["status", "discover"];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

fn read(rel: &str) -> String {
    fs::read_to_string(root().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

/// The value of the first `key: value` line, ignoring indentation. The resources are
/// flat and hand-written, and no key used here repeats within one file.
fn field<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let prefix = format!("{key}:");
    text.lines().find_map(|line| {
        let rest = line.trim_start().strip_prefix(&prefix)?;
        let value = rest.trim();
        (!value.is_empty()).then_some(value)
    })
}

fn has_key(text: &str, key: &str) -> bool {
    let prefix = format!("{key}:");
    text.lines().any(|l| l.trim_start().starts_with(&prefix))
}

struct Resource {
    file: String,
    domain: String,
    text: String,
}

impl Resource {
    fn embedded(&self) -> bool {
        field(&self.text, "mode") == Some("embedded")
    }
    fn get(&self, key: &str) -> &str {
        field(&self.text, key).unwrap_or_else(|| panic!("{} has no `{key}`", self.file))
    }
}

fn resources() -> Vec<Resource> {
    let dir = root().join("playbooks/automation/agents/ehgraph/resources");
    let mut out: Vec<Resource> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "yaml"))
        .map(|p| {
            let text = fs::read_to_string(&p).unwrap();
            let file = p.file_name().unwrap().to_string_lossy().into_owned();
            let path = field(&text, "path").unwrap_or_else(|| panic!("{file}: no path"));
            let domain = path.rsplit('/').next().unwrap().to_string();
            Resource { file, domain, text }
        })
        .collect();
    out.sort_by(|a, b| a.domain.cmp(&b.domain));
    assert!(
        out.len() >= 2,
        "expected the network and noetl-cluster resources"
    );
    out
}

fn embedded_domains() -> BTreeSet<String> {
    resources()
        .into_iter()
        .filter(Resource::embedded)
        .map(|r| r.domain)
        .collect()
}

/// `EMBEDDED_DOMAINS="a b"` as written in a script or playbook.
fn declared_embedded(text: &str, file: &str) -> BTreeSet<String> {
    let line = text
        .lines()
        .find_map(|l| l.trim_start().strip_prefix("EMBEDDED_DOMAINS="))
        .unwrap_or_else(|| panic!("{file} has no EMBEDDED_DOMAINS guard"));
    line.trim_matches('"')
        .split_whitespace()
        .map(str::to_string)
        .collect()
}

fn instance_manifest(domain: &str) -> PathBuf {
    root().join(format!(
        "deploy/instances/ehgraph-{domain}/statefulset.yaml"
    ))
}

#[test]
fn resources_are_consistent_with_their_names() {
    for r in resources() {
        assert_eq!(r.get("name"), format!("ehgraph-{}", r.domain), "{}", r.file);
        assert_eq!(r.get("domain"), r.domain, "{}", r.file);
        assert_eq!(r.file, format!("ehgraph-{}.yaml", r.domain));
    }
    assert!(
        embedded_domains().contains("noetl-cluster"),
        "E4: noetl-cluster is embedded in noetl-server"
    );
    assert!(
        !embedded_domains().contains("network"),
        "E4: network stays standalone"
    );
}

#[test]
fn an_embedded_domain_points_at_its_host_mount_and_cannot_be_deployed() {
    assert!(
        !embedded_domains().is_empty(),
        "no embedded resource to check"
    );
    for r in resources().into_iter().filter(Resource::embedded) {
        let d = &r.domain;
        let mount = format!("/ehgraph/{d}");
        let base = format!("{HOST_BASE}{mount}");
        assert_eq!(r.get("host"), "noetl-server", "{}", r.file);
        assert_eq!(r.get("mount"), mount, "{}", r.file);
        assert_eq!(r.get("url"), format!("{base}/mcp"), "{}", r.file);
        assert_eq!(r.get("initialize_url"), format!("{base}/healthz"));
        assert_eq!(r.get("tools_list_url"), format!("{base}/mcp/tools"));
        assert!(
            !r.text.contains(".ehgraph.svc"),
            "{} still names a standalone ehgraph Service",
            r.file
        );
        for verb in MUTATING_VERBS {
            assert!(
                !has_key(&r.text, verb),
                "{} has a `{verb}` verb; an embedded graph is rolled with its host",
                r.file
            );
        }
        for verb in READ_VERBS {
            assert!(has_key(&r.text, verb), "{} lost `{verb}`", r.file);
        }
        for key in [
            "release_name",
            "storage",
            "service_port",
            "namespace",
            "ops_pool",
        ] {
            assert!(!has_key(&r.text, key), "{} has standalone `{key}`", r.file);
        }
    }
}

#[test]
fn no_standalone_manifest_exists_for_an_embedded_domain() {
    assert!(
        !embedded_domains().is_empty(),
        "no embedded resource to check"
    );
    for d in embedded_domains() {
        let dir = root().join(format!("deploy/instances/ehgraph-{d}"));
        let yaml: Vec<_> = fs::read_dir(&dir)
            .map(|it| {
                it.map(|e| e.unwrap().path())
                    .filter(|p| p.extension().is_some_and(|x| x == "yaml" || x == "yml"))
                    .collect()
            })
            .unwrap_or_default();
        assert!(
            yaml.is_empty(),
            "{d} is embedded but has Kubernetes manifests {yaml:?}: a second primary"
        );
    }
}

#[test]
fn every_standalone_domain_has_its_rendered_single_replica_manifest() {
    let standalone: Vec<_> = resources().into_iter().filter(|r| !r.embedded()).collect();
    assert!(!standalone.is_empty());
    for r in &standalone {
        let d = &r.domain;
        assert_eq!(
            r.get("url"),
            format!("http://ehgraph-{d}.ehgraph.svc.cluster.local:8080/mcp"),
            "{}",
            r.file
        );
        for verb in MUTATING_VERBS.iter().chain(&READ_VERBS) {
            assert!(has_key(&r.text, verb), "{} lost `{verb}`", r.file);
        }
        let committed = fs::read_to_string(instance_manifest(d))
            .unwrap_or_else(|e| panic!("standalone {d} has no manifest: {e}"));
        assert!(
            committed.contains("  replicas: 1\n"),
            "{d}: replicas must be 1"
        );

        // The committed copy is exactly what the render script produces now.
        let out = tempfile::tempdir().unwrap();
        let status = render(d, out.path());
        assert!(status.success(), "render {d} failed");
        let rendered = fs::read_to_string(out.path().join("statefulset.yaml")).unwrap();
        assert_eq!(
            rendered, committed,
            "deploy/instances/ehgraph-{d} drifted from the template; rerun scripts/render-deploy.sh {d}"
        );
    }

    // And nothing under deploy/instances is unaccounted for.
    let known: BTreeSet<_> = standalone
        .iter()
        .map(|r| format!("ehgraph-{}", r.domain))
        .collect();
    for entry in fs::read_dir(root().join("deploy/instances")).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if path.join("statefulset.yaml").exists() {
            assert!(
                known.contains(&name),
                "{name} has a StatefulSet but no standalone catalog resource"
            );
        }
    }
}

fn render(domain: &str, out: &Path) -> std::process::ExitStatus {
    Command::new("bash")
        .arg(root().join("scripts/render-deploy.sh"))
        .arg(domain)
        .arg(out)
        .current_dir(root())
        .output()
        .unwrap()
        .status
}

#[test]
fn the_render_script_refuses_an_embedded_domain_and_writes_nothing() {
    let declared = declared_embedded(&read("scripts/render-deploy.sh"), "render-deploy.sh");
    assert_eq!(
        declared,
        embedded_domains(),
        "render-deploy.sh EMBEDDED_DOMAINS"
    );
    for d in embedded_domains() {
        let out = tempfile::tempdir().unwrap();
        let target = out.path().join("rendered");
        let status = render(&d, &target);
        assert_eq!(status.code(), Some(2), "render {d} must refuse");
        assert!(!target.exists(), "a refused render must not write");
    }
}

/// One `kind: shell` tool from a playbook in the server dialect: its `env:` map (values
/// are template expressions) and its `command: |` script.
struct ShellBlock {
    step: String,
    env: Vec<(String, String)>,
    script: String,
}

/// Every `kind: shell` tool in a playbook, in step order. The playbooks are hand-written
/// with a fixed layout (steps at two spaces, tool fields at six, env and script lines at
/// eight), which `playbooks_use_the_server_dialect` also pins.
fn shell_blocks(text: &str) -> Vec<ShellBlock> {
    let lines: Vec<&str> = text.lines().collect();
    let mut out = Vec::new();
    let mut step = String::new();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        if let Some(name) = line.strip_prefix("  - step: ") {
            step = name.trim().to_string();
        }
        if line == "      kind: shell" {
            let mut env = Vec::new();
            let mut script = Vec::new();
            i += 1;
            while i < lines.len() && lines[i].starts_with("      ") {
                let l = lines[i];
                if l == "      env:" {
                    i += 1;
                    while i < lines.len() && lines[i].starts_with("        ") {
                        let (k, v) = lines[i].trim().split_once(": ").unwrap();
                        env.push((k.to_string(), v.trim_matches('\'').to_string()));
                        i += 1;
                    }
                    continue;
                }
                if l == "      command: |" {
                    i += 1;
                    while i < lines.len()
                        && (lines[i].starts_with("        ") || lines[i].is_empty())
                    {
                        script.push(lines[i].strip_prefix("        ").unwrap_or(""));
                        i += 1;
                    }
                    continue;
                }
                i += 1;
            }
            out.push(ShellBlock {
                step: step.clone(),
                env,
                script: script.join("\n"),
            });
            continue;
        }
        i += 1;
    }
    out
}

/// What one shell block did: exit code, stderr, every kubectl call, and what was piped
/// to `kubectl apply`.
struct Run {
    code: Option<i32>,
    stderr: String,
    calls: String,
    applied: String,
    /// Everything piped to `kubectl create`, in order.
    created: String,
}

/// What the caller passes in for a run of a shell block: the resource fields the
/// playbooks read. Each `None` is what the resource would render to by default, and
/// each `Some` is a hand-written or forged value.
#[derive(Clone, Default)]
struct Input<'a> {
    /// `metadata.path` of the resource; empty is "no resource passed".
    path: &'a str,
    mode: Option<&'a str>,
    domain: Option<&'a str>,
    name: Option<&'a str>,
    namespace: Option<&'a str>,
    /// Template file `deploy` renders (its worker image carries one); default is the repo's.
    template: Option<PathBuf>,
    /// Template file `restore` renders; default is the repo's.
    restore_template: Option<PathBuf>,
    /// `workload.confirm`.
    confirm: Option<&'a str>,
    /// Shell run by the fake `kubectl` after it records a call; it sees the call as `$*`.
    kubectl_hook: Option<String>,
}

/// Fill one `env:` template expression from a resource, the way the NoETL template
/// engine would for the resources in this repo.
fn fill(expr: &str, input: &Input, file: &str) -> String {
    // NoETL renders an empty string as null and the worker then rejects the step, so
    // the playbooks default a missing field to "-". A forged empty value fails the
    // step on the platform; here it reaches the guard as "-", which refuses it too.
    let out = fill_raw(expr, input, file);
    if out.is_empty() {
        "-".to_string()
    } else {
        out
    }
}

fn fill_raw(expr: &str, input: &Input, file: &str) -> String {
    let path_domain = input.path.rsplit('/').next().unwrap();
    let inner = expr
        .trim()
        .strip_prefix("{{")
        .and_then(|e| e.strip_suffix("}}"))
        .unwrap_or_else(|| panic!("{file}: env value is not one template expression: {expr}"));
    let own = |v: Option<&str>, default: String| v.map(str::to_string).unwrap_or(default);
    if inner.contains("deployment.mode") {
        own(input.mode, "standalone".to_string())
    } else if inner.contains("deployment.domain") {
        own(input.domain, path_domain.to_string())
    } else if inner.contains("deployment.namespace") {
        own(input.namespace, "ehgraph".to_string())
    } else if inner.contains("metadata.name") {
        // No default: a resource without metadata.name renders to nothing.
        own(
            input.name,
            if path_domain.is_empty() {
                String::new()
            } else {
                format!("ehgraph-{path_domain}")
            },
        )
    } else if inner.contains("workload.confirm") {
        input.confirm.unwrap_or("").to_string()
    } else if inner.contains("metadata.path") {
        input.path.to_string()
    } else {
        panic!("{file}: template expression this test does not fill: {inner}");
    }
}

/// Run one shell block with its env filled from `input`, and a fake `kubectl` that
/// records every call. Uses `sh`, the worker shell tool's default.
fn run_block(block: &ShellBlock, file: &str, input: &Input) -> Run {
    let bin = tempfile::tempdir().unwrap();
    let calls = bin.path().join("calls");
    let applied = bin.path().join("applied");
    let created = bin.path().join("created");
    let kubectl = bin.path().join("kubectl");
    fs::write(
        bin.path().join("hook"),
        input.kubectl_hook.clone().unwrap_or_default(),
    )
    .unwrap();
    fs::write(
        &kubectl,
        format!(
            "#!/bin/sh\necho \"$@\" >> '{}'\ncase \"$1\" in apply) cat > '{}' ;; create) cat >> '{}' ;; esac\nHOOK_DIR='{}'\n. '{}'\nexit 0\n",
            calls.display(),
            applied.display(),
            created.display(),
            bin.path().display(),
            bin.path().join("hook").display()
        ),
    )
    .unwrap();
    Command::new("chmod")
        .arg("+x")
        .arg(&kubectl)
        .status()
        .unwrap();
    let template = input
        .template
        .clone()
        .unwrap_or_else(|| root().join("deploy/template/statefulset.yaml"));
    let restore_template = input
        .restore_template
        .clone()
        .unwrap_or_else(|| root().join("deploy/template/restore-job.yaml"));
    let mut cmd = Command::new("sh");
    cmd.arg("-c")
        .arg(&block.script)
        .env("EHGRAPH_TEMPLATE", template)
        .env("EHGRAPH_RESTORE_TEMPLATE", restore_template)
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.path().display(),
                std::env::var("PATH").unwrap()
            ),
        );
    for (k, v) in &block.env {
        cmd.env(k, fill(v, input, file));
    }
    let out = cmd.output().unwrap();
    Run {
        code: out.status.code(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        calls: fs::read_to_string(&calls).unwrap_or_default(),
        applied: fs::read_to_string(&applied).unwrap_or_default(),
        created: fs::read_to_string(&created).unwrap_or_default(),
    }
}

/// The playbooks that run kubectl against a standalone domain's StatefulSet, plus
/// `restore`, which is guarded the same way and also needs `workload.confirm`.
fn kubectl_playbooks() -> Vec<(String, &'static str)> {
    let mut out: Vec<(String, &'static str)> = MUTATING_VERBS
        .iter()
        .map(|v| (format!("lifecycle/{v}.yaml"), *v))
        .collect();
    out.push(("ops/restore.yaml".to_string(), "restore"));
    out
}

fn network() -> Input<'static> {
    Input {
        path: "mcp/ehgraph/network",
        ..Input::default()
    }
}

#[test]
fn kubectl_playbooks_refuse_anything_but_a_standalone_instance_before_kubectl() {
    for (file, verb) in kubectl_playbooks() {
        let text = read(&format!("playbooks/automation/agents/ehgraph/{file}"));
        let blocks = shell_blocks(&text);
        let steps: Vec<_> = blocks.iter().map(|b| b.step.as_str()).collect();
        assert_eq!(
            steps,
            ["start", verb],
            "{file}: a guard at start, then the verb step"
        );

        // Every shell block, the start guard and the verb step itself, refuses alone.
        for block in &blocks {
            let at = format!("{file} step {}", block.step);
            assert_eq!(
                declared_embedded(&block.script, &at),
                embedded_domains(),
                "{at}"
            );
            let refused = |input: Input, what: &str| {
                let run = run_block(block, &at, &input);
                assert_eq!(run.code, Some(2), "{at} {what}: {}", run.stderr);
                assert!(
                    run.calls.is_empty(),
                    "{at} {what} reached kubectl: {}",
                    run.calls
                );
                assert!(
                    run.stderr.contains("refusing"),
                    "{at} {what}: {}",
                    run.stderr
                );
            };
            for d in embedded_domains() {
                let path = format!("mcp/ehgraph/{d}");
                // Marked embedded in any spelling, a hand-written resource that forgot
                // the mode, and an embedded domain that claims to be standalone.
                for mode in [Some("embedded"), Some("Embedded"), Some(" embedded"), None] {
                    refused(
                        Input {
                            path: &path,
                            mode,
                            ..Input::default()
                        },
                        &format!("{d} mode={mode:?}"),
                    );
                }
                refused(
                    Input {
                        path: &path,
                        mode: Some("standalone"),
                        ..Input::default()
                    },
                    &format!("{d} claiming standalone"),
                );
                refused(
                    Input {
                        domain: Some(d.as_str()),
                        ..network()
                    },
                    &format!("network resource with domain {d}"),
                );
            }
            // No resource at all (the workload default) is refused too.
            refused(Input::default(), "with no resource");
            // Anything but exactly `standalone` is refused.
            for mode in ["", "bogus", "STANDALONE"] {
                refused(
                    Input {
                        mode: Some(mode),
                        ..network()
                    },
                    &format!("mode {mode:?}"),
                );
            }
            // A forged resource cannot point kubectl at another workload or namespace.
            refused(
                Input {
                    name: Some("noetl"),
                    ..network()
                },
                "name noetl",
            );
            refused(
                Input {
                    name: Some(""),
                    ..network()
                },
                "no name",
            );
            refused(
                Input {
                    namespace: Some("noetl"),
                    ..network()
                },
                "namespace noetl",
            );
            refused(
                Input {
                    domain: Some("other"),
                    ..network()
                },
                "domain that does not match the path",
            );
            for bad in [
                "Net_work",
                "net work",
                "-x",
                "x-",
                "a;touch-x",
                "../x",
                "a.b",
            ] {
                refused(
                    Input {
                        path: &format!("mcp/ehgraph/{bad}"),
                        domain: Some(bad),
                        name: Some(&format!("ehgraph-{bad}")),
                        ..Input::default()
                    },
                    &format!("domain {bad:?}"),
                );
            }

            // The standalone network instance still goes through.
            let run = run_block(block, &at, &network());
            if block.step == "start" {
                assert_eq!(run.code, Some(0), "{at}: {}", run.stderr);
                assert!(
                    run.calls.is_empty(),
                    "{at}: the guard step must not call kubectl"
                );
            } else if verb == "restore" {
                // A valid instance still needs the explicit confirmation, before any kubectl.
                assert_eq!(run.code, Some(2), "{at}: {}", run.stderr);
                assert!(run.calls.is_empty(), "{at}: {}", run.calls);
                assert!(run.stderr.contains("workload.confirm"), "{}", run.stderr);
            } else {
                assert_eq!(run.code, Some(0), "{at}: {}", run.stderr);
                assert!(run.calls.contains("ehgraph-network"), "{at}: {}", run.calls);
            }
        }
    }
}

#[test]
fn deploy_applies_the_image_template_then_waits_for_the_rollout() {
    let text = read("playbooks/automation/agents/ehgraph/lifecycle/deploy.yaml");
    let blocks = shell_blocks(&text);
    let block = blocks.iter().find(|b| b.step == "deploy").unwrap();

    let run = run_block(block, "deploy", &network());
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    // What reaches `kubectl apply` is the committed rendered manifest, byte for byte.
    assert_eq!(
        run.applied.trim_end(),
        manifest_for("network").trim_end(),
        "deploy must apply exactly what scripts/render-deploy.sh renders"
    );
    let calls: Vec<&str> = run.calls.lines().collect();
    assert_eq!(
        calls,
        [
            "get configmap ehgraph-network -n ehgraph",
            "apply --dry-run=server -n ehgraph -f -",
            "apply -n ehgraph -f -",
            "rollout status statefulset ehgraph-network -n ehgraph --timeout=300s",
        ],
        "preflight, dry run, apply, then wait"
    );

    // A template that is missing, or not a single-replica StatefulSet, applies nothing.
    let template = manifest_template();
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, body: &str| {
        let p = dir.path().join(name);
        fs::write(&p, body).unwrap();
        p
    };
    for (what, path) in [
        ("missing", dir.path().join("absent.yaml")),
        (
            "two replicas",
            write(
                "two.yaml",
                &template.replace("replicas: 1\n", "replicas: 2\n"),
            ),
        ),
        (
            "wrong object",
            write(
                "wrong.yaml",
                &template.replace("kind: StatefulSet", "kind: Deployment"),
            ),
        ),
    ] {
        let run = run_block(
            block,
            "deploy",
            &Input {
                template: Some(path),
                ..network()
            },
        );
        assert_eq!(run.code, Some(2), "{what}: {}", run.stderr);
        assert!(
            run.calls.is_empty(),
            "{what} reached kubectl: {}",
            run.calls
        );
        assert!(
            run.stderr.contains("refusing deploy"),
            "{what}: {}",
            run.stderr
        );
    }
}

#[test]
fn restart_and_redeploy_wait_with_timeouts() {
    let call_list = |verb: &str| {
        let text = read(&format!(
            "playbooks/automation/agents/ehgraph/lifecycle/{verb}.yaml"
        ));
        let blocks = shell_blocks(&text);
        let block = blocks.iter().find(|b| b.step == verb).unwrap();
        let run = run_block(block, verb, &network());
        assert_eq!(run.code, Some(0), "{verb}: {}", run.stderr);
        run.calls
            .lines()
            .map(str::to_string)
            .collect::<Vec<String>>()
    };
    assert_eq!(
        call_list("restart"),
        [
            "delete pod ehgraph-network-0 -n ehgraph --wait=true --timeout=120s",
            "get pod ehgraph-network-0 -n ehgraph",
            "wait --for=condition=Ready pod/ehgraph-network-0 -n ehgraph --timeout=240s",
        ]
    );
    assert_eq!(
        call_list("redeploy"),
        [
            "rollout restart statefulset ehgraph-network -n ehgraph",
            "rollout status statefulset ehgraph-network -n ehgraph --timeout=540s",
        ]
    );
}

/// The rendered manifest `deploy` is meant to apply for a standalone domain.
fn manifest_for(domain: &str) -> String {
    read(&format!(
        "deploy/instances/ehgraph-{domain}/statefulset.yaml"
    ))
}

fn manifest_template() -> String {
    read("deploy/template/statefulset.yaml")
}

/// Every playbook under `playbooks/` that the server will register.
fn playbook_files() -> Vec<String> {
    let base = root().join("playbooks/automation/agents/ehgraph");
    let mut out = Vec::new();
    for dir in ["lifecycle", "ops", "contract"] {
        for e in fs::read_dir(base.join(dir)).unwrap() {
            let p = e.unwrap().path();
            if p.extension().is_some_and(|x| x == "yaml") {
                out.push(format!(
                    "{dir}/{}",
                    p.file_name().unwrap().to_string_lossy()
                ));
            }
        }
    }
    out.sort();
    assert!(out.len() >= 9, "{out:?}");
    out
}

/// Static check of the rules the Rust noetl-server and worker enforce at run time, so a
/// playbook that slides back into the local-CLI dialect fails here and not on a cluster
/// (noetl/ehgraph#9). Semantic rules: a `start` step, unique step names, `next` targets
/// that exist. Shell rules: one `command:` string (no `cmds:` list).
#[test]
fn playbooks_use_the_server_dialect() {
    for file in playbook_files() {
        let text = read(&format!("playbooks/automation/agents/ehgraph/{file}"));
        assert!(text.contains("\nkind: Playbook\n"), "{file}");
        assert!(text.contains("\nworkflow:\n"), "{file}");
        for stale in ["cmds:", "noetl-runtime/1", "profile: local", "resource: \""] {
            assert!(
                !text.contains(stale),
                "{file}: `{stale}` is local-CLI dialect"
            );
        }

        let steps: Vec<&str> = text
            .lines()
            .filter_map(|l| l.strip_prefix("  - step: "))
            .collect();
        assert_eq!(
            steps.first(),
            Some(&"start"),
            "{file}: first step must be start"
        );
        let unique: BTreeSet<_> = steps.iter().collect();
        assert_eq!(unique.len(), steps.len(), "{file}: duplicate step names");
        let targets: Vec<&str> = text
            .lines()
            .filter_map(|l| l.strip_prefix("        - step: "))
            .collect();
        assert!(!targets.is_empty(), "{file}: no next arcs");
        for t in &targets {
            assert!(steps.contains(t), "{file}: next targets unknown step `{t}`");
        }
        // Every step but the last routes somewhere, so nothing is unreachable by accident.
        for s in &steps[1..] {
            assert!(targets.contains(s), "{file}: step `{s}` is unreachable");
        }

        let shells = text.matches("      kind: shell\n").count();
        assert_eq!(
            shell_blocks(&text).len(),
            shells,
            "{file}: shell layout drifted"
        );
        for b in shell_blocks(&text) {
            assert!(
                !b.script.trim().is_empty(),
                "{file} step {}: shell tool needs a `command: |` script",
                b.step
            );
            assert!(
                !b.script.contains("{{"),
                "{file} step {}: pass values through `env:`, not templated into the script",
                b.step
            );
            assert!(
                !b.script.contains("pipefail"),
                "{file} step {}: the worker runs `sh`, which may lack pipefail",
                b.step
            );
        }
    }
}

/// Each verb a resource names resolves to a playbook file in this repo.
#[test]
fn resource_lifecycle_verbs_name_playbooks_that_exist() {
    for r in resources() {
        for verb in MUTATING_VERBS.iter().chain(&READ_VERBS) {
            if let Some(target) = field(&r.text, verb) {
                let rel = target
                    .strip_prefix("automation/agents/ehgraph/")
                    .unwrap_or_else(|| panic!("{}: {verb} -> {target}", r.file));
                let file = root().join(format!("playbooks/automation/agents/ehgraph/{rel}.yaml"));
                assert!(file.exists(), "{}: {verb} -> {target} is missing", r.file);
                let text = fs::read_to_string(&file).unwrap();
                assert!(
                    text.contains(&format!("\n  path: {target}\n")),
                    "{}: {target} has another metadata.path",
                    r.file
                );
            }
        }
    }
}

/// The kubectl verbs run on a dedicated worker pool, because the stock worker image has
/// no kubectl and the server picks a pool per execution (`execution_pool` on
/// `/api/execute`), not per step. The standalone resource names the pool; the image is
/// pinned in `deploy/ops-worker/Containerfile`.
#[test]
fn kubectl_verbs_name_their_worker_pool_and_image() {
    for r in resources() {
        if r.embedded() {
            continue;
        }
        let pool = r.get("ops_pool");
        assert!(
            !pool.is_empty()
                && pool.bytes().all(|b| b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || b == b'_'
                    || b == b'-'),
            "{}: ops_pool `{pool}` is not a valid pool segment",
            r.file
        );
        assert_eq!(pool, "ehgraph-ops", "{}", r.file);
    }
    for (file, _) in kubectl_playbooks() {
        let text = read(&format!("playbooks/automation/agents/ehgraph/{file}"));
        for needle in [
            "execution_pool",
            "ehgraph-ops",
            "deploy/ops-worker/Containerfile",
        ] {
            assert!(text.contains(needle), "{file} does not explain `{needle}`");
        }
    }

    let image = read("deploy/ops-worker/Containerfile");
    assert!(image.contains("\nARG WORKER_IMAGE=ghcr.io/noetl/worker:6.19.2\n"));
    assert!(image.contains("\nFROM ${WORKER_IMAGE}\n"));
    // `deploy` renders the template from the image, so the caller never supplies a manifest.
    assert!(
        image.contains("\nCOPY deploy/template/statefulset.yaml /opt/ehgraph/statefulset.yaml\n")
    );
    assert!(
        image.contains("\nARG KUBECTL_VERSION=v1."),
        "kubectl is pinned"
    );
    assert!(!image.contains(":latest"));
    for arch in ["AMD64", "ARM64"] {
        let prefix = format!("ARG KUBECTL_SHA256_{arch}=");
        let sha = image
            .lines()
            .find_map(|l| l.strip_prefix(prefix.as_str()))
            .unwrap_or("");
        assert!(
            sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit()),
            "kubectl {arch} checksum is pinned"
        );
    }
    assert!(image.contains("sha256sum -c -"), "the download is verified");
    // And it says what the pool needs from noetl/ops.
    assert!(image.contains("WORKER_POOL_NAME=ehgraph-ops"));
    assert!(image.contains("NOETL_FEED_FILTER_SUBJECT=noetl.commands.ehgraph-ops.>"));
    assert!(image.contains("NOETL_EXECUTION_FAIL_ON_STEP_ERROR=true"));
}

/// An MCP step that gets a JSON-RPC error or an `isError` result must fail, not continue.
#[test]
fn contract_mcp_steps_fail_on_provider_errors() {
    let text = read("playbooks/automation/agents/ehgraph/contract/graph_tools.yaml");
    let steps = text.matches("      kind: mcp\n").count();
    assert!(steps >= 3);
    assert_eq!(
        text.matches("      on_provider_error: fail\n").count(),
        steps,
        "every kind: mcp step sets on_provider_error: fail"
    );
}

/// The tools named in the first column of a tool table in contracts/graphdb.md
/// (`| \`graph.node\` / \`graph.edge\` | ...` names two).
fn graphdb_contract_tools() -> BTreeSet<String> {
    let doc = read("specs/001-ehgraph-mvp/contracts/graphdb.md");
    let mut out = BTreeSet::new();
    for line in doc.lines() {
        let Some(first) = line
            .strip_prefix('|')
            .and_then(|rest| rest.split('|').next())
        else {
            continue;
        };
        for name in first.split('`').skip(1).step_by(2) {
            if name.starts_with("graph.") {
                out.insert(name.to_string());
            }
        }
    }
    out
}

/// T016 / SC-007: the contract playbook calls every tool in contracts/graphdb.md, and
/// only tools that are in the contract and served by the instance (noetl/ehgraph#30).
#[test]
fn contract_playbook_calls_every_graphdb_tool() {
    let documented = graphdb_contract_tools();
    assert!(
        documented.len() >= 17,
        "contracts/graphdb.md tool tables not found: {documented:?}"
    );
    let text = read("playbooks/automation/agents/ehgraph/contract/graph_tools.yaml");
    let called: BTreeSet<String> = text
        .lines()
        .filter_map(|l| l.strip_prefix("      tool: "))
        .map(|t| t.trim().to_string())
        .collect();
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with("      tool: "))
            .count(),
        text.matches("      kind: mcp\n").count(),
        "every kind: mcp step names one tool"
    );
    let missing: Vec<_> = documented.difference(&called).collect();
    assert!(missing.is_empty(), "contract playbook skips {missing:?}");
    let extra: Vec<_> = called.difference(&documented).collect();
    assert!(
        extra.is_empty(),
        "contract playbook calls tools outside contracts/graphdb.md: {extra:?}"
    );
    let served: BTreeSet<&str> = ehgraph_api::tool_specs().iter().map(|s| s.name).collect();
    for tool in &called {
        assert!(
            served.contains(tool.as_str()),
            "{tool} is not in tools/list"
        );
    }
}

/// The credential names the playbooks expect an operator to register in NoETL.
#[test]
fn playbooks_use_the_documented_credential_names() {
    let backup = read("playbooks/automation/agents/ehgraph/ops/backup.yaml");
    assert!(backup.contains("\n  admin_credential: ehgraph_admin\n"));
    let contract = read("playbooks/automation/agents/ehgraph/contract/graph_tools.yaml");
    assert!(contract.contains("\n  credential: ehgraph_contract\n"));
    let ops = read("docs/wiki/Operations.md");
    assert!(ops.contains("`ehgraph_admin`") && ops.contains("`ehgraph_contract`"));
    // Worker 6.19.2 resolves a keychain alias only from the string form of `auth:`. The
    // struct form `{type: bearer, credential: X}` reads X from secrets already in the
    // execution context and fails with "Credential 'X' not found in context" (found on
    // kind, noetl/ehgraph#9).
    assert!(backup.contains("\n      auth: '{{ workload.admin_credential }}'\n"));
    assert_eq!(
        contract
            .matches("\n      auth: '{{ workload.credential }}'\n")
            .count(),
        contract.matches("      kind: mcp\n").count()
    );
    for (name, text) in [("backup", &backup), ("contract", &contract)] {
        assert!(!text.contains("type: bearer"), "{name}: struct auth form");
        assert!(
            !text.contains("credential: '{{"),
            "{name}: struct auth form"
        );
    }
    // A bare `{{ execution_id }}` renders as a number; ehgraph's execution_id is a string.
    assert!(!contract.contains("execution_id: '{{ execution_id }}'"));
}

/// Does the YAML text have the nested key `path` (for example `["metadata", "path"]`)?
/// Walks keys by indentation; enough for the resource files in this repo.
fn yaml_has(text: &str, path: &[&str]) -> bool {
    let mut indent = 0usize;
    let mut lines = text.lines();
    'segments: for (depth, key) in path.iter().enumerate() {
        for line in lines.by_ref() {
            let trimmed = line.trim_start();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let here = line.len() - trimmed.len();
            if depth > 0 && here < indent {
                return false;
            }
            let level_ok = if depth == 0 {
                here == 0
            } else {
                here >= indent
            };
            if level_ok && trimmed.starts_with(&format!("{key}:")) {
                indent = here + 1;
                continue 'segments;
            }
        }
        return false;
    }
    true
}

/// Split a template expression on its top-level `|` (not inside parentheses).
fn top_level_filters(inner: &str) -> Vec<String> {
    let (mut depth, mut cur, mut out) = (0i32, String::new(), Vec::new());
    for c in inner.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            '|' if depth == 0 => {
                out.push(cur.trim().to_string());
                cur.clear();
                continue;
            }
            _ => {}
        }
        cur.push(c);
    }
    out.push(cur.trim().to_string());
    out
}

/// The caller passes the catalog resource file as JSON (`yq -o=json`), so its path is
/// `metadata.path`, not a top-level `path` (that was the Python dispatcher's row). A
/// field the resource does not have, or an expression that renders to an empty string,
/// becomes null in a shell `env:` and the worker rejects the whole step ("invalid type:
/// null, expected a string"), found on kind with server 3.166.0 and worker 6.19.2
/// (noetl/ehgraph#9). So every resource field a playbook reads must exist in the
/// standalone resource, and every shell `env:` value ends in a non-empty `default(...)`.
#[test]
fn templates_read_fields_the_resource_has_and_env_values_never_render_null() {
    let resource = read("playbooks/automation/agents/ehgraph/resources/ehgraph-network.yaml");
    for file in playbook_files() {
        let text = read(&format!("playbooks/automation/agents/ehgraph/{file}"));
        let mut rest = text.as_str();
        while let Some(at) = rest.find("workload.mcp_resource.") {
            let tail = &rest[at + "workload.mcp_resource.".len()..];
            let field: String = tail
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '.')
                .collect();
            let field = field.trim_end_matches('.');
            if field.is_empty() {
                // Prose: "... as workload.mcp_resource."
                rest = tail;
                continue;
            }
            let segments: Vec<&str> = field.split('.').collect();
            assert!(
                yaml_has(&resource, &segments),
                "{file}: reads workload.mcp_resource.{field}, which a resource file does not have"
            );
            rest = tail;
        }
        for block in shell_blocks(&text) {
            for (key, value) in &block.env {
                let inner = value
                    .trim()
                    .strip_prefix("{{")
                    .and_then(|e| e.strip_suffix("}}"))
                    .unwrap_or_else(|| panic!("{file}: {key} is not one template expression"));
                let filters = top_level_filters(inner);
                let last = filters.last().unwrap();
                assert!(
                    filters.len() > 1 && last.starts_with("default(") && last != "default(\"\")",
                    "{file} step {}: env {key} can render null; end it with | default(<non-empty>) \
                     (NoETL renders a missing field, and an empty string, as null)",
                    block.step
                );
            }
        }
    }
    // The helper itself: a missing key is caught.
    assert!(yaml_has(&resource, &["metadata", "path"]));
    assert!(!yaml_has(&resource, &["path"]));
    assert!(!yaml_has(&resource, &["metadata", "nope"]));
}

/// A fake kubectl for `restore`: answers the StatefulSet reads, loses the pod once the
/// StatefulSet is scaled to 0, and reports the restore Job as succeeded or failed.
fn restore_hook(job_ok: bool, pvc_exists: bool, image: &str) -> String {
    format!(
        r#"
case "$*" in
  "scale "*"--replicas=0") touch "$HOOK_DIR/scaled0" ;;
  "get pod "*) [ ! -f "$HOOK_DIR/scaled0" ] || exit 1 ;;
  "get pvc "*) {pvc} ;;
  *containers*image*) echo '{image}' ;;
  *serviceAccountName*) echo ehgraph-sa ;;
  *requests.storage*) echo 20Gi ;;
  *storageClassName*) : ;;
  *status.succeeded*) {ok} ;;
  *status.failed*) {failed} ;;
esac
"#,
        pvc = if pvc_exists { "exit 0" } else { "exit 1" },
        ok = if job_ok { "echo 1" } else { ":" },
        failed = if job_ok { ":" } else { "echo 1" },
    )
}

fn restore_block() -> ShellBlock {
    let text = read("playbooks/automation/agents/ehgraph/ops/restore.yaml");
    shell_blocks(&text)
        .into_iter()
        .find(|b| b.step == "restore")
        .unwrap()
}

fn restore_input(hook: String) -> Input<'static> {
    Input {
        confirm: Some("restore-network"),
        kubectl_hook: Some(hook),
        ..network()
    }
}

/// Positions of `needles` in `calls`, which must appear in this order.
fn assert_in_order(calls: &str, needles: &[&str]) {
    let mut from = 0;
    for needle in needles {
        match calls[from..].find(needle) {
            Some(at) => from += at + needle.len(),
            None => panic!("`{needle}` is missing or out of order in:\n{calls}"),
        }
    }
}

#[test]
fn restore_runs_a_job_on_the_volume_between_scale_down_and_scale_up() {
    let block = restore_block();
    let image = "ghcr.io/noetl/ehgraph:test";
    // The claim is gone (the operator deleted it): the playbook makes an empty one.
    let run = run_block(
        &block,
        "restore",
        &restore_input(restore_hook(true, false, image)),
    );
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert_in_order(
        &run.calls,
        &[
            "get statefulset ehgraph-network -n ehgraph",
            "scale statefulset ehgraph-network -n ehgraph --replicas=0",
            "get pod ehgraph-network-0 -n ehgraph",
            "get pvc data-ehgraph-network-0 -n ehgraph",
            "create -n ehgraph -f -",
            "delete job ehgraph-restore-network -n ehgraph --ignore-not-found --wait=true",
            "create -n ehgraph -f -",
            "get job ehgraph-restore-network",
            "logs job/ehgraph-restore-network -n ehgraph",
            "delete job ehgraph-restore-network -n ehgraph --wait=true",
            "scale statefulset ehgraph-network -n ehgraph --replicas=1",
            "rollout status statefulset ehgraph-network -n ehgraph --timeout=300s",
        ],
    );
    // Nothing but the Job is ever deleted, and nothing is applied over live objects.
    for line in run.calls.lines() {
        if line.starts_with("delete ") {
            assert!(
                line.starts_with("delete job ehgraph-restore-network "),
                "{line}"
            );
        }
        assert!(!line.starts_with("apply"), "{line}");
        assert!(
            !line.contains("pvc") || line.starts_with("get pvc"),
            "{line}"
        );
        assert!(
            line.contains("-n ehgraph") || line.contains("job/"),
            "{line}"
        );
    }
    // The created objects: an empty claim of the StatefulSet's size, then the Job.
    let (pvc, job) = run.created.split_once("apiVersion: batch/v1").unwrap();
    assert!(pvc.contains("name: data-ehgraph-network-0"), "{pvc}");
    assert!(pvc.contains("storage: 20Gi"), "{pvc}");
    assert!(!pvc.contains("storageClassName"), "{pvc}");
    assert!(job.contains(&format!("image: {image}")), "{job}");
    assert!(job.contains("serviceAccountName: ehgraph-sa"), "{job}");
    assert!(job.contains("claimName: data-ehgraph-network-0"), "{job}");
    assert!(
        job.contains(r#"args: ["restore", "--config", "/etc/ehgraph/config.toml"]"#),
        "{job}"
    );
    assert!(job.contains("name: ehgraph-network\n"), "config map");
    assert!(
        !run.created.contains("__"),
        "unfilled placeholder:\n{}",
        run.created
    );

    // The claim is still there: it is left alone, not recreated.
    let run = run_block(
        &block,
        "restore",
        &restore_input(restore_hook(true, true, image)),
    );
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert!(
        !run.created.contains("PersistentVolumeClaim"),
        "{}",
        run.created
    );
}

#[test]
fn a_failed_restore_job_leaves_the_instance_scaled_to_zero() {
    let run = run_block(
        &restore_block(),
        "restore",
        &restore_input(restore_hook(false, true, "ghcr.io/noetl/ehgraph:test")),
    );
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    assert!(run.calls.contains("--replicas=0"), "{}", run.calls);
    assert!(!run.calls.contains("--replicas=1"), "{}", run.calls);
    assert!(!run.calls.contains("rollout"), "{}", run.calls);
    // The log is printed, then the Job is deleted so its pod releases the claim
    // (pvc-protection otherwise blocks the operator's `kubectl delete pvc`; found on kind).
    assert_in_order(
        &run.calls,
        &[
            "logs job/ehgraph-restore-network -n ehgraph",
            "delete job ehgraph-restore-network -n ehgraph --wait=true",
        ],
    );
    assert!(run.stderr.contains("left at replicas 0"), "{}", run.stderr);
    // The volume is never deleted, whatever happens.
    assert!(!run.calls.contains("delete pvc"), "{}", run.calls);
}

#[test]
fn restore_needs_the_exact_confirmation_and_a_good_template_before_touching_anything() {
    let block = restore_block();
    for confirm in [
        None,
        Some(""),
        Some("yes"),
        Some("restore-other"),
        Some("restore-network "),
    ] {
        let run = run_block(
            &block,
            "restore",
            &Input {
                confirm,
                ..restore_input(restore_hook(true, true, "img"))
            },
        );
        assert_eq!(run.code, Some(2), "{confirm:?}: {}", run.stderr);
        assert!(run.calls.is_empty(), "{confirm:?}: {}", run.calls);
    }
    let run = run_block(
        &block,
        "restore",
        &Input {
            restore_template: Some(PathBuf::from("/nonexistent/restore-job.yaml")),
            ..restore_input(restore_hook(true, true, "img"))
        },
    );
    assert_eq!(run.code, Some(2), "{}", run.stderr);
    assert!(run.calls.is_empty(), "{}", run.calls);

    // A template for another claim or kind is refused before the scale-down.
    let dir = tempfile::tempdir().unwrap();
    let template = read("deploy/template/restore-job.yaml");
    for (what, text) in [
        (
            "other claim",
            template.replace("claimName: data-ehgraph-", "claimName: other-"),
        ),
        ("not a job", template.replace("kind: Job", "kind: Pod")),
    ] {
        let path = dir.path().join("t.yaml");
        fs::write(&path, text).unwrap();
        let run = run_block(
            &block,
            "restore",
            &Input {
                restore_template: Some(path),
                ..restore_input(restore_hook(true, true, "img"))
            },
        );
        assert_eq!(run.code, Some(2), "{what}: {}", run.stderr);
        assert!(!run.calls.contains("scale"), "{what}: {}", run.calls);
    }

    // A value read from the cluster is not passed into the manifest if it has shell or
    // sed metacharacters.
    let run = run_block(
        &block,
        "restore",
        &restore_input(restore_hook(true, true, "x;touch /tmp/pwn")),
    );
    assert_eq!(run.code, Some(2), "{}", run.stderr);
    assert!(!run.calls.contains("scale"), "{}", run.calls);
}

/// The Job template matches the StatefulSet it restores for: same data claim name, same
/// namespace, and labels that the Service does not select.
#[test]
fn the_restore_job_template_matches_the_statefulset_template() {
    let job = read("deploy/template/restore-job.yaml");
    let sts = manifest_template();
    assert!(sts.contains("  volumeClaimTemplates:\n    - metadata:\n        name: data\n"));
    assert!(sts.contains("name: ehgraph-__DOMAIN__\n  namespace: ehgraph\n"));
    assert!(job.contains("kind: Job\n"));
    assert!(job.contains("name: ehgraph-restore-__DOMAIN__\n  namespace: ehgraph\n"));
    // `<claim template>-<statefulset>-<ordinal>` is the claim the pod would get.
    assert!(job.contains("claimName: data-ehgraph-__DOMAIN__-0\n"));
    assert!(
        job.contains("name: ehgraph-__DOMAIN__\n"),
        "config map name"
    );
    assert!(
        job.contains("mountPath: /var/lib/ehgraph") && sts.contains("mountPath: /var/lib/ehgraph")
    );
    assert!(job.contains("mountPath: /etc/ehgraph") && sts.contains("mountPath: /etc/ehgraph"));
    // Same optional GCS key, so restore can reach a gs:// prefix off GKE.
    for text in [&job, &sts] {
        assert!(text.contains("secretName: ehgraph-gcs"), "{text}");
        assert!(text.contains("optional: true"), "{text}");
        assert!(
            text.contains("GOOGLE_APPLICATION_CREDENTIALS")
                && text.contains("/var/run/secrets/ehgraph-gcs/key.json"),
            "{text}"
        );
    }
    // The Service selects `app: ehgraph`; a restore pod must never match it.
    assert!(
        !job.lines().any(|l| l.trim() == "app: ehgraph"),
        "restore pod would receive traffic"
    );
    assert!(job.contains("backoffLimit: 0"));
    assert!(job.contains("restartPolicy: Never"));
    for placeholder in ["__IMAGE__", "__SERVICE_ACCOUNT__"] {
        assert!(job.contains(placeholder), "{placeholder}");
    }
    // The image carries it where the playbook looks for it.
    let image = read("deploy/ops-worker/Containerfile");
    assert!(
        image.contains("\nCOPY deploy/template/restore-job.yaml /opt/ehgraph/restore-job.yaml\n")
    );
}

/// The NoETL template engine renders every string in a tool config, so a script must not
/// contain template syntax of its own: `${#var}` starts a minijinja comment.
#[test]
fn shell_scripts_hold_no_template_syntax() {
    for file in playbook_files() {
        let text = read(&format!("playbooks/automation/agents/ehgraph/{file}"));
        for block in shell_blocks(&text) {
            for syntax in ["{{", "{%", "{#"] {
                assert!(
                    !block.script.contains(syntax),
                    "{file} step {}: `{syntax}` in a script would be rendered by the template engine",
                    block.step
                );
            }
        }
    }
}

/// The StatefulSet image is pinned by digest: no `:latest`, no mutable tag, and the
/// template and the rendered instance agree.
#[test]
fn deploy_images_are_pinned_by_digest() {
    for rel in [
        "deploy/template/statefulset.yaml",
        "deploy/instances/ehgraph-network/statefulset.yaml",
    ] {
        let text = read(rel);
        let images: Vec<&str> = text
            .lines()
            .filter_map(|l| l.trim().strip_prefix("image:"))
            .map(str::trim)
            .collect();
        assert_eq!(images.len(), 1, "{rel}: expected one image line");
        let image = images[0];
        let digest = image
            .strip_prefix("ghcr.io/noetl/ehgraph@sha256:")
            .unwrap_or_else(|| {
                panic!("{rel}: image must be ghcr.io/noetl/ehgraph@sha256:<digest>, got {image}")
            });
        assert_eq!(digest.len(), 64, "{rel}: {image}");
        assert!(
            digest
                .chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
            "{rel}: {image}"
        );
    }
}

/// The instance StatefulSet and config are what `scripts/render-deploy.sh` writes
/// for `network`, and backups go to a gs:// prefix (not the unwritable /var/backups).
#[test]
fn deploy_config_uses_a_gs_backup_prefix_and_matches_the_template() {
    use std::process::Command;
    let out = tempfile::tempdir().unwrap();
    let script = root().join("scripts/render-deploy.sh");
    let status = Command::new(&script)
        .arg("network")
        .arg(out.path())
        .status()
        .expect("render-deploy.sh");
    assert!(status.success(), "render-deploy.sh failed");
    for name in ["statefulset.yaml", "config.toml"] {
        let rendered = fs::read_to_string(out.path().join(name)).unwrap();
        let committed = read(&format!("deploy/instances/ehgraph-network/{name}"));
        assert_eq!(rendered, committed, "{name} is not the rendered template");
    }
    let config = read("deploy/instances/ehgraph-network/config.toml");
    let example = read("deploy/config.example.toml");
    for text in [&config, &example] {
        assert!(
            text.contains("backup_prefix = \"gs://noetl-ehgraph/ehgraph/ehgraph-network\""),
            "{text}"
        );
        assert!(
            !text.lines().any(|l| {
                let t = l.trim_start();
                t.starts_with("backup_prefix") && t.contains("/var/backups")
            }),
            "active backup_prefix must not be the unwritable /var/backups path:
{text}"
        );
        assert!(text.contains("auth = \"adc\""), "{text}");
        assert!(
            text.contains("backup_prefix = \"/var/lib/ehgraph/backups\"")
                || text.contains("# backup_prefix = \"/var/lib/ehgraph/backups\""),
            "local fallback should stay documented:\n{text}"
        );
    }
    // The example is the network instance with a different header line.
    let example_body = example.lines().skip(1).collect::<Vec<_>>().join("\n");
    let config_body = config.lines().skip(1).collect::<Vec<_>>().join("\n");
    assert_eq!(example_body, config_body);
}

#[test]
fn gcs_credentials_secret_is_optional_and_named_only() {
    for rel in [
        "deploy/template/statefulset.yaml",
        "deploy/instances/ehgraph-network/statefulset.yaml",
        "deploy/template/restore-job.yaml",
    ] {
        let text = read(rel);
        assert!(text.contains("secretName: ehgraph-gcs"), "{rel}");
        assert!(text.contains("optional: true"), "{rel}");
        assert!(text.contains("key: key.json"), "{rel}");
        assert!(
            !text.to_lowercase().contains("begin private key"),
            "{rel} must not contain a key"
        );
    }
}
