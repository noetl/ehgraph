# TigerGraph: DISABLED. Sourced by run.sh.
# Decision 2026-12-09 (owner): the TigerGraph Community Edition license, section 3.8
# (https://www.tigergraph.com/license-agreement/), prohibits running comparative benchmarks,
# not only publishing them. We have no written permission, so TigerGraph is never started by
# this harness and is covered by desk research only (audited LDBC SNB BI results:
# https://ldbcouncil.org/benchmarks/snb/bi/). There is no adapter and no image, and no setting
# enables it.
IMAGES=()
CONTAINERS=()
# run.sh records a "skipped" result with this reason and never starts a container.
SKIP_REASON="disabled by owner decision 2026-12-09: the TigerGraph Community Edition license prohibits running comparative benchmarks"
