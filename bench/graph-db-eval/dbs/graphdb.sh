# GraphDB Free (RDF/SPARQL): DISABLED. Sourced by run.sh.
# Decision 2026-12-09: the GraphDB Free license (Article 15.3,
# https://graphdb.ontotext.com/LICENSE-GraphDB-Free.txt) says the licensee "is not allowed to
# publish evaluation results obtained through the use of the Licensed Software without the
# written permission of the Licensor". We have no such permission, so GraphDB is covered by
# desk research only and is never started by this harness. There is no adapter and no image,
# and no setting enables it.
IMAGES=()
CONTAINERS=()
# run.sh records a "skipped" result with this reason and never starts a container.
SKIP_REASON="disabled by owner decision 2026-12-09: the GraphDB Free license forbids publishing evaluation results without written permission"
