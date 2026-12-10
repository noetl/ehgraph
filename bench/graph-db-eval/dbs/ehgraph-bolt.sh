# ehgraph with Cypher over Bolt: same image and config as dbs/ehgraph.sh, own container
# and volume (gdbe-ehgraph-bolt, gdbe-ehgraph-bolt-data). Sourced by run.sh.
EH_NAME=gdbe-ehgraph-bolt
source "$HERE/dbs/ehgraph.sh"
