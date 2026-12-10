"""NebulaGraph 3.x (metad + storaged + graphd) over its Thrift client (nebula3-python), nGQL."""
from __future__ import annotations

import time

from nebula3.Config import Config
from nebula3.gclient.net import ConnectionPool

from .base import Adapter, NotSupported, QueryTimeout

SPACE = "bench"


def _s(v: str) -> str:
    return '"' + v.replace("\\", "\\\\").replace('"', '\\"') + '"'


class NebulaAdapter(Adapter):
    name = "nebula"
    protocol = "nGQL over Thrift (nebula3-python)"
    id_scheme = "VID = Person id (vid_type INT64); tag Person(name, age, city); edge KNOWS(since). VID is the primary key, no extra index"
    queries = {
        "load_nodes": "INSERT VERTEX Person(name, age, city) VALUES <id>:(...), ... (1000 rows)",
        "load_edges": "INSERT EDGE KNOWS(since) VALUES <s>-><d>:(<since>), ... (2000 rows)",
        "write": "INSERT VERTEX Person(...) VALUES <id>:(...); INSERT EDGE KNOWS(since) VALUES <id>-><dst>:(...)  (one request; nGQL has no multi-statement transaction)",
        "point": "FETCH PROP ON Person <id> YIELD Person.name, Person.age, Person.city",
        "hop1": "GO FROM <id> OVER KNOWS YIELD dst(edge)",
        "khop": "GO 1 TO <k> STEPS FROM <id> OVER KNOWS YIELD DISTINCT dst(edge) AS d | YIELD $-.d AS d WHERE $-.d != <id> | YIELD count(*)",
        "sp": "FIND SHORTEST PATH FROM <a> TO <b> OVER KNOWS UPTO 6 STEPS YIELD path AS p | YIELD length($-.p)",
    }

    # NebulaGraph 3.x has no server-side per-query timeout: k-hop and shortest path run
    # on a session whose client socket timeout is the query timeout. After a timeout the
    # session is replaced; the server finishes the abandoned query.
    timeout_enforcement = "client (socket timeout; session replaced after a timeout)"

    def _pool(self, timeout_ms):
        cfg = Config()
        cfg.max_connection_pool_size = 2
        cfg.timeout = int(timeout_ms)
        pool = ConnectionPool()
        if not pool.init([(self.host, self.cfg["graph_port"])], cfg):
            raise RuntimeError("nebula connection pool init failed")
        return pool

    def connect(self):
        # Load, schema and admin statements: long socket timeout.
        self.pool = self._pool(600_000)
        self.sess = self.pool.get_session("root", "nebula")
        self.in_space = False
        self.qpool = None
        self.qsess = None

    def _qsession(self):
        if self.qsess is None:
            if self.qpool is None:
                self.qpool = self._pool(self.timeout_s * 1000)
            self.qsess = self.qpool.get_session("root", "nebula")
            r = self.qsess.execute(f"USE {SPACE}")
            if not r.is_succeeded():
                raise RuntimeError(f"nGQL error: {r.error_msg()}")
        return self.qsess

    def exq(self, stmt):
        """Run a timed query (k-hop, shortest path) with the per-query timeout."""
        try:
            r = self._qsession().execute(stmt)
        except Exception as e:
            if "timed out" in str(e).lower() or "timeout" in str(e).lower():
                try:
                    self.qsess.release()
                except Exception:
                    pass
                self.qsess = None
                raise QueryTimeout(f"client socket timeout after {self.timeout_s}s: {e}") from e
            raise
        if not r.is_succeeded():
            raise RuntimeError(f"nGQL error: {r.error_msg()} :: {stmt[:200]}")
        return r

    def close(self):
        for obj in (getattr(self, "qsess", None), getattr(self, "sess", None)):
            try:
                if obj is not None:
                    obj.release()
            except Exception:
                pass
        for pool in (getattr(self, "qpool", None), getattr(self, "pool", None)):
            try:
                if pool is not None:
                    pool.close()
            except Exception:
                pass

    def ex(self, stmt):
        r = self.sess.execute(stmt)
        if not r.is_succeeded():
            msg = r.error_msg()
            if "timeout" in msg.lower() or "time out" in msg.lower():
                raise QueryTimeout(msg)
            raise RuntimeError(f"nGQL error: {msg} :: {stmt[:200]}")
        return r

    def use(self):
        if not self.in_space:
            self.ex(f"USE {SPACE}")
            self.in_space = True

    def ping(self):
        try:
            if not getattr(self, "sess", None):
                self.connect()
            self.ex("SHOW HOSTS")
            return True
        except Exception:
            try:
                self.close()
            finally:
                self.sess = None
            return False

    def version(self):
        try:
            r = self.ex("SHOW HOSTS")
            cols = r.keys()
            if "Version" in cols:
                return "NebulaGraph " + r.column_values("Version")[0].as_string()
        except Exception:
            pass
        return "NebulaGraph (version from image tag)"

    def setup_schema(self):
        host, port = self.cfg.get("storage_host", "127.0.0.1"), self.cfg["storage_port"]
        try:
            self.ex(f'ADD HOSTS "{host}":{port}')
        except RuntimeError as e:
            if "existed" not in str(e).lower() and "exist" not in str(e).lower():
                raise
        deadline = time.time() + 120
        while True:
            r = self.ex("SHOW HOSTS")
            status = [v.as_string() for v in r.column_values("Status")]
            if status and all(s == "ONLINE" for s in status):
                break
            if time.time() > deadline:
                raise RuntimeError(f"storaged not ONLINE: {status}")
            time.sleep(1)
        self.ex(f"CREATE SPACE IF NOT EXISTS {SPACE}(partition_num=8, replica_factor=1, vid_type=INT64)")
        deadline = time.time() + 120
        while True:
            try:
                self.ex(f"USE {SPACE}")
                break
            except RuntimeError:
                if time.time() > deadline:
                    raise
                time.sleep(1)
        self.in_space = True
        self.ex("CREATE TAG IF NOT EXISTS Person(name string, age int, city string)")
        self.ex("CREATE EDGE IF NOT EXISTS KNOWS(since int)")
        # Schema changes reach storaged/graphd on the next heartbeat; probe with a real write.
        deadline = time.time() + 120
        while True:
            try:
                self.ex('INSERT VERTEX Person(name, age, city) VALUES -1:("probe", 0, "x")')
                self.ex("INSERT EDGE KNOWS(since) VALUES -1->-1:(0)")
                self.ex("DELETE EDGE KNOWS -1->-1")
                self.ex("DELETE VERTEX -1")
                break
            except RuntimeError:
                if time.time() > deadline:
                    raise
                time.sleep(1)

    def load_nodes(self, rows):
        self.use()
        vals = ", ".join(f"{r[0]}:({_s(r[1])}, {int(r[2])}, {_s(r[3])})" for r in rows)
        self.ex(f"INSERT VERTEX Person(name, age, city) VALUES {vals}")

    def load_edges(self, rows):
        self.use()
        vals = ", ".join(f"{r[0]}->{r[1]}:({int(r[2])})" for r in rows)
        self.ex(f"INSERT EDGE KNOWS(since) VALUES {vals}")

    def _stats_job(self):
        """Submit a STATS job and wait for it. Returns its final status."""
        r = self.ex("SUBMIT JOB STATS")
        job_id = r.column_values(r.keys()[0])[0].as_int()
        deadline = time.time() + 600
        while time.time() < deadline:
            r = self.ex(f"SHOW JOB {job_id}")
            status = r.column_values("Status")[0].as_string()
            if status in ("FINISHED", "FAILED", "STOPPED"):
                return status
            time.sleep(1)
        return "TIMEOUT"

    def finish_load(self):
        # STATS can fail right after startup while partition leaders settle; retry.
        self.use()
        last = None
        for _ in range(10):
            last = self._stats_job()
            if last == "FINISHED":
                return
            time.sleep(3)
        raise RuntimeError(f"STATS job did not finish (last status {last})")

    def counts(self):
        self.use()
        self.finish_load()
        r = self.ex("SHOW STATS")
        d = {}
        for t, n, c in zip(r.column_values("Type"), r.column_values("Name"), r.column_values("Count")):
            d[(t.as_string(), n.as_string())] = c.as_int()
        return d.get(("Tag", "Person"), 0), d.get(("Edge", "KNOWS"), 0)

    def write_one(self, op):
        self.use()
        self.ex(
            f"INSERT VERTEX Person(name, age, city) VALUES {op['id']}:({_s(op['name'])}, {op['age']}, {_s(op['city'])}); "
            f"INSERT EDGE KNOWS(since) VALUES {op['id']}->{op['dst']}:({op['since']})"
        )

    def point_read(self, i):
        self.use()
        r = self.ex(f"FETCH PROP ON Person {int(i)} YIELD Person.name AS name, Person.age AS age, Person.city AS city")
        if r.row_size() == 0:
            return None
        return {
            "name": r.column_values("name")[0].as_string(),
            "age": r.column_values("age")[0].as_int(),
            "city": r.column_values("city")[0].as_string(),
        }

    def one_hop(self, i):
        self.use()
        r = self.ex(f"GO FROM {int(i)} OVER KNOWS YIELD dst(edge) AS d")
        return [v.as_int() for v in r.column_values("d")]

    def khop_count(self, i, k):
        self.use()
        i = int(i)
        r = self.exq(
            f"GO 1 TO {int(k)} STEPS FROM {i} OVER KNOWS YIELD DISTINCT dst(edge) AS d "
            f"| YIELD $-.d AS d WHERE $-.d != {i} | YIELD count(*) AS c"
        )
        return r.column_values("c")[0].as_int()

    def shortest_path(self, a, b, d):
        self.use()
        r = self.exq(
            f"FIND SHORTEST PATH FROM {int(a)} TO {int(b)} OVER KNOWS UPTO {int(d)} STEPS YIELD path AS p "
            f"| YIELD length($-.p) AS l"
        )
        if r.row_size() == 0:
            return None
        return min(v.as_int() for v in r.column_values("l"))

    def pagerank(self, params):
        raise NotSupported("NebulaGraph PageRank needs the separate Spark-based nebula-algorithm")

    def notes(self):
        return ["single-host cluster: one metad, one storaged, one graphd in one pod sharing the CPU/memory limits",
                "heartbeat_interval_secs=2 so schema changes propagate quickly at startup (default 10)"]
