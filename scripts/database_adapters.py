"""Database-specific operations; imports are lazy so unit tests need no credentials."""
import os
import re
from urllib.parse import quote, urlparse
from benchmark_config import BATCH, TIMEOUT, chunks


class FirestoreAdapter:
    name = "firestore"

    def __init__(self, mode, pilot, allow_cloud=False):
        from google.cloud import firestore
        from google.cloud.firestore_v1.base_query import FieldFilter
        self.firestore = firestore
        self.FieldFilter = FieldFilter
        self.mode = mode
        self.target = "reviews_bdl_k16_bench_" + ("pilot" if pilot else "full")
        if mode == "emulator":
            # Never silently fall through to production, even if ADC exists.
            os.environ["FIRESTORE_EMULATOR_HOST"] = "127.0.0.1:18080"
            self.project = "demo-bdl-k16"
            self.container = "bdl-k16-firestore-bench"
        elif mode == "cloud":
            self.project = os.environ.get("BDL_FIRESTORE_PROJECT", "").strip()
            if not allow_cloud:
                raise ValueError("Cloud operations require --allow-cloud-billing")
            if os.environ.get("FIRESTORE_EMULATOR_HOST"):
                raise ValueError("Unset FIRESTORE_EMULATOR_HOST before using cloud")
            if (not self.project or self.project.startswith("demo-")
                    or not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", self.project)):
                raise ValueError("Set BDL_FIRESTORE_PROJECT to dedicated project ID")
            self.container = None
        else:
            raise ValueError("Firestore mode must be emulator or cloud")
        self.client = firestore.Client(project=self.project, database="(default)")
        self.col = self.client.collection(self.target)

    def metadata(self):
        from importlib.metadata import version
        return {"database": self.name, "mode": self.mode, "project": self.project,
                "target": self.target, "sdk": version("google-cloud-firestore"),
                "host": "127.0.0.1:18080" if self.mode == "emulator" else "Google managed",
                "container": self.container, "index": "rating ASC, review_id ASC",
                "server_version": "record Docker image ID" if self.container else "managed"}

    def check(self):
        # Read only, no write; query target-specific collection, not unrelated data.
        n = len(list(self.col.limit(1).stream(retry=None, timeout=TIMEOUT)))
        return {"connection": "PASS", "target_has_documents": bool(n)}

    def reset(self):
        # Delete ONLY the fixed benchmark collection; never wipe project/database.
        deleted = 0
        while True:
            page = list(self.col.limit(BATCH).stream(retry=None, timeout=TIMEOUT))
            if not page:
                return deleted
            batch = self.client.batch()
            for snapshot in page:
                batch.delete(snapshot.reference)
            result = batch.commit(retry=None, timeout=TIMEOUT)
            if len(result) != len(page):
                raise RuntimeError("Incomplete reset commit")
            deleted += len(page)
            if deleted % 10000 == 0:
                print(f"  reset: {deleted} benchmark documents deleted", flush=True)

    def ensure_index(self):
        # Emulator does not enforce composites. Cloud index must be READY in console.
        self.filter(1)

    def insert(self, rows):
        batch = self.client.batch()
        for d in rows:
            batch.create(self.col.document(d["review_id"]), d)
        result = batch.commit(retry=None, timeout=TIMEOUT)
        if len(result) != len(rows):
            raise RuntimeError("Unexpected Firestore batch result count")
        return len(result)

    def read(self, key):
        snapshot = self.col.document(key).get(retry=None, timeout=TIMEOUT)
        if not snapshot.exists:
            raise KeyError("Document not found")
        d = snapshot.to_dict()
        if snapshot.id != d.get("review_id"):
            raise ValueError("Document ID mismatch")
        return d

    def filter(self, limit):
        query = (self.col.where(filter=self.FieldFilter("rating", "==", 5.0))
                 .order_by("rating").order_by("review_id").limit(limit))
        out = []
        for snapshot in query.stream(retry=None, timeout=TIMEOUT):
            d = snapshot.to_dict()
            if snapshot.id != d.get("review_id"):
                raise ValueError("Query document ID mismatch")
            out.append(d)
        return out

    def update(self, key, expected_vote):
        # Read and write are both included in the operation timer.
        ref = self.col.document(key)
        snapshot = ref.get(retry=None, timeout=TIMEOUT)
        if not snapshot.exists:
            raise KeyError("Document not found")
        d = snapshot.to_dict()
        if snapshot.id != d.get("review_id") or d["helpful_vote"] != expected_vote:
            raise ValueError("Unexpected update baseline")
        # Precondition prevents writing over concurrent changes.
        option = self.client.write_option(last_update_time=snapshot.update_time)
        ref.update({"helpful_vote": expected_vote + 1}, option=option,
                   retry=None, timeout=TIMEOUT)
        return 1

    def restore(self, rows):
        # Out-of-timer: restore original values on just the tested IDs.
        for part in chunks(rows):
            batch = self.client.batch()
            for d in part:
                batch.update(self.col.document(d["review_id"]),
                             {"helpful_vote": d["helpful_vote"]})
            result = batch.commit(retry=None, timeout=TIMEOUT)
            if len(result) != len(part):
                raise RuntimeError("Incomplete baseline restoration")

    def iter_documents(self):
        # Bounded page reads (no single long-lived stream for all 130k).
        query = self.col.order_by("__name__").limit(1000)
        cursor = None
        while True:
            current = query.start_after(cursor) if cursor else query
            page = list(current.stream(retry=None, timeout=TIMEOUT))
            for snapshot in page:
                yield snapshot.id, snapshot.to_dict()
            if len(page) < 1000:
                return
            cursor = page[-1]

    def storage(self):
        why = ("Emulator is in-memory; no comparable durable database/index file size."
               if self.mode == "emulator" else
               "Managed backend file sizes are not exposed to this script; "
               "console billing metrics are distinct estimates/aggregates.")
        return {"storage_data_mb": None, "storage_index_mb": None,
                "storage_total_mb": None, "storage_note": why}


class CouchAdapter:
    name = "couchdb"

    def __init__(self, pilot):
        import requests
        self.session = requests.Session()
        self.base = "http://127.0.0.1:15984"
        # Refuse arbitrary remote endpoints. No passwords in command or output.
        self.session.auth = (os.environ.get("COUCHDB_USER", "admin"),
                             os.environ.get("COUCHDB_PASSWORD", ""))
        if not self.session.auth[1] or self.session.auth[1].startswith("GANTI_"):
            raise ValueError("Set a real local COUCHDB_PASSWORD in .env.benchmark")
        self.mode = "local"
        self.target = "reviews_bdl_k16_bench_" + ("pilot" if pilot else "full")
        self.container = "bdl-k16-couch-bench"

    def call(self, method, path, *, obj=None, params=None, allowed=()):
        r = self.session.request(method, self.base + path, json=obj,
                                 params=params, timeout=TIMEOUT)
        if r.status_code not in allowed:
            r.raise_for_status()
        return r.status_code, r.json()

    def dbpath(self, suffix=""):
        return "/" + self.target + suffix

    def metadata(self):
        root = self.call("GET", "/")[1]
        return {"database": self.name, "mode": self.mode, "target": self.target,
                "host": self.base, "container": self.container,
                "server_version": root.get("version"),
                "index": "Mango rating ASC, review_id ASC; q=1,n=1"}

    def check(self):
        health = self.call("GET", "/_up")[1]
        if health.get("status") != "ok":
            raise RuntimeError("CouchDB health check not OK")
        code, db = self.call("GET", self.dbpath(), allowed=(404,))
        cluster = self.call("GET", "/_cluster_setup")[1]
        if cluster.get("state") not in ("single_node_enabled", "cluster_finished"):
            raise RuntimeError("CouchDB initial setup incomplete")
        return {"connection": "PASS", "health": health,
                "setup_state": cluster.get("state"),
                "target_has_documents": code != 404 and db.get("doc_count", 0) > 0}

    def reset(self):
        # Fixed benchmark-only name; original CouchDB at 5984 is untouched.
        code, _ = self.call("DELETE", self.dbpath(), allowed=(404,))
        self.call("PUT", self.dbpath(), params={"q": 1, "n": 1})
        self.call("POST", self.dbpath("/_index"), obj={
            "index": {"fields": ["rating", "review_id"]},
            "ddoc": "benchmark", "name": "rating_review_id", "type": "json",
        })
        return "database recreated" if code != 404 else "database created"

    def _row(self, d):
        return {"_id": d["review_id"], **d}

    def insert(self, rows):
        data = self.call("POST", self.dbpath("/_bulk_docs"),
                         obj={"docs": [self._row(d) for d in rows]})[1]
        if not isinstance(data, list) or len(data) != len(rows):
            raise RuntimeError("Unexpected bulk response")
        # CouchDB bulk writes are NOT atomic; inspect every result.
        successes = sum("rev" in item and "error" not in item for item in data)
        if successes != len(rows):
            raise PartialWrite(successes, len(rows))
        return successes

    def read(self, key):
        d = self.call("GET", self.dbpath("/" + quote(key, safe="")))[1]
        if d.get("_id") != d.get("review_id"):
            raise ValueError("Document ID mismatch")
        return d

    def filter(self, limit):
        obj = {"selector": {"rating": {"$eq": 5.0},
                            "review_id": {"$gte": ""}},
               "sort": [{"rating": "asc"}, {"review_id": "asc"}],
               "limit": limit, "use_index": ["_design/benchmark", "rating_review_id"],
               "allow_fallback": False, "update": True}
        response = self.call("POST", self.dbpath("/_find"), obj=obj)[1]
        if response.get("warning"):
            raise RuntimeError("Mango warning or index fallback")
        docs = response["docs"]
        if any(d.get("_id") != d.get("review_id") for d in docs):
            raise ValueError("Query document ID mismatch")
        return docs

    def ensure_index(self):
        self.filter(1)

    def update(self, key, expected_vote):
        d = self.read(key)
        if d["helpful_vote"] != expected_vote:
            raise ValueError("Unexpected update baseline")
        d["helpful_vote"] = expected_vote + 1
        result = self.call("PUT", self.dbpath("/" + quote(key, safe="")), obj=d)[1]
        if not result.get("ok"):
            raise RuntimeError("Update was not acknowledged")
        return 1

    def restore(self, rows):
        # Read latest _rev and restore only benchmark field. Outside timer.
        for original in rows:
            d = self.read(original["review_id"])
            if d["helpful_vote"] == original["helpful_vote"]:
                continue
            d["helpful_vote"] = original["helpful_vote"]
            result = self.call("PUT", self.dbpath("/" + quote(d["_id"], safe="")), obj=d)[1]
            if not result.get("ok"):
                raise RuntimeError("Restore failed")

    def iter_documents(self):
        cursor = None
        while True:
            params = {"include_docs": "true", "limit": 1000}
            if cursor is not None:
                import json
                params.update(startkey=json.dumps(cursor), skip=1)
            page = self.call("GET", self.dbpath("/_all_docs"), params=params)[1]["rows"]
            for row in page:
                if not row["id"].startswith("_design/"):
                    yield row["id"], row["doc"]
            if len(page) < 1000:
                return
            cursor = page[-1]["id"]

    def storage(self):
        # Measure database file and Mango design view file, no compaction.
        d = self.call("GET", self.dbpath())[1]
        idx = self.call("GET", self.dbpath("/_design/benchmark/_info"))[1]
        data = d.get("sizes", {}).get("file")
        index = idx.get("view_index", {}).get("sizes", {}).get("file")
        # Fail open to N/A if unavailable; never replace by JSONL bytes.
        return {"storage_data_mb": data / 1e6 if isinstance(data, int) else None,
                "storage_index_mb": index / 1e6 if isinstance(index, int) else None,
                "storage_total_mb": (data + index) / 1e6
                if isinstance(data, int) and isinstance(index, int) else None,
                "storage_note": "CouchDB db sizes.file (internal metadata included) "
                                "+ Mango view sizes.file; un-compacted physical files."}

    def cleanup(self):
        self.call("DELETE", self.dbpath(), allowed=(404,))


class PartialWrite(RuntimeError):
    def __init__(self, success, expected):
        super().__init__("CouchDB bulk partial write")
        self.success = success
        self.expected = expected


def connect(database, mode, pilot, allow_cloud=False):
    if database == "firestore":
        return FirestoreAdapter(mode, pilot, allow_cloud)
    if mode != "local":
        raise ValueError("CouchDB mode must be local")
    return CouchAdapter(pilot)
