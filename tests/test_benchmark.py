"""Offline tests: synthetic documents + fake DB, not real Firestore/CouchDB results."""
import contextlib
import copy
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from benchmark_config import (SCENARIOS, canonical, doc_digest, digest_json, make_plan,
                              write_json, read_json)
from run_benchmark import run_stage, verify_all, timed_run
from analyze_results import analyze
from generate_charts import make_charts
from measure import percentile
from database_adapters import PartialWrite


def fixture(n=2000):
    return {f"REV{i:06d}": {
        "review_id": f"REV{i:06d}", "rating": float(5 if i % 2 else 3),
        "title": "sample", "text": "synthetic text", "asin": "A", "parent_asin": "B",
        "user_id": "test", "timestamp": i, "helpful_vote": i % 10,
        "verified_purchase": True
    } for i in range(1,n+1)}


class Fake:
    container = None
    mode = "emulator"
    name = "firestore"
    target = "fake"
    def __init__(self):
        self.rows = {}
    def reset(self):
        self.rows.clear()
        return 0
    def ensure_index(self): pass
    def insert(self, rows):
        for d in rows:
            assert d["review_id"] not in self.rows
            self.rows[d["review_id"]] = copy.deepcopy(d)
        return len(rows)
    def read(self, key):
        return copy.deepcopy(self.rows[key])
    def filter(self, limit):
        return [self.read(k) for k in sorted(self.rows)
                if self.rows[k]["rating"] == 5][:limit]
    def update(self,k,v):
        assert self.rows[k]["helpful_vote"] == v
        self.rows[k]["helpful_vote"] += 1
        return 1
    def restore(self,rows):
        for d in rows:
            self.rows[d["review_id"]]["helpful_vote"] = d["helpful_vote"]
    def iter_documents(self):
        return iter((k,copy.deepcopy(v)) for k,v in self.rows.items())
    def storage(self):
        return dict(storage_data_mb=None,storage_index_mb=None,
                    storage_total_mb=None,storage_note="synthetic only")

class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.docs = fixture()
        self.plan = make_plan(self.docs, True)

    def test_plan_deterministic_and_ids(self):
        self.assertEqual(self.plan, make_plan(self.docs, True))
        self.assertEqual(len(set(self.plan["read_ids"])),100)
        self.assertFalse(set(self.plan["read_ids"]) & set(self.plan["read_warmup_ids"]))
        self.assertEqual(self.plan["filter_expected_ids"][0],"REV000001")
        self.assertEqual(self.plan["selectivity_percent"],50.0)

    def test_document_hash_and_types(self):
        d = self.docs["REV000001"]
        self.assertEqual(doc_digest(d),doc_digest({**d,"rating":5,"_id":"REV000001","_rev":"1-aa"},engine=True))
        with self.assertRaises(ValueError):
            canonical({**d,"helpful_vote":"1"})

    def test_percentile(self):
        self.assertEqual(percentile([1,2,3],.95),2.9)
        self.assertEqual(percentile([8],.99),8)
        self.assertIsNone(percentile([],.5))

    def test_full_pipeline_fake_two_databases(self):
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            base=Path(tmp)
            inputs=[]
            for name,mode in (("firestore","emulator"),("couchdb","local")):
                fake=Fake()
                fake.name=name; fake.mode=mode
                out=base/name; out.mkdir()
                write_json(out/"workload_plan.json",self.plan)
                write_json(out/"run.json", {"database":name,"mode":mode,
                           "pilot":True,"plan_sha256":digest_json(self.plan)})
                write_json(out/"environment.json",{"ram_total_mb":16000})
                for stage in SCENARIOS:
                    run_stage(fake,self.docs,self.plan,stage,out)
                    for i in (1,2,3):
                        result=read_json(out/f"{stage}_u{i}.json")
                        self.assertTrue(result["valid"])
                        self.assertEqual(result["planned_ops"],result["acknowledged_ops"])
                # All update repetitions restore exact source values.
                self.assertEqual(fake.rows,self.docs)
                inputs.append((name,out))
            aggregate=analyze(inputs,base/"analysis")
            data=read_json(aggregate/"summary.json")
            self.assertEqual(len(data["runs"]),2)
            self.assertTrue(all(r["mean"] is None for r in data["summary"]
                                if r["metric_key"]=="storage_total_mb"))
            make_charts(data,base/"figures")
            self.assertEqual(len(list((base/"figures").glob("*.png"))),8)

    def test_validation_rejects_corrupt_value(self):
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            fake=Fake()
            fake.rows=copy.deepcopy(self.docs)
            fake.rows["REV000001"]["text"]="different"
            out=Path(tmp)/"validation.json"
            with self.assertRaises(RuntimeError):
                verify_all(fake,self.docs,out)
            self.assertEqual(read_json(out)["status"],"FAIL")

    def test_partial_write_preserved_and_invalid(self):
        class Partial(Fake):
            def insert(self, rows):
                raise PartialWrite(17,len(rows))
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                timed_run(Partial(),self.docs,self.plan,"insert",1,Path(tmp))
            m=read_json(Path(tmp)/"insert_u1.json")
            self.assertFalse(m["valid"])
            self.assertEqual(m["acknowledged_ops"],17)
            self.assertEqual(m["failed_ops"],483)
            self.assertEqual(m["not_attempted_ops"],1500)

if __name__=="__main__":
    unittest.main()
