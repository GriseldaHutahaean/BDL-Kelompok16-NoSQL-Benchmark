"""Shared benchmark protocol. Do not change parameters for only one database."""
from pathlib import Path
import hashlib
import json
import random
import re
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
DATASET = ROOT / "dataset/processed/reviews_130k.jsonl"
RAW = ROOT / "dataset/raw/All_Beauty.jsonl.gz"
RAW_HASH = "ee00e66835567c3f12fde6a482f8d7055c22cac2d0924f677263affdd8a0e349"
DATASET_HASH = "dee9036f9480e23c38fc9d37c0e30317ee695be0d36449b2c8c317181e981cc3"
DATASET_SIZE = 55922730
TARGET = 130000
SEED = 42
BATCH = 500
REPEATS = 3
QUERY_LIMIT = 100
POLL_SECONDS = 0.1
TIMEOUT = 120
SCENARIOS = ("insert", "read", "filter", "update")
FIELDS = {
    "review_id": str, "rating": float, "title": str, "text": str,
    "asin": str, "parent_asin": str, "user_id": str, "timestamp": int,
    "helpful_vote": int, "verified_purchase": bool,
}


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def sha256(path):
    with Path(path).open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def canonical(doc, *, engine=False):
    """CouchDB may serialize integral JSON numbers as ints; normalize rating only."""
    d = dict(doc)
    if engine:
        d.pop("_id", None)
        d.pop("_rev", None)
        if type(d.get("rating")) in (int, float):
            d["rating"] = float(d["rating"])
    if set(d) != set(FIELDS):
        raise ValueError("Unexpected document fields")
    if any(type(d[k]) is not t for k, t in FIELDS.items()):
        raise ValueError("Unexpected field type")
    return json.dumps(d, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def doc_digest(doc, *, engine=False):
    return hashlib.sha256(canonical(doc, engine=engine)).hexdigest()


def digest_json(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True,
                                     separators=(",", ":")).encode()).hexdigest()


def write_json(path, obj):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(obj, indent=2, ensure_ascii=False,
                                    allow_nan=False) + "\n", encoding="utf-8")


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def safe_id(value):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,49}", value):
        raise ValueError("run-id: 1–50 letters, digits, underscore or dash")
    return value


def load_dataset(pilot=False):
    if not DATASET.is_file():
        raise ValueError(f"Dataset not found: {DATASET}")
    actual = sha256(DATASET)
    if actual != DATASET_HASH or DATASET.stat().st_size != DATASET_SIZE:
        raise ValueError("Dataset differs from Griselda's checksum/size. STOP. "
                         "Copy her original processed JSONL or exact scripts.")
    docs = {}
    rating5 = 0
    with DATASET.open("r", encoding="utf-8") as f:
        for i, line in enumerate(f, 1):
            d = json.loads(line)
            canonical(d)
            key = d["review_id"]
            if key != f"REV{i:06d}" or key in docs:
                raise ValueError(f"Unexpected or duplicate ID at line {i}")
            docs[key] = d
            rating5 += d["rating"] == 5.0
    if len(docs) != TARGET or rating5 != 78137:
        raise ValueError("Dataset count/rating distribution differs from reference")
    if pilot:
        docs = dict(list(docs.items())[:2000])
    return docs


def make_plan(docs, pilot=False):
    ids = sorted(docs)
    read_count, warm_count, queries, q_warm = (100, 20, 10, 2) if pilot else (1000, 100, 100, 5)
    drawn = random.Random(SEED).sample(ids, read_count + warm_count)
    rating_ids = sorted(k for k, d in docs.items() if d["rating"] == 5.0)
    if len(rating_ids) < QUERY_LIMIT:
        raise ValueError("Not enough query matches")
    return {
        "protocol_version": "k16-v1",
        "dataset_sha256": DATASET_HASH,
        "pilot": pilot, "records": len(docs), "seed": SEED,
        "batch": BATCH, "concurrency": 1, "repeats": REPEATS,
        "read_ids": drawn[:read_count], "read_warmup_ids": drawn[read_count:],
        "update_ids": drawn[:read_count], "filter_rating": 5.0,
        "filter_limit": QUERY_LIMIT, "filter_queries": queries,
        "filter_warmup": q_warm, "filter_order": ["rating ASC", "review_id ASC"],
        "filter_expected_ids": rating_ids[:QUERY_LIMIT],
        "rating_5_records": len(rating_ids),
        "selectivity_percent": round(len(rating_ids) / len(docs) * 100, 4),
    }


def chunks(items, size=BATCH):
    for i in range(0, len(items), size):
        yield items[i:i + size]
