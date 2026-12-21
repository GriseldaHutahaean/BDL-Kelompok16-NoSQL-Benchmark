import gzip
import json
import random
import hashlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

RAW = ROOT / "dataset/raw/All_Beauty.jsonl.gz"
OUTPUT = ROOT / "dataset/processed/reviews_130k.jsonl"
MANIFEST = ROOT / "results/dataset_manifest.json"

TARGET = 130000
SEED = 42

FIELDS = [
    "rating", "title", "text", "asin", "parent_asin",
    "user_id", "timestamp", "helpful_vote",
    "verified_purchase"
]


def valid_record(doc):
    if not isinstance(doc, dict):
        return False

    if not all(field in doc for field in FIELDS):
        return False

    if not all(
        isinstance(doc[field], str)
        for field in [
            "title", "text", "asin",
            "parent_asin", "user_id"
        ]
    ):
        return False

    return (
        bool(doc["text"].strip())
        and type(doc["rating"]) in (int, float)
        and 1 <= doc["rating"] <= 5
        and type(doc["timestamp"]) is int
        and type(doc["helpful_vote"]) is int
        and doc["helpful_vote"] >= 0
        and type(doc["verified_purchase"]) is bool
    )


def checksum(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


print("=== DATASET PREPROCESSING ===")

eligible = []
total = 0

# Tahap 1: Validasi dataset asli
with gzip.open(RAW, "rt", encoding="utf-8") as file:
    for line_number, line in enumerate(file):
        if not line.strip():
            continue

        total += 1

        try:
            doc = json.loads(line)
        except json.JSONDecodeError:
            continue

        if valid_record(doc):
            eligible.append(line_number)

if len(eligible) < TARGET:
    raise ValueError("Jumlah record valid tidak mencukupi.")

# Tahap 2: Pengambilan sampel acak tanpa penggantian
selected = set(
    random.Random(SEED).sample(eligible, TARGET)
)

# Tahap 3: Normalisasi dan pembuatan ID
OUTPUT.parent.mkdir(parents=True, exist_ok=True)
MANIFEST.parent.mkdir(parents=True, exist_ok=True)

count = 0

with gzip.open(RAW, "rt", encoding="utf-8") as source:
    with OUTPUT.open(
        "w", encoding="utf-8", newline="\n"
    ) as result:

        for line_number, line in enumerate(source):
            if line_number not in selected:
                continue

            original = json.loads(line)
            count += 1

            doc = {
                "review_id": f"REV{count:06d}",
                **{field: original[field] for field in FIELDS}
            }

            doc["rating"] = float(doc["rating"])
            doc["title"] = doc["title"].strip()
            doc["text"] = doc["text"].strip()

            result.write(
                json.dumps(doc, ensure_ascii=False) + "\n"
            )

assert count == TARGET

# Tahap 4: Pencatatan hasil
report = {
    "dataset": "Amazon Reviews 2023 - All Beauty",
    "raw_records": total,
    "valid_records": len(eligible),
    "invalid_records": total - len(eligible),
    "processed_records": count,
    "attributes": ["review_id"] + FIELDS,
    "attribute_count": len(FIELDS) + 1,
    "seed": SEED,
    "raw_size_bytes": RAW.stat().st_size,
    "processed_size_bytes": OUTPUT.stat().st_size,
    "raw_sha256": checksum(RAW),
    "processed_sha256": checksum(OUTPUT)
}

MANIFEST.write_text(
    json.dumps(report, indent=2),
    encoding="utf-8"
)

print(json.dumps(report, indent=2))
print("\nPreprocessing berhasil!")
print(f"File output: {OUTPUT}")
