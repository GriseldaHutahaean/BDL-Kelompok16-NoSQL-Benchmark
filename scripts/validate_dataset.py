import json
import hashlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

DATASET = ROOT / "dataset/processed/reviews_130k.jsonl"
MANIFEST = ROOT / "results/dataset_manifest.json"
OUTPUT = ROOT / "results/dataset_validation.json"

EXPECTED_RECORDS = 130000

SCHEMA = {
    "review_id": str,
    "rating": float,
    "title": str,
    "text": str,
    "asin": str,
    "parent_asin": str,
    "user_id": str,
    "timestamp": int,
    "helpful_vote": int,
    "verified_purchase": bool
}

ids = set()
total = 0
rating_5 = 0
schema_errors = 0
type_errors = 0
max_record_bytes = 0

with DATASET.open("rb") as file:
    for line in file:
        doc = json.loads(line)

        total += 1
        ids.add(doc["review_id"])

        if set(doc.keys()) != set(SCHEMA.keys()):
            schema_errors += 1

        if any(
            type(doc.get(field)) is not expected_type
            for field, expected_type in SCHEMA.items()
        ):
            type_errors += 1

        if doc["rating"] == 5.0:
            rating_5 += 1

        max_record_bytes = max(
            max_record_bytes, len(line)
        )

with DATASET.open("rb") as file:
    sha256 = hashlib.file_digest(
        file, "sha256"
    ).hexdigest()

manifest = json.loads(
    MANIFEST.read_text(encoding="utf-8")
)

checksum_match = (
    sha256 == manifest["processed_sha256"]
)

passed = (
    total == EXPECTED_RECORDS
    and len(ids) == EXPECTED_RECORDS
    and schema_errors == 0
    and type_errors == 0
    and checksum_match
)

report = {
    "total_records": total,
    "unique_ids": len(ids),
    "duplicate_ids": total - len(ids),
    "attribute_count": len(SCHEMA),
    "schema_errors": schema_errors,
    "type_errors": type_errors,
    "rating_5_records": rating_5,
    "query_selectivity_percent": round(
        rating_5 / total * 100, 4
    ),
    "max_record_bytes": max_record_bytes,
    "dataset_size_bytes": DATASET.stat().st_size,
    "sha256": sha256,
    "checksum_match": checksum_match,
    "validation_status": "PASS" if passed else "FAIL"
}

OUTPUT.write_text(
    json.dumps(report, indent=2),
    encoding="utf-8"
)

print("=== DATASET VALIDATION ===")
print(json.dumps(report, indent=2))

if not passed:
    raise SystemExit("Validasi dataset gagal.")
