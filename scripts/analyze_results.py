"""Aggregate real, valid, complete repeats. Do not estimate missing observations."""
import argparse
import csv
from pathlib import Path
import math
import statistics
from benchmark_config import ROOT, SCENARIOS, REPEATS, read_json, safe_id, write_json

METRICS = {
    "throughput_ops_s": ("Throughput", "ops/detik"),
    "average_latency_ms": ("Average latency", "ms"),
    "p95_latency_ms": ("P95 latency", "ms"),
    "p99_latency_ms": ("P99 latency", "ms"),
    "bulk_insert_time_s": ("Bulk insert time", "detik"),
    "memory_peak_mb": ("Memori server puncak", "MB"),
    "memory_avg_mb": ("Memori server rata-rata", "MB"),
    "client_memory_peak_mb": ("Memori klien puncak (terpisah)", "MB"),
    "client_memory_avg_mb": ("Memori klien rata-rata (terpisah)", "MB"),
    "storage_data_mb": ("Storage data", "MB"),
    "storage_index_mb": ("Storage indeks", "MB"),
    "storage_total_mb": ("Storage total", "MB"),
    "query_result_count": ("Jumlah hasil per query", "dokumen"),
    "failed_ops": ("Operasi gagal", "operasi"),
    "unknown_ops": ("Status tidak diketahui", "operasi"),
    "not_attempted_ops": ("Tidak dijalankan", "operasi"),
}
COMMON = ["throughput_ops_s", "average_latency_ms", "p95_latency_ms",
          "p99_latency_ms", "memory_peak_mb", "memory_avg_mb",
          "client_memory_peak_mb", "client_memory_avg_mb",
          "failed_ops", "unknown_ops", "not_attempted_ops"]
BY_STAGE = {
    "insert": COMMON + ["bulk_insert_time_s", "storage_data_mb",
                        "storage_index_mb", "storage_total_mb"],
    "read": COMMON,
    "filter": COMMON + ["query_result_count"],
    "update": COMMON + ["storage_data_mb", "storage_index_mb", "storage_total_mb"],
}
TABLES = {"insert": 18, "read": 20, "filter": 22, "update": 24}


def csv_file(path, rows, fields):
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("NA" if row.get(k) is None else row[k]) for k in fields})


def load_run(path, database):
    run = read_json(path / "run.json")
    plan = read_json(path / "workload_plan.json")
    env = read_json(path / "environment.json")
    if run["database"] != database:
        raise ValueError("Wrong database result folder")
    from benchmark_config import digest_json
    if digest_json(plan) != run["plan_sha256"]:
        raise ValueError("Workload plan hash mismatch")
    records = []
    for stage in SCENARIOS:
        for i in range(1, REPEATS+1):
            item = read_json(path / f"{stage}_u{i}.json")
            if (not item.get("valid") or item.get("repeat") != i
                    or item.get("scenario") != stage or item.get("database") != database
                    or item.get("mode") != run["mode"]
                    or item.get("pilot") != run["pilot"]
                    or item.get("plan_sha256") != run["plan_sha256"]):
                raise ValueError(f"Invalid/mismatched repeat: {stage} U{i}")
            if item.get("acknowledged_ops") != item.get("planned_ops"):
                raise ValueError("Incomplete repeat")
            if item.get("validation_status") != "PASS":
                raise ValueError("Content validation not PASS")
            records.append(item)
    return run, plan, env, records


def sum_rows(records):
    result = []
    for stage in SCENARIOS:
        group = [r for r in records if r["scenario"] == stage]
        for key in BY_STAGE[stage]:
            vals = [r.get(key) for r in group]
            numbers = (len(vals) == REPEATS and all(
                type(v) in (int, float) and math.isfinite(v) for v in vals))
            label, unit = METRICS[key]
            notes = ""
            if not numbers:
                notes = ("No three comparable measurements; check raw storage/memory notes, "
                         "do not replace missing values with zero.")
            if key.endswith("latency_ms") and stage == "insert":
                notes = "Per batch request, not per document."
            result.append({"table": TABLES[stage], "scenario": stage,
                           "database": group[0]["database"], "mode": group[0]["mode"],
                           "metric_key": key, "metric": label, "unit": unit,
                           "U1": vals[0], "U2": vals[1], "U3": vals[2],
                           "mean": statistics.mean(vals) if numbers else None,
                           "sd_sample": statistics.stdev(vals) if numbers else None,
                           "n_available": sum(v is not None for v in vals),
                           "notes": notes})
    return result


def compare_rows(rows):
    lookup = {(r["database"], r["scenario"], r["metric_key"]): r for r in rows}
    result = []
    table_map = {"throughput_ops_s": 25, "average_latency_ms": 26,
                 "p95_latency_ms": 27, "p99_latency_ms": 27,
                 "bulk_insert_time_s": 28, "storage_data_mb": 29,
                 "storage_index_mb": 29, "storage_total_mb": 29,
                 "memory_peak_mb": 30, "memory_avg_mb": 30}
    for stage in SCENARIOS:
        for key in BY_STAGE[stage]:
            if key not in table_map:
                continue
            f = lookup.get(("firestore", stage, key))
            c = lookup.get(("couchdb", stage, key))
            if not f or not c:
                continue
            a, b = f["mean"], c["mean"]
            # Signed relative difference (Firestore - CouchDB) / CouchDB * 100.
            # Standard error bars separate; no percent if missing or denominator zero.
            delta = (a-b)/b*100 if a is not None and b not in (None, 0) else None
            result.append({"table": table_map[key], "scenario": stage, "metric_key": key,
                           "metric": METRICS[key][0], "unit": METRICS[key][1],
                           "firestore_mean": a, "firestore_sd": f["sd_sample"],
                           "couchdb_mean": b, "couchdb_sd": c["sd_sample"],
                           "difference_pct_vs_couchdb": delta,
                           "notes": "Descriptive comparison; NA if not comparable/missing."})
    return result


def stability(rows):
    result = []
    for stage in SCENARIOS:
        for db in ("firestore", "couchdb"):
            comparable = []
            for r in rows:
                if (r["scenario"] == stage and r["database"] == db
                        and r["metric_key"] in ("throughput_ops_s", "average_latency_ms",
                                                "p95_latency_ms", "p99_latency_ms",
                                                "bulk_insert_time_s")
                        and r["mean"] not in (None, 0) and r["sd_sample"] is not None):
                    comparable.append((100*r["sd_sample"]/abs(r["mean"]), r))
            if comparable:
                cv, r = max(comparable, key=lambda x: x[0])
                result.append({"scenario": stage, "database": db,
                               "metric": r["metric"], "cv_percent": cv,
                               "mean": r["mean"], "sd_sample": r["sd_sample"],
                               "cause": "Isi berdasarkan log dan bukti aktual, bukan tebakan."})
    return result


def analyze(inputs, output):
    loaded = [load_run(p, db) for db, p in inputs]
    runs = [x[0] for x in loaded]
    plan_hashes = {x["plan_sha256"] for x in runs}
    if len(plan_hashes) != 1:
        raise ValueError("Workloads differ: refuse combined analysis")
    plan = loaded[0][1]
    if any(r["pilot"] != plan["pilot"] for r in runs):
        raise ValueError("Cannot mix pilot and final results")
    out = Path(output)
    out.mkdir(parents=True, exist_ok=False)
    records = [r for x in loaded for r in x[3]]
    summaries = [r for x in loaded for r in sum_rows(x[3])]
    warnings = []
    if plan["pilot"]:
        warnings.append("PILOT ONLY — not final results; fewer than 100k documents.")
    if len(runs) < 2:
        warnings.append("Single database; final comparison still requires the other database.")
    if any(r["mode"] == "emulator" for r in runs):
        warnings.append("Firestore emulator in-memory; production performance cannot be inferred. "
                        "Physical storage not comparable.")
    if any(r["mode"] == "cloud" for r in runs):
        warnings.append("Cloud vs local differs in network and resources. End-to-end descriptive only. "
                        "No server memory or physical storage comparison.")
    if len(loaded) == 2:
        envs = [x[2] for x in loaded]
        fields = ("os", "processor", "python", "logical_cpu", "physical_cpu",
                  "docker", "compose")
        if any(envs[0].get(k) != envs[1].get(k) for k in fields) or abs(
                envs[0]["ram_total_mb"]-envs[1]["ram_total_mb"]) > 100:
            warnings.append("Environment metadata differs. Not a controlled same-machine comparison.")
        caps = [e.get("container_image_memory_nano_cpus_status") for e in envs]
        if all(caps):
            try:
                if caps[0].split("|")[1:3] != caps[1].split("|")[1:3]:
                    warnings.append("Container CPU/memory limits differ.")
            except (ValueError, IndexError):
                warnings.append("Container caps could not be compared.")
        warnings.append("Confirm same physical machine, run order, resource caps and no other load manually.")
    if not warnings:
        warnings.append("Review actual environment and error logs before interpretation.")
    raw_fields = list(records[0].keys())
    csv_file(out / "raw_repetitions.csv", records, raw_fields)
    csv_file(out / "laprak_tables_18_20_22_24.csv", summaries,
             ["table","scenario","database","mode","metric_key","metric","unit","U1","U2","U3",
              "mean","sd_sample","n_available","notes"])
    comp = compare_rows(summaries)
    csv_file(out / "laprak_tables_25_30.csv", comp,
             ["table","scenario","metric_key","metric","unit","firestore_mean","firestore_sd",
              "couchdb_mean","couchdb_sd","difference_pct_vs_couchdb","notes"])
    csv_file(out / "laprak_table_31_stability.csv", stability(summaries),
             ["scenario","database","metric","cv_percent","mean","sd_sample","cause"])
    write_json(out / "summary.json", {"plan": {k: v for k,v in plan.items()
        if not k.endswith("_ids")}, "runs": runs, "warnings": warnings,
        "summary": summaries, "comparison": comp})
    print("ANALYSIS COMPLETE:", out)
    for w in warnings:
        print("NOTE:", w)
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--firestore-run")
    p.add_argument("--couchdb-run")
    p.add_argument("--output", required=True)
    args = p.parse_args()
    inputs = []
    for db, run_id in (("firestore", args.firestore_run), ("couchdb", args.couchdb_run)):
        if run_id:
            inputs.append((db, ROOT / "results" / db / safe_id(run_id)))
    if not inputs:
        p.error("Choose at least one result run")
    analyze(inputs, ROOT / "results" / "comparison" / safe_id(args.output))


if __name__ == "__main__":
    main()
