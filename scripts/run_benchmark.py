"""Windows CMD entry point for Firestore and CouchDB. No fabricated results."""
import argparse
import csv
import math
import os
from pathlib import Path
import sys
import time

from benchmark_config import (ROOT, BATCH, REPEATS, SCENARIOS, chunks, doc_digest,
                              digest_json, load_dataset, make_plan, read_json,
                              safe_id, utcnow, write_json)
from database_adapters import connect, PartialWrite
from measure import Monitor, environment, stats


def verify_document(actual, expected, *, couch=False):
    if doc_digest(actual, engine=couch) != doc_digest(expected):
        raise ValueError("Document values/types differ from source")


def verify_all(adapter, docs, output):
    """Full comparison of 10 logical fields and IDs, excluding only Couch metadata."""
    seen = set()
    mismatches = missing = extras = duplicates = 0
    example_ids = []
    # Order-independent content fingerprint computed from sorted (ID, digest).
    pairs = {}
    for k, d in adapter.iter_documents():
        if k in seen:
            duplicates += 1
        seen.add(k)
        if k not in docs:
            extras += 1
            continue
        try:
            actual = doc_digest(d, engine=(adapter.name == "couchdb"))
            pairs[k] = actual
            if actual != doc_digest(docs[k]):
                mismatches += 1
                if len(example_ids) < 5:
                    example_ids.append(k)
        except (TypeError, ValueError, KeyError):
            mismatches += 1
            if len(example_ids) < 5:
                example_ids.append(k)
        if len(seen) % 20000 == 0:
            print(f"  verification: {len(seen)} unique IDs", flush=True)
    missing = len(set(docs) - seen)
    expected_fp = digest_json(sorted((k, doc_digest(d)) for k, d in docs.items()))
    actual_fp = digest_json(sorted(pairs.items()))
    passed = not any((mismatches, missing, extras, duplicates)) and actual_fp == expected_fp
    result = {"expected_documents": len(docs), "actual_unique_ids": len(seen),
              "mismatches": mismatches, "missing": missing, "extra": extras,
              "duplicate_ids": duplicates, "mismatch_examples": example_ids,
              "source_logical_sha256": expected_fp, "database_logical_sha256": actual_fp,
              "status": "PASS" if passed else "FAIL", "utc": utcnow()}
    write_json(output, result)
    print(f"  validation {result['status']}: {len(seen)}/{len(docs)} documents, "
          f"mismatches={mismatches}, missing={missing}, extra={extras}", flush=True)
    if not passed:
        raise RuntimeError("Database content validation FAIL")
    return result


def check_query(adapter, docs, plan):
    result = adapter.filter(plan["filter_limit"])
    if [d.get("review_id") for d in result] != plan["filter_expected_ids"]:
        raise ValueError("Query IDs / result order differ from expected 100")
    for d in result:
        verify_document(d, docs[d["review_id"]], couch=(adapter.name == "couchdb"))
    return result


def check_values(adapter, rows, increment=0):
    for d in rows:
        expected = {**d, "helpful_vote": d["helpful_vote"] + increment}
        verify_document(adapter.read(d["review_id"]), expected, couch=(adapter.name == "couchdb"))


def timed_run(adapter, docs, plan, stage, repeat, out):
    stem = out / f"{stage}_u{repeat}"
    # Precondition and warm-up outside all timing.
    all_rows = list(docs.values())
    update_rows = [docs[k] for k in plan["update_ids"]]
    if stage == "insert":
        print(f"  reset isolated target: {adapter.reset()}", flush=True)
        adapter.ensure_index()  # Cloud must have ready index before any measured loads.
        operations = list(chunks(all_rows))
        expected_ops = len(docs)
        def perform(batch):
            return adapter.insert(batch), None
    elif stage == "read":
        for key in plan["read_warmup_ids"]:
            verify_document(adapter.read(key), docs[key], couch=(adapter.name == "couchdb"))
        operations = plan["read_ids"]
        expected_ops = len(operations)
        def perform(key):
            actual = adapter.read(key)
            return 1, actual
    elif stage == "filter":
        for _ in range(plan["filter_warmup"]):
            check_query(adapter, docs, plan)
        operations = list(range(plan["filter_queries"]))
        expected_ops = len(operations)
        def perform(_):
            actual = adapter.filter(plan["filter_limit"])
            return 1, actual
    elif stage == "update":
        # Verify exact original values before each measured repeat.
        check_values(adapter, update_rows)
        operations = plan["update_ids"]
        expected_ops = len(operations)
        def perform(key):
            return adapter.update(key, docs[key]["helpful_vote"]), None
    else:
        raise ValueError("Unknown stage")

    print(f"{adapter.name.upper()} | {stage.upper()} | U{repeat} | "
          f"planned={expected_ops} | start", flush=True)
    monitor = Monitor(adapter.container)
    event_rows = []
    latencies = []
    successes = failed = unknown = 0
    query_counts = []
    retained_responses = []
    failure = None
    start_utc = utcnow()
    monitor.start()
    start = time.perf_counter()
    try:
        for i, item in enumerate(operations, 1):
            count = len(item) if stage == "insert" else 1
            t0 = time.perf_counter()
            latency = None
            try:
                completed, response = perform(item)
                latency = (time.perf_counter() - t0) * 1000
                # Keep responses for post-timer correctness check. No network
                # or full-content hashing for verification in timed loop.
                if completed != count:
                    raise RuntimeError("Unexpected acknowledgement count")
                if stage in ("read", "filter"):
                    retained_responses.append((item, response))
                    if stage == "filter":
                        query_counts.append(len(response))
                successes += completed
                latencies.append(latency)
                event_rows.append((i, count, completed, 0, 0, latency, "OK", ""))
            except PartialWrite as e:
                latency = (time.perf_counter() - t0)*1000
                successes += e.success
                failed += count - e.success
                failure = type(e).__name__
                event_rows.append((i, count, e.success, count-e.success, 0,
                                   latency, "PARTIAL", failure))
                break
            except Exception as e:
                latency = latency if latency is not None else (time.perf_counter()-t0)*1000
                # Mutation timeout/failure may have committed despite absent ACK.
                if stage in ("insert", "update"):
                    unknown += count
                    event_rows.append((i, count, 0, 0, count, latency,
                                       "UNKNOWN", type(e).__name__))
                else:
                    failed += count
                    event_rows.append((i, count, 0, count, 0, latency,
                                       "FAILED", type(e).__name__))
                failure = type(e).__name__
                break
            step = 20 if stage == "insert" else (25 if stage == "filter" else 100)
            if i % step == 0 or i == len(operations):
                print(f"  {i}/{len(operations)} requests; acknowledged={successes}",
                      flush=True)
    except KeyboardInterrupt:
        failure = "KeyboardInterrupt"
        if stage in ("insert", "update"):
            outstanding = len(item) if stage == "insert" else 1
            unknown += outstanding
        else:
            failed += 1
    finally:
        end = time.perf_counter()
        duration = end - start
        mem = monitor.finish(end, stem.with_name(stem.name + "_memory.csv"), measured_start=start)
        with stem.with_name(stem.name + "_events.csv").open(
                "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["request_no", "logical_ops", "acknowledged",
                             "failed", "unknown", "latency_ms", "status", "error_type"])
            writer.writerows(event_rows)

    storage = {"storage_data_mb": None, "storage_index_mb": None,
               "storage_total_mb": None, "storage_note": "Not applicable to this scenario"}
    validation_status = "NOT_RUN"
    post_error = None
    if not failure and successes == expected_ops:
        try:
            if stage == "insert":
                # Materialize lazy CouchDB index; Firestore cloud index writes
                # happen on commit. Build/verification not in timed load.
                t_index = time.perf_counter()
                check_query(adapter, docs, plan)
                index_warm_s = time.perf_counter() - t_index
                verify_all(adapter, docs, stem.with_name(stem.name + "_validation.json"))
                validation_status = "PASS"
            elif stage == "update":
                check_values(adapter, update_rows, increment=1)
                check_query(adapter, {**docs, **{
                    d["review_id"]: {**d, "helpful_vote": d["helpful_vote"] + 1}
                    for d in update_rows}}, plan)
                validation_status = "PASS"
            elif stage == "read":
                for key, response in retained_responses:
                    verify_document(response, docs[key], couch=(adapter.name == "couchdb"))
                validation_status = "PASS"
            elif stage == "filter":
                for _, response in retained_responses:
                    if [d.get("review_id") for d in response] != plan["filter_expected_ids"]:
                        raise ValueError("Filter results/order mismatch")
                    for d in response:
                        verify_document(d, docs[d["review_id"]], couch=(adapter.name == "couchdb"))
                validation_status = "PASS"
        except Exception as e:
            post_error = type(e).__name__
            validation_status = "FAIL"
        if stage in ("insert", "update") and validation_status == "PASS":
            try:
                storage = adapter.storage()
            except Exception as e:
                storage["storage_note"] = "Storage metric unavailable: " + type(e).__name__
    restore_status = "NOT_APPLICABLE"
    if stage == "update":
        # Attempt to undo even partial/unknown changes to our fixed test IDs.
        try:
            adapter.restore(update_rows)
            check_values(adapter, update_rows)
            restore_status = "PASS"
        except Exception as e:
            restore_status = "FAIL:" + type(e).__name__
            post_error = post_error or type(e).__name__

    valid = (not failure and not post_error and successes == expected_ops
             and validation_status == "PASS"
             and (stage != "update" or restore_status == "PASS"))
    record = {
        "database": adapter.name, "mode": adapter.mode, "scenario": stage,
        "repeat": repeat, "pilot": plan["pilot"], "plan_sha256": digest_json(plan),
        "started_utc": start_utc, "finished_utc": utcnow(),
        "latency_unit": "batch_request" if stage == "insert" else "logical_operation",
        "planned_ops": expected_ops, "acknowledged_ops": successes,
        "failed_ops": failed, "unknown_ops": unknown,
        "not_attempted_ops": max(0, expected_ops-successes-failed-unknown),
        "measured_requests": len(event_rows), "latency_samples": len(latencies),
        "elapsed_s": duration, "throughput_ops_s": successes/duration if duration else None,
        "bulk_insert_time_s": duration if stage == "insert" else None,
        **stats(latencies), **mem, **storage,
        "query_result_count": query_counts[0] if query_counts else None,
        "index_warm_seconds": locals().get("index_warm_s"),
        "validation_status": validation_status, "restore_status": restore_status,
        "error_type": failure or post_error, "valid": bool(valid),
    }
    write_json(stem.with_suffix(".json"), record)
    print(f"  U{repeat} | {'PASS' if valid else 'INVALID'} | "
          f"{successes}/{expected_ops} acknowledged | {duration:.3f} s | "
          f"{record['throughput_ops_s']:.2f} ops/s | "
          f"mean={record['average_latency_ms']} ms | "
          f"P95={record['p95_latency_ms']} ms | P99={record['p99_latency_ms']} ms",
          flush=True)
    if not valid:
        raise RuntimeError("Invalid repetition recorded; stop. Inspect result JSON "
                           "and use new run-id after resolving issue.")
    return record


def run_stage(adapter, docs, plan, stage, out):
    for repeat in range(1, REPEATS + 1):
        if (out / f"{stage}_u{repeat}.json").exists():
            raise ValueError("Result exists; choose new run-id (never overwrite results)")
        try:
            timed_run(adapter, docs, plan, stage, repeat, out)
        except Exception as e:
            failure_path = out / f"{stage}_u{repeat}_stop.json"
            write_json(failure_path, {"scenario": stage, "repeat": repeat,
                                      "error_type": type(e).__name__,
                                      "utc": utcnow(), "status": "STOP"})
            raise


def require_stage(out, stage, plan_hash):
    for repeat in range(1, REPEATS+1):
        p = out / f"{stage}_u{repeat}.json"
        if not p.exists():
            raise ValueError(f"Finish stage {stage} first with same run-id")
        obj = read_json(p)
        if not obj.get("valid") or obj.get("plan_sha256") != plan_hash:
            raise ValueError(f"Invalid/foreign prerequisite {p.name}")


def load_couch_env():
    """Read two explicit local keys only. Never print environment/password."""
    path = ROOT / ".env.benchmark"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            key, sep, value = line.partition("=")
            if sep and key.strip() in ("COUCHDB_USER", "COUCHDB_PASSWORD"):
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def main():
    a = argparse.ArgumentParser(description=__doc__)
    a.add_argument("--db", required=True, choices=("firestore", "couchdb"))
    a.add_argument("--mode", required=True, choices=("emulator", "cloud", "local"))
    a.add_argument("--stage", choices=("check", "validate", "cleanup", "all", *SCENARIOS),
                   default="check")
    a.add_argument("--run-id", default="k16-full-01")
    a.add_argument("--pilot", action="store_true")
    a.add_argument("--confirm-reset", action="store_true",
                   help="Permit reset/deletion of isolated benchmark target only")
    a.add_argument("--emulator-approved", action="store_true",
                   help="Full emulator experiment only after lecturer approval")
    a.add_argument("--allow-cloud-billing", action="store_true")
    args = a.parse_args()
    safe_id(args.run_id)
    if args.mode == "emulator" and not args.pilot and args.stage not in ("check", "cleanup")             and not args.emulator_approved:
        a.error("Full emulator experiment needs lecturer approval; "
                "use --emulator-approved only after confirmed.")
    if args.stage in ("insert", "all", "cleanup") and not args.confirm_reset:
        a.error("--confirm-reset required: only isolated benchmark collection/database is reset")
    if args.db == "couchdb":
        load_couch_env()
    adapter = connect(args.db, args.mode, args.pilot, args.allow_cloud_billing)
    check = adapter.check()
    print("CONNECTION:", check, flush=True)
    print("TARGET:", adapter.metadata(), flush=True)
    if args.stage == "check":
        return
    if args.stage == "cleanup":
        if args.db == "firestore":
            print("Benchmark documents deleted:", adapter.reset(), flush=True)
        else:
            adapter.cleanup()
            print("Benchmark database deleted.", flush=True)
        return

    docs = load_dataset(args.pilot)
    plan = make_plan(docs, args.pilot)
    plan_hash = digest_json(plan)
    out = ROOT / "results" / args.db / args.run_id
    out.mkdir(parents=True, exist_ok=True)
    meta = adapter.metadata()
    run_info = {"protocol": "k16-v1", "database": args.db, "mode": args.mode,
                "pilot": args.pilot, "target": adapter.target,
                "plan_sha256": plan_hash, "adapter": meta,
                "run_id": args.run_id}
    if (out / "run.json").exists():
        if read_json(out / "run.json") != run_info:
            raise ValueError("Run ID already belongs to another environment/workload")
    elif args.stage not in ("insert", "all"):
        raise ValueError("Begin with insert")
    else:
        write_json(out / "run.json", run_info)
        write_json(out / "workload_plan.json", plan)
        write_json(out / "environment.json", environment(adapter))

    # Do not accidentally benchmark on the other engine's concurrently running
    # container: check Docker status, only for local runs (cloud explicitly different).
    if adapter.container:
        other = "bdl-k16-couch-bench" if args.db == "firestore" else "bdl-k16-firestore-bench"
        from measure import server_info
        state = server_info(other)
        if state and state.split("|")[-1] == "running":
            raise ValueError("Stop other benchmark container before timing")
        from measure import cmd_output
        if cmd_output(["docker", "inspect", "--format",
                       "{{.State.Status}}", "couchdb-bdl"]) == "running":
            raise ValueError("Stop original couchdb-bdl temporarily before benchmark")
    if adapter.container:
        current = server_info(adapter.container)
        previous = read_json(out / "environment.json").get("container_image_memory_nano_cpus_status")
        if not current or not previous or current != previous:
            raise ValueError("Container image/resource/status differs from run metadata; use a new run-id")
    print("PLAN:", plan_hash, "| records:", len(docs),
          "| pilot:", args.pilot, flush=True)
    if args.stage == "validate":
        require_stage(out, "insert", plan_hash)
        stamp = utcnow().replace(":", "-")
        verify_all(adapter, docs, out / f"manual_validation_{stamp}.json")
        return
    stages = SCENARIOS if args.stage == "all" else (args.stage,)
    # Enforce run order, avoid reusing a run after partial/failed stage.
    for stage in stages:
        for prior in SCENARIOS[:SCENARIOS.index(stage)]:
            require_stage(out, prior, plan_hash)
        if any(out.glob(f"{stage}_u*.json")):
            raise ValueError("Stage already started; use new run-id to rerun complete experiment")
        run_stage(adapter, docs, plan, stage, out)
    print("FINISHED. Results:", out, flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Avoid printing credential-bearing exception bodies. Error details are
        # limited to safe class names; known precondition messages are controlled.
        if type(exc) in (ValueError, RuntimeError, FileNotFoundError):
            print(f"STOP: {exc}", file=sys.stderr)
        else:
            print(f"STOP: {type(exc).__name__}. Check configuration or server logs; "
                  "do not share credentials.", file=sys.stderr)
        sys.exit(1)
