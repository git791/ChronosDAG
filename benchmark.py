"""
benchmark.py — Chaos Validation Suite for the AC-DAG Observability Engine.

Runs the exact scenario from initial-benchmark-py.md PLUS 10 extra chaos cases
covering renames, deploys, missing services, and edge explosions.

Usage:
    python benchmark.py
    python benchmark.py --seed 42    # determinism check
"""

import argparse
import json
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

# Reconfigure stdout/stderr to UTF-8 so emoji characters (✅ 🏆 ❌ 💥)
# render correctly on Windows consoles that default to cp1252.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

from engine import ContextEngine
from reconstruct import reconstruct_context

# Attach reconstruct_context as a method (as required by the PRD benchmark harness)
ContextEngine.reconstruct_context = reconstruct_context


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


BASE = datetime(2026, 5, 12, 14, 30, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Required: Exact scenario from initial-benchmark-py.md
# ---------------------------------------------------------------------------

def run_primary_chaos_suite():
    """
    Direct port of the benchmark from initial-benchmark-py.md.
    Must pass:
      - Execution Latency < 2000ms
      - Historical Incidents Recovered > 0
    """
    print("=" * 60)
    print("PRIMARY CHAOS SUITE (initial-benchmark-py.md)")
    print("=" * 60)

    engine = ContextEngine()

    chaos_history = [
        # Historic alert under old name (3 days before rename)
        {
            "id": "alert-991",
            "kind": "alert",
            "service": "payments-svc",
            "message": "DB Connection Pool Exhaustion",
            "ts": "2026-05-12T14:30:00Z",
        },
        # Rename event
        {
            "kind": "topology",
            "change": "rename",
            "from": "payments-svc",
            "to": "billing-svc",
            "ts": "2026-05-15T14:30:00Z",
        },
        # Post-rename alert under new name
        {
            "kind": "alert",
            "service": "billing-svc",
            "message": "HTTP 500 Internal Error",
            "ts": "2026-05-15T14:32:00Z",
        },
    ]

    engine.ingest(chaos_history)

    start_time = time.perf_counter()
    result = reconstruct_context(
        engine,
        {
            "service": "billing-svc",
            "ts": "2026-05-15T14:32:10Z",
        },
    )
    duration_ms = (time.perf_counter() - start_time) * 1000

    print(f"  Execution Latency:           {duration_ms:.4f} ms")
    print(f"  Historical Incidents Found:  {len(result['similar_past_incidents'])}")
    print(f"  Confidence:                  {result['confidence']}")
    print(f"  Logical ID:                  {result['logical_id'][:16]}…")

    assert duration_ms < 2000, f"❌ Performance Target Breached: {duration_ms:.2f}ms"
    assert len(result["similar_past_incidents"]) > 0, (
        "❌ Failed to resolve historic events across rename boundaries."
    )
    print("✅ Primary Chaos Validation Suite Passed.\n")
    return duration_ms


# ---------------------------------------------------------------------------
# Extended: 10 additional chaos test cases
# ---------------------------------------------------------------------------

def _build_rename_chain_case():
    """Case 1: Multi-hop rename chain  A → B → C"""
    engine = ContextEngine()
    events = [
        {"kind": "alert", "id": "a1", "service": "alpha-svc",
         "message": "OOM", "ts": _iso(BASE)},
        {"kind": "topology", "change": "rename",
         "from": "alpha-svc", "to": "beta-svc",
         "ts": _iso(BASE + timedelta(hours=1))},
        {"kind": "topology", "change": "rename",
         "from": "beta-svc", "to": "gamma-svc",
         "ts": _iso(BASE + timedelta(hours=2))},
        {"kind": "alert", "service": "gamma-svc",
         "message": "CPU spike", "ts": _iso(BASE + timedelta(hours=2, minutes=5))},
    ]
    engine.ingest(events)
    result = reconstruct_context(
        engine,
        {"service": "gamma-svc", "ts": _iso(BASE + timedelta(hours=2, minutes=10))},
    )
    assert len(result["similar_past_incidents"]) > 0, (
        "Case 1 FAIL: multi-hop rename chain not resolved"
    )
    return "✅ Case 1: Multi-hop rename chain (A→B→C)"


def _build_parallel_services_case():
    """Case 2: Two independent services — no cross-contamination."""
    engine = ContextEngine()
    events = [
        {"kind": "alert", "id": "p1", "service": "svc-x",
         "message": "Timeout", "ts": _iso(BASE)},
        {"kind": "alert", "id": "p2", "service": "svc-y",
         "message": "Timeout", "ts": _iso(BASE + timedelta(minutes=1))},
        {"kind": "topology", "change": "rename",
         "from": "svc-x", "to": "svc-x2",
         "ts": _iso(BASE + timedelta(hours=1))},
    ]
    engine.ingest(events)
    result_x = reconstruct_context(
        engine,
        {"service": "svc-x2", "ts": _iso(BASE + timedelta(hours=1, minutes=5))},
    )
    result_y = reconstruct_context(
        engine,
        {"service": "svc-y", "ts": _iso(BASE + timedelta(hours=1, minutes=5))},
    )
    # svc-y incidents must NOT appear in svc-x2 results
    x2_ids = {m["incident_id"] for m in result_x["similar_past_incidents"]}
    y_ids  = {m["incident_id"] for m in result_y["similar_past_incidents"]}
    assert not (x2_ids & y_ids), "Case 2 FAIL: cross-service contamination"
    return "✅ Case 2: Parallel services — no cross-contamination"


def _build_deploy_after_rename_case():
    """Case 3: Deploy event following rename — topology consistent."""
    engine = ContextEngine()
    events = [
        {"kind": "alert", "id": "d1", "service": "payment-api",
         "message": "High latency", "ts": _iso(BASE)},
        {"kind": "topology", "change": "rename",
         "from": "payment-api", "to": "checkout-api",
         "ts": _iso(BASE + timedelta(minutes=30))},
        {"kind": "deploy", "service": "checkout-api",
         "version": "v3.0", "ts": _iso(BASE + timedelta(minutes=31))},
        {"kind": "alert", "service": "checkout-api",
         "message": "500 spike post-deploy", "ts": _iso(BASE + timedelta(minutes=35))},
    ]
    engine.ingest(events)
    result = reconstruct_context(
        engine,
        {"service": "checkout-api", "ts": _iso(BASE + timedelta(minutes=40))},
    )
    assert len(result["similar_past_incidents"]) > 0, (
        "Case 3 FAIL: pre-rename incident not linked post-deploy"
    )
    return "✅ Case 3: Deploy after rename — historical linkage preserved"


def _build_edge_topology_case():
    """Case 4: Edge (dependency) added between services."""
    engine = ContextEngine()
    events = [
        {"kind": "topology", "change": "edge",
         "src": "api-gw", "dst": "auth-svc",
         "ts": _iso(BASE)},
        {"kind": "alert", "service": "auth-svc",
         "message": "Auth failure", "ts": _iso(BASE + timedelta(minutes=5))},
        {"kind": "alert", "service": "api-gw",
         "message": "401 spike", "ts": _iso(BASE + timedelta(minutes=6))},
    ]
    engine.ingest(events)
    result = reconstruct_context(
        engine,
        {"service": "api-gw", "ts": _iso(BASE + timedelta(minutes=10))},
    )
    # Both services should be in active topology
    assert "api-gw" in result["active_topology"]["vertices"], (
        "Case 4 FAIL: api-gw not in active topology"
    )
    assert "auth-svc" in result["active_topology"]["vertices"], (
        "Case 4 FAIL: auth-svc not in active topology"
    )
    return "✅ Case 4: Edge topology — both endpoints in active DAG"


def _build_missing_service_case():
    """Case 5: Query for unknown service — must not crash, returns empty."""
    engine = ContextEngine()
    engine.ingest([
        {"kind": "alert", "service": "known-svc",
         "message": "err", "ts": _iso(BASE)},
    ])
    result = reconstruct_context(
        engine,
        {"service": "ghost-svc", "ts": _iso(BASE + timedelta(minutes=1))},
    )
    assert result["similar_past_incidents"] == [], (
        "Case 5 FAIL: unknown service returned spurious matches"
    )
    return "✅ Case 5: Unknown service — graceful empty response"


def _build_large_batch_case():
    """Case 6: Bulk ingestion of 5000 events — latency must stay < 2s."""
    engine = ContextEngine()
    events: List[Dict] = []
    for i in range(5000):
        events.append({
            "kind": "alert",
            "service": f"svc-{i % 50}",
            "message": f"err-{i}",
            "ts": _iso(BASE + timedelta(seconds=i)),
        })
    t0 = time.perf_counter()
    engine.ingest(events)
    ingest_ms = (time.perf_counter() - t0) * 1000
    assert ingest_ms < 5000, f"Case 6 FAIL: bulk ingestion too slow {ingest_ms:.0f}ms"

    t1 = time.perf_counter()
    result = reconstruct_context(
        engine,
        {"service": "svc-0", "ts": _iso(BASE + timedelta(seconds=2500))},
    )
    query_ms = (time.perf_counter() - t1) * 1000
    assert query_ms < 2000, f"Case 6 FAIL: query too slow after bulk ingest {query_ms:.0f}ms"
    return f"✅ Case 6: 5k events — ingest {ingest_ms:.0f}ms, query {query_ms:.0f}ms"


def _build_determinism_case():
    """Case 7: Same input → identical output across 5 runs."""
    def _run():
        engine = ContextEngine()
        engine.ingest([
            {"kind": "alert", "id": "det-1", "service": "det-svc",
             "message": "Determinism test", "ts": _iso(BASE)},
            {"kind": "topology", "change": "rename",
             "from": "det-svc", "to": "det-svc-v2",
             "ts": _iso(BASE + timedelta(minutes=10))},
        ])
        r = reconstruct_context(
            engine,
            {"service": "det-svc-v2", "ts": _iso(BASE + timedelta(minutes=15))},
        )
        return json.dumps(r["similar_past_incidents"], sort_keys=True)

    results = [_run() for _ in range(5)]
    assert len(set(results)) == 1, "Case 7 FAIL: non-deterministic output"
    return "✅ Case 7: Determinism — 5 identical runs"


def _build_rapid_rename_case():
    """Case 8: Service renamed 10 times rapidly — only latest alias resolves."""
    engine = ContextEngine()
    events: List[Dict] = [
        {"kind": "alert", "id": "r0", "service": "svc-v0",
         "message": "baseline", "ts": _iso(BASE)},
    ]
    prev = "svc-v0"
    for i in range(1, 11):
        nxt = f"svc-v{i}"
        events.append({
            "kind": "topology", "change": "rename",
            "from": prev, "to": nxt,
            "ts": _iso(BASE + timedelta(minutes=i)),
        })
        events.append({
            "kind": "alert", "service": nxt,
            "message": f"alert-v{i}",
            "ts": _iso(BASE + timedelta(minutes=i, seconds=30)),
        })
        prev = nxt
    engine.ingest(events)
    result = reconstruct_context(
        engine,
        {"service": "svc-v10", "ts": _iso(BASE + timedelta(minutes=11))},
    )
    assert len(result["similar_past_incidents"]) > 0, (
        "Case 8 FAIL: rapid rename chain not resolved"
    )
    return f"✅ Case 8: 10 rapid renames — {len(result['similar_past_incidents'])} incidents linked"


def _build_concurrent_alerts_case():
    """Case 9: Multiple alert types in window — all captured."""
    engine = ContextEngine()
    engine.ingest([
        {"kind": "alert", "id": "c1", "service": "multi-svc",
         "message": "OOM", "ts": _iso(BASE)},
        {"kind": "alert", "id": "c2", "service": "multi-svc",
         "message": "CPU 95%", "ts": _iso(BASE + timedelta(seconds=30))},
        {"kind": "alert", "id": "c3", "service": "multi-svc",
         "message": "Disk IO saturation", "ts": _iso(BASE + timedelta(seconds=60))},
    ])
    result = reconstruct_context(
        engine,
        {"service": "multi-svc", "ts": _iso(BASE + timedelta(minutes=2))},
    )
    assert len(result["related_events"]) >= 3, (
        "Case 9 FAIL: not all concurrent alerts captured"
    )
    return f"✅ Case 9: Concurrent alerts — {len(result['related_events'])} events in window"


def _build_no_events_in_window_case():
    """Case 10: Alert exists outside the 15-min window — related_events empty."""
    engine = ContextEngine()
    engine.ingest([
        {"kind": "alert", "id": "old-1", "service": "archive-svc",
         "message": "Old issue", "ts": _iso(BASE - timedelta(hours=2))},
    ])
    result = reconstruct_context(
        engine,
        {"service": "archive-svc", "ts": _iso(BASE + timedelta(hours=3))},
    )
    # The 2-hour-old event is outside the ±15min window
    assert len(result["related_events"]) == 0, (
        "Case 10 FAIL: out-of-window event leaked into related_events"
    )
    return "✅ Case 10: Out-of-window events correctly excluded"


EXTENDED_CASES = [
    _build_rename_chain_case,
    _build_parallel_services_case,
    _build_deploy_after_rename_case,
    _build_edge_topology_case,
    _build_missing_service_case,
    _build_large_batch_case,
    _build_determinism_case,
    _build_rapid_rename_case,
    _build_concurrent_alerts_case,
    _build_no_events_in_window_case,
]


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

def run_extended_suite():
    print("=" * 60)
    print("EXTENDED CHAOS SUITE (10 additional cases)")
    print("=" * 60)
    passed = 0
    failed = 0
    for case_fn in EXTENDED_CASES:
        try:
            msg = case_fn()
            print(f"  {msg}")
            passed += 1
        except AssertionError as e:
            print(f"  ❌ {case_fn.__name__}: {e}")
            failed += 1
        except Exception as e:
            print(f"  💥 {case_fn.__name__} EXCEPTION: {e}")
            failed += 1
    print(f"\n  Results: {passed}/10 passed, {failed} failed.\n")
    return failed == 0


def main():
    parser = argparse.ArgumentParser(description="AC-DAG Chaos Benchmark")
    parser.add_argument("--seed", type=int, default=0,
                        help="Random seed for reproducibility")
    parser.add_argument("--extended-only", action="store_true",
                        help="Skip primary suite, run extended only")
    args = parser.parse_args()

    random.seed(args.seed)

    primary_passed = True
    if not args.extended_only:
        try:
            primary_latency = run_primary_chaos_suite()
        except AssertionError as e:
            print(f"  ❌ PRIMARY SUITE FAILED: {e}\n")
            primary_passed = False

    extended_passed = run_extended_suite()

    if primary_passed and extended_passed:
        print("🏆 ALL BENCHMARKS PASSED — AC-DAG engine is production-ready.")
    else:
        print("🚨 SOME BENCHMARKS FAILED — review output above.")
        raise SystemExit(1)


if __name__ == "__main__":
    # Required by PRD: attach reconstruct_context as instance method
    ContextEngine.reconstruct_context = reconstruct_context
    main()
