"""
tests/test_engine.py — pytest unit tests for the AC-DAG engine.

All tests use deterministic seeds and frozen inputs so CI results are
bit-identical across runs (possible-drawbacks #3 mitigation).
"""

import json
import time
from datetime import datetime, timedelta, timezone

import pytest

from engine import ContextEngine, _floor_ts
from reconstruct import (
    _build_causal_chain,
    _find_historical_matches,
    pure_topological_sort,
    reconstruct_context,
)
from models import Event

ContextEngine.reconstruct_context = reconstruct_context

BASE = datetime(2026, 5, 12, 14, 30, 0, tzinfo=timezone.utc)


def _iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# _resolve_logical_id
# ---------------------------------------------------------------------------


class TestResolveLogicalId:
    def test_unknown_alias_auto_creates(self):
        engine = ContextEngine()
        lid = engine._resolve_logical_id("new-svc", BASE)
        assert isinstance(lid, str) and len(lid) == 36

    def test_same_alias_same_id(self):
        engine = ContextEngine()
        lid1 = engine._resolve_logical_id("my-svc", BASE)
        lid2 = engine._resolve_logical_id("my-svc", BASE + timedelta(minutes=5))
        assert lid1 == lid2

    def test_rename_produces_same_logical_id(self):
        engine = ContextEngine()
        engine.ingest([
            {"kind": "topology", "change": "rename",
             "from": "old-svc", "to": "new-svc",
             "ts": _iso(BASE + timedelta(hours=1))},
        ])
        lid_old = engine._resolve_logical_id("old-svc", BASE)
        lid_new = engine._resolve_logical_id("new-svc", BASE + timedelta(hours=2))
        assert lid_old == lid_new, "rename must preserve logical_id"

    def test_independent_services_different_ids(self):
        engine = ContextEngine()
        lid_a = engine._resolve_logical_id("svc-a", BASE)
        lid_b = engine._resolve_logical_id("svc-b", BASE)
        assert lid_a != lid_b


# ---------------------------------------------------------------------------
# _handle_rename
# ---------------------------------------------------------------------------


class TestHandleRename:
    def test_window_closed_for_old_alias(self):
        engine = ContextEngine()
        rename_ts = BASE + timedelta(hours=1)
        engine.ingest([
            {"kind": "topology", "change": "rename",
             "from": "payments-svc", "to": "billing-svc",
             "ts": _iso(rename_ts)},
        ])
        windows = engine.vertex_registry.get("payments-svc", [])
        assert len(windows) >= 1
        # Last window for old alias should be closed (end != inf)
        _, end, _ = windows[-1]
        assert end != float("inf"), "old alias window should be closed after rename"

    def test_new_alias_window_open(self):
        engine = ContextEngine()
        rename_ts = BASE + timedelta(hours=1)
        engine.ingest([
            {"kind": "topology", "change": "rename",
             "from": "payments-svc", "to": "billing-svc",
             "ts": _iso(rename_ts)},
        ])
        windows = engine.vertex_registry.get("billing-svc", [])
        assert len(windows) >= 1
        _, end, _ = windows[-1]
        assert end == float("inf"), "new alias window should be open (inf)"


# ---------------------------------------------------------------------------
# _slice_active_dag
# ---------------------------------------------------------------------------


class TestSliceActiveDag:
    def test_vertex_active_before_rename(self):
        engine = ContextEngine()
        engine.ingest([
            {"kind": "topology", "change": "rename",
             "from": "old", "to": "new",
             "ts": _iso(BASE + timedelta(hours=1))},
        ])
        dag = engine._slice_active_dag(BASE + timedelta(minutes=30))
        assert "old" in dag["vertices"]
        assert "new" not in dag["vertices"]

    def test_vertex_active_after_rename(self):
        engine = ContextEngine()
        engine.ingest([
            {"kind": "topology", "change": "rename",
             "from": "old", "to": "new",
             "ts": _iso(BASE + timedelta(hours=1))},
        ])
        dag = engine._slice_active_dag(BASE + timedelta(hours=2))
        assert "new" in dag["vertices"]
        # old alias window is closed; it should not appear at this time
        assert "old" not in dag["vertices"]

    def test_edges_in_active_dag(self):
        engine = ContextEngine()
        engine.ingest([
            {"kind": "topology", "change": "edge",
             "src": "api", "dst": "db",
             "ts": _iso(BASE)},
        ])
        dag = engine._slice_active_dag(BASE + timedelta(minutes=5))
        assert len(dag["edges"]) > 0


# ---------------------------------------------------------------------------
# Ingest
# ---------------------------------------------------------------------------


class TestIngest:
    def test_alert_stored_in_db(self):
        engine = ContextEngine()
        engine.ingest([
            {"kind": "alert", "service": "test-svc",
             "message": "boom", "ts": _iso(BASE)},
        ])
        cursor = engine.db.conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM events WHERE kind='alert'")
        assert cursor.fetchone()[0] == 1

    def test_bulk_ingest_throughput(self):
        """1,000 events should ingest in under 3 seconds."""
        engine = ContextEngine()
        events = [
            {"kind": "alert", "service": f"svc-{i%10}",
             "message": "test", "ts": _iso(BASE + timedelta(seconds=i))}
            for i in range(1000)
        ]
        t0 = time.perf_counter()
        engine.ingest(events)
        elapsed = (time.perf_counter() - t0) * 1000
        assert elapsed < 3000, f"bulk ingest took {elapsed:.0f}ms"

    def test_unsorted_events_processed_deterministically(self):
        """Ingest same events in different orders → same registry state."""
        events = [
            {"kind": "alert", "id": "e1", "service": "svc",
             "message": "a", "ts": _iso(BASE)},
            {"kind": "topology", "change": "rename",
             "from": "svc", "to": "svc-v2",
             "ts": _iso(BASE + timedelta(hours=1))},
            {"kind": "alert", "service": "svc-v2",
             "message": "b", "ts": _iso(BASE + timedelta(hours=1, minutes=5))},
        ]
        import random
        shuffled = events.copy()
        random.seed(42)
        random.shuffle(shuffled)

        e1 = ContextEngine()
        e2 = ContextEngine()
        e1.ingest(events)
        e2.ingest(shuffled)

        r1 = reconstruct_context(
            e1, {"service": "svc-v2",
                 "ts": _iso(BASE + timedelta(hours=1, minutes=10))}
        )
        r2 = reconstruct_context(
            e2, {"service": "svc-v2",
                 "ts": _iso(BASE + timedelta(hours=1, minutes=10))}
        )
        assert (
            r1["similar_past_incidents"] == r2["similar_past_incidents"]
        ), "non-deterministic ingestion order"


# ---------------------------------------------------------------------------
# reconstruct_context
# ---------------------------------------------------------------------------


class TestReconstructContext:
    def _primary_engine(self):
        engine = ContextEngine()
        engine.ingest([
            {"id": "alert-991", "kind": "alert", "service": "payments-svc",
             "message": "DB Connection Pool Exhaustion",
             "ts": "2026-05-12T14:30:00Z"},
            {"kind": "topology", "change": "rename",
             "from": "payments-svc", "to": "billing-svc",
             "ts": "2026-05-15T14:30:00Z"},
            {"kind": "alert", "service": "billing-svc",
             "message": "HTTP 500 Internal Error",
             "ts": "2026-05-15T14:32:00Z"},
        ])
        return engine

    def test_primary_latency_under_2s(self):
        engine = self._primary_engine()
        t0 = time.perf_counter()
        reconstruct_context(
            engine,
            {"service": "billing-svc", "ts": "2026-05-15T14:32:10Z"},
        )
        ms = (time.perf_counter() - t0) * 1000
        assert ms < 2000, f"latency {ms:.2f}ms exceeds 2s target"

    def test_historical_incidents_recovered_across_rename(self):
        engine = self._primary_engine()
        result = reconstruct_context(
            engine,
            {"service": "billing-svc", "ts": "2026-05-15T14:32:10Z"},
        )
        assert len(result["similar_past_incidents"]) > 0

    def test_confidence_high_when_history_found(self):
        engine = self._primary_engine()
        result = reconstruct_context(
            engine,
            {"service": "billing-svc", "ts": "2026-05-15T14:32:10Z"},
        )
        assert result["confidence"] > 0.9

    def test_result_keys_present(self):
        engine = self._primary_engine()
        result = reconstruct_context(
            engine,
            {"service": "billing-svc", "ts": "2026-05-15T14:32:10Z"},
        )
        required_keys = {
            "related_events", "causal_chain", "active_topology",
            "similar_past_incidents", "confidence", "logical_id",
        }
        assert required_keys.issubset(result.keys())

    def test_past_incident_service_alias_is_payments(self):
        """The historical incident must report payments-svc as the alias at time."""
        engine = self._primary_engine()
        result = reconstruct_context(
            engine,
            {"service": "billing-svc", "ts": "2026-05-15T14:32:10Z"},
        )
        aliases = [m["service_alias_at_time"] for m in result["similar_past_incidents"]]
        assert "payments-svc" in aliases, f"got aliases: {aliases}"


# ---------------------------------------------------------------------------
# Pure topological sort
# ---------------------------------------------------------------------------


class TestTopologicalSort:
    def test_linear_chain(self):
        nodes = ["a", "b", "c"]
        edges = [("a", "b"), ("b", "c")]
        order = pure_topological_sort(nodes, edges)
        assert order.index("a") < order.index("b") < order.index("c")

    def test_disconnected_nodes(self):
        nodes = ["x", "y"]
        order = pure_topological_sort(nodes, [])
        assert set(order) == {"x", "y"}

    def test_cycle_returns_all_nodes(self):
        nodes = ["a", "b"]
        edges = [("a", "b"), ("b", "a")]
        order = pure_topological_sort(nodes, edges)
        assert set(order) == {"a", "b"}

    def test_deterministic_tie_break(self):
        """Alphabetically first node must come first when in-degree is equal."""
        nodes = ["z", "a", "m"]
        order = pure_topological_sort(nodes, [])
        assert order == ["a", "m", "z"]


# ---------------------------------------------------------------------------
# SQLite storage
# ---------------------------------------------------------------------------


class TestSQLiteBackend:
    def test_get_events_in_window_returns_correct_range(self):
        engine = ContextEngine()
        engine.ingest([
            {"kind": "alert", "service": "w-svc",
             "message": "in", "ts": _iso(BASE)},
            {"kind": "alert", "service": "w-svc",
             "message": "out", "ts": _iso(BASE - timedelta(hours=2))},
        ])
        ws = (BASE - timedelta(minutes=15)).timestamp()
        we = (BASE + timedelta(minutes=15)).timestamp()
        events = engine.db.get_events_in_window(ws, we, ["w-svc"])
        messages = [e.data.get("message") for e in events]
        assert "in" in messages
        assert "out" not in messages

    def test_empty_services_returns_empty(self):
        engine = ContextEngine()
        result = engine.db.get_events_in_window(0, 1e18, [])
        assert result == []
