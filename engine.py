"""
engine.py — AC-DAG Core Engine for the Observability Platform.

Key design principles:
  - All time windows stored as Unix floats (int-floored) → eliminates float
    boundary drift (see possible-drawbacks #3).
  - vertex_registry maps alias → sorted list of (start, end, logical_id) tuples.
  - Binary search (_resolve_logical_id) is O(log n) per query.
  - _slice_active_dag is O(vertices + edges) with deduplication.
  - Determinism: sorted() everywhere dict iteration order would matter.
"""

import bisect
import json
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

from models import Event, LogicalVertex
from storage import SQLiteBackend


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _floor_ts(dt: datetime) -> float:
    """
    Convert datetime → int-floored Unix timestamp to dodge floating-point
    boundary failures (e.g. 14:30:00.000001Z mismatches).
    We keep as float so SQLite REAL arithmetic stays consistent, but the
    fractional part is always .0.
    """
    return float(int(dt.timestamp()))


# ---------------------------------------------------------------------------
# Core engine
# ---------------------------------------------------------------------------

class ContextEngine:
    """
    Attribute-Conditional DAG engine.

    vertex_registry: alias → [(start_ts, end_ts, logical_id), ...]
        Windows are non-overlapping and sorted ascending by start_ts.
        end_ts == float('inf') means the alias is still active.

    edge_registry: (src_alias, dst_alias) → [{"valid_start": float, "valid_end": float}, ...]
    """

    def __init__(self, db_path: str = ":memory:"):
        # alias → sorted list of time-window tuples
        self.vertex_registry: Dict[str, List[Tuple[float, float, str]]] = {}
        # (src, dst) alias pair → list of validity windows
        self.edge_registry: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        self.db = SQLiteBackend(db_path)
        # Cache logical_id → LogicalVertex (for attribute lookups)
        self._vertex_cache: Dict[str, LogicalVertex] = {}

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def ingest(self, events: List[Dict[str, Any]]):
        """
        Process a batch of raw events.

        Supported kinds:
          - "topology" with change "rename" | "edge"
          - "alert" / "deploy" / any telemetry kind

        Events are sorted by ts first to guarantee deterministic processing
        regardless of ingestion order.
        """
        # Sort ascending by ISO timestamp string — lexicographic sort is valid
        # for ISO-8601 strings and avoids datetime parse overhead here.
        sorted_events = sorted(events, key=lambda x: x.get("ts", ""))

        # Accumulate DB rows for batch insert (100x faster than one-by-one)
        db_rows: list = []

        for ev in sorted_events:
            ts_str = ev.get("ts", "1970-01-01T00:00:00Z")
            dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
            ts_float = _floor_ts(dt)
            kind = ev.get("kind", "telemetry")

            # --- Topology mutations first (in-memory registry, not DB) ---
            if kind == "topology":
                change = ev.get("change")
                if change == "rename":
                    self._handle_rename(ev["from"], ev["to"], dt)
                elif change == "edge":
                    src, dst = ev["src"], ev["dst"]
                    key = (src, dst)
                    if key not in self.edge_registry:
                        self.edge_registry[key] = []
                    self.edge_registry[key].append(
                        {"valid_start": ts_float, "valid_end": float("inf")}
                    )

            # --- Ensure referenced services exist in vertex_registry ---
            for field_name in ("service", "from", "to", "src", "dst"):
                alias = ev.get(field_name)
                if alias:
                    self._ensure_vertex(alias, dt)

            # --- Accumulate for batch DB insert ---
            service_tag = ev.get("service") or ev.get("to") or ev.get("from")
            data_json = json.dumps(ev)
            trace_id = ev.get("trace_id")
            db_rows.append(
                (kind, ts_float, service_tag, data_json, data_json, trace_id)
            )

        # Single batch insert — avoids WAL contention
        if db_rows:
            self.db.insert_events_batch(db_rows)

    # ------------------------------------------------------------------
    # Topology mutations
    # ------------------------------------------------------------------

    def _ensure_vertex(self, alias: str, ts: datetime) -> str:
        """Auto-register alias with an open window if not yet known."""
        if alias not in self.vertex_registry:
            logical_id = str(uuid.uuid4())
            self.vertex_registry[alias] = [(0.0, float("inf"), logical_id)]
            self._vertex_cache[logical_id] = LogicalVertex(id=logical_id)
            return logical_id
        return self.vertex_registry[alias][-1][2]

    def _handle_rename(self, from_alias: str, to_alias: str, ts: datetime):
        """
        Rename payments-svc → billing-svc at `ts`:
          1. Close from_alias window at ts.
          2. Open to_alias window at ts with the SAME logical_id.

        This preserves cross-rename historical incident linkage.
        """
        ts_float = _floor_ts(ts)

        # Resolve or create the logical_id for from_alias
        logical_id = self._resolve_logical_id(from_alias, ts - timedelta(seconds=1))

        # --- Close from_alias window ---
        if from_alias in self.vertex_registry:
            windows = self.vertex_registry[from_alias]
            if windows:
                start_f, _, lid = windows[-1]
                windows[-1] = (start_f, ts_float, lid)
        else:
            # from_alias never seen before — create a closed window
            self.vertex_registry[from_alias] = [(0.0, ts_float, logical_id)]

        # --- Open to_alias window with the same logical_id ---
        if to_alias not in self.vertex_registry:
            self.vertex_registry[to_alias] = []
        self.vertex_registry[to_alias].append(
            (ts_float, float("inf"), logical_id)
        )

        # Ensure logical_id is cached
        if logical_id not in self._vertex_cache:
            self._vertex_cache[logical_id] = LogicalVertex(id=logical_id)

    # ------------------------------------------------------------------
    # Lookups
    # ------------------------------------------------------------------

    def _resolve_logical_id(self, alias: str, ts: datetime) -> str:
        """
        O(log n) binary search over sorted time windows for `alias` at `ts`.

        Fallback: auto-create a new logical vertex if no window matches.
        """
        ts_float = _floor_ts(ts)

        if alias not in self.vertex_registry:
            return self._ensure_vertex(alias, ts)

        windows = self.vertex_registry[alias]
        # Binary search on start timestamps
        starts = [w[0] for w in windows]
        idx = bisect.bisect_right(starts, ts_float) - 1

        if idx >= 0:
            start, end, lid = windows[idx]
            if start <= ts_float <= end:
                return lid

        # No matching window — create a fresh one
        logical_id = str(uuid.uuid4())
        self.vertex_registry[alias].append((ts_float, float("inf"), logical_id))
        self._vertex_cache[logical_id] = LogicalVertex(id=logical_id)
        return logical_id

    def _slice_active_dag(self, ts: datetime) -> Dict[str, Any]:
        """
        O(vertices + edges) temporal slice of the AC-DAG at `ts`.

        Returns:
            {
                "vertices": {alias: logical_id, ...},
                "edges":    [(lid_src, lid_dst), ...],    # deduplicated
                "timestamp": float
            }
        """
        ts_float = _floor_ts(ts)
        active_vertices: Dict[str, str] = {}

        # Collect all aliases active at ts_float
        for alias, windows in self.vertex_registry.items():
            # Binary search
            starts = [w[0] for w in windows]
            idx = bisect.bisect_right(starts, ts_float) - 1
            if idx >= 0:
                start, end, logical_id = windows[idx]
                if start <= ts_float <= end:
                    active_vertices[alias] = logical_id

        # Collect edges whose both endpoints are in active_vertices
        edge_set: set = set()
        for (src, dst), conditions in self.edge_registry.items():
            for cond in conditions:
                if cond["valid_start"] <= ts_float <= cond["valid_end"]:
                    if src in active_vertices and dst in active_vertices:
                        edge_set.add(
                            (active_vertices[src], active_vertices[dst])
                        )

        return {
            "vertices": active_vertices,            # alias → logical_id
            "edges": sorted(edge_set),              # sorted for determinism
            "timestamp": ts_float,
        }
