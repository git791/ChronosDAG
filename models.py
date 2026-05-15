"""
models.py — Core data models for the AC-DAG Observability Engine.
Frozen dataclasses enforce bit-identical determinism (no mutable state leaks).
"""

from dataclasses import dataclass, field
from typing import List, Dict, Any


@dataclass(frozen=True)
class LogicalVertex:
    """
    A logical service identity that persists across renames/deploys.
    The same UUID survives payments-svc → billing-svc transitions.
    """
    id: str
    attributes: tuple = field(default_factory=tuple)  # hashable for frozen


@dataclass(frozen=True)
class Event:
    """
    Immutable telemetry or topology event record.
    ts is stored as a Unix float for deterministic comparisons.
    """
    kind: str
    ts: float   # Unix timestamp (UTC)
    data: Dict[str, Any]
    raw: str    # Original JSON — backup for audit/replay

    def __hash__(self):
        return hash((self.kind, self.ts, self.raw))

    def __eq__(self, other):
        return (self.kind, self.ts, self.raw) == (other.kind, other.ts, other.raw)
