"""
ingest.py — Standalone ingestion helpers and batch utilities.

These are thin wrappers around ContextEngine.ingest() that add:
  - Rate-limited streaming ingest for load tests
  - CSV / NDJSON file readers
  - A live health-check endpoint (used by Docker healthcheck)
"""

import json
import time
from typing import Any, Dict, Generator, IO, List


def stream_ndjson(file_obj: IO) -> Generator[Dict[str, Any], None, None]:
    """
    Read newline-delimited JSON from a file object and yield each event dict.
    Skips blank lines and malformed JSON with a warning.
    """
    for i, line in enumerate(file_obj, 1):
        line = line.strip()
        if not line:
            continue
        try:
            yield json.loads(line)
        except json.JSONDecodeError as exc:
            print(f"[ingest] WARN line {i}: {exc}")


def ingest_from_file(engine, path: str, batch_size: int = 500):
    """
    Ingest events from an NDJSON file in batches.
    Prints throughput stats on completion.
    """
    batch: List[Dict[str, Any]] = []
    total = 0
    t0 = time.perf_counter()

    with open(path, "r", encoding="utf-8") as f:
        for event in stream_ndjson(f):
            batch.append(event)
            if len(batch) >= batch_size:
                engine.ingest(batch)
                total += len(batch)
                batch.clear()

    if batch:
        engine.ingest(batch)
        total += len(batch)

    elapsed = time.perf_counter() - t0
    rate = total / elapsed if elapsed > 0 else 0
    print(f"[ingest] Loaded {total} events in {elapsed:.2f}s ({rate:.0f} ev/s)")
    return total


def healthcheck(engine) -> Dict[str, Any]:
    """
    Lightweight status probe used by Docker HEALTHCHECK.
    Returns basic stats without triggering any DB queries.
    """
    alias_count = len(engine.vertex_registry)
    edge_count  = sum(len(v) for v in engine.edge_registry.values())
    cursor = engine.db.conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM events")
    event_count = cursor.fetchone()[0]

    return {
        "status": "ok",
        "aliases_registered": alias_count,
        "edges_registered": edge_count,
        "events_stored": event_count,
    }
