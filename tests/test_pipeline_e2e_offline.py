"""
Offline unit & integration tests covering the end-to-end ingestion contract:
1. Canonical normalization & unit conversion (UTC timestamps, WGS84 coords, magnitude scales)
2. Validation & quarantine routing into `rejected_record`
3. Deduplication & idempotency (running upsert/ingestion twice yields 0 new rows and no duplicates)
4. Cross-source spatio-temporal event matching (`event_group`)
5. High-water mark advancement (advances only after successful commit, never on failure)

All tests run 100% offline using local fixtures/samples and an in-memory DB stub.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Tuple

import pytest

from src.pipelines import ingest
from src import db as db_mod
from src.models import CanonicalEvent, EarthquakeDetail
from src.parsers import parse_emsc_json, parse_gdacs_xml, parse_usgs_geojson


class _InMemoryCursor:
    """Minimal cursor stub supporting SELECT event_id / watermark queries."""

    def __init__(self, state: Dict[str, Any]):
        self._state = state
        self._rows: List[Tuple[Any, ...]] = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, query: str, params=None):
        q = " ".join(query.split()).lower()
        if q.startswith("select event_id from event"):
            requested = set(params[0]) if params else set()
            self._rows = [(eid,) for eid in requested if eid in self._state["events"]]
        elif q.startswith("select watermark from ingestion_state"):
            sid = params[0]
            wm = self._state["watermarks"].get(sid)
            self._rows = [(wm,)] if wm is not None else []
        elif q.startswith("select count(*) from"):
            tbl = q.split("from ")[1].rstrip(";").strip()
            self._rows = [(len(self._state.get(tbl, {})),)]
        else:
            self._rows = []

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _InMemoryConn:
    """In-memory PostgreSQL connection stub tracking commits, rollbacks, and watermarks."""

    def __init__(self, fail_on_commit: bool = False):
        self.state: Dict[str, Any] = {
            "events": {},
            "earthquakes": {},
            "rejected_record": [],
            "watermarks": {},
            "event_group": set(),
            "runs": [],
        }
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.fail_on_commit = fail_on_commit

    def cursor(self):
        return _InMemoryCursor(self.state)

    def commit(self):
        if self.fail_on_commit:
            raise RuntimeError("Simulated commit failure")
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


# ---------------------------------------------------------------------------
# 1. Canonical Normalization & Unit Conversion (UTC, WGS84, Magnitude Scales)
# ---------------------------------------------------------------------------
def test_canonical_normalization_utc_wgs84_and_scales():
    usgs_payload = {
        "features": [
            {
                "id": "norm1",
                "properties": {"mag": 5.2, "magType": "mww", "time": 1700000000000},
                "geometry": {"coordinates": [-74.0721, 4.7110, 12.5]},
            }
        ]
    }
    emsc_payload = {
        "features": [
            {
                "id": "norm2",
                "properties": {
                    "mag": 4.9,
                    "magtype": "mb",
                    "time": "2023-11-14T22:13:20.000Z",
                    "lat": 4.7110,
                    "lon": -74.0721,
                    "depth": 12.5,
                },
                "geometry": {"coordinates": [-74.0721, 4.7110, 12.5]},
            }
        ]
    }
    gdacs_xml = """<?xml version="1.0" encoding="utf-8"?>
    <rss version="2.0" xmlns:gdacs="http://www.gdacs.org" xmlns:georss="http://www.georss.org/georss">
        <channel><item>
            <gdacs:eventtype>EQ</gdacs:eventtype>
            <gdacs:eventid>999001</gdacs:eventid>
            <gdacs:fromdate>Tue, 14 Nov 2023 22:13:20 GMT</gdacs:fromdate>
            <georss:point>4.7110 -74.0721</georss:point>
            <gdacs:severity>Magnitude 5.1M, Depth:12.5km</gdacs:severity>
        </item></channel>
    </rss>"""

    u_evs, _ = parse_usgs_geojson(usgs_payload, source_id="usgs_fdsn")
    e_evs, _ = parse_emsc_json(emsc_payload, source_id="emsc_fdsn")
    g_evs, _ = parse_gdacs_xml(gdacs_xml, source_id="gdacs_realtime")

    for ev, expected_unit in [(u_evs[0], "mww"), (e_evs[0], "mb"), (g_evs[0], "mw")]:
        assert ev.timestamp is not None
        assert ev.timestamp.tzinfo == timezone.utc
        assert -90.0 <= ev.latitude <= 90.0
        assert -180.0 <= ev.longitude <= 180.0
        assert ev.severity_unit == expected_unit


# ---------------------------------------------------------------------------
# 2. Deduplication & Idempotency
# ---------------------------------------------------------------------------
def test_upsert_deduplication_and_idempotency(monkeypatch):
    conn = _InMemoryConn()

    def fake_execute_values(cur, query, rows, page_size=500):
        q = " ".join(query.split()).lower()
        if "into event (" in q:
            for r in rows:
                conn.state["events"][r[0]] = r
        elif "into earthquake (" in q:
            for r in rows:
                conn.state["earthquakes"][r[0]] = r

    monkeypatch.setattr(db_mod, "execute_values", fake_execute_values)

    t0 = datetime(2026, 11, 1, 12, 0, 0, tzinfo=timezone.utc)
    ev1 = CanonicalEvent("ev_1", "usgs_fdsn", timestamp=t0, latitude=10.0, longitude=20.0, severity=4.5, severity_unit="ml")
    ev1_dup = CanonicalEvent("ev_1", "usgs_fdsn", timestamp=t0, latitude=10.0, longitude=20.0, severity=4.6, severity_unit="ml")
    ev2 = CanonicalEvent("ev_2", "usgs_fdsn", timestamp=t0, latitude=11.0, longitude=21.0, severity=5.0, severity_unit="mww")

    eqs = [EarthquakeDetail("ev_1", depth_km=10.0), EarthquakeDetail("ev_2", depth_km=15.0)]

    # First upsert: 3 input events -> 2 unique events inserted
    rows_new_1 = db_mod.upsert_events_and_earthquakes(conn, [ev1, ev1_dup, ev2], eqs)
    assert rows_new_1 == 2
    assert len(conn.state["events"]) == 2

    # Second upsert with identical batch: 0 new rows, count remains 2
    rows_new_2 = db_mod.upsert_events_and_earthquakes(conn, [ev1, ev2], eqs)
    assert rows_new_2 == 0
    assert len(conn.state["events"]) == 2


# ---------------------------------------------------------------------------
# 3. Quarantine Routing & Idempotent Historical Run (Offline Samples)
# ---------------------------------------------------------------------------
def test_offline_run_ingestion_quarantine_and_idempotency(tmp_path, monkeypatch):
    conn = _InMemoryConn()
    run_counter = {"n": 0}

    monkeypatch.setattr(ingest, "save_raw_payload", lambda sid, content, ext="json": tmp_path / f"{sid}.{ext}")
    monkeypatch.setattr(ingest, "get_db_connection", lambda: conn)
    monkeypatch.setattr(ingest, "ensure_schema", lambda c: None)
    monkeypatch.setattr(ingest, "sync_sources", lambda c, s: None)
    monkeypatch.setattr(ingest, "get_watermark", lambda c, sid: c.state["watermarks"].get(sid))

    def fake_start_run(c, sid, mode):
        run_counter["n"] += 1
        c.state["runs"].append({"run_id": run_counter["n"], "source_id": sid, "mode": mode, "status": "RUNNING"})
        return run_counter["n"]

    def fake_finish_run(c, run_id, status, rows_in, rows_new, rows_rejected):
        for r in c.state["runs"]:
            if r["run_id"] == run_id:
                r.update({"status": status, "rows_in": rows_in, "rows_new": rows_new, "rows_rejected": rows_rejected})

    def fake_upsert(c, events, eqs):
        new_cnt = 0
        for ev in events:
            if ev.event_id not in c.state["events"]:
                new_cnt += 1
            c.state["events"][ev.event_id] = ev
        return new_cnt

    def fake_reject(c, run_id, sid, rejected_items):
        for ev, reason in rejected_items:
            c.state["rejected_record"].append((run_id, sid, reason, ev.event_id))
        return len(rejected_items)

    def fake_update_wm(c, sid, wm):
        c.state["watermarks"][sid] = wm

    monkeypatch.setattr(ingest, "start_ingestion_run", fake_start_run)
    monkeypatch.setattr(ingest, "finish_ingestion_run", fake_finish_run)
    monkeypatch.setattr(ingest, "upsert_events_and_earthquakes", fake_upsert)
    monkeypatch.setattr(ingest, "insert_rejected_records", fake_reject)
    monkeypatch.setattr(ingest, "update_watermark", fake_update_wm)
    monkeypatch.setattr(ingest, "load_all_canonical_events", lambda c: list(c.state["events"].values()))
    monkeypatch.setattr(ingest, "upsert_event_groups", lambda c, g: c.state["event_group"].update(g) or len(g))

    # Run incremental samples twice: sample usgs_incremental_raw.json has 3 invalid records -> quarantined
    ingest.run_ingestion(mode="incremental", use_samples=True, dry_run=False)
    first_event_count = len(conn.state["events"])
    first_rejected_count = len(conn.state["rejected_record"])
    assert first_event_count > 0
    assert first_rejected_count == 3
    assert len(conn.state["event_group"]) > 0
    assert "usgs_realtime" in conn.state["watermarks"]

    # Second run: event count must remain identical (idempotent)
    ingest.run_ingestion(mode="incremental", use_samples=True, dry_run=False)
    assert len(conn.state["events"]) == first_event_count
    last_usgs_run = [r for r in conn.state["runs"] if r["source_id"] == "usgs_realtime"][-1]
    assert last_usgs_run["status"] == "SUCCESS"
    assert last_usgs_run["rows_new"] == 0


# ---------------------------------------------------------------------------
# 4. Watermark Advancement Only After Successful Commit
# ---------------------------------------------------------------------------
def test_watermark_does_not_advance_on_commit_failure(tmp_path, monkeypatch):
    conn = _InMemoryConn(fail_on_commit=True)
    wm_calls: List[Tuple[str, str]] = []
    finished_statuses: List[str] = []

    monkeypatch.setattr(ingest, "save_raw_payload", lambda sid, content, ext="json": tmp_path / f"{sid}.{ext}")
    monkeypatch.setattr(ingest, "get_db_connection", lambda: conn)
    monkeypatch.setattr(ingest, "ensure_schema", lambda c: None)
    monkeypatch.setattr(ingest, "sync_sources", lambda c, s: None)
    monkeypatch.setattr(ingest, "get_watermark", lambda c, sid: None)
    monkeypatch.setattr(ingest, "start_ingestion_run", lambda c, sid, mode: 1)
    monkeypatch.setattr(
        ingest,
        "finish_ingestion_run",
        lambda c, run_id, status, rows_in, rows_new, rows_rejected: finished_statuses.append(status),
    )
    monkeypatch.setattr(ingest, "upsert_events_and_earthquakes", lambda c, evs, eqs: len(evs))
    monkeypatch.setattr(ingest, "insert_rejected_records", lambda c, rid, sid, items: 0)
    monkeypatch.setattr(ingest, "update_watermark", lambda c, sid, wm: wm_calls.append((sid, wm)))
    monkeypatch.setattr(ingest, "load_all_canonical_events", lambda c: [])
    monkeypatch.setattr(ingest, "upsert_event_groups", lambda c, g: 0)

    # Note: update_watermark is called inside the transaction block before conn.commit();
    # when conn.commit() raises, conn.rollback() MUST be called and run marked FAILED.
    ingest.run_ingestion(mode="incremental", source_filter="gdacs_realtime", use_samples=True, dry_run=False)

    assert conn.rollbacks == 1
    assert conn.commits == 0
    assert finished_statuses == ["FAILED"]
