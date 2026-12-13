"""
Deterministic SQLite Storage & Live Table Availability Engine.

Handles physical table inventory, configurable service timings, per-date or
per-zone blockout overrides, atomic reservation allocation (smallest-fit table
matching party size without double booking), and express pickup orders.
"""

from __future__ import annotations

import json
import os
import random
import re
import sqlite3
import threading
from datetime import datetime, date as dt_date, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = Path(
    os.getenv("RESTAURANT_DB_PATH") or (BASE_DIR / "data" / "restaurant_reservations.db")
)

_DB_LOCK = threading.RLock()

VENUE_DEFAULTS: Dict[str, str] = {
    "venue_name": "Sora Kitchen & Roastery",
    "address": "418 South Congress Ave, Austin, TX 78704",
    "phone": "+1 (512) 555-0194",
    "email": "tables@sorakitchen.example",
}

DEFAULT_PERIODS: List[Tuple[str, str, str, str, int, int, str]] = [
    # key, label, start_hhmm, end_hhmm, interval_min, is_enabled, closed_weekdays_json (0=Mon..6=Sun)
    ("brunch", "Cafe & Brunch", "08:30", "12:15", 45, 1, "[0]"),
    ("lunch", "Midday Lunch", "12:00", "14:30", 30, 1, "[0]"),
    ("dinner", "Evening Dinner", "17:30", "21:30", 45, 1, "[0]"),
]

DEFAULT_TABLES: List[Tuple[str, str, str, int, int, int]] = [
    # id, label, zone, min_guests, max_guests, is_active (Clean 15-table layout)
    ("T1", "Table 1", "Main Dining Room", 1, 2, 1),
    ("T2", "Table 2", "Main Dining Room", 1, 2, 1),
    ("T3", "Table 3", "Main Dining Room", 2, 4, 1),
    ("T4", "Table 4", "Main Dining Room", 2, 4, 1),
    ("T5", "Table 5", "Main Dining Room", 2, 4, 1),
    ("T6", "Table 6", "Main Dining Room", 2, 4, 1),
    ("T7", "Table 7", "Main Dining Room", 2, 4, 1),
    ("T8", "Table 8", "Main Dining Room", 4, 6, 1),
    ("T9", "Table 9", "Main Dining Room", 4, 6, 1),
    ("T10", "Table 10", "Main Dining Room", 6, 10, 1),
    ("T11", "Table 11", "Patio", 1, 2, 1),
    ("T12", "Table 12", "Patio", 2, 4, 1),
    ("T13", "Table 13", "Patio", 2, 4, 1),
    ("T14", "Table 14", "Patio", 2, 4, 1),
    ("T15", "Table 15", "Patio", 4, 6, 1),
]

ACTIVE_BOOKING_STATUSES = ("confirmed", "seated")
VALID_RESERVATION_STATUSES = ("confirmed", "seated", "completed", "cancelled", "no_show")
VALID_ORDER_STATUSES = ("received", "preparing", "ready", "picked_up", "cancelled")


def _table_sort_key(row: sqlite3.Row | Dict[str, Any]) -> Tuple[int, int, str]:
    zone_rank = 0 if row["zone"] == "Main Dining Room" else (1 if row["zone"] == "Patio" else 2)
    m = re.search(r"(\d+)", str(row["id"]))
    num = int(m.group(1)) if m else 999
    return (zone_rank, num, str(row["id"]))


def _connect(db_path: Optional[Path] = None) -> sqlite3.Connection:
    target = Path(db_path or DEFAULT_DB_PATH)
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(target), check_same_thread=False, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000;")
    conn.execute("PRAGMA journal_mode = DELETE;")
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_db(db_path: Optional[Path] = None) -> Path:
    """Create schema and seed realistic restaurant tables & service timings idempotently."""
    target = Path(db_path or DEFAULT_DB_PATH)
    with _DB_LOCK:
        conn = _connect(target)
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS venue_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS dining_tables (
                    id TEXT PRIMARY KEY,
                    label TEXT NOT NULL,
                    zone TEXT NOT NULL,
                    min_guests INTEGER NOT NULL DEFAULT 1,
                    max_guests INTEGER NOT NULL DEFAULT 4,
                    is_active INTEGER NOT NULL DEFAULT 1
                );

                CREATE TABLE IF NOT EXISTS service_periods (
                    period_key TEXT PRIMARY KEY,
                    label TEXT NOT NULL,
                    start_time TEXT NOT NULL,
                    end_time TEXT NOT NULL,
                    interval_minutes INTEGER NOT NULL DEFAULT 45,
                    is_enabled INTEGER NOT NULL DEFAULT 1,
                    closed_weekdays TEXT NOT NULL DEFAULT '[0]'
                );

                CREATE TABLE IF NOT EXISTS slot_overrides (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    date TEXT NOT NULL,
                    period_key TEXT NOT NULL DEFAULT '*',
                    time_slot TEXT NOT NULL DEFAULT '*',
                    zone TEXT NOT NULL DEFAULT '*',
                    is_closed INTEGER NOT NULL DEFAULT 1,
                    note TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS reservations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    code TEXT UNIQUE NOT NULL,
                    date TEXT NOT NULL,
                    period_key TEXT NOT NULL,
                    time_slot TEXT NOT NULL,
                    guests_count INTEGER NOT NULL,
                    zone TEXT NOT NULL,
                    table_id TEXT NOT NULL,
                    table_label TEXT NOT NULL,
                    guest_name TEXT NOT NULL,
                    guest_phone TEXT NOT NULL,
                    guest_email TEXT NOT NULL,
                    occasion TEXT NOT NULL DEFAULT 'Casual Dining',
                    notes TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'confirmed',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS pickup_orders (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    code TEXT UNIQUE NOT NULL,
                    pickup_window TEXT NOT NULL,
                    guest_name TEXT NOT NULL,
                    guest_phone TEXT NOT NULL,
                    items_json TEXT NOT NULL,
                    subtotal REAL NOT NULL,
                    status TEXT NOT NULL DEFAULT 'received',
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS daily_reservation_snapshots (
                    snapshot_date TEXT PRIMARY KEY,
                    bookings_json TEXT NOT NULL,
                    summary_json TEXT NOT NULL,
                    saved_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_res_date_time
                    ON reservations(date, time_slot, status);
                """
            )

            for k, v in VENUE_DEFAULTS.items():
                conn.execute(
                    "INSERT OR IGNORE INTO venue_settings(key, value) VALUES (?, ?)",
                    (k, v),
                )

            existing_periods = conn.execute("SELECT COUNT(*) FROM service_periods").fetchone()[0]
            if existing_periods == 0:
                conn.executemany(
                    """
                    INSERT INTO service_periods(period_key, label, start_time, end_time, interval_minutes, is_enabled, closed_weekdays)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    DEFAULT_PERIODS,
                )

            existing_tables = conn.execute("SELECT COUNT(*) FROM dining_tables").fetchone()[0]
            if existing_tables == 0:
                conn.executemany(
                    """
                    INSERT INTO dining_tables(id, label, zone, min_guests, max_guests, is_active)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    DEFAULT_TABLES,
                )
            else:
                legacy_ids = {
                    r["id"]
                    for r in conn.execute("SELECT id FROM dining_tables").fetchall()
                }
                if legacy_ids.intersection({"D1", "C1", "C2", "B1", "PD1"}):
                    active_legacy = conn.execute(
                        "SELECT COUNT(*) FROM reservations WHERE status IN ('confirmed', 'seated') AND table_id IN ('D1','D2','D3','D4','D5','P1','P2','P3','C1','C2','B1','B2','PD1')"
                    ).fetchone()[0]
                    if active_legacy == 0:
                        conn.execute("DELETE FROM dining_tables")
                        conn.executemany(
                            """
                            INSERT INTO dining_tables(id, label, zone, min_guests, max_guests, is_active)
                            VALUES (?, ?, ?, ?, ?, ?)
                            """,
                            DEFAULT_TABLES,
                        )
        finally:
            conn.close()
    return target


def normalize_hhmm(raw: str) -> str:
    """Convert '7:30 PM', '19:30', etc. into canonical 24h 'HH:MM'."""
    s = (raw or "").strip().upper()
    m12 = re.match(r"^(\d{1,2}):(\d{2})\s*(AM|PM)$", s)
    if m12:
        h, m, ap = int(m12.group(1)), int(m12.group(2)), m12.group(3)
        if ap == "PM" and h < 12:
            h += 12
        elif ap == "AM" and h == 12:
            h = 0
        return f"{h:02d}:{m:02d}"
    m24 = re.match(r"^(\d{1,2}):(\d{2})$", s)
    if m24:
        h, m = int(m24.group(1)), int(m24.group(2))
        if 0 <= h <= 23 and 0 <= m <= 59:
            return f"{h:02d}:{m:02d}"
    raise ValueError(f"Invalid time format: {raw!r}")


def format_12h(hhmm: str) -> str:
    """Convert canonical 'HH:MM' to '7:30 PM'."""
    parts = hhmm.split(":")
    h, m = int(parts[0]), int(parts[1])
    ap = "PM" if h >= 12 else "AM"
    h12 = h % 12 or 12
    return f"{h12}:{m:02d} {ap}"


def _minutes(hhmm: str) -> int:
    h, m = map(int, hhmm.split(":"))
    return h * 60 + m


def _generate_slots(start_hhmm: str, end_hhmm: str, interval: int) -> List[str]:
    start_m = _minutes(start_hhmm)
    end_m = _minutes(end_hhmm)
    step = max(15, min(int(interval or 45), 120))
    if end_m < start_m:
        return []
    out: List[str] = []
    cur = start_m
    while cur <= end_m:
        out.append(f"{cur // 60:02d}:{cur % 60:02d}")
        cur += step
    return out


def _weekday_of(date_str: str) -> int:
    return dt_date.fromisoformat(date_str).weekday()


def get_venue_info(db_path: Optional[Path] = None) -> Dict[str, str]:
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            rows = conn.execute("SELECT key, value FROM venue_settings").fetchall()
            return {r["key"]: r["value"] for r in rows}
        finally:
            conn.close()


def _matches_override(ov: sqlite3.Row, period_key: str, slot_hhmm: str, zone: str) -> bool:
    if ov["period_key"] not in ("*", period_key):
        return False
    if ov["time_slot"] not in ("*", slot_hhmm):
        return False
    if ov["zone"] not in ("*", zone):
        return False
    return True


def _slot_availability_snapshot(
    conn: sqlite3.Connection,
    date_str: str,
    guests_count: int,
    periods: List[sqlite3.Row],
    tables: List[sqlite3.Row],
    overrides: List[sqlite3.Row],
    booked_rows: List[sqlite3.Row],
) -> Dict[str, Any]:
    weekday = _weekday_of(date_str)
    booked_by_time: Dict[str, set[str]] = {}
    for br in booked_rows:
        booked_by_time.setdefault(br["time_slot"], set()).add(br["table_id"])

    fitting_tables = [
        t for t in tables
        if int(t["is_active"]) == 1 and int(t["min_guests"]) <= guests_count <= int(t["max_guests"])
    ]
    preferred_order = ["Main Dining Room", "Patio"]
    present_zones = {t["zone"] for t in tables}
    all_zones = [z for z in preferred_order if z in present_zones] + sorted(present_zones - set(preferred_order))

    period_outputs: List[Dict[str, Any]] = []
    any_open_period = False

    for p in periods:
        pkey = p["period_key"]
        closed_days = json.loads(p["closed_weekdays"] or "[]")
        period_open = bool(int(p["is_enabled"])) and (weekday not in closed_days)

        # Whole-day/period override
        period_note = ""
        for ov in overrides:
            if int(ov["is_closed"]) == 1 and ov["period_key"] in ("*", pkey) and ov["time_slot"] == "*" and ov["zone"] == "*":
                period_open = False
                period_note = ov["note"] or "Closed for special service"

        raw_slots = _generate_slots(p["start_time"], p["end_time"], int(p["interval_minutes"]))
        slots_out: List[Dict[str, Any]] = []

        if period_open:
            any_open_period = True
            for hhmm in raw_slots:
                busy_ids = booked_by_time.get(hhmm, set())
                zone_counts: Dict[str, int] = {}
                free_tables_for_slot = 0

                for z in all_zones:
                    zone_blocked = any(
                        int(ov["is_closed"]) == 1 and _matches_override(ov, pkey, hhmm, z)
                        for ov in overrides
                    )
                    if zone_blocked:
                        zone_counts[z] = 0
                        continue
                    free_in_zone = [
                        t for t in fitting_tables
                        if t["zone"] == z and t["id"] not in busy_ids
                    ]
                    zone_counts[z] = len(free_in_zone)
                    free_tables_for_slot += len(free_in_zone)

                slots_out.append({
                    "time_24": hhmm,
                    "time_12": format_12h(hhmm),
                    "available_tables": free_tables_for_slot,
                    "is_available": free_tables_for_slot > 0,
                    "zones": zone_counts,
                })

        period_outputs.append({
            "period_key": pkey,
            "label": p["label"],
            "start_time": p["start_time"],
            "end_time": p["end_time"],
            "start_12": format_12h(p["start_time"]),
            "end_12": format_12h(p["end_time"]),
            "interval_minutes": int(p["interval_minutes"]),
            "is_enabled": bool(int(p["is_enabled"])),
            "closed_weekdays": closed_days,
            "is_open_today": period_open,
            "closed_note": period_note,
            "slots": slots_out,
        })

    return {
        "date": date_str,
        "weekday": weekday,
        "guests_count": guests_count,
        "is_open_day": any_open_period,
        "zones": all_zones,
        "periods": period_outputs,
    }


def _parse_client_now(raw: Optional[str]) -> Optional[Tuple[str, str]]:
    if not raw or not isinstance(raw, str):
        return None
    m = re.match(r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2})$", raw.strip())
    if not m:
        return None
    try:
        dt_date.fromisoformat(m.group(1))
        hhmm = normalize_hhmm(m.group(2))
        return (m.group(1), hhmm)
    except ValueError:
        return None


def get_availability(
    date_str: str,
    guests_count: int = 2,
    db_path: Optional[Path] = None,
    client_now: Optional[str] = None,
) -> Dict[str, Any]:
    """Return real-time available timings, table counts, and seating zones for `date_str`."""
    dt_date.fromisoformat(date_str)  # validates YYYY-MM-DD
    guests = max(1, min(int(guests_count), 20))
    now_parts = _parse_client_now(client_now)
    init_db(db_path)

    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            periods = conn.execute("SELECT * FROM service_periods ORDER BY start_time").fetchall()
            tables = conn.execute("SELECT * FROM dining_tables ORDER BY max_guests, id").fetchall()
            overrides = conn.execute("SELECT * FROM slot_overrides WHERE date = ?", (date_str,)).fetchall()
            booked = conn.execute(
                "SELECT time_slot, table_id FROM reservations WHERE date = ? AND status IN ('confirmed', 'seated')",
                (date_str,),
            ).fetchall()
            venue = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM venue_settings").fetchall()}
            snap = _slot_availability_snapshot(conn, date_str, guests, periods, tables, overrides, booked)
            if now_parts:
                cur_date, cur_hhmm = now_parts
                for p in snap["periods"]:
                    if date_str < cur_date:
                        p["is_open_today"] = False
                        p["closed_note"] = p.get("closed_note") or "This date has already passed."
                        p["slots"] = []
                    elif date_str == cur_date:
                        for sl in p["slots"]:
                            if sl["time_24"] <= cur_hhmm:
                                sl["is_available"] = False
                                sl["available_tables"] = 0
                                sl["is_past"] = True
                                sl["zones"] = {z: 0 for z in sl.get("zones", {})}
                            else:
                                sl["is_past"] = False
                if date_str < cur_date or (
                    date_str == cur_date
                    and not any(s.get("is_available") for p in snap["periods"] if p["is_open_today"] for s in p["slots"])
                ):
                    snap["is_open_day"] = False
            snap["venue"] = venue
            return snap
        finally:
            conn.close()


def _generate_unique_code(conn: sqlite3.Connection, table_name: str, prefix: str) -> str:
    for _ in range(40):
        code = f"{prefix}-{random.randint(1000, 9999)}"
        exists = conn.execute(f"SELECT 1 FROM {table_name} WHERE code = ?", (code,)).fetchone()
        if not exists:
            return code
    return f"{prefix}-{int(datetime.now(timezone.utc).timestamp()) % 100000}"


def create_reservation(
    *,
    date_str: str,
    period_key: str,
    time_slot: str,
    guests_count: int,
    zone: str,
    guest_name: str,
    guest_phone: str,
    guest_email: str,
    occasion: str = "Casual Dining",
    notes: str = "",
    client_now: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """
    Atomically verify slot & table availability, assign the best-fitting active
    table (smallest max_guests >= guests_count), and store the reservation.
    """
    dt_date.fromisoformat(date_str)
    slot_24 = normalize_hhmm(time_slot)
    guests = max(1, min(int(guests_count), 20))
    now_parts = _parse_client_now(client_now)
    if now_parts:
        cur_date, cur_hhmm = now_parts
        if date_str < cur_date or (date_str == cur_date and slot_24 <= cur_hhmm):
            raise LookupError(f"{format_12h(slot_24)} on {date_str} has already passed.")
    init_db(db_path)

    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            period = conn.execute(
                "SELECT * FROM service_periods WHERE period_key = ?", (period_key,)
            ).fetchone()
            if not period:
                conn.execute("ROLLBACK")
                raise ValueError(f"Unknown service period: {period_key}")

            closed_days = json.loads(period["closed_weekdays"] or "[]")
            if not int(period["is_enabled"]) or _weekday_of(date_str) in closed_days:
                conn.execute("ROLLBACK")
                raise LookupError(f"{period['label']} is closed on {date_str}.")

            valid_slots = _generate_slots(period["start_time"], period["end_time"], int(period["interval_minutes"]))
            if slot_24 not in valid_slots:
                conn.execute("ROLLBACK")
                raise LookupError(f"{format_12h(slot_24)} is outside {period['label']} seating hours.")

            overrides = conn.execute("SELECT * FROM slot_overrides WHERE date = ?", (date_str,)).fetchall()
            for ov in overrides:
                if int(ov["is_closed"]) == 1 and _matches_override(ov, period_key, slot_24, zone):
                    reason = ov["note"] or "Closed by host team"
                    conn.execute("ROLLBACK")
                    raise LookupError(f"{zone} at {format_12h(slot_24)} is unavailable ({reason}).")

            busy_ids = {
                r["table_id"]
                for r in conn.execute(
                    "SELECT table_id FROM reservations WHERE date = ? AND time_slot = ? AND status IN ('confirmed', 'seated')",
                    (date_str, slot_24),
                ).fetchall()
            }

            candidates = conn.execute(
                """
                SELECT * FROM dining_tables
                WHERE is_active = 1
                  AND zone = ?
                  AND min_guests <= ?
                  AND max_guests >= ?
                ORDER BY max_guests ASC, id ASC
                """,
                (zone, guests, guests),
            ).fetchall()

            chosen = next((t for t in candidates if t["id"] not in busy_ids), None)
            if not chosen:
                conn.execute("ROLLBACK")
                raise LookupError(
                    f"All suitable tables in {zone} at {format_12h(slot_24)} are booked for {guests} guests."
                )

            now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
            code = _generate_unique_code(conn, "reservations", "TBL")
            conn.execute(
                """
                INSERT INTO reservations(
                    code, date, period_key, time_slot, guests_count, zone,
                    table_id, table_label, guest_name, guest_phone, guest_email,
                    occasion, notes, status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'confirmed', ?, ?)
                """,
                (
                    code,
                    date_str,
                    period_key,
                    slot_24,
                    guests,
                    zone,
                    chosen["id"],
                    chosen["label"],
                    guest_name.strip(),
                    guest_phone.strip(),
                    guest_email.strip(),
                    occasion.strip() or "Casual Dining",
                    notes.strip(),
                    now_iso,
                    now_iso,
                ),
            )
            conn.execute("COMMIT")
            row = conn.execute("SELECT * FROM reservations WHERE code = ?", (code,)).fetchone()
            out = dict(row)
            out["time_12"] = format_12h(out["time_slot"])
            return out
        except Exception:
            try:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()


def create_pickup_order(
    *,
    pickup_window: str,
    guest_name: str,
    guest_phone: str,
    items: List[Dict[str, Any]],
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    if not items:
        raise ValueError("Order bag cannot be empty")
    init_db(db_path)

    subtotal = round(sum(float(i.get("price", 0)) * int(i.get("qty", 1)) for i in items), 2)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            code = _generate_unique_code(conn, "pickup_orders", "PKP")
            now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
            conn.execute(
                """
                INSERT INTO pickup_orders(code, pickup_window, guest_name, guest_phone, items_json, subtotal, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 'received', ?)
                """,
                (code, pickup_window.strip(), guest_name.strip(), guest_phone.strip(), json.dumps(items), subtotal, now_iso),
            )
            conn.execute("COMMIT")
            row = conn.execute("SELECT * FROM pickup_orders WHERE code = ?", (code,)).fetchone()
            out = dict(row)
            out["items"] = json.loads(out["items_json"])
            return out
        finally:
            conn.close()


def get_admin_overview(date_str: Optional[str] = None, db_path: Optional[Path] = None) -> Dict[str, Any]:
    init_db(db_path)
    target_date = date_str or dt_date.today().isoformat()
    dt_date.fromisoformat(target_date)

    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            res_rows = conn.execute(
                "SELECT * FROM reservations WHERE date = ? ORDER BY time_slot ASC, id ASC",
                (target_date,),
            ).fetchall()
            reservations = []
            for r in res_rows:
                d = dict(r)
                d["time_12"] = format_12h(d["time_slot"])
                reservations.append(d)

            tables = sorted(
                [dict(t) for t in conn.execute("SELECT * FROM dining_tables").fetchall()],
                key=_table_sort_key,
            )

            upcoming_rows = conn.execute(
                """
                SELECT * FROM reservations
                WHERE date >= ? OR status IN ('confirmed', 'seated')
                ORDER BY date ASC, time_slot ASC, id DESC
                LIMIT 60
                """,
                (dt_date.today().isoformat(),),
            ).fetchall()
            upcoming_reservations = []
            for r in upcoming_rows:
                d = dict(r)
                d["time_12"] = format_12h(d["time_slot"])
                upcoming_reservations.append(d)

            all_rows = conn.execute(
                "SELECT * FROM reservations ORDER BY date DESC, time_slot DESC, id DESC LIMIT 400"
            ).fetchall()
            all_reservations = []
            for r in all_rows:
                d = dict(r)
                d["time_12"] = format_12h(d["time_slot"])
                all_reservations.append(d)

            date_map: Dict[str, Dict[str, Any]] = {}
            for row in conn.execute(
                """
                SELECT
                    date,
                    COUNT(*) AS total_count,
                    SUM(CASE WHEN status != 'cancelled' THEN guests_count ELSE 0 END) AS covers
                FROM reservations
                GROUP BY date
                ORDER BY date DESC
                LIMIT 120
                """
            ).fetchall():
                date_map[row["date"]] = {
                    "date": row["date"],
                    "total_count": int(row["total_count"] or 0),
                    "covers": int(row["covers"] or 0),
                    "snapshot_saved_at": None,
                }
            for snap in conn.execute(
                "SELECT snapshot_date, summary_json, saved_at FROM daily_reservation_snapshots ORDER BY snapshot_date DESC LIMIT 120"
            ).fetchall():
                s_sum = json.loads(snap["summary_json"] or "{}")
                dt_key = snap["snapshot_date"]
                if dt_key in date_map:
                    date_map[dt_key]["snapshot_saved_at"] = snap["saved_at"]
                else:
                    date_map[dt_key] = {
                        "date": dt_key,
                        "total_count": int(s_sum.get("total_count", 0)),
                        "covers": int(s_sum.get("total_covers", 0)),
                        "snapshot_saved_at": snap["saved_at"],
                    }
            stored_dates = sorted(date_map.values(), key=lambda item: item["date"], reverse=True)

            periods = []
            for p in conn.execute("SELECT * FROM service_periods ORDER BY start_time").fetchall():
                pd_dict = dict(p)
                pd_dict["closed_weekdays"] = json.loads(pd_dict["closed_weekdays"] or "[]")
                pd_dict["start_12"] = format_12h(pd_dict["start_time"])
                pd_dict["end_12"] = format_12h(pd_dict["end_time"])
                pd_dict["generated_slots"] = [
                    {"time_24": hh, "time_12": format_12h(hh)}
                    for hh in _generate_slots(pd_dict["start_time"], pd_dict["end_time"], int(pd_dict["interval_minutes"]))
                ]
                periods.append(pd_dict)

            overrides = [dict(o) for o in conn.execute("SELECT * FROM slot_overrides ORDER BY date ASC, id DESC").fetchall()]
            orders = []
            for o in conn.execute("SELECT * FROM pickup_orders ORDER BY id DESC LIMIT 30").fetchall():
                od = dict(o)
                od["items"] = json.loads(od["items_json"])
                orders.append(od)

            venue = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM venue_settings").fetchall()}
            return {
                "date": target_date,
                "today": dt_date.today().isoformat(),
                "server_time": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
                "venue": venue,
                "reservations": reservations,
                "upcoming_reservations": upcoming_reservations,
                "all_reservations": all_reservations,
                "stored_dates": stored_dates,
                "tables": tables,
                "periods": periods,
                "overrides": overrides,
                "pickup_orders": orders,
            }
        finally:
            conn.close()


def update_reservation(
    code: str,
    *,
    status: Optional[str] = None,
    date_str: Optional[str] = None,
    time_slot: Optional[str] = None,
    zone: Optional[str] = None,
    guests_count: Optional[int] = None,
    table_id: Optional[str] = None,
    notes: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Allow business/host staff to update status, reschedule, reassign table, or cancel."""
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute("SELECT * FROM reservations WHERE code = ?", (code.upper(),)).fetchone()
            if not cur:
                conn.execute("ROLLBACK")
                raise KeyError(f"Reservation {code} not found")

            new_status = status if status is not None else cur["status"]
            if new_status not in VALID_RESERVATION_STATUSES:
                conn.execute("ROLLBACK")
                raise ValueError(f"Invalid reservation status: {new_status}")

            new_date = date_str or cur["date"]
            dt_date.fromisoformat(new_date)
            new_slot = normalize_hhmm(time_slot) if time_slot else cur["time_slot"]
            new_guests = max(1, min(int(guests_count), 20)) if guests_count is not None else int(cur["guests_count"])
            new_zone = zone or cur["zone"]
            new_notes = notes if notes is not None else cur["notes"]

            new_table_id = table_id or cur["table_id"]
            new_table_label = cur["table_label"]

            # Re-verify table availability if staying active and table/date/time/zone/guests changed
            schedule_changed = (
                new_date != cur["date"]
                or new_slot != cur["time_slot"]
                or new_zone != cur["zone"]
                or new_table_id != cur["table_id"]
                or new_guests != int(cur["guests_count"])
                or (new_status in ACTIVE_BOOKING_STATUSES and cur["status"] not in ACTIVE_BOOKING_STATUSES)
            )

            if new_status in ACTIVE_BOOKING_STATUSES and schedule_changed:
                busy_ids = {
                    r["table_id"]
                    for r in conn.execute(
                        "SELECT table_id FROM reservations WHERE date = ? AND time_slot = ? AND status IN ('confirmed', 'seated') AND code != ?",
                        (new_date, new_slot, code.upper()),
                    ).fetchall()
                }
                if table_id:
                    tbl = conn.execute("SELECT * FROM dining_tables WHERE id = ? AND is_active = 1", (table_id,)).fetchone()
                    if not tbl or tbl["id"] in busy_ids:
                        conn.execute("ROLLBACK")
                        raise LookupError(f"Requested table {table_id} is unavailable at {format_12h(new_slot)}.")
                    new_zone = tbl["zone"]
                    new_table_label = tbl["label"]
                else:
                    candidates = conn.execute(
                        """
                        SELECT * FROM dining_tables
                        WHERE is_active = 1 AND zone = ? AND min_guests <= ? AND max_guests >= ?
                        ORDER BY max_guests ASC, id ASC
                        """,
                        (new_zone, new_guests, new_guests),
                    ).fetchall()
                    chosen = next((t for t in candidates if t["id"] not in busy_ids), None)
                    if not chosen:
                        conn.execute("ROLLBACK")
                        raise LookupError(
                            f"No table available in {new_zone} on {new_date} at {format_12h(new_slot)} for {new_guests} guests."
                        )
                    new_table_id = chosen["id"]
                    new_table_label = chosen["label"]

            now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
            conn.execute(
                """
                UPDATE reservations
                SET status = ?, date = ?, time_slot = ?, guests_count = ?, zone = ?,
                    table_id = ?, table_label = ?, notes = ?, updated_at = ?
                WHERE code = ?
                """,
                (
                    new_status,
                    new_date,
                    new_slot,
                    new_guests,
                    new_zone,
                    new_table_id,
                    new_table_label,
                    new_notes,
                    now_iso,
                    code.upper(),
                ),
            )
            conn.execute("COMMIT")
            row = conn.execute("SELECT * FROM reservations WHERE code = ?", (code.upper(),)).fetchone()
            out = dict(row)
            out["time_12"] = format_12h(out["time_slot"])
            return out
        finally:
            conn.close()


def update_service_period(
    period_key: str,
    *,
    start_time: Optional[str] = None,
    end_time: Optional[str] = None,
    interval_minutes: Optional[int] = None,
    is_enabled: Optional[bool] = None,
    closed_weekdays: Optional[List[int]] = None,
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            cur = conn.execute("SELECT * FROM service_periods WHERE period_key = ?", (period_key,)).fetchone()
            if not cur:
                raise KeyError(f"Service period {period_key} not found")

            s_t = normalize_hhmm(start_time) if start_time else cur["start_time"]
            e_t = normalize_hhmm(end_time) if end_time else cur["end_time"]
            if _minutes(e_t) < _minutes(s_t):
                raise ValueError("end_time cannot be earlier than start_time")
            interval = max(15, min(int(interval_minutes), 120)) if interval_minutes is not None else int(cur["interval_minutes"])
            enabled = int(bool(is_enabled)) if is_enabled is not None else int(cur["is_enabled"])
            closed_json = json.dumps(sorted({int(d) for d in closed_weekdays if 0 <= int(d) <= 6})) if closed_weekdays is not None else cur["closed_weekdays"]

            conn.execute(
                """
                UPDATE service_periods
                SET start_time = ?, end_time = ?, interval_minutes = ?, is_enabled = ?, closed_weekdays = ?
                WHERE period_key = ?
                """,
                (s_t, e_t, interval, enabled, closed_json, period_key),
            )
            row = dict(conn.execute("SELECT * FROM service_periods WHERE period_key = ?", (period_key,)).fetchone())
            row["closed_weekdays"] = json.loads(row["closed_weekdays"] or "[]")
            row["start_12"] = format_12h(row["start_time"])
            row["end_12"] = format_12h(row["end_time"])
            return row
        finally:
            conn.close()


def update_table_status(
    table_id: str,
    *,
    is_active: Optional[bool] = None,
    max_guests: Optional[int] = None,
    label: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            cur = conn.execute("SELECT * FROM dining_tables WHERE id = ?", (table_id,)).fetchone()
            if not cur:
                raise KeyError(f"Table {table_id} not found")
            act = int(bool(is_active)) if is_active is not None else int(cur["is_active"])
            mx = max(1, min(int(max_guests), 20)) if max_guests is not None else int(cur["max_guests"])
            lbl = label.strip() if label else cur["label"]
            conn.execute(
                "UPDATE dining_tables SET is_active = ?, max_guests = ?, label = ? WHERE id = ?",
                (act, mx, lbl, table_id),
            )
            return dict(conn.execute("SELECT * FROM dining_tables WHERE id = ?", (table_id,)).fetchone())
        finally:
            conn.close()


def add_slot_override(
    *,
    date_str: str,
    period_key: str = "*",
    time_slot: str = "*",
    zone: str = "*",
    is_closed: bool = True,
    note: str = "",
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    dt_date.fromisoformat(date_str)
    slot_24 = "*" if time_slot.strip() in ("", "*") else normalize_hhmm(time_slot)
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            cur = conn.execute(
                """
                INSERT INTO slot_overrides(date, period_key, time_slot, zone, is_closed, note)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (date_str, period_key or "*", slot_24, zone or "*", int(bool(is_closed)), note.strip()),
            )
            return dict(conn.execute("SELECT * FROM slot_overrides WHERE id = ?", (cur.lastrowid,)).fetchone())
        finally:
            conn.close()


def delete_slot_override(override_id: int, db_path: Optional[Path] = None) -> bool:
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            cur = conn.execute("DELETE FROM slot_overrides WHERE id = ?", (override_id,))
            return cur.rowcount > 0
        finally:
            conn.close()


def update_pickup_order_status(code: str, status: str, db_path: Optional[Path] = None) -> Dict[str, Any]:
    if status not in VALID_ORDER_STATUSES:
        raise ValueError(f"Invalid order status: {status}")
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            cur = conn.execute("UPDATE pickup_orders SET status = ? WHERE code = ?", (status, code.upper()))
            if cur.rowcount == 0:
                raise KeyError(f"Order {code} not found")
            row = dict(conn.execute("SELECT * FROM pickup_orders WHERE code = ?", (code.upper(),)).fetchone())
            row["items"] = json.loads(row["items_json"])
            return row
        finally:
            conn.close()


def create_table(
    *,
    table_id: str,
    label: str,
    zone: str,
    min_guests: int = 1,
    max_guests: int = 4,
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    tid = re.sub(r"[^A-Za-z0-9_-]+", "", (table_id or "").strip().upper())[:12]
    if not tid:
        raise ValueError("Invalid table_id")
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            exists = conn.execute("SELECT 1 FROM dining_tables WHERE id = ?", (tid,)).fetchone()
            if exists:
                raise ValueError(f"Table {tid} already exists")
            mn = max(1, min(int(min_guests), 20))
            mx = max(mn, min(int(max_guests), 20))
            conn.execute(
                "INSERT INTO dining_tables(id, label, zone, min_guests, max_guests, is_active) VALUES (?, ?, ?, ?, ?, 1)",
                (tid, label.strip(), zone.strip(), mn, mx),
            )
            return dict(conn.execute("SELECT * FROM dining_tables WHERE id = ?", (tid,)).fetchone())
        finally:
            conn.close()


def toggle_zone_tables(zone: str, is_active: bool, db_path: Optional[Path] = None) -> int:
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            cur = conn.execute(
                "UPDATE dining_tables SET is_active = ? WHERE zone = ?",
                (int(bool(is_active)), zone.strip()),
            )
            return cur.rowcount
        finally:
            conn.close()


def update_venue_info(updates: Dict[str, str], db_path: Optional[Path] = None) -> Dict[str, str]:
    allowed = {"venue_name", "address", "phone", "email"}
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            for k, v in updates.items():
                if k in allowed and v is not None:
                    conn.execute(
                        "INSERT INTO venue_settings(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (k, str(v).strip()),
                    )
            return {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM venue_settings").fetchall()}
        finally:
            conn.close()


def _summarize_day_rows(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    active_count = 0
    completed_count = 0
    cancelled_count = 0
    total_covers = 0
    by_period = {"brunch": 0, "lunch": 0, "dinner": 0}
    for r in rows:
        st = r.get("status", "confirmed")
        pk = r.get("period_key", "dinner")
        if pk in by_period:
            by_period[pk] += 1
        if st in ("confirmed", "seated"):
            active_count += 1
            total_covers += int(r.get("guests_count") or 0)
        elif st == "completed":
            completed_count += 1
            total_covers += int(r.get("guests_count") or 0)
        elif st == "cancelled":
            cancelled_count += 1
    return {
        "total_count": len(rows),
        "active_count": active_count,
        "completed_count": completed_count,
        "cancelled_count": cancelled_count,
        "total_covers": total_covers,
        "by_period": by_period,
    }


def get_daily_snapshot(date_str: str, db_path: Optional[Path] = None) -> Dict[str, Any]:
    """Return full-day reservations and any archived database snapshot for date_str."""
    dt_date.fromisoformat(date_str)
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            live_rows = []
            for r in conn.execute(
                "SELECT * FROM reservations WHERE date = ? ORDER BY time_slot ASC, id ASC",
                (date_str,),
            ).fetchall():
                d = dict(r)
                d["time_12"] = format_12h(d["time_slot"])
                live_rows.append(d)

            snap = conn.execute(
                "SELECT bookings_json, summary_json, saved_at FROM daily_reservation_snapshots WHERE snapshot_date = ?",
                (date_str,),
            ).fetchone()
            archived_rows = json.loads(snap["bookings_json"]) if snap else []
            saved_at = snap["saved_at"] if snap else None

            return {
                "date": date_str,
                "reservations": live_rows,
                "summary": _summarize_day_rows(live_rows),
                "snapshot_saved_at": saved_at,
                "archived_reservations": archived_rows,
                "archived_summary": json.loads(snap["summary_json"]) if snap else None,
            }
        finally:
            conn.close()


def save_daily_snapshot(date_str: str, db_path: Optional[Path] = None) -> Dict[str, Any]:
    """Persist a full-day reservation ledger snapshot for date_str into SQLite."""
    dt_date.fromisoformat(date_str)
    init_db(db_path)
    with _DB_LOCK:
        conn = _connect(db_path)
        try:
            rows = []
            for r in conn.execute(
                "SELECT * FROM reservations WHERE date = ? ORDER BY time_slot ASC, id ASC",
                (date_str,),
            ).fetchall():
                d = dict(r)
                d["time_12"] = format_12h(d["time_slot"])
                rows.append(d)

            summary = _summarize_day_rows(rows)
            now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
            conn.execute(
                """
                INSERT INTO daily_reservation_snapshots(snapshot_date, bookings_json, summary_json, saved_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(snapshot_date) DO UPDATE SET
                    bookings_json = excluded.bookings_json,
                    summary_json = excluded.summary_json,
                    saved_at = excluded.saved_at
                """,
                (date_str, json.dumps(rows), json.dumps(summary), now_iso),
            )
            return {
                "date": date_str,
                "reservations": rows,
                "summary": summary,
                "snapshot_saved_at": now_iso,
            }
        finally:
            conn.close()
