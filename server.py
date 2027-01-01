#!/usr/bin/env python3
"""Zero-dependency REST API & static file server for the Financial Ledger app.

Uses Python's built-in sqlite3 and ThreadingHTTPServer so no external packages
are required. Supports real-time updates via Server-Sent Events (/api/events).

Usage:
    python3 server.py [--port 8000] [--host 127.0.0.1] [--db finance.db]
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import json
import math
import mimetypes
import os
import queue
import sqlite3
import threading
import time
import zipfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_DB_PATH = BASE_DIR / "finance.db"
INDEX_PATH = BASE_DIR / "index.html"

ALLOWED_TYPES = {"income", "expense"}
MONTH_NAMES = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
]


def format_month_label(ym: str) -> str:
    year, month = ym.split("-")
    return f"{MONTH_NAMES[int(month) - 1]} {year}"


def current_month_str() -> str:
    today = dt.date.today()
    return f"{today.year:04d}-{today.month:02d}"


def validate_date(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("date must be a string in YYYY-MM-DD format")
    raw = value.strip()
    try:
        parsed = dt.date.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError("date must be a valid YYYY-MM-DD date") from exc
    return parsed.isoformat()


def validate_record_payload(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ValueError("Request body must be a JSON object")

    date = validate_date(payload.get("date"))

    rec_type = str(payload.get("type", "")).strip().lower()
    if rec_type not in ALLOWED_TYPES:
        raise ValueError("type must be 'income' or 'expense'")

    raw_amount = payload.get("amount")
    if isinstance(raw_amount, bool):
        raise ValueError("amount must be a positive number")
    try:
        amount = float(raw_amount)
    except (TypeError, ValueError) as exc:
        raise ValueError("amount must be a positive number") from exc
    if not math.isfinite(amount) or amount <= 0:
        raise ValueError("amount must be a positive finite number")
    amount = round(amount, 2)

    category = str(payload.get("category", "")).strip()
    if not category:
        raise ValueError("category is required")
    if len(category) > 60:
        raise ValueError("category must be 60 characters or fewer")

    description = str(payload.get("description", "")).strip()
    if not description:
        raise ValueError("description (what it was incurred for) is required")
    if len(description) > 240:
        raise ValueError("description must be 240 characters or fewer")

    notes = str(payload.get("notes", "") or "").strip()
    if len(notes) > 500:
        raise ValueError("notes must be 500 characters or fewer")

    return {
        "date": date,
        "type": rec_type,
        "amount": amount,
        "category": category,
        "description": description,
        "notes": notes,
    }


def validate_business_order_payload(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ValueError("Request body must be a JSON object")

    date = validate_date(payload.get("date"))

    rec_type = str(payload.get("type", "")).strip().lower()
    if rec_type not in ALLOWED_TYPES:
        raise ValueError("type must be 'income' or 'expense'")

    raw_amount = payload.get("amount")
    if isinstance(raw_amount, bool):
        raise ValueError("amount must be a positive number")
    try:
        amount = float(raw_amount)
    except (TypeError, ValueError) as exc:
        raise ValueError("amount must be a positive number") from exc
    if not math.isfinite(amount) or amount <= 0:
        raise ValueError("amount must be a positive finite number")
    amount = round(amount, 2)

    order_ref = str(payload.get("order_ref", "") or "").strip()
    if len(order_ref) > 40:
        raise ValueError("order_ref must be 40 characters or fewer")

    party = str(payload.get("party", "") or "").strip()
    if len(party) > 100:
        raise ValueError("party (customer/vendor) must be 100 characters or fewer")

    category = str(payload.get("category", "")).strip()
    if not category:
        raise ValueError("category is required")
    if len(category) > 60:
        raise ValueError("category must be 60 characters or fewer")

    description = str(payload.get("description", "")).strip()
    if not description:
        raise ValueError("description (order details / expense purpose) is required")
    if len(description) > 240:
        raise ValueError("description must be 240 characters or fewer")

    payment_method = str(payload.get("payment_method", "") or "").strip()
    if len(payment_method) > 40:
        raise ValueError("payment_method must be 40 characters or fewer")

    notes = str(payload.get("notes", "") or "").strip()
    if len(notes) > 500:
        raise ValueError("notes must be 500 characters or fewer")

    return {
        "date": date,
        "type": rec_type,
        "order_ref": order_ref,
        "party": party,
        "amount": amount,
        "category": category,
        "description": description,
        "payment_method": payment_method,
        "notes": notes,
    }


class EventBroker:
    """Thread-safe Server-Sent Events pub/sub broker."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subscribers: list[queue.Queue[str]] = []

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=32)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def publish(self, event: str, data: dict[str, Any]) -> None:
        payload = f"event: {event}\ndata: {json.dumps(data)}\n\n"
        with self._lock:
            subscribers = list(self._subscribers)
        for q in subscribers:
            try:
                q.put_nowait(payload)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(payload)
                except (queue.Empty, queue.Full):
                    pass


class FinanceDB:
    """SQLite persistence layer for financial records."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _init_schema(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    date TEXT NOT NULL,
                    type TEXT NOT NULL CHECK(type IN ('income', 'expense')),
                    amount REAL NOT NULL CHECK(amount > 0),
                    category TEXT NOT NULL,
                    description TEXT NOT NULL,
                    notes TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_records_date ON records(date)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_records_type ON records(type)"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS business_orders (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    date TEXT NOT NULL,
                    type TEXT NOT NULL CHECK(type IN ('income', 'expense')),
                    order_ref TEXT NOT NULL DEFAULT '',
                    party TEXT NOT NULL DEFAULT '',
                    amount REAL NOT NULL CHECK(amount > 0),
                    category TEXT NOT NULL,
                    description TEXT NOT NULL,
                    payment_method TEXT NOT NULL DEFAULT '',
                    notes TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_business_date ON business_orders(date)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_business_type ON business_orders(type)"
            )
            conn.commit()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": row["id"],
            "date": row["date"],
            "type": row["type"],
            "amount": round(float(row["amount"]), 2),
            "category": row["category"],
            "description": row["description"],
            "notes": row["notes"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def list_records(self, filters: dict[str, str] | None = None) -> list[dict[str, Any]]:
        filters = filters or {}
        clauses: list[str] = []
        params: list[Any] = []

        month = filters.get("month", "").strip()
        if month:
            clauses.append("substr(date, 1, 7) = ?")
            params.append(month)

        rec_type = filters.get("type", "").strip().lower()
        if rec_type in ALLOWED_TYPES:
            clauses.append("type = ?")
            params.append(rec_type)

        category = filters.get("category", "").strip()
        if category:
            clauses.append("LOWER(category) = LOWER(?)")
            params.append(category)

        date_from = filters.get("from", "").strip()
        if date_from:
            clauses.append("date >= ?")
            params.append(date_from)

        date_to = filters.get("to", "").strip()
        if date_to:
            clauses.append("date <= ?")
            params.append(date_to)

        q = filters.get("q", "").strip()
        if q:
            like = f"%{q}%"
            clauses.append(
                "(LOWER(description) LIKE LOWER(?) OR LOWER(category) LIKE LOWER(?) OR LOWER(notes) LIKE LOWER(?))"
            )
            params.extend([like, like, like])

        sort_map = {
            "date_desc": "date DESC, id DESC",
            "date_asc": "date ASC, id ASC",
            "amount_desc": "amount DESC, date DESC, id DESC",
            "amount_asc": "amount ASC, date DESC, id DESC",
        }
        order_by = sort_map.get(filters.get("sort", "date_desc"), "date DESC, id DESC")

        sql = "SELECT * FROM records"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += f" ORDER BY {order_by}"

        with self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def get_record(self, record_id: int) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM records WHERE id = ?", (record_id,)
            ).fetchone()
        return self._row_to_dict(row) if row else None

    def create_record(self, data: dict[str, Any]) -> dict[str, Any]:
        now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO records (date, type, amount, category, description, notes, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    data["date"],
                    data["type"],
                    data["amount"],
                    data["category"],
                    data["description"],
                    data.get("notes", ""),
                    now,
                    now,
                ),
            )
            conn.commit()
            row = conn.execute(
                "SELECT * FROM records WHERE id = ?", (cur.lastrowid,)
            ).fetchone()
        return self._row_to_dict(row)

    def update_record(self, record_id: int, data: dict[str, Any]) -> dict[str, Any] | None:
        now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE records
                SET date = ?, type = ?, amount = ?, category = ?, description = ?, notes = ?, updated_at = ?
                WHERE id = ?
                """,
                (
                    data["date"],
                    data["type"],
                    data["amount"],
                    data["category"],
                    data["description"],
                    data.get("notes", ""),
                    now,
                    record_id,
                ),
            )
            conn.commit()
            if cur.rowcount == 0:
                return None
            row = conn.execute(
                "SELECT * FROM records WHERE id = ?", (record_id,)
            ).fetchone()
        return self._row_to_dict(row)

    def delete_record(self, record_id: int) -> bool:
        with self._lock, self._connect() as conn:
            cur = conn.execute("DELETE FROM records WHERE id = ?", (record_id,))
            conn.commit()
            return cur.rowcount > 0

    def clear_all(self) -> int:
        with self._lock, self._connect() as conn:
            cur = conn.execute("DELETE FROM records")
            conn.commit()
            return cur.rowcount

    def count_records(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT COUNT(*) AS cnt FROM records").fetchone()
        return int(row["cnt"]) if row else 0

    def seed_sample_data(self) -> int:
        """Insert 6 months of realistic sample records relative to today."""
        today = dt.date.today()
        # Generate previous 5 completed months + current month
        months: list[tuple[int, int]] = []
        for offset in range(5, -1, -1):
            y = today.year
            m = today.month - offset
            while m <= 0:
                m += 12
                y -= 1
            months.append((y, m))

        monthly_templates = [
            # (salary, freelance, rent, groceries, utilities, transport, dining, extra)
            (4200, 450, 1450, 410, 145, 130, 195, ("Health", "Dental checkup", 180)),
            (4200, 720, 1450, 435, 152, 118, 220, ("Shopping", "Work desk lamp", 85)),
            (4200, 300, 1450, 390, 168, 142, 175, ("Subscriptions", "Cloud & software bundle", 64)),
            (4450, 600, 1450, 460, 158, 125, 240, ("Travel", "Weekend train tickets", 210)),
            (4450, 880, 1450, 428, 172, 136, 205, ("Education", "Online data course", 149)),
            (4450, 350, 1450, 260, 148, 74, 112, ("Subscriptions", "Cloud & software bundle", 64)),
        ]

        now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        rows_to_insert: list[tuple[Any, ...]] = []
        for idx, (year, month) in enumerate(months):
            sal, free, rent, groc, util, trans, dine, extra = monthly_templates[idx]
            is_current = (year, month) == (today.year, today.month)

            def safe_day(day: int) -> str:
                if is_current:
                    day = min(day, max(1, today.day))
                return dt.date(year, month, day).isoformat()

            rows_to_insert.extend([
                (safe_day(1), "income", sal, "Salary", "Monthly base salary deposit", "Direct deposit", now, now),
                (safe_day(1), "expense", rent, "Housing", "Apartment monthly rent", "Auto-pay", now, now),
                (safe_day(5), "expense", groc * 0.55, "Groceries", "Fresh market & pantry stock", "", now, now),
                (safe_day(9), "expense", util, "Utilities", "Electricity, water & fiber internet", "", now, now),
                (safe_day(12), "expense", trans, "Transport", "Fuel & commuter transit pass", "", now, now),
                (safe_day(14), "income", free, "Freelance", "UI consulting & audit project", "Invoice paid", now, now),
                (safe_day(18), "expense", groc * 0.45, "Groceries", "Weekly supermarket restock", "", now, now),
                (safe_day(21), "expense", dine, "Dining", "Restaurants & coffee shops", "", now, now),
                (safe_day(24), "expense", extra[2], extra[0], extra[1], "Sample entry", now, now),
            ])

        with self._lock, self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO records (date, type, amount, category, description, notes, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows_to_insert,
            )
            conn.commit()
        return len(rows_to_insert)

    def compute_analytics(self, month_filter: str = "") -> dict[str, Any]:
        with self._connect() as conn:
            monthly_rows = conn.execute(
                """
                SELECT
                    substr(date, 1, 7) AS month,
                    SUM(CASE WHEN type = 'income' THEN amount ELSE 0 END) AS income,
                    SUM(CASE WHEN type = 'expense' THEN amount ELSE 0 END) AS expense,
                    COUNT(*) AS tx_count
                FROM records
                GROUP BY substr(date, 1, 7)
                ORDER BY month ASC
                """
            ).fetchall()

            totals_row = conn.execute(
                """
                SELECT
                    COALESCE(SUM(CASE WHEN type = 'income' THEN amount ELSE 0 END), 0) AS total_income,
                    COALESCE(SUM(CASE WHEN type = 'expense' THEN amount ELSE 0 END), 0) AS total_expense,
                    COUNT(*) AS record_count
                FROM records
                """
            ).fetchone()

            cat_params: list[Any] = []
            cat_where = ""
            if month_filter:
                cat_where = "WHERE substr(date, 1, 7) = ?"
                cat_params.append(month_filter)

            cat_rows = conn.execute(
                f"""
                SELECT type, category, SUM(amount) AS total, COUNT(*) AS count
                FROM records
                {cat_where}
                GROUP BY type, category
                ORDER BY type ASC, total DESC
                """,
                cat_params,
            ).fetchall()

            distinct_cats_rows = conn.execute(
                "SELECT type, category FROM records GROUP BY type, category ORDER BY type, category"
            ).fetchall()

        cur_month = current_month_str()
        monthly: list[dict[str, Any]] = []
        running_balance = 0.0
        cum_income = 0.0
        cum_expense = 0.0

        completed_income_sum = 0.0
        completed_expense_sum = 0.0
        completed_count = 0

        for i, row in enumerate(monthly_rows, start=1):
            ym = row["month"]
            inc = round(float(row["income"] or 0.0), 2)
            exp = round(float(row["expense"] or 0.0), 2)
            net = round(inc - exp, 2)
            running_balance = round(running_balance + net, 2)
            cum_income += inc
            cum_expense += exp
            cum_net = cum_income - cum_expense
            is_complete = ym < cur_month

            if is_complete:
                completed_income_sum += inc
                completed_expense_sum += exp
                completed_count += 1

            savings_rate = round((net / inc) * 100.0, 1) if inc > 0 else 0.0

            monthly.append({
                "month": ym,
                "label": format_month_label(ym),
                "is_complete": is_complete,
                "income": inc,
                "expense": exp,
                "net": net,
                "running_balance": running_balance,
                "savings_rate": savings_rate,
                "cumulative_avg_income": round(cum_income / i, 2),
                "cumulative_avg_expense": round(cum_expense / i, 2),
                "cumulative_avg_net": round(cum_net / i, 2),
                "tx_count": int(row["tx_count"]),
            })

        total_income = round(float(totals_row["total_income"] or 0.0), 2)
        total_expense = round(float(totals_row["total_expense"] or 0.0), 2)
        net_balance = round(total_income - total_expense, 2)
        record_count = int(totals_row["record_count"] or 0)
        month_count = len(monthly)

        avg_all_income = round(total_income / month_count, 2) if month_count else 0.0
        avg_all_expense = round(total_expense / month_count, 2) if month_count else 0.0
        avg_all_net = round(net_balance / month_count, 2) if month_count else 0.0

        avg_comp_income = round(completed_income_sum / completed_count, 2) if completed_count else 0.0
        avg_comp_expense = round(completed_expense_sum / completed_count, 2) if completed_count else 0.0
        avg_comp_net = round((completed_income_sum - completed_expense_sum) / completed_count, 2) if completed_count else 0.0

        savings_rate_all = round((net_balance / total_income) * 100.0, 1) if total_income > 0 else 0.0

        # Primary monthly average prefers completed months if any exist, else all recorded months
        primary_avg_basis = "completed" if completed_count > 0 else "all"
        primary_month_count = completed_count if completed_count > 0 else month_count

        # Build category breakdown with percentages within each type
        cat_totals_by_type = {"income": 0.0, "expense": 0.0}
        raw_cats: list[dict[str, Any]] = []
        for r in cat_rows:
            t = r["type"]
            val = round(float(r["total"] or 0.0), 2)
            cat_totals_by_type[t] += val
            raw_cats.append({
                "type": t,
                "category": r["category"],
                "total": val,
                "count": int(r["count"]),
            })

        categories: dict[str, list[dict[str, Any]]] = {"income": [], "expense": []}
        for c in raw_cats:
            denom = cat_totals_by_type[c["type"]]
            c["pct"] = round((c["total"] / denom) * 100.0, 1) if denom > 0 else 0.0
            categories[c["type"]].append(c)

        known_categories: dict[str, list[str]] = {"income": [], "expense": []}
        for r in distinct_cats_rows:
            known_categories[r["type"]].append(r["category"])

        return {
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "current_month": cur_month,
            "month_filter": month_filter or None,
            "overall": {
                "total_income": total_income,
                "total_expense": total_expense,
                "net_balance": net_balance,
                "savings_rate": savings_rate_all,
                "record_count": record_count,
                "month_count": month_count,
                "completed_month_count": completed_count,
                "avg_monthly_income": avg_all_income,
                "avg_monthly_expense": avg_all_expense,
                "avg_monthly_net": avg_all_net,
            },
            "completed_averages": {
                "month_count": completed_count,
                "avg_monthly_income": avg_comp_income,
                "avg_monthly_expense": avg_comp_expense,
                "avg_monthly_net": avg_comp_net,
                "primary_basis": primary_avg_basis,
                "primary_month_count": primary_month_count,
                "primary_avg_income": avg_comp_income if completed_count else avg_all_income,
                "primary_avg_expense": avg_comp_expense if completed_count else avg_all_expense,
                "primary_avg_net": avg_comp_net if completed_count else avg_all_net,
            },
            "monthly": monthly,
            "categories": categories,
            "known_categories": known_categories,
        }

    # --- Business Daily Orders & Monthly Report ---

    @staticmethod
    def _business_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": row["id"],
            "date": row["date"],
            "type": row["type"],
            "order_ref": row["order_ref"],
            "party": row["party"],
            "amount": round(float(row["amount"]), 2),
            "category": row["category"],
            "description": row["description"],
            "payment_method": row["payment_method"],
            "notes": row["notes"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def list_business_orders(self, filters: dict[str, str] | None = None) -> list[dict[str, Any]]:
        filters = filters or {}
        clauses: list[str] = []
        params: list[Any] = []

        month = filters.get("month", "").strip()
        if month:
            clauses.append("substr(date, 1, 7) = ?")
            params.append(month)

        exact_date = filters.get("date", "").strip()
        if exact_date:
            clauses.append("date = ?")
            params.append(exact_date)

        rec_type = filters.get("type", "").strip().lower()
        if rec_type in ALLOWED_TYPES:
            clauses.append("type = ?")
            params.append(rec_type)

        category = filters.get("category", "").strip()
        if category:
            clauses.append("LOWER(category) = LOWER(?)")
            params.append(category)

        q = filters.get("q", "").strip()
        if q:
            like = f"%{q}%"
            clauses.append(
                "(LOWER(description) LIKE LOWER(?) OR LOWER(category) LIKE LOWER(?) OR "
                "LOWER(order_ref) LIKE LOWER(?) OR LOWER(party) LIKE LOWER(?) OR LOWER(notes) LIKE LOWER(?))"
            )
            params.extend([like, like, like, like, like])

        sort_map = {
            "date_desc": "date DESC, id DESC",
            "date_asc": "date ASC, id ASC",
            "amount_desc": "amount DESC, date DESC, id DESC",
            "amount_asc": "amount ASC, date DESC, id DESC",
        }
        order_by = sort_map.get(filters.get("sort", "date_desc"), "date DESC, id DESC")

        sql = "SELECT * FROM business_orders"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += f" ORDER BY {order_by}"

        with self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._business_row_to_dict(r) for r in rows]

    def get_business_order(self, order_id: int) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM business_orders WHERE id = ?", (order_id,)
            ).fetchone()
        return self._business_row_to_dict(row) if row else None

    def create_business_order(self, data: dict[str, Any]) -> dict[str, Any]:
        now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO business_orders
                (date, type, order_ref, party, amount, category, description, payment_method, notes, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    data["date"],
                    data["type"],
                    data.get("order_ref", ""),
                    data.get("party", ""),
                    data["amount"],
                    data["category"],
                    data["description"],
                    data.get("payment_method", ""),
                    data.get("notes", ""),
                    now,
                    now,
                ),
            )
            conn.commit()
            row = conn.execute(
                "SELECT * FROM business_orders WHERE id = ?", (cur.lastrowid,)
            ).fetchone()
        return self._business_row_to_dict(row)

    def update_business_order(self, order_id: int, data: dict[str, Any]) -> dict[str, Any] | None:
        now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE business_orders
                SET date = ?, type = ?, order_ref = ?, party = ?, amount = ?,
                    category = ?, description = ?, payment_method = ?, notes = ?, updated_at = ?
                WHERE id = ?
                """,
                (
                    data["date"],
                    data["type"],
                    data.get("order_ref", ""),
                    data.get("party", ""),
                    data["amount"],
                    data["category"],
                    data["description"],
                    data.get("payment_method", ""),
                    data.get("notes", ""),
                    now,
                    order_id,
                ),
            )
            conn.commit()
            if cur.rowcount == 0:
                return None
            row = conn.execute(
                "SELECT * FROM business_orders WHERE id = ?", (order_id,)
            ).fetchone()
        return self._business_row_to_dict(row)

    def delete_business_order(self, order_id: int) -> bool:
        with self._lock, self._connect() as conn:
            cur = conn.execute("DELETE FROM business_orders WHERE id = ?", (order_id,))
            conn.commit()
            return cur.rowcount > 0

    def clear_business_orders(self) -> int:
        with self._lock, self._connect() as conn:
            cur = conn.execute("DELETE FROM business_orders")
            conn.commit()
            return cur.rowcount

    def seed_business_sample_data(self) -> int:
        """Insert 3 months of realistic daily business order income & expenses."""
        today = dt.date.today()
        months: list[tuple[int, int]] = []
        for offset in range(2, -1, -1):
            y = today.year
            m = today.month - offset
            while m <= 0:
                m += 12
                y -= 1
            months.append((y, m))

        customers = [
            "Harbor Cafe", "Nimal Retail", "Bright Events", "Perera & Sons",
            "City Mart", "Green Leaf Co", "Sunrise Studio", "Walk-in Customer",
        ]
        suppliers = [
            "Metro Packaging", "Apex Distributors", "QuickCourier",
            "Prime Materials", "CloudAds Platform", "Valley Wholesalers",
        ]
        now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        rows_to_insert: list[tuple[Any, ...]] = []
        seq = 1001

        for m_idx, (year, month) in enumerate(months):
            is_current = (year, month) == (today.year, today.month)
            scale = 1.0 + m_idx * 0.08
            days = [2, 5, 8, 12, 16, 19, 23, 26] if not is_current else [1]

            if is_current:
                max_day = max(1, today.day)
                days = sorted({min(d, max_day) for d in [1, 2]})

            for d_idx, day in enumerate(days):
                date_str = dt.date(year, month, day).isoformat()
                cust = customers[(m_idx * 3 + d_idx) % len(customers)]
                supp = suppliers[(m_idx * 2 + d_idx) % len(suppliers)]
                pay_in = ["Bank Transfer", "Card", "Cash", "Online"][d_idx % 4]
                pay_out = ["Bank Transfer", "Card", "Cash"][d_idx % 3]

                order_amt = round((340 + (d_idx % 4) * 145 + m_idx * 55) * scale, 2)
                cat_in = "Wholesale" if order_amt >= 600 else ("Service Order" if d_idx % 3 == 0 else "Product Order")
                rows_to_insert.append((
                    date_str, "income", f"ORD-{seq}", cust, order_amt,
                    cat_in, f"{cat_in} — batch fulfillment for {cust}", pay_in, "Sample order", now, now,
                ))
                seq += 1

                if d_idx % 2 == 0:
                    exp_amt = round((120 + (d_idx % 3) * 85) * scale, 2)
                    exp_cat = ["Materials / Stock", "Packaging", "Shipping / Delivery", "Ads / Marketing"][(d_idx // 2) % 4]
                    rows_to_insert.append((
                        date_str, "expense", f"EXP-{seq}", supp, exp_amt,
                        exp_cat, f"{exp_cat} paid to {supp}", pay_out, "Sample expense", now, now,
                    ))
                    seq += 1

                if not is_current and d_idx in (1, 5):
                    extra_amt = round((220 + d_idx * 35) * scale, 2)
                    cust2 = customers[(d_idx + 2) % len(customers)]
                    rows_to_insert.append((
                        date_str, "income", f"ORD-{seq}", cust2, extra_amt,
                        "Product Order", f"Repeat daily order from {cust2}", "Cash", "Same-day dispatch", now, now,
                    ))
                    seq += 1

        with self._lock, self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO business_orders
                (date, type, order_ref, party, amount, category, description, payment_method, notes, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows_to_insert,
            )
            conn.commit()
        return len(rows_to_insert)

    def compute_business_report(self, month_filter: str = "") -> dict[str, Any]:
        with self._connect() as conn:
            monthly_rows = conn.execute(
                """
                SELECT
                    substr(date, 1, 7) AS month,
                    SUM(CASE WHEN type = 'income' THEN amount ELSE 0 END) AS income,
                    SUM(CASE WHEN type = 'expense' THEN amount ELSE 0 END) AS expense,
                    SUM(CASE WHEN type = 'income' THEN 1 ELSE 0 END) AS income_orders,
                    SUM(CASE WHEN type = 'expense' THEN 1 ELSE 0 END) AS expense_count,
                    COUNT(*) AS entry_count
                FROM business_orders
                GROUP BY substr(date, 1, 7)
                ORDER BY month ASC
                """
            ).fetchall()

            totals_row = conn.execute(
                """
                SELECT
                    COALESCE(SUM(CASE WHEN type = 'income' THEN amount ELSE 0 END), 0) AS total_income,
                    COALESCE(SUM(CASE WHEN type = 'expense' THEN amount ELSE 0 END), 0) AS total_expense,
                    SUM(CASE WHEN type = 'income' THEN 1 ELSE 0 END) AS income_count,
                    SUM(CASE WHEN type = 'expense' THEN 1 ELSE 0 END) AS expense_count,
                    COUNT(*) AS entry_count
                FROM business_orders
                """
            ).fetchone()

            distinct_cats_rows = conn.execute(
                "SELECT type, category FROM business_orders GROUP BY type, category ORDER BY type, category"
            ).fetchall()

        cur_month = current_month_str()
        monthly: list[dict[str, Any]] = []
        monthly_by_key: dict[str, dict[str, Any]] = {}
        running_profit = 0.0
        cum_inc = 0.0
        cum_exp = 0.0
        comp_inc_sum = 0.0
        comp_exp_sum = 0.0
        comp_count = 0

        for i, row in enumerate(monthly_rows, start=1):
            ym = row["month"]
            inc = round(float(row["income"] or 0.0), 2)
            exp = round(float(row["expense"] or 0.0), 2)
            profit = round(inc - exp, 2)
            running_profit = round(running_profit + profit, 2)
            cum_inc += inc
            cum_exp += exp
            cum_profit = cum_inc - cum_exp
            is_complete = ym < cur_month
            if is_complete:
                comp_inc_sum += inc
                comp_exp_sum += exp
                comp_count += 1
            margin = round((profit / inc) * 100.0, 1) if inc > 0 else 0.0

            item = {
                "month": ym,
                "label": format_month_label(ym),
                "is_complete": is_complete,
                "income": inc,
                "expense": exp,
                "profit": profit,
                "running_profit": running_profit,
                "margin_pct": margin,
                "income_orders": int(row["income_orders"] or 0),
                "expense_count": int(row["expense_count"] or 0),
                "entry_count": int(row["entry_count"] or 0),
                "cumulative_avg_income": round(cum_inc / i, 2),
                "cumulative_avg_expense": round(cum_exp / i, 2),
                "cumulative_avg_profit": round(cum_profit / i, 2),
            }
            monthly.append(item)
            monthly_by_key[ym] = item

        total_income = round(float(totals_row["total_income"] or 0.0), 2)
        total_expense = round(float(totals_row["total_expense"] or 0.0), 2)
        net_profit = round(total_income - total_expense, 2)
        margin_all = round((net_profit / total_income) * 100.0, 1) if total_income > 0 else 0.0
        entry_count = int(totals_row["entry_count"] or 0)
        income_count = int(totals_row["income_count"] or 0)
        expense_count = int(totals_row["expense_count"] or 0)
        month_count = len(monthly)

        avg_all_inc = round(total_income / month_count, 2) if month_count else 0.0
        avg_all_exp = round(total_expense / month_count, 2) if month_count else 0.0
        avg_all_profit = round(net_profit / month_count, 2) if month_count else 0.0

        avg_comp_inc = round(comp_inc_sum / comp_count, 2) if comp_count else 0.0
        avg_comp_exp = round(comp_exp_sum / comp_count, 2) if comp_count else 0.0
        avg_comp_profit = round((comp_inc_sum - comp_exp_sum) / comp_count, 2) if comp_count else 0.0

        # Choose selected month for the Monthly Business Report
        if month_filter:
            selected_month = month_filter
        elif monthly:
            selected_month = monthly[-1]["month"]
        else:
            selected_month = cur_month

        # Fetch detailed report data for selected_month
        with self._connect() as conn:
            daily_rows = conn.execute(
                """
                SELECT
                    date,
                    SUM(CASE WHEN type = 'income' THEN amount ELSE 0 END) AS income,
                    SUM(CASE WHEN type = 'expense' THEN amount ELSE 0 END) AS expense,
                    SUM(CASE WHEN type = 'income' THEN 1 ELSE 0 END) AS income_orders,
                    SUM(CASE WHEN type = 'expense' THEN 1 ELSE 0 END) AS expense_count,
                    COUNT(*) AS entry_count
                FROM business_orders
                WHERE substr(date, 1, 7) = ?
                GROUP BY date
                ORDER BY date ASC
                """,
                (selected_month,),
            ).fetchall()

            cat_rows = conn.execute(
                """
                SELECT type, category, SUM(amount) AS total, COUNT(*) AS count
                FROM business_orders
                WHERE substr(date, 1, 7) = ?
                GROUP BY type, category
                ORDER BY type ASC, total DESC
                """,
                (selected_month,),
            ).fetchall()

            pay_rows = conn.execute(
                """
                SELECT
                    CASE WHEN TRIM(payment_method) = '' THEN 'Unspecified' ELSE TRIM(payment_method) END AS method,
                    SUM(CASE WHEN type = 'income' THEN amount ELSE 0 END) AS income,
                    SUM(CASE WHEN type = 'expense' THEN amount ELSE 0 END) AS expense,
                    COUNT(*) AS count
                FROM business_orders
                WHERE substr(date, 1, 7) = ?
                GROUP BY method
                ORDER BY (income + expense) DESC
                """,
                (selected_month,),
            ).fetchall()

            party_rows = conn.execute(
                """
                SELECT type, TRIM(party) AS party, SUM(amount) AS total, COUNT(*) AS count
                FROM business_orders
                WHERE substr(date, 1, 7) = ? AND TRIM(party) != ''
                GROUP BY type, TRIM(party)
                ORDER BY type ASC, total DESC
                """,
                (selected_month,),
            ).fetchall()

        daily: list[dict[str, Any]] = []
        daily_running = 0.0
        m_income = 0.0
        m_expense = 0.0
        m_inc_orders = 0
        m_exp_count = 0

        for r in daily_rows:
            d_inc = round(float(r["income"] or 0.0), 2)
            d_exp = round(float(r["expense"] or 0.0), 2)
            d_profit = round(d_inc - d_exp, 2)
            daily_running = round(daily_running + d_profit, 2)
            m_income += d_inc
            m_expense += d_exp
            m_inc_orders += int(r["income_orders"] or 0)
            m_exp_count += int(r["expense_count"] or 0)
            day_num = r["date"].split("-")[2]
            daily.append({
                "date": r["date"],
                "day_label": f"{int(day_num)}",
                "income": d_inc,
                "expense": d_exp,
                "profit": d_profit,
                "running_profit": daily_running,
                "income_orders": int(r["income_orders"] or 0),
                "expense_count": int(r["expense_count"] or 0),
                "entry_count": int(r["entry_count"] or 0),
            })

        m_income = round(m_income, 2)
        m_expense = round(m_expense, 2)
        m_profit = round(m_income - m_expense, 2)
        m_margin = round((m_profit / m_income) * 100.0, 1) if m_income > 0 else 0.0
        active_days = len(daily)
        avg_order_value = round(m_income / m_inc_orders, 2) if m_inc_orders > 0 else 0.0
        avg_daily_income = round(m_income / active_days, 2) if active_days > 0 else 0.0
        avg_daily_expense = round(m_expense / active_days, 2) if active_days > 0 else 0.0
        avg_daily_profit = round(m_profit / active_days, 2) if active_days > 0 else 0.0

        best_day = max(daily, key=lambda x: x["profit"]) if daily else None
        worst_day = min(daily, key=lambda x: x["profit"]) if daily else None

        # Previous month comparison (if present in data)
        prev_month_info = None
        month_keys = [m["month"] for m in monthly]
        if selected_month in month_keys:
            idx = month_keys.index(selected_month)
            if idx > 0:
                pm = monthly[idx - 1]
                def pct_change(curr: float, prev: float) -> float | None:
                    if prev == 0:
                        return None
                    return round(((curr - prev) / abs(prev)) * 100.0, 1)
                prev_month_info = {
                    "month": pm["month"],
                    "label": pm["label"],
                    "income": pm["income"],
                    "expense": pm["expense"],
                    "profit": pm["profit"],
                    "income_change_pct": pct_change(m_income, pm["income"]),
                    "expense_change_pct": pct_change(m_expense, pm["expense"]),
                    "profit_change_pct": pct_change(m_profit, pm["profit"]),
                }

        cat_totals = {"income": 0.0, "expense": 0.0}
        cat_raw: list[dict[str, Any]] = []
        for r in cat_rows:
            t = r["type"]
            val = round(float(r["total"] or 0.0), 2)
            cat_totals[t] += val
            cat_raw.append({
                "type": t,
                "category": r["category"],
                "total": val,
                "count": int(r["count"] or 0),
            })
        month_categories: dict[str, list[dict[str, Any]]] = {"income": [], "expense": []}
        for c in cat_raw:
            denom = cat_totals[c["type"]]
            c["pct"] = round((c["total"] / denom) * 100.0, 1) if denom > 0 else 0.0
            month_categories[c["type"]].append(c)

        payment_methods = [
            {
                "method": r["method"],
                "income": round(float(r["income"] or 0.0), 2),
                "expense": round(float(r["expense"] or 0.0), 2),
                "net": round(float(r["income"] or 0.0) - float(r["expense"] or 0.0), 2),
                "count": int(r["count"] or 0),
            }
            for r in pay_rows
        ]

        top_parties: dict[str, list[dict[str, Any]]] = {"income": [], "expense": []}
        for r in party_rows:
            t = r["type"]
            if len(top_parties[t]) < 6:
                top_parties[t].append({
                    "party": r["party"],
                    "total": round(float(r["total"] or 0.0), 2),
                    "count": int(r["count"] or 0),
                })

        known_categories: dict[str, list[str]] = {"income": [], "expense": []}
        for r in distinct_cats_rows:
            known_categories[r["type"]].append(r["category"])

        return {
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "current_month": cur_month,
            "selected_month": selected_month,
            "available_months": list(reversed(monthly)),
            "overall": {
                "total_income": total_income,
                "total_expense": total_expense,
                "net_profit": net_profit,
                "margin_pct": margin_all,
                "entry_count": entry_count,
                "income_count": income_count,
                "expense_count": expense_count,
                "month_count": month_count,
                "completed_month_count": comp_count,
                "avg_monthly_income": avg_all_inc,
                "avg_monthly_expense": avg_all_exp,
                "avg_monthly_profit": avg_all_profit,
                "completed_avg_income": avg_comp_inc,
                "completed_avg_expense": avg_comp_exp,
                "completed_avg_profit": avg_comp_profit,
                "primary_basis": "completed" if comp_count > 0 else "all",
                "primary_month_count": comp_count if comp_count > 0 else month_count,
                "primary_avg_income": avg_comp_inc if comp_count > 0 else avg_all_inc,
                "primary_avg_expense": avg_comp_exp if comp_count > 0 else avg_all_exp,
                "primary_avg_profit": avg_comp_profit if comp_count > 0 else avg_all_profit,
            },
            "month_report": {
                "month": selected_month,
                "label": format_month_label(selected_month),
                "is_complete": selected_month < cur_month,
                "total_income": m_income,
                "total_expense": m_expense,
                "net_profit": m_profit,
                "margin_pct": m_margin,
                "income_orders_count": m_inc_orders,
                "expense_count": m_exp_count,
                "total_entries": m_inc_orders + m_exp_count,
                "active_days": active_days,
                "avg_order_value": avg_order_value,
                "avg_daily_income": avg_daily_income,
                "avg_daily_expense": avg_daily_expense,
                "avg_daily_profit": avg_daily_profit,
                "best_day": best_day,
                "worst_day": worst_day,
                "prev_month": prev_month_info,
                "daily": daily,
                "categories": month_categories,
                "payment_methods": payment_methods,
                "top_parties": top_parties,
            },
            "monthly": monthly,
            "known_categories": known_categories,
        }


def make_handler(db: FinanceDB, broker: EventBroker):
    class FinanceHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            # Keep server output concise
            ts = dt.datetime.now().strftime("%H:%M:%S")
            print(f"[{ts}] {self.address_string()} {format % args}")

        def _set_cors_headers(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")

        def _send_json(self, status: int, data: Any) -> None:
            body = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self._set_cors_headers()
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_error_json(self, status: int, message: str) -> None:
            self._send_json(status, {"error": message})

        def _read_json_body(self) -> Any:
            raw_len = self.headers.get("Content-Length", "0")
            try:
                length = int(raw_len)
            except ValueError as exc:
                raise ValueError("Invalid Content-Length header") from exc
            if length <= 0 or length > 1_000_000:
                raise ValueError("Request body must be between 1 and 1,000,000 bytes")
            raw = self.rfile.read(length)
            try:
                return json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                raise ValueError("Invalid JSON payload") from exc

        def _serve_file(self, path: Path) -> None:
            if not path.is_file():
                self._send_error_json(HTTPStatus.NOT_FOUND, "File not found")
                return
            content = path.read_bytes()
            ctype, _ = mimetypes.guess_type(str(path))
            self.send_response(HTTPStatus.OK)
            self._set_cors_headers()
            self.send_header("Content-Type", f"{ctype or 'application/octet-stream'}; charset=utf-8")
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(content)

        def _handle_sse(self) -> None:
            self.send_response(HTTPStatus.OK)
            self._set_cors_headers()
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()

            q = broker.subscribe()
            try:
                hello = f"event: connected\ndata: {json.dumps({'status': 'connected', 'ts': time.time()})}\n\n"
                self.wfile.write(hello.encode("utf-8"))
                self.wfile.flush()

                while True:
                    try:
                        msg = q.get(timeout=15.0)
                        self.wfile.write(msg.encode("utf-8"))
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                pass
            finally:
                broker.unsubscribe(q)

        @staticmethod
        def _safe_cell(val: Any) -> str:
            text = "" if val is None else str(val)
            if text and text[0] in ("=", "+", "-", "@"):
                return "'" + text
            return text

        def _build_personal_csv_bytes(self, filters: dict[str, str] | None = None) -> bytes:
            records = db.list_records(filters or {})
            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow(["ID", "Date", "Type", "Category", "Description", "Amount", "Notes"])
            inc_sum = 0.0
            exp_sum = 0.0
            for r in records:
                if r["type"] == "income":
                    inc_sum += r["amount"]
                else:
                    exp_sum += r["amount"]
                writer.writerow([
                    r["id"],
                    r["date"],
                    r["type"],
                    self._safe_cell(r["category"]),
                    self._safe_cell(r["description"]),
                    f"{r['amount']:.2f}",
                    self._safe_cell(r["notes"]),
                ])
            writer.writerow([])
            writer.writerow(["", "", "SUMMARY", "Total Income", "", f"{inc_sum:.2f}", ""])
            writer.writerow(["", "", "SUMMARY", "Total Expenses", "", f"{exp_sum:.2f}", ""])
            writer.writerow(["", "", "SUMMARY", "Net Balance", "", f"{inc_sum - exp_sum:.2f}", ""])
            return ("\ufeff" + buf.getvalue()).encode("utf-8")

        def _build_business_csv_bytes(self, filters: dict[str, str] | None = None) -> bytes:
            orders = db.list_business_orders(filters or {})
            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow(["ID", "Date", "Order Ref", "Type", "Customer/Vendor", "Category", "Description", "Payment Method", "Amount", "Notes"])
            inc_sum = 0.0
            exp_sum = 0.0
            for r in orders:
                if r["type"] == "income":
                    inc_sum += r["amount"]
                else:
                    exp_sum += r["amount"]
                writer.writerow([
                    r["id"],
                    r["date"],
                    self._safe_cell(r["order_ref"]),
                    r["type"],
                    self._safe_cell(r["party"]),
                    self._safe_cell(r["category"]),
                    self._safe_cell(r["description"]),
                    self._safe_cell(r["payment_method"]),
                    f"{r['amount']:.2f}",
                    self._safe_cell(r["notes"]),
                ])
            writer.writerow([])
            writer.writerow(["", "", "", "SUMMARY", "Total Order Income", "", "", "", f"{inc_sum:.2f}", ""])
            writer.writerow(["", "", "", "SUMMARY", "Total Order Expenses", "", "", "", f"{exp_sum:.2f}", ""])
            writer.writerow(["", "", "", "SUMMARY", "Net Profit", "", "", "", f"{inc_sum - exp_sum:.2f}", ""])
            return ("\ufeff" + buf.getvalue()).encode("utf-8")

        def _build_combined_csv_bytes(self) -> bytes:
            personal = db.list_records({"sort": "date_asc"})
            business = db.list_business_orders({"sort": "date_asc"})
            p_inc = sum(r["amount"] for r in personal if r["type"] == "income")
            p_exp = sum(r["amount"] for r in personal if r["type"] == "expense")
            b_inc = sum(r["amount"] for r in business if r["type"] == "income")
            b_exp = sum(r["amount"] for r in business if r["type"] == "expense")

            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow(["LEDGERFLOW COMPLETE FINANCIAL EXPORT"])
            writer.writerow(["Exported At", dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")])
            writer.writerow([])

            # Section 1: Personal Ledger
            writer.writerow(["=== SECTION 1: PERSONAL LEDGER ==="])
            writer.writerow(["Ledger", "ID", "Date", "Type", "Category", "Description", "Amount", "Notes"])
            if personal:
                for r in personal:
                    writer.writerow([
                        "Personal",
                        r["id"],
                        r["date"],
                        r["type"],
                        self._safe_cell(r["category"]),
                        self._safe_cell(r["description"]),
                        f"{r['amount']:.2f}",
                        self._safe_cell(r["notes"]),
                    ])
            else:
                writer.writerow(["Personal", "", "", "", "", "No personal records yet", "0.00", ""])
            writer.writerow(["Personal", "", "", "TOTAL INCOME", "", "", f"{p_inc:.2f}", ""])
            writer.writerow(["Personal", "", "", "TOTAL EXPENSES", "", "", f"{p_exp:.2f}", ""])
            writer.writerow(["Personal", "", "", "NET BALANCE", "", "", f"{p_inc - p_exp:.2f}", ""])
            writer.writerow([])
            writer.writerow([])

            # Section 2: Business Daily Orders Ledger
            writer.writerow(["=== SECTION 2: BUSINESS DAILY ORDERS LEDGER ==="])
            writer.writerow(["Ledger", "ID", "Date", "Order Ref", "Type", "Customer/Vendor", "Category", "Description", "Payment Method", "Amount", "Notes"])
            if business:
                for r in business:
                    writer.writerow([
                        "Business",
                        r["id"],
                        r["date"],
                        self._safe_cell(r["order_ref"]),
                        r["type"],
                        self._safe_cell(r["party"]),
                        self._safe_cell(r["category"]),
                        self._safe_cell(r["description"]),
                        self._safe_cell(r["payment_method"]),
                        f"{r['amount']:.2f}",
                        self._safe_cell(r["notes"]),
                    ])
            else:
                writer.writerow(["Business", "", "", "", "", "", "", "No business order entries yet", "", "0.00", ""])
            writer.writerow(["Business", "", "", "", "TOTAL ORDER INCOME", "", "", "", "", f"{b_inc:.2f}", ""])
            writer.writerow(["Business", "", "", "", "TOTAL ORDER EXPENSES", "", "", "", "", f"{b_exp:.2f}", ""])
            writer.writerow(["Business", "", "", "", "NET PROFIT", "", "", "", "", f"{b_inc - b_exp:.2f}", ""])
            writer.writerow([])
            writer.writerow([])

            # Section 3: Combined Overview
            writer.writerow(["=== SECTION 3: COMBINED OVERVIEW ==="])
            writer.writerow(["Ledger", "Total Income", "Total Expenses", "Net"])
            writer.writerow(["Personal Ledger", f"{p_inc:.2f}", f"{p_exp:.2f}", f"{p_inc - p_exp:.2f}"])
            writer.writerow(["Business Orders", f"{b_inc:.2f}", f"{b_exp:.2f}", f"{b_inc - b_exp:.2f}"])
            writer.writerow(["GRAND TOTAL", f"{p_inc + b_inc:.2f}", f"{p_exp + b_exp:.2f}", f"{(p_inc - p_exp) + (b_inc - b_exp):.2f}"])
            return ("\ufeff" + buf.getvalue()).encode("utf-8")

        def _build_monthly_summary_csv_bytes(self) -> bytes:
            personal_a = db.compute_analytics()
            biz_a = db.compute_business_report()
            p_map = {m["month"]: m for m in personal_a["monthly"]}
            b_map = {m["month"]: m for m in biz_a["monthly"]}
            all_months = sorted(set(p_map.keys()) | set(b_map.keys()))

            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow([
                "Month", "Personal Income", "Personal Expenses", "Personal Net",
                "Business Order Income", "Business Expenses", "Business Net Profit",
                "Combined Net",
            ])
            for ym in all_months:
                pm = p_map.get(ym, {"income": 0.0, "expense": 0.0, "net": 0.0})
                bm = b_map.get(ym, {"income": 0.0, "expense": 0.0, "profit": 0.0})
                combined = round(pm["net"] + bm["profit"], 2)
                writer.writerow([
                    ym,
                    f"{pm['income']:.2f}", f"{pm['expense']:.2f}", f"{pm['net']:.2f}",
                    f"{bm['income']:.2f}", f"{bm['expense']:.2f}", f"{bm['profit']:.2f}",
                    f"{combined:.2f}",
                ])
            return ("\ufeff" + buf.getvalue()).encode("utf-8")

        def _send_download(self, filename: str, content_type: str, data: bytes) -> None:
            self.send_response(HTTPStatus.OK)
            self._set_cors_headers()
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _handle_export_csv(self, filters: dict[str, str]) -> None:
            self._send_download(
                "personal-ledger.csv",
                "text/csv; charset=utf-8",
                self._build_personal_csv_bytes(filters),
            )

        def _handle_export_all_csv(self) -> None:
            today = dt.date.today().isoformat()
            self._send_download(
                f"ledgerflow-personal-and-business-{today}.csv",
                "text/csv; charset=utf-8",
                self._build_combined_csv_bytes(),
            )

        def _handle_export_bundle_zip(self) -> None:
            today = dt.date.today().isoformat()
            zbuf = io.BytesIO()
            with zipfile.ZipFile(zbuf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.writestr("personal-ledger.csv", self._build_personal_csv_bytes())
                zf.writestr("business-orders.csv", self._build_business_csv_bytes())
                zf.writestr("monthly-summary.csv", self._build_monthly_summary_csv_bytes())
            self._send_download(
                f"ledgerflow-exports-{today}.zip",
                "application/zip",
                zbuf.getvalue(),
            )

        def _parse_record_id(self, path: str) -> int | None:
            parts = path.strip("/").split("/")
            if len(parts) == 3 and parts[0] == "api" and parts[1] == "records":
                try:
                    rid = int(parts[2])
                    return rid if rid > 0 else None
                except ValueError:
                    return None
            return None

        def _parse_business_order_id(self, path: str) -> int | None:
            parts = path.strip("/").split("/")
            if len(parts) == 4 and parts[0] == "api" and parts[1] == "business" and parts[2] == "orders":
                try:
                    oid = int(parts[3])
                    return oid if oid > 0 else None
                except ValueError:
                    return None
            return None

        def _handle_business_export_csv(self, filters: dict[str, str]) -> None:
            suffix = f"-{filters['month']}" if filters.get("month") else ""
            self._send_download(
                f"business-orders{suffix}.csv",
                "text/csv; charset=utf-8",
                self._build_business_csv_bytes(filters),
            )

        def do_OPTIONS(self) -> None:
            self.send_response(HTTPStatus.NO_CONTENT)
            self._set_cors_headers()
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = {k: v[0] for k, v in parse_qs(parsed.query).items()}

            if path in ("/", "/index.html"):
                self._serve_file(INDEX_PATH)
                return

            if path == "/api/health":
                self._send_json(HTTPStatus.OK, {
                    "status": "ok",
                    "db_path": str(db.db_path),
                    "record_count": db.count_records(),
                })
                return

            if path == "/api/events":
                self._handle_sse()
                return

            if path == "/api/analytics":
                month_filter = qs.get("month", "").strip()
                self._send_json(HTTPStatus.OK, db.compute_analytics(month_filter=month_filter))
                return

            if path == "/api/export/all.csv":
                self._handle_export_all_csv()
                return

            if path == "/api/export/bundle.zip":
                self._handle_export_bundle_zip()
                return

            if path == "/api/export.csv":
                self._handle_export_csv(qs)
                return

            if path == "/api/records":
                records = db.list_records(qs)
                self._send_json(HTTPStatus.OK, {"records": records, "count": len(records)})
                return

            if path == "/api/business/report":
                month_filter = qs.get("month", "").strip()
                self._send_json(HTTPStatus.OK, db.compute_business_report(month_filter=month_filter))
                return

            if path == "/api/business/export.csv":
                self._handle_business_export_csv(qs)
                return

            if path == "/api/business/orders":
                orders = db.list_business_orders(qs)
                self._send_json(HTTPStatus.OK, {"orders": orders, "count": len(orders)})
                return

            oid = self._parse_business_order_id(path)
            if oid is not None:
                order = db.get_business_order(oid)
                if order is None:
                    self._send_error_json(HTTPStatus.NOT_FOUND, f"Business order {oid} not found")
                else:
                    self._send_json(HTTPStatus.OK, order)
                return

            rid = self._parse_record_id(path)
            if rid is not None:
                rec = db.get_record(rid)
                if rec is None:
                    self._send_error_json(HTTPStatus.NOT_FOUND, f"Record {rid} not found")
                else:
                    self._send_json(HTTPStatus.OK, rec)
                return

            self._send_error_json(HTTPStatus.NOT_FOUND, f"Unknown endpoint: {path}")

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/api/records":
                try:
                    payload = self._read_json_body()
                    clean = validate_record_payload(payload)
                except ValueError as exc:
                    self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                    return
                created = db.create_record(clean)
                broker.publish("data_changed", {"action": "create", "id": created["id"], "ts": time.time()})
                self._send_json(HTTPStatus.CREATED, created)
                return

            if path == "/api/seed":
                inserted = db.seed_sample_data()
                broker.publish("data_changed", {"action": "seed", "inserted": inserted, "ts": time.time()})
                self._send_json(HTTPStatus.CREATED, {"inserted": inserted})
                return

            if path == "/api/clear":
                deleted = db.clear_all()
                broker.publish("data_changed", {"action": "clear", "deleted": deleted, "ts": time.time()})
                self._send_json(HTTPStatus.OK, {"deleted": deleted})
                return

            if path == "/api/business/orders":
                try:
                    payload = self._read_json_body()
                    clean = validate_business_order_payload(payload)
                except ValueError as exc:
                    self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                    return
                created = db.create_business_order(clean)
                broker.publish("data_changed", {"scope": "business", "action": "create", "id": created["id"], "ts": time.time()})
                self._send_json(HTTPStatus.CREATED, created)
                return

            if path == "/api/business/seed":
                inserted = db.seed_business_sample_data()
                broker.publish("data_changed", {"scope": "business", "action": "seed", "inserted": inserted, "ts": time.time()})
                self._send_json(HTTPStatus.CREATED, {"inserted": inserted})
                return

            if path == "/api/business/clear":
                deleted = db.clear_business_orders()
                broker.publish("data_changed", {"scope": "business", "action": "clear", "deleted": deleted, "ts": time.time()})
                self._send_json(HTTPStatus.OK, {"deleted": deleted})
                return

            self._send_error_json(HTTPStatus.NOT_FOUND, f"Unknown endpoint: {path}")

        def do_PUT(self) -> None:
            parsed = urlparse(self.path)
            oid = self._parse_business_order_id(parsed.path)
            if oid is not None:
                try:
                    payload = self._read_json_body()
                    clean = validate_business_order_payload(payload)
                except ValueError as exc:
                    self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                    return
                updated = db.update_business_order(oid, clean)
                if updated is None:
                    self._send_error_json(HTTPStatus.NOT_FOUND, f"Business order {oid} not found")
                    return
                broker.publish("data_changed", {"scope": "business", "action": "update", "id": oid, "ts": time.time()})
                self._send_json(HTTPStatus.OK, updated)
                return

            rid = self._parse_record_id(parsed.path)
            if rid is None:
                self._send_error_json(HTTPStatus.NOT_FOUND, f"Unknown endpoint: {parsed.path}")
                return
            try:
                payload = self._read_json_body()
                clean = validate_record_payload(payload)
            except ValueError as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                return
            updated = db.update_record(rid, clean)
            if updated is None:
                self._send_error_json(HTTPStatus.NOT_FOUND, f"Record {rid} not found")
                return
            broker.publish("data_changed", {"action": "update", "id": rid, "ts": time.time()})
            self._send_json(HTTPStatus.OK, updated)

        def do_DELETE(self) -> None:
            parsed = urlparse(self.path)
            oid = self._parse_business_order_id(parsed.path)
            if oid is not None:
                deleted = db.delete_business_order(oid)
                if not deleted:
                    self._send_error_json(HTTPStatus.NOT_FOUND, f"Business order {oid} not found")
                    return
                broker.publish("data_changed", {"scope": "business", "action": "delete", "id": oid, "ts": time.time()})
                self._send_json(HTTPStatus.OK, {"deleted": True, "id": oid})
                return

            rid = self._parse_record_id(parsed.path)
            if rid is None:
                self._send_error_json(HTTPStatus.NOT_FOUND, f"Unknown endpoint: {parsed.path}")
                return
            deleted = db.delete_record(rid)
            if not deleted:
                self._send_error_json(HTTPStatus.NOT_FOUND, f"Record {rid} not found")
                return
            broker.publish("data_changed", {"action": "delete", "id": rid, "ts": time.time()})
            self._send_json(HTTPStatus.OK, {"deleted": True, "id": rid})

    return FinanceHandler


def main() -> None:
    parser = argparse.ArgumentParser(description="Financial Ledger REST API Server")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8000, help="Bind port (default: 8000)")
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH), help="SQLite DB file path")
    args = parser.parse_args()

    db = FinanceDB(Path(args.db).resolve())
    broker = EventBroker()
    handler = make_handler(db, broker)
    server = ThreadingHTTPServer((args.host, args.port), handler)
    server.daemon_threads = True

    print(f"Financial Ledger REST API running at http://{args.host}:{args.port}/")
    print(f"SQLite database: {db.db_path}")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...")
        server.server_close()


if __name__ == "__main__":
    main()
