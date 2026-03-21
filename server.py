# -*- coding: utf-8 -*-
"""
Atlantic Petroleum Complaint Management System
Flask API Server  v3  –  Oracle 21c primary  |  SQLite fallback
All SQL is dialect-aware: Oracle uses :1,:2,... named binds +
FETCH FIRST n ROWS ONLY.  SQLite uses ? + LIMIT/OFFSET.
"""
import json
import datetime
from flask import jsonify
from flask_cors import CORS

import os, json, uuid, queue, logging, datetime, threading
import requests
from pathlib import Path
from functools import wraps
from werkzeug.utils import secure_filename
from flask import (
    Flask, request, jsonify, send_from_directory,
    Response, stream_with_context,
)

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

# ── Create Flask app ─────────────────────────────────────────────────────────
app = Flask(__name__)
CORS(app)

# ── Config ───────────────────────────────────────────────────────────────────
ORACLE_USER     = os.getenv("ORA_USER",    "complaint_app")
ORACLE_PASSWORD = os.getenv("ORA_PASS",    "Complaint2024#")
ORACLE_DSN      = os.getenv("ORA_DSN",     "localhost:1521/XEPDB1")
SQLITE_PATH     = os.getenv("SQLITE_PATH", "atlantic_complaints.db")

PUSHOVER_APP_TOKEN      = os.getenv("PUSHOVER_APP_TOKEN", "YOUR_APP_TOKEN")
ADMIN_PUSHOVER_USER_KEY = os.getenv("PUSHOVER_APP_TOKEN", "YOUR_ADMIN_KEY")

UPLOAD_BASE = Path(os.getenv("UPLOAD_DIR", "server_uploads"))
ALLOWED_EXT = {"png","jpg","jpeg","gif","webp","mp4","mov","avi","pdf","doc","docx","txt"}
app.config["MAX_CONTENT_LENGTH"] = 50 * 1024 * 1024

ADMIN_USERNAME = "admin"
ADMIN_PASSWORD = "admin123"

NGROK_URL = os.getenv("NGROK_URL", "https://YOUR-NGROK-URL.ngrok-free.app")

for _sub in ("images", "videos", "documents"):
    (UPLOAD_BASE / _sub).mkdir(parents=True, exist_ok=True)

_sse_clients: list = []

# ══════════════════════════════════════════════════════════════════════════════
#  Database connection
# ══════════════════════════════════════════════════════════════════════════════

USE_ORACLE = False


def _get_oracle():
    import oracledb
    return oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=ORACLE_DSN)


def _get_sqlite():
    import sqlite3
    conn = sqlite3.connect(SQLITE_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def get_db():
    return _get_oracle() if USE_ORACLE else _get_sqlite()


def _oracle_ok() -> bool:
    try:
        import oracledb
        c = oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=ORACLE_DSN)
        c.close()
        return True
    except Exception as exc:
        log.warning("Oracle unavailable (%s) — using SQLite.", exc)
        return False


# ══════════════════════════════════════════════════════════════════════════════
#  SQL dialect layer
# ══════════════════════════════════════════════════════════════════════════════

def _to_oracle(sql: str) -> str:
    import re

    sql = re.sub(
        r"strftime\('%Y-%m',\s*([^)]+)\)",
        lambda m: "TO_CHAR({}, 'YYYY-MM')".format(m.group(1).strip()),
        sql, flags=re.IGNORECASE,
    )
    sql = re.sub(r"date\('now'\)", "TRUNC(SYSDATE)", sql, flags=re.IGNORECASE)
    sql = re.sub(r"datetime\('now'\)", "CURRENT_TIMESTAMP", sql, flags=re.IGNORECASE)
    sql = re.sub(
        r"\bdate\(([A-Za-z_][A-Za-z0-9_]*)\)",
        lambda m: "TRUNC({})".format(m.group(1)),
        sql, flags=re.IGNORECASE,
    )
    sql = re.sub(
        r"\bLIMIT\s+(\d+)\s+OFFSET\s+(\d+)\b",
        lambda m: "OFFSET {} ROWS FETCH NEXT {} ROWS ONLY".format(m.group(2), m.group(1)),
        sql, flags=re.IGNORECASE,
    )
    sql = re.sub(
        r"\bLIMIT\s+(\d+)\b",
        lambda m: "FETCH FIRST {} ROWS ONLY".format(m.group(1)),
        sql, flags=re.IGNORECASE,
    )
    result = []
    n = 1
    for ch in sql:
        if ch == "?":
            result.append(":{}".format(n))
            n += 1
        else:
            result.append(ch)
    return "".join(result)


def q(sql: str) -> str:
    return _to_oracle(sql) if USE_ORACLE else sql


def params(values) -> list:
    return list(values) if values else []


def xq(cur, sql: str, values=None):
    converted = q(sql)
    if values is not None and len(list(values)) > 0:
        cur.execute(converted, params(values))
    else:
        cur.execute(converted)


def last_id(cur) -> int:
    if USE_ORACLE:
        cur.execute("SELECT MAX(complaint_id) FROM complaints")
        return cur.fetchone()[0]
    return cur.lastrowid


def ph_list(n: int) -> str:
    if USE_ORACLE:
        return ",".join(":{}".format(i) for i in range(1, n + 1))
    return ",".join(["?"] * n)


def set_cols(keys: list, start: int = 1) -> tuple:
    if USE_ORACLE:
        parts = ["{}=:{}".format(k, start + i) for i, k in enumerate(keys)]
        return ",".join(parts), start + len(keys)
    parts = ["{}=?".format(k) for k in keys]
    return ",".join(parts), start + len(keys)


def build_where(conds_raw: list, param_list: list) -> tuple:
    where = " AND ".join(conds_raw)
    return where, param_list


def parse_date(date_str: str):
    if date_str:
        try:
            return datetime.datetime.strptime(date_str.strip(), "%Y-%m-%d").date()
        except ValueError:
            pass
    return datetime.date.today()


def now_dt() -> datetime.datetime:
    return datetime.datetime.now()


def now_str() -> str:
    return datetime.datetime.now().isoformat()


# ══════════════════════════════════════════════════════════════════════════════
#  DDL
# ══════════════════════════════════════════════════════════════════════════════

ORACLE_DDL = """
CREATE TABLE complaints (
    complaint_id      NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    complaint_number  VARCHAR2(30)  UNIQUE NOT NULL,
    title             VARCHAR2(200) NOT NULL,
    description       CLOB,
    category          VARCHAR2(50),
    customer_name     VARCHAR2(100) NOT NULL,
    customer_email    VARCHAR2(100),
    customer_phone    VARCHAR2(20),
    status            VARCHAR2(20)  DEFAULT 'Pending'
                      CHECK (status IN ('Pending','In Progress','Resolved')),
    priority          VARCHAR2(10)  DEFAULT 'Medium'
                      CHECK (priority IN ('Low','Medium','High','Critical')),
    batch_date        DATE          DEFAULT SYSDATE,
    created_at        TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    updated_at        TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    assigned_agent    VARCHAR2(100),
    assigned_date     DATE,
    resolution_notes  CLOB,
    resolution_date   DATE,
    media_files       CLOB,
    chat_history      CLOB,
    pushover_user_key VARCHAR2(100),
    last_message_time TIMESTAMP,
    location          VARCHAR2(200),
    fuel_station      VARCHAR2(100),
    agent_notes       CLOB,
    is_deleted        NUMBER(1)     DEFAULT 0
)
"""

SQLITE_DDL = """
CREATE TABLE IF NOT EXISTS complaints (
    complaint_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    complaint_number  TEXT UNIQUE NOT NULL,
    title             TEXT NOT NULL,
    description       TEXT,
    category          TEXT,
    customer_name     TEXT NOT NULL,
    customer_email    TEXT,
    customer_phone    TEXT,
    status            TEXT DEFAULT 'Pending',
    priority          TEXT DEFAULT 'Medium',
    batch_date        TEXT DEFAULT (date('now')),
    created_at        TEXT DEFAULT (datetime('now')),
    updated_at        TEXT DEFAULT (datetime('now')),
    assigned_agent    TEXT,
    assigned_date     TEXT,
    resolution_notes  TEXT,
    resolution_date   TEXT,
    media_files       TEXT DEFAULT '[]',
    chat_history      TEXT DEFAULT '[]',
    pushover_user_key TEXT,
    last_message_time TEXT,
    location          TEXT,
    fuel_station      TEXT,
    agent_notes       TEXT,
    is_deleted        INTEGER DEFAULT 0
)
"""


def init_db():
    global USE_ORACLE
    USE_ORACLE = _oracle_ok()
    if USE_ORACLE:
        try:
            conn = _get_oracle(); cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM user_tables WHERE table_name='COMPLAINTS'")
            if cur.fetchone()[0] == 0:
                cur.execute(ORACLE_DDL)
                conn.commit()
                log.info("Oracle table 'complaints' created.")
            cur.close(); conn.close()
        except Exception as exc:
            log.error("Oracle init failed: %s — falling back to SQLite.", exc)
            USE_ORACLE = False

    if not USE_ORACLE:
        conn = _get_sqlite()
        conn.execute(SQLITE_DDL)
        conn.commit(); conn.close()
        log.info("SQLite ready: %s", SQLITE_PATH)

    log.info("Using %s backend.", "Oracle" if USE_ORACLE else "SQLite")


# ══════════════════════════════════════════════════════════════════════════════
#  Utilities
# ══════════════════════════════════════════════════════════════════════════════

def gen_number() -> str:
    n = datetime.datetime.now()
    return "APC-{}{:02d}-{}".format(n.year, n.month, uuid.uuid4().hex[:6].upper())


def _read_lob(value):
    if value is None:
        return None
    if hasattr(value, "read"):
        return value.read()
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8")
    return value


def row_to_dict(row, cur=None) -> dict:
    if hasattr(row, "keys"):
        d = dict(row)
    elif cur and cur.description:
        cols = [c[0].lower() for c in cur.description]
        d = dict(zip(cols, row))
    else:
        return {}

    for k, v in list(d.items()):
        if hasattr(v, "read"):
            try:
                d[k] = v.read()
            except Exception:
                d[k] = None

    for col in ("media_files", "chat_history"):
        v = d.get(col)
        if isinstance(v, str):
            try:
                d[col] = json.loads(v)
            except Exception:
                d[col] = []
        elif isinstance(v, (bytes, bytearray)):
            try:
                d[col] = json.loads(v.decode("utf-8"))
            except Exception:
                d[col] = []
        elif v is None:
            d[col] = []

    for k, v in list(d.items()):
        if isinstance(v, (datetime.datetime, datetime.date)):
            d[k] = v.isoformat()
        elif isinstance(v, (bytes, bytearray)):
            try:
                d[k] = v.decode("utf-8")
            except Exception:
                d[k] = None

    return d


def allowed(fn: str) -> bool:
    return "." in fn and fn.rsplit(".", 1)[1].lower() in ALLOWED_EXT


def subdir(fn: str) -> str:
    ext = fn.rsplit(".", 1)[-1].lower()
    if ext in {"png", "jpg", "jpeg", "gif", "webp"}:
        return "images"
    if ext in {"mp4", "mov", "avi", "mkv"}:
        return "videos"
    return "documents"


def sse_push(event: str, data: dict):
    payload = "event: {}\ndata: {}\n\n".format(event, json.dumps(data))
    dead = []
    for sq in _sse_clients:
        try:
            sq.put_nowait(payload)
        except queue.Full:
            dead.append(sq)
    for sq in dead:
        _sse_clients.remove(sq)


def pushover(user_key: str, msg: str, title: str = "Atlantic Petroleum"):
    if not user_key or "YOUR" in user_key:
        log.info("[Pushover SIM] → %s: %s", user_key, msg)
        return
    try:
        requests.post(
            "https://api.pushover.net/1/messages.json",
            data={"token": PUSHOVER_APP_TOKEN, "user": user_key,
                  "title": title, "message": msg},
            timeout=5,
        )
    except Exception as exc:
        log.warning("Pushover failed: %s", exc)


# ── Auth ─────────────────────────────────────────────────────────────────────

def auth(f):
    @wraps(f)
    def dec(*args, **kwargs):
        if request.headers.get("Authorization") != "Bearer {}".format(ADMIN_PASSWORD):
            return jsonify({"error": "Unauthorised"}), 401
        return f(*args, **kwargs)
    return dec


# ── CORS ─────────────────────────────────────────────────────────────────────

@app.after_request
def cors(r):
    r.headers["Access-Control-Allow-Origin"]  = "*"
    r.headers["Access-Control-Allow-Headers"] = "Content-Type,Authorization"
    r.headers["Access-Control-Allow-Methods"] = "GET,POST,PUT,DELETE,OPTIONS"
    return r


@app.route("/api/<path:p>", methods=["OPTIONS"])
def opt(p):
    return "", 204


@app.route("/submit_complaint",           methods=["OPTIONS"])
@app.route("/get_status/<path:p>",        methods=["OPTIONS"])
@app.route("/send_chat_message",          methods=["OPTIONS"])
@app.route("/send_pushover_notification", methods=["OPTIONS"])
def opt_bridge(p=""):
    return "", 204


# ══════════════════════════════════════════════════════════════════════════════
#  Health check
# ══════════════════════════════════════════════════════════════════════════════

@app.route("/health")
def health():
    return jsonify({
        "status": "ok",
        "db":     "Oracle" if USE_ORACLE else "SQLite",
        "time":   datetime.datetime.now().isoformat(),
    })


# ══════════════════════════════════════════════════════════════════════════════
#  Endpoints
# ══════════════════════════════════════════════════════════════════════════════

@app.route("/api/login", methods=["POST"])
def login():
    d = request.get_json(force=True) or {}
    if d.get("username") == ADMIN_USERNAME and d.get("password") == ADMIN_PASSWORD:
        return jsonify({"token": ADMIN_PASSWORD, "username": ADMIN_USERNAME})
    return jsonify({"error": "Invalid credentials"}), 401


# ── Statistics ────────────────────────────────────────────────────────────────

@app.route("/api/statistics")
@auth
def statistics():
    conn = get_db(); cur = conn.cursor()
    xq(cur, "SELECT status, COUNT(*) FROM complaints WHERE is_deleted=0 GROUP BY status")
    rows = cur.fetchall()
    cur.close(); conn.close()
    counts = {"total": 0, "pending": 0, "in_progress": 0, "resolved": 0}
    key_map = {
        "Pending":     "pending",
        "In Progress": "in_progress",
        "Resolved":    "resolved",
    }
    for s, n in rows:
        mapped = key_map.get(str(s), str(s).lower().replace(" ", "_"))
        counts[mapped] = int(n)
        counts["total"] += int(n)
    return jsonify(counts)


@app.route("/api/statistics/categories")
@auth
def cat_stats():
    conn = get_db(); cur = conn.cursor()
    xq(cur,
       "SELECT category, COUNT(*) AS cnt FROM complaints "
       "WHERE is_deleted=0 AND category IS NOT NULL "
       "GROUP BY category ORDER BY cnt DESC")
    rows = [{"category": r[0], "count": int(r[1])} for r in cur.fetchall()]
    cur.close(); conn.close()
    return jsonify({"categories": rows})


@app.route("/api/statistics/titles")
@auth
def title_stats():
    conn = get_db(); cur = conn.cursor()
    xq(cur,
       "SELECT title, COUNT(*) AS cnt FROM complaints "
       "WHERE is_deleted=0 GROUP BY title ORDER BY cnt DESC LIMIT 8")
    rows = [{"title": r[0], "count": int(r[1])} for r in cur.fetchall()]
    cur.close(); conn.close()
    return jsonify({"titles": rows})


# ── List complaints ───────────────────────────────────────────────────────────

@app.route("/api/complaints")
@auth
def list_complaints():
    status_filter = request.args.get("status",   "")
    category      = request.args.get("category", "")
    search        = request.args.get("search",   "")
    page          = max(int(request.args.get("page",     1)), 1)
    per_page      = int(request.args.get("per_page", 15))
    offset        = (page - 1) * per_page

    cond_parts = ["is_deleted=0"]
    bind_vals  = []

    if status_filter:
        cond_parts.append("status=?")
        bind_vals.append(status_filter)
    if category:
        cond_parts.append("category=?")
        bind_vals.append(category)
    if search:
        cond_parts.append(
            "(UPPER(title) LIKE UPPER(?) OR UPPER(customer_name) LIKE UPPER(?)"
            " OR UPPER(complaint_number) LIKE UPPER(?))"
        )
        like = "%{}%".format(search)
        bind_vals += [like, like, like]

    where = " AND ".join(cond_parts)

    count_sql = "SELECT COUNT(*) FROM complaints WHERE {}".format(where)
    list_sql  = (
        "SELECT complaint_id,complaint_number,title,customer_name,"
        "batch_date,status,category,assigned_agent,priority,created_at "
        "FROM complaints WHERE {} ORDER BY created_at DESC "
        "LIMIT {} OFFSET {}"
    ).format(where, per_page, offset)

    conn = get_db(); cur = conn.cursor()
    xq(cur, count_sql, bind_vals if bind_vals else None)
    total = cur.fetchone()[0]

    xq(cur, list_sql, bind_vals if bind_vals else None)
    rows = [row_to_dict(r, cur) for r in cur.fetchall()]
    cur.close(); conn.close()

    return jsonify({
        "complaints": rows,
        "pagination": {
            "total":    total,
            "page":     page,
            "per_page": per_page,
            "pages":    max(1, -(-total // per_page)),
        },
    })


# ── Single complaint ──────────────────────────────────────────────────────────

@app.route("/api/complaints/<int:cid>")
@auth
def get_complaint(cid):
    conn = get_db(); cur = conn.cursor()
    xq(cur, "SELECT * FROM complaints WHERE complaint_id=? AND is_deleted=0", [cid])
    row = cur.fetchone()
    if not row:
        cur.close(); conn.close()
        return jsonify({"error": "Not found"}), 404
    result = row_to_dict(row, cur)
    cur.close(); conn.close()
    return jsonify(result)


# ── Create complaint ──────────────────────────────────────────────────────────

@app.route("/api/complaints", methods=["POST"])
def create_complaint():
    d = request.get_json(force=True) or {}
    for required in ("title", "customer_name"):
        if not d.get(required):
            return jsonify({"error": "'{}' required".format(required)}), 400

    cnum = gen_number()
    ts = now_dt()

    flds = [
        "complaint_number", "title", "description", "category",
        "customer_name", "customer_email", "customer_phone",
        "status", "priority", "location", "fuel_station",
        "pushover_user_key", "media_files", "chat_history",
        "created_at", "updated_at",
    ]
    vals = [
        cnum,
        d.get("title", ""),
        d.get("description", ""),
        d.get("category", "General"),
        d.get("customer_name", ""),
        d.get("customer_email", ""),
        d.get("customer_phone", ""),
        "Pending",
        d.get("priority", "Medium"),
        d.get("location", ""),
        d.get("fuel_station", ""),
        d.get("pushover_user_key", ""),
        "[]",
        "[]",
        ts,
        ts,
    ]

    conn = None; cur = None
    try:
        conn = get_db(); cur = conn.cursor()
        sql = "INSERT INTO complaints ({}) VALUES ({})".format(
            ",".join(flds), ph_list(len(flds)))
        xq(cur, sql, vals)
        conn.commit()
        new_id = last_id(cur)
    except Exception as e:
        if conn: conn.rollback()
        log.error("DB error in create_complaint: %s", e)
        return jsonify({"error": "Database error: " + str(e)}), 500
    finally:
        if cur: cur.close()
        if conn: conn.close()

    try:
        pushover(ADMIN_PUSHOVER_USER_KEY,
                 "New complaint #{}\nFrom: {}\nCategory: {}\n{}".format(
                     cnum, d.get("customer_name"), d.get("category", "General"),
                     d.get("title")))
        sse_push("new_complaint", {
            "id": new_id, "number": cnum,
            "title": d.get("title"), "customer_name": d.get("customer_name"),
        })
    except Exception as notif_err:
        log.warning("Notification error: %s", notif_err)

    return jsonify({"id": new_id, "complaint_number": cnum}), 201


# ── Update complaint ──────────────────────────────────────────────────────────

@app.route("/api/complaints/<int:cid>", methods=["PUT"])
@auth
def update_complaint(cid):
    d = request.get_json(force=True) or {}
    allowed_keys = {
        "status", "assigned_agent", "assigned_date", "priority",
        "agent_notes", "resolution_notes", "resolution_date",
        "location", "fuel_station",
    }
    upd = {k: v for k, v in d.items() if k in allowed_keys}
    if not upd:
        return jsonify({"error": "Nothing to update"}), 400

    for date_field in ("assigned_date", "resolution_date"):
        if date_field in upd and isinstance(upd[date_field], str):
            upd[date_field] = parse_date(upd[date_field])

    upd["updated_at"] = now_dt()
    keys = list(upd.keys())

    conn = get_db(); cur = conn.cursor()
    set_parts = ["{}=?".format(k) for k in keys]
    upd_sql   = "UPDATE complaints SET {} WHERE complaint_id=? AND is_deleted=0".format(
        ",".join(set_parts))
    bind = list(upd.values()) + [cid]
    xq(cur, upd_sql, bind)

    # ── FIX: Resolution message only goes to THIS complaint, not to siblings.
    #    The old code broadcast the resolved message to every complaint in the
    #    same category, causing the customer to receive repeated pop-ups.
    if upd.get("status") == "Resolved":
        resolved_msg = (
            "Your complaint has been resolved. "
            "Thank you for contacting Atlantic Petroleum Limited. "
            "We value your feedback and hope to serve you better."
        )
        ts     = now_dt()
        ts_str = ts.isoformat()

        xq(cur,
           "SELECT chat_history, pushover_user_key, complaint_number "
           "FROM complaints WHERE complaint_id=? AND is_deleted=0", [cid])
        row = cur.fetchone()
        if row:
            raw_chat = _read_lob(row[0])
            cust_key = row[1]
            cnum     = row[2]
            try:
                hist = json.loads(raw_chat or "[]")
            except Exception:
                hist = []

            # Only append if the last message is not already a resolved message
            # to prevent duplicates if admin clicks Resolved more than once.
            already_resolved = any(
                e.get("type") == "resolved" for e in hist
            )
            if not already_resolved:
                hist.append({
                    "sender":    "Atlantic Petroleum Limited",
                    "message":   resolved_msg,
                    "timestamp": ts_str,
                    "type":      "resolved",
                })
                xq(cur,
                   "UPDATE complaints SET chat_history=?, updated_at=? WHERE complaint_id=?",
                   [json.dumps(hist), ts, cid])
                pushover(cust_key or "",
                         "Complaint #{} Resolved: {}".format(cnum, resolved_msg),
                         "Atlantic Petroleum Limited")
                sse_push("complaint_resolved", {
                    "complaint_id": cid,
                    "complaint_number": cnum,
                    "message": resolved_msg,
                })

        # NOTE: Removed the category-sibling broadcast that was here.
        # Sending resolved messages to unrelated complaints caused every
        # customer in the same category to receive repeated notifications.

    conn.commit(); cur.close(); conn.close()
    return jsonify({"success": True})


# ── Soft delete ───────────────────────────────────────────────────────────────

@app.route("/api/complaints/<int:cid>", methods=["DELETE"])
@auth
def delete_complaint(cid):
    conn = get_db(); cur = conn.cursor()
    xq(cur, "UPDATE complaints SET is_deleted=1 WHERE complaint_id=?", [cid])
    conn.commit(); cur.close(); conn.close()
    return jsonify({"success": True})


# ── Chat: get ─────────────────────────────────────────────────────────────────

@app.route("/api/chat/<int:cid>/messages")
def get_chat(cid):
    conn = get_db()
    cur  = conn.cursor()
    raw  = None
    try:
        xq(cur, "SELECT chat_history FROM complaints WHERE complaint_id=?", [cid])
        row = cur.fetchone()
        if row:
            raw = _read_lob(row[0])
    finally:
        cur.close()
        conn.close()

    try:
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8")
        return jsonify(json.loads(raw or "[]"))
    except Exception:
        return jsonify([])


# ── Chat: send (admin → customer) ─────────────────────────────────────────────
#
# FIX: Removed the category-broadcast block entirely.
#
# The old code looped over every complaint in the same category and appended
# the admin's message to all of them.  That meant:
#   1. The same message was saved to dozens of unrelated complaints.
#   2. An SSE / pushover notification fired for every one of those complaints.
#   3. The customer's web-app received the event repeatedly, producing the
#      continuous pop-up the user reported.
#
# Admin messages are now delivered ONLY to the specific complaint they were
# sent from.  If you ever need a genuine broadcast, add a separate
# POST /api/broadcast endpoint with an explicit admin action.

@app.route("/api/chat/<int:cid>/send", methods=["POST"])
@auth
def send_chat(cid):
    d   = request.get_json(force=True) or {}
    msg = (d.get("message") or "").strip()
    if not msg:
        return jsonify({"error": "Empty message"}), 400

    sender = d.get("sender", "Admin")
    ts     = now_dt()
    ts_str = ts.isoformat()

    conn = get_db(); cur = conn.cursor()

    xq(cur,
       "SELECT chat_history, pushover_user_key "
       "FROM complaints WHERE complaint_id=? AND is_deleted=0", [cid])
    row = cur.fetchone()
    if not row:
        cur.close(); conn.close()
        return jsonify({"error": "Not found"}), 404

    raw_chat = _read_lob(row[0])
    cust_key = row[1]

    try:
        hist = json.loads(raw_chat or "[]")
    except Exception:
        hist = []

    entry = {"sender": sender, "message": msg, "timestamp": ts_str}
    hist.append(entry)

    xq(cur,
       "UPDATE complaints SET chat_history=?, last_message_time=?, updated_at=? "
       "WHERE complaint_id=?",
       [json.dumps(hist), ts, ts, cid])

    conn.commit(); cur.close(); conn.close()

    # Notify only this complaint's customer
    pushover(cust_key or ADMIN_PUSHOVER_USER_KEY,
             "Support reply: {}".format(msg), "Atlantic Petroleum Support")

    # SSE event targets this specific complaint only
    sse_push("admin_message", {
        "complaint_id": cid,
        "entry":        entry,
    })

    return jsonify({"success": True, "entry": entry})


# ── Upload ────────────────────────────────────────────────────────────────────

@app.route("/api/upload/<int:cid>", methods=["POST"])
@auth
def upload_media(cid):
    if "file" not in request.files:
        return jsonify({"error": "No file"}), 400
    f = request.files["file"]
    if not f.filename or not allowed(f.filename):
        return jsonify({"error": "Invalid file"}), 400

    orig   = secure_filename(f.filename)
    ext    = orig.rsplit(".", 1)[-1].lower()
    unique = "{}.{}".format(uuid.uuid4().hex, ext)
    sd     = subdir(orig)
    f.save(UPLOAD_BASE / sd / unique)

    conn = get_db(); cur = conn.cursor()
    xq(cur,
       "SELECT media_files FROM complaints WHERE complaint_id=? AND is_deleted=0", [cid])
    row = cur.fetchone()
    if not row:
        cur.close(); conn.close()
        return jsonify({"error": "Not found"}), 404

    raw = _read_lob(row[0])
    try:
        media = json.loads(raw or "[]")
    except Exception:
        media = []

    ts = now_dt()
    entry = {
        "filename":    unique,
        "original":    orig,
        "type":        sd,
        "url":         "/api/uploads/{}".format(unique),
        "uploaded_at": ts.isoformat(),
    }
    media.append(entry)
    xq(cur,
       "UPDATE complaints SET media_files=?, updated_at=? WHERE complaint_id=?",
       [json.dumps(media), ts, cid])
    conn.commit(); cur.close(); conn.close()
    return jsonify({"success": True, "file": entry}), 201


@app.route("/api/uploads/<filename>")
def serve_upload(filename):
    for sd in ("images", "videos", "documents"):
        p = UPLOAD_BASE / sd / filename
        if p.exists():
            return send_from_directory(str(UPLOAD_BASE / sd), filename)
    return jsonify({"error": "Not found"}), 404


# ── Reports ───────────────────────────────────────────────────────────────────

@app.route("/api/reports/generate", methods=["POST"])
@auth
def gen_report():
    d      = request.get_json(force=True) or {}
    d_from = d.get("date_from", "2020-01-01")
    d_to   = d.get("date_to",   datetime.date.today().isoformat())
    status = d.get("status",    "")
    rtype  = d.get("report_type", "All Complaints")

    from_date = parse_date(d_from)
    to_date   = parse_date(d_to)

    cond_parts = [
        "is_deleted=0",
        "date(created_at)>=?",
        "date(created_at)<=?",
    ]
    bind_vals = [from_date, to_date]

    if status and status != "All":
        cond_parts.append("status=?")
        bind_vals.append(status)

    where = " AND ".join(cond_parts)

    monthly_sql = (
        "SELECT strftime('%Y-%m',created_at) AS m, status, COUNT(*) "
        "FROM complaints WHERE {} "
        "GROUP BY strftime('%Y-%m',created_at),status "
        "ORDER BY strftime('%Y-%m',created_at)"
    ).format(where)

    detail_sql = (
        "SELECT complaint_id,complaint_number,title,customer_name,category,"
        "status,priority,created_at,resolution_date,fuel_station "
        "FROM complaints WHERE {} ORDER BY created_at DESC"
    ).format(where)

    conn = get_db(); cur = conn.cursor()
    xq(cur, monthly_sql, bind_vals)
    monthly: dict = {}
    for mo, st, cnt in cur.fetchall():
        if mo not in monthly:
            monthly[mo] = {"Pending": 0, "In Progress": 0, "Resolved": 0}
        monthly[mo][str(st)] = int(cnt)

    xq(cur, detail_sql, bind_vals)
    details = [row_to_dict(r, cur) for r in cur.fetchall()]
    cur.close(); conn.close()

    summary_list = []
    for m_key, m_val in sorted(monthly.items()):
        summary_list.append({
            "month":       m_key,
            "Pending":     m_val.get("Pending",     0),
            "In Progress": m_val.get("In Progress", 0),
            "Resolved":    m_val.get("Resolved",    0),
        })

    return jsonify({
        "summary":      summary_list,
        "details":      details,
        "generated_at": datetime.datetime.now().isoformat(),
        "period":       {"from": d_from, "to": d_to},
        "report_type":  rtype,
    })


# ── Categories ────────────────────────────────────────────────────────────────

@app.route("/api/categories")
@auth
def get_categories():
    conn = get_db(); cur = conn.cursor()
    xq(cur,
       "SELECT DISTINCT category FROM complaints "
       "WHERE is_deleted=0 AND category IS NOT NULL")
    cats = [r[0] for r in cur.fetchall() if r[0]]
    cur.close(); conn.close()
    return jsonify({"categories": cats})


# ── SSE stream ────────────────────────────────────────────────────────────────

@app.route("/api/stream")
@auth
def sse_stream():
    sq: queue.Queue = queue.Queue(maxsize=100)
    _sse_clients.append(sq)

    def gen():
        yield 'data: {"type":"connected"}\n\n'
        try:
            while True:
                try:
                    yield sq.get(timeout=25)
                except queue.Empty:
                    yield ": keep-alive\n\n"
        except GeneratorExit:
            pass
        finally:
            if sq in _sse_clients:
                _sse_clients.remove(sq)

    return Response(
        stream_with_context(gen()),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ══════════════════════════════════════════════════════════════════════════════
#  Sample data
# ══════════════════════════════════════════════════════════════════════════════

SAMPLE = [
    ("Fuel Nozzle Error",    "Fuel nozzle malfunction at pump 3.",     "Station",      "Alice Johnson", "alice@email.com", "Pending",     "High",     "2021-04-25"),
    ("Billing Dispute",      "Overcharged for diesel.",                "Billing",      "Bob Smith",     "bob@email.com",   "In Progress", "Medium",   "2022-04-23"),
    ("Wait Time Issue",      "Excessive wait at checkout.",            "Service",      "Carol White",   "carol@email.com", "Resolved",    "Low",      "2022-04-25"),
    ("Fuel Quality Error",   "Contaminated fuel reported.",            "Station",      "David Green",   "david@email.com", "Resolved",    "Critical", "2021-04-25"),
    ("Wait Time Issue",      "Long queue at pump.",                    "Service",      "Eve Brown",     "eve@email.com",   "Resolved",    "Low",      "2021-04-23"),
    ("Staff Rude Behaviour", "Staff was unhelpful at counter.",        "Service",      "Frank Lee",     "frank@email.com", "Pending",     "Medium",   "2023-01-10"),
    ("ATM Not Working",      "ATM at station is out of service.",      "Facilities",   "Grace Kim",     "grace@email.com", "In Progress", "High",     "2023-02-15"),
    ("Price Discrepancy",    "Price at pump differs from board.",      "Billing",      "Henry Ford",    "henry@email.com", "Pending",     "Medium",   "2023-03-05"),
    ("Fuel Quality Issues",  "Fuel caused engine issues.",             "Fuel Quality", "Irene Wong",    "irene@email.com", "Pending",     "Critical", "2023-04-10"),
    ("Pump Malfunction",     "Pump stopped mid-fill.",                 "Pump",         "James Doe",     "james@email.com", "In Progress", "High",     "2023-05-18"),
    ("Rude Attendant",       "Attendant was dismissive.",              "Service",      "Karen Lee",     "karen@email.com", "Resolved",    "Low",      "2023-06-02"),
    ("Incorrect Billing",    "Charged twice for same transaction.",    "Billing",      "Leo Chan",      "leo@email.com",   "Pending",     "High",     "2023-07-14"),
]


def seed():
    conn = get_db(); cur = conn.cursor()
    xq(cur, "SELECT COUNT(*) FROM complaints WHERE is_deleted=0")
    if cur.fetchone()[0] > 0:
        cur.close(); conn.close()
        return
    ts = now_dt()
    flds = (
        "complaint_number,title,description,category,customer_name,customer_email,"
        "status,priority,batch_date,created_at,updated_at,media_files,chat_history"
    )
    for title, desc, cat, cname, email, status, prio, bdate in SAMPLE:
        cnum       = gen_number()
        batch_date = parse_date(bdate)
        xq(cur,
           "INSERT INTO complaints ({}) VALUES ({})".format(flds, ph_list(13)),
           [cnum, title, desc, cat, cname, email, status, prio, batch_date, ts, ts, "[]", "[]"])
    conn.commit(); cur.close(); conn.close()
    log.info("Sample data seeded (%d rows).", len(SAMPLE))


# ══════════════════════════════════════════════════════════════════════════════
#  Customer web-app bridge endpoints  (no auth, no /api prefix)
# ══════════════════════════════════════════════════════════════════════════════

@app.route("/submit_complaint", methods=["POST"])
def web_submit_complaint():
    name         = (request.form.get("name")               or "").strip()
    phone        = (request.form.get("phone")              or "").strip()
    email        = (request.form.get("email")              or "").strip()
    category     = (request.form.get("category")           or "General").strip()
    description  = (request.form.get("description")        or "").strip()
    date_str     = (request.form.get("date")               or "").strip()
    pov_key      = (request.form.get("pushover_user_key")  or "").strip()
    location     = (request.form.get("location")           or "").strip()
    fuel_station = (request.form.get("fuel_station")       or "").strip()
    priority     = (request.form.get("priority")           or "Medium").strip()

    if not name:
        return jsonify({"error": "Full name is required"}), 400
    if not phone:
        return jsonify({"error": "Phone number is required"}), 400

    title      = category if category else "General Complaint"
    batch_date = parse_date(date_str)
    cnum       = gen_number()
    ts         = now_dt()
    ts_str     = ts.isoformat()

    media_list = []
    for f in request.files.getlist("attachments"):
        if f and f.filename and allowed(f.filename):
            orig   = secure_filename(f.filename)
            ext    = orig.rsplit(".", 1)[-1].lower()
            unique = "{}.{}".format(uuid.uuid4().hex, ext)
            sd     = subdir(orig)
            f.save(UPLOAD_BASE / sd / unique)
            media_list.append({
                "filename": unique, "original": orig, "type": sd,
                "url": "/api/uploads/{}".format(unique), "uploaded_at": ts_str,
            })

    flds = [
        "complaint_number", "title", "description", "category",
        "customer_name", "customer_email", "customer_phone",
        "status", "priority", "batch_date", "created_at", "updated_at",
        "media_files", "chat_history", "pushover_user_key",
        "location", "fuel_station",
    ]
    vals = [
        cnum, title, description, category,
        name, email, phone,
        "Pending", priority,
        batch_date,
        ts,
        ts,
        json.dumps(media_list), "[]", pov_key,
        location, fuel_station,
    ]

    conn = get_db(); cur = conn.cursor()
    xq(cur,
       "INSERT INTO complaints ({}) VALUES ({})".format(
           ",".join(flds), ph_list(len(flds))),
       vals)
    conn.commit()
    new_id = last_id(cur)
    cur.close(); conn.close()

    pushover(ADMIN_PUSHOVER_USER_KEY,
             "New complaint #{}\nFrom: {} ({})\nCategory: {}\nTitle: {}".format(
                 cnum, name, phone, category, title),
             "Atlantic Petroleum – New Complaint")
    sse_push("new_complaint", {"id": new_id, "number": cnum,
                                "title": title, "customer_name": name})
    log.info("Web complaint submitted id=%s num=%s", new_id, cnum)
    return jsonify({"id": new_id, "complaint_number": cnum}), 201


@app.route("/get_status/<int:cid>")
def web_get_status(cid):
    conn = get_db()
    cur  = conn.cursor()
    try:
        xq(cur,
           "SELECT status, chat_history, resolution_notes "
           "FROM complaints WHERE complaint_id=? AND is_deleted=0", [cid])
        row = cur.fetchone()
        if not row:
            return jsonify({"error": "Not found"}), 404

        status    = row[0]
        raw_chat  = _read_lob(row[1])
        res_notes = _read_lob(row[2])
    finally:
        cur.close()
        conn.close()

    try:
        if isinstance(raw_chat, (bytes, bytearray)):
            raw_chat = raw_chat.decode("utf-8")
        history = json.loads(raw_chat or "[]")
    except Exception:
        history = []

    admin_reply  = ""
    resolved_msg = ""
    for entry in reversed(history):
        sender = entry.get("sender") or ""
        if entry.get("type") == "resolved":
            resolved_msg = entry.get("message", "")
        if not admin_reply and ("Admin" in sender or "Atlantic Petroleum" in sender):
            admin_reply = entry.get("message", "")

    if not admin_reply and res_notes:
        admin_reply = res_notes if isinstance(res_notes, str) else res_notes.decode("utf-8", errors="replace")

    return jsonify({
        "status":       status,
        "admin_reply":  admin_reply,
        "resolved":     (status == "Resolved"),
        "resolved_msg": resolved_msg,
    })


@app.route("/get_chat_messages/<int:cid>", methods=["GET", "POST", "OPTIONS"])
def web_get_chat_messages(cid):
    conn = get_db()
    cur  = conn.cursor()
    raw  = None
    try:
        xq(cur, "SELECT chat_history FROM complaints WHERE complaint_id=?", [cid])
        row = cur.fetchone()
        if row:
            raw = _read_lob(row[0])
    finally:
        cur.close()
        conn.close()

    try:
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8")
        return jsonify(json.loads(raw or "[]"))
    except Exception:
        return jsonify([])


@app.route("/send_chat_message", methods=["POST"])
def web_send_chat_message():
    data    = request.get_json(force=True) or {}
    cid     = data.get("complaint_id")
    message = (data.get("message") or "").strip()

    if not cid or not message:
        return jsonify({"error": "complaint_id and message required"}), 400

    new_pov_key = (data.get("pushover_user_key") or "").strip()
    ts      = now_dt()
    ts_str  = ts.isoformat()

    conn = None; cur = None
    try:
        conn = get_db(); cur = conn.cursor()
        xq(cur,
           "SELECT chat_history, pushover_user_key FROM complaints "
           "WHERE complaint_id=? AND is_deleted=0", [cid])
        row = cur.fetchone()
        if not row:
            return jsonify({"error": "Complaint not found"}), 404

        raw_chat   = _read_lob(row[0])
        stored_key = row[1]

        try:
            if isinstance(raw_chat, (bytes, bytearray)):
                raw_chat = raw_chat.decode("utf-8")
            history = json.loads(raw_chat or "[]")
        except Exception:
            history = []

        entry = {"sender": "Customer", "message": message, "timestamp": ts_str}
        history.append(entry)
        chat_json = json.dumps(history)

        if new_pov_key and new_pov_key != (stored_key or ""):
            xq(cur,
               "UPDATE complaints SET chat_history=?, last_message_time=?, "
               "updated_at=?, pushover_user_key=? WHERE complaint_id=?",
               [chat_json, ts, ts, new_pov_key, cid])
        else:
            xq(cur,
               "UPDATE complaints SET chat_history=?, last_message_time=?, "
               "updated_at=? WHERE complaint_id=?",
               [chat_json, ts, ts, cid])

        conn.commit()

    except Exception as e:
        if conn: conn.rollback()
        log.error("Error in send_chat_message: %s", e)
        return jsonify({"error": "Database error: " + str(e)}), 500
    finally:
        if cur: cur.close()
        if conn: conn.close()

    try:
        pushover(ADMIN_PUSHOVER_USER_KEY,
                 "Customer replied on #{}: {}".format(cid, message[:200]),
                 "Atlantic Petroleum – Customer Message")
        sse_push("customer_message", {
            "complaint_id": cid, "message": message, "sender": "Customer",
        })
    except Exception as n_err:
        log.warning("Notification warning: %s", n_err)

    return jsonify({"success": True, "entry": entry})


@app.route("/send_pushover_notification", methods=["POST"])
def web_send_pushover():
    data     = request.get_json(force=True) or {}
    user_key = (data.get("user_key") or ADMIN_PUSHOVER_USER_KEY).strip()
    message  = (data.get("message")  or "").strip()
    title    = (data.get("title")    or "Atlantic Petroleum").strip()
    if not message:
        return jsonify({"error": "message required"}), 400
    pushover(user_key, message, title)
    return jsonify({"success": True})


# ── Serve customer web app ────────────────────────────────────────────────────

WEBAPP_DIR = Path(__file__).parent / "webapp"


@app.route("/webapp")
@app.route("/webapp/")
def serve_webapp_index():
    if (WEBAPP_DIR / "index.html").exists():
        return send_from_directory(str(WEBAPP_DIR), "index.html")
    return "<h2>Place index.html in the webapp/ folder next to server.py</h2>", 200


@app.route("/webapp/<path:filename>")
def serve_webapp_asset(filename):
    p = WEBAPP_DIR / filename
    if p.exists() and p.is_file():
        return send_from_directory(str(WEBAPP_DIR), filename)
    return jsonify({"error": "Not found"}), 404


# ══════════════════════════════════════════════════════════════════════════════
#  Startup
# ══════════════════════════════════════════════════════════════════════════════

with app.app_context():
    init_db()
    seed()

if __name__ == "__main__":
    port = int(os.getenv("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
