"""Value Ledger storage. One row format, two stores: SQLite (local, CLI, tests) and Supabase (hosted).

The Supabase store talks to the PostgREST API with the service role key, server side only.
Tables are created by supabase/migrations/0001_value_ledger.sql (SQLite creates its own).
"""
import json
import os
import sqlite3
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from .ingest import from_day

TABLES = ["lg_audit", "lg_site_forecast", "lg_forecast", "lg_fix_option", "lg_decision_record", "lg_outcome", "lg_site_outcome"]
CHILD_KEYS = {"lg_site_forecast": "site_forecasts", "lg_forecast": "forecasts", "lg_fix_option": "options",
              "lg_decision_record": "decision_records", "lg_outcome": "outcomes", "lg_site_outcome": "site_outcomes"}
AUDIT_LIST_COLUMNS = ["id", "created_at", "received_at", "customer", "template", "as_of", "runs", "total_before", "total_after", "plan_cost"]


class StoreError(RuntimeError):
    pass


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------- Rows from an audit (shared by both stores) ----------
def audit_row(audit, customer, input_hash, received_at=None):
    m = audit.model
    return {"created_at": now(), "received_at": received_at, "customer": customer or "", "template": m.template_name,
            "as_of": from_day(m.as_of), "seed": audit.seed, "runs": audit.runs, "input_hash": input_hash,
            "total_before": round(audit.base.total, 2), "total_after": round(audit.after.total, 2),
            "plan_cost": float(sum(p.cost for p in audit.plan)), "assumptions": list(m.assumptions)}


def child_rows(audit):
    plan_titles = {p.title: p.step for p in audit.plan}
    sites = []
    for k, r in enumerate(audit.site_rows):
        s = r.site
        sites.append({"ord": k, "site_id": s.id, "name": s.name, "milestone": s.milestone, "milestone_date": from_day(s.date),
                      "capacity": s.capacity, "value_per_day": s.vpd, "value_assumed": int(s.vpd_assumed),
                      "expected_exposure": round(r.exposure, 2), "prob_late": r.prob_late, "slip_p20": r.p20, "slip_p50": r.p50,
                      "slip_p80": r.p80, "date_setter": r.setter.item.id if r.setter else None,
                      "setter_share": float(r.setter.share) if r.setter else None})
    forecasts = []
    for k, r in enumerate(audit.radar):
        it = r.item
        forecasts.append({"ord": k, "item_id": it.id, "site_id": it.site, "item_type": it.type, "supplier": it.supplier,
                          "delivered": int(it.delivered), "need_by": from_day(it.need_by), "prob_late": r.prob_late,
                          "late_p50": r.late50, "late_p80": r.late80, "dollars_at_risk": round(r.marginal, 2),
                          "arrival_p10": r.arrival_p10, "arrival_p50": r.arrival_p50, "arrival_p90": r.arrival_p90,
                          "arrival_p50_date": from_day(r.arrival_p50)})
    options = [{"ord": k, "kind": o.kind, "title": o.title, "cost": float(o.cost), "removed": round(o.removed, 2), "rvd": o.rvd,
                "recommended": int(o.rvd > 1), "plan_step": plan_titles.get(o.title)} for k, o in enumerate(audit.ranked)]
    records = [{"step": rec["step"], "body": rec} for rec in audit.records]
    return {"lg_site_forecast": sites, "lg_forecast": forecasts, "lg_fix_option": options, "lg_decision_record": records}


def _shape(audit, children):
    out = {"audit": audit}
    for table, key in CHILD_KEYS.items():
        out[key] = children.get(table, [])
    out["decision_records"] = [r["body"] for r in out["decision_records"]]
    return out


# ---------- SQLite ----------
SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS lg_audit (id INTEGER PRIMARY KEY, created_at TEXT, received_at TEXT, customer TEXT, template TEXT,
  as_of TEXT, seed INTEGER, runs INTEGER, input_hash TEXT, total_before REAL, total_after REAL, plan_cost REAL, assumptions TEXT);
CREATE TABLE IF NOT EXISTS lg_site_forecast (audit_id INTEGER, ord INTEGER, site_id TEXT, name TEXT, milestone TEXT, milestone_date TEXT,
  capacity REAL, value_per_day REAL, value_assumed INTEGER, expected_exposure REAL, prob_late REAL, slip_p20 REAL, slip_p50 REAL,
  slip_p80 REAL, date_setter TEXT, setter_share REAL);
CREATE TABLE IF NOT EXISTS lg_forecast (audit_id INTEGER, ord INTEGER, item_id TEXT, site_id TEXT, item_type TEXT, supplier TEXT,
  delivered INTEGER, need_by TEXT, prob_late REAL, late_p50 REAL, late_p80 REAL, dollars_at_risk REAL, arrival_p10 REAL,
  arrival_p50 REAL, arrival_p90 REAL, arrival_p50_date TEXT);
CREATE TABLE IF NOT EXISTS lg_fix_option (audit_id INTEGER, ord INTEGER, kind TEXT, title TEXT, cost REAL, removed REAL, rvd REAL,
  recommended INTEGER, plan_step INTEGER);
CREATE TABLE IF NOT EXISTS lg_decision_record (audit_id INTEGER, step INTEGER, body TEXT);
CREATE TABLE IF NOT EXISTS lg_outcome (id INTEGER PRIMARY KEY, audit_id INTEGER, item_id TEXT, actual_arrival REAL,
  action_taken TEXT, recorded_at TEXT);
CREATE TABLE IF NOT EXISTS lg_site_outcome (id INTEGER PRIMARY KEY, audit_id INTEGER, site_id TEXT, actual_slip_days REAL,
  recovery_spend REAL, recorded_at TEXT);
"""
JSON_COLUMNS = {"lg_audit": ["assumptions"], "lg_decision_record": ["body"]}


class SqliteStore:
    kind = "sqlite"

    def __init__(self, path):
        self.path = str(path)

    def _con(self):
        con = sqlite3.connect(self.path)
        con.row_factory = sqlite3.Row
        con.executescript(SQLITE_SCHEMA)
        return con

    @staticmethod
    def _enc(table, row):
        return {k: json.dumps(v) if k in JSON_COLUMNS.get(table, []) else v for k, v in row.items()}

    @staticmethod
    def _dec(table, row):
        row = dict(row)
        for k in JSON_COLUMNS.get(table, []):
            if isinstance(row.get(k), str):
                row[k] = json.loads(row[k])
        return row

    def _insert(self, con, table, rows):
        for r in rows:
            r = self._enc(table, r)
            cols = list(r)
            con.execute(f"INSERT INTO {table} ({','.join(cols)}) VALUES ({','.join('?' * len(cols))})", [r[c] for c in cols])

    def save_audit(self, audit, customer="", input_hash="", received_at=None):
        con = self._con()
        with con:
            row = self._enc("lg_audit", audit_row(audit, customer, input_hash, received_at))
            cols = list(row)
            cur = con.execute(f"INSERT INTO lg_audit ({','.join(cols)}) VALUES ({','.join('?' * len(cols))})", [row[c] for c in cols])
            aid = cur.lastrowid
            for table, rows in child_rows(audit).items():
                self._insert(con, table, [dict(r, audit_id=aid) for r in rows])
        con.close()
        return aid

    def list_audits(self, limit=50):
        con = self._con()
        rows = [dict(r) for r in con.execute(f"SELECT {','.join(AUDIT_LIST_COLUMNS)} FROM lg_audit ORDER BY id DESC LIMIT ?", (limit,))]
        con.close()
        return rows

    def load_audit(self, audit_id):
        con = self._con()
        a = con.execute("SELECT * FROM lg_audit WHERE id=?", (audit_id,)).fetchone()
        if not a:
            con.close()
            raise StoreError(f"Audit {audit_id} not found.")
        order = {"lg_decision_record": "step", "lg_outcome": "id", "lg_site_outcome": "id"}
        children = {t: [self._dec(t, r) for r in con.execute(f"SELECT * FROM {t} WHERE audit_id=? ORDER BY {order.get(t, 'ord')}", (audit_id,))]
                    for t in CHILD_KEYS}
        con.close()
        return _shape(self._dec("lg_audit", a), children)

    def add_outcomes(self, audit_id, items=(), sites=()):
        con = self._con()
        with con:
            self._insert(con, "lg_outcome", [dict(r, audit_id=audit_id, recorded_at=now()) for r in items])
            self._insert(con, "lg_site_outcome", [dict(r, audit_id=audit_id, recorded_at=now()) for r in sites])
        con.close()


# ---------- Supabase (PostgREST) ----------
def _urllib_http(method, url, headers, body):
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as res:
            return res.status, res.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


class SupabaseStore:
    kind = "supabase"

    def __init__(self, url, key, http=None):
        self.base = url.rstrip("/") + "/rest/v1/"
        self.key = key
        self.http = http or _urllib_http

    def _req(self, method, table, query=None, body=None, prefer=None):
        url = self.base + table + ("?" + urllib.parse.urlencode(query) if query else "")
        headers = {"apikey": self.key, "Content-Type": "application/json", "Accept": "application/json"}
        if self.key.startswith("eyJ"):  # legacy service_role JWT; new sb_secret_ keys go in apikey only
            headers["Authorization"] = f"Bearer {self.key}"
        if prefer:
            headers["Prefer"] = prefer
        status, data = self.http(method, url, headers, json.dumps(body).encode() if body is not None else None)
        if status >= 300:
            try:
                msg = json.loads(data).get("message", "")
            except (ValueError, AttributeError):
                msg = data[:200].decode("utf-8", "replace") if data else ""
            raise StoreError(f"Supabase {method} {table} failed ({status}): {msg}")
        return json.loads(data) if data else None

    def save_audit(self, audit, customer="", input_hash="", received_at=None):
        row = self._req("POST", "lg_audit", body=[audit_row(audit, customer, input_hash, received_at)], prefer="return=representation")
        aid = row[0]["id"]
        try:
            for table, rows in child_rows(audit).items():
                if rows:
                    self._req("POST", table, body=[dict(r, audit_id=aid) for r in rows], prefer="return=minimal")
        except StoreError:
            self._req("DELETE", "lg_audit", query={"id": f"eq.{aid}"})  # children cascade
            raise
        return aid

    def list_audits(self, limit=50):
        return self._req("GET", "lg_audit", query={"select": ",".join(AUDIT_LIST_COLUMNS), "order": "id.desc", "limit": str(limit)})

    def load_audit(self, audit_id):
        a = self._req("GET", "lg_audit", query={"id": f"eq.{int(audit_id)}", "select": "*"})
        if not a:
            raise StoreError(f"Audit {audit_id} not found.")
        order = {"lg_decision_record": "step.asc", "lg_outcome": "id.asc", "lg_site_outcome": "id.asc"}
        children = {t: self._req("GET", t, query={"audit_id": f"eq.{int(audit_id)}", "select": "*", "order": order.get(t, "ord.asc")})
                    for t in CHILD_KEYS}
        return _shape(a[0], children)

    def add_outcomes(self, audit_id, items=(), sites=()):
        if items:
            self._req("POST", "lg_outcome", body=[dict(r, audit_id=audit_id) for r in items], prefer="return=minimal")
        if sites:
            self._req("POST", "lg_site_outcome", body=[dict(r, audit_id=audit_id) for r in sites], prefer="return=minimal")


def store_from_env(env=None):
    """Supabase when SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are set; SQLite when LINEGUARD_DB is set; otherwise none."""
    env = os.environ if env is None else env
    if env.get("SUPABASE_URL") and env.get("SUPABASE_SERVICE_ROLE_KEY"):
        return SupabaseStore(env["SUPABASE_URL"], env["SUPABASE_SERVICE_ROLE_KEY"])
    if env.get("LINEGUARD_DB"):
        return SqliteStore(env["LINEGUARD_DB"])
    return None


# ---------- Reports over a loaded audit (store-independent) ----------
def value_report(data):
    """Value protected per site, as a conservative range.

    The no-action world never happens, so it is estimated from the baseline: the low end assumes the
    site would only have slipped its P20, the high end its P50. Recovery spend is subtracted for net value.
    Only the latest outcome recorded for each site counts.
    """
    fc = {s["site_id"]: s for s in data["site_forecasts"]}
    latest = {}
    for o in data["site_outcomes"]:
        latest[o["site_id"]] = o
    out = []
    for site_id, o in latest.items():
        s = fc.get(site_id)
        if not s:
            continue
        low = round(s["value_per_day"] * max(0.0, s["slip_p20"] - o["actual_slip_days"]), 2)
        high = round(s["value_per_day"] * max(0.0, s["slip_p50"] - o["actual_slip_days"]), 2)
        spend = o["recovery_spend"] or 0.0
        out.append({"site_id": site_id, "name": s["name"], "actual_slip_days": o["actual_slip_days"], "recovery_spend": spend,
                    "value_low": low, "value_high": high, "net_low": low - spend, "net_high": high - spend})
    return out


def latest_arrivals(data):
    out = {}
    for o in data["outcomes"]:
        out[o["item_id"]] = o["actual_arrival"]
    return out
