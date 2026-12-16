"""The Value Ledger backend: Supabase store (against a fake PostgREST), SQLite store, and the ledger API."""
import json
from urllib.parse import urlsplit, parse_qs

import pytest

from lineguard import store
from lineguard.service import handle, handle_ledger
from conftest import SAMPLE, DEMO_AS_OF

IDENTITY = {"lg_audit", "lg_outcome", "lg_site_outcome"}


class FakePostgREST:
    """Just enough of Supabase's REST API: insert, select with eq filters, order, limit, delete with cascade."""

    def __init__(self, fail_table=None):
        self.tables, self.next_id, self.calls, self.fail_table = {}, {}, [], fail_table

    def __call__(self, method, url, headers, body):
        self.calls.append((method, url, headers))
        u = urlsplit(url)
        table = u.path.rsplit("/", 1)[-1]
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        rows = self.tables.setdefault(table, [])
        if method == "POST":
            if table == self.fail_table:
                return 400, json.dumps({"message": "simulated failure"}).encode()
            new = json.loads(body)
            for r in new:
                if table in IDENTITY:
                    self.next_id[table] = self.next_id.get(table, 0) + 1
                    r["id"] = self.next_id[table]
                rows.append(r)
            return 201, (json.dumps(new).encode() if "return=representation" in headers.get("Prefer", "") else b"")
        filt = {k: v[3:] for k, v in q.items() if v.startswith("eq.")}
        match = [r for r in rows if all(str(r.get(k)) == v for k, v in filt.items())]
        if method == "DELETE":
            ids = {r["id"] for r in match}
            self.tables[table] = [r for r in rows if r not in match]
            for t in self.tables:
                self.tables[t] = [r for r in self.tables[t] if r.get("audit_id") not in ids]
            return 204, b""
        if "order" in q:
            col, direction = q["order"].split(".")
            match.sort(key=lambda r: r.get(col) or 0, reverse=direction == "desc")
        if "limit" in q:
            match = match[: int(q["limit"])]
        if q.get("select", "*") != "*":
            cols = q["select"].split(",")
            match = [{c: r.get(c) for c in cols} for r in match]
        return 200, json.dumps(match).encode()


def test_supabase_store_round_trip_matches_sqlite(tmp_path, sample_audit):
    fake = FakePostgREST()
    sb = store.SupabaseStore("https://proj.supabase.co/", "service-key", http=fake)
    sq = store.SqliteStore(tmp_path / "l.db")
    a1 = sb.save_audit(sample_audit, customer="Demo", input_hash="h")
    a2 = sq.save_audit(sample_audit, customer="Demo", input_hash="h")
    d1, d2 = sb.load_audit(a1), sq.load_audit(a2)
    for key in ["site_forecasts", "forecasts", "options", "decision_records"]:
        strip = lambda rows: [{k: v for k, v in r.items() if k != "audit_id"} for r in rows] if key != "decision_records" else rows
        assert strip(d1[key]) == strip(d2[key]), key
    assert d1["audit"]["assumptions"] == d2["audit"]["assumptions"] == sample_audit.model.assumptions
    method, url, headers = fake.calls[0]
    assert url.startswith("https://proj.supabase.co/rest/v1/lg_audit")
    assert headers["apikey"] == "service-key" and "Authorization" not in headers


def test_supabase_headers_by_key_kind():
    for key, auth in [("eyJhbGciOiJIUzI1NiJ9.x.y", "Bearer eyJhbGciOiJIUzI1NiJ9.x.y"), ("sb_secret_abc", None)]:
        fake = FakePostgREST()
        store.SupabaseStore("https://x.supabase.co", key, http=fake).list_audits()
        h = fake.calls[0][2]
        assert h["apikey"] == key and h.get("Authorization") == auth


def test_supabase_store_rolls_back_a_half_saved_audit(sample_audit):
    fake = FakePostgREST(fail_table="lg_fix_option")
    sb = store.SupabaseStore("https://proj.supabase.co", "k", http=fake)
    with pytest.raises(store.StoreError, match="simulated failure"):
        sb.save_audit(sample_audit)
    assert fake.tables["lg_audit"] == [] and fake.tables["lg_forecast"] == []


def test_supabase_outcomes_and_list(sample_audit):
    sb = store.SupabaseStore("https://p.supabase.co", "k", http=FakePostgREST())
    aid = sb.save_audit(sample_audit, customer="A")
    sb.save_audit(sample_audit, customer="B")
    assert [a["customer"] for a in sb.list_audits()] == ["B", "A"]
    sb.add_outcomes(aid, items=[{"item_id": "S1-SWG-A", "actual_arrival": 20500.0, "action_taken": ""}],
                    sites=[{"site_id": "S1", "actual_slip_days": 0.0, "recovery_spend": 85000.0}])
    d = sb.load_audit(aid)
    assert len(d["outcomes"]) == 1 and store.value_report(d)[0]["net_low"] == store.value_report(d)[0]["value_low"] - 85000


def test_store_from_env(tmp_path):
    assert store.store_from_env({}) is None
    assert store.store_from_env({"LINEGUARD_DB": str(tmp_path / "x.db")}).kind == "sqlite"
    assert store.store_from_env({"SUPABASE_URL": "https://p.supabase.co", "SUPABASE_SERVICE_ROLE_KEY": "k", "LINEGUARD_DB": "x"}).kind == "supabase"


# ---------- The ledger API ----------
def audit_body(**kw):
    b = {k: (SAMPLE / f"{k}.csv").read_text() for k in ("schedule", "equipment", "orders")}
    b.update(as_of=DEMO_AS_OF, **kw)
    return json.dumps(b).encode()


def test_ledger_is_locked_without_configuration(tmp_path):
    status, _, data, _ = handle_ledger("GET", "", env={})
    assert status == 503 and "not configured" in json.loads(data)["errors"][0]
    env = {"LINEGUARD_DB": str(tmp_path / "l.db")}
    assert handle_ledger("GET", "", env=env)[0] == 503  # store but no access key: refuse
    assert handle(audit_body(save=True), env=env)[0] == 503
    assert handle_ledger("GET", "status", env=env)[0] == 200  # status is always readable


def test_ledger_access_key(tmp_path):
    env = {"LINEGUARD_DB": str(tmp_path / "l.db"), "LEDGER_ACCESS_KEY": "s3cret"}
    assert handle_ledger("GET", "", env=env)[0] == 401
    assert handle_ledger("GET", "", headers={"X-Ledger-Key": "wrong"}, env=env)[0] == 401
    assert handle_ledger("GET", "", headers={"x-ledger-key": "s3cret"}, env=env)[0] == 200
    assert handle_ledger("GET", "", headers={"X-Ledger-Key": " s3cret "}, env=env)[0] == 200
    assert handle_ledger("GET", "", headers={"X-Ledger-Key": "s3cret"}, env={**env, "LEDGER_ACCESS_KEY": "s3cret\n"})[0] == 200
    status, _, data, _ = handle(audit_body(save=True), headers={"X-Ledger-Key": "wrong"}, env=env)
    assert status == 401


def test_save_list_open_and_record_outcomes(tmp_path, golden):
    env = {"LINEGUARD_DB": str(tmp_path / "l.db"), "LEDGER_ACCESS_KEY": "k"}
    h = {"X-Ledger-Key": "k"}
    status, _, data, _ = handle(audit_body(save=True, customer="Demo"), headers=h, env=env)
    saved = json.loads(data)
    assert status == 200 and saved["ledger"] == {"audit_id": 1, "store": "sqlite"}
    listing = json.loads(handle_ledger("GET", "", headers=h, env=env)[2])
    assert listing["audits"][0]["customer"] == "Demo"
    assert abs(listing["audits"][0]["total_before"] - golden["total_before"]) < 1
    arrivals = (SAMPLE.parent / "examples" / "actual_arrivals.csv").read_text()
    sites = (SAMPLE.parent / "examples" / "actual_sites.csv").read_text()
    status, _, data, _ = handle_ledger("POST", "", json.dumps({"action": "outcomes", "audit_id": 1, "arrivals": arrivals, "sites": sites}).encode(), h, env)
    d = json.loads(data)
    assert status == 200 and d["recorded"] == {"items": 10, "sites": 1}
    assert d["calibration"]["n"] == 10
    v = d["value_report"][0]
    assert v["site_id"] == "S1" and v["actual_slip_days"] == 8 and v["recovery_spend"] == 757000
    detail = json.loads(handle_ledger("GET", "id=1", headers=h, env=env)[2])
    assert len(detail["outcomes"]) == 10 and detail["value_report"] == d["value_report"]


def test_bad_outcomes_are_rejected_plainly(tmp_path):
    env = {"LINEGUARD_DB": str(tmp_path / "l.db"), "LINEGUARD_DEV": "1"}
    handle(audit_body(save=True), env=env)
    bad = json.dumps({"action": "outcomes", "audit_id": 1, "arrivals": "item_id,actual_arrival\nNOPE,2027-01-01\nS1-MPT-1,01/02/2027"}).encode()
    status, _, data, _ = handle_ledger("POST", "", bad, env=env)
    errs = " ".join(json.loads(data)["errors"])
    assert status == 400 and "NOPE is not in this audit" in errs and "YYYY-MM-DD" in errs
    assert handle_ledger("GET", "id=99", env=env)[0] == 404
