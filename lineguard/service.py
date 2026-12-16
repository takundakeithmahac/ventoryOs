"""Web service: one request in, one response out. Used by the Vercel functions and the local dev server.

POST /api/audit   run an audit (JSON, PDF, Excel, baseline file, back-test); with "save": true, store it in the Value Ledger
GET  /api/ledger  ?status | list saved audits | ?id=N one audit with value protected and calibration
POST /api/ledger  {"action": "outcomes", "audit_id": N, "arrivals": csv, "sites": csv}

Ledger actions need the header X-Ledger-Key to match LEDGER_ACCESS_KEY. With no key configured they are refused,
unless LINEGUARD_DEV=1 (local dev server only).
"""
import hashlib
import hmac
import json
import os
import tempfile
from datetime import date
from pathlib import Path
from urllib.parse import parse_qs

from . import backtest, ledger, report, store
from .engine import run_audit
from .ingest import InputError, build_model, parse_csv, to_day
from .template import load_template

MAX_BYTES = 2_000_000
MAX_RUNS = 4000


class Denied(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def _audit(req):
    texts = {k: str(req.get(k) or "") for k in ("schedule", "equipment", "orders")}
    if sum(len(v) for v in texts.values()) > MAX_BYTES:
        raise InputError(["Files are too large for the online demo (2 MB in total)."])
    template = load_template(req.get("template") or "data_center")
    as_of = req.get("as_of") or date.today().isoformat()
    runs = max(200, min(MAX_RUNS, int(req.get("runs") or MAX_RUNS)))
    model = build_model(texts, template, as_of=as_of)
    return run_audit(model, template, seed=int(req.get("seed") or 7), runs=runs), texts


def _forecasts(audit):
    return [{"item_id": r.item.id, "delivered": r.item.delivered, "arrival_p10": r.arrival_p10, "arrival_p90": r.arrival_p90}
            for r in audit.radar]


def _hash(texts):
    return hashlib.sha256("".join(texts[k] for k in sorted(texts)).encode()).hexdigest()


def _header(headers, name):
    for k, v in (headers or {}).items():
        if k.lower() == name.lower():
            return v
    return None


def _ledger_store(headers, env):
    """The configured store, if the caller holds the access key."""
    env = os.environ if env is None else env
    s = store.store_from_env(env)
    if s is None:
        raise Denied(503, "The Value Ledger is not configured on this server. Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY.")
    key = (env.get("LEDGER_ACCESS_KEY") or "").strip()  # pasted values often carry a stray newline or space
    if not key:
        if env.get("LINEGUARD_DEV") == "1":
            return s
        raise Denied(503, "The Value Ledger is locked: set LEDGER_ACCESS_KEY on the server.")
    given = (_header(headers, "X-Ledger-Key") or "").strip()
    if not hmac.compare_digest(given.encode(), key.encode()):
        raise Denied(401, "Wrong or missing ledger access key.")
    return s


def ledger_status(env=None):
    env = os.environ if env is None else env
    s = store.store_from_env(env)
    return {"configured": s is not None, "store": s.kind if s else None,
            "key_required": not (env.get("LINEGUARD_DEV") == "1" and not env.get("LEDGER_ACCESS_KEY"))}


def handle(body, headers=None, env=None):
    """POST /api/audit. Returns (status, content_type, bytes, filename or None)."""
    try:
        req = json.loads(body or b"{}")
    except ValueError:
        return _json(400, {"errors": ["The request is not valid JSON."]})
    fmt = req.get("format", "json")
    fictional = bool(req.get("fictional"))
    try:
        audit, texts = _audit(req)
        if fmt == "json":
            out = report.to_dict(audit, fictional)
            if req.get("save"):
                s = _ledger_store(headers, env)
                aid = s.save_audit(audit, customer=str(req.get("customer") or ""), input_hash=_hash(texts),
                                   received_at=req.get("received_at") or None)
                out["ledger"] = {"audit_id": aid, "store": s.kind}
            return _json(200, out)
        if fmt == "backtest":
            actuals = {r["item_id"]: to_day(r["actual_arrival"]) for r in parse_csv(str(req.get("actuals") or "")) if r.get("actual_arrival")}
            return _json(200, backtest.calibration(_forecasts(audit), actuals))
        with tempfile.TemporaryDirectory() as tmp:
            if fmt == "pdf":
                path = Path(tmp) / "audit.pdf"
                report.write_pdf(audit, path, fictional, req.get("customer", ""))
                return 200, "application/pdf", path.read_bytes(), "lineguard-audit.pdf"
            if fmt == "xlsx":
                path = Path(tmp) / "audit.xlsx"
                report.write_excel(audit, path, fictional)
                return 200, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", path.read_bytes(), "lineguard-audit.xlsx"
            if fmt == "ledger":
                path = Path(tmp) / "baseline.db"
                ledger.save_audit(path, audit, customer=req.get("customer", ""), input_hash=_hash(texts))
                return 200, "application/vnd.sqlite3", path.read_bytes(), "lineguard-baseline.db"
        return _json(400, {"errors": [f"Unknown format {fmt}."]})
    except Denied as e:
        return _json(e.status, {"errors": [str(e)]})
    except store.StoreError as e:
        return _json(502, {"errors": [str(e)]})
    except InputError as e:
        return _json(400, {"errors": e.errors})
    except (KeyError, ValueError) as e:
        return _json(400, {"errors": [f"The audit could not run: {e}. Check column names and that dates are YYYY-MM-DD."]})


def _detail(s, audit_id):
    data = s.load_audit(audit_id)
    data["value_report"] = store.value_report(data)
    data["calibration"] = backtest.calibration(data["forecasts"], store.latest_arrivals(data))
    return data


def _outcome_rows(data, arrivals_csv, sites_csv):
    items = {f["item_id"] for f in data["forecasts"]}
    planned = {s["site_id"]: to_day(str(s["milestone_date"])[:10]) for s in data["site_forecasts"]}
    errors, item_rows, site_rows = [], [], []
    for r in parse_csv(arrivals_csv or ""):
        iid, when = r.get("item_id", ""), r.get("actual_arrival", "")
        if not when:
            continue
        if iid not in items:
            errors.append(f"Item {iid} is not in this audit.")
            continue
        try:
            item_rows.append({"item_id": iid, "actual_arrival": float(to_day(when)), "action_taken": r.get("action_taken", "")})
        except ValueError:
            errors.append(f'Item {iid}: "{when}" is not a date. Write dates as YYYY-MM-DD.')
    for r in parse_csv(sites_csv or ""):
        sid, when = r.get("site_id", ""), r.get("actual_milestone_date", "")
        if not when:
            continue
        if sid not in planned:
            errors.append(f"Site {sid} is not in this audit.")
            continue
        try:
            spend = float(r.get("recovery_spend_usd") or 0)
            site_rows.append({"site_id": sid, "actual_slip_days": float(max(0, to_day(when) - planned[sid])), "recovery_spend": spend})
        except ValueError:
            errors.append(f'Site {sid}: check the date (YYYY-MM-DD) and recovery_spend_usd.')
    if errors:
        raise InputError(errors)
    if not item_rows and not site_rows:
        raise InputError(["No outcomes found. Arrivals need item_id,actual_arrival; sites need site_id,actual_milestone_date,recovery_spend_usd."])
    return item_rows, site_rows


def handle_ledger(method, query="", body=b"", headers=None, env=None):
    """GET/POST /api/ledger. Returns (status, content_type, bytes, None)."""
    q = {k: v[0] for k, v in parse_qs(query or "", keep_blank_values=True).items()}
    try:
        if method == "GET" and "status" in q:
            return _json(200, ledger_status(env))
        s = _ledger_store(headers, env)
        if method == "GET":
            if "id" in q:
                return _json(200, _detail(s, int(q["id"])))
            return _json(200, {"store": s.kind, "audits": s.list_audits(int(q.get("limit", 50)))})
        if method == "POST":
            req = json.loads(body or b"{}")
            if req.get("action") != "outcomes":
                return _json(400, {"errors": ["Unknown action."]})
            aid = int(req["audit_id"])
            items, sites = _outcome_rows(s.load_audit(aid), req.get("arrivals"), req.get("sites"))
            s.add_outcomes(aid, items=items, sites=sites)
            return _json(200, _detail(s, aid) | {"recorded": {"items": len(items), "sites": len(sites)}})
        return _json(405, {"errors": ["Use GET or POST."]})
    except Denied as e:
        return _json(e.status, {"errors": [str(e)]})
    except store.StoreError as e:
        return _json(404 if "not found" in str(e) else 502, {"errors": [str(e)]})
    except InputError as e:
        return _json(400, {"errors": e.errors})
    except (KeyError, ValueError) as e:
        return _json(400, {"errors": [f"Bad request: {e}"]})


def _json(status, obj):
    return status, "application/json", json.dumps(obj, default=float).encode(), None
