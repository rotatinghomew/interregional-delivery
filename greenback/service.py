from __future__ import annotations

import json
import threading
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

from .channel import ChannelTransport
from .db import connect, init_db
from .util import as_of, basis_token, dumps, iso, loads, now_iso, require_int


ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"

OCCUPYING_STATUSES = {
    "hold",
    "submitting",
    "ready",
    "sending",
    "pending",
    "unknown",
    "accepted",
    "release_pending",
    "release_unknown",
    "release_declined",
}

ACTIVE_REQUEST_STATUSES = {"ready", "sending", "unknown", "pending"}


class ServiceError(Exception):
    status = 400

    def __init__(self, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}


class NotFoundError(ServiceError):
    status = 404


class ValidationError(ServiceError):
    status = 422


class ConflictError(ServiceError):
    status = 409


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def row_dict(row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    return {k: row[k] for k in row.keys()}


def parse_json_fields(record: dict[str, Any], fields: tuple[str, ...]) -> dict[str, Any]:
    for field in fields:
        if field in record and isinstance(record[field], str):
            record[field] = loads(record[field], None)
    return record


class Service:
    """Transactional application core.

    The service is transport agnostic.  HTTP handlers are thin adapters; tests
    may also call these methods directly.
    """

    def __init__(
        self,
        database: str | Path = ":memory:",
        *,
        channel_base: str | None = None,
        transport: ChannelTransport | None = None,
        data_dir: str | Path | None = None,
        auto_dispatch: bool = True,
    ):
        self.database = str(database)
        self.db = connect(self.database)
        init_db(self.db)
        self._lock = threading.RLock()
        self.data_dir = Path(data_dir) if data_dir else DATA_DIR
        self.transport = transport or ChannelTransport(channel_base)
        self.channel_base = channel_base
        self.auto_dispatch = auto_dispatch

    def close(self) -> None:
        with self._lock:
            self.db.close()

    # ------------------------------------------------------------------
    # Generic helpers
    # ------------------------------------------------------------------
    def _audit(self, db, event_type: str, aggregate_type: str, aggregate_id: str, payload: dict | None = None, actor: str | None = None) -> None:
        db.execute(
            "INSERT INTO audit_events(at,actor,type,aggregate_type,aggregate_id,payload) VALUES(?,?,?,?,?,?)",
            (now_iso(), actor, event_type, aggregate_type, aggregate_id, dumps(payload or {})),
        )

    def _get_row(self, db, table: str, key: str, value: Any, key_column: str = "id") -> dict[str, Any]:
        row = db.execute(f"SELECT * FROM {table} WHERE {key_column}=?", (value,)).fetchone()
        if row is None:
            raise NotFoundError(f"{key} 不存在: {value}")
        return row_dict(row)

    def _buyer(self, db, identifier: str) -> dict[str, Any]:
        row = db.execute(
            "SELECT * FROM buyers WHERE id=? OR purchase_id=?", (identifier, identifier)
        ).fetchone()
        if row is None:
            raise NotFoundError(f"购电申请/企业不存在: {identifier}")
        record = row_dict(row)
        record["payload"] = loads(record["payload"], {})
        return record

    def list_audit(self, aggregate_id: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        with self._lock:
            if aggregate_id:
                rows = self.db.execute(
                    "SELECT * FROM audit_events WHERE aggregate_id=? ORDER BY id DESC LIMIT ?",
                    (aggregate_id, limit),
                ).fetchall()
            else:
                rows = self.db.execute(
                    "SELECT * FROM audit_events ORDER BY id DESC LIMIT ?", (limit,)
                ).fetchall()
            result = []
            for row in rows:
                item = row_dict(row)
                item["payload"] = loads(item["payload"], {})
                result.append(item)
            return result

    # ------------------------------------------------------------------
    # Seed / reference data
    # ------------------------------------------------------------------
    def seed_demo(self, *, reset: bool = False) -> dict[str, Any]:
        with self._lock:
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            try:
                if reset:
                    db.executescript(
                        """
                        DROP TABLE IF EXISTS audit_events;
                        DROP TABLE IF EXISTS takeovers;
                        DROP TABLE IF EXISTS rebooks;
                        DROP TABLE IF EXISTS commitment_lineage;
                        DROP TABLE IF EXISTS commitments;
                        DROP TABLE IF EXISTS reservation_legs;
                        DROP TABLE IF EXISTS channel_requests;
                        DROP TABLE IF EXISTS confirmations;
                        DROP TABLE IF EXISTS plan_legs;
                        DROP TABLE IF EXISTS plans;
                        DROP TABLE IF EXISTS route_limits;
                        DROP TABLE IF EXISTS offers;
                        DROP TABLE IF EXISTS buyers;
                        DROP TABLE IF EXISTS meta;
                        """
                    )
                    init_db(db)

                def read_json(name: str) -> list[dict[str, Any]]:
                    path = self.data_dir / f"{name}.json"
                    return json.loads(path.read_text(encoding="utf-8"))

                buyers = read_json("buyers") if (self.data_dir / "buyers.json").exists() else []
                offers = read_json("offers") if (self.data_dir / "offers.json").exists() else []
                limits = read_json("limits") if (self.data_dir / "limits.json").exists() else []
                recos = read_json("reconciliation") if (self.data_dir / "reconciliation.json").exists() else []

                window_times: dict[str, tuple[str | None, str | None]] = {}
                for buyer in buyers:
                    for window in buyer.get("windows", []):
                        window_times[window["id"]] = (window.get("start"), window.get("end"))
                    self.upsert_buyer(buyer, db=db, commit=False)

                for offer in offers:
                    start, end = window_times.get(offer["window"], (None, None))
                    if offer["id"] not in [r[0] for r in db.execute("SELECT id FROM offers").fetchall()]:
                        db.execute(
                            """INSERT INTO offers(id,seller,route,window_id,start,end,kwh,cents_per_kwh,kind,expires,payload)
                               VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                            (
                                offer["id"], offer["seller"], offer["route"], offer["window"], start, end,
                                offer["kwh"], offer["cents_per_kwh"], offer["kind"], offer["expires"], dumps(offer),
                            ),
                        )

                # Reconciled reservations are already externally accepted and
                # therefore occupy seller/channel capacity.
                for old in recos:
                    exists = db.execute("SELECT 1 FROM reservation_legs WHERE leg_id=?", (old["id"],)).fetchone()
                    if exists:
                        continue
                    offer = next((o for o in offers if o["id"] == old["offer"]), None)
                    buyer = next((b for b in buyers if b["purchase"] == old["purchase"]), None)
                    if offer is None or buyer is None:
                        continue
                    now = old.get("accepted_at") or now_iso()
                    basis = {
                        "source": "reconciliation",
                        "offer_id": old["offer"],
                        "reconciliation_id": old["id"],
                        "reconciled_unit_total_cents": old["cost"],
                        "accepted_at": old.get("accepted_at"),
                        "offer_cents_per_kwh": offer["cents_per_kwh"],
                        "offer_kind": offer["kind"],
                    }
                    db.execute(
                        """INSERT INTO reservation_legs(leg_id,buyer_id,purchase_id,offer_id,route,window_id,start,end,qty,
                               status,occupies,external_reservation_id,price_basis,created_at,updated_at,resolved_at)
                           VALUES(?,?,?,?,?,?,?,?,?,'accepted',1,?,?,?,?,?)""",
                        (
                            old["id"], buyer["id"], old["purchase"], old["offer"], offer["route"], old["window"],
                            window_times.get(old["window"], (None, None))[0],
                            window_times.get(old["window"], (None, None))[1], old["kwh"], old["id"], dumps(basis), now, now, now,
                        ),
                    )
                    green_qty = old["kwh"] if offer["kind"] == "green" else 0
                    db.execute(
                        """INSERT INTO commitments(id,buyer_id,purchase_id,leg_id,offer_id,seller,route,window_id,start,end,
                               original_qty,qty,green_qty,unit_total_cents,total_cents,price_basis,status,source,confirmed_at,updated_at)
                           VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'active','reconciliation',?,?)""",
                        (
                            old["id"], buyer["id"], old["purchase"], old["id"], old["offer"], offer["seller"], offer["route"],
                            old["window"], window_times.get(old["window"], (None, None))[0],
                            window_times.get(old["window"], (None, None))[1], old["kwh"], old["kwh"], green_qty,
                            old["cost"], old["kwh"] * old["cost"], dumps(basis), now, now,
                        ),
                    )

                # Apply limits in revision/reported order.  Out-of-order calls
                # through ingest_limit preserve the newest effective revision.
                for limit in sorted(limits, key=lambda x: (x.get("revision", 0), x.get("reported", ""))):
                    self.ingest_limit(limit, db=db, commit=False)

                db.commit()
                return {"seeded": True, "buyers": len(buyers), "offers": len(offers), "limits": len(limits), "reconciliation": len(recos)}
            except Exception:
                db.rollback()
                raise

    @staticmethod
    def _normalize_buyer_payload(payload: dict[str, Any]) -> dict[str, Any]:
        payload = dict(payload)
        if "purchase" not in payload and payload.get("purchase_id"):
            payload["purchase"] = payload["purchase_id"]
        if "budget_cents" not in payload:
            for alias in ("price_cap_cents", "max_price_cents", "total_price_cap_cents", "budget"):
                if payload.get(alias) is not None:
                    payload["budget_cents"] = payload[alias]
                    break
        if "green_permyriad" not in payload:
            if payload.get("green_ratio") is not None:
                ratio = payload["green_ratio"]
                # Accept 0.60 / 60 / 6000 style ratios.
                if isinstance(ratio, float) and ratio <= 1:
                    payload["green_permyriad"] = round(ratio * 10000)
                elif isinstance(ratio, int) and ratio <= 100:
                    payload["green_permyriad"] = ratio * 100
                else:
                    payload["green_permyriad"] = int(ratio)
            elif payload.get("min_green_percent") is not None:
                payload["green_permyriad"] = int(payload["min_green_percent"]) * 100
        if "groups" not in payload and payload.get("substitution_groups") is not None:
            payload["groups"] = payload["substitution_groups"]
        windows = []
        for window in payload.get("windows", []):
            window = dict(window)
            if "id" not in window:
                window["id"] = window.get("window_id") or window.get("name")
            if "min" not in window:
                window["min"] = window.get("min_kwh", window.get("minimum", window.get("lower", 0)))
            if "max" not in window:
                window["max"] = window.get("max_kwh", window.get("maximum", window.get("upper")))
            windows.append(window)
        payload["windows"] = windows
        return payload

    def upsert_buyer(self, payload: dict[str, Any], *, db=None, commit: bool = True) -> dict[str, Any]:
        payload = self._normalize_buyer_payload(payload)
        own = db is None
        if own:
            with self._lock:
                db = self.db
                db.execute("BEGIN IMMEDIATE")
        try:
            buyer_id = payload.get("id") or new_id("BX")
            purchase_id = payload.get("purchase") or payload.get("purchase_id") or new_id("P")
            company = payload.get("company", payload.get("name", buyer_id))
            if not payload.get("windows"):
                raise ValidationError("购电申请必须包含 windows")
            db.execute(
                """INSERT INTO buyers(id,purchase_id,company,payload,created_at)
                   VALUES(?,?,?,?,?)
                   ON CONFLICT(id) DO UPDATE SET purchase_id=excluded.purchase_id,
                     company=excluded.company,payload=excluded.payload""",
                (buyer_id, purchase_id, company, dumps(payload), now_iso()),
            )
            self._audit(db, "buyer.upserted", "buyer", buyer_id, {"purchase": purchase_id})
            if own and commit:
                db.commit()
            return self.get_buyer(buyer_id) if own else {"id": buyer_id, "purchase_id": purchase_id}
        except Exception:
            if own:
                db.rollback()
            raise

    def get_buyer(self, identifier: str) -> dict[str, Any]:
        with self._lock:
            record = self._buyer(self.db, identifier)
            return parse_json_fields(record, ("payload",))

    def list_buyers(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.db.execute("SELECT id,purchase_id,company,payload,created_at FROM buyers ORDER BY id").fetchall()
            result = []
            for row in rows:
                item = row_dict(row)
                item["payload"] = loads(item["payload"], {})
                result.append(item)
            return result

    def create_offer(self, payload: dict[str, Any]) -> dict[str, Any]:
        payload = dict(payload)
        payload.setdefault("kwh", payload.get("quantity_kwh", payload.get("capacity_kwh", payload.get("available_kwh"))))
        payload.setdefault("cents_per_kwh", payload.get("price_cents_per_kwh", payload.get("unit_price_cents")))
        payload.setdefault("window", payload.get("window_id"))
        payload.setdefault("kind", payload.get("source_kind", payload.get("energy_kind")))
        payload.setdefault("expires", payload.get("expires_at", payload.get("valid_until")))
        offer_id = payload.get("id") or new_id("S")
        for field in ("route", "window", "kwh", "cents_per_kwh", "kind", "expires"):
            if field not in payload:
                raise ValidationError(f"送端报价缺少 {field}")
        if payload["kind"] not in ("green", "mixed"):
            raise ValidationError("电源 kind 只能是 green 或 mixed")
        qty = require_int(payload["kwh"], "kwh")
        price = require_int(payload["cents_per_kwh"], "cents_per_kwh", minimum=0)
        with self._lock:
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            try:
                window = payload["window"]
                start = payload.get("start") or payload.get("start_at")
                end = payload.get("end") or payload.get("end_at")
                if not start or not end:
                    for brow in db.execute("SELECT payload FROM buyers"):
                        buyer_payload = loads(brow["payload"], {})
                        match = next((w for w in buyer_payload.get("windows", []) if w.get("id") == window), None)
                        if match:
                            start = start or match.get("start")
                            end = end or match.get("end")
                            break
                db.execute(
                    """INSERT INTO offers(id,seller,route,window_id,start,end,kwh,cents_per_kwh,kind,expires,payload)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(id) DO UPDATE SET seller=excluded.seller,route=excluded.route,
                         window_id=excluded.window_id,kwh=excluded.kwh,cents_per_kwh=excluded.cents_per_kwh,
                         kind=excluded.kind,expires=excluded.expires,payload=excluded.payload""",
                    (
                        offer_id, payload.get("seller", payload.get("seller_name", offer_id)), payload["route"],
                        window, start, end, qty, price, payload["kind"], payload["expires"], dumps(payload),
                    ),
                )
                self._audit(db, "offer.upserted", "offer", offer_id, payload)
                db.commit()
                return self.get_offer(offer_id)
            except Exception:
                db.rollback()
                raise

    def get_offer(self, offer_id: str) -> dict[str, Any]:
        with self._lock:
            row = self.db.execute("SELECT * FROM offers WHERE id=?", (offer_id,)).fetchone()
            if not row:
                raise NotFoundError(f"报价不存在: {offer_id}")
            return parse_json_fields(row_dict(row), ("payload",))

    def list_offers(self) -> list[dict[str, Any]]:
        with self._lock:
            return [parse_json_fields(row_dict(r), ("payload",)) for r in self.db.execute("SELECT * FROM offers ORDER BY id")]

    def ingest_limit(self, payload: dict[str, Any], *, db=None, commit: bool = True) -> dict[str, Any]:
        own = db is None
        if own:
            with self._lock:
                db = self.db
                db.execute("BEGIN IMMEDIATE")
        try:
            limit_id = payload.get("id") or new_id("RL")
            route = payload["route"]
            revision = int(payload.get("revision", 1))
            reported = payload.get("reported", now_iso())
            raw_windows = payload.get("windows", {})
            if isinstance(raw_windows, list):
                windows = {}
                for item in raw_windows:
                    wid = item.get("id") or item.get("window") or item.get("window_id")
                    value = item.get("limit_kwh", item.get("available_kwh", item.get("kwh", item.get("capacity_kwh"))))
                    if wid is not None and value is not None:
                        windows[wid] = int(value)
            elif isinstance(raw_windows, dict):
                windows = {}
                for wid, value in raw_windows.items():
                    if isinstance(value, dict):
                        value = value.get("limit_kwh", value.get("available_kwh", value.get("kwh", value.get("capacity_kwh", 0))))
                    windows[wid] = int(value or 0)
            else:
                windows = {}
            impacted = payload.get("impacted", []) or []
            fee = int(payload.get("cents_per_kwh", 0))

            current = db.execute(
                "SELECT revision FROM route_limits WHERE route=? ORDER BY revision DESC LIMIT 1", (route,)
            ).fetchone()
            stale = bool(current and revision < current["revision"])
            db.execute(
                """INSERT INTO route_limits(id,route,revision,reported,windows,cents_per_kwh,impacted,payload,stale,applied_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(route,revision) DO UPDATE SET reported=excluded.reported,
                     windows=excluded.windows,cents_per_kwh=excluded.cents_per_kwh,
                     impacted=excluded.impacted,payload=excluded.payload""",
                (limit_id, route, revision, reported, dumps(windows), fee, dumps(impacted), dumps(payload), 1 if stale else 0, now_iso()),
            )

            result_impacted: list[str] = []
            if not stale:
                for leg_id in impacted:
                    leg = db.execute("SELECT * FROM reservation_legs WHERE leg_id=?", (leg_id,)).fetchone()
                    if leg and leg["status"] not in ("released", "declined", "revoked", "expired"):
                        db.execute(
                            "UPDATE reservation_legs SET status='revoked',occupies=0,resolved_at=?,updated_at=? WHERE leg_id=?",
                            (now_iso(), now_iso(), leg_id),
                        )
                        db.execute(
                            "UPDATE commitments SET status='revoked',updated_at=? WHERE leg_id=? AND status!='superseded'",
                            (now_iso(), leg_id),
                        )
                        self._audit(db, "reservation.revoked_by_limit", "reservation", leg_id, {"limit_id": limit_id})
                        result_impacted.append(leg_id)
            self._audit(db, "limit.ingested", "route_limit", limit_id, {"route": route, "revision": revision, "stale": stale, "impacted": result_impacted})
            if own and commit:
                db.commit()
            return {"id": limit_id, "route": route, "revision": revision, "stale": stale, "revoked": result_impacted}
        except Exception:
            if own:
                db.rollback()
            raise

    def list_limits(self, route: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if route:
                rows = self.db.execute("SELECT * FROM route_limits WHERE route=? ORDER BY revision", (route,)).fetchall()
            else:
                rows = self.db.execute("SELECT * FROM route_limits ORDER BY route,revision").fetchall()
            return [parse_json_fields(row_dict(r), ("windows", "impacted", "payload")) for r in rows]

    def _effective_limit(self, db, route: str) -> dict[str, Any] | None:
        row = db.execute(
            "SELECT * FROM route_limits WHERE route=? AND stale=0 ORDER BY revision DESC, reported DESC LIMIT 1",
            (route,),
        ).fetchone()
        if not row:
            return None
        record = row_dict(row)
        record["windows"] = loads(record["windows"], {})
        record["impacted"] = loads(record["impacted"], [])
        return record

    # ------------------------------------------------------------------
    # Availability and plan evaluation
    # ------------------------------------------------------------------
    def _occupied(self, db, *, column: str, value: str, exclude_plan_id: str | None = None) -> int:
        sql = f"SELECT COALESCE(SUM(qty),0) AS qty FROM reservation_legs WHERE {column}=? AND occupies=1"
        params: list[Any] = [value]
        if exclude_plan_id:
            sql += " AND COALESCE(plan_id,'') != ?"
            params.append(exclude_plan_id)
        return int(db.execute(sql, params).fetchone()["qty"])

    def availability(self, window_id: str | None = None, at: str | datetime | None = None) -> dict[str, Any]:
        moment = as_of(at)
        with self._lock:
            db = self.db
            offers = []
            for row in db.execute("SELECT * FROM offers ORDER BY id"):
                offer = row_dict(row)
                if window_id and offer["window_id"] != window_id:
                    continue
                occupied = self._occupied(db, column="offer_id", value=offer["id"])
                expires = as_of(offer["expires"])
                offers.append({
                    "offer_id": offer["id"], "seller": offer["seller"], "route": offer["route"],
                    "window": offer["window_id"], "kwh_total": offer["kwh"], "occupied_kwh": occupied,
                    "available_kwh": max(0, offer["kwh"] - occupied),
                    "expired": expires <= moment,
                    "cents_per_kwh": offer["cents_per_kwh"], "kind": offer["kind"],
                })
            routes = []
            for row in db.execute("SELECT DISTINCT route,window_id FROM offers").fetchall():
                route = row["route"]
                win = row["window_id"]
                if window_id and win != window_id:
                    continue
                limit = self._effective_limit(db, route)
                cap = int((limit or {}).get("windows", {}).get(win, 0) or 0)
                occupied = self._occupied(db, column="route", value=route)
                # The helper above filters only route, not window. Correct it:
                occupied = int(db.execute(
                    "SELECT COALESCE(SUM(qty),0) qty FROM reservation_legs WHERE route=? AND window_id=? AND occupies=1",
                    (route, win),
                ).fetchone()["qty"])
                routes.append({
                    "route": route, "window": win, "limit_kwh": cap, "occupied_kwh": occupied,
                    "available_kwh": max(0, cap - occupied),
                    "limit_id": (limit or {}).get("id"), "revision": (limit or {}).get("revision"),
                    "cents_per_kwh": (limit or {}).get("cents_per_kwh", 0),
                })
            return {"at": iso(moment), "offers": offers, "routes": routes}

    def _normalize_legs(self, db, raw_legs: list[dict[str, Any]], *, moment) -> list[dict[str, Any]]:
        if not raw_legs:
            raise ValidationError("方案必须至少包含一个时段分段")
        normalized = []
        seen_leg_ids: set[str] = set()
        for index, raw in enumerate(raw_legs):
            offer_id = raw.get("offer_id") or raw.get("offer") or raw.get("offerId")
            if not offer_id:
                raise ValidationError(f"第 {index + 1} 段缺少 offer_id")
            row = db.execute("SELECT * FROM offers WHERE id=?", (offer_id,)).fetchone()
            if row is None:
                raise ValidationError(f"送端报价不存在: {offer_id}")
            offer = row_dict(row)
            qty = require_int(raw.get("qty", raw.get("kwh")), f"legs[{index}].qty")
            leg_id = raw.get("leg_id") or raw.get("reservation_id") or raw.get("id") or new_id("LEG")
            if leg_id in seen_leg_ids:
                raise ValidationError(f"方案内 leg_id 重复: {leg_id}")
            seen_leg_ids.add(leg_id)
            window = raw.get("window") or raw.get("window_id") or offer["window_id"]
            route = raw.get("route") or offer["route"]
            if window != offer["window_id"]:
                raise ValidationError(f"分段 {leg_id} 的时段与报价 {offer_id} 不一致")
            if route != offer["route"]:
                raise ValidationError(f"分段 {leg_id} 的通道与报价 {offer_id} 不一致")
            limit = self._effective_limit(db, route)
            fee = int((limit or {}).get("cents_per_kwh", 0) or 0)
            energy = int(offer["cents_per_kwh"])
            unit_total = energy + fee
            expires_at = as_of(offer["expires"])
            basis = {
                "offer_id": offer_id,
                "seller": offer["seller"],
                "offer_cents_per_kwh": energy,
                "offer_expires": offer["expires"],
                "offer_kind": offer["kind"],
                "route": route,
                "limit_id": (limit or {}).get("id"),
                "limit_revision": (limit or {}).get("revision"),
                "route_fee_cents_per_kwh": fee,
                "unit_total_cents": unit_total,
            }
            normalized.append({
                "seq": index,
                "leg_id": leg_id,
                "offer_id": offer_id,
                "route": route,
                "window_id": window,
                "start": raw.get("start") or offer["start"],
                "end": raw.get("end") or offer["end"],
                "qty": qty,
                "energy_cents": energy,
                "route_fee_cents": fee,
                "unit_total_cents": unit_total,
                "line_total_cents": qty * unit_total,
                "expired": expires_at <= moment,
                "price_basis": basis,
                "takeover_leg_id": raw.get("takeover_of") or raw.get("predecessor_leg_id"),
                "takeover_qty": raw.get("takeover_qty") or raw.get("assumed_qty"),
            })
        return normalized

    def _normalize_takeovers(self, db, buyer: dict[str, Any], raw: Any, legs: list[dict[str, Any]]) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        if not raw:
            # Per-leg takeover references are also accepted.
            for leg in legs:
                if leg.get("takeover_leg_id"):
                    raw_item = {"reservation_id": leg["takeover_leg_id"], "qty": leg.get("takeover_qty") or leg["qty"]}
                    items.append(raw_item)
        elif isinstance(raw, list):
            for item in raw:
                if isinstance(item, str):
                    items.append({"reservation_id": item})
                else:
                    items.append(dict(item))
        result = []
        for item in items:
            pred_id = item.get("reservation_id") or item.get("leg_id") or item.get("predecessor_id") or item.get("id")
            if not pred_id:
                raise ValidationError("takeovers 缺少 reservation_id")
            row = db.execute("SELECT * FROM commitments WHERE id=? OR leg_id=?", (pred_id, pred_id)).fetchone()
            if row is None:
                raise NotFoundError(f"被承接的原预约/承诺不存在: {pred_id}")
            pred = row_dict(row)
            if pred["buyer_id"] != buyer["id"]:
                raise ConflictError(f"原预约 {pred_id} 不属于 {buyer['id']}")
            qty = int(item.get("qty") or item.get("kwh") or pred["qty"] or pred["original_qty"])
            require_int(qty, "takeover.qty")
            result.append({"predecessor_id": pred["id"], "leg_id": pred["leg_id"], "qty": qty, "row": pred})
        return result

    def _evaluate(
        self,
        db,
        buyer_row: dict[str, Any],
        raw_legs: list[dict[str, Any]],
        raw_takeovers: Any = None,
        *,
        at: str | datetime | None = None,
        exclude_plan_id: str | None = None,
        check_capacity: bool = True,
    ) -> dict[str, Any]:
        moment = as_of(at)
        buyer = parse_json_fields(dict(buyer_row), ("payload",)) if "payload" in buyer_row else buyer_row
        payload = buyer["payload"] if isinstance(buyer.get("payload"), dict) else loads(buyer.get("payload"), {})
        legs = self._normalize_legs(db, raw_legs, moment=moment)
        takeovers = self._normalize_takeovers(db, buyer, raw_takeovers, legs)

        violations: list[dict[str, Any]] = []
        capacity_conflicts: list[dict[str, Any]] = []

        for leg in legs:
            if leg["expired"]:
                violations.append({"code": "offer_expired", "leg_id": leg["leg_id"], "offer_id": leg["offer_id"]})

        # Capacity checks.  Existing legs of the plan being re-evaluated are
        # excluded because their holds are already represented by raw_legs.
        if check_capacity:
            for leg in legs:
                offer_row = db.execute("SELECT kwh FROM offers WHERE id=?", (leg["offer_id"],)).fetchone()
                offer_used = self._occupied(db, column="offer_id", value=leg["offer_id"], exclude_plan_id=exclude_plan_id)
                if offer_used + leg["qty"] > int(offer_row["kwh"]):
                    capacity_conflicts.append({
                        "type": "offer", "id": leg["offer_id"], "leg_id": leg["leg_id"],
                        "capacity": int(offer_row["kwh"]), "occupied": offer_used,
                        "requested": leg["qty"], "available": max(0, int(offer_row["kwh"]) - offer_used),
                    })
                limit = self._effective_limit(db, leg["route"])
                cap = int((limit or {}).get("windows", {}).get(leg["window_id"], 0) or 0)
                route_used = int(db.execute(
                    "SELECT COALESCE(SUM(qty),0) qty FROM reservation_legs WHERE route=? AND window_id=? AND occupies=1 "
                    + ("AND COALESCE(plan_id,'') != ?" if exclude_plan_id else ""),
                    (leg["route"], leg["window_id"], exclude_plan_id) if exclude_plan_id else (leg["route"], leg["window_id"]),
                ).fetchone()["qty"])
                if route_used + leg["qty"] > cap:
                    capacity_conflicts.append({
                        "type": "route", "id": leg["route"], "window": leg["window_id"], "leg_id": leg["leg_id"],
                        "capacity": cap, "occupied": route_used, "requested": leg["qty"],
                        "available": max(0, cap - route_used), "limit_revision": (limit or {}).get("revision"),
                    })

        # Start from currently active commitments, then remove takeover qty.
        window_qty: dict[str, int] = {w["id"]: 0 for w in payload.get("windows", [])}
        window_green: dict[str, int] = {w["id"]: 0 for w in payload.get("windows", [])}
        active_rows = db.execute(
            "SELECT * FROM commitments WHERE buyer_id=? AND status='active'", (buyer["id"],)
        ).fetchall()
        active = {r["id"]: row_dict(r) for r in active_rows}
        for commit in active.values():
            window_qty[commit["window_id"]] = window_qty.get(commit["window_id"], 0) + int(commit["qty"])
            window_green[commit["window_id"]] = window_green.get(commit["window_id"], 0) + int(commit["green_qty"])

        remaining: dict[str, dict[str, Any]] = {tid: dict(t["row"]) for tid, t in ((x["predecessor_id"], x) for x in takeovers)}
        for takeover in takeovers:
            pred = takeover["row"]
            qty = min(takeover["qty"], int(pred["qty"])) if pred["status"] == "active" else 0
            if qty:
                window_qty[pred["window_id"]] = max(0, window_qty.get(pred["window_id"], 0) - qty)
                green_remove = qty if int(pred["green_qty"]) >= int(pred["qty"]) and pred["qty"] else int(int(pred["green_qty"]) * qty / max(1, int(pred["qty"])))
                window_green[pred["window_id"]] = max(0, window_green.get(pred["window_id"], 0) - green_remove)

        for leg in legs:
            window_qty[leg["window_id"]] = window_qty.get(leg["window_id"], 0) + leg["qty"]
            if leg["price_basis"]["offer_kind"] == "green":
                window_green[leg["window_id"]] = window_green.get(leg["window_id"], 0) + leg["qty"]

        window_reports = []
        for window in payload.get("windows", []):
            wid = window["id"]
            qty = window_qty.get(wid, 0)
            green = window_green.get(wid, 0)
            item = {
                "window": wid, "qty": qty, "green_kwh": green,
                "min_kwh": window.get("min", 0), "max_kwh": window.get("max"),
                "min_ok": qty >= int(window.get("min", 0)),
                "max_ok": window.get("max") is None or qty <= int(window["max"]),
            }
            window_reports.append(item)
            if not item["min_ok"]:
                violations.append({"code": "window_min", "window": wid, "required": window.get("min"), "actual": qty, "gap": int(window["min"]) - qty})
            if not item["max_ok"]:
                violations.append({"code": "window_max", "window": wid, "maximum": window.get("max"), "actual": qty})

        group_reports = []
        for index, group in enumerate(payload.get("groups", [])):
            ids = group.get("windows", [])
            total = sum(window_qty.get(wid, 0) for wid in ids)
            green = sum(window_green.get(wid, 0) for wid in ids)
            item = {"group": index, "windows": ids, "qty": total, "green_kwh": green, "min_total": group.get("min_total", 0), "ok": total >= int(group.get("min_total", 0))}
            group_reports.append(item)
            if not item["ok"]:
                violations.append({"code": "group_min_total", "group": index, "windows": ids, "required": group.get("min_total"), "actual": total, "gap": int(group["min_total"]) - total})

        total_qty = sum(window_qty.values())
        total_green = sum(window_green.values())
        required_permyriad = int(payload.get("green_permyriad", 0))
        green_ok = total_green * 10000 >= required_permyriad * total_qty if total_qty else required_permyriad == 0
        if not green_ok:
            violations.append({"code": "green_ratio", "required_permyriad": required_permyriad, "actual_green_kwh": total_green, "total_kwh": total_qty})

        old_cost_untouched = sum(int(c["qty"]) * int(c["unit_total_cents"]) for c in active.values())
        # Remove taken active qty at its historical unit price.
        for takeover in takeovers:
            pred = takeover["row"]
            if pred["status"] == "active":
                old_cost_untouched -= min(takeover["qty"], int(pred["qty"])) * int(pred["unit_total_cents"])
        new_cost = sum(leg["line_total_cents"] for leg in legs)
        # Correct old cost after removals and add new cost.
        price_total = max(0, old_cost_untouched) + new_cost
        budget = payload.get("budget_cents")
        budget_ok = budget is None or price_total <= int(budget)
        if not budget_ok:
            violations.append({"code": "budget", "budget_cents": budget, "actual_cents": price_total, "excess_cents": price_total - int(budget)})

        # Authorization / price-delta analysis. Match new kWh to taken old
        # lots in order.  This values "same confirmed quantity" replacements.
        old_lots: list[dict[str, Any]] = []
        for takeover in takeovers:
            pred = takeover["row"]
            basis = loads(pred["price_basis"], {})
            old_unit = int(pred["unit_total_cents"])
            old_energy = int(basis.get("offer_cents_per_kwh", old_unit))
            old_lots.append({
                "predecessor_id": pred["id"], "window": pred["window_id"], "unit": old_unit,
                "energy_unit": old_energy, "fee_unit": old_unit - old_energy,
                "remaining": takeover["qty"], "kind": basis.get("offer_kind"),
            })
        delta = 0
        energy_delta = 0
        fee_delta = 0
        matched_qty = 0
        scope_violations: list[dict[str, Any]] = []
        group_sets = [set(g.get("windows", [])) for g in payload.get("groups", [])]
        for leg in legs:
            need = leg["qty"]
            while need > 0:
                available_lots = [lot for lot in old_lots if lot["remaining"] > 0]
                if not available_lots:
                    break
                same_window = [lot for lot in available_lots if lot["window"] == leg["window_id"]]
                allowed_cross = [
                    lot for lot in available_lots
                    if lot["window"] != leg["window_id"]
                    and any(lot["window"] in gs and leg["window_id"] in gs for gs in group_sets)
                ]
                if same_window:
                    lot = same_window[0]
                elif allowed_cross:
                    lot = allowed_cross[0]
                else:
                    lot = available_lots[0]
                used = min(need, lot["remaining"])
                delta += used * (leg["unit_total_cents"] - lot["unit"])
                energy_delta += used * (leg["energy_cents"] - lot["energy_unit"])
                fee_delta += used * (leg["route_fee_cents"] - lot["fee_unit"])
                matched_qty += used
                if leg["window_id"] != lot["window"] and lot not in allowed_cross:
                    scope_violations.append({"code": "window_not_in_allowed_group", "from": lot["window"], "to": leg["window_id"], "leg_id": leg["leg_id"]})
                lot["remaining"] -= used
                need -= used
        unmatched_new_qty = sum(leg["qty"] for leg in legs) - matched_qty
        max_change = payload.get("max_change_cents")
        change_basis = payload.get("max_change_basis", "all_in")
        compared_delta = energy_delta if change_basis == "energy" else delta
        within_change = max_change is not None and compared_delta <= int(max_change) and not scope_violations and unmatched_new_qty == 0
        authorization = "existing" if within_change else "customer_confirmation_required"
        auth_reasons = []
        if max_change is None:
            auth_reasons.append("no_max_change_authorization")
        elif compared_delta > int(max_change):
            auth_reasons.append("price_delta_exceeds_max_change")
        if scope_violations:
            auth_reasons.append("window_substitution_not_allowed")
        if unmatched_new_qty:
            auth_reasons.append("new_quantity_without_predecessor")

        facts = {
            "buyer_id": buyer["id"],
            "purchase_id": buyer.get("purchase_id"),
            "constraints": payload,
            "legs": [{k: v for k, v in leg.items() if k != "expired"} for leg in legs],
            "takeovers": [{"predecessor_id": t["predecessor_id"], "qty": t["qty"]} for t in takeovers],
        }
        token = basis_token(facts)
        return {
            "valid": not violations and not capacity_conflicts,
            "hard_valid": not violations,
            "capacity_available": not capacity_conflicts,
            "basis_token": token,
            "violations": violations,
            "capacity_conflicts": capacity_conflicts,
            "windows": window_reports,
            "groups": group_reports,
            "total_kwh": total_qty,
            "green_kwh": total_green,
            "green_permyriad_actual": int(total_green * 10000 / total_qty) if total_qty else 0,
            "price_total_cents": price_total,
            "budget_cents": budget,
            "budget_ok": budget_ok,
            "change": {
                "delta_cents": delta,
                "all_in_delta_cents": delta,
                "energy_delta_cents": energy_delta,
                "route_fee_delta_cents": fee_delta,
                "matched_qty": matched_qty,
                "unmatched_new_qty": unmatched_new_qty,
                "max_change_cents": max_change,
                "compared_delta_cents": compared_delta,
                "change_basis": change_basis,
                "within_authorization": within_change,
                "authorization": authorization,
                "reasons": auth_reasons,
                "scope_violations": scope_violations,
            },
            "legs": legs,
            "takeovers": [{k: v for k, v in t.items() if k != "row"} for t in takeovers],
        }

    # ------------------------------------------------------------------
    # Plans and rebooking orders
    # ------------------------------------------------------------------
    @staticmethod
    def _normalize_plan_payload(payload: dict[str, Any]) -> dict[str, Any]:
        nested = payload.get("new_plan") or payload.get("replacement_plan") or payload.get("plan")
        if isinstance(nested, dict):
            for key, value in nested.items():
                payload.setdefault(key, value)
        if "legs" not in payload:
            for alias in ("new_legs", "replacement_legs", "items", "segments"):
                if alias in payload:
                    payload["legs"] = payload[alias]
                    break
        if payload.get("legs") is None:
            payload["legs"] = []
        if not payload.get("takeovers"):
            for alias in ("replaces", "assumes", "take_over", "takeover", "assumptions"):
                if alias in payload:
                    payload["takeovers"] = payload[alias]
                    break
        if not payload.get("takeovers"):
            originals = payload.get("original_reservation_ids") or payload.get("predecessor_ids")
            original_id = payload.get("original_reservation_id") or payload.get("predecessor_id") or payload.get("replaces_reservation")
            if originals:
                payload["takeovers"] = originals
            elif original_id:
                item: dict[str, Any] = {"reservation_id": original_id}
                if payload.get("taken_kwh") is not None:
                    item["qty"] = payload["taken_kwh"]
                payload["takeovers"] = [item]
        for target, aliases in {
            "channel_request_id": ("request_key", "client_request_id", "remote_request_id", "reserve_request_id", "channel_key"),
            "release_request_id": ("release_key", "cleanup_request_id", "release_channel_request_id"),
            "expires_at": ("valid_until", "expiry", "expires"),
            "remote_path": ("channel_path", "reserve_path", "request_path"),
            "release_remote_path": ("release_path", "cleanup_path"),
        }.items():
            if not payload.get(target):
                for alias in aliases:
                    if payload.get(alias):
                        payload[target] = payload[alias]
                        break
        if not payload.get("id") and payload.get("order_id"):
            payload["id"] = payload["order_id"]
        reserve_info = payload.get("reserve") or payload.get("reservation_request")
        if isinstance(reserve_info, dict):
            payload.setdefault("channel_request_id", reserve_info.get("request_id") or reserve_info.get("id"))
            payload.setdefault("remote_path", reserve_info.get("path") or reserve_info.get("remote_path"))
        release_info = payload.get("release") or payload.get("release_request")
        if isinstance(release_info, dict):
            payload.setdefault("release_request_id", release_info.get("request_id") or release_info.get("id"))
            payload.setdefault("release_remote_path", release_info.get("path") or release_info.get("remote_path"))
        return payload

    def create_plan(self, payload: dict[str, Any]) -> dict[str, Any]:
        payload = self._normalize_plan_payload(dict(payload))
        with self._lock:
            idem = payload.get("idempotency_key")
            if idem:
                existing = self.db.execute("SELECT id FROM plans WHERE idempotency_key=?", (idem,)).fetchone()
                if existing:
                    return self.get_plan(existing["id"])
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            try:
                identifier = payload.get("buyer_id") or payload.get("buyer") or payload.get("purchase_id") or payload.get("purchase")
                if not identifier:
                    raise ValidationError("缺少 buyer_id 或 purchase_id")
                buyer = self._buyer(db, identifier)
                at = payload.get("at") or payload.get("as_of")
                raw_legs = payload.get("legs") or []
                raw_takeovers = payload.get("takeovers") or payload.get("replaces") or payload.get("assumes")
                evaluation = self._evaluate(db, buyer, raw_legs, raw_takeovers, at=at)
                if not evaluation["hard_valid"]:
                    raise ValidationError("方案不满足购电约束", {"evaluation": evaluation})
                if payload.get("check_capacity", True) and not evaluation["capacity_available"]:
                    raise ConflictError("电量或通道可用量不足", {"evaluation": evaluation})

                plan_id = payload.get("id") or payload.get("plan_id") or (payload.get("rebook_id") and f"PLAN-{payload['rebook_id']}") or new_id("PLAN")
                kind = "rebook" if raw_takeovers is not None or payload.get("kind") == "rebook" or payload.get("rebook_id") else payload.get("kind", "plan")
                # Explicit holds lock seller/route capacity while the customer
                # reviews.  Draft proposals can coexist; confirmation performs
                # the authoritative atomic capacity check.
                want_hold = payload.get("hold", payload.get("reserve", False))
                hold = bool(want_hold) and payload.get("status") != "draft"
                expires_at = payload.get("expires_at") or payload.get("valid_until")
                if payload.get("ttl_seconds") is not None and at is not None:
                    expires_at = iso(as_of(at) + timedelta(seconds=int(payload["ttl_seconds"])))
                if not expires_at:
                    # A proposal has its own validity; default to earliest offer expiry.
                    expires_at = min(leg["price_basis"]["offer_expires"] for leg in evaluation["legs"])
                evaluation["remote_path"] = payload.get("remote_path") or evaluation.get("remote_path")
                evaluation["release_remote_path"] = payload.get("release_remote_path")
                now = now_iso()
                db.execute(
                    """INSERT INTO plans(id,buyer_id,purchase_id,kind,status,hold,expires_at,basis_token,evaluation,
                           idempotency_key,created_by,row_version,created_at,updated_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,1,?,?)""",
                    (
                        plan_id, buyer["id"], buyer["purchase_id"], kind,
                        "draft" if payload.get("status") == "draft" else ("held" if hold else "proposed"), 1 if hold else 0, expires_at,
                        evaluation["basis_token"], dumps(evaluation), idem,
                        payload.get("actor") or payload.get("created_by"), now, now,
                    ),
                )
                for leg in evaluation["legs"]:
                    db.execute(
                        """INSERT INTO plan_legs(plan_id,seq,leg_id,offer_id,route,window_id,start,end,qty,
                               energy_cents,route_fee_cents,unit_total_cents,line_total_cents,price_basis,
                               takeover_leg_id,takeover_qty)
                           VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            plan_id, leg["seq"], leg["leg_id"], leg["offer_id"], leg["route"], leg["window_id"],
                            leg["start"], leg["end"], leg["qty"], leg["energy_cents"], leg["route_fee_cents"],
                            leg["unit_total_cents"], leg["line_total_cents"], dumps(leg["price_basis"]),
                            leg.get("takeover_leg_id"), leg.get("takeover_qty"),
                        ),
                    )
                    db.execute(
                        """INSERT INTO reservation_legs(leg_id,buyer_id,purchase_id,plan_id,offer_id,route,window_id,start,end,qty,
                               status,occupies,predecessor_leg_id,takeover_qty,price_basis,created_at,updated_at)
                           VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            leg["leg_id"], buyer["id"], buyer["purchase_id"], plan_id, leg["offer_id"], leg["route"],
                            leg["window_id"], leg["start"], leg["end"], leg["qty"],
                            "hold" if hold else "draft", 1 if hold else 0,
                            leg.get("takeover_leg_id"), leg.get("takeover_qty"), dumps(leg["price_basis"]), now, now,
                        ),
                    )

                if kind == "rebook":
                    rebook_id = payload.get("rebook_id") or payload.get("id") if payload.get("rebook_id") or raw_takeovers else f"RB-{plan_id}"
                    if payload.get("rebook_id"):
                        rebook_id = payload["rebook_id"]
                    elif payload.get("id") and raw_takeovers:
                        rebook_id = payload["id"] if str(payload["id"]).startswith("RB") else f"RB-{payload['id']}"
                    else:
                        rebook_id = f"RB-{plan_id}"
                    reserve_request_id = payload.get("channel_request_id") or payload.get("request_id") or payload.get("reserve_request_id")
                    release_request_id = payload.get("release_request_id")
                    db.execute(
                        """INSERT INTO rebooks(id,buyer_id,purchase_id,plan_id,reserve_request_id,release_request_id,
                               status,authorization,delta_cents,basis_token,row_version,created_at,updated_at)
                           VALUES(?,?,?,?,?,?,?,?,?,?,1,?,?)""",
                        (
                            rebook_id, buyer["id"], buyer["purchase_id"], plan_id, reserve_request_id, release_request_id,
                            "awaiting_confirmation", evaluation["change"]["authorization"],
                            evaluation["change"]["delta_cents"], evaluation["basis_token"], now, now,
                        ),
                    )
                    for takeover in evaluation["takeovers"]:
                        db.execute(
                            "INSERT OR REPLACE INTO takeovers(rebook_id,predecessor_leg_id,qty) VALUES(?,?,?)",
                            (rebook_id, takeover["predecessor_id"], takeover["qty"]),
                        )
                        db.execute("UPDATE reservation_legs SET rebook_id=? WHERE plan_id=?", (rebook_id, plan_id))
                    self._audit(db, "rebook.prepared", "rebook", rebook_id, {"plan_id": plan_id, "evaluation": evaluation})
                self._audit(db, "plan.created", "plan", plan_id, {"buyer": buyer["id"], "basis": evaluation["basis_token"]}, payload.get("actor"))
                db.commit()
            except Exception:
                db.rollback()
                raise
        if self.auto_dispatch and payload.get("confirm"):
            self.confirm_plan(plan_id, payload)
        return self.get_plan(plan_id)

    def _plan_payload_for_eval(self, db, plan_id: str) -> tuple[dict[str, Any], list[dict[str, Any]], Any]:
        plan = self._get_row(db, "plans", "id", plan_id)
        buyer = self._buyer(db, plan["buyer_id"])
        leg_rows = db.execute("SELECT * FROM plan_legs WHERE plan_id=? ORDER BY seq", (plan_id,)).fetchall()
        legs = []
        for row in leg_rows:
            leg = row_dict(row)
            legs.append({
                "leg_id": leg["leg_id"], "offer_id": leg["offer_id"], "route": leg["route"],
                "window": leg["window_id"], "qty": leg["qty"],
                "takeover_of": leg["takeover_leg_id"], "takeover_qty": leg["takeover_qty"],
            })
        takeovers = None
        if plan["kind"] == "rebook":
            rows = db.execute("SELECT predecessor_leg_id,qty FROM takeovers WHERE rebook_id=(SELECT id FROM rebooks WHERE plan_id=?)", (plan_id,)).fetchall()
            takeovers = [{"reservation_id": r["predecessor_leg_id"], "qty": r["qty"]} for r in rows]
        return buyer, legs, takeovers

    def evaluate_plan(self, plan_id: str, at: str | datetime | None = None) -> dict[str, Any]:
        with self._lock:
            plan = self._get_row(self.db, "plans", "id", plan_id)
            buyer, legs, takeovers = self._plan_payload_for_eval(self.db, plan_id)
            evaluation = self._evaluate(self.db, buyer, legs, takeovers, at=at, exclude_plan_id=plan_id)
            return evaluation

    def refresh_plan(self, plan_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = payload or {}
        with self._lock:
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            try:
                plan = self._get_row(db, "plans", "id", plan_id)
                if plan["status"] not in ("draft", "proposed", "held"):
                    raise ConflictError(f"方案状态 {plan['status']} 不能刷新报价/通道事实")
                at = payload.get("at") or payload.get("as_of")
                buyer, legs, takeovers = self._plan_payload_for_eval(db, plan_id)
                evaluation = self._evaluate(db, buyer, legs, takeovers, at=at, exclude_plan_id=plan_id)
                if not evaluation["hard_valid"]:
                    raise ValidationError("刷新后方案不再满足约束", {"evaluation": evaluation})
                if not evaluation["capacity_available"]:
                    raise ConflictError("刷新后容量不足", {"evaluation": evaluation})
                for leg in evaluation["legs"]:
                    db.execute(
                        """UPDATE plan_legs SET energy_cents=?,route_fee_cents=?,unit_total_cents=?,line_total_cents=?,price_basis=?
                           WHERE plan_id=? AND leg_id=?""",
                        (leg["energy_cents"], leg["route_fee_cents"], leg["unit_total_cents"], leg["line_total_cents"], dumps(leg["price_basis"]), plan_id, leg["leg_id"]),
                    )
                    db.execute(
                        "UPDATE reservation_legs SET price_basis=?,updated_at=? WHERE leg_id=?",
                        (dumps(leg["price_basis"]), now_iso(), leg["leg_id"]),
                    )
                db.execute(
                    "UPDATE plans SET basis_token=?,evaluation=?,row_version=row_version+1,updated_at=? WHERE id=?",
                    (evaluation["basis_token"], dumps(evaluation), now_iso(), plan_id),
                )
                if plan["kind"] == "rebook":
                    db.execute(
                        "UPDATE rebooks SET basis_token=?,authorization=?,delta_cents=?,row_version=row_version+1,updated_at=? WHERE plan_id=?",
                        (evaluation["basis_token"], evaluation["change"]["authorization"], evaluation["change"]["delta_cents"], now_iso(), plan_id),
                    )
                self._audit(db, "plan.refreshed", "plan", plan_id, {"basis": evaluation["basis_token"]})
                db.commit()
                return self.get_plan(plan_id)
            except Exception:
                db.rollback()
                raise

    def hold_plan(self, plan_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = payload or {}
        with self._lock:
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            try:
                plan = self._get_row(db, "plans", "id", plan_id)
                if plan["status"] not in ("draft", "proposed", "held"):
                    raise ConflictError(f"方案状态 {plan['status']} 不能再加本地预留")
                at = payload.get("at") or payload.get("as_of")
                buyer, legs, takeovers = self._plan_payload_for_eval(db, plan_id)
                evaluation = self._evaluate(db, buyer, legs, takeovers, at=at, exclude_plan_id=plan_id)
                if not evaluation["hard_valid"]:
                    raise ValidationError("方案不满足购电约束", {"evaluation": evaluation})
                if not evaluation["capacity_available"]:
                    raise ConflictError("电量或通道可用量不足，无法留住方案", {"evaluation": evaluation})
                db.execute(
                    "UPDATE reservation_legs SET status='hold',occupies=1,updated_at=? WHERE plan_id=? AND status='draft'",
                    (now_iso(), plan_id),
                )
                db.execute(
                    "UPDATE plans SET hold=1,status='held',row_version=row_version+1,updated_at=? WHERE id=?",
                    (now_iso(), plan_id),
                )
                self._audit(db, "plan.held", "plan", plan_id, {}, payload.get("actor"))
                db.commit()
            except Exception:
                db.rollback()
                raise
        return self.get_plan(plan_id)

    def confirm_plan(self, plan_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = payload or {}
        with self._lock:
            idem = payload.get("idempotency_key")
            if idem:
                row = self.db.execute("SELECT plan_id FROM confirmations WHERE idempotency_key=?", (idem,)).fetchone()
                if row:
                    result = self.get_plan(row["plan_id"])
                    result["idempotent_replay"] = True
                    return result
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            request_id_to_dispatch = None
            try:
                plan = self._get_row(db, "plans", "id", plan_id)
                if plan["status"] in (
                    "committed", "channel_accepted", "confirmed", "submitting",
                    "channel_pending", "channel_unknown",
                ) and not payload.get("force"):
                    db.commit()
                    result = self.get_plan(plan_id)
                    result["idempotent_replay"] = True
                    return result
                if plan["status"] in ("expired", "cancelled", "channel_declined"):
                    raise ConflictError(f"方案状态为 {plan['status']}，不能确认产生可交割承诺")
                at = payload.get("at") or payload.get("as_of")
                moment = as_of(at)
                if plan["expires_at"] and as_of(plan["expires_at"]) <= moment:
                    self._expire_plan(db, plan_id)
                    db.commit()
                    raise ConflictError("方案已过期，确认不能产生可交割承诺", {"plan_id": plan_id})

                buyer, raw_legs, takeovers = self._plan_payload_for_eval(db, plan_id)
                current = self._evaluate(db, buyer, raw_legs, takeovers, at=at, exclude_plan_id=plan_id)
                client_basis = payload.get("basis_token") or payload.get("If-Match") or payload.get("if_match")
                if client_basis and client_basis != current["basis_token"]:
                    raise ConflictError("审批基于过时的报价或通道事实，请重新查看影响", {"code": "stale_basis", "current": current})
                if (
                    plan["basis_token"] != current["basis_token"]
                    and client_basis != current["basis_token"]
                    and not payload.get("accept_current_facts")
                ):
                    raise ConflictError("报价或通道事实已变化，请刷新并重新确认", {"code": "facts_changed", "current": current, "stored_basis_token": plan["basis_token"]})
                if not current["hard_valid"]:
                    raise ValidationError("当前事实下方案不满足购电约束", {"evaluation": current})
                if not current["capacity_available"]:
                    raise ConflictError("当前电量或通道容量已被其他申请占用", {"evaluation": current})

                if plan["kind"] == "rebook" and current["change"]["authorization"] == "customer_confirmation_required":
                    customer_key = payload.get("customer_id") or payload.get("confirmed_by") or payload.get("actor")
                    explicit = bool(payload.get("customer_reconfirmation") or payload.get("reconfirm") or payload.get("confirm_new_terms"))
                    role = str(payload.get("actor_role") or payload.get("role") or "").lower()
                    customer_matches = customer_key in (buyer["id"], buyer["purchase_id"], buyer["payload"].get("company"))
                    if not (explicit or customer_matches or role == "customer"):
                        raise ConflictError(
                            "该改约超出既有差价/替换授权，必须由客户重新确认",
                            {"code": "customer_reconfirmation_required", "change": current["change"]},
                        )

                # A fresh current token or explicit acceptance persists refreshed facts.
                if plan["basis_token"] != current["basis_token"] and (payload.get("accept_current_facts") or client_basis == current["basis_token"]):
                    for leg in current["legs"]:
                        db.execute(
                            """UPDATE plan_legs SET energy_cents=?,route_fee_cents=?,unit_total_cents=?,line_total_cents=?,price_basis=?
                               WHERE plan_id=? AND leg_id=?""",
                            (leg["energy_cents"], leg["route_fee_cents"], leg["unit_total_cents"], leg["line_total_cents"], dumps(leg["price_basis"]), plan_id, leg["leg_id"]),
                        )
                        db.execute("UPDATE reservation_legs SET price_basis=? WHERE leg_id=?", (dumps(leg["price_basis"]), leg["leg_id"]))
                    db.execute("UPDATE plans SET basis_token=?,evaluation=? WHERE id=?", (current["basis_token"], dumps(current), plan_id))

                confirmation_id = payload.get("confirmation_id") or new_id("CONF")
                authorization = "customer_confirmed"
                if plan["kind"] == "rebook" and current["change"]["within_authorization"] and not payload.get("force_reconfirmation"):
                    authorization = "existing_authorization"
                customer_key = payload.get("customer_id") or payload.get("confirmed_by") or payload.get("actor")
                db.execute(
                    """INSERT INTO confirmations(id,plan_id,buyer_id,customer_key,basis_token,authorization,delta_cents,payload,idempotency_key,created_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    (confirmation_id, plan_id, buyer["id"], customer_key, current["basis_token"], authorization,
                     current["change"]["delta_cents"], dumps(payload), idem, now_iso()),
                )
                request_id = payload.get("channel_request_id") or payload.get("request_id") or payload.get("reserve_request_id")
                rebook = db.execute("SELECT * FROM rebooks WHERE plan_id=?", (plan_id,)).fetchone()
                if not request_id and rebook:
                    request_id = rebook["reserve_request_id"]
                if not request_id:
                    request_id = plan_id
                plan_evaluation = loads(plan["evaluation"], {})
                remote_path = payload.get("remote_path") or plan_evaluation.get("remote_path") or f"/reservations/{request_id}"
                body = {
                    "action": "reserve",
                    "legs": [
                        {"leg_id": leg["leg_id"], "route": leg["route"], "window": leg["window_id"], "kwh": leg["qty"]}
                        for leg in current["legs"]
                    ],
                }
                db.execute(
                    """INSERT INTO channel_requests(id,remote_path,action,body,status,created_at,updated_at)
                       VALUES(?,?,?,?,'ready',?,?)
                       ON CONFLICT(remote_path) DO UPDATE SET body=excluded.body,status='ready',updated_at=excluded.updated_at""",
                    (request_id, remote_path, "reserve", dumps(body), now_iso(), now_iso()),
                )
                for leg in current["legs"]:
                    db.execute(
                        "UPDATE reservation_legs SET status='submitting',occupies=1,request_id=?,updated_at=? WHERE leg_id=?",
                        (request_id, now_iso(), leg["leg_id"]),
                    )
                db.execute(
                    """UPDATE plans SET status='confirmed',confirmed_by=?,confirmation_id=?,confirmed_at=?,
                       row_version=row_version+1,updated_at=? WHERE id=?""",
                    (customer_key, confirmation_id, now_iso(), now_iso(), plan_id),
                )
                if rebook:
                    db.execute(
                        """UPDATE rebooks SET status='submitting',authorization=?,reserve_request_id=?,
                           basis_token=?,row_version=row_version+1,updated_at=? WHERE id=?""",
                        (authorization, request_id, current["basis_token"], now_iso(), rebook["id"]),
                    )
                self._audit(db, "plan.confirmed", "plan", plan_id, {"confirmation": confirmation_id, "request": request_id}, customer_key)
                request_id_to_dispatch = request_id
                db.commit()
            except Exception:
                db.rollback()
                raise

        if self.auto_dispatch and request_id_to_dispatch:
            try:
                self.dispatch_request(request_id_to_dispatch)
            except Exception as exc:  # transport failures are persisted as unknown
                if isinstance(exc, ServiceError):
                    raise
        return self.get_plan(plan_id)

    def _expire_plan(self, db, plan_id: str) -> None:
        db.execute(
            "UPDATE reservation_legs SET status='expired',occupies=0,updated_at=? WHERE plan_id=? AND status IN ('hold','draft','submitting','ready')",
            (now_iso(), plan_id),
        )
        db.execute("UPDATE plans SET status='expired',updated_at=? WHERE id=? AND status NOT IN ('committed','cancelled')", (now_iso(), plan_id))
        self._audit(db, "plan.expired", "plan", plan_id, {})

    def release_local_hold(self, leg_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = payload or {}
        with self._lock:
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            try:
                leg = db.execute("SELECT * FROM reservation_legs WHERE leg_id=?", (leg_id,)).fetchone()
                if not leg:
                    raise NotFoundError(f"预留分段不存在: {leg_id}")
                if leg["request_id"] and leg["status"] not in ("hold", "draft", "expired"):
                    raise ConflictError("已提交通道的预约必须按回执释放，不能仅删本地预留", {"status": leg["status"]})
                db.execute("UPDATE reservation_legs SET status='released',occupies=0,updated_at=? WHERE leg_id=?", (now_iso(), leg_id))
                self._audit(db, "hold.released_local", "reservation", leg_id, payload)
                db.commit()
                return self.get_reservation(leg_id)
            except Exception:
                db.rollback()
                raise

    def cancel_plan(self, plan_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = payload or {}
        with self._lock:
            rebook = self.db.execute("SELECT id FROM rebooks WHERE plan_id=?", (plan_id,)).fetchone()
            if rebook:
                return self.cancel_rebook(rebook["id"], payload)

            db = self.db
            db.execute("BEGIN IMMEDIATE")
            request_id = None
            try:
                plan = self._get_row(db, "plans", "id", plan_id)
                if payload.get("version") is not None and int(payload["version"]) != int(plan["row_version"]):
                    raise ConflictError("方案已被其他经办人更新，请重新查看影响", {"code": "version_conflict"})
                client_basis = payload.get("basis_token") or payload.get("approval_token")
                buyer, raw_legs, takeovers = self._plan_payload_for_eval(db, plan_id)
                current = self._evaluate(db, buyer, raw_legs, takeovers, exclude_plan_id=plan_id)
                if client_basis and client_basis != current["basis_token"]:
                    raise ConflictError("撤单依据基于过时事实，请重新查看影响", {"code": "stale_basis", "current": current})
                if (
                    plan["basis_token"] != current["basis_token"]
                    and client_basis != current["basis_token"]
                    and not payload.get("accept_current_facts")
                ):
                    raise ConflictError("方案审批基于过时事实，请重新查看影响", {"code": "stale_approval", "current": current})

                releasable = [r["leg_id"] for r in db.execute(
                    "SELECT leg_id FROM reservation_legs WHERE plan_id=? AND status IN ('accepted','release_declined') AND occupies=1",
                    (plan_id,),
                ).fetchall()]
                if payload.get("release_uncertain"):
                    releasable += [r["leg_id"] for r in db.execute(
                        "SELECT leg_id FROM reservation_legs WHERE plan_id=? AND status IN ('pending','unknown') AND occupies=1",
                        (plan_id,),
                    ).fetchall()]
                if releasable:
                    request_id = payload.get("release_request_id") or f"release-{plan_id}"
                    remote_path = payload.get("remote_path") or f"/reservations/{request_id}"
                    self._create_release_request(db, request_id, releasable, {"remote_path": remote_path})
                    db.execute("UPDATE plans SET status='cleanup_in_flight',row_version=row_version+1,updated_at=? WHERE id=?", (now_iso(), plan_id))
                else:
                    uncertain = db.execute(
                        "SELECT COUNT(*) c FROM reservation_legs WHERE plan_id=? AND status IN ('pending','unknown','release_pending','release_unknown') AND occupies=1",
                        (plan_id,),
                    ).fetchone()["c"]
                    if uncertain:
                        db.execute("UPDATE plans SET status='cancel_waiting_for_remote',updated_at=? WHERE id=?", (now_iso(), plan_id))
                    else:
                        db.execute(
                            "UPDATE reservation_legs SET status='released',occupies=0,updated_at=? WHERE plan_id=? AND status IN ('hold','draft','submitting','ready','expired')",
                            (now_iso(), plan_id),
                        )
                        db.execute("UPDATE plans SET status='cancelled',row_version=row_version+1,updated_at=? WHERE id=?", (now_iso(), plan_id))
                self._audit(db, "plan.cancel_requested", "plan", plan_id, {"release": releasable}, payload.get("actor"))
                db.commit()
            except Exception:
                db.rollback()
                raise
        if request_id and self.auto_dispatch:
            self.dispatch_request(request_id)
        return self.get_plan(plan_id)

    # ------------------------------------------------------------------
    # Channel HTTP and receipt handling
    # ------------------------------------------------------------------
    def dispatch_request(self, request_id: str, at: str | datetime | None = None) -> dict[str, Any]:
        with self._lock:
            row = self.db.execute("SELECT * FROM channel_requests WHERE id=? OR remote_path=?", (request_id, request_id)).fetchone()
            if not row:
                raise NotFoundError(f"通道请求不存在: {request_id}")
            req = row_dict(row)
            if not self.transport.base_url:
                return req
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute(
                "UPDATE channel_requests SET status='sending',attempts=attempts+1,updated_at=? WHERE id=?",
                (now_iso(), req["id"]),
            )
            self.db.commit()
            body = loads(req["body"], {})
            status, receipt, error = self.transport.post(req["remote_path"], body)
            with self._lock:
                self.db.execute("BEGIN IMMEDIATE")
                try:
                    if status == 200 and receipt is not None:
                        self._apply_receipt(self.db, req["id"], status, receipt, None, at=at)
                    elif status == 409:
                        self.db.execute(
                            "UPDATE channel_requests SET status='conflict',http_status=?,response=?,error=?,updated_at=? WHERE id=?",
                            (status, dumps(receipt) if receipt is not None else None, error or "request_conflict", now_iso(), req["id"]),
                        )
                    elif status is not None:
                        self.db.execute(
                            "UPDATE channel_requests SET status='error',http_status=?,response=?,error=?,updated_at=? WHERE id=?",
                            (status, dumps(receipt) if receipt is not None else None, error, now_iso(), req["id"]),
                        )
                    else:
                        self.db.execute(
                            "UPDATE channel_requests SET status='unknown',error=?,updated_at=? WHERE id=?",
                            (error or "unknown transport result", now_iso(), req["id"]),
                        )
                        leg_status = "release_unknown" if req["action"] == "release" else "unknown"
                        self.db.execute(
                            "UPDATE reservation_legs SET status=?,occupies=1,updated_at=? WHERE request_id=? AND status NOT IN ('accepted','released','declined','revoked')",
                            (leg_status, now_iso(), req["id"]),
                        )
                        if req["action"] == "reserve":
                            self._sync_plan_after_receipt(self.db, req["id"], "unknown", at=at)
                    self.db.commit()
                except Exception:
                    self.db.rollback()
                    raise
            # A fully accepted rebook can atomically create an old-reservation
            # release.  Dispatch that local outbox row immediately too.
            child_ids = [
                r["id"] for r in self.db.execute(
                    "SELECT id FROM channel_requests WHERE status='ready' AND action='release' AND id!=?",
                    (req["id"],),
                ).fetchall()
            ]
            for child_id in child_ids:
                self.dispatch_request(child_id)
            return self.get_channel_request(req["id"])

    def poll_request(self, request_id: str, at: str | datetime | None = None) -> dict[str, Any]:
        with self._lock:
            row = self.db.execute("SELECT * FROM channel_requests WHERE id=? OR remote_path=?", (request_id, request_id)).fetchone()
            if not row:
                raise NotFoundError(f"通道请求不存在: {request_id}")
            req = row_dict(row)
            if not self.transport.base_url:
                raise ConflictError("未配置通道地址 channel_base")
            status, receipt, error = self.transport.get(req["remote_path"])
            if status == 404:
                return {"id": req["id"], "status": "not_found_on_remote", "http_status": 404, "error": error}
            with self._lock:
                self.db.execute("BEGIN IMMEDIATE")
                try:
                    if status == 200 and receipt is not None:
                        self._apply_receipt(self.db, req["id"], status, receipt, None, at=at)
                    else:
                        self.db.execute(
                            "UPDATE channel_requests SET last_polled_at=?,error=COALESCE(?,error),updated_at=? WHERE id=?",
                            (now_iso(), error, now_iso(), req["id"]),
                        )
                    self.db.commit()
                except Exception:
                    self.db.rollback()
                    raise
            return self.get_channel_request(req["id"])

    def apply_receipt(self, request_id: str, receipt: dict[str, Any], http_status: int = 200, at: str | datetime | None = None) -> dict[str, Any]:
        with self._lock:
            row = self.db.execute("SELECT id FROM channel_requests WHERE id=? OR remote_path=?", (request_id, request_id)).fetchone()
            if not row:
                raise NotFoundError(f"通道请求不存在: {request_id}")
            internal_id = row["id"]
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self._apply_receipt(self.db, internal_id, http_status, receipt, None, at=at)
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
            return self.get_channel_request(internal_id)

    def recover_request(self, request_id: str, at: str | datetime | None = None) -> dict[str, Any]:
        result = self.poll_request(request_id, at=at)
        if result.get("status") == "not_found_on_remote":
            req = self.get_channel_request(request_id)
            if req["status"] in ("ready", "sending", "unknown"):
                return self.dispatch_request(req["id"], at=at)
        return result

    def recover_pending(self, at: str | datetime | None = None) -> dict[str, Any]:
        with self._lock:
            rows = self.db.execute(
                "SELECT id FROM channel_requests WHERE status IN ('ready','sending','unknown','pending') ORDER BY created_at"
            ).fetchall()
            ids = [r["id"] for r in rows]
        results = []
        for request_id in ids:
            try:
                results.append(self.recover_request(request_id, at=at))
            except Exception as exc:
                results.append({"id": request_id, "status": "recovery_error", "error": str(exc)})
        return {"recovered": len(results), "requests": results}

    def _apply_receipt(self, db, request_id: str, http_status: int | None, receipt: dict[str, Any], error: str | None, *, at: str | datetime | None = None) -> None:
        req_row = db.execute("SELECT * FROM channel_requests WHERE id=?", (request_id,)).fetchone()
        req = row_dict(req_row)
        now = now_iso()
        db.execute(
            "UPDATE channel_requests SET http_status=?,response=?,error=?,last_polled_at=?,updated_at=? WHERE id=?",
            (http_status, dumps(receipt), error, now, now, request_id),
        )
        legs = receipt.get("legs", []) if isinstance(receipt, dict) else []
        if req["action"] == "reserve":
            any_declined = False
            any_pending = False
            all_accepted = bool(legs)
            for item in legs:
                leg_id = item.get("leg_id")
                remote_status = item.get("status")
                row = db.execute("SELECT * FROM reservation_legs WHERE leg_id=?", (leg_id,)).fetchone()
                if not row:
                    continue
                if remote_status == "accepted":
                    db.execute(
                        "UPDATE reservation_legs SET status='accepted',occupies=1,external_reservation_id=COALESCE(external_reservation_id,leg_id),status_detail=NULL,resolved_at=?,updated_at=? WHERE leg_id=?",
                        (now, now, leg_id),
                    )
                elif remote_status == "declined":
                    any_declined = True
                    all_accepted = False
                    db.execute(
                        "UPDATE reservation_legs SET status='declined',occupies=0,status_detail=?,resolved_at=?,updated_at=? WHERE leg_id=?",
                        (dumps(item), now, now, leg_id),
                    )
                elif remote_status == "pending":
                    any_pending = True
                    all_accepted = False
                    db.execute(
                        "UPDATE reservation_legs SET status='pending',occupies=1,status_detail=?,updated_at=? WHERE leg_id=?",
                        (dumps(item), now, leg_id),
                    )
                else:
                    any_pending = True
                    all_accepted = False
                    db.execute(
                        "UPDATE reservation_legs SET status='unknown',occupies=1,status_detail=?,updated_at=? WHERE leg_id=?",
                        (dumps(item), now, leg_id),
                    )
            if any_declined:
                request_status = "declined"
            elif all_accepted:
                request_status = "accepted"
            else:
                request_status = "pending"
            db.execute("UPDATE channel_requests SET status=? WHERE id=?", (request_status, request_id))
            self._sync_plan_after_receipt(db, request_id, request_status, at=at)
        elif req["action"] == "release":
            any_pending = False
            any_declined = False
            all_accepted = bool(legs)
            released_ids: list[str] = []
            for item in legs:
                leg_id = item.get("leg_id")
                remote_status = item.get("status")
                row = db.execute("SELECT * FROM reservation_legs WHERE leg_id=?", (leg_id,)).fetchone()
                if not row:
                    # Some peers may key release results by reservation id.
                    row = db.execute("SELECT * FROM reservation_legs WHERE external_reservation_id=?", (leg_id,)).fetchone()
                if not row:
                    continue
                actual_id = row["leg_id"]
                if remote_status == "accepted":
                    all_accepted = all_accepted and True
                    db.execute(
                        "UPDATE reservation_legs SET status='released',occupies=0,resolved_at=?,updated_at=? WHERE leg_id=?",
                        (now, now, actual_id),
                    )
                    released_ids.append(actual_id)
                elif remote_status == "declined":
                    any_declined = True
                    all_accepted = False
                    db.execute(
                        "UPDATE reservation_legs SET status='release_declined',occupies=1,status_detail=?,updated_at=? WHERE leg_id=?",
                        (dumps(item), now, actual_id),
                    )
                else:
                    any_pending = True
                    all_accepted = False
                    db.execute(
                        "UPDATE reservation_legs SET status='release_pending',occupies=1,status_detail=?,updated_at=? WHERE leg_id=?",
                        (dumps(item), now, actual_id),
                    )
            status = "accepted" if all_accepted and not any_pending and not any_declined else ("declined" if any_declined and not any_pending else "pending")
            db.execute("UPDATE channel_requests SET status=? WHERE id=?", (status, request_id))
            self._sync_release_after_receipt(db, request_id, status, released_ids)
        self._audit(db, "channel.receipt", "channel_request", request_id, {"status": receipt})

    def _plan_id_for_request(self, db, request_id: str) -> str | None:
        row = db.execute("SELECT plan_id FROM reservation_legs WHERE request_id=? AND plan_id IS NOT NULL LIMIT 1", (request_id,)).fetchone()
        return row["plan_id"] if row else None

    def _sync_plan_after_receipt(self, db, request_id: str, request_status: str, *, at: str | datetime | None = None) -> None:
        plan_id = self._plan_id_for_request(db, request_id)
        if not plan_id:
            return
        plan = self._get_row(db, "plans", "id", plan_id)
        rebook = db.execute("SELECT * FROM rebooks WHERE plan_id=?", (plan_id,)).fetchone()
        if request_status == "accepted":
            moment = as_of(at)
            expired = bool(plan["expires_at"] and as_of(plan["expires_at"]) <= moment)
            buyer, raw_legs, takeovers = self._plan_payload_for_eval(db, plan_id)
            current = self._evaluate(db, buyer, raw_legs, takeovers, at=at, exclude_plan_id=plan_id)
            basis_current = current["basis_token"] == plan["basis_token"]
            if expired:
                db.execute("UPDATE plans SET status='expired_needs_cleanup',updated_at=? WHERE id=?", (now_iso(), plan_id))
                if rebook:
                    db.execute("UPDATE rebooks SET status='expired_needs_cleanup',updated_at=? WHERE id=?", (now_iso(), rebook["id"]))
                return
            if not basis_current or not current["hard_valid"] or not current["capacity_available"]:
                status = "awaiting_reconfirmation" if rebook else "stale_facts"
                db.execute("UPDATE plans SET status=?,updated_at=? WHERE id=?", ("accepted_needs_reconfirmation", now_iso(), plan_id))
                if rebook:
                    db.execute("UPDATE rebooks SET status='awaiting_reconfirmation',updated_at=? WHERE id=?", (now_iso(), rebook["id"]))
                return
            if rebook:
                self._commit_rebook(db, rebook["id"], current)
            else:
                self._commit_plan(db, plan_id, current)
        elif request_status == "declined":
            db.execute("UPDATE plans SET status='channel_declined',updated_at=? WHERE id=?", (now_iso(), plan_id))
            if rebook:
                db.execute("UPDATE rebooks SET status='needs_cleanup',updated_at=? WHERE id=?", (now_iso(), rebook["id"]))
        else:
            remote_unknown = db.execute("SELECT status FROM channel_requests WHERE id=?", (request_id,)).fetchone()["status"]
            plan_status = "channel_unknown" if remote_unknown == "unknown" else "channel_pending"
            db.execute("UPDATE plans SET status=?,updated_at=? WHERE id=?", (plan_status, now_iso(), plan_id))
            if rebook:
                rb_status = "unknown_in_flight" if remote_unknown == "unknown" else "in_flight"
                db.execute("UPDATE rebooks SET status=?,updated_at=? WHERE plan_id=?", (rb_status, now_iso(), plan_id))

    def _commit_plan(self, db, plan_id: str, evaluation: dict[str, Any] | None = None) -> None:
        existing = db.execute("SELECT COUNT(*) c FROM commitments WHERE plan_id=?", (plan_id,)).fetchone()["c"]
        if existing:
            db.execute("UPDATE plans SET status='committed',updated_at=? WHERE id=?", (now_iso(), plan_id))
            return
        plan = self._get_row(db, "plans", "id", plan_id)
        for leg_row in db.execute("SELECT * FROM plan_legs WHERE plan_id=? ORDER BY seq", (plan_id,)).fetchall():
            leg = row_dict(leg_row)
            basis = loads(leg["price_basis"], {})
            green = leg["qty"] if basis.get("offer_kind") == "green" else 0
            db.execute(
                """INSERT INTO commitments(id,buyer_id,purchase_id,plan_id,leg_id,offer_id,seller,route,window_id,start,end,
                     original_qty,qty,green_qty,unit_total_cents,total_cents,price_basis,status,source,confirmed_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'active','plan',?,?)""",
                (
                    leg["leg_id"], plan["buyer_id"], plan["purchase_id"], plan_id, leg["leg_id"], leg["offer_id"],
                    basis.get("seller"), leg["route"], leg["window_id"], leg["start"], leg["end"], leg["qty"], leg["qty"],
                    green, leg["unit_total_cents"], leg["line_total_cents"], leg["price_basis"],
                    plan["confirmed_at"] or now_iso(), now_iso(),
                ),
            )
        db.execute("UPDATE plans SET status='committed',updated_at=? WHERE id=?", (now_iso(), plan_id))
        self._audit(db, "commitments.active", "plan", plan_id, {})

    def _commit_rebook(self, db, rebook_id: str, evaluation: dict[str, Any]) -> None:
        rebook = self._get_row(db, "rebooks", "id", rebook_id)
        plan_id = rebook["plan_id"]
        if db.execute("SELECT COUNT(*) c FROM commitments WHERE rebook_id=?", (rebook_id,)).fetchone()["c"]:
            db.execute("UPDATE rebooks SET status='committed',updated_at=? WHERE id=?", (now_iso(), rebook_id))
            return
        plan = self._get_row(db, "plans", "id", plan_id)
        now = now_iso()
        successor_ids: list[str] = []
        for leg_row in db.execute("SELECT * FROM plan_legs WHERE plan_id=? ORDER BY seq", (plan_id,)).fetchall():
            leg = row_dict(leg_row)
            basis = loads(leg["price_basis"], {})
            green = leg["qty"] if basis.get("offer_kind") == "green" else 0
            db.execute(
                """INSERT INTO commitments(id,buyer_id,purchase_id,plan_id,rebook_id,leg_id,offer_id,seller,route,window_id,start,end,
                     original_qty,qty,green_qty,unit_total_cents,total_cents,price_basis,predecessor_id,status,source,confirmed_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'active','rebook',?,?)""",
                (
                    leg["leg_id"], rebook["buyer_id"], rebook["purchase_id"], plan_id, rebook_id, leg["leg_id"], leg["offer_id"],
                    basis.get("seller"), leg["route"], leg["window_id"], leg["start"], leg["end"], leg["qty"], leg["qty"], green,
                    leg["unit_total_cents"], leg["line_total_cents"], leg["price_basis"], leg.get("takeover_leg_id"),
                    plan["confirmed_at"] or now, now,
                ),
            )
            successor_ids.append(leg["leg_id"])

        # Apply takeover reductions and lineage.  Successor capacity prevents
        # lineage quantities from exceeding the new reservation legs.
        takeover_rows = db.execute("SELECT * FROM takeovers WHERE rebook_id=?", (rebook_id,)).fetchall()
        successor_capacity = {
            r["leg_id"]: int(r["qty"])
            for r in db.execute("SELECT leg_id,qty FROM plan_legs WHERE plan_id=?", (plan_id,)).fetchall()
        }
        for trow in takeover_rows:
            takeover = row_dict(trow)
            pred_id = takeover["predecessor_leg_id"]
            pred = db.execute("SELECT * FROM commitments WHERE id=? OR leg_id=?", (pred_id, pred_id)).fetchone()
            if not pred:
                continue
            pred = row_dict(pred)
            qty = int(takeover["qty"])
            if pred["status"] == "active":
                reduce_qty = min(qty, int(pred["qty"]))
                new_qty = int(pred["qty"]) - reduce_qty
                green_reduce = int(int(pred["green_qty"]) * reduce_qty / max(1, int(pred["qty"]))) if pred["qty"] else 0
                if new_qty <= 0:
                    db.execute(
                        "UPDATE commitments SET qty=0,status='superseded',successor_id=?,updated_at=? WHERE id=?",
                        (successor_ids[0] if len(successor_ids) == 1 else None, now, pred["id"]),
                    )
                else:
                    db.execute(
                        "UPDATE commitments SET qty=?,green_qty=MAX(0,green_qty-?),total_cents=?*unit_total_cents,updated_at=? WHERE id=?",
                        (new_qty, green_reduce, new_qty, now, pred["id"]),
                    )
            # Distribute lineage across successors, respecting explicit mapping.
            remaining = qty
            explicit = db.execute(
                "SELECT leg_id,takeover_qty FROM plan_legs WHERE plan_id=? AND takeover_leg_id=?",
                (plan_id, pred["leg_id"]),
            ).fetchall()
            candidates = [(r["leg_id"], int(r["takeover_qty"] or 0)) for r in explicit]
            if not candidates:
                leg_qty_rows = db.execute(
                    "SELECT leg_id,qty,window_id,seq FROM plan_legs WHERE plan_id=? ORDER BY seq", (plan_id,)
                ).fetchall()
                ordered = sorted(
                    leg_qty_rows,
                    key=lambda r: (r["window_id"] != pred["window_id"], r["seq"]),
                )
                candidates = [(r["leg_id"], int(r["qty"])) for r in ordered]
            for sid, suggested in candidates:
                cap = max(0, successor_capacity.get(sid, 0))
                used = min(remaining, suggested if suggested else remaining, cap)
                if used <= 0:
                    continue
                db.execute(
                    "INSERT OR REPLACE INTO commitment_lineage(predecessor_id,successor_id,qty,basis,created_at) VALUES(?,?,?,?,?)",
                    (pred["id"], sid, used, dumps({"rebook_id": rebook_id}), now),
                )
                successor_capacity[sid] = cap - used
                remaining -= used
                if remaining <= 0:
                    break
        db.execute("UPDATE rebooks SET status='committed',updated_at=? WHERE id=?", (now, rebook_id))
        db.execute("UPDATE plans SET status='committed',updated_at=? WHERE id=?", (now, plan_id))
        self._audit(db, "rebook.committed", "rebook", rebook_id, {"successors": successor_ids})

        # Release fully superseded valid old external reservations.
        old_ids = [
            r["leg_id"] for r in db.execute(
                """SELECT c.leg_id FROM commitments c
                   JOIN takeovers t ON t.predecessor_leg_id=c.id OR t.predecessor_leg_id=c.leg_id
                   WHERE t.rebook_id=? AND c.status='superseded' AND c.source!='reconciliation'""",
                (rebook_id,),
            ).fetchall()
        ]
        # Reconciled old IDs are also channel reservation IDs and should release.
        old_ids = [
            r["external_reservation_id"] or r["leg_id"]
            for r in db.execute(
                """SELECT rl.leg_id,rl.external_reservation_id FROM reservation_legs rl
                   JOIN commitments c ON c.leg_id=rl.leg_id
                   JOIN takeovers t ON t.predecessor_leg_id=c.id OR t.predecessor_leg_id=c.leg_id
                   WHERE t.rebook_id=? AND c.status='superseded' AND rl.status='accepted'""",
                (rebook_id,),
            ).fetchall()
        ]
        if old_ids:
            request_id = f"release-old-{rebook_id}"
            self._create_release_request(db, request_id, old_ids, payload={"remote_path": f"/reservations/{request_id}"})

    def cancel_rebook(self, rebook_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = payload or {}
        with self._lock:
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            release_request_id = None
            try:
                rebook = self._get_row(db, "rebooks", "id", rebook_id)
                if payload.get("version") is not None and int(payload["version"]) != int(rebook["row_version"]):
                    raise ConflictError("改约已被其他经办人更新，请重新查看影响", {"code": "version_conflict", "current_version": rebook["row_version"]})
                if payload.get("expected_version") is not None and int(payload["expected_version"]) != int(rebook["row_version"]):
                    raise ConflictError("改约已被其他经办人更新，请重新查看影响", {"code": "version_conflict", "current_version": rebook["row_version"]})
                plan_id = rebook["plan_id"]
                buyer, raw_legs, takeovers = self._plan_payload_for_eval(db, plan_id)
                current = self._evaluate(db, buyer, raw_legs, takeovers, exclude_plan_id=plan_id)
                client_basis = payload.get("basis_token") or payload.get("approval_token") or payload.get("expected_basis")
                approval = payload.get("approval") if isinstance(payload.get("approval"), dict) else {}
                client_basis = client_basis or approval.get("basis_token")
                if client_basis and client_basis != current["basis_token"]:
                    raise ConflictError("撤改依据基于过时事实，请重新查看影响", {"code": "stale_basis", "current": current})
                if (
                    rebook["basis_token"] != current["basis_token"]
                    and client_basis != current["basis_token"]
                    and not payload.get("accept_current_facts")
                ):
                    raise ConflictError(
                        "该改约审批基于过时的报价或通道事实，必须重新查看影响并以新 basis_token 确认",
                        {"code": "stale_approval", "stored_basis_token": rebook["basis_token"], "current": current},
                    )

                db.execute("UPDATE rebooks SET cancel_requested=1,row_version=row_version+1,updated_at=? WHERE id=?", (now_iso(), rebook_id))
                # If reserve result is still unknown/pending, refresh from channel first.
                reserve_req = rebook["reserve_request_id"]
                if reserve_req:
                    req = db.execute("SELECT status FROM channel_requests WHERE id=?", (reserve_req,)).fetchone()
                    if req and req["status"] in ("unknown", "pending", "sending", "ready"):
                        # The HTTP call happens after commit via recover.
                        pass

                releasable = [
                    r["leg_id"] for r in db.execute(
                        """SELECT leg_id FROM reservation_legs
                           WHERE rebook_id=? AND status IN ('accepted','release_declined') AND occupies=1""",
                        (rebook_id,),
                    ).fetchall()
                ]
                # If caller explicitly asks to release pending/unknown possible occupancies, include them.
                if payload.get("release_uncertain", False):
                    releasable += [
                        r["leg_id"] for r in db.execute(
                            "SELECT leg_id FROM reservation_legs WHERE rebook_id=? AND status IN ('pending','unknown') AND occupies=1",
                            (rebook_id,),
                        ).fetchall()
                    ]
                if releasable:
                    request_id = payload.get("release_request_id") or rebook["release_request_id"] or payload.get("request_id") or f"release-{rebook_id}"
                    plan_row = db.execute("SELECT evaluation FROM plans WHERE id=?", (plan_id,)).fetchone()
                    plan_eval = loads(plan_row["evaluation"] if plan_row else "{}", {})
                    remote_path = (
                        payload.get("release_remote_path")
                        or plan_eval.get("release_remote_path")
                        or f"/reservations/{request_id}"
                    )
                    self._create_release_request(db, request_id, releasable, payload={"remote_path": remote_path})
                    release_request_id = request_id
                    db.execute("UPDATE rebooks SET release_request_id=?,status='cleanup_in_flight',updated_at=? WHERE id=?", (request_id, now_iso(), rebook_id))
                else:
                    uncertain = db.execute(
                        "SELECT COUNT(*) c FROM reservation_legs WHERE rebook_id=? AND status IN ('pending','unknown','release_pending','release_unknown') AND occupies=1",
                        (rebook_id,),
                    ).fetchone()["c"]
                    if uncertain:
                        db.execute("UPDATE rebooks SET status='cancel_waiting_for_remote',updated_at=? WHERE id=?", (now_iso(), rebook_id))
                    else:
                        db.execute("UPDATE rebooks SET status='cancelled',updated_at=? WHERE id=?", (now_iso(), rebook_id))
                        db.execute("UPDATE plans SET status='cancelled',updated_at=? WHERE id=?", (now_iso(), plan_id))
                self._audit(db, "rebook.cancel_requested", "rebook", rebook_id, {"release": releasable}, payload.get("actor"))
                db.commit()
            except Exception:
                db.rollback()
                raise
        # Recover uncertain reserve first if needed, then dispatch release.
        recovered_terminal = False
        if rebook["reserve_request_id"]:
            req = self.get_channel_request(rebook["reserve_request_id"])
            if req["status"] in ("unknown", "pending", "ready", "sending"):
                try:
                    recovered = self.recover_request(req["id"])
                    recovered_terminal = recovered.get("status") in ("accepted", "declined")
                except Exception:
                    pass
        if not release_request_id and recovered_terminal and not payload.get("_recovery_pass"):
            latest = self.get_rebook(rebook_id)
            if any(leg["status"] == "accepted" and leg["occupies"] for leg in latest["legs"]):
                return self.cancel_rebook(rebook_id, {
                    **payload, "_recovery_pass": True, "version": None, "expected_version": None,
                })
        if release_request_id and self.auto_dispatch:
            self.dispatch_request(release_request_id)
        return self.get_rebook(rebook_id)

    def _create_release_request(self, db, request_id: str, reservation_ids: list[str], payload: dict[str, Any] | None = None) -> None:
        payload = payload or {}
        remote_path = payload.get("remote_path") or f"/reservations/{request_id}"
        # Exchange release body has exactly action and reservation_ids.
        body = {"action": "release", "reservation_ids": list(reservation_ids)}
        db.execute(
            """INSERT INTO channel_requests(id,remote_path,action,body,status,created_at,updated_at)
               VALUES(?,?, 'release',?,'ready',?,?)
               ON CONFLICT(remote_path) DO UPDATE SET body=excluded.body,status='ready',updated_at=excluded.updated_at""",
            (request_id, remote_path, dumps(body), now_iso(), now_iso()),
        )
        for leg_id in reservation_ids:
            db.execute(
                "UPDATE reservation_legs SET release_request_id=?,status='release_pending',occupies=1,updated_at=? WHERE leg_id=?",
                (request_id, now_iso(), leg_id),
            )

    def release_reservation(self, leg_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = payload or {}
        with self._lock:
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            request_id = None
            try:
                leg = db.execute("SELECT * FROM reservation_legs WHERE leg_id=?", (leg_id,)).fetchone()
                if not leg:
                    raise NotFoundError(f"预约不存在: {leg_id}")
                if not leg["request_id"]:
                    db.rollback()
                    return self.release_local_hold(leg_id, payload)
                request_id = payload.get("release_request_id") or f"release-{leg_id}-{uuid.uuid4().hex[:6]}"
                self._create_release_request(db, request_id, [leg["external_reservation_id"] or leg_id], payload)
                db.commit()
            except Exception:
                db.rollback()
                raise
        if self.auto_dispatch and request_id:
            self.dispatch_request(request_id)
        return self.get_reservation(leg_id)

    def _sync_release_after_receipt(self, db, request_id: str, status: str, released_ids: list[str]) -> None:
        row = db.execute("SELECT * FROM channel_requests WHERE id=?", (request_id,)).fetchone()
        req = row_dict(row)
        # Find rebooks using this release request.
        rebooks = db.execute("SELECT * FROM rebooks WHERE release_request_id=?", (request_id,)).fetchall()
        for rrow in rebooks:
            rebook = row_dict(rrow)
            pending = db.execute(
                """SELECT COUNT(*) c FROM reservation_legs
                   WHERE rebook_id=? AND occupies=1 AND leg_id NOT IN (
                     SELECT leg_id FROM reservation_legs WHERE rebook_id=? AND status IN ('pending','unknown')
                   ) AND status NOT IN ('release_pending','release_unknown','release_declined')""",
                (rebook["id"], rebook["id"]),
            ).fetchone()["c"]
            uncertain = db.execute(
                "SELECT COUNT(*) c FROM reservation_legs WHERE rebook_id=? AND status IN ('pending','unknown','release_pending','release_unknown','release_declined') AND occupies=1",
                (rebook["id"],),
            ).fetchone()["c"]
            if status == "accepted" and uncertain == 0:
                new_occupying = db.execute(
                    "SELECT COUNT(*) c FROM reservation_legs WHERE rebook_id=? AND occupies=1", (rebook["id"],)
                ).fetchone()["c"]
                if new_occupying == 0:
                    final_status = "cancelled" if rebook["cancel_requested"] else "failed_and_clean"
                    db.execute("UPDATE rebooks SET status=?,updated_at=? WHERE id=?", (final_status, now_iso(), rebook["id"]))
                    db.execute("UPDATE plans SET status=?,updated_at=? WHERE id=?", ("cancelled" if rebook["cancel_requested"] else "failed_clean", now_iso(), rebook["plan_id"]))
            elif status in ("pending",):
                db.execute("UPDATE rebooks SET status='cleanup_pending',updated_at=? WHERE id=?", (now_iso(), rebook["id"]))
            else:
                db.execute("UPDATE rebooks SET status='cleanup_issue',updated_at=? WHERE id=?", (now_iso(), rebook["id"]))

    # ------------------------------------------------------------------
    # Read models
    # ------------------------------------------------------------------
    def get_plan(self, plan_id: str) -> dict[str, Any]:
        with self._lock:
            row = self.db.execute("SELECT * FROM plans WHERE id=?", (plan_id,)).fetchone()
            if not row:
                raise NotFoundError(f"方案不存在: {plan_id}")
            plan = parse_json_fields(row_dict(row), ("evaluation",))
            legs = [parse_json_fields(row_dict(r), ("price_basis",)) for r in self.db.execute(
                "SELECT * FROM plan_legs WHERE plan_id=? ORDER BY seq", (plan_id,)
            )]
            confirmation = self.db.execute("SELECT * FROM confirmations WHERE plan_id=? ORDER BY created_at DESC LIMIT 1", (plan_id,)).fetchone()
            plan["legs"] = legs
            plan["confirmation"] = parse_json_fields(row_dict(confirmation), ("payload",)) if confirmation else None
            rebook = self.db.execute("SELECT * FROM rebooks WHERE plan_id=?", (plan_id,)).fetchone()
            plan["rebook"] = row_dict(rebook)
            if rebook:
                plan["rebook"]["takeovers"] = [row_dict(r) for r in self.db.execute("SELECT * FROM takeovers WHERE rebook_id=?", (rebook["id"],))]
            plan["reservations"] = [self.get_reservation(r["leg_id"]) for r in self.db.execute("SELECT leg_id FROM reservation_legs WHERE plan_id=? ORDER BY rowid", (plan_id,)).fetchall()]
            return plan

    def get_rebook(self, rebook_id: str) -> dict[str, Any]:
        with self._lock:
            row = self.db.execute("SELECT * FROM rebooks WHERE id=?", (rebook_id,)).fetchone()
            if not row:
                # Allow lookup by plan id or channel request id.
                row = self.db.execute("SELECT * FROM rebooks WHERE plan_id=? OR reserve_request_id=? OR release_request_id=?", (rebook_id, rebook_id, rebook_id)).fetchone()
            if not row:
                raise NotFoundError(f"改约单不存在: {rebook_id}")
            rebook = row_dict(row)
            rebook["takeovers"] = [row_dict(r) for r in self.db.execute("SELECT * FROM takeovers WHERE rebook_id=?", (rebook["id"],))]
            rebook["plan"] = self.get_plan(rebook["plan_id"])
            rebook["legs"] = [self.get_reservation(r["leg_id"]) for r in self.db.execute("SELECT leg_id FROM reservation_legs WHERE rebook_id=? ORDER BY rowid", (rebook["id"],)).fetchall()]
            rebook["external_occupancy"] = self._cleanup_rows(rebook["id"])
            for key in ("reserve_request_id", "release_request_id"):
                if rebook.get(key):
                    rr = self.db.execute("SELECT * FROM channel_requests WHERE id=?", (rebook[key],)).fetchone()
                    rebook[key.replace("_id", "") + "_request"] = parse_json_fields(row_dict(rr), ("body", "response")) if rr else None
            return rebook

    def _cleanup_rows(self, rebook_id: str) -> list[dict[str, Any]]:
        rows = self.db.execute(
            """SELECT rl.*, cr.status AS remote_request_status, cr.remote_path
               FROM reservation_legs rl
               LEFT JOIN channel_requests cr ON cr.id=COALESCE(rl.release_request_id,rl.request_id)
               WHERE rl.rebook_id=? AND (rl.occupies=1 OR rl.status NOT IN ('declined','released','revoked','expired'))
               ORDER BY rl.rowid""",
            (rebook_id,),
        ).fetchall()
        result = []
        for row in rows:
            item = parse_json_fields(row_dict(row), ("price_basis", "status_detail"))
            result.append({
                "leg_id": item["leg_id"], "offer_id": item["offer_id"], "route": item["route"],
                "window": item["window_id"], "kwh": item["qty"], "status": item["status"],
                "occupies_kwh": item["qty"] if item["occupies"] else 0,
                "request_id": item.get("request_id"), "release_request_id": item.get("release_request_id"),
                "remote_request_status": item.get("remote_request_status"),
            })
        return result

    def get_reservation(self, leg_id: str) -> dict[str, Any]:
        with self._lock:
            row = self.db.execute("SELECT * FROM reservation_legs WHERE leg_id=?", (leg_id,)).fetchone()
            if not row:
                raise NotFoundError(f"预约分段不存在: {leg_id}")
            return parse_json_fields(row_dict(row), ("price_basis", "status_detail"))

    def get_channel_request(self, request_id: str) -> dict[str, Any]:
        with self._lock:
            row = self.db.execute("SELECT * FROM channel_requests WHERE id=? OR remote_path=?", (request_id, request_id)).fetchone()
            if not row:
                raise NotFoundError(f"通道请求不存在: {request_id}")
            return parse_json_fields(row_dict(row), ("body", "response"))

    def submit_raw_channel_request(self, payload: dict[str, Any]) -> dict[str, Any]:
        request_id = payload.get("id") or payload.get("request_id") or payload.get("channel_request_id")
        remote_path = payload.get("remote_path") or payload.get("path")
        if not request_id and remote_path:
            request_id = remote_path.rstrip("/").split("/")[-1]
        if not request_id:
            request_id = new_id("REQ")
        remote_path = remote_path or f"/reservations/{request_id}"
        body = payload.get("request_body") or payload.get("body")
        if body is None:
            body = {k: v for k, v in payload.items() if k in ("action", "legs", "reservation_ids")}
        if not isinstance(body, dict) or "action" not in body:
            raise ValidationError("通道请求必须包含 action 或 request_body")
        with self._lock:
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            try:
                if body.get("action") == "release" and body.get("reservation_ids"):
                    self._create_release_request(db, request_id, list(body["reservation_ids"]), {"remote_path": remote_path})
                else:
                    db.execute(
                        """INSERT INTO channel_requests(id,remote_path,action,body,status,created_at,updated_at)
                           VALUES(?,?,?,?,'ready',?,?)
                           ON CONFLICT(remote_path) DO UPDATE SET body=excluded.body,status='ready',updated_at=excluded.updated_at""",
                        (request_id, remote_path, body.get("action", "unknown"), dumps(body), now_iso(), now_iso()),
                    )
                db.commit()
            except Exception:
                db.rollback()
                raise
        if self.auto_dispatch and payload.get("dispatch", True):
            return self.dispatch_request(request_id)
        return self.get_channel_request(request_id)

    def list_channel_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.db.execute("SELECT * FROM channel_requests ORDER BY created_at DESC").fetchall()
            return [parse_json_fields(row_dict(r), ("body", "response")) for r in rows]

    def list_occupancy(self, *, external_only: bool = False) -> dict[str, Any]:
        with self._lock:
            sql = "SELECT * FROM reservation_legs WHERE 1=1"
            params: list[Any] = []
            if external_only:
                # Reconciled legacy reservations may not have an internal
                # request id, but accepted/pending states are still external.
                sql += " AND status NOT IN ('hold','draft','expired')"
            sql += " ORDER BY buyer_id,window_id,leg_id"
            rows = [parse_json_fields(row_dict(r), ("price_basis", "status_detail")) for r in self.db.execute(sql).fetchall()]
            occupying = [r for r in rows if r["occupies"]]
            external_states = {"pending", "unknown", "accepted", "release_pending", "release_unknown", "release_declined"}
            external = [r for r in occupying if r["status"] in external_states or (r.get("request_id") and r["status"] not in ("hold", "draft"))]
            local = [r for r in occupying if not r.get("request_id") or r["status"] in ("hold", "draft")]
            return {
                "all": rows,
                "occupying": occupying,
                "external_occupied_or_uncertain": external,
                "local_holds": local,
                "by_status": {status: sum(r["qty"] for r in occupying if r["status"] == status) for status in sorted({r["status"] for r in occupying})},
            }

    def list_commitments(self, buyer_id: str | None = None, window: str | None = None, *, include_inactive: bool = False) -> list[dict[str, Any]]:
        with self._lock:
            sql = "SELECT * FROM commitments WHERE 1=1"
            params: list[Any] = []
            if not include_inactive:
                sql += " AND status='active'"
            if buyer_id:
                buyer = self._buyer(self.db, buyer_id)
                sql += " AND buyer_id=?"
                params.append(buyer["id"])
            if window:
                sql += " AND window_id=?"
                params.append(window)
            sql += " ORDER BY window_id,buyer_id,id"
            rows = self.db.execute(sql, params).fetchall()
            result = []
            for row in rows:
                item = parse_json_fields(row_dict(row), ("price_basis",))
                lineage_in = self.db.execute("SELECT * FROM commitment_lineage WHERE predecessor_id=?", (item["id"],)).fetchall()
                lineage_out = self.db.execute("SELECT * FROM commitment_lineage WHERE successor_id=?", (item["id"],)).fetchall()
                item["succeeded_by"] = [row_dict(r) for r in lineage_in]
                item["replaces"] = [row_dict(r) for r in lineage_out]
                result.append(item)
            return result

    def customer_view(self, identifier: str) -> dict[str, Any]:
        with self._lock:
            buyer = self._buyer(self.db, identifier)
            buyer_dict = parse_json_fields(row_dict(buyer) if not isinstance(buyer, dict) else buyer, ("payload",))
            buyer_id = buyer_dict["id"]
            plans = [self.get_plan(r["id"]) for r in self.db.execute("SELECT id FROM plans WHERE buyer_id=? ORDER BY created_at DESC", (buyer_id,)).fetchall()]
            commitments = self.list_commitments(buyer_id, include_inactive=True)
            rebooks = [self.get_rebook(r["id"]) for r in self.db.execute("SELECT id FROM rebooks WHERE buyer_id=? ORDER BY created_at DESC", (buyer_id,)).fetchall()]
            return {"buyer": buyer_dict, "plans": plans, "commitments": commitments, "rebooks": rebooks}

    def delivery_board(self, window: str | None = None) -> dict[str, Any]:
        with self._lock:
            all_commitments = self.list_commitments()
            commitments = [c for c in all_commitments if not window or c["window_id"] == window]
            by_window: dict[str, dict[str, Any]] = {}
            for commit in commitments:
                win = commit["window_id"]
                board = by_window.setdefault(win, {"window": win, "reliable_kwh": 0, "green_kwh": 0, "reservations": [], "buyers": {}})
                board["reliable_kwh"] += int(commit["qty"])
                board["green_kwh"] += int(commit["green_qty"])
                board["reservations"].append({
                    "reservation_id": commit["leg_id"], "commitment_id": commit["id"], "buyer_id": commit["buyer_id"],
                    "route": commit["route"], "offer_id": commit["offer_id"], "seller": commit["seller"],
                    "kwh": commit["qty"], "unit_total_cents": commit["unit_total_cents"],
                    "start": commit["start"], "end": commit["end"], "price_basis": commit["price_basis"],
                })
                buyer_board = board["buyers"].setdefault(commit["buyer_id"], {"reliable_kwh": 0})
                buyer_board["reliable_kwh"] += int(commit["qty"])

            gaps = []
            for brow in self.db.execute("SELECT * FROM buyers ORDER BY id"):
                buyer = parse_json_fields(row_dict(brow), ("payload",))
                payload = buyer["payload"]
                buyer_commits = [c for c in all_commitments if c["buyer_id"] == buyer["id"]]
                qty_by_window: dict[str, int] = {}
                for c in buyer_commits:
                    qty_by_window[c["window_id"]] = qty_by_window.get(c["window_id"], 0) + int(c["qty"])
                for win in payload.get("windows", []):
                    actual = qty_by_window.get(win["id"], 0)
                    required = int(win.get("min", 0))
                    item = {
                        "buyer_id": buyer["id"], "purchase_id": buyer["purchase_id"], "window": win["id"],
                        "minimum_kwh": required, "reliable_kwh": actual, "owed_kwh": max(0, required - actual),
                    }
                    gaps.append(item)
                    board = by_window.setdefault(win["id"], {"window": win["id"], "reliable_kwh": 0, "green_kwh": 0, "reservations": [], "buyers": {}})
                    board.setdefault("minimum_gaps", []).append(item)
                for group in payload.get("groups", []):
                    total = sum(qty_by_window.get(w, 0) for w in group.get("windows", []))
                    required = int(group.get("min_total", 0))
                    if total < required:
                        gaps.append({
                            "buyer_id": buyer["id"], "purchase_id": buyer["purchase_id"],
                            "windows": group.get("windows", []), "group_minimum_kwh": required,
                            "reliable_kwh": total, "owed_kwh": required - total, "type": "group_min_total",
                        })
            windows = sorted(by_window.values(), key=lambda x: x["window"])
            if window:
                gaps = [
                    g for g in gaps
                    if g.get("window") == window
                    or (g.get("type") == "group_min_total" and window in g.get("windows", []))
                ]
                windows = [w for w in windows if w["window"] == window]
            total_owed = sum(
                g.get("owed_kwh", 0)
                for g in gaps
                if g.get("type") != "group_min_total" and (not window or g.get("window") == window)
            )
            return {"window": window, "windows": windows, "gaps": gaps, "total_window_owed_kwh": total_owed}

    def sweep_expired(self, at: str | datetime | None = None) -> dict[str, Any]:
        moment = iso(as_of(at))
        changed = []
        with self._lock:
            db = self.db
            db.execute("BEGIN IMMEDIATE")
            try:
                rows = db.execute(
                    "SELECT id FROM plans WHERE expires_at IS NOT NULL AND expires_at<=? AND status IN ('draft','proposed','held','confirmed')",
                    (moment,),
                ).fetchall()
                for row in rows:
                    self._expire_plan(db, row["id"])
                    changed.append(row["id"])
                db.commit()
            except Exception:
                db.rollback()
                raise
        return {"expired_plans": changed}
