from __future__ import annotations

import json
import threading
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from .service import ConflictError, NotFoundError, Service, ServiceError, ValidationError


def query_value(query: dict[str, list[str]], name: str, default: str | None = None) -> str | None:
    values = query.get(name)
    return values[0] if values else default


class BackendServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, handler, service: Service):
        super().__init__(address, handler)
        self.service = service


def create_handler(service: Service):
    class Handler(BaseHTTPRequestHandler):
        server_version = "Greenback/1.0"

        @property
        def service(self) -> Service:
            return self.server.service  # type: ignore[attr-defined]

        def log_message(self, fmt: str, *args: Any) -> None:
            # Keep test output quiet; failures are still represented in responses.
            return

        def _send(self, status: int, value: Any) -> None:
            data = json.dumps(value, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def _body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0:
                return {}
            if length > 2_000_000:
                raise ValidationError("请求体过大")
            raw = self.rfile.read(length)
            try:
                value = json.loads(raw.decode("utf-8"))
            except Exception as exc:
                raise ValidationError("请求体必须是有效 JSON") from exc
            if not isinstance(value, dict):
                raise ValidationError("JSON 请求体必须是对象")
            return value

        def _context(self) -> tuple[dict[str, list[str]], dict[str, Any]]:
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query)
            body = self._body() if self.command in ("POST", "PUT", "PATCH") else {}
            if "X-Basis-Token" in self.headers:
                body.setdefault("basis_token", self.headers["X-Basis-Token"])
            if "Idempotency-Key" in self.headers:
                body.setdefault("idempotency_key", self.headers["Idempotency-Key"])
            if "X-Customer-Id" in self.headers:
                body.setdefault("customer_id", self.headers["X-Customer-Id"])
            return query, body

        def do_GET(self) -> None:  # noqa: N802
            self._handle("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._handle("POST")

        def do_PUT(self) -> None:  # noqa: N802
            self._handle("PUT")

        def do_PATCH(self) -> None:  # noqa: N802
            self._handle("PATCH")

        def do_DELETE(self) -> None:  # noqa: N802
            self._handle("DELETE")

        def _handle(self, method: str) -> None:
            try:
                parsed = urlparse(self.path)
                parts = [p for p in parsed.path.split("/") if p]
                query = parse_qs(parsed.query)
                body = self._body() if method != "GET" else {}
                if "X-Basis-Token" in self.headers:
                    body.setdefault("basis_token", self.headers["X-Basis-Token"])
                if "Idempotency-Key" in self.headers:
                    body.setdefault("idempotency_key", self.headers["Idempotency-Key"])
                if "X-Customer-Id" in self.headers:
                    body.setdefault("customer_id", self.headers["X-Customer-Id"])
                if "X-Actor-Role" in self.headers:
                    body.setdefault("actor_role", self.headers["X-Actor-Role"])
                if "If-Match" in self.headers:
                    body.setdefault("basis_token", self.headers["If-Match"].strip().strip('"'))
                result, status = route(self.service, method, parts, query, body)
                if result is None:
                    self._send(204, {})
                else:
                    self._send(status, result)
            except ServiceError as exc:
                payload = {"error": exc.message, "code": exc.__class__.__name__}
                if exc.details:
                    payload.update(exc.details)
                self._send(exc.status, payload)
            except Exception as exc:  # pragma: no cover - defensive boundary
                self._send(500, {"error": "internal_error", "message": f"{type(exc).__name__}: {exc}"})

    return Handler


def route(service: Service, method: str, parts: list[str], query: dict[str, list[str]], body: dict[str, Any]) -> tuple[Any, int]:
    # Common resource-name aliases keep the API discoverable for clients using
    # the business nouns from the specification.
    # Accept common version/prefix spellings.
    while parts and parts[0] in ("api", "v1", "api-v1"):
        parts = parts[1:]
    aliases = {
        "purchase-applications": "buyers",
        "purchase_requests": "buyers",
        "applications": "buyers",
        "customers": "buyers",
        "supply-offers": "offers",
        "quotes": "offers",
        "schemes": "plans",
        "arrangements": "plans",
        "rebookings": "rebooks",
        "changes": "rebooks",
    }
    if parts and parts[0] in aliases:
        parts = [aliases[parts[0]], *parts[1:]]
    if len(parts) == 2 and parts[0] == "delivery" and parts[1] == "commitments":
        parts = ["commitments"]
    path = "/" + "/".join(parts)
    at = query_value(query, "at") or query_value(query, "as_of") or body.get("at")

    if not parts and method == "GET":
        return {
            "service": "greenback",
            "endpoints": [
                "/health", "/buyers", "/purchase-requests", "/offers", "/limits", "/availability",
                "/plans", "/rebooks", "/delivery", "/commitments", "/occupancy", "/channel/requests",
                "/recovery/run", "/admin/seed",
            ],
        }, 200
    if parts == ["health"]:
        return {"ok": True, "service": "greenback"}, 200

    # Admin/reference data.
    if parts == ["admin", "seed"] and method in ("POST", "PUT"):
        if body.get("data_dir"):
            service.data_dir = Path(body["data_dir"])
        return service.seed_demo(reset=bool(body.get("reset", False))), 200
    if parts in (["buyers"], ["purchase-requests"]) and method == "GET":
        return service.list_buyers(), 200
    if parts in (["buyers"], ["purchase-requests"]) and method in ("POST", "PUT", "PATCH"):
        return service.upsert_buyer(body), 200
    if len(parts) == 2 and parts[0] in ("buyers", "customers", "purchase-requests") and method == "GET":
        return service.customer_view(parts[1]), 200
    if len(parts) == 3 and parts[0] in ("buyers", "customers") and parts[2] in ("commitments", "trace", "plans") and method == "GET":
        view = service.customer_view(parts[1])
        if parts[2] == "commitments":
            return service.list_commitments(parts[1], include_inactive=query_value(query, "history") == "1"), 200
        return view, 200

    if parts == ["offers"] and method == "GET":
        return service.list_offers(), 200
    if parts == ["offers"] and method in ("POST", "PUT"):
        return service.create_offer(body), 200
    if len(parts) == 2 and parts[0] == "offers" and method == "GET":
        return service.get_offer(parts[1]), 200

    if parts == ["limits"] and method == "GET":
        return service.list_limits(query_value(query, "route")), 200
    if parts in (["limits"], ["channel", "limits"]) and method in ("POST", "PUT"):
        return service.ingest_limit(body), 200

    if parts == ["availability"] and method == "GET":
        return service.availability(query_value(query, "window"), at), 200

    # Plans.
    if parts == ["plans"] and method == "POST":
        return service.create_plan(body), 200
    if parts == ["plans"] and method == "GET":
        # Small enough domain; richer filtering can be added.
        with service._lock:
            rows = service.db.execute("SELECT id FROM plans ORDER BY created_at DESC").fetchall()
            return [service.get_plan(r["id"]) for r in rows], 200
    if len(parts) == 2 and parts[0] == "plans" and method == "GET":
        return service.get_plan(parts[1]), 200
    if len(parts) == 3 and parts[0] == "plans" and parts[2] == "hold" and method in ("POST", "PUT"):
        return service.hold_plan(parts[1], body), 200
    if len(parts) == 3 and parts[0] == "plans" and parts[2] == "evaluation" and method in ("GET", "POST"):
        return service.evaluate_plan(parts[1], at or body.get("at")), 200
    if len(parts) == 3 and parts[0] == "plans" and parts[2] == "refresh" and method in ("POST", "PUT"):
        return service.refresh_plan(parts[1], body), 200
    if len(parts) == 3 and parts[0] == "plans" and parts[2] == "confirm" and method in ("POST", "PUT"):
        return service.confirm_plan(parts[1], body), 200
    if len(parts) == 3 and parts[0] == "plans" and parts[2] in ("cancel", "release") and method in ("POST", "DELETE"):
        return service.cancel_plan(parts[1], body), 200

    # Rebooking orders and common aliases.
    rebook_collections = (["rebooks"], ["rebooking-orders"], ["change-orders"])
    if any(parts == c for c in rebook_collections) and method == "POST":
        body = dict(body)
        body.setdefault("kind", "rebook")
        return service.create_plan(body), 200
    if any(len(parts) == 1 and parts[0] == c[0] for c in rebook_collections) and method == "GET":
        with service._lock:
            rows = service.db.execute("SELECT id FROM rebooks ORDER BY created_at DESC").fetchall()
            return [service.get_rebook(r["id"]) for r in rows], 200
    if len(parts) == 2 and parts[0] in ("rebooks", "rebooking-orders", "change-orders") and method == "GET":
        return service.get_rebook(parts[1]), 200
    if len(parts) == 3 and parts[0] in ("rebooks", "rebooking-orders", "change-orders"):
        rid = parts[1]
        action = parts[2]
        if action == "confirm" and method in ("POST", "PUT"):
            rebook = service.get_rebook(rid)
            return service.confirm_plan(rebook["plan_id"], body), 200
        if action in ("cancel", "withdraw") and method in ("POST", "DELETE", "PUT"):
            return service.cancel_rebook(rid, body), 200
        if action in ("poll", "refresh", "recover") and method in ("POST", "GET"):
            rebook = service.get_rebook(rid)
            if action == "recover":
                if rebook.get("reserve_request_id"):
                    service.recover_request(rebook["reserve_request_id"], at=at)
                if rebook.get("release_request_id"):
                    service.recover_request(rebook["release_request_id"], at=at)
            else:
                for key in ("reserve_request_id", "release_request_id"):
                    if rebook.get(key):
                        try:
                            service.poll_request(rebook[key], at=at)
                        except ConflictError:
                            pass
            return service.get_rebook(rid), 200

    # Reservations.
    if parts == ["reservations"] and method == "GET":
        return service.list_occupancy(), 200
    if len(parts) == 2 and parts[0] == "reservations" and method == "GET":
        return service.get_reservation(parts[1]), 200
    if len(parts) == 3 and parts[0] == "reservations" and parts[2] == "release" and method in ("POST", "PUT", "DELETE"):
        return service.release_reservation(parts[1], body), 200

    # Commitments / delivery / occupancy.
    if parts == ["commitments"] and method == "GET":
        return service.list_commitments(query_value(query, "buyer_id") or query_value(query, "buyer"), query_value(query, "window"), include_inactive=query_value(query, "history") == "1"), 200
    if parts in (["delivery"], ["dispatch"]) and method == "GET":
        return service.delivery_board(query_value(query, "window")), 200
    if parts == ["occupancy"] and method == "GET":
        return service.list_occupancy(external_only=query_value(query, "external") == "1"), 200

    # Channel request inspection and controls.
    if parts == ["channel", "requests"] and method == "GET":
        return service.list_channel_requests(), 200
    if parts == ["channel", "requests"] and method == "POST":
        return service.submit_raw_channel_request(body), 200
    if len(parts) == 3 and parts[:2] == ["channel", "requests"] and method == "GET":
        return service.get_channel_request(parts[2]), 200
    if len(parts) == 4 and parts[:2] == ["channel", "requests"] and parts[3] in ("dispatch", "send") and method == "POST":
        return service.dispatch_request(parts[2]), 200
    if len(parts) == 4 and parts[:2] == ["channel", "requests"] and parts[3] == "poll" and method in ("POST", "GET"):
        return service.poll_request(parts[2], at=at), 200
    if len(parts) == 4 and parts[:2] == ["channel", "requests"] and parts[3] == "recover" and method == "POST":
        return service.recover_request(parts[2], at=at), 200
    if len(parts) == 4 and parts[:2] == ["channel", "requests"] and parts[3] == "receipt" and method == "POST":
        return service.apply_receipt(parts[2], body, at=at), 200
    if len(parts) == 3 and parts[:1] == ["channel"] and parts[1] == "receipts" and method == "POST":
        return service.apply_receipt(parts[2], body, at=at), 200
    if parts == ["recovery", "run"] and method in ("POST", "GET"):
        return service.recover_pending(at=at), 200
    if parts == ["sweep-expired"] and method in ("POST", "GET"):
        return service.sweep_expired(at or body.get("at")), 200
    if parts == ["audit"] and method == "GET":
        return service.list_audit(query_value(query, "aggregate_id")), 200

    # A small command endpoint for clients that prefer one stable URL.
    if parts == ["rpc"] and method == "POST":
        command = body.pop("command", None)
        if not command:
            raise ValidationError("rpc 需要 command")
        method_name = "cmd_" + command.replace("-", "_")
        handler = getattr(service, method_name, None)
        if handler is None:
            raise NotFoundError(f"未知命令: {command}")
        return handler(body), 200

    raise NotFoundError(f"没有路由 {method} {path}")


def build_server(
    host: str = "127.0.0.1",
    port: int = 8080,
    *,
    database: str = ":memory:",
    channel_base: str | None = "http://127.0.0.1:8412",
    data_dir: str | None = None,
    service: Service | None = None,
) -> BackendServer:
    if service is None:
        service = Service(database, channel_base=channel_base, data_dir=data_dir)
    httpd = BackendServer((host, port), create_handler(service), service)
    return httpd


def serve_forever(server: BackendServer) -> None:
    try:
        server.serve_forever()
    except KeyboardInterrupt:  # pragma: no cover
        pass
    finally:
        server.server_close()
        server.service.close()
