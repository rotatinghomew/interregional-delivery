from __future__ import annotations

import json
import os
from typing import Any
from urllib.parse import parse_qs

from .httpapi import route
from .service import Service, ServiceError


def create_wsgi_app(service: Service | None = None, **service_kwargs: Any):
    if service is None:
        db = os.environ.get("GREENBACK_DB", ":memory:")
        channel_base = os.environ.get("GREENBACK_CHANNEL_BASE", "http://127.0.0.1:8412")
        service = Service(db, channel_base=channel_base, **service_kwargs)
        if os.environ.get("GREENBACK_SEED", "1") == "1":
            with service._lock:
                count = service.db.execute("SELECT COUNT(*) c FROM buyers").fetchone()["c"]
            if count == 0:
                service.seed_demo()

    def application(environ, start_response):
        try:
            method = environ.get("REQUEST_METHOD", "GET").upper()
            path = environ.get("PATH_INFO", "/")
            parts = [p for p in path.split("/") if p]
            query = parse_qs(environ.get("QUERY_STRING", ""))
            length = int(environ.get("CONTENT_LENGTH") or 0)
            raw = environ["wsgi.input"].read(length) if length else b""
            body = json.loads(raw.decode("utf-8")) if raw else {}
            if not isinstance(body, dict):
                body = {}
            for header, key in (
                ("HTTP_X_BASIS_TOKEN", "basis_token"),
                ("HTTP_IDEMPOTENCY_KEY", "idempotency_key"),
                ("HTTP_X_CUSTOMER_ID", "customer_id"),
                ("HTTP_X_ACTOR_ROLE", "actor_role"),
            ):
                if environ.get(header):
                    body.setdefault(key, environ[header])
            if environ.get("HTTP_IF_MATCH"):
                token = environ["HTTP_IF_MATCH"].strip().strip('"')
                body.setdefault("basis_token", token)
            result, status = route(service, method, parts, query, body)
            data = json.dumps(result, ensure_ascii=False, default=str).encode("utf-8")
            start_response(f"{status} OK", [
                ("Content-Type", "application/json; charset=utf-8"),
                ("Content-Length", str(len(data))),
            ])
            return [data]
        except ServiceError as exc:
            payload = {"error": exc.message, "code": exc.__class__.__name__}
            payload.update(exc.details)
            data = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            start_response(f"{exc.status} Error", [
                ("Content-Type", "application/json; charset=utf-8"),
                ("Content-Length", str(len(data))),
            ])
            return [data]
        except Exception as exc:
            data = json.dumps({"error": "internal_error", "message": str(exc)}, ensure_ascii=False).encode()
            start_response("500 Internal Server Error", [("Content-Type", "application/json; charset=utf-8"), ("Content-Length", str(len(data)))])
            return [data]

    application.service = service  # type: ignore[attr-defined]
    return application


application = create_wsgi_app()
