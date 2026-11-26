from __future__ import annotations

import json
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


class ChannelTransport:
    def __init__(self, base_url: str | None = None, timeout: float = 5.0):
        self.base_url = (base_url or "").rstrip("/")
        self.timeout = timeout

    def _url(self, path: str) -> str:
        if path.startswith("http://") or path.startswith("https://"):
            return path
        if not path.startswith("/"):
            path = "/" + path
        return self.base_url + path

    def post(self, path: str, body: dict[str, Any]) -> tuple[int | None, dict[str, Any] | None, str | None]:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        request = Request(
            self._url(path),
            data=data,
            headers={"Content-Type": "application/json; charset=utf-8"},
            method="POST",
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:  # noqa: S310
                raw = response.read().decode("utf-8")
                return response.status, json.loads(raw), None
        except HTTPError as exc:
            try:
                raw = exc.read().decode("utf-8")
                parsed = json.loads(raw) if raw else None
            except Exception:
                parsed = None
            return exc.code, parsed, f"HTTP {exc.code}"
        except (URLError, TimeoutError, OSError, Exception) as exc:  # connection drop is an OSError/HTTPException
            # http.client.RemoteDisconnected derives from ConnectionResetError -> OSError.
            return None, None, f"unknown_transport_result:{type(exc).__name__}:{exc}"

    def get(self, path: str) -> tuple[int | None, dict[str, Any] | None, str | None]:
        request = Request(self._url(path), headers={"Accept": "application/json"}, method="GET")
        try:
            with urlopen(request, timeout=self.timeout) as response:  # noqa: S310
                raw = response.read().decode("utf-8")
                return response.status, json.loads(raw), None
        except HTTPError as exc:
            try:
                raw = exc.read().decode("utf-8")
                parsed = json.loads(raw) if raw else None
            except Exception:
                parsed = None
            return exc.code, parsed, f"HTTP {exc.code}"
        except Exception as exc:  # network failure leaves state uncertain
            return None, None, f"poll_failed:{type(exc).__name__}:{exc}"
