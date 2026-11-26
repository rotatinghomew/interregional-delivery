from __future__ import annotations

import threading
from typing import Any

from .service import Service


class RecoveryThread(threading.Thread):
    """Poll uncertain channel requests after crashes or dropped replies."""

    def __init__(self, service: Service, interval_seconds: float = 2.0):
        super().__init__(name="greenback-recovery", daemon=True)
        self.service = service
        self.interval = max(0.2, float(interval_seconds))
        self.stop_event = threading.Event()

    def stop(self) -> None:
        self.stop_event.set()

    def run(self) -> None:
        # An immediate pass gives restart recovery without waiting one interval.
        while not self.stop_event.is_set():
            try:
                self.service.recover_pending()
            except Exception:
                # Recovery must never crash the server.
                pass
            self.stop_event.wait(self.interval)


def start_recovery(service: Service, interval_seconds: float | None = None) -> RecoveryThread | None:
    import os

    if interval_seconds is None:
        raw = os.environ.get("GREENBACK_RECOVER_INTERVAL", "2")
        try:
            interval_seconds = float(raw)
        except ValueError:
            interval_seconds = 2.0
    if interval_seconds <= 0:
        service.recover_pending()
        return None
    thread = RecoveryThread(service, interval_seconds)
    thread.start()
    return thread
