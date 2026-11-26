#!/usr/bin/env python3
"""Import-compatible application factory.

Tests can use :func:`create_service` directly or :func:`create_server` and
start the returned ``ThreadingHTTPServer``.  ``python3 app.py`` starts HTTP.
"""
from __future__ import annotations

from greenback.httpapi import BackendServer, build_server, create_handler, route
from greenback.service import Service
from greenback.wsgi import application, create_wsgi_app

# A standard WSGI callable is exposed.  ``app`` is aliased for tools/tests that
# conventionally import ``app:app``; it is not a Flask instance.
app = application

__all__ = ["application", "app", "create_app", "create_wsgi_app", "create_service", "create_server"]


def create_service(database: str = ":memory:", **kwargs) -> Service:
    return Service(database, **kwargs)


def create_server(host: str = "127.0.0.1", port: int = 0, database: str = ":memory:", **kwargs) -> BackendServer:
    return build_server(host, port, database=database, **kwargs)


def create_app(*args, **kwargs):
    """Return a WSGI application; alias to :func:`create_wsgi_app`."""
    return create_wsgi_app(*args, **kwargs)


if __name__ == "__main__":
    from greenback.__main__ import main

    main()
