"""Tiny stdlib health endpoint for a duty machine: ``GET /health``.

Returns ``200 {"ok": true}`` and nothing else -- every other path
and method is a 404.  It deliberately exposes no state, version or
machine identity: the sentinel / load balancer only needs "this
process is up", and anything more is free reconnaissance.

⚠️  Only ever point a prober at the CURRENT DUTY machine.  Probing
a resting machine wakes it (fake sleep), aligns run clocks, and
causes the simultaneous cooldown this kit exists to prevent.  See
the sentinel section in README.md.

Configuration (environment, overridable by flags):

    HOST   bind address, default 0.0.0.0
    PORT   bind port,    default 8080

    python3 examples/health_server.py [--host 127.0.0.1] [--port 8080]

Run it next to your service (same machine/container) so "healthy"
means the duty machine is actually serving, not just powered on.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional, Tuple
from urllib.parse import urlsplit

_OK_BODY = json.dumps({"ok": True}).encode("utf-8")
_NOT_FOUND_BODY = json.dumps({"ok": False}).encode("utf-8")


class _HealthHandler(BaseHTTPRequestHandler):
    server_version = "health"
    sys_version = ""

    def _reply(self, status: int, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _handle(self) -> None:
        # Exact path only: /health is the whole API surface.  A query
        # string (cache-busters from probers) is tolerated; anything
        # else -- /healthz, /status, / -- is a 404.
        if self.command == "GET" and urlsplit(self.path).path == "/health":
            self._reply(200, _OK_BODY)
        else:
            self._reply(404, _NOT_FOUND_BODY)

    do_GET = _handle
    do_HEAD = _handle
    do_POST = _handle
    do_PUT = _handle
    do_PATCH = _handle
    do_DELETE = _handle
    do_OPTIONS = _handle

    def log_message(self, format: str, *args: object) -> None:
        # Probes every few seconds would flood the log; stay quiet.
        pass


def create_server(host: str, port: int) -> ThreadingHTTPServer:
    """Build (but do not start) the health server; useful in tests."""
    if not isinstance(port, int) or isinstance(port, bool) \
            or not 0 <= port <= 65535:
        raise ValueError(f"invalid port {port!r}")
    return ThreadingHTTPServer((host, port), _HealthHandler)


def _env_port() -> int:
    raw = os.environ.get("PORT", "8080").strip()
    try:
        port = int(raw)
    except ValueError:
        raise SystemExit(f"PORT must be an integer, got {raw!r}")
    if not 0 <= port <= 65535:
        raise SystemExit(f"PORT must be in 0..65535, got {port}")
    return port


def main(argv: Optional[list] = None) -> int:
    ap = argparse.ArgumentParser(description="GET /health -> {\"ok\": true}")
    ap.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"),
                    help="bind address (env HOST, default 0.0.0.0)")
    ap.add_argument("--port", type=int, default=None,
                    help="bind port (env PORT, default 8080)")
    args = ap.parse_args(argv)
    port = _env_port() if args.port is None else args.port
    try:
        server = create_server(args.host, port)
    except (ValueError, OSError) as exc:
        raise SystemExit(f"cannot bind {args.host}:{port}: {exc}")
    bound_host, bound_port = server.server_address[:2]  # type: Tuple[str, int]
    print(f"health server on http://{bound_host}:{bound_port}/health",
          flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
