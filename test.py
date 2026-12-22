#!/usr/bin/env python3
"""Tiny web server: every path answers 200 OK with the countdown page (stdlib only)."""
import os
import signal
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT") or 8000)
DEFAULT_TARGET = "2027-01-01T00:00:00+05:30"


def target_ms():
    raw = os.environ.get("COUNTDOWN_TARGET") or DEFAULT_TARGET
    try:
        when = datetime.fromisoformat(raw)
    except ValueError:
        print(f"invalid COUNTDOWN_TARGET {raw!r}, using {DEFAULT_TARGET}", flush=True)
        when = datetime.fromisoformat(DEFAULT_TARGET)
    if when.tzinfo is None:  # no offset given: treat as IST
        when = when.replace(tzinfo=timezone(timedelta(hours=5, minutes=30)))
    return int(when.timestamp() * 1000)


with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html"), encoding="utf-8") as f:
    BODY = f.read().replace("__TARGET_MS__", str(target_ms())).encode()
MAX_DRAIN = 1024 * 1024  # most request-body bytes we will read and discard


class HealthHandler(BaseHTTPRequestHandler):
    timeout = 10  # drop stalled clients so threads don't pile up

    def _drain(self):
        # Read the request body so closing the socket doesn't reset the client.
        try:
            left = min(int(self.headers.get("Content-Length", 0)), MAX_DRAIN)
            while left > 0:
                chunk = self.rfile.read(min(left, 65536))
                if not chunk:
                    break
                left -= len(chunk)
        except (ValueError, OSError):
            pass

    def _reply(self):
        self._drain()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(BODY)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(BODY)
        except OSError:
            pass  # pinger hung up early

    do_GET = do_HEAD = do_POST = do_OPTIONS = _reply

    def log_message(self, format, *args):
        pass  # keep frequent health checks out of the live logs


def stop(signum, frame):
    raise SystemExit(0)  # unwinds serve_forever() and closes the socket


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with ThreadingHTTPServer(("0.0.0.0", PORT), HealthHandler) as server:
        print(f"health server listening on 0.0.0.0:{PORT}", flush=True)
        try:
            server.serve_forever()
        finally:
            print("health server stopped", flush=True)


if __name__ == "__main__":
    main()
