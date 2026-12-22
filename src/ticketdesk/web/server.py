"""Stdlib ThreadingHTTPServer + Server-Sent Events backend for the Dual-UI app."""

from __future__ import annotations

import json
import mimetypes
import queue
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs, urlparse

from ticketdesk.web.engine import LiveTicketDeskEngine

STATIC_DIR = Path(__file__).resolve().parent / "static"


class TicketDeskHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer carrying a shared LiveTicketDeskEngine instance."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        engine: LiveTicketDeskEngine,
    ) -> None:
        self.engine = engine
        super().__init__(server_address, _RequestHandler)


class _RequestHandler(BaseHTTPRequestHandler):
    @property
    def _engine(self) -> LiveTicketDeskEngine:
        return cast(TicketDeskHTTPServer, self.server).engine

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def _send_json(self, payload: Any, status: HTTPStatus = HTTPStatus.OK) -> None:
        body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: Path) -> None:
        if not path.is_file():
            self.send_error(HTTPStatus.NOT_FOUND, "File not found")
            return
        mime, _ = mimetypes.guess_type(str(path))
        content = path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(content)

    def _stream_sse(self) -> None:
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        sub = self._engine.bus.subscribe()
        try:
            initial = json.dumps(self._engine.snapshot(), ensure_ascii=False, default=str)
            self.wfile.write(f"event: snapshot\ndata: {initial}\n\n".encode())
            self.wfile.flush()
            while True:
                try:
                    msg = sub.get(timeout=15.0)
                    encoded = json.dumps(msg, ensure_ascii=False, default=str)
                    self.wfile.write(f"event: {msg['event']}\ndata: {encoded}\n\n".encode())
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
        except BrokenPipeError, ConnectionResetError, OSError:
            pass
        finally:
            self._engine.bus.unsubscribe(sub)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path

        if route in {"/", "/agent"}:
            self._send_file(STATIC_DIR / "agent.html")
            return
        if route in {"/monitor", "/db-monitor"}:
            self._send_file(STATIC_DIR / "monitor.html")
            return
        if route == "/favicon.ico":
            self.send_response(HTTPStatus.NO_CONTENT)
            self.end_headers()
            return
        if route.startswith("/static/"):
            rel = route.removeprefix("/static/")
            candidate = (STATIC_DIR / rel).resolve()
            if STATIC_DIR.resolve() not in candidate.parents:
                self.send_error(HTTPStatus.FORBIDDEN)
                return
            self._send_file(candidate)
            return
        if route == "/api/state":
            self._send_json(self._engine.snapshot())
            return
        if route == "/api/events":
            self._stream_sse()
            return
        if route.startswith("/api/tables/"):
            table_name = route.removeprefix("/api/tables/").strip("/")
            qs = parse_qs(parsed.query)
            limit = int(qs.get("limit", ["50"])[0])
            try:
                rows = self._engine.read_table(table_name, limit=limit)
            except KeyError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"table": table_name, "rows": rows})
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Route not found")

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path != "/api/query":
            self.send_error(HTTPStatus.NOT_FOUND, "Route not found")
            return
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0 or length > 1_000_000:
            self._send_json({"error": "Invalid JSON body size"}, HTTPStatus.BAD_REQUEST)
            return
        try:
            body = json.loads(self.rfile.read(length).decode("utf-8"))
        except json.JSONDecodeError:
            self._send_json({"error": "Malformed JSON payload"}, HTTPStatus.BAD_REQUEST)
            return

        query_text = str(body.get("query", "")).strip()
        if not query_text:
            self._send_json({"error": "Field 'query' is required"}, HTTPStatus.BAD_REQUEST)
            return

        try:
            trace = self._engine.handle_query(
                query_text,
                vector_mode=str(body.get("vector_mode", "ivf_flat")),
                nprobe=int(body.get("nprobe", 4)),
                model=str(body["model"]) if body.get("model") else None,
                two_call_mode=bool(body.get("two_call_mode", True)),
            )
        except Exception as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)
            return
        self._send_json(trace)


def create_server(
    engine: LiveTicketDeskEngine,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
) -> TicketDeskHTTPServer:
    """Create a configured ThreadingHTTPServer bound to ``host:port``."""
    return TicketDeskHTTPServer((host, port), engine)
