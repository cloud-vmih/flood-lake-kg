"""Serve a prepared replay bundle on localhost."""

import argparse
import gzip
import json
from functools import lru_cache
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from math import isfinite
from pathlib import Path
from urllib.parse import urlsplit

from .routing import RoadRouter

ROOT = Path(__file__).resolve().parents[2]
STATIC = ROOT / "web" / "replay_demo" / "static"
DEFAULT_BUNDLE = ROOT / "dataset" / "replay_demo" / "replay.json"
ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
}


class ReplayService:
    def __init__(self, bundle):
        self.router = RoadRouter(bundle["road_edges"])
        self.levels = [
            {
                row["basin_id"]: row["level"] if row["status"] == "OK" else None
                for row in slot["assessments"]
            }
            for slot in bundle["slots"]
        ]
        public = {key: value for key, value in bundle.items() if key != "road_edges"}
        self.document = json.dumps(public, ensure_ascii=False, separators=(",", ":")).encode()
        self.compressed = gzip.compress(self.document)
        self.compare = lru_cache(maxsize=128)(self._compare)

    def _compare(self, slot_index, origin, destination, risk_lambda):
        return self.router.compare(origin, destination, self.levels[slot_index], risk_lambda)

    def routes(self, payload):
        if not isinstance(payload, dict):
            raise TypeError("Expected an object")
        slot_index = payload.get("slot_index")
        if type(slot_index) is not int or not 0 <= slot_index < len(self.levels):
            raise ValueError("slot_index is outside the replay timeline")
        origin = payload.get("origin")
        destination = payload.get("destination")
        if not all(
            isinstance(node, str) and 0 < len(node) <= 160 for node in (origin, destination)
        ):
            raise ValueError("Select an origin and destination")
        if origin == destination:
            raise ValueError("Origin and destination must differ")
        risk_lambda = payload.get("risk_lambda", 4)
        if (
            type(risk_lambda) not in (int, float)
            or not 0 <= risk_lambda <= 20
            or not isfinite(risk_lambda)
        ):
            raise ValueError("risk_lambda must be between 0 and 20")
        return self.compare(slot_index, origin, destination, float(risk_lambda))


def replay_handler(service):
    class Handler(BaseHTTPRequestHandler):
        def send_bytes(self, body, content_type, status=HTTPStatus.OK, compressed=False):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if compressed:
                self.send_header("Content-Encoding", "gzip")
            self.end_headers()
            self.wfile.write(body)

        def send_json(self, document, status=HTTPStatus.OK):
            body = json.dumps(document, ensure_ascii=False).encode()
            self.send_bytes(body, "application/json; charset=utf-8", status)

        def do_GET(self):
            path = urlsplit(self.path).path
            if path == "/api/v1/replay":
                compressed = "gzip" in self.headers.get("Accept-Encoding", "").split(", ")
                body = service.compressed if compressed else service.document
                self.send_bytes(body, "application/json; charset=utf-8", compressed=compressed)
            elif path in ASSETS:
                filename, content_type = ASSETS[path]
                self.send_bytes((STATIC / filename).read_bytes(), content_type)
            else:
                self.send_json({"detail": "Not found"}, HTTPStatus.NOT_FOUND)

        def do_POST(self):
            if urlsplit(self.path).path != "/api/v1/routing/compare":
                self.send_json({"detail": "Not found"}, HTTPStatus.NOT_FOUND)
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 1 <= size <= 4096:
                    raise ValueError("Invalid request length")
                self.connection.settimeout(5)
                payload = json.loads(self.rfile.read(size))
                result = service.routes(payload)
            except (ValueError, TypeError, TimeoutError) as error:
                self.send_json({"detail": str(error)}, HTTPStatus.BAD_REQUEST)
                return
            self.send_json(result)

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, default=DEFAULT_BUNDLE)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8098)
    args = parser.parse_args()
    if not args.bundle.is_file():
        parser.error(f"Replay bundle missing: {args.bundle}. Run tools.replay_demo.build first.")
    service = ReplayService(json.loads(args.bundle.read_text(encoding="utf-8")))
    with ThreadingHTTPServer((args.host, args.port), replay_handler(service)) as server:
        print(f"Historical Replay: http://{args.host}:{server.server_port}/", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
