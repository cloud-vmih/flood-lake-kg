"""Run the routing panel and API on the local lakehouse."""

import argparse
import json
import logging
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from flashflood_data.serving.routing.api import RoutingService

_LOG = logging.getLogger(__name__)
_ASSETS = {
    "/": ("index.html", "text/html"),
    "/app.js": ("app.js", "text/javascript"),
    "/styles.css": ("styles.css", "text/css"),
}


def routing_handler(service, static):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, body, content_type, status=HTTPStatus.OK):
            self.send_response(status)
            self.send_header("Content-Type", f"{content_type}; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, value, status=HTTPStatus.OK):
            self._send(json.dumps(value, ensure_ascii=False, allow_nan=False).encode(),
                       "application/json", status)

        def do_GET(self):
            url = urlsplit(self.path)
            if url.path in _ASSETS:
                name, kind = _ASSETS[url.path]
                self._send((static / name).read_bytes(), kind)
                return
            try:
                if url.path == "/api/v1/routing/scenarios":
                    self._json(service.scenarios())
                elif url.path == "/api/v1/routing/points":
                    scenario, = parse_qs(url.query)["scenario_id"]
                    self._json(service.points(scenario))
                else:
                    self._json({"detail": "Không tìm thấy tài nguyên."}, HTTPStatus.NOT_FOUND)
            except (KeyError, ValueError):
                self._json({"detail": "Kịch bản không hợp lệ hoặc chưa được công bố."}, HTTPStatus.BAD_REQUEST)
            except Exception:  # noqa: BLE001 - HTTP boundary hides backend details.
                _LOG.exception("routing read failed")
                self._json({"detail": "Chưa đọc được dữ liệu định tuyến."}, HTTPStatus.SERVICE_UNAVAILABLE)

        def do_POST(self):
            if urlsplit(self.path).path != "/api/v1/routing/compare":
                self._json({"detail": "Không tìm thấy tài nguyên."}, HTTPStatus.NOT_FOUND)
                return
            try:
                self.connection.settimeout(8)
                size = int(self.headers.get("Content-Length", "0"))
                if not 1 <= size <= 8192:
                    raise ValueError("Nội dung yêu cầu vượt giới hạn hoặc bị thiếu.")
                self._json(service.compare(json.loads(self.rfile.read(size))))
            except (ValueError, TypeError, TimeoutError):
                self._json({"detail": "Kiểm tra kịch bản, điểm đi và điểm đến."}, HTTPStatus.BAD_REQUEST)
            except Exception:  # noqa: BLE001 - HTTP boundary hides backend details.
                _LOG.exception("routing comparison failed")
                self._json({"detail": "Chưa tính được tuyến từ lakehouse."}, HTTPStatus.SERVICE_UNAVAILABLE)

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", default=8099, type=int)
    args = parser.parse_args()
    service = RoutingService()
    static = service.runtime.settings.project_root / "web" / "road_routing"
    with ThreadingHTTPServer(("127.0.0.1", args.port), routing_handler(service, static)) as httpd:
        print(f"Road routing http://127.0.0.1:{httpd.server_port}/")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
