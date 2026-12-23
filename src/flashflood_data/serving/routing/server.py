"""Run the routing panel and API on the local lakehouse."""

import argparse
import json
import logging
from functools import partial
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import httpx
from pyiceberg.io import S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_REGION, S3_SECRET_ACCESS_KEY
from pyiceberg.io.pyarrow import PyArrowFileIO

from flashflood_data.serving.routing.api import RoutingService
from flashflood_data.serving.routing.release import ReleaseRoadService
from flashflood_data.serving.routing.trino import read_road_exceptions
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

_LOG = logging.getLogger(__name__)
_ASSETS = {
    "/": ("index.html", "text/html"),
    "/app.js": ("app.js", "text/javascript"),
    "/styles.css": ("styles.css", "text/css"),
}


class _ServingCatalog:
    """Read Iceberg files through the same MinIO endpoint as the coverage reader."""

    def __init__(self, catalog, settings):
        self.catalog = catalog
        self.file_io = PyArrowFileIO({
            S3_ENDPOINT: settings.minio_endpoint,
            S3_REGION: settings.minio_region,
            S3_ACCESS_KEY_ID: settings.minio_access_key.get_secret_value(),
            S3_SECRET_ACCESS_KEY: settings.minio_secret_key.get_secret_value(),
        })

    def load_table(self, name):
        table = self.catalog.load_table(name)
        table.io = self.file_io
        return table


def routing_handler(service, static, release_roads=None):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, body, content_type, status=HTTPStatus.OK):
            self.send_response(status)
            self.send_header("Content-Type", f"{content_type}; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            try:
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                return

        def _json(self, value, status=HTTPStatus.OK):
            self._send(json.dumps(value, ensure_ascii=False, allow_nan=False).encode(),
                       "application/json", status)

        def do_GET(self):
            url = urlsplit(self.path)
            if url.path == "/health":
                self._json({"status": "OK"})
                return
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
                elif url.path in {"/api/v1/routing/release-road-states", "/api/v1/routing/release-points"} and release_roads:
                    args = parse_qs(url.query, keep_blank_values=True, max_num_fields=6)
                    if any(len(values) != 1 for values in args.values()):
                        raise ValueError("Duplicate release road query parameter")
                    read = release_roads.states if url.path.endswith("-states") else release_roads.points
                    sid = self.headers.get("X-Simulation-ID")
                    self._json(read({name: values[0] for name, values in args.items()},
                                    **({"simulation_id": sid} if sid is not None else {})))
                else:
                    self._json({"detail": "Không tìm thấy tài nguyên."}, HTTPStatus.NOT_FOUND)
            except (KeyError, ValueError):
                self._json({"detail": "Yêu cầu không hợp lệ hoặc dữ liệu chưa được công bố."}, HTTPStatus.BAD_REQUEST)
            except Exception:  # noqa: BLE001 - HTTP boundary hides backend details.
                _LOG.exception("routing read failed")
                self._json({"detail": "Chưa đọc được dữ liệu định tuyến."}, HTTPStatus.SERVICE_UNAVAILABLE)

        def do_POST(self):
            path = urlsplit(self.path).path
            from flashflood_data.serving.routing.live_preview import LivePreviewChanged

            if path == "/api/v1/routing/preview" and release_roads:
                from flashflood_data.serving.routing.preview import serve_preview

                compare = partial(serve_preview, release_roads)
                request_error = "Mốc mô phỏng hoặc dữ liệu định tuyến tạm chưa hợp lệ."
            elif path == "/api/v1/routing/live-preview" and release_roads:
                from flashflood_data.serving.routing.live_preview import serve_live_preview

                compare = partial(serve_live_preview, release_roads)
                request_error = "Kiểm tra mốc Live, điểm đi và điểm đến."
            elif path == "/api/v1/routing/compare":
                compare = service.compare
                request_error = "Kiểm tra kịch bản, điểm đi và điểm đến."
            elif path == "/api/v1/routing/release-compare" and release_roads:
                compare = release_roads.compare
                request_error = "Kiểm tra bản phát hành, thời điểm, điểm đi và điểm đến."
            else:
                self._json({"detail": "Không tìm thấy tài nguyên."}, HTTPStatus.NOT_FOUND)
                return
            try:
                self.connection.settimeout(8)
                size = int(self.headers.get("Content-Length", "0"))
                if not 1 <= size <= 8192:
                    raise ValueError("Nội dung yêu cầu vượt giới hạn hoặc bị thiếu.")
                sid = self.headers.get("X-Simulation-ID")
                options = {"simulation_id": sid} if sid is not None and path.endswith("release-compare") else {}
                self._json(compare(json.loads(self.rfile.read(size)), **options))
            except LivePreviewChanged:
                self._json({"detail": "Bản tác động Live đã đổi hoặc hết hạn."}, HTTPStatus.CONFLICT)
            except (ValueError, TypeError, TimeoutError):
                self._json({"detail": request_error}, HTTPStatus.BAD_REQUEST)
            except Exception:  # noqa: BLE001 - HTTP boundary hides backend details.
                _LOG.exception("routing comparison failed")
                self._json({"detail": "Chưa tính được tuyến từ lakehouse."}, HTTPStatus.SERVICE_UNAVAILABLE)

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", default=8099, type=int)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--trino-url", default="http://127.0.0.1:8083")
    args = parser.parse_args()
    service = RoutingService()
    static = service.runtime.settings.project_root / "web" / "road_routing"
    with httpx.Client(base_url=args.trino_url, timeout=45) as trino:
        release_roads = ReleaseRoadService(
            _ServingCatalog(service.runtime.catalog, service.runtime.settings),
            PyArrowS3ObjectStore.from_settings(service.runtime.settings),
            partial(read_road_exceptions, trino),
        )
        handler = routing_handler(service, static, release_roads)
        with ThreadingHTTPServer((args.host, args.port), handler) as httpd:
            print(f"Road routing http://{args.host}:{httpd.server_port}/")
            try:
                httpd.serve_forever()
            except KeyboardInterrupt:
                pass


if __name__ == "__main__":
    main()
