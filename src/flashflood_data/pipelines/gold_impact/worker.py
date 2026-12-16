"""Execute memory-intensive Gold Impact stages in an isolated internal worker."""

import json
import logging
import os
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock

import httpx

_LOG = logging.getLogger(__name__)
_OPERATIONS = {"compute", "commit", "publish"}
_LIMIT = 64 * 1024
_TIMEOUT = 3600
_BUSY = Lock()


def run_remote(operation, payload):
    url = os.getenv("FLASHFLOOD_IMPACT_WORKER_URL", "http://gold-impact-worker:8091")
    with httpx.Client(timeout=httpx.Timeout(_TIMEOUT + 10, connect=10), trust_env=False) as client:
        response = client.post(f"{url.rstrip('/')}/{operation}", json=payload)
    if response.is_error:
        raise RuntimeError(f"Gold Impact worker {operation}: {response.status_code} {response.text}")
    return response.json()


def _execute(operation, payload):
    import pyarrow as pa

    os.environ.setdefault("PYICEBERG_MAX_WORKERS", "2")
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    from flashflood_data.pipelines.gold_impact.runtime import impact_runtime

    with impact_runtime() as runtime:
        if operation == "compute":
            return runtime.compute(payload["plan"])
        if operation == "commit":
            return runtime.commit(payload["result"], orchestrator_run_id=payload["run_id"])
        return runtime.publish(payload["result"])


class _Handler(BaseHTTPRequestHandler):
    def _respond(self, status, payload):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            _LOG.warning("Gold Impact request disconnected before receiving its result")

    def do_GET(self):
        if self.path == "/health":
            self._respond(200, b'{"status":"ok"}')
        else:
            self._respond(404, b'{"error":"not_found"}')

    def do_POST(self):
        operation = self.path.removeprefix("/")
        if operation not in _OPERATIONS:
            self._respond(404, b'{"error":"not_found"}')
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            size = 0
        if not 0 < size <= _LIMIT:
            self._respond(400, b'{"error":"invalid_payload_size"}')
            return
        if not _BUSY.acquire(blocking=False):
            self._respond(503, b'{"error":"worker_busy"}')
            return
        try:
            result = subprocess.run(
                [sys.executable, "-m", "flashflood_data.pipelines.gold_impact.worker", operation],
                input=self.rfile.read(size), stdout=subprocess.PIPE, timeout=_TIMEOUT, check=False,
            )
            if result.returncode:
                self._respond(500, json.dumps({"error": "stage_failed",
                    "process_exit_code": result.returncode}).encode())
            else:
                self._respond(200, result.stdout)
        except subprocess.TimeoutExpired:
            self._respond(504, b'{"error":"stage_timeout"}')
        finally:
            _BUSY.release()


def main():
    if len(sys.argv) == 2 and sys.argv[1] in _OPERATIONS:
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
        logging.getLogger("httpx").setLevel(logging.WARNING)
        print(json.dumps(_execute(sys.argv[1], json.load(sys.stdin)), allow_nan=False), flush=True)
        return
    with ThreadingHTTPServer(("0.0.0.0", 8091), _Handler) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
