"""Internal HTTP gateway that isolates spark-submit drivers from Airflow workers."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from tempfile import TemporaryFile

from flashflood_data.shared.spark.models import SparkApplicationRequest
from flashflood_data.shared.spark.submit import RESULT_PREFIX, SparkSubmitter

_MAX_REQUEST_BYTES = 1024 * 1024
_MAX_PROCESS_TAIL_BYTES = 2 * 1024 * 1024
_SUBMIT_LOCK = threading.Lock()
_LOGGER = logging.getLogger(__name__)


def _tail(stream, limit: int = _MAX_PROCESS_TAIL_BYTES) -> str:
    stream.seek(0, os.SEEK_END)
    size = stream.tell()
    stream.seek(max(0, size - limit))
    return stream.read().decode("utf-8", errors="replace")


def _traceback_diagnostic(stream) -> str | None:
    """Find the last Python traceback even if later Spark logs exceed the tail."""
    stream.seek(0)
    traceback_bytes = bytearray()
    found = False
    for line in stream:
        if b"Traceback (most recent call last):" in line:
            traceback_bytes.clear()
            found = True
        if found and len(traceback_bytes) < 65536:
            traceback_bytes.extend(line[: 65536 - len(traceback_bytes)])
    if found:
        return traceback_bytes.decode("utf-8", errors="replace")
    return None


def _with_log_head(stream, tail: str, label: str) -> str:
    stream.seek(0, os.SEEK_END)
    bytes_before_tail = stream.tell() - _MAX_PROCESS_TAIL_BYTES
    if bytes_before_tail <= 0:
        return tail
    stream.seek(0)
    head = stream.read(min(bytes_before_tail, _MAX_PROCESS_TAIL_BYTES))
    return f"{head.decode('utf-8', errors='replace')}\n--- captured {label} tail ---\n{tail}"


def _bounded_run(command, *, text, capture_output, check, timeout):
    """Keep long Spark logs on disk and return bounded head and tail diagnostics."""
    if not text or not capture_output:
        raise ValueError("Spark gateway runner requires captured text output")
    with TemporaryFile() as stdout, TemporaryFile() as stderr:
        completed = subprocess.run(
            command,
            stdout=stdout,
            stderr=stderr,
            check=check,
            timeout=timeout,
        )
        stdout_tail = _tail(stdout)
        stderr_tail = _tail(stderr)
        failed_marker = any(
            line.startswith(RESULT_PREFIX) and '"status":"failed"' in line
            for line in stdout_tail.splitlines()
        )
        if completed.returncode != 0 or failed_marker:
            diagnostic = (
                _traceback_diagnostic(stderr)
                or _traceback_diagnostic(stdout)
                or stderr_tail[-16384:]
            )
            print(
                f"spark-submit failed (exit={completed.returncode}):\n"
                f"{diagnostic}",
                file=sys.stderr,
                flush=True,
            )
        if completed.returncode != 0:
            _LOGGER.error(
                "spark_submit_process_failed returncode=%s stdout_tail=\n%s stderr_tail=\n%s",
                completed.returncode,
                stdout_tail[-12000:],
                stderr_tail[-12000:],
            )
        return subprocess.CompletedProcess(
            command,
            completed.returncode,
            stdout=_with_log_head(stdout, stdout_tail, "stdout"),
            stderr=_with_log_head(stderr, stderr_tail, "stderr"),
        )


def _submitter() -> SparkSubmitter:
    master = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
    command = ("/opt/spark/bin/spark-submit",)
    if master == "local[1]":
        command += ("--driver-memory", "640m", "--conf", "spark.ui.enabled=false")
    return SparkSubmitter(
        command_prefix=command,
        master=master,
        cli_path="/opt/flashflood/src/flashflood_data/shared/spark/cli.py",
        timeout_seconds=int(os.environ.get("SPARK_APPLICATION_TIMEOUT_SECONDS", "3600")),
        runner=_bounded_run,
    )


class Handler(BaseHTTPRequestHandler):
    server_version = "FlashFloodSparkGateway/1"

    def _json(self, status: int, payload: object) -> None:
        data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        if self.path != "/health":
            self._json(404, {"error": "not_found"})
            return
        self._json(200, {"status": "ok"})

    def do_POST(self) -> None:
        if self.path != "/submit":
            self._json(404, {"error": "not_found"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._json(400, {"error": "invalid_content_length"})
            return
        if length < 1 or length > _MAX_REQUEST_BYTES:
            self._json(413, {"error": "invalid_request_size"})
            return
        try:
            request = SparkApplicationRequest.from_json(
                self.rfile.read(length).decode("utf-8")
            )
        except (TypeError, ValueError, json.JSONDecodeError):
            self._json(400, {"error": "invalid_request"})
            return
        allowed_entrypoint = os.environ.get("SPARK_ALLOWED_ENTRYPOINT")
        if allowed_entrypoint and request.entrypoint != allowed_entrypoint:
            self._json(403, {"error": "entrypoint_not_allowed"})
            return
        with _SUBMIT_LOCK:
            result = _submitter().submit(request)
        self._json(200, json.loads(result.to_json()))

    def log_message(self, format: str, *args: object) -> None:
        # Do not print request bodies because future argument lists may contain
        # provider-specific values. Standard access metadata is sufficient.
        super().log_message(format, *args)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    server = ThreadingHTTPServer(("0.0.0.0", 8090), Handler)
    server.serve_forever()


if __name__ == "__main__":
    main()
