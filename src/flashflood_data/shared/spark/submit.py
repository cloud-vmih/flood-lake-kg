"""Deterministic subprocess lifecycle for standalone Spark applications."""

from __future__ import annotations

import logging
import subprocess
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from typing import Any
from urllib.parse import urlsplit

from flashflood_data.shared.spark.models import (
    SparkApplicationRequest,
    SparkApplicationResult,
)

RESULT_PREFIX = "FLASHFLOOD_SPARK_RESULT="
_LOGGER = logging.getLogger(__name__)


def _diagnostic_tail(completed: Any, *, max_lines: int = 80, max_chars: int = 12000) -> str:
    output = "\n".join(
        part for part in (completed.stdout or "", completed.stderr or "") if part
    )
    lines = output.splitlines()
    # JVM planning failures can print hundreds of repetitive frames after the
    # actionable exception. Preserve exception headers from anywhere in the
    # captured output, alongside the final frames, so the cause survives.
    causes = [
        line
        for line in lines
        if any(
            marker in line
            for marker in (
                "Traceback (most recent call last)",
                "Exception",
                "Error",
                "Caused by",
                "Py4JJavaError",
                "java.lang.",
                "AnalysisException",
                "StackOverflowError",
            )
        )
    ]
    selected = causes[-20:] + lines[-max_lines:]
    return "\n".join(dict.fromkeys(selected))[-max_chars:]


class SparkSubmitter:
    """Submit one Spark application and reduce process output to a small result DTO."""

    def __init__(
        self,
        *,
        command_prefix: Sequence[str] = ("/opt/spark/bin/spark-submit",),
        master: str = "spark://spark-master:7077",
        cli_path: str = "/opt/flashflood/src/flashflood_data/shared/spark/cli.py",
        timeout_seconds: int = 3600,
        runner: Callable[..., Any] = subprocess.run,
    ) -> None:
        if not command_prefix or any(not item for item in command_prefix):
            raise ValueError("spark-submit command prefix cannot be empty")
        if not master.startswith("spark://") and master != "local[1]":
            raise ValueError("Spark master must use a spark:// URL or bounded local[1] mode")
        if timeout_seconds < 1:
            raise ValueError("Spark submit timeout must be positive")
        self.command_prefix = tuple(command_prefix)
        self.master = master
        self.cli_path = cli_path
        self.timeout_seconds = timeout_seconds
        self.runner = runner

    def command(self, request: SparkApplicationRequest) -> tuple[str, ...]:
        return (
            *self.command_prefix,
            "--master",
            self.master,
            "--deploy-mode",
            "client",
            "--name",
            request.application_id,
            self.cli_path,
            "--request-json",
            request.to_json(),
        )

    def submit(self, request: SparkApplicationRequest) -> SparkApplicationResult:
        command = self.command(request)
        try:
            completed = self.runner(
                command,
                text=True,
                capture_output=True,
                check=False,
                timeout=self.timeout_seconds,
            )
        except subprocess.TimeoutExpired:
            return SparkApplicationResult(
                application_id=request.application_id,
                status="timed_out",
                output_manifest_uri=None,
                error_code="spark_submit_timeout",
            )
        marker = next(
            (
                line.removeprefix(RESULT_PREFIX)
                for line in reversed(completed.stdout.splitlines())
                if line.startswith(RESULT_PREFIX)
            ),
            None,
        )
        if marker is not None:
            result = SparkApplicationResult.from_json(marker)
            if result.application_id != request.application_id:
                return SparkApplicationResult(
                    application_id=request.application_id,
                    status="failed",
                    output_manifest_uri=None,
                    error_code="application_identity_mismatch",
                )
            if result.status not in {"succeeded", "no_data"}:
                _LOGGER.error(
                    "Spark application failed application_id=%s error_code=%s diagnostics_tail=\n%s",
                    result.application_id,
                    result.error_code,
                    _diagnostic_tail(completed),
                )
            else:
                phase_timings = tuple(
                    dict.fromkeys(
                        line.strip()
                        for line in (completed.stdout or "").splitlines()
                        if "facilities_phase_finished" in line
                    )
                )
                if phase_timings:
                    _LOGGER.info(
                        "Spark application phase timings application_id=%s %s",
                        result.application_id,
                        " | ".join(phase_timings),
                    )
            return result
        if completed.returncode != 0:
            return SparkApplicationResult(
                application_id=request.application_id,
                status="failed",
                output_manifest_uri=None,
                error_code=f"spark_submit_exit_{completed.returncode}",
            )
        if marker is None:
            return SparkApplicationResult(
                application_id=request.application_id,
                status="failed",
                output_manifest_uri=None,
                error_code="missing_result_marker",
            )
        raise AssertionError("unreachable Spark result parsing branch")


class SparkGatewaySubmitter:
    """Submit a validated request to the isolated local Spark driver gateway."""

    def __init__(
        self,
        endpoint: str,
        *,
        timeout_seconds: int = 3600,
        opener: Callable[..., Any] = urllib.request.urlopen,
    ) -> None:
        parsed = urlsplit(endpoint)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("Spark gateway endpoint must be absolute HTTP(S)")
        if timeout_seconds < 1:
            raise ValueError("Spark gateway timeout must be positive")
        self.endpoint = endpoint.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.opener = opener

    def submit(self, request: SparkApplicationRequest) -> SparkApplicationResult:
        http_request = urllib.request.Request(
            f"{self.endpoint}/submit",
            data=request.to_json().encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with self.opener(http_request, timeout=self.timeout_seconds) as response:
                payload = response.read().decode("utf-8")
        except urllib.error.HTTPError as error:
            return SparkApplicationResult(
                application_id=request.application_id,
                status="failed",
                output_manifest_uri=None,
                error_code=f"spark_gateway_http_{error.code}",
            )
        except (urllib.error.URLError, TimeoutError):
            return SparkApplicationResult(
                application_id=request.application_id,
                status="failed",
                output_manifest_uri=None,
                error_code="spark_gateway_unreachable",
            )
        result = SparkApplicationResult.from_json(payload)
        if result.application_id != request.application_id:
            return SparkApplicationResult(
                application_id=request.application_id,
                status="failed",
                output_manifest_uri=None,
                error_code="application_identity_mismatch",
            )
        return result
