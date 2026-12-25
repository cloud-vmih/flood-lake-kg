"""Bounded, read-only queries to the internal Trino coordinator."""

import re
from time import monotonic

import httpx


class ServingUnavailable(RuntimeError):
    """The serving backend cannot verify the requested result."""


class TrinoTableMissing(ServingUnavailable):
    """Trino reports a table absent from the catalog."""


class TrinoLegacyReleaseSchema(ServingUnavailable):
    """A pre-migration manifest schema does not contain assessment_window_refs."""


def sql_text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class TrinoReader:
    def __init__(self, client: httpx.Client, *, query_timeout: float = 20.0):
        self.client = client
        self.query_timeout = query_timeout

    def _page_url(self, value: str) -> httpx.URL:
        url = httpx.URL(value)
        origin = self.client.base_url
        if (
            (url.scheme, url.host, url.port) != (origin.scheme, origin.host, origin.port)
            or not url.path.startswith("/v1/statement/")
            or url.username or url.password or url.fragment
        ):
            raise ServingUnavailable("Unexpected Trino result URL")
        return url

    def query(self, sql: str, *, max_rows: int) -> list[dict]:
        deadline = monotonic() + self.query_timeout
        columns = None
        rows = []
        pending = None
        try:
            response = self.client.post("/v1/statement", content=sql, timeout=self.query_timeout)
            while True:
                page = response.raise_for_status().json()
                error = page.get("error", {})
                if error.get("errorName") == "TABLE_NOT_FOUND":
                    raise TrinoTableMissing("Trino table is unavailable")
                if error.get("errorName") == "COLUMN_NOT_FOUND" and re.search(
                    r"""Column ['"]assessment_window_refs['"] cannot be resolved""",
                    error.get("message", ""), re.IGNORECASE,
                ):
                    raise TrinoLegacyReleaseSchema("Manifest lacks assessment window references")
                if "error" in page:
                    raise ServingUnavailable("Trino could not read the requested data")
                pending = self._page_url(page["nextUri"]) if page.get("nextUri") else None
                if "columns" in page:
                    columns = [column["name"] for column in page["columns"]]
                for values in page.get("data", ()):
                    if columns is None or len(rows) >= max_rows:
                        raise ServingUnavailable("Trino response exceeds the read contract")
                    rows.append(dict(zip(columns, values, strict=True)))
                if pending is None:
                    return rows
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise ServingUnavailable("Trino query exceeded the serving deadline")
                response = self.client.get(pending, timeout=remaining)
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
            raise ServingUnavailable("Trino request failed") from error
        finally:
            if pending is not None:
                try:
                    self.client.delete(pending, timeout=1)
                except httpx.HTTPError:
                    pass


def weather_snapshot(trino: TrinoReader) -> int | None:
    audited = trino.query("""
        SELECT ref.iceberg_snapshot_id
        FROM lakehouse.meta.table_snapshot_ref ref
        JOIN lakehouse.meta.pipeline_runs run ON run.pipeline_run_id = ref.pipeline_run_id
        WHERE ref.table_name IN ('silver.basin_weather_value', 'flood_lakehouse.silver.basin_weather_value')
          AND ref.role = 'output' AND run.status IN ('succeeded', 'succeeded_with_warning')
        ORDER BY run.finished_at DESC, ref.iceberg_snapshot_id DESC
        LIMIT 1
    """, max_rows=1)
    return int(audited[0]["iceberg_snapshot_id"]) if audited else None
