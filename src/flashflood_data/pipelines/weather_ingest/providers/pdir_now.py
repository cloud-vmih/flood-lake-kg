"""Fetch public CHRS PDIR-Now hourly precipitation files."""

from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from flashflood_data.pipelines.weather_ingest.models import (
    FetchedWeatherObject,
    PlannedWeatherObject,
    WeatherStreamConfig,
)
from flashflood_data.pipelines.weather_ingest.providers.base import target_path
from flashflood_data.storage.atomic import atomic_target


class PdirNowNotPublished(httpx.HTTPStatusError):
    """The archive does not yet have a file for the requested hour."""


class PdirNowProvider:
    def __init__(self, stream: WeatherStreamConfig, *, client: httpx.Client | None = None):
        self.stream = stream
        self.client = client

    def fetch(self, planned: PlannedWeatherObject, target_dir: Path) -> FetchedWeatherObject:
        start = planned.window.start
        if planned.window.end - start != timedelta(hours=1) or start != start.replace(
            minute=0, second=0, microsecond=0
        ):
            raise ValueError("PDIR-Now requires one UTC clock hour")
        if not self.stream.endpoint:
            raise ValueError("PDIR-Now requires an archive endpoint")
        base_url = self.stream.endpoint.rstrip("/")
        url = f"{base_url}/{start:%Y}/pdirnow1h{start:%y%m%d%H}.bin.gz"
        session = (
            nullcontext(self.client)
            if self.client is not None
            else httpx.Client(timeout=60, follow_redirects=True)
        )
        with session as client:
            response = client.get(url)
            if response.status_code == 404:
                raise PdirNowNotPublished(
                    "PDIR-Now hour is unavailable",
                    request=response.request,
                    response=response,
                )
            response.raise_for_status()
        observed_at = datetime.now(UTC)
        path = target_path(target_dir, planned, self.stream.filename_suffix)
        with atomic_target(path) as temporary:
            temporary.write_bytes(response.content)
        return FetchedWeatherObject(
            planned=planned,
            path=path,
            filename=path.name,
            media_type=self.stream.media_type,
            source_uri=url,
            retrieved_at=observed_at,
            available_at=observed_at,
            provider_metadata={
                "provider": "CHRS",
                "product": planned.product,
                "provider_first_seen_at": observed_at.isoformat(),
                **{
                    key: response.headers[header]
                    for key, header in (("etag", "ETag"), ("last_modified", "Last-Modified"))
                    if header in response.headers
                },
            },
        )
