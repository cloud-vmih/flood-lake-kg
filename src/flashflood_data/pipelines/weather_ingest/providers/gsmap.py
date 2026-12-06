"""GSMaP Standard and Gauge NOW file acquisition."""

import os
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from ftplib import FTP, all_errors, error_perm
from pathlib import Path, PurePosixPath
from urllib.parse import SplitResult, urlsplit

import httpx

from flashflood_data.pipelines.weather_ingest.gsmap_live import GsmapNowAsset, parse_now_asset
from flashflood_data.pipelines.weather_ingest.live import TRANSPORT_OPTIONS, log_archive_deferred
from flashflood_data.pipelines.weather_ingest.models import (
    FetchedWeatherObject,
    PlannedWeatherObject,
    WeatherPipelineConfig,
    WeatherStreamConfig,
)
from flashflood_data.pipelines.weather_ingest.providers.base import target_path

_LISTING_URL_ENV = "GSMAP_NOW_LATEST_URL"
ARCHIVE_TRANSPORT_ERRORS = (*all_errors, httpx.HTTPError)


class GsmapProvider:
    """Resolve an operator-supplied JAXA URL template and download one time slice."""

    def __init__(
        self,
        config: WeatherPipelineConfig,
        stream: WeatherStreamConfig,
        *,
        environment: Mapping[str, str] | None = None,
        client: object | None = None,
        ftp_factory=None,
    ) -> None:
        self.config = config
        self.stream = stream
        self.environment = os.environ if environment is None else environment
        self.client = httpx.Client(timeout=120, follow_redirects=True) if client is None else client
        self.ftp_factory = ftp_factory

    def _archive_template(self) -> str:
        template = self.stream.endpoint
        if template is None and self.stream.endpoint_env is not None:
            template = self.environment.get(self.stream.endpoint_env)
        if not template:
            raise RuntimeError(f"missing endpoint environment: {self.stream.endpoint_env}")
        return template

    def _now_directory(self) -> SplitResult:
        if self.stream.stream_id != "gauge_now":
            raise ValueError("the GSMaP NOW listing requires the Gauge NOW stream")
        configured = self.environment.get(_LISTING_URL_ENV)
        if configured:
            listing = urlsplit(configured)
        else:
            archive = urlsplit(self._archive_template())
            if not archive.path.startswith("/now/half_hour_G/"):
                raise ValueError(f"{_LISTING_URL_ENV} is required for this GSMaP archive URL")
            listing = archive._replace(path="/now/latest")
        directory = listing.path.rstrip("/")
        if (
            listing.scheme != "ftp"
            or not listing.hostname
            or listing.username is not None
            or listing.password is not None
            or listing.query
            or listing.fragment
            or not directory.startswith("/")
            or any(part in (".", "..") for part in directory.split("/"))
            or any(char in directory for char in "*{}\r\n")
        ):
            raise ValueError(
                "GSMaP NOW listing requires an absolute, credential-free FTP directory"
            )
        return listing._replace(path=directory)

    @contextmanager
    def _ftp(self, endpoint: SplitResult):
        host = endpoint.hostname
        if not host:
            raise ValueError("GSMaP FTP URL has no host")
        username = self.environment.get("GSMAP_USERNAME", "")
        password = self.environment.get("GSMAP_PASSWORD", "")
        client = FTP(timeout=30) if self.ftp_factory is None else self.ftp_factory(host)
        with client as ftp:
            if self.ftp_factory is None:
                ftp.connect(host, endpoint.port or 21)
            ftp.login(username, password)
            yield ftp

    def list_now_windows(self) -> tuple[GsmapNowAsset, ...]:
        """List currently downloadable Gauge NOW files without retrieving the payloads."""
        listing = self._now_directory()
        with self._ftp(listing) as ftp:
            try:
                entries = list(ftp.mlsd(listing.path))
            except error_perm as error:
                if str(error)[:3] not in {"500", "501", "502", "504"}:
                    raise
                entries = [(name, {}) for name in ftp.nlst(listing.path)]
        assets: dict[datetime, GsmapNowAsset] = {}
        for name, facts in sorted(entries, key=lambda entry: entry[0]):
            asset = parse_now_asset(PurePosixPath(name).name, listing.geturl(), facts)
            if asset is not None:
                current = assets.get(asset.window.end)
                if current is None or (asset.revision or "", asset.filename) > (
                    current.revision or "",
                    current.filename,
                ):
                    assets[asset.window.end] = asset
        return tuple(assets[end] for end in sorted(assets))

    def _url(self, planned: PlannedWeatherObject) -> str:
        direct_url = planned.options.get("provider_asset_url")
        if direct_url is not None:
            listing = self._now_directory()
            if isinstance(direct_url, str):
                name = PurePosixPath(urlsplit(direct_url).path).name
                asset = parse_now_asset(name, listing.geturl(), {})
                if asset is not None and asset.url == direct_url and asset.window == planned.window:
                    return direct_url
            raise ValueError("GSMaP NOW asset URL does not match its listing and window")
        template = self._archive_template()
        value = planned.window.start.astimezone(UTC)
        return template.format(
            year=value.strftime("%Y"),
            month=value.strftime("%m"),
            day=value.strftime("%d"),
            hour=value.strftime("%H"),
            minute=value.strftime("%M"),
            product=planned.product,
        )

    @staticmethod
    def _validated_url(url: str) -> SplitResult:
        parsed = urlsplit(url)
        if parsed.username is not None or parsed.password is not None:
            raise ValueError("GSMaP URL templates cannot contain credentials")
        return parsed

    def archive_exists(self, planned: PlannedWeatherObject) -> bool:
        """Probe a single missing Gauge NOW archive file before scheduling a download."""
        url = self._validated_url(self._url(planned))
        if url.scheme == "ftp":
            with self._ftp(url) as ftp:
                try:
                    return bool(ftp.nlst(url.path))
                except error_perm as error:
                    if not str(error).startswith("550"):
                        raise
                    return False
        if url.scheme in {"http", "https"}:
            username = self.environment.get("GSMAP_USERNAME", "")
            password = self.environment.get("GSMAP_PASSWORD", "")
            response = self.client.head(
                url.geturl(), auth=(username, password) if username or password else None,
            )
            if response.status_code == 404:
                return False
            response.raise_for_status()
            return True
        raise ValueError("GSMaP archive requires FTP or HTTP(S)")

    def archive_available_for_recovery(self, planned: PlannedWeatherObject) -> bool:
        """Defer supplemental archive retrieval when its endpoint is unavailable."""
        try:
            return self.archive_exists(planned)
        except ARCHIVE_TRANSPORT_ERRORS as error:
            log_archive_deferred(error)
            return False

    def _fetched(self, planned: PlannedWeatherObject, path: Path, url: str) -> FetchedWeatherObject:
        metadata = {"provider": "JAXA", "product": planned.product}
        for key in ("provider_listing_revision", "provider_first_seen_at"):
            value = planned.options.get(key)
            if isinstance(value, str):
                metadata[key] = value
        if planned.options.keys() & TRANSPORT_OPTIONS:
            options = {
                key: val for key, val in planned.options.items() if key not in TRANSPORT_OPTIONS
            }
            planned = planned.model_copy(update={"options": options})
        now = datetime.now(UTC)
        return FetchedWeatherObject(
            planned=planned,
            path=path,
            filename=path.name,
            media_type=self.stream.media_type,
            source_uri=url,
            retrieved_at=now,
            available_at=now,
            provider_metadata=metadata,
        )

    @staticmethod
    def _download_ftp(ftp, url: SplitResult, path: Path) -> str:
        source_path = url.path
        if "*" in source_path:
            matches = ftp.nlst(source_path)
            if len(matches) != 1:
                raise RuntimeError("GSMaP FTP revision wildcard must resolve exactly one file")
            source_path = matches[0]
        with path.open("wb") as destination:
            ftp.retrbinary(f"RETR {source_path}", destination.write)
        return url._replace(path=source_path).geturl()

    def fetch(self, planned: PlannedWeatherObject, target_dir: Path) -> FetchedWeatherObject:
        url = self._url(planned)
        parsed = self._validated_url(url)
        path = target_path(target_dir, planned, self.stream.filename_suffix)
        if parsed.scheme == "ftp":
            with self._ftp(parsed) as ftp:
                url = self._download_ftp(ftp, parsed, path)
        elif parsed.scheme in {"http", "https"}:
            if "*" in parsed.path:
                raise ValueError("GSMaP revision wildcards require an FTP endpoint")
            username = self.environment.get("GSMAP_USERNAME", "")
            password = self.environment.get("GSMAP_PASSWORD", "")
            response = self.client.get(
                url,
                auth=(username, password) if username or password else None,
                follow_redirects=True,
            )
            response.raise_for_status()
            path.write_bytes(response.content)
        else:
            raise ValueError("GSMaP endpoint must use ftp, http, or https")
        return self._fetched(planned, path, url)

    def fetch_many(
        self, planned_objects: Iterable[PlannedWeatherObject], target_dir: Path
    ) -> Iterator[FetchedWeatherObject]:
        """Fetch one mapped batch, reusing a single authenticated FTP session."""
        plans = tuple(planned_objects)
        if not plans:
            return
        requests = [(planned, self._validated_url(self._url(planned))) for planned in plans]
        if any(url.scheme != "ftp" for _, url in requests):
            for planned in plans:
                yield self.fetch(planned, target_dir)
            return
        hosts = {(url.hostname, url.port or 21) for _, url in requests}
        if len(hosts) != 1:
            raise ValueError("one GSMaP FTP batch must use exactly one host")
        with self._ftp(requests[0][1]) as ftp:
            for planned, parsed in requests:
                path = target_path(target_dir, planned, self.stream.filename_suffix)
                url = self._download_ftp(ftp, parsed, path)
                yield self._fetched(planned, path, url)
