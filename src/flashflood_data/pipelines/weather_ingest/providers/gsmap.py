"""GSMaP Standard and Gauge NOW file acquisition."""

import errno
import logging
import os
from collections.abc import Iterable, Iterator, Mapping
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from ftplib import FTP, all_errors, error_perm, error_temp
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath
from socket import gaierror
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
_LOG = logging.getLogger(__name__)


class _DirectoryLinks(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.filenames: list[str] = []

    def handle_starttag(self, tag, attrs) -> None:
        href = dict(attrs).get("href")
        if tag == "a" and href and "/" not in href:
            self.filenames.append(href)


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
        if not template and (base := self._fallback_base):
            return (
                f"{base}/now/half_hour_G/{{year}}/{{month}}/{{day}}/"
                "gsmap_gauge_now.{year}{month}{day}.{hour}{minute}.dat.gz"
            )
        if not template:
            raise RuntimeError(f"missing endpoint environment: {self.stream.endpoint_env}")
        return template

    @property
    def _fallback_base(self) -> str | None:
        return self.stream.https_fallback_base if self.stream.stream_id == "gauge_now" else None

    def _fallback_listing(self) -> SplitResult | None:
        if base := self._fallback_base:
            return urlsplit(f"{base}/now/latest")
        return None

    def _fallback_url(self, planned: PlannedWeatherObject, primary: SplitResult) -> str:
        base = self._fallback_base
        if planned.options.get("provider_asset_url"):
            return f"{base}/now/latest/{PurePosixPath(primary.path).name}"
        return self._fallback_archive_url(planned)

    def _fallback_archive_url(self, planned: PlannedWeatherObject) -> str:
        base = self._fallback_base
        start = planned.window.start.astimezone(UTC)
        return f"{base}/now/half_hour_G/{start:%Y/%m/%d}/gsmap_gauge_now.{start:%Y%m%d.%H%M}.dat.gz"

    @staticmethod
    def _ftp_unavailable(error: Exception) -> bool:
        if isinstance(error, error_perm):
            return str(error)[:3] in {"530", "550"}
        return isinstance(error, (ConnectionError, TimeoutError, EOFError, gaierror, error_temp)) or (
            isinstance(error, OSError)
            and error.errno in {errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENETDOWN}
        )

    def _now_directory(self) -> SplitResult:
        if self.stream.stream_id != "gauge_now":
            raise ValueError("the GSMaP NOW listing requires the Gauge NOW stream")
        configured = self.environment.get(_LISTING_URL_ENV)
        if configured:
            listing = urlsplit(configured)
        else:
            archive = urlsplit(self._archive_template())
            prefix, separator, _ = archive.path.partition("/now/half_hour_G/")
            if not separator:
                raise ValueError(f"{_LISTING_URL_ENV} is required for this GSMaP archive URL")
            listing = archive._replace(path=f"{prefix}/now/latest")
        directory = listing.path.rstrip("/")
        if (
            listing.scheme not in {"ftp", "https"}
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
                "GSMaP NOW listing requires an absolute, credential-free FTP or HTTPS directory"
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

    def _ftp_listing(self, listing: SplitResult) -> list[tuple[str, dict]]:
        with self._ftp(listing) as ftp:
            try:
                return list(ftp.mlsd(listing.path))
            except error_perm as error:
                if str(error)[:3] not in {"500", "501", "502", "504"}:
                    raise
                return [(name, {}) for name in ftp.nlst(listing.path)]

    def _https_listing(self, listing: SplitResult) -> list[tuple[str, dict]]:
        response = self.client.get(listing.geturl() + "/", auth=None, follow_redirects=False)
        response.raise_for_status()
        links = _DirectoryLinks()
        links.feed(response.text)
        return [(name, {}) for name in links.filenames]

    def list_now_windows(self) -> tuple[GsmapNowAsset, ...]:
        """List currently downloadable Gauge NOW files without retrieving the payloads."""
        listing = self._now_directory()
        if listing.scheme == "ftp":
            try:
                entries = self._ftp_listing(listing)
            except all_errors as error:
                fallback = self._fallback_listing()
                if fallback is None or not self._ftp_unavailable(error):
                    raise
                listing = fallback
                _LOG.info("Using GSMaP NOW HTTPS listing after FTP error: %s", type(error).__name__)
                entries = self._https_listing(listing)
        else:
            entries = self._https_listing(listing)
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
            if isinstance(direct_url, str):
                name = PurePosixPath(urlsplit(direct_url).path).name
                for listing in (self._now_directory(), self._fallback_listing()):
                    if listing is None:
                        continue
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
            try:
                with self._ftp(url) as ftp:
                    if ftp.nlst(url.path):
                        return True
            except all_errors as error:
                missing = isinstance(error, error_perm) and str(error).startswith("550")
                if not missing and (not self._fallback_base or not self._ftp_unavailable(error)):
                    raise
            if self._fallback_base:
                return self._http_exists(self._fallback_url(planned, url), anonymous=True)
            return False
        if url.scheme in {"http", "https"}:
            return self._http_exists(url.geturl(), anonymous=self._is_public_https(planned, url))
        raise ValueError("GSMaP archive requires FTP or HTTP(S)")

    def _is_public_https(self, planned: PlannedWeatherObject, url: SplitResult) -> bool:
        return url.scheme == "https" and self.stream.stream_id == "gauge_now" and (
            bool(planned.options.get("provider_asset_url"))
            or bool(self._fallback_base and url.geturl().startswith(self._fallback_base + "/"))
        )

    def _http_auth(self, anonymous: bool) -> tuple[str, str] | None:
        if anonymous:
            return None
        username = self.environment.get("GSMAP_USERNAME", "")
        password = self.environment.get("GSMAP_PASSWORD", "")
        return (username, password) if username or password else None

    def _http_exists(self, url: str, *, anonymous: bool) -> bool:
        response = self.client.head(url, auth=self._http_auth(anonymous))
        if response.status_code == 404:
            return False
        response.raise_for_status()
        return True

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

    def _fetch_http(
        self, planned: PlannedWeatherObject, url: str, target_dir: Path, *, anonymous: bool,
    ) -> FetchedWeatherObject:
        if "*" in urlsplit(url).path:
            raise ValueError("GSMaP revision wildcards require an FTP endpoint")
        path = target_path(target_dir, planned, self.stream.filename_suffix)
        listed_url = url
        if anonymous and self._fallback_base and url.startswith(f"{self._fallback_base}/now/latest/"):
            # The temporary mirror lists named links in latest/, while the dated
            # archive serves the actual gzip using the start time alone.
            url = self._fallback_archive_url(planned)
        response = self.client.get(url, auth=self._http_auth(anonymous), follow_redirects=not anonymous)
        if url != listed_url and response.status_code == 404:
            url = listed_url
            response = self.client.get(url, auth=None, follow_redirects=False)
        response.raise_for_status()
        path.write_bytes(response.content)
        return self._fetched(planned, path, url)

    def fetch(self, planned: PlannedWeatherObject, target_dir: Path) -> FetchedWeatherObject:
        with closing(self.fetch_many((planned,), target_dir)) as results:
            return next(results)

    def _fetch_ftp_batch(self, requests, target_dir):
        hosts = {(url.hostname, url.port or 21) for _, url in requests}
        if len(hosts) != 1:
            raise ValueError("one GSMaP FTP batch must use exactly one host")
        downloaded = 0
        try:
            with self._ftp(requests[0][1]) as ftp:
                for planned, parsed in requests:
                    path = target_path(target_dir, planned, self.stream.filename_suffix)
                    url = self._download_ftp(ftp, parsed, path)
                    downloaded += 1
                    yield self._fetched(planned, path, url)
        except all_errors as error:
            if not self._fallback_base or not self._ftp_unavailable(error):
                raise
            _LOG.info("Using GSMaP NOW HTTPS for remaining batch after FTP error: %s", type(error).__name__)
            for planned, parsed in requests[downloaded:]:
                # An FTP listing revision does not describe the HTTPS copy.
                options = {key: value for key, value in planned.options.items()
                           if key != "provider_listing_revision"}
                yield self._fetch_http(
                    planned.model_copy(update={"options": options}),
                    self._fallback_url(planned, parsed), target_dir, anonymous=True,
                )

    def fetch_many(
        self, planned_objects: Iterable[PlannedWeatherObject], target_dir: Path
    ) -> Iterator[FetchedWeatherObject]:
        """Fetch one mapped batch, reusing a single authenticated FTP session."""
        plans = tuple(planned_objects)
        if not plans:
            return
        requests = [(planned, self._validated_url(self._url(planned))) for planned in plans]
        if all(url.scheme == "ftp" for _, url in requests):
            yield from self._fetch_ftp_batch(requests, target_dir)
            return
        for planned, url in requests:
            if url.scheme == "ftp":
                yield from self._fetch_ftp_batch([(planned, url)], target_dir)
            elif url.scheme in {"http", "https"}:
                yield self._fetch_http(
                    planned, url.geturl(), target_dir, anonymous=self._is_public_https(planned, url),
                )
            else:
                raise ValueError("GSMaP endpoint must use ftp, http, or https")
