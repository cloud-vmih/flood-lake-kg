"""Acquisition and native-grid cropping of the ORNL DAAC HYSOGs250m raster."""

from hashlib import file_digest
from math import isclose
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit
from zipfile import BadZipFile, ZipFile, ZipInfo

import httpx
import numpy as np
import rasterio
from pydantic import Field
from rasterio.errors import RasterioIOError, WindowError
from rasterio.features import geometry_mask, geometry_window
from rasterio.windows import Window
from shapely.geometry import mapping
from shapely.geometry.base import BaseGeometry

from flashflood_data.catalog.models import (
    AssetRecord,
    ImmutableModel,
    RemoteAsset,
    SourceSpec,
    ValidationResult,
)
from flashflood_data.pipelines.static_landing.adapters.base import (
    SourceAdapter,
    SourceConfigurationError,
    SourceContext,
)
from flashflood_data.shared.geospatial.raster import COG_PROFILE
from flashflood_data.storage.atomic import atomic_target
from flashflood_data.storage.http import DownloadFailed, HttpFetcher
from flashflood_data.storage.http.errors import UnexpectedPayload


class HysogsSettings(ImmutableModel):
    doi: str
    archive_url: str
    cache_relative_path: Path
    max_archive_size_bytes: int = Field(gt=0)
    minimum_free_bytes: int = Field(ge=0)
    raster_member: str
    raster_size_bytes: int = Field(gt=0)
    raster_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    width: int = Field(gt=0)
    height: int = Field(gt=0)
    crs: str
    nodata: int
    hsg_codes: dict[int, str]


class HysogsAdapter(SourceAdapter):
    def __init__(self, spec: SourceSpec) -> None:
        super().__init__(spec)
        self.settings = HysogsSettings.model_validate(spec.settings)
        uri = urlsplit(self.settings.archive_url)
        if (
            uri.scheme != "https"
            or uri.netloc != "data.ornldaac.earthdata.nasa.gov"
            or uri.query
            or uri.fragment
        ):
            raise SourceConfigurationError("HYSOGs requires an official ORNL DAAC HTTPS URL")

    def resolve(self, context: SourceContext, available: list[AssetRecord]) -> list[RemoteAsset]:
        return [
            RemoteAsset(
                asset_id=f"{self.spec.source_id}-{self.spec.version}-archive",
                source_id=self.spec.source_id,
                source_version=self.spec.version,
                uri=self.settings.archive_url,
                target_relative_path=self.settings.cache_relative_path,
                media_type="application/zip",
                license_id=self.spec.license_id,
                budget_size_bytes=self.settings.max_archive_size_bytes,
            )
        ]

    def fetch_raw(
        self, fetcher: HttpFetcher, context: SourceContext, remote: RemoteAsset
    ) -> AssetRecord:
        if remote.source_id != self.spec.source_id or remote.uri != self.settings.archive_url:
            raise SourceConfigurationError("HYSOGs fetch requires its configured source URL")
        token = context.environment.earthdata_token
        if token is None or not token.get_secret_value().strip():
            raise DownloadFailed("HYSOGs download requires FLASHFLOOD_EARTHDATA_TOKEN")
        try:
            return fetcher.fetch(
                remote,
                context.run_id,
                headers={"Authorization": f"Bearer {token.get_secret_value().strip()}"},
                validate_payload=lambda path: self.validate_raw(path).passed,
                minimum_free_bytes=self.settings.minimum_free_bytes,
            )
        except UnexpectedPayload:
            raise DownloadFailed("Earthdata did not return a valid HYSOGs ZIP package") from None
        except DownloadFailed as error:
            cause = error.__cause__
            if isinstance(cause, httpx.HTTPStatusError) and cause.response.status_code in {
                401,
                403,
            }:
                raise DownloadFailed("Earthdata rejected the HYSOGs credentials") from None
            raise

    def _member(self, archive: ZipFile) -> ZipInfo:
        rasters = [
            member
            for member in archive.infolist()
            if PurePosixPath(member.filename).suffix.lower() in {".tif", ".tiff"}
            and not member.is_dir()
        ]
        if len(rasters) != 1:
            raise ValueError("HYSOGs ZIP must contain exactly one GeoTIFF")
        member = rasters[0]
        path = PurePosixPath(member.filename)
        if (
            path.name != self.settings.raster_member
            or path.is_absolute()
            or ".." in path.parts
            or "\\" in member.filename
            or member.file_size != self.settings.raster_size_bytes
        ):
            raise ValueError("HYSOGs ZIP raster does not match the release manifest")
        return member

    def _open_raster(self, archive_path: Path, member: str):
        source = rasterio.open(f"/vsizip/{{{archive_path.resolve()}}}/{member}")
        transform = source.transform
        if (
            source.driver != "GTiff"
            or source.count != 1
            or source.dtypes != ("uint8",)
            or source.crs is None
            or source.crs.to_string() != self.settings.crs
            or source.nodata != self.settings.nodata
            or source.width != self.settings.width
            or source.height != self.settings.height
            or transform.b != 0
            or transform.d != 0
            # ORNL stores the nominal 1/480° step rounded to nine decimal places.
            or not isclose(transform.a, 1 / 480, rel_tol=0, abs_tol=5e-10)
            or not isclose(transform.e, -1 / 480, rel_tol=0, abs_tol=5e-10)
        ):
            source.close()
            raise ValueError("HYSOGs raster header differs from the published native grid")
        return source

    def validate_raw(self, path: Path) -> ValidationResult:
        """Verify the exact TIFF against the NASA CMR granule before adopting a ZIP."""
        try:
            if not 0 < path.stat().st_size <= self.settings.max_archive_size_bytes:
                raise ValueError("HYSOGs ZIP exceeds the configured size limit")
            with ZipFile(path) as archive:
                member = self._member(archive)
                with archive.open(member) as raster_bytes:
                    if (
                        file_digest(raster_bytes, "sha256").hexdigest()
                        != self.settings.raster_sha256
                    ):
                        raise ValueError("HYSOGs TIFF checksum mismatch")
            with self._open_raster(path, member.filename):
                pass
        except (BadZipFile, OSError, RasterioIOError, RuntimeError, ValueError):
            return ValidationResult(passed=False, checks={"hysogs_archive_valid": False})
        return ValidationResult(passed=True, checks={"hysogs_archive_valid": True})

    def crop(self, archive_path: Path, geometry: BaseGeometry, output: Path) -> str:
        """Mask to the environmental AOI without rewriting any retained soil classes."""
        with ZipFile(archive_path) as archive:
            member = self._member(archive).filename
        shape = mapping(geometry)
        with self._open_raster(archive_path, member) as source:
            try:
                window = geometry_window(source, [shape])
            except WindowError:
                raise ValueError("environmental AOI does not intersect HYSOGs coverage") from None
            profile = {
                **COG_PROFILE,
                "width": int(window.width),
                "height": int(window.height),
                "count": 1,
                "crs": source.crs,
                "dtype": source.dtypes[0],
                "nodata": source.nodata,
                "transform": source.window_transform(window),
            }
            has_data = False
            nodata = self.settings.nodata
            codes = tuple(self.settings.hsg_codes) + (nodata,)
            with atomic_target(output) as partial, rasterio.open(partial, "w", **profile) as dest:
                for _, block in dest.block_windows(1):
                    source_block = Window(
                        window.col_off + block.col_off,
                        window.row_off + block.row_off,
                        block.width,
                        block.height,
                    )
                    values = source.read(1, window=source_block, masked=True).filled(nodata)
                    outside = geometry_mask(
                        [shape],
                        out_shape=values.shape,
                        transform=source.window_transform(source_block),
                        all_touched=True,
                    )
                    values[outside] = nodata
                    if not np.isin(values, codes).all():
                        raise ValueError("HYSOGs crop contains an unsupported soil group code")
                    has_data |= bool(np.any(values != nodata))
                    dest.write(values, 1, window=block)
                if not has_data:
                    raise ValueError("environmental AOI contains no valid HYSOGs cells")
        return member

    def harmonize(self, context: SourceContext, assets: list[AssetRecord]) -> list[AssetRecord]:
        return []
