"""Adopt and crop the pinned UNEP-WCMC 2002 mountain class raster."""

import re
from pathlib import Path

import numpy as np
import rasterio
from pydantic import BaseModel, ConfigDict, HttpUrl, field_validator
from rasterio.errors import WindowError
from rasterio.features import geometry_mask, geometry_window
from rasterio.warp import transform_geom
from rasterio.windows import Window
from shapely.geometry import mapping
from shapely.geometry.base import BaseGeometry

from flashflood_data.catalog.models import AssetRecord, RemoteAsset, SourceSpec, ValidationResult
from flashflood_data.pipelines.static_landing.adapters.base import SourceAdapter, SourceContext
from flashflood_data.shared.geospatial.raster import COG_PROFILE
from flashflood_data.storage.atomic import atomic_target

SOURCE_ID = "unep_wcmc_mountain_class_2002"


class MountainClassSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    source_url: HttpUrl
    staged_relative_path: Path
    class_codes: dict[int, str]

    @field_validator("staged_relative_path")
    @classmethod
    def raw_geotiff(cls, path: Path) -> Path:
        if not path.is_relative_to("raw") or ".." in path.parts or path.suffix != ".tif":
            raise ValueError("mountain class staged path must be a GeoTIFF under raw")
        return path

    @field_validator("class_codes")
    @classmethod
    def known_codes(cls, values: dict[int, str]) -> dict[int, str]:
        if set(values) != set(range(8)) or values[0] != "outside_mountains":
            raise ValueError("mountain classes require code 0 for non-mountain and codes 1–7")
        return values


class MountainClassAdapter(SourceAdapter):
    def __init__(self, spec: SourceSpec) -> None:
        super().__init__(spec)
        self.settings = MountainClassSettings.model_validate(spec.settings)

    def resolve(self, context: SourceContext, available: list[AssetRecord]) -> list[RemoteAsset]:
        from flashflood_data.pipelines.static_landing.acquisition import SourcePreconditionError

        relative = self.settings.staged_relative_path
        target = context.paths.dataset / relative
        sidecar = target.with_suffix(".tif.sha256")
        if not target.is_file() or not sidecar.is_file():
            raise SourcePreconditionError("mountain_class_staged_geotiff_or_sha256_missing")
        digest = sidecar.read_text(encoding="utf-8").split()
        if not digest or not re.fullmatch(r"[a-fA-F0-9]{64}", digest[0]):
            raise SourcePreconditionError("mountain_class_staged_sha256_invalid")
        checksum = digest[0].lower()
        return [RemoteAsset(
            asset_id=f"{self.spec.source_id}-{checksum}",
            source_id=self.spec.source_id,
            source_version=self.spec.version,
            uri=str(self.settings.source_url),
            target_relative_path=relative,
            media_type="image/tiff",
            license_id=self.spec.license_id,
            expected_checksum=checksum,
            expected_size=target.stat().st_size,
        )]

    def fetch_raw(self, fetcher, context, remote):
        from flashflood_data.pipelines.static_landing.acquisition import SourcePreconditionError

        raise SourcePreconditionError("mountain_class_staged_geotiff_or_sha256_mismatch")

    def _validate_header(self, raster) -> None:
        if (
            raster.driver != "GTiff"
            or raster.count != 1
            or raster.crs is None
            or np.dtype(raster.dtypes[0]).kind not in "ui"
            or raster.nodata in self.settings.class_codes
        ):
            raise ValueError("mountain class requires a CRS, one integer band and distinct NoData")

    def validate_raw(self, path: Path) -> ValidationResult:
        try:
            with rasterio.open(path) as raster:
                self._validate_header(raster)
        except (OSError, ValueError):
            return ValidationResult(passed=False, checks={"mountain_geotiff_header": False})
        return ValidationResult(passed=True, checks={"mountain_geotiff_header": True})

    def crop(self, path: Path, geometry: BaseGeometry, output: Path) -> dict[str, object]:
        """Copy the retained cells on the original grid and preserve the raster mask."""
        with rasterio.open(path) as source:
            self._validate_header(source)
            shape = transform_geom("EPSG:4326", source.crs, mapping(geometry))
            try:
                window = geometry_window(source, [shape])
            except WindowError as error:
                raise ValueError("routing AOI does not intersect mountain class coverage") from error
            profile = {
                **COG_PROFILE,
                "driver": "GTiff",
                "width": int(window.width),
                "height": int(window.height),
                "count": 1,
                "crs": source.crs,
                "dtype": source.dtypes[0],
                "nodata": source.nodata,
                "transform": source.window_transform(window),
            }
            has_data = False
            with (
                rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True),
                atomic_target(output) as partial,
                rasterio.open(partial, "w", **profile) as dest,
            ):
                for _, block in dest.block_windows(1):
                    source_block = Window(
                        window.col_off + block.col_off, window.row_off + block.row_off,
                        block.width, block.height,
                    )
                    values = source.read(1, window=source_block, masked=True)
                    valid = ~np.ma.getmaskarray(values) & ~geometry_mask(
                        [shape],
                        out_shape=values.shape,
                        transform=source.window_transform(source_block),
                        all_touched=True,
                    )
                    if not np.isin(values.data[valid], tuple(self.settings.class_codes)).all():
                        raise ValueError("mountain raster contains an undocumented class code")
                    if source.nodata is not None:
                        values.data[~valid] = source.nodata
                    dest.write(values.data, 1, window=block)
                    dest.write_mask(valid, window=block)
                    has_data |= bool(valid.any())
                if not has_data:
                    raise ValueError("routing AOI has no valid mountain class cells")
            return {
                "crs": source.crs.to_string(),
                "nodata": source.nodata,
                "class_codes": self.settings.class_codes,
            }

    def harmonize(self, context: SourceContext, assets: list[AssetRecord]) -> list[AssetRecord]:
        return []
