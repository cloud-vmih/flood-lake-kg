"""Checksum-pinned official HydroSHEDS direction archive acquisition."""

from pathlib import Path
from zipfile import BadZipFile

from flashflood_data.catalog.models import RemoteAsset, ValidationResult
from flashflood_data.pipelines.static_landing.adapters.base import (
    SourceAdapter,
    SourceConfigurationError,
)
from flashflood_data.shared.geospatial.hydrosheds import (
    SOURCE_ID,
    SOURCE_URL,
    SOURCE_VERSION,
    validate_direction_archive,
)


class HydroShedsDirectionAdapter(SourceAdapter):
    def resolve(self, context, available):
        checksum = self.spec.settings.get('expected_checksum')
        size = self.spec.settings.get('expected_size')
        if (self.spec.source_id != SOURCE_ID or self.spec.version != SOURCE_VERSION
                or not isinstance(checksum, str) or len(checksum) != 64
                or any(char not in '0123456789abcdef' for char in checksum)
                or type(size) is not int or size <= 0):
            raise SourceConfigurationError('HydroSHEDS DIR requires an explicit version, checksum and size pin')
        return [RemoteAsset(
            asset_id=f'{SOURCE_ID}-{SOURCE_VERSION}-asia', source_id=SOURCE_ID, source_version=SOURCE_VERSION,
            uri=SOURCE_URL, target_relative_path=Path('raw') / SOURCE_ID / 'hyd_as_dir_15s.zip',
            media_type='application/zip', license_id=self.spec.license_id,
            expected_size=size, budget_size_bytes=size, expected_checksum=checksum,
        )]

    def validate_raw(self, path):
        try:
            metrics = validate_direction_archive(path)
        except (OSError, ValueError, RuntimeError, BadZipFile):
            return ValidationResult(passed=False, checks={'native_direction_archive_valid': False})
        return ValidationResult(passed=True, checks={'native_direction_archive_valid': True}, metrics=metrics)

    def harmonize(self, context, assets):
        # The source archive is immutable; categorical directions are not resampled.
        return []
