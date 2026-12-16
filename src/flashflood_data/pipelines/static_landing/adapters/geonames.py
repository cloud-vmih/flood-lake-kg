"""Land a versioned GeoNames country dump through the shared fetcher."""

from pathlib import Path
from zipfile import BadZipFile, ZipFile

from flashflood_data.catalog.models import RemoteAsset, ValidationResult
from flashflood_data.pipelines.static_landing.adapters.base import SourceAdapter

MAX_MEMBER_BYTES = 64 * 1024 * 1024


def country_member(archive: ZipFile):
    members = [member for member in archive.infolist() if member.filename == "VN.txt"]
    if len(members) != 1 or not 0 < members[0].file_size <= MAX_MEMBER_BYTES:
        raise ValueError("expected one bounded GeoNames VN.txt member")
    return members[0]


class GeoNamesAdapter(SourceAdapter):
    def resolve(self, context, available):
        version = self.spec.version
        return [
            RemoteAsset(
                asset_id=f"geonames-vnm-vn-zip-{version}",
                source_id=self.spec.source_id,
                source_version=version,
                uri=str(self.spec.settings["archive_url"]),
                target_relative_path=Path("raw/geonames") / version / "VN.zip",
                media_type="application/zip",
                license_id=self.spec.license_id,
                budget_size_bytes=16 * 1024 * 1024,
            )
        ]

    def validate_raw(self, path: Path) -> ValidationResult:
        try:
            with ZipFile(path) as archive, archive.open(country_member(archive)) as stream:
                while stream.read(1024 * 1024):
                    pass
        except (BadZipFile, OSError, ValueError, RuntimeError, NotImplementedError):
            return ValidationResult(passed=False, checks={"geonames_archive_readable": False})
        return ValidationResult(passed=True, checks={"geonames_archive_readable": True})

    def harmonize(self, context, assets):
        return []
