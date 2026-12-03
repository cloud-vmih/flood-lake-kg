from datetime import UTC, datetime
from ftplib import error_perm
from pathlib import Path

import pytest

from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.planner import plan_expected_objects
from flashflood_data.pipelines.weather_ingest.providers.gsmap import GsmapProvider

ROOT = Path(__file__).resolve().parents[4]
ARCHIVE = (
    "ftp://example.test/now/half_hour_G/{year}/{month}/{day}/"
    "gsmap_gauge_now.{year}{month}{day}.{hour}{minute}.dat.gz"
)


class ListingFtp:
    def __init__(self, listing):
        self.listing = listing
        self.commands = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def login(self, username, password):
        assert (username, password) == ("test-user", "test-password")

    def mlsd(self, directory):
        self.commands.append(("MLSD", directory))
        if isinstance(self.listing, Exception):
            raise self.listing
        return self.listing

    def nlst(self, directory):
        self.commands.append(("NLST", directory))
        return [f"{directory}/gsmap_gauge_now.20261202.2230.dat.gz"]

    def retrbinary(self, command, write):
        self.commands.append(("RETR", command))
        write(b"gzip fixture")


def _provider(ftp, **environment):
    config = load_weather_config(ROOT / "config/pipelines/weather/gsmap_now.yaml")
    return GsmapProvider(
        config,
        config.streams[0],
        environment={
            "GSMAP_NOW_URL_TEMPLATE": ARCHIVE,
            "GSMAP_USERNAME": "test-user",
            "GSMAP_PASSWORD": "test-password",
            **environment,
        },
        ftp_factory=lambda host: ftp,
    )


def test_latest_listing_normalizes_gauge_windows_at_midnight():
    ftp = ListingFtp(
        [
            ("gsmap_gauge_now.20261202.2330_0030.dat.gz", {"modify": "20261203003500"}),
            ("gsmap_gauge_now.20261202.2330.dat.gz", {"modify": "20261203003500"}),
            ("gsmap_gauge_now.20261202.2300.dat", {"type": "OS.unix=slink"}),
            ("gsmap_gauge_now.20261202.2200_2330.dat.gz", {}),
            ("gsmap_now.20261202.2330_0030.dat.gz", {}),
            ("gsmap_gauge_now.20261131.2330_0030.dat.gz", {}),
            ("gsmap_gauge_now.20261202.2320_0020.dat.gz", {}),
            ("gsmap_gauge_now.20261202.2230_2330.dat.gz", {"type": "dir"}),
        ]
    )
    provider = _provider(ftp)

    assets = provider.list_now_windows()

    assert [(item.window.start, item.window.end) for item in assets] == [
        (datetime(2026, 12, 2, 23, tzinfo=UTC), datetime(2026, 12, 3, tzinfo=UTC)),
        (
            datetime(2026, 12, 2, 23, 30, tzinfo=UTC),
            datetime(2026, 12, 3, 0, 30, tzinfo=UTC),
        ),
    ]
    assert (
        assets[1].url == "ftp://example.test/now/latest/gsmap_gauge_now.20261202.2330_0030.dat.gz"
    )
    assert ftp.commands == [("MLSD", "/now/latest")]


def test_latest_listing_uses_nlst_only_when_mlsd_is_unsupported():
    ftp = ListingFtp(error_perm("502 MLSD not supported"))
    provider = _provider(ftp, GSMAP_NOW_LATEST_URL="ftp://example.test/custom/latest/")

    result = provider.list_now_windows()

    assert len(result) == 1
    assert result[0].url == "ftp://example.test/custom/latest/gsmap_gauge_now.20261202.2230.dat.gz"
    assert result[0].revision is None
    assert ftp.commands == [("MLSD", "/custom/latest"), ("NLST", "/custom/latest")]

    denied = ListingFtp(error_perm("530 Access denied"))
    with pytest.raises(error_perm, match="530"):
        _provider(denied).list_now_windows()
    assert denied.commands == [("MLSD", "/now/latest")]


def test_now_selection_skips_published_files_but_prioritizes_latest_gap():
    from flashflood_data.pipelines.weather_ingest.gsmap_live import select_now_windows

    provider = _provider(
        ListingFtp(
            [
                ("gsmap_gauge_now.20261202.2200.dat.gz", {}),
                ("gsmap_gauge_now.20261202.2230.dat.gz", {"modify": "20261202233500"}),
                ("gsmap_gauge_now.20261202.2300.dat.gz", {"modify": "20261203000500"}),
                ("gsmap_gauge_now.20261202.2330.dat.gz", {"modify": "20261203003500"}),
                ("gsmap_gauge_now.20261203.0000.dat.gz", {"modify": "20261203010500"}),
            ]
        )
    )
    old, gap, committed, revision, _future = provider.list_now_windows()

    selected = select_now_windows(
        (old, gap, committed, revision, _future),
        {committed.window.end: committed.revision, revision.window.end: "previous"},
        expected_end=datetime(2026, 12, 3, 0, 30, tzinfo=UTC),
        start_at=datetime(2026, 12, 2, 22, 30, tzinfo=UTC),
        limit=2,
    )

    assert [asset.filename for asset in selected] == [revision.filename, gap.filename]


@pytest.mark.parametrize("batch", [False, True])
def test_latest_endpoint_leaves_immutable_request_identity_unchanged(tmp_path, batch):
    ftp = ListingFtp([("gsmap_gauge_now.20261202.2330_0030.dat.gz", {"modify": "20261203003500"})])
    provider = _provider(ftp)
    [asset] = provider.list_now_windows()
    [archive_plan] = plan_expected_objects(
        source_id="gsmap",
        source_version="v8",
        spatial_scope_id="sonla",
        stream=provider.stream,
        start=asset.window.start,
        end=asset.window.end,
    )
    live = archive_plan.model_copy(
        update={
            "options": {
                **archive_plan.options,
                "provider_asset_url": asset.url,
                "provider_listing_revision": asset.revision,
                "provider_first_seen_at": "2026-12-03T00:36:00Z",
            }
        }
    )

    fetched = (
        next(provider.fetch_many([live], tmp_path)) if batch else provider.fetch(live, tmp_path)
    )

    assert fetched.planned == archive_plan
    assert fetched.path.read_bytes() == b"gzip fixture"
    assert fetched.source_uri == asset.url
    assert fetched.provider_metadata["provider_listing_revision"] == asset.revision
    assert fetched.provider_metadata["provider_first_seen_at"] == "2026-12-03T00:36:00Z"
    assert ftp.commands[-1] == ("RETR", f"RETR /now/latest/{asset.filename}")

    redirected = live.model_copy(
        update={
            "options": {
                **live.options,
                "provider_asset_url": asset.url.replace("example.test", "other.test"),
            }
        }
    )
    with pytest.raises(ValueError, match="listing"):
        provider.fetch(redirected, tmp_path)
