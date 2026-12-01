"""Pure Python checks for safe geometry framing before Sedona parsing."""

import struct

import pytest

from flashflood_data.pipelines.silver_facilities.transform import _wkb_is_well_formed


def point_wkb(x: float, y: float) -> bytes:
    return struct.pack("<BIdd", 1, 1, x, y)


def polygon_wkb() -> bytes:
    ring = [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]
    return (
        struct.pack("<BII", 1, 3, 1)
        + struct.pack("<I", len(ring))
        + b"".join(struct.pack("<dd", x, y) for x, y in ring)
    )


@pytest.mark.parametrize("value", [None, b"", b"\x01", b"\x03" + b"\x00" * 40])
def test_malformed_or_unsupported_wkb_is_rejected(value: bytes | None) -> None:
    assert _wkb_is_well_formed(value) is False


def test_wkb_parser_accepts_points_and_polygons_and_rejects_trailing_bytes() -> None:
    assert _wkb_is_well_formed(point_wkb(1.0, 2.0)) is True
    polygon = polygon_wkb()
    assert _wkb_is_well_formed(polygon) is True
    assert _wkb_is_well_formed(polygon + b"extra") is False
