import httpx
import numpy as np
import pytest

from tools.calibration.probe_noaa_surface_flux import hourly_runoff, read_message

INDEX = (
    "43:10:d=2025072612:PRATE:surface:0-3 hour ave fcst:\n"
    "44:40:d=2025072612:SSRUN:surface:0-3 hour acc fcst:\n"
    "45:52:d=2025072612:WATR:surface:0-3 hour acc fcst:\n"
)


@pytest.mark.parametrize("status", [206, 200])
def test_probe_reads_only_the_indexed_grib_message(status):
    def respond(request):
        assert request.headers["Range"] == "bytes=40-51"
        return httpx.Response(status, content=b"GRIBdata7777", headers={"Content-Range": "bytes 40-51/90"})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        if status == 200:
            with pytest.raises(ValueError, match="HTTP 206"):
                read_message(client, "https://example.test/sample", INDEX, "SSRUN", "surface")
        else:
            data = read_message(client, "https://example.test/sample", INDEX, "SSRUN", "surface")
            assert data == b"GRIBdata7777"


def test_hourly_runoff_keeps_accumulation_reset_and_rejects_negative_deltas():
    records = {
        4: ((0, 4), np.array([2.0, 4.0, np.nan])),
        5: ((0, 5), np.array([4.0, 3.0, 3.0])),
        6: ((0, 6), np.array([5.0, 5.0, 4.0])),
        7: ((6, 7), np.array([0.4, 0.0, 1.0])),
        9: ((6, 9), np.array([0.5, 0.0, 1.1])),
    }

    np.testing.assert_allclose(hourly_runoff(records, 5), [2.0, np.nan, np.nan])
    np.testing.assert_allclose(hourly_runoff(records, 7), [0.4, 0.0, 1.0])
    with pytest.raises(ValueError, match="preceding"):
        hourly_runoff(records, 9)
