import httpx
import pytest

from tools.smoke.dashboard_performance import collect, local_origin


def test_benchmark_separates_warmups_and_counts_http_failures():
    statuses = iter([200, 200, 503, 200])
    stamps = iter([0, 1, 2, 3, 4, 6, 7, 10])

    with httpx.Client(
        base_url="http://127.0.0.1:8097",
        transport=httpx.MockTransport(lambda request: httpx.Response(
            next(statuses), json={"status": "PUBLISHED", "values": {"basin": 0}},
        )),
    ) as client:
        result = collect(
            client, "/api/v1/public/rain", {"scope_id": "test"},
            samples=3, warmups=1, clock=lambda: next(stamps),
        )

    assert result["successes"] == 2 and result["errors"] == 1
    assert result["http_status_counts"] == {"200": 2, "503": 1}
    assert result["first_ms"] == 1000
    assert result["p50_ms"] == 2000 and result["p95_ms"] == 3000
    assert result["body_bytes_total"] > 0


@pytest.mark.parametrize("value", [
    "https://example.com", "http://user@localhost", "http://127.0.0.1/redirect",
    "http://localhost?url=example.com",
])
def test_benchmark_only_accepts_loopback_origins(value):
    with pytest.raises(ValueError):
        local_origin(value)
