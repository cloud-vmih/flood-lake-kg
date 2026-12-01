"""HTTP bytes and per-host pacing must survive interleaved seed URLs."""

import gzip
from email.message import Message
from types import SimpleNamespace

from flashflood_data.news import fetcher


def test_gzip_response_retains_exact_wire_body_and_redirect_url(monkeypatch):
    wire = gzip.compress("<article>Lũ tại Sơn La</article>".encode())
    headers = Message()
    headers["Content-Type"] = "text/html; charset=utf-8"
    headers["Content-Encoding"] = "gzip"

    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def read(self):
            return wire

        def geturl(self):
            return "https://example.org/final"

    response = Response()
    response.headers = headers
    monkeypatch.setattr(fetcher.urllib.request, "urlopen", lambda *a, **k: response)
    found = fetcher.fetch("https://example.org/start", retries=1)
    assert found.ok and found.body == wire and "Lũ tại Sơn La" in found.html
    assert found.final_url == "https://example.org/final" and found.content_encoding == "gzip"


def test_interleaving_other_hosts_does_not_bypass_pacing(monkeypatch):
    clock = [0.0]
    sleeps = []
    monkeypatch.setattr(fetcher.time, "monotonic", lambda: clock[0])

    def sleep(duration):
        sleeps.append(duration)
        clock[0] += duration

    monkeypatch.setattr(fetcher.time, "sleep", sleep)
    monkeypatch.setattr(fetcher, "fetch", lambda *a, **k: SimpleNamespace(ok=True))
    client = fetcher.PoliteFetcher(min_interval_s=2)
    client.get("https://a.example/first")
    client.get("https://b.example/first")
    client.get("https://a.example/second")
    assert sleeps == [2.0]
