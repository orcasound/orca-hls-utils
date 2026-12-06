"""
Tests for scraper.download_from_url, run against a local HTTP server.
"""

import http.server
import threading
import time

import pytest
import requests

from orca_hls_utils import scraper

BODY = b"\x47" * 4096


class _Handler(http.server.BaseHTTPRequestHandler):
    release = None

    def do_GET(self):
        if self.path.endswith("missing.ts"):
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(BODY)))
        self.end_headers()
        if self.path.endswith("stall.ts"):
            # Send part of the body, then stop without closing the
            # connection.
            self.wfile.write(BODY[:100])
            self.wfile.flush()
            self.release.wait()
            return
        self.wfile.write(BODY)

    def log_message(self, format, *args):
        pass


@pytest.fixture
def server():
    release = threading.Event()
    handler = type("Handler", (_Handler,), {"release": release})
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    srv.daemon_threads = True
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    yield "http://127.0.0.1:{}".format(srv.server_address[1])
    release.set()
    srv.shutdown()
    srv.server_close()


def test_download_from_url_writes_file(server, tmp_path):
    scraper.download_from_url(server + "/ok.ts", str(tmp_path))

    assert (tmp_path / "ok.ts").read_bytes() == BODY
    assert [p.name for p in tmp_path.iterdir()] == ["ok.ts"]


def test_download_from_url_skips_existing_file(server, tmp_path):
    (tmp_path / "ok.ts").write_bytes(b"existing")

    scraper.download_from_url(server + "/ok.ts", str(tmp_path))

    assert (tmp_path / "ok.ts").read_bytes() == b"existing"


def test_download_from_url_times_out_when_server_stalls(server, tmp_path):
    start = time.monotonic()
    with pytest.raises(requests.exceptions.RequestException):
        scraper.download_from_url(
            server + "/stall.ts", str(tmp_path), timeout=(5, 0.5)
        )

    assert time.monotonic() - start < 5
    # No partial file is left behind to be skipped as "already exists".
    assert list(tmp_path.iterdir()) == []


def test_download_from_url_raises_on_http_error(server, tmp_path):
    with pytest.raises(requests.exceptions.HTTPError):
        scraper.download_from_url(server + "/missing.ts", str(tmp_path))

    assert list(tmp_path.iterdir()) == []
