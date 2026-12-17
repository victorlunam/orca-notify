"""Sender against the real urllib machinery with a fake https handler (no network)."""

from __future__ import annotations

import email.message
import io
import logging
import urllib.error
import urllib.request
import urllib.response
from typing import Any

import pytest

from orca_notify.config import ConfigError
from orca_notify.outbox import Delivery
from orca_notify.sender import WebhookSender, classify, delivery_signature, encode, make_opener

URL = "https://hooks.example.com/webhook"
KEY = "test-key-0123456789abcdef"


class FakeHTTPS(urllib.request.BaseHandler):
    handler_order = 100  # runs before the default HTTPSHandler; no network is touched

    def __init__(self, status: int = 200, exc: BaseException | None = None,
                 location: str | None = None) -> None:
        super().__init__()
        self.status = status
        self.exc = exc
        self.location = location
        self.requests: list[urllib.request.Request] = []
        self.timeouts: list[float | None] = []

    def https_open(self, req: urllib.request.Request) -> urllib.response.addinfourl:
        self.requests.append(req)
        self.timeouts.append(req.timeout)
        if self.exc is not None:
            raise self.exc
        headers = email.message.Message()
        if self.location:
            headers["Location"] = self.location
        resp = urllib.response.addinfourl(io.BytesIO(b"body"), headers, req.full_url, self.status)
        setattr(resp, "msg", "fake")  # noqa: B010  (HTTPErrorProcessor reads .msg)
        return resp


def sender(handler: FakeHTTPS) -> WebhookSender:
    opener = make_opener(handler)
    return WebhookSender(URL, KEY, opener=opener)


PAYLOAD: dict[str, object] = {"event_id": "0123456789abcdef", "event_kind": "finished"}


def test_hmac_signs_raw_body_and_omits_bearer() -> None:
    handler = FakeHTTPS(200)
    signed = WebhookSender(
        URL,
        KEY,
        auth="hmac",
        signature_header="X-Orca-Signature",
        clock=lambda: 1_700_000_000.0,
        opener=make_opener(handler),
    )
    assert signed(PAYLOAD) is Delivery.DELIVERED
    req = handler.requests[0]
    assert isinstance(req.data, bytes)
    body = req.data
    assert body == encode(PAYLOAD)
    assert req.headers["X-Orca-Signature"] == delivery_signature(KEY, body, 1_700_000_000)
    assert "Authorization" not in req.headers


def test_success_sends_bearer_json_post_with_timeout() -> None:
    h = FakeHTTPS(200)
    assert sender(h)(PAYLOAD) is Delivery.DELIVERED
    req = h.requests[0]
    assert req.get_method() == "POST"
    assert req.get_header("Authorization") == f"Bearer {KEY}"
    assert req.get_header("Content-type") == "application/json"
    assert req.data == b'{"event_id":"0123456789abcdef","event_kind":"finished"}'
    assert h.timeouts == [10.0]


@pytest.mark.parametrize(("status", "expected"), [
    (200, Delivery.DELIVERED), (202, Delivery.DELIVERED),
    (401, Delivery.STOP), (403, Delivery.STOP), (404, Delivery.STOP),
    (429, Delivery.RETRY), (500, Delivery.RETRY), (503, Delivery.RETRY), (408, Delivery.RETRY),
    (400, Delivery.REJECTED), (413, Delivery.REJECTED),
])
def test_status_classification(status: int, expected: Delivery) -> None:
    assert sender(FakeHTTPS(status))(PAYLOAD) is expected
    assert classify(status) is expected


@pytest.mark.parametrize("status", [301, 302, 307, 308])
def test_redirects_are_not_followed(status: int) -> None:
    h = FakeHTTPS(status, location="https://elsewhere.example.com/")
    assert sender(h)(PAYLOAD) is Delivery.STOP
    assert len(h.requests) == 1


def test_timeout_and_network_errors() -> None:
    assert sender(FakeHTTPS(exc=TimeoutError()))(PAYLOAD) is Delivery.TIMEOUT
    assert sender(FakeHTTPS(exc=urllib.error.URLError(TimeoutError())))(PAYLOAD) is (
        Delivery.TIMEOUT
    )
    assert sender(FakeHTTPS(exc=urllib.error.URLError(ConnectionRefusedError())))(PAYLOAD) is (
        Delivery.RETRY
    )
    assert sender(FakeHTTPS(exc=ConnectionResetError()))(PAYLOAD) is Delivery.RETRY


@pytest.mark.parametrize("url", ["http://hooks.example.com/x", "file:///etc/passwd", "",
                                 "ftp://x", "https://", "https://u:p@hooks.example.com/"])
def test_non_https_urls_are_refused(url: str) -> None:
    with pytest.raises(ConfigError):
        WebhookSender(url, KEY)


def test_key_and_url_never_logged(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    for status in (401, 500, 400, 302):
        sender(FakeHTTPS(status, location="https://x.example.com/"))(PAYLOAD)
    sender(FakeHTTPS(exc=urllib.error.URLError(OSError("boom"))))(PAYLOAD)
    assert KEY not in caplog.text and URL not in caplog.text
    assert "auth_or_routine_gone" in caplog.text
    assert KEY not in repr(sender(FakeHTTPS()))


def test_proxy_environment_is_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY"):
        monkeypatch.setenv(name, "http://proxy.example.com:3128")
    # The explicit empty ProxyHandler replaces the default one, so no proxy handler is active.
    opener: Any = WebhookSender(URL, KEY)._opener
    active: list[Any] = [h for h in opener.handlers if isinstance(h, urllib.request.ProxyHandler)]
    assert active == []
    # And the request reaches the https handler untouched, not rewritten to the proxy.
    handler = FakeHTTPS(200)
    assert sender(handler)(PAYLOAD) is Delivery.DELIVERED
    req = handler.requests[0]
    assert req.type == "https" and req.host == "hooks.example.com"
    assert req.get_header("Authorization") == f"Bearer {KEY}"
