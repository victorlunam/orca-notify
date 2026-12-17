"""HTTPS webhook sender. This module holds the only network call site of the package."""

from __future__ import annotations

import hashlib
import hmac
import http.client
import json
import logging
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from email.message import Message
from typing import IO

from orca_notify import __version__
from orca_notify.config import validate_webhook_url
from orca_notify.outbox import Delivery
from orca_notify.payload import Payload

log = logging.getLogger("orca_notify.sender")

POST_TIMEOUT_SECONDS = 10.0
AUTH_GONE = frozenset({401, 403, 404})


class RedirectRefusedError(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(f"redirect refused status={code}")
        self.code = code


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Message,
        newurl: str,
    ) -> urllib.request.Request | None:
        raise RedirectRefusedError(code)


def make_opener(*extra: urllib.request.BaseHandler) -> urllib.request.OpenerDirector:
    """Opener that refuses redirects and ignores HTTP(S)_PROXY from the environment, so the
    Bearer key can only travel to the configured URL."""
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirectHandler(), *extra)


def encode(payload: Payload) -> bytes:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def delivery_signature(secret: str, body: bytes, timestamp: int) -> str:
    """Stripe-style value: `t=<unix seconds>,v1=<hex HMAC-SHA256 of "<t>.<body>">`."""
    mac = hmac.new(
        secret.encode("ascii"),
        f"{timestamp}.".encode("ascii") + body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={timestamp},v1={mac}"


class WebhookSender:
    """POST one payload. Never logs the URL, the key, or the response body.

    `auth="bearer"` sends `Authorization: Bearer` (Stage 1). `auth="hmac"` signs the
    raw body and sets `signature_header` instead. The header spelling is preserved;
    HTTP libraries otherwise rewrite it.
    """

    def __init__(
        self,
        url: str,
        key: str,
        *,
        timeout: float = POST_TIMEOUT_SECONDS,
        opener: urllib.request.OpenerDirector | None = None,
        auth: str = "bearer",
        signature_header: str = "X-Orca-Signature",
        clock: Callable[[], float] = time.time,
    ) -> None:
        if auth not in {"bearer", "hmac"}:
            raise ValueError("auth")
        self._url = validate_webhook_url(url)
        self._key = key
        self._timeout = timeout
        self._opener = opener or make_opener()
        self._auth = auth
        self._signature_header = signature_header
        self._clock = clock

    def __repr__(self) -> str:
        return "WebhookSender(<redacted>)"

    def __call__(self, payload: Payload) -> Delivery:
        # The URL was checked by validate_webhook_url: https:// only.
        body = encode(payload)
        headers = {
            "Content-Type": "application/json",
            "User-Agent": f"orca-notify/{__version__}",
        }
        if self._auth == "bearer":
            headers["Authorization"] = f"Bearer {self._key}"
        request = urllib.request.Request(  # noqa: S310
            self._url,
            data=body,
            method="POST",
            headers=headers,
        )
        if self._auth == "hmac":
            request.headers[self._signature_header] = delivery_signature(
                self._key, body, int(self._clock())
            )
        try:
            with self._opener.open(request, timeout=self._timeout) as response:
                status = int(response.status)
        except RedirectRefusedError as exc:
            log.error("redirect_refused status=%d action=stop_sending", exc.code)
            return Delivery.STOP
        except urllib.error.HTTPError as exc:
            status = exc.code
            exc.close()
        except TimeoutError:
            return Delivery.TIMEOUT
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, TimeoutError):
                return Delivery.TIMEOUT
            log.warning("send_network_error type=%s", type(exc.reason).__name__)
            return Delivery.RETRY
        except (OSError, http.client.HTTPException) as exc:
            log.warning("send_network_error type=%s", type(exc).__name__)
            return Delivery.RETRY
        return classify(status)


def classify(status: int) -> Delivery:
    if 200 <= status < 300:
        return Delivery.DELIVERED
    if status in AUTH_GONE:
        log.error("auth_or_routine_gone status=%d action=stop_sending", status)
        return Delivery.STOP
    if status in (408, 429) or status >= 500:
        return Delivery.RETRY
    log.warning("send_rejected status=%d", status)
    return Delivery.REJECTED
