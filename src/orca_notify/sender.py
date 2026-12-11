"""HTTPS webhook sender. This module holds the only network call site of the package."""

from __future__ import annotations

import http.client
import json
import logging
import urllib.error
import urllib.request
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


class WebhookSender:
    """POST one payload. Never logs the URL, the key, or the response body."""

    def __init__(
        self,
        url: str,
        key: str,
        *,
        timeout: float = POST_TIMEOUT_SECONDS,
        opener: urllib.request.OpenerDirector | None = None,
    ) -> None:
        self._url = validate_webhook_url(url)
        self._key = key
        self._timeout = timeout
        self._opener = opener or make_opener()

    def __repr__(self) -> str:
        return "WebhookSender(<redacted>)"

    def __call__(self, payload: Payload) -> Delivery:
        # The URL was checked by validate_webhook_url: https:// only.
        request = urllib.request.Request(  # noqa: S310
            self._url,
            data=encode(payload),
            method="POST",
            headers={
                "Authorization": f"Bearer {self._key}",
                "Content-Type": "application/json",
                "User-Agent": f"orca-notify/{__version__}",
            },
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
