"""Main loop: poll -> detect -> enqueue -> drain -> persist."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from pathlib import Path

from orca_notify.config import Config
from orca_notify.outbox import Deliver, Outbox, atomic_write, load_state, state_to_json
from orca_notify.payload import build_event_payload
from orca_notify.source import PollResult
from orca_notify.transitions import TransitionDetector

log = logging.getLogger("orca_notify.daemon")

MAX_FAILED_POLLS = 5
HEARTBEAT_SECONDS = 300.0
EXIT_SOURCE_UNAVAILABLE = 3


class Daemon:
    def __init__(
        self,
        config: Config,
        *,
        poll: Callable[[], PollResult],
        deliver: Deliver | None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._config = config
        self._poll = poll
        self._deliver = deliver
        self._clock = clock
        self._state_path = Path(config.state_dir) / "state.json"
        self._failed_polls = 0
        self._last_saved: str | None = None
        self._last_write_at = 0.0
        now = clock()
        self.outbox = Outbox(host=config.host, schema=config.schema)
        restored = load_state(self._state_path, self.outbox, now)
        self.detector = TransitionDetector(config.ignore, restored)
        if deliver is None:
            log.error("sending_disabled reason=no_webhook_or_credential")

    @property
    def sending_enabled(self) -> bool:
        return self._deliver is not None

    def tick(self) -> int | None:
        """One cycle. Returns an exit code when the daemon must stop, else None."""
        result = self._poll()
        now = self._clock()
        if result.ok:
            self._failed_polls = 0
        else:
            self._failed_polls += 1
            if self._failed_polls >= MAX_FAILED_POLLS:
                log.error("source_unavailable failed_polls=%d", self._failed_polls)
                self.save(now)
                return EXIT_SOURCE_UNAVAILABLE
        for event in self.detector.observe(result, int(now * 1000)):
            payload = build_event_payload(
                event, host=self._config.host, schema=self._config.schema, now=now
            )
            if self.outbox.enqueue(payload, now):
                log.info(
                    "event_queued kind=%s event_id=%s", event.event_kind, payload["event_id"]
                )
        if not self.outbox.drain(self._deliver, now):
            self._deliver = None
            log.error("sending_stopped action=keep_polling")
        self.save(now)
        return None

    def save(self, now: float) -> None:
        confirmed = self.detector.confirmed_states()
        # saved_at is a liveness heartbeat: rewrite when content changed, or at least every
        # HEARTBEAT_SECONDS, so a long quiet period never makes the file look stale.
        fingerprint = state_to_json(self.outbox, confirmed, 0.0)
        if fingerprint == self._last_saved and now - self._last_write_at < HEARTBEAT_SECONDS:
            return
        try:
            atomic_write(self._state_path, state_to_json(self.outbox, confirmed, now))
            self._last_saved = fingerprint
            self._last_write_at = now
        except OSError as exc:
            log.error("state_write_failed errno=%s", exc.errno)

    def run(self, stop: threading.Event, *, once: bool = False) -> int:
        while True:
            code = self.tick()
            if code is not None:
                return code
            if once or stop.wait(self._config.poll_interval_seconds):
                self.save(self._clock())
                return 0
