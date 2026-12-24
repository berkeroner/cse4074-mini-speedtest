"""Measurement Server UDP component with session dispatch & loss/delay simulation.

Design highlights (Person B):
- Runs in its own thread completely independent of TCP session handlers.
- Strictly validates every incoming UDP datagram; malformed datagrams or unknown/
  inactive sessions are logged and ignored without crashing the server (T8).
- Configurable reply-drop probability (0-100%, with optional reproducible seed or
  deterministic drop pattern) and artificial reply delay (ms).
- Delayed replies are dispatched via non-blocking `threading.Timer` instances so
  delay simulation never blocks TCP handlers or other UDP probes.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import logging
import random
import socket
import threading
from typing import Any

from src.common.protocol import ProtocolError, decode_udp_message, encode_udp_message
from src.common.session_table import SessionTable

logger = logging.getLogger("udp_server")


@dataclass
class UDPServerStats:
    """Counters for observability and automated verification."""

    probes_received: int = 0
    replies_sent: int = 0
    replies_dropped: int = 0
    malformed_ignored: int = 0
    inactive_session_ignored: int = 0


class UDPServer:
    """Shared-socket UDP probe server with session-based dispatch."""

    def __init__(
        self,
        host: str,
        port: int,
        session_table: SessionTable,
        loss_rate: float = 0.0,
        delay_ms: float = 0.0,
        seed: int | None = None,
        drop_every_n: int | None = None,
        recv_timeout_sec: float = 0.5,
    ) -> None:
        if not (0.0 <= loss_rate <= 100.0):
            raise ValueError("loss_rate must be between 0 and 100")
        if delay_ms < 0.0:
            raise ValueError("delay_ms must be >= 0")
        if drop_every_n is not None and drop_every_n < 1:
            raise ValueError("drop_every_n must be >= 1")

        self.host = host
        self.port = port
        self.session_table = session_table
        self.loss_rate = float(loss_rate)
        self.delay_ms = float(delay_ms)
        self.drop_every_n = drop_every_n
        self.recv_timeout_sec = recv_timeout_sec

        self._rng = random.Random(seed)
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._send_lock = threading.Lock()
        self._timers_lock = threading.Lock()
        self._pending_timers: set[threading.Timer] = set()
        self._stats_lock = threading.Lock()
        self._stats = UDPServerStats()

    @property
    def bound_port(self) -> int:
        """Return actual bound UDP port (useful when port=0 is passed in tests)."""
        if self._sock is None:
            return self.port
        return int(self._sock.getsockname()[1])

    def get_stats(self) -> UDPServerStats:
        """Return a snapshot copy of server UDP statistics."""
        with self._stats_lock:
            return UDPServerStats(
                probes_received=self._stats.probes_received,
                replies_sent=self._stats.replies_sent,
                replies_dropped=self._stats.replies_dropped,
                malformed_ignored=self._stats.malformed_ignored,
                inactive_session_ignored=self._stats.inactive_session_ignored,
            )

    def start(self) -> None:
        """Bind UDP socket and launch the background receive thread."""
        if self._thread is not None and self._thread.is_alive():
            return

        self._stop_event.clear()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.settimeout(self.recv_timeout_sec)
        self._sock = sock

        self._thread = threading.Thread(
            target=self._serve_loop,
            name=f"UDPServer-{self.bound_port}",
            daemon=True,
        )
        self._thread.start()
        logger.info(
            "UDP server listening on %s:%d (loss=%.1f%%, delay=%.1fms)",
            self.host,
            self.bound_port,
            self.loss_rate,
            self.delay_ms,
        )

    def stop(self) -> None:
        """Stop the UDP receive loop, cancel pending delayed replies, and close socket."""
        self._stop_event.set()
        with self._timers_lock:
            timers = list(self._pending_timers)
            self._pending_timers.clear()
        for timer in timers:
            timer.cancel()

        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        logger.info("UDP server stopped")

    def _should_drop(self, probe_index: int) -> bool:
        if self.drop_every_n is not None:
            return (probe_index % self.drop_every_n) == 0
        if self.loss_rate <= 0.0:
            return False
        if self.loss_rate >= 100.0:
            return True
        return (self._rng.random() * 100.0) < self.loss_rate

    def _send_reply(self, payload: bytes, addr: tuple[str, int]) -> None:
        if self._stop_event.is_set() or self._sock is None:
            return
        with self._send_lock:
            if self._stop_event.is_set() or self._sock is None:
                return
            try:
                self._sock.sendto(payload, addr)
                with self._stats_lock:
                    self._stats.replies_sent += 1
            except OSError as exc:
                logger.warning("Failed to send UDP reply to %s: %s", addr, exc)

    def _schedule_delayed_reply(self, payload: bytes, addr: tuple[str, int]) -> None:
        timer_holder: dict[str, Any] = {}

        def _fire() -> None:
            timer = timer_holder.get("timer")
            if timer is not None:
                with self._timers_lock:
                    self._pending_timers.discard(timer)
            self._send_reply(payload, addr)

        timer = threading.Timer(self.delay_ms / 1000.0, _fire)
        timer.daemon = True
        timer_holder["timer"] = timer
        with self._timers_lock:
            if self._stop_event.is_set():
                return
            self._pending_timers.add(timer)
        timer.start()

    def _handle_datagram(self, raw: bytes, addr: tuple[str, int]) -> None:
        try:
            _, session_id, seq = decode_udp_message(raw, expected_type="UDP_PROBE")
        except ProtocolError as exc:
            with self._stats_lock:
                self._stats.malformed_ignored += 1
            logger.warning("Ignoring malformed UDP datagram from %s: %s", addr, exc)
            return

        session = self.session_table.get(session_id)
        if session is None or not session.udp_active:
            with self._stats_lock:
                self._stats.inactive_session_ignored += 1
            logger.warning(
                "Ignoring UDP probe from %s for unknown/inactive session=%s seq=%d",
                addr,
                session_id,
                seq,
            )
            return

        self.session_table.touch(session_id)

        with self._stats_lock:
            self._stats.probes_received += 1
            probe_index = self._stats.probes_received

        if self._should_drop(probe_index):
            with self._stats_lock:
                self._stats.replies_dropped += 1
            logger.debug(
                "Simulated drop for session=%s seq=%d (probe #%d)",
                session_id,
                seq,
                probe_index,
            )
            return

        reply = encode_udp_message("UDP_REPLY", session_id, seq)
        if self.delay_ms > 0.0:
            self._schedule_delayed_reply(reply, addr)
        else:
            self._send_reply(reply, addr)

    def _serve_loop(self) -> None:
        assert self._sock is not None
        while not self._stop_event.is_set():
            try:
                raw, addr = self._sock.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                logger.exception("Unexpected UDP socket error")
                continue

            self._handle_datagram(raw, addr)


def _main() -> None:
    parser = argparse.ArgumentParser(description="Standalone UDP Measurement Server (for testing)")
    parser.add_argument("--host", default="0.0.0.0", help="Bind IP address (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=7002, help="UDP port (default: 7002)")
    parser.add_argument("--loss", type=float, default=0.0, help="Reply drop probability 0-100%%")
    parser.add_argument("--delay-ms", type=float, default=0.0, help="Artificial reply delay in ms")
    parser.add_argument("--seed", type=int, default=None, help="Random seed for reproducible loss")
    parser.add_argument("--test-session", default="test-session-001", help="Pre-activated session ID")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
    table = SessionTable()
    session = table.create(("127.0.0.1", 0), session_id=args.test_session)
    table.set_udp_active(session.session_id, True, probe_count=100)

    server = UDPServer(
        host=args.host,
        port=args.port,
        session_table=table,
        loss_rate=args.loss,
        delay_ms=args.delay_ms,
        seed=args.seed,
    )
    server.start()
    print(f"Standalone UDP server running on {args.host}:{server.bound_port} (session_id={session.session_id})")
    print("Press Ctrl+C to stop.")
    try:
        while True:
            threading.Event().wait(1.0)
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()


if __name__ == "__main__":
    _main()
