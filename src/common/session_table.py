"""Thread-safe shared SessionTable for Measurement Server TCP & UDP threads.

Lock discipline:
- All table mutations and lookups acquire `self._lock` only for the duration of
  in-memory dictionary operations.
- The lock is NEVER held during blocking network I/O or artificial delay waits.
"""

from __future__ import annotations

from dataclasses import dataclass
import threading
import time
import uuid


@dataclass
class Session:
    """Represents an active measurement session."""

    session_id: str
    client_addr: tuple[str, int]
    udp_active: bool = False
    probe_count: int = 0
    created_at: float = 0.0
    last_activity: float = 0.0


class SessionTable:
    """Thread-safe registry of active measurement sessions."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sessions: dict[str, Session] = {}

    def create(self, client_addr: tuple[str, int], session_id: str | None = None) -> Session:
        """Create and register a new session with a unique 16-char hex ID."""
        now = time.monotonic()
        with self._lock:
            sid = session_id or uuid.uuid4().hex[:16]
            while sid in self._sessions:
                sid = uuid.uuid4().hex[:16]
            session = Session(
                session_id=sid,
                client_addr=client_addr,
                udp_active=False,
                probe_count=0,
                created_at=now,
                last_activity=now,
            )
            self._sessions[sid] = session
            return session

    def get(self, session_id: str) -> Session | None:
        """Return a snapshot copy of the Session, or None if not found."""
        with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                return None
            return Session(
                session_id=session.session_id,
                client_addr=session.client_addr,
                udp_active=session.udp_active,
                probe_count=session.probe_count,
                created_at=session.created_at,
                last_activity=session.last_activity,
            )

    def remove(self, session_id: str) -> bool:
        """Remove a session from the table. Returns True if it existed."""
        with self._lock:
            return self._sessions.pop(session_id, None) is not None

    def set_udp_active(self, session_id: str, active: bool, probe_count: int = 0) -> bool:
        """Enable or disable UDP probe acceptance for an existing session."""
        now = time.monotonic()
        with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                return False
            session.udp_active = active
            if active:
                session.probe_count = probe_count
            session.last_activity = now
            return True

    def touch(self, session_id: str) -> None:
        """Update last_activity timestamp for an existing session."""
        now = time.monotonic()
        with self._lock:
            session = self._sessions.get(session_id)
            if session is not None:
                session.last_activity = now

    def count(self) -> int:
        """Return the number of active sessions."""
        with self._lock:
            return len(self._sessions)
