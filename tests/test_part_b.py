"""Automated test suite for UDP measurements, loss/delay simulation, parallel comparison, and malformed UDP handling."""

from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.client.cli import ServerInfo, compare_servers_parallel, measure_server
from src.client.udp_client import run_udp_probes
from src.common.protocol import recv_frame, send_frame
from src.common.session_table import SessionTable
from src.measurement.udp_server import UDPServer


class _MiniMeasurementServerStub:
    """Minimal TCP control stub paired with the real UDPServer for local end-to-end testing."""

    def __init__(
        self,
        loss_rate: float = 0.0,
        delay_ms: float = 0.0,
        seed: int | None = None,
        drop_every_n: int | None = None,
    ) -> None:
        self.sessions = SessionTable()
        self.udp_server = UDPServer(
            host="127.0.0.1",
            port=0,
            session_table=self.sessions,
            loss_rate=loss_rate,
            delay_ms=delay_ms,
            seed=seed,
            drop_every_n=drop_every_n,
        )
        self._tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._tcp_sock.bind(("127.0.0.1", 0))
        self._tcp_sock.listen(16)
        self._tcp_sock.settimeout(0.3)
        self._stop = threading.Event()
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)

    @property
    def tcp_port(self) -> int:
        """Return the ephemeral TCP port bound by the stub."""
        return int(self._tcp_sock.getsockname()[1])

    @property
    def udp_port(self) -> int:
        """Return the ephemeral UDP port bound by the UDP server."""
        return self.udp_server.bound_port

    def start(self) -> None:
        """Start the UDP server and TCP accept loop."""
        self.udp_server.start()
        self._accept_thread.start()

    def stop(self) -> None:
        """Stop both TCP and UDP listeners cleanly."""
        self._stop.set()
        self._accept_thread.join(timeout=2.0)
        self._tcp_sock.close()
        self.udp_server.stop()

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, addr = self._tcp_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True).start()

    def _handle_client(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        conn.settimeout(5.0)
        session_id: str | None = None
        try:
            while not self._stop.is_set():
                try:
                    msg = recv_frame(conn)
                except (EOFError, socket.timeout, OSError):
                    break
                mtype = msg.get("type")
                if mtype == "SESSION_OPEN":
                    session = self.sessions.create(addr)
                    session_id = session.session_id
                    send_frame(conn, {"type": "SESSION_OK", "session_id": session_id})
                elif mtype == "UDP_START":
                    sid = msg.get("session_id")
                    probes = int(msg.get("probe_count", 100))
                    if sid and self.sessions.set_udp_active(sid, True, probe_count=probes):
                        send_frame(conn, {"type": "UDP_READY", "session_id": sid, "udp_port": self.udp_port})
                    else:
                        send_frame(conn, {"type": "ERROR", "code": "INVALID_SESSION", "message": "Invalid session"})
                elif mtype == "UDP_STOP":
                    sid = msg.get("session_id")
                    if sid:
                        self.sessions.set_udp_active(sid, False)
                    send_frame(conn, {"type": "OK"})
                elif mtype == "SESSION_CLOSE":
                    send_frame(conn, {"type": "OK"})
                    break
                else:
                    send_frame(conn, {"type": "ERROR", "code": "UNKNOWN_TYPE", "message": f"Unknown {mtype}"})
        finally:
            if session_id:
                self.sessions.remove(session_id)
            conn.close()


class TestUDPAndParallelClient(unittest.TestCase):
    """End-to-end verification tests for UDP measurements and parallel client execution."""

    def test_T3_udp_normal_no_loss_no_delay(self) -> None:
        """Verify baseline UDP probes with zero loss and zero delay."""
        srv = _MiniMeasurementServerStub(loss_rate=0.0, delay_ms=0.0)
        srv.start()
        try:
            info = ServerInfo("srv1", "127.0.0.1", srv.tcp_port, srv.udp_port)
            report = measure_server(info, tests=["udp"], udp_probes=50, udp_timeout_sec=0.5)
            self.assertEqual(report.errors, [])
            self.assertIsNotNone(report.udp)
            assert report.udp is not None
            self.assertEqual(report.udp.probes_sent, 50)
            self.assertEqual(report.udp.timely_replies, 50)
            self.assertEqual(report.udp.unsuccessful_probes, 0)
            self.assertAlmostEqual(report.udp.probe_loss_pct, 0.0)
            self.assertIsNotNone(report.udp.min_rtt_ms)
            self.assertLessEqual(report.udp.min_rtt_ms, report.udp.avg_rtt_ms)
            self.assertLessEqual(report.udp.avg_rtt_ms, report.udp.max_rtt_ms)
        finally:
            srv.stop()

    def test_T4_simulated_loss_and_delay_with_late_replies(self) -> None:
        """Verify reply drops, delay-induced timeouts, late-reply filtering, and unavailable RTT."""
        srv_loss = _MiniMeasurementServerStub(drop_every_n=4, delay_ms=25.0)
        srv_loss.start()
        try:
            info = ServerInfo("srv-loss", "127.0.0.1", srv_loss.tcp_port, srv_loss.udp_port)
            report = measure_server(info, tests=["udp"], udp_probes=20, udp_timeout_sec=0.15)
            self.assertEqual(report.errors, [])
            assert report.udp is not None
            self.assertEqual(report.udp.probes_sent, 20)
            self.assertEqual(report.udp.timely_replies, 15)
            self.assertEqual(report.udp.unsuccessful_probes, 5)
            self.assertAlmostEqual(report.udp.probe_loss_pct, 25.0)
            assert report.udp.avg_rtt_ms is not None
            self.assertGreaterEqual(report.udp.avg_rtt_ms, 20.0)
        finally:
            srv_loss.stop()

        srv_late = _MiniMeasurementServerStub(loss_rate=0.0, delay_ms=100.0)
        srv_late.start()
        try:
            info = ServerInfo("srv-late", "127.0.0.1", srv_late.tcp_port, srv_late.udp_port)
            report = measure_server(info, tests=["udp"], udp_probes=6, udp_timeout_sec=0.04)
            self.assertEqual(report.errors, [])
            assert report.udp is not None
            self.assertEqual(report.udp.probes_sent, 6)
            self.assertEqual(report.udp.timely_replies, 0)
            self.assertEqual(report.udp.unsuccessful_probes, 6)
            self.assertAlmostEqual(report.udp.probe_loss_pct, 100.0)
            self.assertIsNone(report.udp.avg_rtt_ms)
            self.assertIn("unavailable", report.udp.format_summary())
            self.assertGreaterEqual(report.udp.late_or_duplicate_ignored, 1)
        finally:
            srv_late.stop()

    def test_T6_parallel_comparison_and_failure_isolation(self) -> None:
        """Verify concurrent multi-server comparison keeps results separate and isolates failures."""
        srv1 = _MiniMeasurementServerStub(loss_rate=0.0, delay_ms=10.0)
        srv2 = _MiniMeasurementServerStub(drop_every_n=5, delay_ms=30.0)
        srv1.start()
        srv2.start()
        try:
            servers = [
                ServerInfo("srv1", "127.0.0.1", srv1.tcp_port, srv1.udp_port),
                ServerInfo("srv2", "127.0.0.1", srv2.tcp_port, srv2.udp_port),
                ServerInfo("srv-down", "127.0.0.1", 1, 1),
            ]
            reports = compare_servers_parallel(
                servers=servers,
                tests=["udp"],
                udp_probes=10,
                udp_timeout_sec=0.2,
                tcp_timeout_sec=1.0,
            )
            self.assertEqual(len(reports), 3)

            r1, r2, r3 = reports
            self.assertEqual(r1.errors, [])
            self.assertEqual(r2.errors, [])
            self.assertTrue(len(r3.errors) > 0)

            assert r1.udp is not None and r2.udp is not None
            self.assertNotEqual(r1.session_id, r2.session_id)
            self.assertEqual(r1.udp.timely_replies, 10)
            self.assertEqual(r2.udp.timely_replies, 8)
            self.assertAlmostEqual(r2.udp.probe_loss_pct, 20.0)
        finally:
            srv1.stop()
            srv2.stop()

    def test_T8_malformed_udp_messages_rejected_gracefully(self) -> None:
        """Verify malformed datagrams and inactive/unknown sessions are ignored without crashing."""
        table = SessionTable()
        active_sess = table.create(("127.0.0.1", 0), session_id="valid-active-01")
        table.set_udp_active(active_sess.session_id, True, probe_count=10)
        inactive_sess = table.create(("127.0.0.1", 0), session_id="valid-inactive")

        udp_srv = UDPServer(host="127.0.0.1", port=0, session_table=table)
        udp_srv.start()
        try:
            bad_payloads = [
                b"\xff\xfe\xfd",
                b"not-json-at-all",
                b"[]",
                json.dumps({"type": "WRONG_TYPE", "session_id": active_sess.session_id, "seq": 1}).encode(),
                json.dumps({"type": "UDP_PROBE", "session_id": "", "seq": 1}).encode(),
                json.dumps({"type": "UDP_PROBE", "session_id": active_sess.session_id, "seq": 0}).encode(),
                json.dumps({"type": "UDP_PROBE", "session_id": active_sess.session_id, "seq": True}).encode(),
                json.dumps({"type": "UDP_PROBE", "session_id": "unknown-session", "seq": 1}).encode(),
                json.dumps({"type": "UDP_PROBE", "session_id": inactive_sess.session_id, "seq": 1}).encode(),
            ]
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                for pkt in bad_payloads:
                    sock.sendto(pkt, ("127.0.0.1", udp_srv.bound_port))
            finally:
                sock.close()

            time.sleep(0.15)
            stats = udp_srv.get_stats()
            self.assertEqual(stats.malformed_ignored, 7)
            self.assertEqual(stats.inactive_session_ignored, 2)
            self.assertEqual(stats.replies_sent, 0)

            res = run_udp_probes(
                server_host="127.0.0.1",
                udp_port=udp_srv.bound_port,
                session_id=active_sess.session_id,
                probe_count=5,
                timeout_sec=0.3,
            )
            self.assertEqual(res.timely_replies, 5)
            self.assertAlmostEqual(res.probe_loss_pct, 0.0)
        finally:
            udp_srv.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
