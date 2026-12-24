"""Client-side UDP probe runner and RTT/loss statistics calculator."""

from __future__ import annotations

from dataclasses import dataclass, field
import socket
import time

from src.common.protocol import ProtocolError, decode_udp_message, encode_udp_message


@dataclass
class UDPTestResult:
    """Summary of a completed UDP latency and probe-loss test."""

    session_id: str
    server_addr: tuple[str, int]
    probes_sent: int
    timely_replies: int
    unsuccessful_probes: int
    late_or_duplicate_ignored: int
    min_rtt_ms: float | None
    avg_rtt_ms: float | None
    max_rtt_ms: float | None
    probe_loss_pct: float
    rtts_ms: list[float] = field(default_factory=list)

    def format_summary(self) -> str:
        """Format test statistics into a readable multi-line report."""
        if self.timely_replies > 0 and self.min_rtt_ms is not None:
            rtt_str = (
                f"min={self.min_rtt_ms:.2f} ms, "
                f"avg={self.avg_rtt_ms:.2f} ms, "
                f"max={self.max_rtt_ms:.2f} ms"
            )
        else:
            rtt_str = "unavailable (no timely replies)"

        return (
            f"UDP Probes Sent       : {self.probes_sent}\n"
            f"Timely Replies        : {self.timely_replies}\n"
            f"Unsuccessful Probes   : {self.unsuccessful_probes}\n"
            f"Ignored Late/Dup/Bad  : {self.late_or_duplicate_ignored}\n"
            f"Probe Loss            : {self.probe_loss_pct:.2f}%\n"
            f"RTT (min/avg/max)     : {rtt_str}"
        )


def run_udp_probes(
    server_host: str,
    udp_port: int,
    session_id: str,
    probe_count: int = 100,
    timeout_sec: float = 0.5,
    probe_interval_sec: float = 0.0,
) -> UDPTestResult:
    """Send UDP probes one at a time and compute RTT and probe-loss statistics."""
    if probe_count < 1:
        raise ValueError("probe_count must be >= 1")
    if timeout_sec <= 0.0:
        raise ValueError("timeout_sec must be > 0")
    if probe_interval_sec < 0.0:
        raise ValueError("probe_interval_sec must be >= 0")

    target = (server_host, udp_port)
    rtts_ms: list[float] = []
    timely_replies = 0
    unsuccessful_probes = 0
    late_or_duplicate_ignored = 0

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        for seq in range(1, probe_count + 1):
            datagram = encode_udp_message("UDP_PROBE", session_id, seq)
            send_time = time.monotonic()
            deadline = send_time + timeout_sec
            sock.sendto(datagram, target)

            matched = False
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    break

                sock.settimeout(remaining)
                try:
                    raw, _ = sock.recvfrom(4096)
                except socket.timeout:
                    break

                recv_time = time.monotonic()
                if recv_time > deadline:
                    late_or_duplicate_ignored += 1
                    break

                try:
                    _, reply_sid, reply_seq = decode_udp_message(raw, expected_type="UDP_REPLY")
                except ProtocolError:
                    late_or_duplicate_ignored += 1
                    continue

                if reply_sid != session_id or reply_seq != seq:
                    late_or_duplicate_ignored += 1
                    continue

                rtt_ms = (recv_time - send_time) * 1000.0
                rtts_ms.append(rtt_ms)
                timely_replies += 1
                matched = True
                break

            if not matched:
                unsuccessful_probes += 1

            if probe_interval_sec > 0.0 and seq < probe_count:
                time.sleep(probe_interval_sec)
    finally:
        sock.close()

    probe_loss_pct = 100.0 * (probe_count - timely_replies) / probe_count
    if rtts_ms:
        min_rtt = min(rtts_ms)
        avg_rtt = sum(rtts_ms) / len(rtts_ms)
        max_rtt = max(rtts_ms)
    else:
        min_rtt = avg_rtt = max_rtt = None

    return UDPTestResult(
        session_id=session_id,
        server_addr=target,
        probes_sent=probe_count,
        timely_replies=timely_replies,
        unsuccessful_probes=unsuccessful_probes,
        late_or_duplicate_ignored=late_or_duplicate_ignored,
        min_rtt_ms=min_rtt,
        avg_rtt_ms=avg_rtt,
        max_rtt_ms=max_rtt,
        probe_loss_pct=probe_loss_pct,
        rtts_ms=rtts_ms,
    )
