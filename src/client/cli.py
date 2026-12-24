"""Command-line client for server discovery, TCP/UDP tests, and parallel comparison."""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import socket
import sys
import threading
import time

from src.common.protocol import (
    DEFAULT_DIRECTORY_PORT,
    DEFAULT_TCP_BYTES,
    DEFAULT_TCP_TIMEOUT_SEC,
    DEFAULT_UDP_PROBES,
    DEFAULT_UDP_TIMEOUT_MS,
    ProtocolError,
    recv_frame,
    send_frame,
)
from src.client.udp_client import UDPTestResult, run_udp_probes


@dataclass
class ServerInfo:
    """Address and port metadata for a registered measurement server."""

    server_id: str
    host: str
    tcp_port: int
    udp_port: int


@dataclass
class TCPTransferResult:
    """Result summary for a TCP download or upload measurement."""

    direction: str
    bytes_transferred: int
    duration_sec: float
    throughput_mbps: float

    def format_summary(self) -> str:
        """Format transfer metrics into a readable multi-line string."""
        label = "TCP Download" if self.direction == "download" else "TCP Upload"
        return (
            f"{label} Bytes      : {self.bytes_transferred:,} bytes\n"
            f"{label} Duration   : {self.duration_sec:.4f} s\n"
            f"{label} Throughput : {self.throughput_mbps:.2f} Mbps"
        )


@dataclass
class ServerMeasurementReport:
    """Isolated test results and error log for a single server."""

    server: ServerInfo
    session_id: str | None = None
    download: TCPTransferResult | None = None
    upload: TCPTransferResult | None = None
    udp: UDPTestResult | None = None
    errors: list[str] = field(default_factory=list)

    def format_report(self) -> str:
        """Render all completed test results and any errors for this server."""
        lines = [
            "=" * 64,
            f"Server : {self.server.server_id} ({self.server.host} | TCP:{self.server.tcp_port}, UDP:{self.server.udp_port})",
            f"Session: {self.session_id or 'N/A'}",
            "-" * 64,
        ]
        if self.download is not None:
            lines.append(self.download.format_summary())
            lines.append("-" * 64)
        if self.upload is not None:
            lines.append(self.upload.format_summary())
            lines.append("-" * 64)
        if self.udp is not None:
            lines.append(self.udp.format_summary())
            lines.append("-" * 64)
        if self.errors:
            lines.append("Errors:")
            for err in self.errors:
                lines.append(f"  - {err}")
        elif not (self.download or self.upload or self.udp):
            lines.append("No tests executed.")
        lines.append("=" * 64)
        return "\n".join(lines)


def discover_servers(
    directory_host: str,
    directory_port: int = DEFAULT_DIRECTORY_PORT,
    tcp_timeout_sec: float = DEFAULT_TCP_TIMEOUT_SEC,
) -> list[ServerInfo]:
    """Query the Directory Server and return all registered measurement servers."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(tcp_timeout_sec)
    try:
        sock.connect((directory_host, directory_port))
        send_frame(sock, {"type": "DISCOVER"})
        resp = recv_frame(sock)
    finally:
        sock.close()

    if resp.get("type") == "ERROR":
        raise ProtocolError(resp.get("code", "ERROR"), resp.get("message", "Directory error"))
    if resp.get("type") != "OK" or not isinstance(resp.get("servers"), list):
        raise ProtocolError("INVALID_FORMAT", f"Unexpected DISCOVER response: {resp}")

    servers: list[ServerInfo] = []
    for entry in resp["servers"]:
        servers.append(
            ServerInfo(
                server_id=str(entry["server_id"]),
                host=str(entry["host"]),
                tcp_port=int(entry["tcp_port"]),
                udp_port=int(entry["udp_port"]),
            )
        )
    return servers


def _run_tcp_download(sock: socket.socket, session_id: str, num_bytes: int) -> TCPTransferResult:
    """Request a TCP download of `num_bytes` and compute received throughput."""
    send_frame(sock, {"type": "DOWNLOAD_REQ", "session_id": session_id, "num_bytes": num_bytes})
    resp = recv_frame(sock)
    if resp.get("type") == "ERROR":
        raise ProtocolError(resp.get("code", "ERROR"), resp.get("message", "Download rejected"))
    if resp.get("type") != "READY":
        raise ProtocolError("INVALID_FORMAT", f"Expected READY, got {resp}")

    start = time.monotonic()
    received = 0
    while received < num_bytes:
        chunk = sock.recv(min(num_bytes - received, 65_536))
        if not chunk:
            raise EOFError(f"Download interrupted at {received}/{num_bytes} bytes")
        received += len(chunk)
    elapsed = time.monotonic() - start
    throughput = (8.0 * received) / (elapsed * 1_000_000.0) if elapsed > 0 else 0.0
    return TCPTransferResult("download", received, elapsed, throughput)


def _run_tcp_upload(sock: socket.socket, session_id: str, num_bytes: int) -> TCPTransferResult:
    """Upload `num_bytes` over TCP and parse the server's throughput measurement."""
    send_frame(sock, {"type": "UPLOAD_REQ", "session_id": session_id, "num_bytes": num_bytes})
    resp = recv_frame(sock)
    if resp.get("type") == "ERROR":
        raise ProtocolError(resp.get("code", "ERROR"), resp.get("message", "Upload rejected"))
    if resp.get("type") != "READY":
        raise ProtocolError("INVALID_FORMAT", f"Expected READY, got {resp}")

    block = b"\x55" * 65_536
    remaining = num_bytes
    while remaining > 0:
        to_send = block if remaining >= len(block) else block[:remaining]
        sock.sendall(to_send)
        remaining -= len(to_send)

    result = recv_frame(sock)
    if result.get("type") == "ERROR":
        raise ProtocolError(result.get("code", "ERROR"), result.get("message", "Upload failed"))
    if result.get("type") != "UPLOAD_RESULT":
        raise ProtocolError("INVALID_FORMAT", f"Expected UPLOAD_RESULT, got {result}")

    return TCPTransferResult(
        direction="upload",
        bytes_transferred=int(result["bytes_received"]),
        duration_sec=float(result["duration_sec"]),
        throughput_mbps=float(result["throughput_mbps"]),
    )


def measure_server(
    server: ServerInfo,
    tests: list[str],
    tcp_bytes: int = DEFAULT_TCP_BYTES,
    udp_probes: int = DEFAULT_UDP_PROBES,
    udp_timeout_sec: float = DEFAULT_UDP_TIMEOUT_MS / 1000.0,
    tcp_timeout_sec: float = DEFAULT_TCP_TIMEOUT_SEC,
    probe_interval_sec: float = 0.0,
) -> ServerMeasurementReport:
    """Open a session with one server and run the requested measurements."""
    report = ServerMeasurementReport(server=server)
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(tcp_timeout_sec)

    try:
        sock.connect((server.host, server.tcp_port))
        send_frame(sock, {"type": "SESSION_OPEN"})
        open_resp = recv_frame(sock)
        if open_resp.get("type") != "SESSION_OK" or not open_resp.get("session_id"):
            report.errors.append(f"SESSION_OPEN failed: {open_resp}")
            return report

        session_id = str(open_resp["session_id"])
        report.session_id = session_id

        if "download" in tests:
            try:
                report.download = _run_tcp_download(sock, session_id, tcp_bytes)
            except (socket.timeout, EOFError, OSError, ProtocolError) as exc:
                report.errors.append(f"TCP download failed: {exc}")
                return report

        if "upload" in tests:
            try:
                report.upload = _run_tcp_upload(sock, session_id, tcp_bytes)
            except (socket.timeout, EOFError, OSError, ProtocolError) as exc:
                report.errors.append(f"TCP upload failed: {exc}")
                return report

        if "udp" in tests:
            try:
                send_frame(
                    sock,
                    {"type": "UDP_START", "session_id": session_id, "probe_count": udp_probes},
                )
                udp_resp = recv_frame(sock)
                if udp_resp.get("type") != "UDP_READY":
                    raise ProtocolError(
                        udp_resp.get("code", "ERROR"),
                        udp_resp.get("message", f"Unexpected UDP_START response: {udp_resp}"),
                    )
                udp_port = int(udp_resp.get("udp_port", server.udp_port))
                report.udp = run_udp_probes(
                    server_host=server.host,
                    udp_port=udp_port,
                    session_id=session_id,
                    probe_count=udp_probes,
                    timeout_sec=udp_timeout_sec,
                    probe_interval_sec=probe_interval_sec,
                )
                try:
                    send_frame(sock, {"type": "UDP_STOP", "session_id": session_id})
                    recv_frame(sock)
                except (socket.timeout, EOFError, OSError, ProtocolError):
                    pass
            except (socket.timeout, EOFError, OSError, ProtocolError) as exc:
                report.errors.append(f"UDP test failed: {exc}")

        try:
            send_frame(sock, {"type": "SESSION_CLOSE", "session_id": session_id})
            recv_frame(sock)
        except (socket.timeout, EOFError, OSError, ProtocolError):
            pass

    except (socket.timeout, EOFError, OSError, ProtocolError) as exc:
        report.errors.append(f"Connection/session error: {exc}")
    finally:
        sock.close()

    return report


def compare_servers_parallel(
    servers: list[ServerInfo],
    tests: list[str],
    tcp_bytes: int = DEFAULT_TCP_BYTES,
    udp_probes: int = DEFAULT_UDP_PROBES,
    udp_timeout_sec: float = DEFAULT_UDP_TIMEOUT_MS / 1000.0,
    tcp_timeout_sec: float = DEFAULT_TCP_TIMEOUT_SEC,
    probe_interval_sec: float = 0.0,
) -> list[ServerMeasurementReport]:
    """Run measurements against multiple servers concurrently in separate threads."""
    results: list[ServerMeasurementReport | None] = [None] * len(servers)
    threads: list[threading.Thread] = []

    def _worker(idx: int, srv: ServerInfo) -> None:
        try:
            results[idx] = measure_server(
                server=srv,
                tests=tests,
                tcp_bytes=tcp_bytes,
                udp_probes=udp_probes,
                udp_timeout_sec=udp_timeout_sec,
                tcp_timeout_sec=tcp_timeout_sec,
                probe_interval_sec=probe_interval_sec,
            )
        except Exception as exc:
            rep = ServerMeasurementReport(server=srv)
            rep.errors.append(f"Unexpected worker error: {exc}")
            results[idx] = rep

    for idx, srv in enumerate(servers):
        t = threading.Thread(
            target=_worker,
            args=(idx, srv),
            name=f"Measure-{srv.server_id}",
        )
        threads.append(t)
        t.start()

    for t in threads:
        t.join()

    return [r for r in results if r is not None]


def _expand_tests(test_choice: str) -> list[str]:
    """Expand 'all' into the full list of measurement test names."""
    if test_choice == "all":
        return ["download", "upload", "udp"]
    return [test_choice]


def _interactive_menu(args: argparse.Namespace) -> None:
    """Run an interactive terminal menu for discovery and measurements."""
    tcp_bytes = args.tcp_bytes
    udp_probes = args.probes
    udp_timeout_ms = args.udp_timeout_ms
    tcp_timeout = args.tcp_timeout
    probe_interval_ms = args.probe_interval_ms
    servers: list[ServerInfo] = []

    while True:
        print("\n--- Mini-Speedtest Client ---")
        print(
            f"Config: TCP={tcp_bytes:,} B | Probes={udp_probes} | "
            f"UDP timeout={udp_timeout_ms} ms | TCP timeout={tcp_timeout} s"
        )
        print("1. Discover registered servers")
        print("2. Run test on a single server")
        print("3. Compare multiple servers concurrently (parallel threads)")
        print("4. Update test configuration")
        print("5. Exit")
        choice = input("Select option [1-5]: ").strip()

        if choice == "1":
            try:
                servers = discover_servers(args.directory_host, args.directory_port, tcp_timeout)
                if not servers:
                    print("No measurement servers currently registered.")
                else:
                    for i, s in enumerate(servers, 1):
                        print(f"  [{i}] {s.server_id} -> {s.host} (TCP:{s.tcp_port}, UDP:{s.udp_port})")
            except Exception as exc:
                print(f"Discovery failed: {exc}")

        elif choice == "2":
            if not servers:
                print("Run option 1 (Discover) first.")
                continue
            for i, s in enumerate(servers, 1):
                print(f"  [{i}] {s.server_id} ({s.host}:{s.tcp_port}/{s.udp_port})")
            idx_str = input("Server number: ").strip()
            test_choice = input("Test [download/upload/udp/all] (default: all): ").strip() or "all"
            try:
                srv = servers[int(idx_str) - 1]
            except (ValueError, IndexError):
                print("Invalid server selection.")
                continue
            rep = measure_server(
                server=srv,
                tests=_expand_tests(test_choice),
                tcp_bytes=tcp_bytes,
                udp_probes=udp_probes,
                udp_timeout_sec=udp_timeout_ms / 1000.0,
                tcp_timeout_sec=tcp_timeout,
                probe_interval_sec=probe_interval_ms / 1000.0,
            )
            print(rep.format_report())

        elif choice == "3":
            if len(servers) < 2:
                print("Need at least 2 discovered servers. Run option 1 first.")
                continue
            for i, s in enumerate(servers, 1):
                print(f"  [{i}] {s.server_id} ({s.host}:{s.tcp_port}/{s.udp_port})")
            raw_sel = input("Server numbers comma-separated (blank = all): ").strip()
            if not raw_sel:
                selected = servers
            else:
                try:
                    selected = [servers[int(x.strip()) - 1] for x in raw_sel.split(",")]
                except (ValueError, IndexError):
                    print("Invalid server selection.")
                    continue
            test_choice = input("Test [download/upload/udp/all] (default: all): ").strip() or "all"
            print(f"Running {test_choice} concurrently against {len(selected)} servers...")
            reports = compare_servers_parallel(
                servers=selected,
                tests=_expand_tests(test_choice),
                tcp_bytes=tcp_bytes,
                udp_probes=udp_probes,
                udp_timeout_sec=udp_timeout_ms / 1000.0,
                tcp_timeout_sec=tcp_timeout,
                probe_interval_sec=probe_interval_ms / 1000.0,
            )
            for rep in reports:
                print(rep.format_report())

        elif choice == "4":
            try:
                v = input(f"TCP transfer bytes [{tcp_bytes}]: ").strip()
                if v:
                    tcp_bytes = int(v)
                v = input(f"UDP probe count [{udp_probes}]: ").strip()
                if v:
                    udp_probes = int(v)
                v = input(f"UDP timeout ms [{udp_timeout_ms}]: ").strip()
                if v:
                    udp_timeout_ms = float(v)
                v = input(f"TCP timeout sec [{tcp_timeout}]: ").strip()
                if v:
                    tcp_timeout = float(v)
                v = input(f"Probe interval ms [{probe_interval_ms}]: ").strip()
                if v:
                    probe_interval_ms = float(v)
            except ValueError:
                print("Invalid numeric value.")

        elif choice == "5":
            break
        else:
            print("Invalid option.")


def build_arg_parser() -> argparse.ArgumentParser:
    """Create the CLI argument parser for the client."""
    parser = argparse.ArgumentParser(description="Mini-Speedtest Client CLI")
    parser.add_argument("--directory-host", default="127.0.0.1", help="Directory Server host")
    parser.add_argument("--directory-port", type=int, default=DEFAULT_DIRECTORY_PORT, help="Directory Server TCP port")
    parser.add_argument("--discover", action="store_true", help="List registered servers and exit")
    parser.add_argument("--interactive", action="store_true", help="Launch interactive CLI menu")
    parser.add_argument("--server-id", help="Run tests against a specific discovered server ID")
    parser.add_argument("--compare", nargs="+", help="Compare two or more discovered server IDs in parallel")
    parser.add_argument("--compare-all", action="store_true", help="Compare all discovered servers in parallel")
    parser.add_argument("--server-host", help="Direct Measurement Server host (bypasses Directory)")
    parser.add_argument("--tcp-port", type=int, default=7001, help="Direct Measurement Server TCP port")
    parser.add_argument("--udp-port", type=int, default=7002, help="Direct Measurement Server UDP port")
    parser.add_argument(
        "--test",
        choices=["download", "upload", "udp", "all"],
        default="all",
        help="Test type to run (default: all)",
    )
    parser.add_argument("--tcp-bytes", type=int, default=DEFAULT_TCP_BYTES, help="TCP payload size in bytes")
    parser.add_argument("--probes", type=int, default=DEFAULT_UDP_PROBES, help="Number of UDP probes")
    parser.add_argument("--udp-timeout-ms", type=float, default=DEFAULT_UDP_TIMEOUT_MS, help="UDP probe timeout (ms)")
    parser.add_argument("--tcp-timeout", type=float, default=DEFAULT_TCP_TIMEOUT_SEC, help="TCP socket timeout (sec)")
    parser.add_argument("--probe-interval-ms", type=float, default=0.0, help="Optional pause between UDP probes (ms)")
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for single-server and parallel measurement workflows."""
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.interactive:
        _interactive_menu(args)
        return 0

    tests = _expand_tests(args.test)

    if args.server_host:
        srv = ServerInfo("direct", args.server_host, args.tcp_port, args.udp_port)
        rep = measure_server(
            server=srv,
            tests=tests,
            tcp_bytes=args.tcp_bytes,
            udp_probes=args.probes,
            udp_timeout_sec=args.udp_timeout_ms / 1000.0,
            tcp_timeout_sec=args.tcp_timeout,
            probe_interval_sec=args.probe_interval_ms / 1000.0,
        )
        print(rep.format_report())
        return 0 if not rep.errors else 1

    try:
        servers = discover_servers(args.directory_host, args.directory_port, args.tcp_timeout)
    except Exception as exc:
        print(f"Error contacting Directory Server ({args.directory_host}:{args.directory_port}): {exc}", file=sys.stderr)
        return 1

    if args.discover:
        if not servers:
            print("No measurement servers registered.")
        else:
            for s in servers:
                print(f"{s.server_id}\t{s.host}\tTCP:{s.tcp_port}\tUDP:{s.udp_port}")
        return 0

    if args.compare_all:
        if len(servers) < 2:
            print(f"Found {len(servers)} server(s); need at least 2 for parallel comparison.", file=sys.stderr)
            return 1
        reports = compare_servers_parallel(
            servers=servers,
            tests=tests,
            tcp_bytes=args.tcp_bytes,
            udp_probes=args.probes,
            udp_timeout_sec=args.udp_timeout_ms / 1000.0,
            tcp_timeout_sec=args.tcp_timeout,
            probe_interval_sec=args.probe_interval_ms / 1000.0,
        )
        for rep in reports:
            print(rep.format_report())
        return 0

    if args.compare:
        by_id = {s.server_id: s for s in servers}
        selected: list[ServerInfo] = []
        for sid in args.compare:
            if sid not in by_id:
                print(f"Server '{sid}' not found in directory.", file=sys.stderr)
                return 1
            selected.append(by_id[sid])
        reports = compare_servers_parallel(
            servers=selected,
            tests=tests,
            tcp_bytes=args.tcp_bytes,
            udp_probes=args.probes,
            udp_timeout_sec=args.udp_timeout_ms / 1000.0,
            tcp_timeout_sec=args.tcp_timeout,
            probe_interval_sec=args.probe_interval_ms / 1000.0,
        )
        for rep in reports:
            print(rep.format_report())
        return 0

    if args.server_id:
        matches = [s for s in servers if s.server_id == args.server_id]
        if not matches:
            print(f"Server '{args.server_id}' not found in directory.", file=sys.stderr)
            return 1
        rep = measure_server(
            server=matches[0],
            tests=tests,
            tcp_bytes=args.tcp_bytes,
            udp_probes=args.probes,
            udp_timeout_sec=args.udp_timeout_ms / 1000.0,
            tcp_timeout_sec=args.tcp_timeout,
            probe_interval_sec=args.probe_interval_ms / 1000.0,
        )
        print(rep.format_report())
        return 0 if not rep.errors else 1

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
