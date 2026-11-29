"""中继对外的 UDP NTP 服务。

始终用“同一只连续走动的服务钟”给回包打 recv/transmit 时间戳：首次校时成功
时允许一次校准跳变，此后渐调期间钟面连续、补偿速率受上限约束，有效期到期后
停止额外补偿、按原始速率继续走。

每个回包都实时判定是否标同步：依据未到期，且当前补偿量对偏差区间内每个可能
值都满足容差，才回 stratum=3 / LI=0；否则回 LI=3 / stratum=16，设备不得采用。
校时进行中不中断服务。
"""
from __future__ import annotations

import socket
import threading

from .clocks import ReferenceClock, RelayClock
from .engine import RoundEngine
from .ntp import (PACKET_SIZE, VERSION, build_client_packet,
                  build_server_packet, parse_packet)

RELAY_STRATUM = 3


class RelayUdpServer:
    def __init__(self, host: str, port: int, relay_clock: RelayClock,
                 engine: RoundEngine, reference: ReferenceClock):
        self.host = host
        self.port = port
        self._clock = relay_clock
        self._engine = engine
        self._reference = reference
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.settimeout(0.2)
        self._sock = sock
        self._thread = threading.Thread(target=self._serve, name="relay-udp", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass

    def corrected_now(self) -> float:
        """服务钟当前时间（原始钟面 + 连续补偿量）。"""
        return self._engine.service_clock.now()

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                return
            if len(data) < PACKET_SIZE:
                continue
            try:
                req = parse_packet(data)
            except ValueError:
                continue
            if req.vn != VERSION or req.mode != 3:
                continue
            # 收到请求、发出应答两个时刻都读同一只连续钟
            t2 = self.corrected_now()
            check = self._engine.sync_check()
            t3 = self.corrected_now()
            if not check.synced:
                # 依据未到期也不等于可以标同步：渐调未达标 / 已到期 / 从未校时
                reply = build_server_packet(
                    request=data, recv_ts=t2, transmit_ts=t3,
                    stratum=16, ref_id=b"UNSY", ref_ts=0.0, li=3)
            else:
                evidence = self._engine.current_lock()
                reply = build_server_packet(
                    request=data, recv_ts=t2, transmit_ts=t3,
                    stratum=RELAY_STRATUM, ref_id=b"LOCK",
                    ref_ts=(evidence.ref_ts if evidence is not None else 0.0))
            try:
                self._sock.sendto(reply, addr)
            except OSError:
                pass

    def query(self, timeout_s: float = 2.0) -> dict:
        """演练用：作为普通 NTP 客户端向中继自己发一个 UDP 探测并解析回包。"""
        t1 = self._reference.now()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.settimeout(timeout_s)
            sock.sendto(build_client_packet(t1), (self.host, self.port))
            data, _ = sock.recvfrom(2048)
            t4 = self._reference.now()
        finally:
            sock.close()
        pkt = parse_packet(data)
        check = self._engine.sync_check()
        rtt = (t4 - t1) - (pkt.transmit - pkt.recv)
        return {
            "reachable": True,
            "synced": pkt.synced,
            "li": pkt.li,
            "stratum": pkt.stratum,
            "reference_id": pkt.ref_id.decode("ascii", errors="replace"),
            "rtt_ms": rtt * 1000.0,
            "relay_offset_ms": (pkt.transmit - self._reference.now()) * 1000.0,
            "compensation_ms": check.compensation_s * 1000.0,
            "worst_case_error_ms": check.worst_error_ms,
            "packet_summary": (
                f"LI={pkt.li} VN={pkt.vn} Mode={pkt.mode} Stratum={pkt.stratum} "
                f"RefID={pkt.ref_id!r} Origin={pkt.origin:.6f} Recv={pkt.recv:.6f} "
                f"Tx={pkt.transmit:.6f}"),
        }
