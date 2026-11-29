"""校时引擎：对入选上游发真实 UDP NTP 探测，只采信同轮按时回包。

规则实现：
  * 探测时 t1/t4 读中继原始钟，t2/t3 来自上游参考钟；
  * 单个探测包得到一个偏差闭区间，多包区间取交集；
  * 交集整体落入 ±允许误差 即判定校时依据成立，成功时刻起算有效期；
  * 新结果立即替换旧依据；校时失败沿用原来的走时和期限；
  * 是否对外标“同步”不只看依据是否存在，而要实时检查
    “当前补偿量对偏差区间内每个可能值都满足容差”，且依据未到期；
  * 到期后停止额外补偿，钟面按原始速率继续走，对外答未同步
    （LI=3, stratum=16）。
"""
from __future__ import annotations

import socket
import threading
import time
from dataclasses import dataclass, field

from .clocks import RelayClock, RelayServiceClock
from .ntp import (PACKET_SIZE, VERSION, build_client_packet,
                  intersect, offset_interval, parse_packet)

# 单个探测包等待回包的最大窗口（秒），同时还受整轮时限 deadline 约束
PROBE_WINDOW_S = 1.0
ORIGIN_TOLERANCE_S = 1e-6
HISTORY_LIMIT = 10


class RoundBusyError(RuntimeError):
    """已有一轮校时正在进行。"""


class UnknownUpstreamError(KeyError):
    """选择了未注册的上游标识。"""


@dataclass
class UpstreamEntry:
    upstream_id: str
    host: str
    port: int


@dataclass
class Sample:
    upstream_id: str
    seq: int
    t1: float
    t2: float
    t3: float
    t4: float
    rtt: float
    estimate: float
    lo: float
    hi: float


@dataclass
class LockResult:
    estimate: float                      # 采纳的偏差点估计（秒，参考钟 − 中继原始钟）
    range_low: float
    range_high: float
    tolerance_ms: float
    locked_wall: float                   # 校时成功的 wall 时间
    locked_mono: float                   # 对应的单调钟锚点
    ttl_s: float
    ref_ts: float = 0.0                  # 锁定时刻的参考钟时间（NTP Reference Timestamp）

    def expired(self, mono_now: float | None = None) -> bool:
        mono_now = time.monotonic() if mono_now is None else mono_now
        return mono_now >= self.locked_mono + self.ttl_s

    def remaining_s(self, mono_now: float | None = None) -> float:
        mono_now = time.monotonic() if mono_now is None else mono_now
        return max(0.0, self.locked_mono + self.ttl_s - mono_now)

    def worst_error_s(self, compensation_s: float) -> float:
        """补偿量为 compensation 时，区间内每个可能偏差对应的最大残余误差。

        服务的钟面 = 原始钟面 + compensation；真实偏差（参考 − 原始钟）落在
        [range_low, range_high] 中任一点时，残余误差 = |偏差 − compensation|。
        只有区间内每个可能值都落入容差才算同步，因此取区间两端的最坏值。
        """
        return max(abs(self.range_low - compensation_s),
                   abs(self.range_high - compensation_s))

    def within_tolerance(self, compensation_s: float) -> bool:
        return self.worst_error_s(compensation_s) <= self.tolerance_ms / 1000.0


@dataclass
class SyncCheck:
    """某个瞬间“能否对外标同步”的判定结果。"""

    synced: bool
    reason: str
    compensation_s: float
    worst_error_ms: float | None
    tolerance_ms: float | None
    expired: bool
    slewing: bool


@dataclass
class RoundOutcome:
    round_id: int
    status: str
    reason: str
    upstream_ids: list[str]
    probes_sent: int
    elapsed_s: float
    samples: list[Sample] = field(default_factory=list)
    merged: tuple[float, float] | None = None
    tolerance_ms: float | None = None
    ttl_s: float | None = None
    lock: LockResult | None = None


class RoundEngine:
    def __init__(self, relay_clock: RelayClock,
                 registry,  # Mapping[str, UpstreamEntry]
                 reference=None,        # ReferenceClock，用于记录锁定瞬间的参考时间
                 probe_window_s: float = PROBE_WINDOW_S,
                 service_clock: RelayServiceClock | None = None):
        self._clock = relay_clock
        # 对外服务钟：与探测用的原始钟共用同一时基，但额外叠加连续补偿量
        self._service_clock = service_clock or RelayServiceClock(relay_clock)
        self._registry = registry
        self._reference = reference
        self._probe_window = probe_window_s
        self._state_lock = threading.Lock()
        self._active = False
        self._lock: LockResult | None = None
        self._history: list[RoundOutcome] = []
        self._counter = 0

    # ---------- 状态读取 ----------
    @property
    def active(self) -> bool:
        return self._active

    @property
    def service_clock(self) -> RelayServiceClock:
        return self._service_clock

    def current_lock(self) -> LockResult | None:
        """当前校时依据；到期后返回 None（不再作为依据）。"""
        with self._state_lock:
            lock = self._lock
        if lock is not None and lock.expired():
            return None
        return lock

    def current_evidence(self) -> LockResult | None:
        """保留到期的依据，供 /status 展示“已到期”。"""
        with self._state_lock:
            return self._lock

    def sync_check(self, mono_now: float | None = None) -> SyncCheck:
        """实时判定：依据未到期且当前补偿量对区间内每个可能值都达标才同步。"""
        now = time.monotonic() if mono_now is None else mono_now
        with self._state_lock:
            lock = self._lock
        comp = self._service_clock.compensation(now)
        slewing = self._service_clock.current_rate_ms_per_s(now) != 0.0
        if lock is None:
            return SyncCheck(False, "unsynced", comp, None, None,
                             expired=False, slewing=slewing)
        if lock.expired(now):
            return SyncCheck(False, "expired", comp, None, lock.tolerance_ms,
                             expired=True, slewing=False)
        worst = lock.worst_error_s(comp)
        synced = worst <= lock.tolerance_ms / 1000.0
        reason = "synced" if synced else "slewing"
        return SyncCheck(synced, reason, comp, worst * 1000.0,
                         lock.tolerance_ms, expired=False,
                         slewing=slewing)

    def history(self) -> list[RoundOutcome]:
        with self._state_lock:
            return list(self._history)

    def last_outcome(self) -> RoundOutcome | None:
        with self._state_lock:
            return self._history[-1] if self._history else None

    def clear_lock(self) -> None:
        """回到冷启动：清依据，同时把服务钟复位为原始钟面。"""
        with self._state_lock:
            self._lock = None
        self._service_clock.reset()

    def keep_running(self, upstream_ids: list[str], max_probes: int,
                     round_timeout_s: float, tolerance_ms: float,
                     ttl_s: float, interval_s: float = 0.0) -> None:
        """在后台反复执行校时轮次，供演练进程长时间运行。"""
        while True:
            try:
                self.run_round(upstream_ids, max_probes, round_timeout_s,
                               tolerance_ms, ttl_s)
            except Exception:  # noqa: BLE001 - 后台守护，不能因单轮异常退出
                pass
            time.sleep(max(0.0, interval_s))

    # ---------- 校时轮次 ----------
    def run_round(self, upstream_ids: list[str], max_probes: int,
                  round_timeout_s: float, tolerance_ms: float,
                  ttl_s: float) -> RoundOutcome:
        # 先做入参校验，避免占用 active 后再失败把引擎卡在“忙”状态
        entries: list[UpstreamEntry] = []
        for uid in upstream_ids:
            entry = self._registry.get(uid)
            if entry is None:
                raise UnknownUpstreamError(uid)
            entries.append(entry)

        with self._state_lock:
            if self._active:
                raise RoundBusyError("已有一轮校时正在进行，请等待其结束")
            self._active = True
            self._counter += 1
            round_id = self._counter

        tolerance_s = tolerance_ms / 1000.0
        started = time.monotonic()
        deadline = started + round_timeout_s
        samples: list[Sample] = []
        intervals: list[tuple[float, float]] = []
        probes_sent = 0
        # 有效期必须从“成功时刻”起算，而不是从本轮发起时刻起算
        lock: LockResult | None = None
        merged: tuple[float, float] | None = None
        reason = ""
        cursor = 0

        try:
            while probes_sent < max_probes and time.monotonic() < deadline:
                entry = entries[cursor % len(entries)]
                cursor += 1
                probes_sent += 1
                sample = self._probe(entry, probes_sent, deadline)
                if sample is None:
                    continue  # 超时/丢失：只凭按时收到的回包，跳过
                samples.append(sample)
                intervals.append((sample.lo, sample.hi))
                merged = intersect(intervals)
                if merged is not None:
                    # 采纳交集中点作为偏差估计；校准时把它整体补偿掉，
                    # 因此“允许误差”约束的是补偿后的残余不确定度（区间半宽），
                    # 而不是偏差本身的绝对大小。
                    half_width = (merged[1] - merged[0]) / 2.0
                    if half_width <= tolerance_s:
                        estimate = (merged[0] + merged[1]) / 2.0
                        lock = LockResult(
                            estimate=estimate,
                            range_low=merged[0], range_high=merged[1],
                            tolerance_ms=tolerance_ms,
                            locked_wall=time.time(), locked_mono=time.monotonic(),
                            ttl_s=ttl_s,
                            ref_ts=(self._reference.now()
                                    if self._reference is not None else 0.0))
                        # 新结果立即替换旧依据（有效期从此刻起算），
                        # 再交给服务钟：首次成功直接校准，其后按渐调规则继续。
                        with self._state_lock:
                            self._lock = lock
                        self._service_clock.apply_sync_result(
                            estimate, ttl_s, lock.locked_mono)
                        reason = (f"偏差交集 [{merged[0]*1000:.3f}, "
                                  f"{merged[1]*1000:.3f}] ms，采纳中点补偿后残余误差 "
                                  f"±{half_width*1000:.3f} ms ≤ ±{tolerance_ms:.3f} ms")
                        break

            if lock is None:
                reason = self._failure_reason(samples, merged, tolerance_s, deadline)
        finally:
            elapsed = time.monotonic() - started
            outcome = RoundOutcome(
                round_id=round_id,
                status="locked" if lock is not None else "failed",
                reason=reason,
                upstream_ids=list(upstream_ids),
                probes_sent=probes_sent,
                elapsed_s=elapsed,
                samples=samples,
                merged=merged,
                tolerance_ms=tolerance_ms,
                ttl_s=ttl_s,
                lock=lock)
            with self._state_lock:
                # 失败时沿用原来的走时和期限（不动依据、不动服务钟）；
                # 成功时新结果已在上文立即交给服务钟，这里替换依据。
                if lock is not None:
                    self._lock = lock
                self._history.append(outcome)
                if len(self._history) > HISTORY_LIMIT:
                    self._history = self._history[-HISTORY_LIMIT:]
                self._active = False
        return outcome

    @staticmethod
    def _failure_reason(samples, merged, tolerance_s, deadline) -> str:
        if not samples:
            if time.monotonic() >= deadline:
                return "整轮时限内没有收到任何同轮有效回包，保持旧的校时结果（若已到期则未同步）"
            return "没有收到任何同轮有效回包，保持旧的校时结果（若已到期则未同步）"
        if merged is None:
            return "各回包推算的偏差区间没有交集，无法给出一致偏差，保持旧结果"
        half_width = (merged[1] - merged[0]) / 2.0
        return (f"偏差交集 [{merged[0]*1000:.3f}, {merged[1]*1000:.3f}] ms，"
                f"采纳中点后残余误差 ±{half_width*1000:.3f} ms 仍超出允许误差 "
                f"±{tolerance_s*1000:.3f} ms，保持旧结果")

    def _probe(self, entry: UpstreamEntry, seq: int,
               deadline: float) -> Sample | None:
        """发一个真实 UDP 探测；仅接受同轮、同源、origin 匹配的按时回包。"""
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.settimeout(min(self._probe_window, remaining))
            t1 = self._clock.now()
            sock.sendto(build_client_packet(t1), (entry.host, entry.port))
            while True:
                try:
                    data, addr = sock.recvfrom(2048)
                except socket.timeout:
                    return None
                except OSError:
                    return None
                if (addr[0], addr[1]) != (entry.host, entry.port):
                    continue  # 非本上游地址，忽略并继续等
                if len(data) < PACKET_SIZE:
                    continue
                try:
                    pkt = parse_packet(data)
                except ValueError:
                    continue
                if pkt.mode != 4 or pkt.vn != VERSION:
                    continue
                # origin 必须与本包 t1 匹配：排除迟到的上一轮/上一包回包
                if abs(pkt.origin - t1) > ORIGIN_TOLERANCE_S:
                    continue
                t4 = self._clock.now()
                lo, hi, rtt, est = offset_interval(t1, pkt.recv, pkt.transmit, t4)
                if rtt < 0:
                    continue
                return Sample(
                    upstream_id=entry.upstream_id, seq=seq,
                    t1=t1, t2=pkt.recv, t3=pkt.transmit, t4=t4,
                    rtt=rtt, estimate=est, lo=lo, hi=hi)
        finally:
            sock.close()
