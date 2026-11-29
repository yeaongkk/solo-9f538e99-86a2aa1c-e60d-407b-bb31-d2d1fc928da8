"""演练用的时钟：共用参考钟、上游钟、中继原始钟与中继对外服务钟。

RelayServiceClock 是本次“换上游后仍给连续时间”的核心：
  * 原始钟（RelayClock）始终按 1 倍速率走动；
  * 在原始钟面上叠加一个补偿量 c，服务时间 = 原始钟面 + c；
  * 首次校时成功直接把 c 设成估计值（允许一次阶跃，校准钟面）；
  * 之后再校时成功，c 从“当前值”出发，以受限速率斜坡逼近新目标，钟面连续；
  * 校时有效期到期时冻结补偿量、停止斜坡，钟面按原始速率继续走。
"""
from __future__ import annotations

import math
import threading
import time
from dataclasses import dataclass


class ReferenceClock:
    """共用参考钟。基于单调钟驱动，避免宿主机 wall clock 跳变影响演练。"""

    def __init__(self) -> None:
        self._base_wall = time.time()
        self._base_mono = time.monotonic()

    def now(self) -> float:
        return self._base_wall + (time.monotonic() - self._base_mono)


class UpstreamClock:
    """模拟上游：与参考钟同源，无自身偏差。

    上游自身的钟偏差由 SimulatedUpstream 在打时间戳时叠加（见 upstream.py），
    这样每轮校时前可以独立调整“样例上游”的钟面。
    """

    def __init__(self, reference: ReferenceClock) -> None:
        self._ref = reference

    def now(self) -> float:
        return self._ref.now()


class RelayClock:
    """中继原始钟：真值 + 固定偏差 bias（秒）。"""

    def __init__(self, reference: ReferenceClock, bias: float) -> None:
        self._ref = reference
        self._bias = float(bias)

    @property
    def bias(self) -> float:
        return self._bias

    def set_bias(self, bias: float) -> None:
        self._bias = float(bias)

    def now(self) -> float:
        return self._ref.now() + self._bias


MIN_SLEW_RATE_MS_PER_S = 0.0
MAX_SLEW_RATE_MS_PER_S = 1000.0  # 严格小于；等于 1000ms/s 时补偿速率不再“渐”


def validate_slew_rate(max_rate_ms_per_s: float) -> float:
    """校时补偿速率上限必须是 0 < rate < 1000（毫秒/秒）。"""
    rate = float(max_rate_ms_per_s)
    if not (MIN_SLEW_RATE_MS_PER_S < rate < MAX_SLEW_RATE_MS_PER_S):
        raise ValueError(
            f"渐调速率上限必须大于 0 且小于 1000 ms/s，收到 {rate:g}")
    return rate


@dataclass
class SlewSettings:
    enabled: bool = False
    max_rate_ms_per_s: float = 100.0


@dataclass(frozen=True)
class CompensationState:
    """某一时刻补偿量的只读快照。"""

    calibrated: bool
    compensation_s: float
    target_s: float | None
    rate_ms_per_s: float          # 当前瞬时补偿速率（带符号）
    slewing: bool
    frozen: bool                  # 到期后冻结
    expired: bool
    slew_enabled: bool
    max_rate_ms_per_s: float


class RelayServiceClock:
    """在对外的真实 UDP 回包上使用的、连续走动的中继服务钟。

    时间模型：
        served(t) = raw(t) + compensation(t)

    compensation(t) 是分段线性的：
      * 首次成功：阶跃到估计值（允许一次校准跳变）；
      * 后续成功且开启渐调：从当前 compensation 出发，以
        ±max_rate 的斜率走向新估计值，绝不跳变；
      * 到达目标后保持；
      * 有效期到期后冻结在到期瞬间的值，速率恢复为原始 1 倍。
    """

    def __init__(self, raw_clock, mono_fn=None) -> None:
        self._raw = raw_clock
        self._mono = mono_fn or time.monotonic
        self._mutex = threading.RLock()

        now = self._mono()
        self._anchor_mono = now
        self._anchor_comp = 0.0
        self._target = 0.0
        self._rate_s_per_s = 0.0       # 带符号，0 表示保持
        self._calibrated = False
        self._expiry_mono: float | None = None
        self._frozen = False
        self._expired = False
        self._settings = SlewSettings()

    # ---------- 内部：补偿量计算 ----------
    def _compute_locked(self, mono: float) -> float:
        """按当前锚点/斜率计算 mono 时刻的补偿量（会就地收口到目标）。"""
        if self._rate_s_per_s == 0.0:
            return self._anchor_comp
        dt = max(0.0, mono - self._anchor_mono)
        value = self._anchor_comp + self._rate_s_per_s * dt
        if self._rate_s_per_s > 0.0 and value >= self._target:
            self._anchor_mono = mono
            self._anchor_comp = self._target
            self._rate_s_per_s = 0.0
            return self._target
        if self._rate_s_per_s < 0.0 and value <= self._target:
            self._anchor_mono = mono
            self._anchor_comp = self._target
            self._rate_s_per_s = 0.0
            return self._target
        return value

    def _settle_expiry_locked(self, mono: float) -> None:
        """一旦越过有效期，把补偿冻结在到期瞬间的值，之后不再额外补偿。"""
        if (self._expiry_mono is not None and mono >= self._expiry_mono
                and not self._expired):
            frozen_comp = self._compute_locked(self._expiry_mono)
            self._anchor_mono = self._expiry_mono
            self._anchor_comp = frozen_comp
            self._target = frozen_comp
            self._rate_s_per_s = 0.0
            self._frozen = True
            self._expired = True

    def _expiry_consistent_locked(self) -> None:
        """让冻结状态与“依据是否到期”始终一致（依据换新时解除冻结）。"""
        if self._expiry_mono is None:
            return
        if self._mono() >= self._expiry_mono:
            self._settle_expiry_locked(self._mono())
        elif self._expired:
            self._frozen = False
            self._expired = False

    def _compensation_locked(self, mono: float) -> float:
        self._settle_expiry_locked(mono)
        return self._compute_locked(mono)

    # ---------- 对外：时间与状态 ----------
    def now(self) -> float:
        """服务钟当前时间；UDP 回包的 recv/transmit 时间戳都读它。"""
        with self._mutex:
            mono = self._mono()
            comp = self._compensation_locked(mono)
            return self._raw.now() + comp

    def compensation(self, mono: float | None = None) -> float:
        with self._mutex:
            mono = self._mono() if mono is None else mono
            return self._compensation_locked(mono)

    def current_rate_ms_per_s(self, mono: float | None = None) -> float:
        """当前瞬时补偿速率（ms/s，带符号；0 表示保持/冻结）。"""
        with self._mutex:
            mono = self._mono() if mono is None else mono
            self._compensation_locked(mono)
            return self._rate_s_per_s * 1000.0

    def state(self, mono: float | None = None) -> CompensationState:
        with self._mutex:
            mono = self._mono() if mono is None else mono
            comp = self._compensation_locked(mono)
            self._expiry_consistent_locked()
            return CompensationState(
                calibrated=self._calibrated,
                compensation_s=comp,
                target_s=(self._target if self._calibrated else None),
                rate_ms_per_s=self._rate_s_per_s * 1000.0,
                slewing=self._rate_s_per_s != 0.0 and not self._expired,
                frozen=self._frozen,
                expired=self._expired,
                slew_enabled=self._settings.enabled,
                max_rate_ms_per_s=self._settings.max_rate_ms_per_s)

    # ---------- 配置与校时结果 ----------
    def configure_slew(self, enabled: bool, max_rate_ms_per_s: float) -> None:
        rate_ms = validate_slew_rate(max_rate_ms_per_s)
        with self._mutex:
            mono = self._mono()
            comp = self._compensation_locked(mono)
            old_target = self._target
            self._settings = SlewSettings(enabled=bool(enabled),
                                          max_rate_ms_per_s=rate_ms)
            # 立即以当前值为新锚点，保证任何配置变化都不制造钟面跳变
            self._anchor_mono = mono
            self._anchor_comp = comp
            # 新依据已解除冻结后，若正在渐调则改速率、保留目标继续走
            if enabled and self._rate_s_per_s != 0.0:
                delta = old_target - comp
                self._target = old_target
                self._rate_s_per_s = (
                    0.0 if abs(delta) < 1e-15
                    else math.copysign(rate_ms / 1000.0, delta))
            else:
                # 关闭 / 到期 / 本来就在保持：停在当前补偿量
                self._target = comp
                self._rate_s_per_s = 0.0

    def apply_sync_result(self, estimate_s: float, ttl_s: float,
                          locked_mono: float) -> None:
        """把一次成功的校时结果交给服务钟。

        首次成功：直接阶跃校准钟面。
        之后：若开启渐调，从当前钟面出发按上限速率斜坡；否则沿用阶跃
        （兼容未开启渐调的模式）。
        有效期严格从成功时刻（locked_mono）起算。
        """
        with self._mutex:
            mono = self._mono()
            comp_now = self._compensation_locked(mono)

            self._expiry_mono = locked_mono + float(ttl_s)
            self._expired = False
            self._frozen = False
            self._anchor_mono = mono

            if not self._calibrated:
                # 首次成功可直接校准钟面（允许一次跳变）
                self._anchor_comp = float(estimate_s)
                self._target = float(estimate_s)
                self._rate_s_per_s = 0.0
                self._calibrated = True
                return

            if self._settings.enabled:
                # 从“当时的钟面”继续调，不跳回原始钟，也不跳向新目标
                delta = float(estimate_s) - comp_now
                self._anchor_comp = comp_now
                self._target = float(estimate_s)
                if abs(delta) < 1e-15:
                    self._rate_s_per_s = 0.0
                else:
                    self._rate_s_per_s = math.copysign(
                        self._settings.max_rate_ms_per_s / 1000.0, delta)
            else:
                self._anchor_comp = float(estimate_s)
                self._target = float(estimate_s)
                self._rate_s_per_s = 0.0

    def reset(self) -> None:
        """冷启动：回到原始钟面，下一次成功重新允许阶跃校准。"""
        with self._mutex:
            mono = self._mono()
            self._anchor_mono = mono
            self._anchor_comp = 0.0
            self._target = 0.0
            self._rate_s_per_s = 0.0
            self._calibrated = False
            self._expiry_mono = None
            self._frozen = False
            self._expired = False
