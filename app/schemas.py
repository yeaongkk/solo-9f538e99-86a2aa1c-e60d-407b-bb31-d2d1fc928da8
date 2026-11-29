"""Pydantic 请求/响应模型（/docs 表单与中文描述）。"""
from __future__ import annotations

from pydantic import AliasChoices, BaseModel, Field, model_validator


class UpstreamConfig(BaseModel):
    forward_delay_ms: float = Field(0.0, ge=0, description="去程链路延迟（毫秒），探测包到达上游前注入")
    server_processing_ms: float = Field(0.0, ge=0, description="上游收到请求后到发出应答的处理耗时（毫秒）")
    return_delay_ms: float = Field(0.0, ge=0, description="回程链路延迟（毫秒），应答回到中继前注入")
    loss_pct: float = Field(0.0, ge=0, le=100, description="丢包概率（0-100），命中则该包静默丢弃")
    offline: bool = Field(False, description="失联开关：true 时该上游不响应任何探测")
    clock_offset_ms: float = Field(
        0.0,
        validation_alias=AliasChoices("clock_offset_ms", "clock_bias_ms",
                                      "offset_ms", "bias_ms"),
        description="本台上游自身的钟面偏差（毫秒）：上游时间戳 = 参考钟 + 该偏差；每轮校时前可单独设置")


class UpstreamConfigOut(UpstreamConfig):
    upstream_id: str = Field(..., description="上游标识 ntp1/ntp2/ntp3")
    host: str
    port: int


class RoundRequest(BaseModel):
    upstream_ids: list[str] = Field(
        default_factory=list,
        description="本轮选用的上游标识；可只选一台样例上游，如 [\"ntp1\"]")
    upstream_id: str | None = Field(
        None, description="等价于只选一台样例上游的快捷写法；与 upstream_ids 至少给一个")
    max_probes: int = Field(
        4, ge=1, le=64,
        validation_alias=AliasChoices("max_probes", "probe_limit", "probes"),
        description="探测包数上限（所有入选上游合计）")
    round_timeout_s: float = Field(
        5.0, gt=0, le=120,
        validation_alias=AliasChoices("round_timeout_s", "timeout_s"),
        description="整轮时限（秒），到时立即结算")
    tolerance_ms: float = Field(
        ..., gt=0,
        validation_alias=AliasChoices("tolerance_ms", "allowed_error_ms",
                                      "tolerance"),
        description="允许误差（毫秒）：区间内每个可能偏差补偿后的残余误差都要落入该范围")
    ttl_s: float = Field(
        ..., gt=0, le=86400,
        validation_alias=AliasChoices("ttl_s", "validity_s", "ttl"),
        description="校时有效期（秒）：自校时成功时刻起算")

    @model_validator(mode="after")
    def _require_upstream(self):
        ids = list(self.upstream_ids)
        if self.upstream_id and self.upstream_id not in ids:
            ids.append(self.upstream_id)
        if not ids:
            raise ValueError("请至少选择一台上游（upstream_ids 或 upstream_id）")
        self.upstream_ids = ids
        return self


class ProbeSample(BaseModel):
    upstream_id: str
    seq: int
    t1: float = Field(..., description="中继发送时刻（中继原始钟，UNIX 秒）")
    t2: float = Field(..., description="上游接收时刻（参考钟）")
    t3: float = Field(..., description="上游应答发送时刻（参考钟）")
    t4: float = Field(..., description="中继收到回包时刻（中继原始钟）")
    rtt_ms: float
    estimate_ms: float
    interval_low_ms: float
    interval_high_ms: float


class RoundResult(BaseModel):
    round_id: int
    status: str = Field(..., description="locked 校时成功 / failed 校时失败")
    reason: str
    selected_upstreams: list[str]
    probes_sent: int
    replies_used: int = Field(..., description="同轮按时收到并用于推算的回包数")
    elapsed_ms: float
    offset_estimate_ms: float | None = Field(None, description="锁定的偏差点估计（参考钟 − 中继钟，毫秒；校正时加到中继钟面上）")
    offset_range_ms: tuple[float, float] | None = Field(None, description="多包交集给出的偏差范围（毫秒，参考−中继）")
    tolerance_ms: float | None = None
    locked_until: str | None = Field(None, description="校时有效期截止时间（UTC ISO）")
    samples: list[ProbeSample]


class SlewRequest(BaseModel):
    enabled: bool = Field(
        default=True,
        validation_alias=AliasChoices("enabled", "slew_enabled"),
        description="是否开启渐调：首次成功仍直接校准钟面，此后成功只按受限速率斜坡逼近新值")
    max_rate_ms_per_s: float = Field(
        default=100.0, gt=0, lt=1000,
        validation_alias=AliasChoices(
            "max_rate_ms_per_s", "rate_ms_per_s", "max_slew_ms_per_s",
            "rate_ms_s", "max_ms_per_s", "max_compensation_ms_per_s",
            "slew_rate_ms_per_s", "max_rate"),
        description="渐调速率上限（毫秒/秒），严格大于 0 且严格小于 1000；补偿速率始终不超过它")


class SlewConfig(BaseModel):
    enabled: bool
    max_rate_ms_per_s: float


class SlewState(BaseModel):
    enabled: bool
    max_rate_ms_per_s: float
    compensation_ms: float = Field(..., description="当前叠加在原始钟面上的补偿量（毫秒）")
    target_ms: float | None = Field(None, description="当前渐调目标（毫秒）；未校时为空")
    rate_ms_per_s: float = Field(..., description="当前瞬时补偿速率（毫秒/秒，带符号）")
    slewing: bool = Field(..., description="是否正在渐调")
    frozen: bool = Field(..., description="到期后是否已冻结补偿量")
    expired: bool = Field(..., description="当前校时依据是否已到期")


class RelayState(BaseModel):
    synced: bool = Field(..., description="实际同步状态：依据未到期且当前补偿量对偏差区间内每个可能值都满足容差")
    status: str = Field(..., description="synced 已同步 / slewing 渐调中尚未达标 / expired 依据已到期 / unsynced 尚未校时")
    synced_reason: str = Field(..., description="给出该同步状态的具体依据")
    raw_bias_ms: float = Field(..., description="中继原始钟固定偏差（模拟配置，毫秒）")
    offset_estimate_ms: float | None = Field(None, description="当前生效的校正偏差估计（参考 − 中继，毫秒）")
    offset_range_ms: tuple[float, float] | None = Field(None, description="当前依据的偏差可行区间（毫秒）")
    tolerance_ms: float | None = Field(None, description="当前依据允许的补偿后残余误差（毫秒）")
    worst_case_error_ms: float | None = Field(None, description="当前补偿量下，区间内最坏可能值的残余误差（毫秒）")
    compensation_ms: float = Field(..., description="当前实际补偿量（毫秒）")
    compensation_s: float = Field(..., description="当前实际补偿量（秒），与 compensation_ms 同值")
    slew_rate_ms_per_s: float = Field(..., description="当前瞬时补偿速率（毫秒/秒，带符号）")
    slew: SlewState = Field(..., description="渐调细节")
    locked_at: str | None = None
    locked_until: str | None = None
    ttl_remaining_ms: float | None = None
    round_active: bool = False
    last_round: RoundResult | None = None
    locked_at: str | None = None
    locked_until: str | None = None
    ttl_remaining_ms: float | None = None
    round_active: bool = False
    last_round: RoundResult | None = None


class RelayUdpAnswer(BaseModel):
    reachable: bool
    synced: bool
    li: int
    stratum: int
    reference_id: str
    rtt_ms: float | None
    relay_offset_ms: float | None = Field(
        None, description="中继回包 transmit 与参考真值之差（毫秒），用于直观查看校正效果")
    compensation_ms: float | None = Field(None, description="回包时刻的实际补偿量（毫秒）")
    worst_case_error_ms: float | None = Field(None, description="回包时刻区间内最坏残余误差（毫秒）")
    packet_summary: str
