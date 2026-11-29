"""FastAPI 应用工厂：/docs 页面完成全部演练操作。

两种部署形态：
  * 本地/测试（embedded=True）：同进程内启动三台模拟上游 UDP 服务，
    配置接口直接改内存；
  * Docker compose（embedded=False）：上游是独立容器，中继通过真实
    UDP 跨容器探测，配置接口经 HTTP 转发到对应上游的控制面。
"""
from __future__ import annotations

from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, HTTPException

from .clocks import (ReferenceClock, RelayClock, RelayServiceClock,
                     UpstreamClock)
from .engine import RoundBusyError, RoundEngine, UnknownUpstreamError, UpstreamEntry
from .registry import (DEFAULT_UPSTREAM_IDS, UpstreamRegistry,
                       build_remote_registry, control_base_url)
from .relay_udp import RelayUdpServer
from .schemas import (ProbeSample, RelayState, RelayUdpAnswer, RoundRequest,
                      RoundResult, SlewConfig, SlewRequest, SlewState,
                      UpstreamConfig, UpstreamConfigOut)
from .upstream import SimulatedUpstream, UpstreamRuntimeConfig

# 模拟上游默认监听端口（嵌入式）
DEFAULT_UPSTREAM_PORTS = {"ntp1": 11001, "ntp2": 11002, "ntp3": 11003}
DEFAULT_RELAY_PORT = 11123
DEFAULT_BIAS_MS = 1250.0  # 中继原始钟固定偏差（毫秒）


def _iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def _sample_out(sample) -> ProbeSample:
    return ProbeSample(
        upstream_id=sample.upstream_id, seq=sample.seq,
        t1=sample.t1, t2=sample.t2, t3=sample.t3, t4=sample.t4,
        rtt_ms=sample.rtt * 1000.0, estimate_ms=sample.estimate * 1000.0,
        interval_low_ms=sample.lo * 1000.0, interval_high_ms=sample.hi * 1000.0)


def _round_out(outcome) -> RoundResult:
    lock = outcome.lock
    return RoundResult(
        round_id=outcome.round_id, status=outcome.status, reason=outcome.reason,
        selected_upstreams=outcome.upstream_ids, probes_sent=outcome.probes_sent,
        replies_used=len(outcome.samples), elapsed_ms=outcome.elapsed_s * 1000.0,
        offset_estimate_ms=(lock.estimate * 1000.0 if lock else None),
        offset_range_ms=((lock.range_low * 1000.0, lock.range_high * 1000.0)
                         if lock else None),
        tolerance_ms=outcome.tolerance_ms,
        locked_until=(_iso(lock.locked_wall + lock.ttl_s) if lock else None),
        samples=[_sample_out(s) for s in outcome.samples])


def create_app(*, embedded: bool = True,
               relay_host: str = "127.0.0.1", relay_port: int = DEFAULT_RELAY_PORT,
               relay_bias_ms: float = DEFAULT_BIAS_MS,
               upstream_ports: dict[str, int] | None = None) -> FastAPI:
    app = FastAPI(
        title="机房 NTP 中继校时演练",
        version="1.0",
        description=(
            "三台模拟上游共用参考钟，可分别设置去程延迟、回程延迟、应答耗时与失联；"
            "中继原始钟带固定偏差。在本页选择本轮上游并发起真实 UDP 校时，"
            "仅采信同轮按时收到的 NTP 回包，按四时间戳推算偏差范围；"
            "单包或多包交集能证明误差达标即更新中继，有效期自校时成功起算。"))
    app.state.embedded = embedded
    app.state.reference = ReferenceClock()
    app.state.relay_clock = RelayClock(app.state.reference, relay_bias_ms / 1000.0)
    app.state.relay_host = relay_host
    app.state.relay_port = relay_port

    if embedded:
        registry = UpstreamRegistry()
        app.state.upstreams: dict[str, SimulatedUpstream] = {}
        ports = dict(DEFAULT_UPSTREAM_PORTS)
        if upstream_ports:
            ports.update(upstream_ports)
        for uid in DEFAULT_UPSTREAM_IDS:
            port = ports[uid]
            upstream = SimulatedUpstream(
                uid, "127.0.0.1", port,
                UpstreamClock(app.state.reference), UpstreamRuntimeConfig())
            upstream.start()
            app.state.upstreams[uid] = upstream
            registry.add(UpstreamEntry(uid, "127.0.0.1", port))
    else:
        registry = build_remote_registry()
        app.state.upstreams = {}

    app.state.registry = registry
    app.state.service_clock = RelayServiceClock(app.state.relay_clock)
    app.state.engine = RoundEngine(
        app.state.relay_clock, registry, reference=app.state.reference,
        service_clock=app.state.service_clock)
    app.state.relay_server = RelayUdpServer(
        relay_host, relay_port, app.state.relay_clock,
        app.state.engine, app.state.reference)
    app.state.relay_server.start()

    # ---------- 状态与说明 ----------
    @app.get("/health", tags=["基础"], summary="存活检查")
    def health() -> dict:
        return {"status": "ok", "embedded": embedded,
                "upstreams": registry.ids()}

    @app.get("/status", response_model=RelayState, tags=["校时"],
             summary="查看当前补偿量、渐调速率与实际同步状态")
    def get_status() -> RelayState:
        engine: RoundEngine = app.state.engine
        clock = app.state.service_clock
        check = engine.sync_check()
        evidence = engine.current_evidence()
        cstate = clock.state()
        last = engine.last_outcome()

        slew_state = SlewState(
            enabled=cstate.slew_enabled,
            max_rate_ms_per_s=cstate.max_rate_ms_per_s,
            compensation_ms=cstate.compensation_s * 1000.0,
            target_ms=(cstate.target_s * 1000.0
                       if cstate.target_s is not None else None),
            rate_ms_per_s=cstate.rate_ms_per_s,
            slewing=cstate.slewing,
            frozen=cstate.frozen,
            expired=cstate.expired)

        if check.synced:
            status_text = "synced 已同步（依据有效且补偿量对区间内每个可能值都在容差内）"
        elif check.reason == "slewing":
            status_text = "slewing 校时依据已更新，但渐调尚未让补偿量进入容差范围（UDP 标未同步）"
        elif check.reason == "expired":
            status_text = "expired 校时依据已到期，停止额外补偿并按原始速率走时（UDP 标未同步）"
        else:
            status_text = "unsynced 尚未成功校时（UDP 标未同步）"

        if evidence is None:
            return RelayState(
                synced=False, status=status_text,
                synced_reason=check.reason,
                raw_bias_ms=app.state.relay_clock.bias * 1000.0,
                offset_estimate_ms=None, offset_range_ms=None,
                tolerance_ms=None, worst_case_error_ms=None,
                compensation_ms=cstate.compensation_s * 1000.0,
                compensation_s=cstate.compensation_s,
                slew_rate_ms_per_s=cstate.rate_ms_per_s,
                slew=slew_state,
                locked_at=None, locked_until=None, ttl_remaining_ms=None,
                round_active=engine.active,
                last_round=_round_out(last) if last else None)
        return RelayState(
            synced=check.synced, status=status_text,
            synced_reason=check.reason,
            raw_bias_ms=app.state.relay_clock.bias * 1000.0,
            offset_estimate_ms=evidence.estimate * 1000.0,
            offset_range_ms=(evidence.range_low * 1000.0,
                             evidence.range_high * 1000.0),
            tolerance_ms=evidence.tolerance_ms,
            worst_case_error_ms=check.worst_error_ms,
            compensation_ms=cstate.compensation_s * 1000.0,
            compensation_s=cstate.compensation_s,
            slew_rate_ms_per_s=cstate.rate_ms_per_s,
            slew=slew_state,
            locked_at=_iso(evidence.locked_wall),
            locked_until=_iso(evidence.locked_wall + evidence.ttl_s),
            ttl_remaining_ms=evidence.remaining_s() * 1000.0,
            round_active=engine.active,
            last_round=_round_out(last) if last else None)

    # ---------- 渐调配置 ----------
    @app.get("/slew", response_model=SlewConfig, tags=["渐调"],
             summary="查看当前渐调配置")
    def get_slew() -> SlewConfig:
        s = app.state.service_clock.state()
        return SlewConfig(enabled=s.slew_enabled,
                          max_rate_ms_per_s=s.max_rate_ms_per_s)

    @app.put("/slew", response_model=SlewConfig, tags=["渐调"],
             summary="开启/关闭渐调并设置每秒可补偿的毫秒数上限（须 >0 且 <1000）")
    def set_slew(cfg: SlewRequest) -> SlewConfig:
        try:
            app.state.service_clock.configure_slew(
                cfg.enabled, cfg.max_rate_ms_per_s)
        except ValueError as exc:
            raise HTTPException(422, str(exc))
        s = app.state.service_clock.state()
        return SlewConfig(enabled=s.slew_enabled,
                          max_rate_ms_per_s=s.max_rate_ms_per_s)

    @app.put("/slew/rate", response_model=SlewConfig, tags=["渐调"],
             summary="只设置渐调速率上限（毫秒/秒，须 >0 且 <1000），不改变开关")
    def set_slew_rate(max_rate_ms_per_s: float) -> SlewConfig:
        current = app.state.service_clock.state()
        try:
            app.state.service_clock.configure_slew(
                current.slew_enabled, max_rate_ms_per_s)
        except ValueError as exc:
            raise HTTPException(422, str(exc))
        s = app.state.service_clock.state()
        return SlewConfig(enabled=s.slew_enabled,
                          max_rate_ms_per_s=s.max_rate_ms_per_s)

    # ---------- 上游配置 ----------
    @app.get("/upstreams", response_model=list[UpstreamConfigOut],
             tags=["上游配置"], summary="列出三台上游及其延迟/失联配置")
    def list_upstreams() -> list[UpstreamConfigOut]:
        if embedded:
            return [UpstreamConfigOut(**u.snapshot())
                    for u in app.state.upstreams.values()]
        result = []
        for entry in registry.all():
            base = control_base_url(entry.upstream_id)
            try:
                resp = httpx.get(f"{base}/config", timeout=3.0)
                resp.raise_for_status()
                result.append(UpstreamConfigOut(**resp.json()))
            except httpx.HTTPError as exc:
                raise HTTPException(502, f"上游 {entry.upstream_id} 控制面不可达: {exc}")
        return result

    @app.put("/upstreams/{upstream_id}/config", response_model=UpstreamConfigOut,
             tags=["上游配置"],
             summary="设置某台上游的去程/回程延迟、应答耗时、丢包率、失联开关与钟面偏差")
    def set_upstream_config(upstream_id: str, cfg: UpstreamConfig) -> UpstreamConfigOut:
        if upstream_id not in registry.ids():
            raise HTTPException(404, f"未知上游 {upstream_id}，可选 {registry.ids()}")
        payload = cfg.model_dump()
        # 保留式更新：只覆盖请求里显式给出的字段，避免缺省值把已有配置清零
        explicit = getattr(cfg, "model_fields_set", None)
        if explicit is None:  # pragma: no cover - pydantic v1 兼容
            explicit = getattr(cfg, "__fields_set__", set())
        effective = ({k: payload[k] for k in payload if k in explicit}
                     if explicit else payload)
        if embedded:
            upstream: SimulatedUpstream = app.state.upstreams[upstream_id]
            upstream.update_config(**effective)
            return UpstreamConfigOut(**upstream.snapshot())
        base = control_base_url(upstream_id)
        try:
            # 远程容器同样只转发显式给出的字段
            resp = httpx.put(f"{base}/config", json=effective, timeout=3.0)
            resp.raise_for_status()
            return UpstreamConfigOut(**resp.json())
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"上游 {upstream_id} 控制面不可达: {exc}")

    @app.put("/upstreams/{upstream_id}/clock-offset", response_model=UpstreamConfigOut,
             tags=["上游配置"],
             summary="快速设置某台上游自身的钟面偏差（毫秒）；不改变其他配置")
    def set_clock_offset(upstream_id: str, offset_ms: float) -> UpstreamConfigOut:
        if upstream_id not in registry.ids():
            raise HTTPException(404, f"未知上游 {upstream_id}，可选 {registry.ids()}")
        if embedded:
            upstream: SimulatedUpstream = app.state.upstreams[upstream_id]
            upstream.set_clock_offset_ms(offset_ms)
            return UpstreamConfigOut(**upstream.snapshot())
        base = control_base_url(upstream_id)
        try:
            resp = httpx.get(f"{base}/config", timeout=3.0)
            resp.raise_for_status()
            current = UpstreamConfig(**resp.json())
            updated = current.model_copy(update={"clock_offset_ms": offset_ms})
            resp = httpx.put(f"{base}/config",
                             json=updated.model_dump(exclude={"upstream_id"}),
                             timeout=3.0)
            resp.raise_for_status()
            return UpstreamConfigOut(**resp.json())
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"上游 {upstream_id} 控制面不可达: {exc}")

    # ---------- 校时 ----------
    @app.post("/sync/round", response_model=RoundResult, tags=["校时"],
              summary="发起一轮真实 UDP 校时（同步等待整轮结束）")
    def run_sync_round(req: RoundRequest) -> RoundResult:
        unknown = [u for u in req.upstream_ids if u not in registry.ids()]
        if unknown:
            raise HTTPException(404, f"未知上游 {unknown}，可选 {registry.ids()}")
        engine: RoundEngine = app.state.engine
        try:
            outcome = engine.run_round(
                upstream_ids=req.upstream_ids,
                max_probes=req.max_probes,
                round_timeout_s=req.round_timeout_s,
                tolerance_ms=req.tolerance_ms,
                ttl_s=req.ttl_s)
        except RoundBusyError as exc:
            raise HTTPException(409, str(exc))
        except UnknownUpstreamError as exc:
            raise HTTPException(404, f"未知上游 {exc}")
        return _round_out(outcome)

    @app.get("/sync/history", response_model=list[RoundResult],
             tags=["校时"], summary="最近 10 轮校时记录（含失败轮）")
    def sync_history() -> list[RoundResult]:
        return [_round_out(o) for o in app.state.engine.history()]

    @app.post("/relay/reset", tags=["校时"],
              summary="清除中继当前校时依据并把服务钟复位到冷启动（首次成功可再次直接校准）")
    def reset_relay() -> dict:
        app.state.engine.clear_lock()
        return {"status": "cleared", "synced": False}

    @app.post("/relay/bias", tags=["校时"],
             summary="修改中继原始钟固定偏差（毫秒，仅演练用）")
    def set_bias(bias_ms: float) -> dict:
        app.state.relay_clock.set_bias(bias_ms / 1000.0)
        return {"raw_bias_ms": bias_ms}

    # ---------- 中继 UDP 实测 ----------
    @app.get("/relay/query", response_model=RelayUdpAnswer, tags=["中继 UDP"],
             summary="向中继发一个真实 UDP NTP 请求，查看回包、实测偏差与同步状态")
    def query_relay() -> RelayUdpAnswer:
        try:
            answer = app.state.relay_server.query()
        except OSError:
            raise HTTPException(503, "中继 UDP 端口不可达")
        return RelayUdpAnswer(**answer)

    return app


def create_upstream_control_app(upstream: SimulatedUpstream) -> FastAPI:
    """独立上游容器内的控制面（compose 模式），同时承载 UDP 模拟服务。"""
    app = FastAPI(title=f"模拟 NTP 上游 {upstream.upstream_id}", version="1.0")
    upstream.start()
    app.state.upstream = upstream

    @app.get("/health", tags=["基础"])
    def health() -> dict:
        return {"status": "ok", "upstream": upstream.upstream_id}

    @app.get("/config", response_model=UpstreamConfigOut, tags=["配置"])
    def get_config() -> UpstreamConfigOut:
        return UpstreamConfigOut(**upstream.snapshot())

    @app.put("/config", response_model=UpstreamConfigOut, tags=["配置"])
    def put_config(cfg: UpstreamConfig) -> UpstreamConfigOut:
        upstream.update_config(**cfg.model_dump())
        return UpstreamConfigOut(**upstream.snapshot())

    return app
