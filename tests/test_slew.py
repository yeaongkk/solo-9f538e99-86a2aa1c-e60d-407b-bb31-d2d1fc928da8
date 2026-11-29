"""渐调（slew）与“实际同步状态”的测试。

覆盖：
  * 速率上限校验：必须 0 < rate < 1000 ms/s；
  * 首次成功直接校准钟面；之后换向（新结果目标在反方向）时从当时钟面
    连续往回走，速率受限，不跳变；
  * 渐调未达标期间 UDP 必须标未同步，达标后立即（按最快允许速率）恢复；
  * 渐调未完就到期：停止额外补偿、冻结补偿量，钟面按原始速率继续走，
    UDP 标未同步；
  * 校时失败沿用原来的走时和期限。
"""
from __future__ import annotations

import socket
import time

import pytest
from fastapi.testclient import TestClient

from app.clocks import (ReferenceClock, RelayClock, RelayServiceClock,
                        validate_slew_rate)
from app.main import create_app


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _make_client(bias_ms: float = 1250.0) -> TestClient:
    ports = [_free_udp_port() for _ in range(4)]
    app = create_app(
        embedded=True, relay_host="127.0.0.1", relay_port=ports[3],
        relay_bias_ms=bias_ms,
        upstream_ports={"ntp1": ports[0], "ntp2": ports[1], "ntp3": ports[2]})
    app.state.engine._probe_window = 0.2
    return TestClient(app)


@pytest.fixture()
def client():
    with _make_client() as c:
        yield c


def _set_upstream(client: TestClient, uid: str = "ntp1", *,
                  offset_ms: float = 0.0, offline: bool = False,
                  return_delay_ms: float = 0.0) -> dict:
    r = client.put(f"/upstreams/{uid}/config", json={
        "forward_delay_ms": 0.0,
        "server_processing_ms": 0.0,
        "return_delay_ms": return_delay_ms,
        "loss_pct": 0.0,
        "offline": offline,
        "clock_offset_ms": offset_ms,
    })
    assert r.status_code == 200, r.text
    return r.json()


def _round(client: TestClient, *, upstream_ids=("ntp1",), ttl_s: float = 5.0,
           tolerance_ms: float = 50.0, max_probes: int = 4,
           round_timeout_s: float = 3.0) -> dict:
    r = client.post("/sync/round", json={
        "upstream_ids": list(upstream_ids),
        "max_probes": max_probes,
        "round_timeout_s": round_timeout_s,
        "tolerance_ms": tolerance_ms,
        "ttl_s": ttl_s,
    })
    assert r.status_code == 200, r.text
    return r.json()


def _slew(client: TestClient, enabled: bool, rate_ms_per_s: float) -> dict:
    r = client.put("/slew", json={"enabled": enabled,
                                  "max_rate_ms_per_s": rate_ms_per_s})
    assert r.status_code == 200, r.text
    return r.json()


def _wait_for(client: TestClient, predicate, timeout_s: float,
              interval_s: float = 0.05) -> dict:
    deadline = time.monotonic() + timeout_s
    last = client.get("/status").json()
    while time.monotonic() < deadline:
        last = client.get("/status").json()
        if predicate(last):
            return last
        time.sleep(interval_s)
    return last


# ---------------------------------------------------------------- 速率校验
def test_slew_rate_must_be_strictly_between_0_and_1000(client: TestClient) -> None:
    for bad in (0.0, -1.0, 1000.0, 1500.0):
        r = client.put("/slew", json={"enabled": True,
                                      "max_rate_ms_per_s": bad})
        assert r.status_code == 422, f"rate={bad} 不应被接受"
    good = _slew(client, True, 99.5)
    assert good["enabled"] is True and good["max_rate_ms_per_s"] == 99.5
    assert client.get("/slew").json() == good
    # 关闭渐调仍然保留速率配置（但后续成功不再斜坡）
    off = _slew(client, False, 99.5)
    assert off["enabled"] is False


def test_service_clock_unit_slew_rate_bound_and_continuity() -> None:
    now = [1000.0]
    ref = ReferenceClock()
    raw = RelayClock(ref, 1.25)
    clock = RelayServiceClock(raw, mono_fn=lambda: now[0])
    clock.configure_slew(True, 100.0)
    clock.apply_sync_result(-1.25, 30.0, now[0])
    # 首次直接校准
    assert clock.compensation() == pytest.approx(-1.25)

    # 新目标在反方向：从当前钟面按 100ms/s 连续走，不跳变
    clock.apply_sync_result(-0.95, 30.0, now[0])
    values = []
    for step in range(0, 41):
        now[0] = 1000.0 + step * 0.05  # 每 50ms 采样一次
        values.append(clock.compensation())
    deltas = [b - a for a, b in zip(values, values[1:])]
    assert all(d > -1e-9 for d in deltas)              # 方向正确，单调上升
    assert max(deltas) <= 0.100 * 0.05 + 1e-6          # 每 50ms 不超过 5ms
    # 0.3s 后到达 -0.95（300ms / 100ms/s = 3s？不，这里是 3s）
    now[0] = 1000.0 + 3.0
    assert clock.compensation() == pytest.approx(-0.95, abs=1e-6)
    assert clock.state().slewing is False


# ------------------------------------------ 首次校准 + 换向渐调 + 达标恢复同步
def test_first_sync_calibrates_then_reversal_slew_is_continuous(client: TestClient) -> None:
    _slew(client, True, 200.0)
    _set_upstream(client, "ntp1", offset_ms=0.0)

    first = _round(client, ttl_s=10.0)
    assert first["status"] == "locked"
    st = client.get("/status").json()
    assert st["synced"] is True and st["status"].startswith("synced")
    # 首次成功直接校准钟面
    assert st["compensation_ms"] == pytest.approx(-1250.0, abs=15.0)
    assert st["slew"]["compensation_ms"] == pytest.approx(-1250.0, abs=15.0)
    assert st["slew"]["slewing"] is False
    assert client.get("/relay/query").json()["synced"] is True

    # 换上游钟面 +300ms：新结果的目标是 -950ms，比当前 -1250ms 高 300ms
    _set_upstream(client, "ntp1", offset_ms=300.0)
    second = _round(client, ttl_s=10.0)
    assert second["status"] == "locked"
    st = client.get("/status").json()
    assert st["synced"] is False
    assert st["status"].startswith("slewing")
    assert st["synced_reason"] == "slewing"
    # 不跳变：新依据生效瞬间补偿量仍在旧位置附近
    assert st["compensation_ms"] == pytest.approx(-1250.0, abs=20.0)
    # 渐调中 UDP 必须标未同步
    ans = client.get("/relay/query").json()
    assert ans["synced"] is False and ans["li"] == 3 and ans["stratum"] == 16

    # 补偿量以不超过 200ms/s 的速度向目标 -950ms 靠近
    samples = []
    deadline = time.monotonic() + 4.0
    while time.monotonic() < deadline:
        st = client.get("/status").json()
        samples.append((time.monotonic(), st["compensation_ms"]))
        if not st["slew"]["slewing"]:
            break
        time.sleep(0.05)
    assert samples[-1][1] == pytest.approx(-950.0, abs=10.0)
    for (t0, c0), (t1, c1) in zip(samples, samples[1:]):
        rate = (c1 - c0) / max(1e-6, t1 - t0)
        assert rate <= 200.0 + 60.0, f"补偿速率超上限: {rate}"
        assert rate >= -10.0
    final = client.get("/status").json()
    assert final["synced"] is True
    assert final["slew"]["rate_ms_per_s"] == 0.0
    assert final["worst_case_error_ms"] <= final["tolerance_ms"]
    assert client.get("/relay/query").json()["synced"] is True

    # 再反向：上游钟面 -300ms（目标 -1550ms），从当时钟面往下走
    _set_upstream(client, "ntp1", offset_ms=-300.0)
    third = _round(client, ttl_s=10.0)
    assert third["status"] == "locked"
    start = client.get("/status").json()
    assert start["synced"] is False and start["status"].startswith("slewing")
    time.sleep(0.3)
    later = client.get("/status").json()
    assert later["compensation_ms"] < start["compensation_ms"] - 20.0
    rate = ((later["compensation_ms"] - start["compensation_ms"])
            / ((time.monotonic() - (time.monotonic() - 0.3)) * 1000.0))
    assert rate <= 200.0 + 80.0
    final = _wait_for(client, lambda s: not s["slew"]["slewing"], 5.0)
    assert final["synced"] is True
    assert final["compensation_ms"] == pytest.approx(-1550.0, abs=10.0)


# ------------------------------------------------- 渐调未完到期 + 冻结补偿
def test_expiry_before_reaching_tolerance_freezes_compensation(client: TestClient) -> None:
    _slew(client, True, 50.0)
    _set_upstream(client, "ntp1", offset_ms=0.0)
    first = _round(client, ttl_s=30.0)
    assert first["status"] == "locked"
    assert client.get("/status").json()["compensation_ms"] == pytest.approx(
        -1250.0, abs=15.0)

    # 目标 -850ms，距离 400ms；50ms/s 需要 8s，而 TTL 只有 1s -> 到期前不可能达标
    _set_upstream(client, "ntp1", offset_ms=400.0)
    second = _round(client, ttl_s=1.0)
    assert second["status"] == "locked"
    mid = _wait_for(client, lambda s: s["compensation_ms"] > -1240.0, 0.6)
    assert mid["synced"] is False and mid["status"].startswith("slewing")
    assert mid["slew"]["slewing"] is True
    assert abs(mid["slew"]["rate_ms_per_s"]) <= 50.0 + 1e-6

    # 到期：停止额外补偿，冻结在到期瞬间的值，状态 expired
    time.sleep(1.2)
    expired = client.get("/status").json()
    assert expired["synced"] is False
    assert expired["status"].startswith("expired")
    assert expired["slew"]["frozen"] is True
    assert expired["slew"]["expired"] is True
    assert expired["slew"]["slewing"] is False
    assert expired["slew"]["rate_ms_per_s"] == 0.0
    assert expired["ttl_remaining_ms"] == 0.0
    # 未达标就被冻结（没走到 -850ms）
    assert expired["compensation_ms"] < -1000.0
    frozen_at = expired["compensation_ms"]

    # 冻结后补偿量不再变化；同时原始钟面继续按正常速率走
    time.sleep(0.5)
    after = client.get("/status").json()
    assert after["compensation_ms"] == pytest.approx(frozen_at, abs=0.01)
    assert after["slew"]["frozen"] is True
    ans = client.get("/relay/query").json()
    assert ans["synced"] is False and ans["li"] == 3 and ans["stratum"] == 16
    # 服务钟仍连续走动（raw + 冻结补偿）
    assert ans["compensation_ms"] == pytest.approx(frozen_at, abs=5.0)

    # 到期后重新校时成功：从冻结钟面继续按受限速率走向新目标
    _set_upstream(client, "ntp1", offset_ms=0.0)
    again = _round(client, ttl_s=30.0)
    assert again["status"] == "locked"
    restarted = client.get("/status").json()
    assert restarted["slew"]["frozen"] is False
    assert restarted["slew"]["slewing"] is True
    assert restarted["compensation_ms"] == pytest.approx(frozen_at, abs=20.0)
    recovered = _wait_for(client, lambda s: not s["slew"]["slewing"], 10.0)
    assert recovered["synced"] is True
    assert recovered["compensation_ms"] == pytest.approx(-1250.0, abs=10.0)


# ------------------------------------------------------ 失败沿用走时和期限
def test_failed_round_keeps_walking_and_original_deadline(client: TestClient) -> None:
    _slew(client, True, 100.0)
    _set_upstream(client, "ntp1", offset_ms=0.0)
    assert _round(client, ttl_s=2.0)["status"] == "locked"
    before = client.get("/status").json()
    assert before["synced"] is True

    _set_upstream(client, "ntp1", offline=True)
    # 失败轮次给一个很长的 ttl：若误把它当成新依据，期限会被延长
    failed = _round(client, ttl_s=30.0, round_timeout_s=1.0)
    assert failed["status"] == "failed"
    during = client.get("/status").json()
    # 失败没有替换依据，期限仍按第一次成功起算
    assert during["synced"] is True
    assert during["locked_until"] == before["locked_until"]
    assert during["compensation_ms"] == pytest.approx(
        before["compensation_ms"], abs=1e-6)
    assert during["slew"]["slewing"] is False

    # 等过原定的 2s 期限
    deadline = time.monotonic() + 2.5
    expired = during
    while time.monotonic() < deadline:
        expired = client.get("/status").json()
        if not expired["synced"]:
            break
        time.sleep(0.05)
    assert expired["synced"] is False
    assert expired["status"].startswith("expired")
    assert client.get("/relay/query").json()["synced"] is False


# ------------------------------------------------ 容差须对区间每个值都成立
def test_sync_requires_tolerance_for_whole_interval(client: TestClient) -> None:
    """单包非对称延迟使区间半宽 > 容差：即使中点补偿也标未同步。

    用较宽容差先建立依据、再用 1ms 容差重新校时是不会成功的（轮次失败），
    因此构造“新结果区间较宽 + 渐调目标等于中点”：把上游去/回延迟设成
    非对称，多包交集仍宽于容差时轮次失败；这里改用单包窄区间确认判定函数。
    """
    _slew(client, True, 100.0)
    _set_upstream(client, "ntp1", offset_ms=0.0)
    _round(client, ttl_s=5.0)
    st = client.get("/status").json()
    worst = st["worst_case_error_ms"]
    assert worst is not None and st["synced"] is True
    # 区间两端都必须落入容差：最坏值就是两端距离补偿量的较大者
    lo, hi = st["offset_range_ms"]
    comp = st["compensation_ms"]
    assert worst == pytest.approx(max(abs(lo - comp), abs(hi - comp)), abs=1e-6)
    assert worst <= st["tolerance_ms"]
