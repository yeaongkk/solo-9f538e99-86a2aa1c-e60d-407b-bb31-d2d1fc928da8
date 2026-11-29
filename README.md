# 机房 NTP 中继校时演练（FastAPI + 真实 UDP）

机房设备开机时从**内网 NTP 中继**取时。本项目在本地完整演练这条链路：三台模拟
NTP 上游共用一个参考钟，可分别注入去程延迟、回程延迟、应答耗时、丢包与失联，
每台上游自身的钟面偏差也能单独设置；中继自己的原始钟带固定偏差，通过真实 UDP
NTP 探测测定偏差，并在有效期内对外给时。

本版本加入了**渐调（slew）**：换上游校时后，真实 UDP 回包由同一只连续走动的
服务钟打点，补偿速率受上限约束，钟面不跳变；是否标“同步”按**当前补偿量对偏差
区间内每个可能值**逐包实时判定。

## 1. 组成与端口

| 角色 | 进程 | 端口 |
| --- | --- | --- |
| 模拟上游 ntp1/ntp2/ntp3 | 真实 UDP NTP 服务（stratum=2），三台共用 `ReferenceClock` | UDP 11001/11002/11003 |
| 上游控制面（仅 compose 独立部署时） | FastAPI `GET/PUT /config` | HTTP 9001/9002/9003 |
| NTP 中继 | 对外 UDP NTP 服务（同步后 stratum=3，RefID=LOCK；未同步 LI=3/stratum=16） | UDP 11123 |
| 中继控制面 | FastAPI，Swagger 在 `/docs` | HTTP 8000（本地默认 18000 之外自定） |

本地嵌入式模式下，三台上游与中继跑在同一进程，配置接口直接改内存；
Docker compose 模式下上游是三个独立容器，中继跨容器发真实 UDP，配置经 HTTP 转发。

## 2. 快速开始

### 本地（无需 Docker）

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m uvicorn app.main:create_app --factory --port 18000
# 浏览器打开 http://127.0.0.1:18000/docs
```

命令行直接试取中继 UDP 回包；给次数和间隔可以连续观察渐调期间的钟面：

```bash
.venv/bin/python scripts/ntp_query.py 127.0.0.1 11123            # 取一次
.venv/bin/python scripts/ntp_query.py 127.0.0.1 11123 8 0.4      # 取 8 次，间隔 0.4s
```

### Docker compose

```bash
docker compose up --build
# 中继文档： http://localhost:8000/docs
# 中继 NTP：  UDP localhost:11123（compose 默认已开启渐调，200ms/s）
python3 scripts/ntp_query.py 127.0.0.1 11123 8 0.4
```

## 3. /docs 操作流程

1. `PUT /upstreams/{id}/config`（或快捷的 `PUT /upstreams/{id}/clock-offset`）：
   给每台上游设去程/回程延迟（ms）、应答耗时、丢包率、失联开关，以及**本台
   上游钟面偏差** `clock_offset_ms`。可只传部分字段，其他字段保持不变。
2. `PUT /slew`：**在首次校时之前**开启渐调并设置每秒可补偿的毫秒数上限
   `max_rate_ms_per_s`，必须是 `0 < rate < 1000`；`PUT /slew/rate` 只改速率。
3. `POST /sync/round`：选本轮上游（可只选一台样例上游，用 `upstream_ids:["ntp1"]`
   或 `upstream_id:"ntp1"`），填探测包数上限、整轮时限、允许误差（ms）、校时
   有效期 TTL（s），同步等待本轮结束。
4. `GET /status`：查看**当前补偿量**、渐调目标/瞬时速率、依据的偏差区间、容差、
   当前最坏残余误差、TTL 剩余，以及实际 `synced` 状态。
5. `GET /relay/query` 或 `scripts/ntp_query.py`：作为普通 NTP 客户端向中继发
   真实 UDP 请求，查看回包字段、补偿量、实测 RTT 与回包钟差。
6. `GET /sync/history`：最近 10 轮记录。`POST /relay/reset` 回到冷启动。

## 4. 校时数学（四时间戳）

`t1/t4` 读中继原始钟，`t2/t3` 读上游钟；去程耗时 d+、回程 d- 未知且非负，
中继原始钟面 = 真值 + b，上游钟面 = 真值 + u：

```
rtt = (t4-t1) - (t3-t2) = d+ + d-
est = ((t2-t1)+(t3-t4))/2 = u - b + (d+ - d-)/2     # est 约定为“上游 − 中继”
参考−中继 的可行区间 = [est - rtt/2, est + rtt/2]
```

- **单包**：区间半宽 = rtt/2。半宽 ≤ 允许误差即可单包证明达标。
- **多包**：上游同源，各包区间取**交集**；采纳交集中点作为偏差估计。补偿后
  的残余不确定度 = 交集半宽。半宽 ≤ 允许误差才建立新依据。
- 只采信**同轮、同源地址、origin 时间戳与本包 t1 匹配、且在时限内收到**的回包；
  迟到/错源/重影包一律丢弃。

## 5. 渐调、连续钟面与同步判定

服务钟：`served(t) = raw(t) + compensation(t)`，`raw` 始终按 1 倍速率走动。

- **首次成功可直接校准钟面**：补偿量一次阶跃到估计值（这是唯一允许的跳变）。
- **此后成功**（换上游 / 上游钟变了）：补偿量从**当时的值**出发，以不超过
  `max_rate_ms_per_s` 的斜率走向新目标；**方向可以中途换向**（新结果目标在
  反方向时立即以限速掉头），钟面始终连续。
- **新结果立即替换旧依据**，有效期从**成功时刻**起算；旧依据作废。
- **每个 UDP 回包实时判定**：用同一只连续钟打 recv/transmit 两个时间戳；只有
  依据未到期、且 `max(|range_low - comp|, |range_high - comp|) ≤ tolerance`
  （区间内**每个可能偏差**都满足容差）时才回 stratum=3/LI=0；否则 LI=3/stratum=16。
- **能提前达标就按最快允许速度恢复**：补偿量一进入容差带，下一包立即标同步，
  不再继续等斜坡走完。
- **校时失败**：不替换依据、不动钟面、不延长期限，沿用原来的走时和期限。
- **到期即停止额外补偿**：把补偿量冻结在到期瞬间的值，钟面按原始速率继续走，
  回包标未同步；若到期时仍在渐调、尚未达标，同样如此。

## 6. 实测结果（本机真实 UDP，原始偏差 1250ms，渐调 200ms/s）

| 场景 | 操作 | 结果 |
| --- | --- | --- |
| 首次校时 | 上游钟偏差 0，TTL 10s | 直接校准，comp=-1249.84ms，UDP Stratum=3 同步 |
| 渐调换向起点 | 上游钟偏差 +400ms，新目标 -850ms | 旧依据立即作废，comp 从 -1249.6ms 起步，逐包 LI=3 |
| 渐调速率 | 每 100ms 采样 | comp 每 100ms 涨约 20ms，即 ~200ms/s，不超过上限 |
| 达标恢复 | 到达 -849.9ms | 立即 synced，UDP 恢复 Stratum=3/LI=0，最坏残余 0.19ms |
| 中途换向 | 目标由 +400ms 改为 -400ms | comp 在 -850.3ms 处掉头，速率 -200ms/s，连续下降 |
| 到期未达标 | 目标需 8s 走完，TTL 仅 1s | 到期时 comp=-1151.7ms（未达标），冻结、速率 0，UDP LI=3 |
| 冻结后走时 | 再等 0.5s | 补偿量增量 0.000ms（不再额外补偿），钟面按原始速率走 |
| 到期后重新校时 | 上游钟偏差 0，TTL 30s | 从冻结值继续渐调，最终 comp=-1249.9ms，恢复同步 |
| 失败沿用期限 | 锁 2s 后上游失联，失败轮 TTL 填 30s | `locked_until` 不变，补偿量不变，2s 后照常 expired |

自动化测试（`pytest`，17 项全过）：NTP 数学/编解码 6 项 + 真实 UDP 端到端 5 项 +
渐调/同步判定 6 项（速率上限校验、首次校准+换向连续、渐调未完到期冻结、失败沿
用期限、区间逐值容差判定等）。

## 7. 目录

```
app/ntp.py        NTP 报文编解码、偏差区间与交集
app/clocks.py     共用参考钟 / 上游钟 / 带固定偏差的中继原始钟 / 连续服务钟（渐调）
app/upstream.py   模拟上游真实 UDP 服务（延迟/丢包/失联/钟面偏差注入）
app/engine.py     校时引擎（真实 UDP 探测、同轮采信、依据替换、TTL、同步判定）
app/relay_udp.py  中继对外 UDP NTP 服务与试取客户端
app/main.py       FastAPI 应用工厂（嵌入式 / compose 远程两种形态）
app/__main__.py   进程入口（RELAY_MODE 切换中继/上游角色）
scripts/ntp_query.py  纯标准库 UDP 试取脚本（支持连续采样）
tests/            单元与端到端集成测试
```

## 8. 余项与演练边界

- 模拟链路延迟用服务端 `sleep` 实现；宿主机调度抖动带来亚毫秒级误差，测试断言
  已留裕量。单包接收窗口默认 1s（测试夹具调到 0.2s 构造超时）。
- 渐调的“连续”是**分段线性**模型：补偿速率在目标处瞬间归零，不建模频率漂移、
  温度漂移或真实内核 disciplined clock（adjtime/chrony）。速率上限对采样间隔
  内的平均速率成立，不约束无限小尺度上的加速度。
- 到期冻结是“停止额外补偿、保留已有补偿量”；真实 PTP/NTP 也可选择把补偿量
  逐渐归零，本项目未提供该策略。
- 未实现 NTP 认证（NTS/Symmetric Key）；上游丢包为独立伯努利试验。
- compose 需本机可用 docker；当前 CI 容器内无 docker，已用一个等价的双容器
  思路（独立进程 + 真实 UDP 跨端口）验证代码路径，但未实际执行 `docker compose up`。
