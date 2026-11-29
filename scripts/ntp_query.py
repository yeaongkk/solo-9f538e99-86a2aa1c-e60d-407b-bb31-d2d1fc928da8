#!/usr/bin/env python3
"""命令行试取中继的 UDP NTP 回包（仅用标准库，可在容器外直接运行）。

用法：python scripts/ntp_query.py [host] [port] [次数] [间隔秒]

连续取多次可观察中继在“渐调中未达标（LI=3）→ 达标后恢复同步”期间的钟面
是否连续走动：打印每次的 Stratum/LI、回包钟差和与上一次的钟面增量。
"""
import socket
import sys
import time

sys.path.insert(0, ".")
from app.ntp import build_client_packet, parse_packet  # noqa: E402


def query_once(host: str, port: int, timeout: float = 2.0) -> dict:
    t_wall = time.time()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    try:
        sock.sendto(build_client_packet(t_wall), (host, port))
        data, _ = sock.recvfrom(2048)
        t4 = time.time()
    finally:
        sock.close()
    pkt = parse_packet(data)
    rtt = (t4 - t_wall) - (pkt.transmit - pkt.recv)
    return {
        "pkt": pkt,
        "rtt_ms": rtt * 1000.0,
        "offset_ms": (pkt.transmit - t4) * 1000.0,
        "recv_wall": t4,
    }


def query(host: str, port: int, timeout: float = 2.0) -> int:
    r = query_once(host, port, timeout)
    pkt = r["pkt"]
    print(f"服务器 {host}:{port} 回包：")
    print(f"  LI={pkt.li}（3=未同步告警） VN={pkt.vn} Mode={pkt.mode} "
          f"Stratum={pkt.stratum}（16=未同步）")
    print(f"  ReferenceID={pkt.ref_id!r}  Reference={pkt.ref_ts:.6f}")
    print(f"  Origin={pkt.origin:.6f}  Recv={pkt.recv:.6f}  Tx={pkt.transmit:.6f}")
    print(f"  本机实测 RTT={r['rtt_ms']:.3f} ms")
    print(f"  回包时间与本机钟差={r['offset_ms']:.3f} ms")
    print(f"  结论: {'已同步，可采用' if pkt.synced else '未同步，不得采用该时间'}")
    return 0 if pkt.synced else 2


def query_repeated(host: str, port: int, count: int, interval: float) -> int:
    """连续取时，打印服务钟是否连续走动（相邻两次 transmit 增量 vs 实际间隔）。"""
    previous = None
    last_rc = 0
    for i in range(count):
        r = query_once(host, port)
        pkt = r["pkt"]
        line = (f"[{i + 1:>2}] Stratum={pkt.stratum:<2} LI={pkt.li} "
                f"Tx={pkt.transmit:.6f} 回包钟差={r['offset_ms']:+9.3f}ms "
                f"RTT={r['rtt_ms']:6.3f}ms "
                f"{'同步' if pkt.synced else '未同步'}")
        if previous is not None:
            wall_dt = r["recv_wall"] - previous["recv_wall"]
            face_dt = pkt.transmit - previous["pkt"].transmit
            rate = (face_dt / wall_dt - 1.0) * 1000.0 if wall_dt else 0.0
            line += f"  钟面增量={face_dt:.6f}s({wall_dt:.3f}s) 相对速率={rate:+.2f}ms/s"
        print(line)
        previous = r
        last_rc = 0 if pkt.synced else 2
        if i + 1 < count:
            time.sleep(interval)
    return last_rc


if __name__ == "__main__":
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 11123
    count = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    interval = float(sys.argv[4]) if len(sys.argv) > 4 else 0.5
    try:
        if count > 1:
            sys.exit(query_repeated(host, port, count, interval))
        sys.exit(query(host, port))
    except socket.timeout:
        print("中继 UDP 无应答（超时）")
        sys.exit(1)
