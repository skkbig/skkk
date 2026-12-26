"""BLE 水电表只读监测（Windows / macOS / Linux，基于 bleak）。

功能：
- 每 N 分钟（默认 5）自动通过低功耗蓝牙抄一次电表 + 水表，启动瞬间立即抄一次
- 桌面只生成一个「水电用量.csv」：左侧电表 6 列，中间空 4 列，右侧水表 6 列
- 两块表各自在数据下方空一行处写「合计（本文件累计）」行
- Excel/WPS 占用 CSV 时不丢数据：先把读数落盘暂存，表格关闭后 10 秒内自动补写，
  写成功后清除暂存；按时间戳幂等去重，不会重复记录
- 每次重写前自动备份旧表（保留最近 20 份），读旧表失败时拒绝覆盖历史
- 所有 BLE 帧均为只读请求（len=0，无 body），不发任何控制/充值命令
- 不阻止系统睡眠：睡眠期间暂停采集，醒来自动继续（可用系统电源设置让插电不合盖睡眠）

用法：
    pip install -r requirements.txt
    python meter_watch.py                # 使用同目录 config.json
    python meter_watch.py -c my.json     # 指定配置

协议说明见 docs/protocol.md
"""
import argparse
import asyncio
import csv
import json
import os
import shutil
import sys
import time
from datetime import datetime

from bleak import BleakClient, BleakScanner

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(BASE_DIR, "config.json")

# 透传模块的固定 GATT 特征（多数 BLE 串口透传模块通用）
SERVICE = "49535343-fe7d-4ae5-8fa9-9fafd205e455"
RX = "49535343-1e4d-4bd9-ba61-23c647249616"   # Notify
TX = "49535343-8841-43f4-a8d4-ecbe34729bb3"   # Write Without Response

GAP = 4       # 中间空列数
BLOCK = 6     # 每块表占 6 列
RIGHT_COL = BLOCK + GAP

# 以下全局变量在 apply_config() 中由 config.json 填充
INTERVAL_MIN = 5
OUTPUT_DIR = os.path.join(os.path.expanduser("~"), "Desktop")
MERGED_CSV = ""
PENDING_FILE = os.path.join(BASE_DIR, "meter_pending.json")
LEGACY_CSV = {"电表": "", "水表": ""}
DEVICES = []
_TARGET_MACS = set()
LATEST_DEVICES = {}
_ADV_EVENTS = {}
_SCANNER = None


def _to_int(v):
    if isinstance(v, int):
        return v
    s = str(v).strip()
    return int(s, 16) if s.lower().startswith("0x") else int(s)


def apply_config(path: str):
    """读取 config.json，填充全局运行参数。"""
    global INTERVAL_MIN, OUTPUT_DIR, MERGED_CSV, LEGACY_CSV, DEVICES, _TARGET_MACS
    if not os.path.exists(path):
        raise SystemExit(f"找不到配置文件 {path}，请先复制 config.example.json 为 config.json 并填写。")
    with open(path, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    INTERVAL_MIN = float(cfg.get("interval_min", 5))
    out = cfg.get("output_dir", "desktop")
    if not out or str(out).lower() == "desktop":
        OUTPUT_DIR = os.path.join(os.path.expanduser("~"), "Desktop")
    else:
        OUTPUT_DIR = os.path.abspath(os.path.expanduser(str(out)))
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    csv_name = cfg.get("csv_name", "水电用量.csv")
    MERGED_CSV = os.path.join(OUTPUT_DIR, csv_name)
    LEGACY_CSV = {
        "电表": os.path.join(OUTPUT_DIR, "电表用量.csv"),
        "水表": os.path.join(OUTPUT_DIR, "水表用量.csv"),
    }

    DEVICES = []
    for d in cfg.get("devices", []):
        dev = {
            "name": d["name"],
            "mac": str(d["mac"]).upper(),
            "tx_key": _to_int(d.get("tx_key", 0)),
            "rx_len": int(d["rx_len"]),
            "rx_len_byte": _to_int(d.get("rx_len_byte", 0x10)),
            "seq": tuple(_to_int(x) for x in d.get("seq", (0, 1, 2, 3))),
            "unit": d.get("unit", "度"),
            "price": float(d.get("price", 0)),
        }
        DEVICES.append(dev)
    if not DEVICES:
        raise SystemExit("config.json 中 devices 为空。")
    _TARGET_MACS = {d["mac"].upper() for d in DEVICES}


def build_frame(t: int, tx_key: int) -> bytes:
    """构造只读请求帧：明文 01 t 00 (0x10+sum) (t^0x08)，整帧异或 tx_key。"""
    b = [1, t & 255, 0]
    b.append((0x10 + sum(b)) & 255)
    b.append(t ^ 0x08)
    return bytes(x ^ tx_key for x in b)


def decode(wire: bytes, cfg: dict, expected_t: int):
    """解回包：每字节异或临时密钥 (wire[0]^0x01)，取 d[7:11] 剩余、d[11:15] 累计。"""
    if len(wire) != cfg["rx_len"]:
        raise ValueError(f"长度 {len(wire)} != {cfg['rx_len']}")
    key = wire[0] ^ 0x01
    d = bytes(b ^ key for b in wire)
    if d[0] != 0x01 or d[1] != expected_t or d[2] != cfg["rx_len_byte"]:
        raise ValueError(f"帧头/序号不符: {d[:5].hex().upper()}")
    if cfg["rx_len"] == 19:
        if ((0x10 + sum(d[:17])) & 255) != d[17]:
            raise ValueError("校验和不符")
    return {
        "remaining": int.from_bytes(d[7:11], "big") / 100.0,
        "total": int.from_bytes(d[11:15], "big") / 100.0,
    }


# ---------- BLE 扫描与读取 ----------
# 长驻扫描：水表/电表广播稀疏且水表常不带广播名，
# 用回调捕获 BLEDevice 对象并立即直连，避免 Windows 下按 MAC 字符串重连报 BleakDeviceNotFoundError
def _on_detection(device, adv):
    addr = (getattr(device, "address", "") or "").upper()
    if addr in _TARGET_MACS:
        LATEST_DEVICES[addr] = (device, time.monotonic())
        ev = _ADV_EVENTS.get(addr)
        if ev is not None:
            ev.set()


async def start_scanner():
    global _SCANNER
    if _SCANNER is None:
        _SCANNER = BleakScanner(detection_callback=_on_detection)
        await _SCANNER.start()


async def stop_scanner():
    global _SCANNER
    if _SCANNER is not None:
        try:
            await _SCANNER.stop()
        except Exception:
            pass
        _SCANNER = None


async def connect_with_discovery(mac: str, wait_sec: float = 45.0):
    """等待长驻扫描捕获目标广播，用刚收到的 BLEDevice 对象直连。"""
    key = mac.upper()
    ev = _ADV_EVENTS.setdefault(key, asyncio.Event())
    for _attempt in range(3):
        cached = LATEST_DEVICES.get(key)
        if not cached or time.monotonic() - cached[1] > 90:
            ev.clear()
            try:
                await asyncio.wait_for(ev.wait(), timeout=wait_sec)
            except asyncio.TimeoutError:
                break
            cached = LATEST_DEVICES.get(key)
        if not cached or time.monotonic() - cached[1] > 90:
            break
        try:
            c = BleakClient(cached[0], timeout=10.0)
            await c.connect()
            if c.is_connected:
                return c
        except Exception:
            ev.clear()
            try:
                await asyncio.wait_for(ev.wait(), timeout=15.0)
            except asyncio.TimeoutError:
                pass
    # 兜底：按 MAC 字符串直连
    try:
        c = BleakClient(mac, timeout=6.0)
        await c.connect()
        if c.is_connected:
            return c
    except Exception:
        pass
    return None


async def read_device(cfg: dict):
    """同一连接内轮换多个请求编号（表会抑制重复编号），最多两轮连接。"""
    for _round in range(2):
        client = await connect_with_discovery(cfg["mac"])
        if client is None:
            continue
        try:
            ev = asyncio.Event()
            buf = []

            def on_notify(_, data: bytearray):
                buf.append(bytes(data))
                ev.set()

            await client.start_notify(RX, on_notify)
            for t in cfg["seq"]:
                ev.clear()
                buf.clear()
                frame = build_frame(t, cfg["tx_key"])
                await client.write_gatt_char(TX, frame, response=False)
                try:
                    await asyncio.wait_for(ev.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    continue
                try:
                    return decode(buf[0], cfg, t)
                except Exception as e:
                    print(f"  [{cfg['name']}] 回包解析失败: {e}", flush=True)
                    continue
        except Exception as e:
            print(f"  [{cfg['name']}] 读取异常: {type(e).__name__}: {e}", flush=True)
        finally:
            try:
                if client.is_connected:
                    await client.stop_notify(RX)
            except Exception:
                pass
            await client.disconnect()
    return None


# ---------- CSV 读写 ----------
def _read_block(path: str, start_col: int = 0):
    """从合并表或旧单表读出某一侧的 6 列数据行；读失败必须抛出，禁止静默当空表。"""
    rows = []
    if not os.path.exists(path):
        return rows
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        lines = list(csv.reader(f))
    for line in lines[1:]:
        if not line or not line[start_col:start_col + 1] or line[start_col].startswith("合计"):
            continue
        cell = (line + [""] * (start_col + BLOCK))[start_col:start_col + BLOCK]
        if not cell[0]:
            continue
        try:
            datetime.strptime(cell[0], "%Y-%m-%d %H:%M:%S")
            float(cell[1])
            float(cell[2])
        except Exception:
            continue
        rows.append(cell)
    return rows


def _calc_stats(cfg: dict, rows: list):
    """按本块第一条剩余与最后一条剩余算累计用量与金额（忽略空行）。"""
    valid = [r for r in rows if r and r[0]]
    if not valid:
        return 0.0, 0.0, 0.0, 0.0
    first = float(valid[0][1])
    last = float(valid[-1][1])
    total = max(0.0, round(first - last, 2))
    return total, round(total * cfg["price"], 2), first, last


def _backup_merged():
    """重写前先留一份备份，最多保留最近 20 份。"""
    if not os.path.exists(MERGED_CSV):
        return
    d = os.path.join(BASE_DIR, "meter_backup")
    try:
        os.makedirs(d, exist_ok=True)
        dst = os.path.join(d, f"水电用量_备份_{datetime.now():%Y%m%d_%H%M%S}.csv")
        shutil.copyfile(MERGED_CSV, dst)
        files = sorted(os.path.join(d, x) for x in os.listdir(d) if x.endswith(".csv"))
        for p in files[:-20]:
            os.remove(p)
    except Exception:
        pass


def append_merged(results: dict):
    """整表重写合并 CSV：左电表 + 空 4 列 + 右水表，各自底部带合计行。"""
    cfg_e, cfg_w = DEVICES[0], DEVICES[1]
    if os.path.exists(MERGED_CSV):
        try:
            e_rows = _read_block(MERGED_CSV, 0)
            w_rows = _read_block(MERGED_CSV, RIGHT_COL)
            with open(MERGED_CSV, "r", encoding="utf-8-sig", newline="") as _f:
                _old = list(csv.reader(_f))
            if len(_old) > 1 and not e_rows and not w_rows:
                raise ValueError("旧表有内容但解析为空")
        except Exception as e:
            print(f"  [写文件] 读取旧表失败({type(e).__name__}: {e})，为防覆盖历史已跳过本次写盘", flush=True)
            return None
    else:
        # 首次运行：把同目录旧的两个 CSV 数据迁移进来（没有旧表则为空）
        try:
            e_rows = _read_block(LEGACY_CSV["电表"], 0)
            w_rows = _read_block(LEGACY_CSV["水表"], 0)
        except Exception as e:
            print(f"  [写文件] 读取旧单表失败({type(e).__name__})，跳过本次写盘", flush=True)
            return None

    def make_row(cfg, item):
        if item is None:
            return [""] * BLOCK
        ts, r = item
        prev = None
        for row in (e_rows if cfg["name"] == cfg_e["name"] else w_rows):
            if row[0]:
                prev = (datetime.strptime(row[0], "%Y-%m-%d %H:%M:%S"), float(row[2]))
        delta = 0.0
        power_w = 0.0
        if prev is not None:
            delta = max(0.0, round(r["total"] - prev[1], 2))
            minutes = (ts - prev[0]).total_seconds() / 60.0
            if minutes > 0:
                power_w = delta * 1000.0 / (minutes / 60.0)
        return [f"{ts:%Y-%m-%d %H:%M:%S}", f"{r['remaining']:.2f}", f"{r['total']:.2f}",
                f"{delta:.2f}", f"{power_w:.0f}", f"{delta * cfg['price']:.2f}"]

    e_rows.append(make_row(cfg_e, results.get(cfg_e["name"])))
    w_rows.append(make_row(cfg_w, results.get(cfg_w["name"])))
    n = max(len(e_rows), len(w_rows))
    e_rows += [[""] * BLOCK] * (n - len(e_rows))
    w_rows += [[""] * BLOCK] * (n - len(w_rows))

    e_total, e_cost, e_first, e_last = _calc_stats(cfg_e, e_rows)
    w_total, w_cost, w_first, w_last = _calc_stats(cfg_w, w_rows)

    def header(cfg):
        return ["时间", f"剩余({cfg['unit']})", f"累计({cfg['unit']})",
                f"较上次增量({cfg['unit']})", "折算功率(W)",
                f"估算金额(元, {cfg['price']}元/{cfg['unit']})"]

    tmp = MERGED_CSV + ".tmp"
    try:
        _backup_merged()
        with open(tmp, "w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(header(cfg_e) + [""] * GAP + header(cfg_w))
            for er, wr in zip(e_rows, w_rows):
                w.writerow(er + [""] * GAP + wr)
            w.writerow([])
            w.writerow(["合计（本文件累计）", f"起始剩余 {e_first:.2f}",
                        f"结束剩余 {e_last:.2f}", f"{e_total:.2f}", "", f"{e_cost:.2f}"]
                       + [""] * GAP
                       + ["合计（本文件累计）", f"起始剩余 {w_first:.2f}",
                          f"结束剩余 {w_last:.2f}", f"{w_total:.2f}", "", f"{w_cost:.2f}"])
        os.replace(tmp, MERGED_CSV)
    except PermissionError:
        try:
            os.remove(tmp)
        except Exception:
            pass
        return None
    return {cfg_e["name"]: (e_total, e_cost), cfg_w["name"]: (w_total, w_cost)}


# ---------- 暂存队列（Excel 占用时保底） ----------
def load_pending():
    """读取尚未写入 CSV 的暂存读数。"""
    try:
        with open(PENDING_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def clear_pending():
    """全部写入成功后直接删除缓存文件，不留空壳。"""
    try:
        os.remove(PENDING_FILE)
    except FileNotFoundError:
        pass


def save_pending(items: list):
    if not items:
        clear_pending()
        return
    tmp = PENDING_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(items, f, ensure_ascii=False)
    os.replace(tmp, PENDING_FILE)


def _existing_timestamps():
    """读取合并 CSV 中已写入的时间戳，用于幂等去重。"""
    out = set()
    if not os.path.exists(MERGED_CSV):
        return out
    try:
        with open(MERGED_CSV, "r", encoding="utf-8-sig", newline="") as f:
            for line in csv.reader(f):
                if line and line[0] and not line[0].startswith("合计"):
                    out.add(line[0])
                if len(line) > RIGHT_COL and line[RIGHT_COL] and not line[RIGHT_COL].startswith("合计"):
                    out.add(line[RIGHT_COL])
    except Exception:
        pass
    return out


def enqueue(ts: datetime, results: dict):
    """先把本轮读数落盘到暂存文件，保证绝不丢数据。"""
    items = load_pending()
    items.append({
        "ts": f"{ts:%Y-%m-%d %H:%M:%S}",
        "results": {name: {"remaining": r["remaining"], "total": r["total"]}
                    for name, (_, r) in results.items()},
    })
    save_pending(items)
    return len(items)


def flush_pending():
    """按时间顺序补写暂存读数；写入成功即删除缓存，且按时间戳去重防重复。"""
    items = load_pending()
    if not items:
        return True, 0, None
    existing = _existing_timestamps()
    last_stats = None
    for idx, it in enumerate(items):
        try:
            ts_str = it["ts"]
            ts = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
            results = {name: (ts, r) for name, r in it["results"].items()}
        except Exception:
            continue
        if ts_str in existing:
            continue  # 已写入过，跳过，避免重复记录
        stats = append_merged(results)
        if stats is None:
            save_pending(items[idx:])
            return False, len(items) - idx, last_stats
        existing.add(ts_str)
        last_stats = stats
    clear_pending()
    return True, 0, last_stats


async def pending_watcher():
    """表格一旦关闭，10 秒内自动把暂存的读数补写进去，不必等下个周期。"""
    while True:
        await asyncio.sleep(10)
        if load_pending():
            ok, left, _ = flush_pending()
            if ok:
                print("  [缓存] 表格已关闭，暂存读数已全部补写", flush=True)
            else:
                print(f"  [缓存] 表格仍被占用，{left} 条继续暂存", flush=True)


# ---------- 主流程 ----------
async def do_cycle():
    """抄一次电表 + 水表，显示读数并立刻写入 CSV。"""
    cycle_start = datetime.now()
    results = {}
    for cfg in DEVICES:
        print(f"[{cycle_start:%H:%M:%S}] 正在读取{cfg['name']}...", flush=True)
        r = await read_device(cfg)
        if r is None:
            print(f"[{datetime.now():%H:%M:%S}] {cfg['name']}：本次未读到（下周期重试）", flush=True)
            continue
        # 同一周期左右两表用同一个时间戳，表格行对齐
        results[cfg["name"]] = (cycle_start, r)
    if results:
        enqueue(cycle_start, results)
    ok, left, stats = flush_pending()
    for cfg in DEVICES:
        item = results.get(cfg["name"])
        if item is None:
            continue
        ts, r = item
        tail = ""
        if ok and stats and cfg["name"] in stats:
            total_used, total_cost = stats[cfg["name"]]
            tail = f" || 本文件累计 {total_used:.2f} {cfg['unit']} / {total_cost:.2f} 元"
        print(f"[{ts:%H:%M:%S}] {cfg['name']}：剩余 {r['remaining']:.2f} {cfg['unit']} | "
              f"累计 {r['total']:.2f} {cfg['unit']}{tail}", flush=True)
    if not ok:
        print(f"  [缓存] 表格正被占用，读数已暂存（共 {left} 条待补写）", flush=True)
    return cycle_start, results, stats, ok


async def main():
    await start_scanner()
    asyncio.create_task(pending_watcher())
    print(f"水电监测已启动 | 每 {INTERVAL_MIN:g} 分钟抄一次表 | 无限运行", flush=True)
    print(f"数据文件：{MERGED_CSV}（左侧{DEVICES[0]['name']}，右侧{DEVICES[1]['name']}，各带合计行）", flush=True)
    print("按 Ctrl+C 或直接关窗口即可停止；系统睡眠时会暂停、醒来自动继续", flush=True)
    print("表格打开时读数会先存到暂存文件，关闭表格后自动补写，不会丢记录", flush=True)
    ok, left, _ = flush_pending()
    if not ok:
        print(f"  [缓存] 尚有 {left} 条暂存读数，等表格关闭后自动补写", flush=True)

    # 每次启动立刻抄一次表并写盘，汇总当前使用情况
    print("=" * 60, flush=True)
    print("启动即时抄表：正在读取水/电表当前使用情况并写入 CSV（约 10~60 秒）...", flush=True)
    t0 = datetime.now()
    cycle_start, results, stats, written = await do_cycle()
    print("=" * 60, flush=True)
    print(f"启动即时抄表完成（耗时 {(datetime.now() - t0).total_seconds():.1f} 秒）", flush=True)
    if stats:
        for cfg in DEVICES:
            used, cost = stats.get(cfg["name"], (0.0, 0.0))
            item = results.get(cfg["name"])
            if item:
                r = item[1]
                print(f"  {cfg['name']}：当前剩余 {r['remaining']:.2f} {cfg['unit']} | "
                      f"本文件累计已用 {used:.2f} {cfg['unit']} / {cost:.2f} 元", flush=True)
        print(f"  本次读数已写入：{MERGED_CSV}", flush=True)
    elif results:
        print("  表格正被 Excel/WPS 占用，本次读数已暂存，关闭表格后自动补写", flush=True)
    else:
        print("  本次未能读到表，将在下个周期自动重试", flush=True)
    print(f"之后每 {INTERVAL_MIN:g} 分钟自动抄一次表", flush=True)
    print("=" * 60, flush=True)

    try:
        while True:
            cycle_start, _, _, _ = await do_cycle()
            elapsed = (datetime.now() - cycle_start).total_seconds()
            await asyncio.sleep(max(1.0, INTERVAL_MIN * 60 - elapsed))
    finally:
        await stop_scanner()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="BLE 水电表只读监测")
    ap.add_argument("-c", "--config", default=CONFIG_FILE, help="配置文件路径，默认同目录 config.json")
    args = ap.parse_args()
    apply_config(args.config)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n已停止监测", flush=True)
