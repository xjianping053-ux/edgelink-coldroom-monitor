import argparse
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import datetime
from itertools import groupby
import json
import math
from pathlib import Path
import sqlite3
import sys
import time


@dataclass
class Alert:
    start_sequence: int
    confirmed_sequence: int
    last_high_sequence: int
    peak_temperature: float
    ended_by: str | None = None


def device_state(samples, threshold, consecutive, offline_after, now):
    alerts = []
    high_count = 0
    previous = None
    active = None

    for _, sequence, temperature, received_at in samples:
        gap = previous is not None and sequence != previous + 1
        if gap or temperature <= threshold:
            if active is not None:
                active.ended_by = "gap" if gap else "normal_temperature"
                active = None
            high_count = 0

        if temperature > threshold:
            if high_count == 0:
                start_sequence = sequence
                peak = temperature
            high_count += 1
            peak = max(peak, temperature)
            if high_count == consecutive:
                active = Alert(start_sequence, sequence, sequence, peak)
                alerts.append(active)
            elif active is not None:
                active.last_high_sequence = sequence
                active.peak_temperature = peak
        previous = sequence

    if received_at is None:
        reporting = "unknown"
    elif now - received_at >= offline_after:
        reporting = "offline"
    else:
        reporting = "recent"

    return {
        "reporting": reporting,
        "latest_sequence": sequence,
        "latest_temperature": temperature,
        "last_report_at": received_at,
        "consecutive_high": high_count,
        "temperature_state": "alert" if active else "high" if high_count else "normal",
        "alerts": [asdict(alert) for alert in alerts],
    }


def snapshot(database, threshold, consecutive, offline_after, now):
    uri = database.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        rows = connection.execute("""
            SELECT messages.device_id, sequence_id, temperature, received_at
            FROM messages LEFT JOIN device_receipts USING (device_id)
            ORDER BY messages.device_id, sequence_id
        """)
        return {
            device: device_state(samples, threshold, consecutive, offline_after, now)
            for device, samples in groupby(rows, key=lambda row: row[0])
        }


def print_snapshot(devices):
    reporting_labels = {"recent": "近期有上报", "offline": "离线（上报超时）", "unknown": "上报时间未知"}
    temperature_labels = {"normal": "正常", "high": "超温待确认", "alert": "持续超温告警"}
    end_labels = {None: "进行中", "gap": "后续数据缺失", "normal_temperature": "温度已恢复"}
    if not devices:
        print("尚未收到任何设备的数据。")
    for device, state in devices.items():
        timestamp = state["last_report_at"]
        last_report = datetime.fromtimestamp(timestamp).astimezone().isoformat(timespec="seconds") \
            if timestamp is not None else "未知"
        print(f"{device} | {reporting_labels[state['reporting']]} | 最近上报 {last_report}")
        print(f"  最后一条已知温度 {state['latest_temperature']:g} °C"
              f"（序列号 {state['latest_sequence']}） | {temperature_labels[state['temperature_state']]}")
        for alert in state["alerts"]:
            print(f"  告警 #{alert['start_sequence']}–{alert['last_high_sequence']}"
                  f"（第 {alert['confirmed_sequence']} 条确认，最高 {alert['peak_temperature']:g} °C）"
                  f" | {end_labels[alert['ended_by']]}")


def main():
    parser = argparse.ArgumentParser(description="查看 EdgeLink 冷库温度和设备上报状态")
    parser.add_argument("--db", type=Path, default=Path("edgelink.db"))
    parser.add_argument("--threshold", type=float, default=5.0, help="超温阈值，单位 °C")
    parser.add_argument("--consecutive", type=int, default=3, help="触发告警所需的连续超温条数")
    parser.add_argument("--offline-after", type=float, default=30, help="上报超时秒数")
    parser.add_argument("--watch", action="store_true", help="每秒检查设备状态，状态变化时输出")
    parser.add_argument("--json", action="store_true", help="以 JSON 输出快照")
    args = parser.parse_args()
    if (not math.isfinite(args.threshold) or args.consecutive < 1 or
            not math.isfinite(args.offline_after) or args.offline_after <= 0):
        parser.error("阈值须为有限数值，连续条数和离线超时须大于零")

    previous = None
    try:
        while True:
            devices = snapshot(args.db, args.threshold, args.consecutive, args.offline_after, time.time())
            if not args.watch or devices != previous:
                if args.json:
                    print(json.dumps(devices, ensure_ascii=False), flush=True)
                else:
                    if previous is not None:
                        print()
                    print_snapshot(devices)
                    sys.stdout.flush()
                previous = devices
            if not args.watch:
                return 0
            time.sleep(1)
    except sqlite3.Error as error:
        print(f"读取监测数据库失败，请先启动新版网关。{error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
