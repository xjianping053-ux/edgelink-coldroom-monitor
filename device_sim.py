import argparse
import math
import re
import socket
import sys
import time


def send_messages(args):
    sequence = args.start_sequence
    last_sequence = sequence + args.count - 1
    retry_delay = 0.25

    # Keep the current sequence until the gateway confirms its write.
    while sequence <= last_sequence:
        try:
            with socket.create_connection((args.host, args.port), timeout=3) as client:
                with client.makefile("rb") as replies:
                    while sequence <= last_sequence:
                        message = f"{args.device_id} {sequence} temperature={args.temperature}\n"
                        print(f"发送序列号 {sequence}", flush=True)
                        client.sendall(message.encode("ascii"))
                        reply = replies.readline(16)
                        if not reply or not reply.endswith(b"\n"):
                            raise ConnectionError("连接中断或未收到完整回复")
                        if reply != b"OK\n":
                            print(f"序列号 {sequence} 被拒绝或收到异常回复：{reply!r}",
                                  file=sys.stderr)
                            return 1

                        print(f"序列号 {sequence} 已确认", flush=True)
                        sequence += 1
                        retry_delay = 0.25
        except OSError as error:
            print(f"序列号 {sequence} 尚未确认，{retry_delay:g} 秒后重连：{error}",
                  flush=True)
            time.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 5)

    print(f"完成，共确认 {args.count} 条消息", flush=True)
    return 0


def main():
    parser = argparse.ArgumentParser(description="向 EdgeLink 发送消息并自动补发")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--device-id", default="device-sim")
    parser.add_argument("--start-sequence", type=int, default=1)
    parser.add_argument("--count", type=int, default=2)
    parser.add_argument("--temperature", type=float, default=23.5)
    args = parser.parse_args()

    if not 1 <= args.port <= 65535:
        parser.error("端口必须在 1 到 65535 之间")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", args.device_id):
        parser.error("设备 ID 只能包含字母、数字、下划线和连字符")
    if (args.start_sequence < 0 or args.count < 1 or
            args.start_sequence + args.count - 1 > (1 << 63) - 1):
        parser.error("消息数量必须大于 0，且序列号必须在 SQLite 的整数范围内")
    if not math.isfinite(args.temperature):
        parser.error("温度必须是有限数值")

    try:
        return send_messages(args)
    except KeyboardInterrupt:
        print("\n模拟器已停止", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
