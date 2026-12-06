import argparse
import asyncio
from contextlib import ExitStack, closing, contextmanager
import json
import math
import os
from pathlib import Path
import re
import select
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time


@contextmanager
def gateway(binary, directory, port=0, **settings):
    with subprocess.Popen([binary, str(port)], cwd=directory, stdout=subprocess.PIPE,
                          env={**os.environ, **settings}) as process:
        try:
            if not select.select([process.stdout], [], [], 5)[0]:
                raise RuntimeError("Gateway startup timed out")
            line = process.stdout.readline()
            match = re.fullmatch(rb"Listening on 127\.0\.0\.1:(\d+)\n", line)
            if not match:
                raise RuntimeError(f"Gateway startup failed: {line!r}")
            yield process, int(match[1])
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)


def connection(port):
    return socket.create_connection(("127.0.0.1", port), timeout=5)


def query(directory, sql):
    with closing(sqlite3.connect(directory / "edgelink.db")) as database:
        return database.execute(sql).fetchall()


def crash_before_ack(binary, fault_binary, directory):
    simulator = Path(__file__).resolve().parents[1] / "device_sim.py"
    with gateway(fault_binary, directory, EDGELINK_TEST_EXIT_BEFORE_ACK="1") as (crash, port):
        command = [sys.executable, simulator, "--port", str(port), "--count", "1"]
        with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as device:
            try:
                assert crash.wait(timeout=5) == 99
                assert query(directory, "SELECT * FROM messages") == [("device-sim", 1, 23.5)]
                with gateway(binary, directory, port):
                    log, _ = device.communicate(timeout=8)
                    assert device.returncode == 0, log
                    assert log.splitlines().count("发送序列号 1") == 2, log
                    assert query(directory, "SELECT * FROM messages") == [("device-sim", 1, 23.5)]
            finally:
                if device.poll() is None:
                    device.kill()
    print("PASS: crash after commit before ACK; automatic retransmission remains one row")


def stalled_writer(fault_binary, directory):
    capacity = 128
    gate = directory / "release_writer"
    with gateway(fault_binary, directory, EDGELINK_TEST_WRITE_GATE=str(gate)) as (_, port):
        with ExitStack() as devices:
            clients = [devices.enter_context(connection(port)) for _ in range(capacity + 1)]
            for index, device in enumerate(clients):
                device.sendall(f"load-{index} 1 temperature=25\n".encode("ascii"))

            readable, _, _ = select.select(clients, [], [], 5)
            assert len(readable) == 1 and (directory / "writer_waiting").exists()
            rejected = readable[0]
            assert rejected.recv(3) == b"", "a full queue must close without ACK"
            rejected_index = clients.index(rejected)
            assert query(directory, "SELECT count(*) FROM messages") == [(0,)]

            with connection(port) as invalid, invalid.makefile("rb") as reply:
                invalid.settimeout(1)
                invalid.sendall(b"device-002 abc temperature=25\n")
                assert reply.readline() == b"ERR\n", "validation should run while SQLite stalls"

            gate.touch()
            for device in clients:
                if device is not rejected:
                    with device.makefile("rb") as reply:
                        assert reply.readline() == b"OK\n"
            with connection(port) as retry, retry.makefile("rb") as replies:
                message = f"load-{rejected_index} 1 temperature=25\n".encode("ascii")
                retry.sendall(message + message)
                assert replies.readline() == replies.readline() == b"OK\n"
            assert query(directory, "SELECT count(*) FROM messages") == [(capacity + 1,)]

            with connection(port) as oversized:
                oversized.sendall(b"x" * 4097)
                assert oversized.recv(3) == b""
    print("PASS: stalled database, responsive validation, 128-write cap, retry, and frame limit")


def coldroom_monitoring(binary, directory):
    monitor = Path(__file__).resolve().parents[1] / "coldroom_monitor.py"
    database_path = directory / "edgelink.db"
    with closing(sqlite3.connect(database_path)) as database, database:
        database.execute("""CREATE TABLE messages (
            device_id TEXT NOT NULL, sequence_id INTEGER NOT NULL,
            temperature REAL NOT NULL, PRIMARY KEY (device_id, sequence_id))""")
        database.execute("INSERT INTO messages VALUES ('legacy', 7, 4)")

    def read_monitor():
        result = subprocess.check_output([sys.executable, monitor, "--db", database_path,
                                          "--json", "--offline-after", "3600"], text=True)
        return json.loads(result)

    def send(port, sequence, temperature):
        with connection(port) as sensor, sensor.makefile("rb") as response:
            sensor.sendall(f"cold-A {sequence} temperature={temperature}\n".encode("ascii"))
            assert response.readline() == b"OK\n"

    with gateway(binary, directory) as (_, port):
        assert read_monitor()["legacy"]["reporting"] == "unknown"
        send(port, 10, 7)
        send(port, 12, 8)
        send(port, 13, 6)
        state = read_monitor()["cold-A"]
        assert state["reporting"] == "recent" and state["temperature_state"] == "high"
        assert state["alerts"] == []

    with closing(sqlite3.connect(database_path)) as database, database:
        database.execute("UPDATE device_receipts SET received_at = 1 WHERE device_id = 'cold-A'")

    with gateway(binary, directory) as (_, port):
        assert read_monitor()["cold-A"]["reporting"] == "offline"
        send(port, 11, 9)
        send(port, 11, 9)
        send(port, 13, 6)
        state = read_monitor()["cold-A"]
        assert state["reporting"] == "offline" and state["last_report_at"] == 1
        assert state["temperature_state"] == "alert"
        assert state["alerts"] == [{"start_sequence": 10, "confirmed_sequence": 12,
                                    "last_high_sequence": 13, "peak_temperature": 9.0,
                                    "ended_by": None}]
        send(port, 14, 5)
        state = read_monitor()["cold-A"]
        assert state["reporting"] == "recent" and state["temperature_state"] == "normal"
        assert len(state["alerts"]) == 1 and state["alerts"][0]["ended_by"] == "normal_temperature"
    print("PASS: coldroom legacy database, offline detection, late samples, replay, and recovery")


async def measure(port, clients, messages):
    start = time.perf_counter()

    async def device(index):
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        samples = []
        try:
            for sequence in range(messages):
                before = time.perf_counter()
                writer.write(f"bench-{index} {sequence} temperature=25\n".encode("ascii"))
                await writer.drain()
                if await reader.readline() != b"OK\n":
                    raise RuntimeError(f"Missing OK for bench-{index}/{sequence}")
                samples.append((time.perf_counter() - before) * 1000)
            return samples
        finally:
            writer.close()
            await writer.wait_closed()

    batches = await asyncio.wait_for(asyncio.gather(*(device(i) for i in range(clients))), 60)
    return time.perf_counter() - start, sorted(sample for batch in batches for sample in batch)


def benchmark(binary, directory, clients, messages):
    with gateway(binary, directory) as (process, port):
        elapsed, durations = asyncio.run(measure(port, clients, messages))
        assert query(directory, "SELECT count(*) FROM messages") == [(len(durations),)]
        status = Path(f"/proc/{process.pid}/status").read_text()
        memory_kib = int(re.search(r"^VmHWM:\s+(\d+)", status, flags=re.MULTILINE)[1])
    p95 = durations[math.ceil(0.95 * len(durations)) - 1]
    print(f"{clients} clients, {len(durations)} ACKs in {elapsed:.3f}s")
    print(f"{len(durations) / elapsed:.0f} ACK/s, P95 {p95:.2f} ms, peak RSS {memory_kib} KiB")


def main():
    parser = argparse.ArgumentParser(description="Run EdgeLink fault tests or a local benchmark")
    modes = parser.add_subparsers(dest="mode", required=True)
    faults = modes.add_parser("faults")
    faults.add_argument("gateway", type=Path)
    faults.add_argument("fault_gateway", type=Path)
    bench = modes.add_parser("bench")
    bench.add_argument("gateway", type=Path)
    bench.add_argument("--clients", type=int, default=100)
    bench.add_argument("--messages", type=int, default=10)
    args = parser.parse_args()

    if args.mode == "faults":
        with tempfile.TemporaryDirectory() as directory:
            crash_before_ack(args.gateway.resolve(), args.fault_gateway.resolve(), Path(directory))
        with tempfile.TemporaryDirectory() as directory:
            stalled_writer(args.fault_gateway.resolve(), Path(directory))
        with tempfile.TemporaryDirectory() as directory:
            coldroom_monitoring(args.gateway.resolve(), Path(directory))
    else:
        if not 1 <= args.clients <= 128 or args.messages < 1:
            parser.error("benchmark requires 1–128 clients and at least one message per client")
        with tempfile.TemporaryDirectory() as directory:
            benchmark(args.gateway.resolve(), Path(directory), args.clients, args.messages)


if __name__ == "__main__":
    main()
