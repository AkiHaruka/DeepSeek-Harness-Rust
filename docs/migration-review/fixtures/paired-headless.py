import argparse
import json
import os
import statistics
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psutil

work = Path(os.environ["DSH_BENCH_REPO"])
out = Path(os.environ["DSH_BENCH_ARTIFACTS"])
upstream = Path(os.environ["DSH_BENCH_UPSTREAM"])
parser = argparse.ArgumentParser(description="Compare Windows CLI process timings and peak working sets")
parser.add_argument("--samples", type=int, default=7)
args = parser.parse_args()
if args.samples < 1:
    parser.error("--samples must be positive")
events = [
    {"type": "message_start", "message": {"usage": {"input_tokens": 10, "output_tokens": 0}}},
    {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
    {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "paired fixture reply"}},
    {"type": "content_block_stop", "index": 0},
    {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 4}},
    {"type": "message_stop"},
]
sse = "".join("data: " + json.dumps(event) + "\n\n" for event in events).encode()

class Model(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", "11")
        self.end_headers()
        self.wfile.write(b'{"data":[]}')

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(sse)))
        self.end_headers()
        try:
            self.wfile.write(sse)
        except (BrokenPipeError, ConnectionAbortedError, ConnectionResetError):
            pass

server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
threading.Thread(target=server.serve_forever, daemon=True).start()
commands = {
    "legacy_baseline": ["node", str(upstream / "apps/cli/lib/bin.js")],
    "safe_rust": [str(work / "target/release/dsh.exe")],
}

def run(command, args, expects_reply):
    with tempfile.TemporaryDirectory(prefix="dsh-bench-") as folder:
        env = {**os.environ, "DSH_HOME": str(Path(folder) / ".dsh"), "DSH_TELEMETRY_DISABLED": "1",
               "DEEPSEEK_BASE_URL": f"http://127.0.0.1:{server.server_port}/anthropic",
               "DEEPSEEK_API_KEY": "loopback-fixture-only", "RUST_LOG": "error"}
        start = time.perf_counter()
        proc = subprocess.Popen(command + args, cwd=folder, env=env, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8")
        peak = [0]
        done = threading.Event()
        def monitor():
            try:
                pid = psutil.Process(proc.pid)
            except psutil.NoSuchProcess:
                return
            while not done.is_set():
                try:
                    peak[0] = max(peak[0], pid.memory_info().peak_wset)
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    return
                done.wait(0.004)
        sampler = threading.Thread(target=monitor, daemon=True)
        sampler.start()
        try:
            stdout, stderr = proc.communicate(timeout=25)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise
        finally:
            done.set()
            sampler.join(timeout=0.2)
        elapsed = time.perf_counter() - start
        if proc.returncode != 0 or (expects_reply and "paired fixture reply" not in stdout):
            raise RuntimeError(f"fixture failed: {proc.returncode}\n{stdout[-700:]}\n{stderr[-1000:]}")
        return {"wallMs": round(elapsed * 1000, 2), "peakRssMiB": round(peak[0] / 2**20, 2)}

try:
    cases = {
        "help": (["--help"], False),
        "headless": (["--profile", "headless", "paired fixture request"], True),
    }
    result = {}
    for case, workload in cases.items():
        for command in commands.values():
            run(command, *workload)
        values = {name: [] for name in commands}
        for sample in range(args.samples):
            order = list(commands) if sample % 2 == 0 else list(reversed(commands))
            for name in order:
                values[name].append(run(commands[name], *workload))
        result[case] = {
            name: {
                "samples": samples,
                "wallMs": statistics.median(sample["wallMs"] for sample in samples),
                "peakRssMiB": statistics.median(sample["peakRssMiB"] for sample in samples),
            }
            for name, samples in values.items()
        }
    out.mkdir(parents=True, exist_ok=True)
    (out / "paired-headless-metrics.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
finally:
    server.shutdown()
    server.server_close()
