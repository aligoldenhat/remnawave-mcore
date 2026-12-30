"""Loopback smoke test. Run python3 tests/yamux_idle.py bin/mcore with mihomo on PATH."""
import argparse
import contextlib
import http.server
import json
import pathlib
import socket
import socketserver
import subprocess
import tempfile
import threading
import time
import urllib.request
import uuid

args = argparse.ArgumentParser(description=__doc__)
args.add_argument("binary", type=pathlib.Path)
args.add_argument("--timeout", type=int, default=2, help="empty timeout in seconds, 0 to observe")
args.add_argument("--hosts", type=int, default=10)
options = args.parse_args()
assert options.hosts > 0 and options.timeout >= 0
HOST = "127.0.0.1"
ports = set()


def port():
    while True:
        with socket.socket() as sock:
            sock.bind((HOST, 0))
            value = sock.getsockname()[1]
            if value not in ports:
                ports.add(value)
                return value


class Echo(socketserver.StreamRequestHandler):
    def handle(self):
        for line in self.rfile:
            self.wfile.write(line)


class Probe(http.server.BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(204)
        self.end_headers()
        self.server.checked.set()


def wait(predicate, timeout=6):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise RuntimeError("condition timed out")


def launch(args, config):
    directory = stack.enter_context(tempfile.TemporaryDirectory())
    path = pathlib.Path(directory) / "config.yaml"
    path.write_text(json.dumps(config))
    proc = subprocess.Popen([*args, "-f", str(path)], cwd=directory)
    stack.callback(proc.wait, timeout=5)
    stack.callback(proc.terminate)
    return proc


def ping(sock):
    sock.sendall(b"hello\n")
    assert sock.recv(6, socket.MSG_WAITALL) == b"hello\n"


def stream():
    sock = stack.enter_context(socket.create_connection((HOST, mixed), 3))
    sock.sendall(b"\x05\x01\x00")
    assert sock.recv(2, socket.MSG_WAITALL) == b"\x05\x00"
    sock.sendall(b"\x05\x01\x00\x01" + socket.inet_aton(HOST) + target.to_bytes(2, "big"))
    assert sock.recv(10, socket.MSG_WAITALL)[:2] == b"\x05\x00"
    ping(sock)
    return sock


def stats():
    with opener.open(f"http://{HOST}:{api}/yamux", timeout=2) as response:
        return json.load(response)["lab"]


def ready():
    assert server.poll() is None
    try:
        return stats()["sessions"] == 0
    except OSError:
        return False


with contextlib.ExitStack() as stack:
    api, origin, mixed, target, check = [port() for _ in range(5)]
    key = str(uuid.uuid4())
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    echo = stack.enter_context(socketserver.ThreadingTCPServer((HOST, target), Echo))
    probe = stack.enter_context(http.server.HTTPServer((HOST, check), Probe))
    probe.checked = threading.Event()
    for service in (echo, probe):
        threading.Thread(target=service.serve_forever, daemon=True).start()
        stack.callback(service.shutdown)
    listener = {"type": "vless", "listen": HOST, "port": origin, "name": "lab",
                "ws-path": "/api/v3",
                "users": [{"username": "lab", "uuid": key}]}
    server = launch([str(options.binary.resolve()), "-api", f"{HOST}:{api}"],
                    {"yamux-idle-timeouts": {"lab": f"{options.timeout}s"}, "listeners": [listener], "rules": ["MATCH,DIRECT"]})
    wait(ready)
    proxy = {"name": "p", "type": "vless", "server": HOST, "uuid": key,
             "port": origin, "network": "ws",
             "ws-opts": {"path": "/api/v3", "max-early-data": 2560,
                         "early-data-header-name": "Sec-WebSocket-Protocol"},
             "smux": {"enabled": True, "protocol": "yamux", "padding": False,
                      "only-tcp": True, "max-connections": 2, "min-streams": 32}}
    proxies = [dict(proxy, name=f"p{n}") for n in range(options.hosts)]
    group = {"name": "auto", "type": "url-test", "include-all": True,
             "interval": 180, "lazy": True, "url": f"http://{HOST}:{check}/"}
    launch(["mihomo", "-d", "."], {"mixed-port": mixed, "proxies": proxies,
           "proxy-groups": [group], "rules": [f"DST-PORT,{target},p0", "MATCH,auto"]})
    assert probe.checked.wait(5)
    wait(lambda: stats()["emptySessions"] == options.hosts)
    print("After URL tests", stats(), flush=True)
    if options.timeout:
        wait(lambda: stats()["idleClosesTotal"] == options.hosts, options.timeout + 5)
    else:
        time.sleep(32)
        assert stats()["emptySessions"] == options.hosts
    print("After idle", stats(), flush=True)
    first, second = stream(), stream()
    wait(lambda: stats()["streams"] == 2)
    first.close()
    wait(lambda: stats()["streams"] == 1)
    time.sleep(options.timeout + 1)
    ping(second)
    assert stats()["idleClosesTotal"] == (options.hosts if options.timeout else 0)
    second.close()
    if options.timeout:
        wait(lambda: stats()["idleClosesTotal"] == options.hosts + 1, options.timeout + 5)
    else:
        wait(lambda: stats()["emptySessions"] == options.hosts)
    stream()
    assert stats()["streams"] == 1
    print("PASS", stats())
