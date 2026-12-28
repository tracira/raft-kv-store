"""Web console gateway: supervises a 3-node cluster and exposes it over HTTP.

Standard library only. Put/Get/Append go to the nodes over the project's own RPC protocol
(length-prefixed protobuf, see src/rpc/mprpcchannel.cpp); node state comes from web/node.cpp.
Everything served here is read from the running processes. Nothing is simulated.
"""
import collections
import json
import os
import re
import shutil
import signal
import socket
import struct
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODES = 3
BIN = os.environ.get("KV_BIN", "/src/bin")
STATIC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
WORKDIR = "/tmp/console"
MAX_RAFT_STATE = 200_000  # a node snapshots once its persisted log passes a tenth of this
NAMES = "ABC"
ROLES = ("follower", "candidate", "leader")


# --- protobuf wire format, just the parts these messages use -----------------

def varint(n):
    out = bytearray()
    while n >= 0x80:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def encode(*fields):
    """fields: (number, bytes | int) pairs."""
    out = bytearray()
    for number, value in fields:
        if isinstance(value, int):
            out += varint(number << 3) + varint(value)
        else:
            out += varint(number << 3 | 2) + varint(len(value)) + value
    return bytes(out)


def decode(data):
    """Returns {field number: bytes} for the length-delimited fields of a reply."""
    fields, pos = {}, 0

    def read():
        nonlocal pos
        shift = result = 0
        while True:
            byte = data[pos]
            pos += 1
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result
            shift += 7

    while pos < len(data):
        tag = read()
        if tag & 7 != 2:
            raise ValueError("unexpected wire type")
        size = read()
        fields[tag >> 3] = data[pos:pos + size]
        pos += size
    return fields


def recv_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ConnectionError("closed")
        data += chunk
    return bytes(data)


def rpc(address, method, args, timeout=1.0):
    header = encode((1, b"kvServerRpc"), (2, method.encode()), (3, len(args)))
    body = varint(len(header)) + header + args
    with socket.create_connection(address, timeout=timeout) as sock:
        sock.sendall(struct.pack("!I", len(body)) + body)
        size = struct.unpack("!I", recv_exact(sock, 4))[0]
        return decode(recv_exact(sock, size))


# --- cluster -----------------------------------------------------------------

class Cluster:
    def __init__(self):
        self.lock = threading.RLock()
        self.procs = []
        self.paused = set()
        self.views = [None] * NODES  # last state read from each node
        self.events = collections.deque(maxlen=60)
        self.terms = collections.deque(maxlen=40)  # [{term, leader, start, end}]
        self.generation = 0
        self.leader_hint = 0
        self.started = 0.0
        self.load = {"running": False, "result": None, "error": None}
        self.load_proc = None

    def event(self, kind, text):
        self.events.appendleft({"at": time.time(), "kind": kind, "text": text})

    # lifecycle

    def start(self):
        with self.lock:
            self.stop()
            self.generation += 1
            shutil.rmtree(WORKDIR, ignore_errors=True)
            os.makedirs(WORKDIR)
            self.conf = os.path.join(WORKDIR, "test.conf")
            open(self.conf, "w").close()
            self.views = [None] * NODES
            self.paused.clear()
            self.events.clear()
            self.terms.clear()
            self.load = {"running": False, "result": None, "error": None}
            self.started = time.time()
            self.ports = [17000 + (self.generation % 100) * NODES + i for i in range(NODES)]
            self.event("cluster", "Starting three servers")
            generation = self.generation
        threading.Thread(target=self._spawn, args=(generation,), daemon=True).start()

    def _spawn(self, generation):
        for i in range(NODES):
            with self.lock:
                if generation != self.generation:
                    return
                log = open(os.path.join(WORKDIR, f"node{i}.err"), "wb")
                self.procs.append(subprocess.Popen(
                    [f"{BIN}/web_node", str(i), str(MAX_RAFT_STATE), self.conf,
                     str(self.ports[i]), str(18000 + i)],
                    cwd=WORKDIR, stdout=subprocess.DEVNULL, stderr=log))
                log.close()
            time.sleep(1)  # nodes append to the shared config file one at a time

    def stop(self):
        if self.load_proc:
            self.load_proc.kill()
            self.load_proc = None
        for proc in self.procs:
            proc.kill()
        for proc in self.procs:
            proc.wait()
        self.procs = []

    def status(self, i):
        if i >= len(self.procs):
            return "starting"
        if self.procs[i].poll() is not None:
            return "dead"
        if i in self.paused:
            return "paused"
        return "up" if self.views[i] else "starting"

    def signal_node(self, i, action):
        with self.lock:
            status = self.status(i)
            if action == "pause" and status == "up":
                self.procs[i].send_signal(signal.SIGSTOP)
                self.paused.add(i)
                self.event("fault", f"Server {NAMES[i]} was frozen")
            elif action == "resume" and status == "paused":
                self.procs[i].send_signal(signal.SIGCONT)
                self.paused.discard(i)
                self.event("fault", f"Server {NAMES[i]} woke up")
            elif action == "kill" and status in ("up", "paused"):
                self.procs[i].kill()
                self.procs[i].wait()
                self.paused.discard(i)
                self.event("fault", f"Server {NAMES[i]} was shut down")
            else:
                return False
            return True

    # observation

    def read_node(self, i):
        try:
            with socket.create_connection(("127.0.0.1", 18000 + i), timeout=0.3) as sock:
                sock.settimeout(0.3)
                chunks = []
                while chunk := sock.recv(65536):
                    chunks.append(chunk)
            return json.loads(b"".join(chunks).decode("utf-8", "replace"))
        except (OSError, ValueError):
            return None

    def observe_forever(self):
        previous_leader = None
        seen_snapshot = [0] * NODES
        seen_generation = 0
        while True:
            time.sleep(0.1)
            with self.lock:
                generation = self.generation
                live = [i for i in range(len(self.procs)) if i not in self.paused and self.procs[i].poll() is None]
            if generation != seen_generation:
                previous_leader, seen_snapshot, seen_generation = None, [0] * NODES, generation
            fresh = {i: self.read_node(i) for i in live}
            with self.lock:
                if generation != self.generation:
                    continue
                for i, view in fresh.items():
                    if view and i not in self.paused:
                        self.views[i] = view
                        if view["snapshot"] > seen_snapshot[i]:
                            if not self.load["running"]:
                                self.event("snapshot", f"Server {NAMES[i]} packed away old history (up to {view['snapshot']})")
                            seen_snapshot[i] = view["snapshot"]
                leader = self.leader()
                now = time.time()
                if leader is not None:
                    self.leader_hint = leader
                    term = self.views[leader]["term"]
                    if not self.terms or self.terms[-1]["term"] != term:
                        self.terms.append({"term": term, "leader": leader, "start": now, "end": now})
                        self.event("election", f"Server {NAMES[leader]} is now in charge (election {term})")
                    self.terms[-1]["end"] = now
                elif previous_leader is not None:
                    self.event("election", "Nobody is in charge right now")
                previous_leader = leader

    def leader(self):
        """The running node that says it leads in the highest term, if any."""
        candidates = [(v["term"], i) for i, v in enumerate(self.views)
                      if v and v["role"] == 2 and self.status(i) == "up"]
        return max(candidates)[1] if candidates else None

    def snapshot(self):
        with self.lock:
            nodes = []
            for i in range(NODES):
                status = self.status(i)
                node = {"id": i, "status": status, "port": self.ports[i]}
                if self.views[i]:
                    node.update(self.views[i])
                    node["role"] = ROLES[self.views[i]["role"]]
                nodes.append(node)
            return {"now": time.time(), "started": self.started, "generation": self.generation,
                    "leader": self.leader(), "nodes": nodes, "events": list(self.events),
                    "terms": list(self.terms), "load": self.load}

    # client operations

    def addresses(self):
        config = dict(line.strip().split("=", 1) for line in open(self.conf) if "=" in line)
        return [(config[f"node{i}ip"], int(config[f"node{i}port"])) for i in range(NODES)]

    def execute(self, op, key, value):
        client = f"web-{uuid.uuid4().hex[:12]}".encode()
        if op == "Get":
            method, args = "Get", encode((1, key), (2, client), (3, 1))
        else:
            method, args = "PutAppend", encode((1, key), (2, value), (3, op.encode()), (4, client), (5, 1))
        try:
            addresses = self.addresses()
        except (KeyError, OSError):
            return {"ok": False, "message": "The cluster is still starting", "trace": [], "ms": 0}
        trace, begin, node = [], time.perf_counter(), self.leader_hint
        for _ in range(2 * NODES):
            sent = time.perf_counter()
            try:
                reply = rpc(addresses[node], method, args)
                err = reply.get(1, b"").decode()
            except (OSError, ValueError, IndexError):
                reply, err = {}, "no response"
            trace.append({"node": node, "reply": err, "ms": round((time.perf_counter() - sent) * 1000, 1)})
            if err in ("OK", "ErrNoKey"):
                total = round((time.perf_counter() - begin) * 1000, 1)
                return {"ok": True, "found": err == "OK", "value": reply.get(2, b"").decode("utf-8", "replace"),
                        "trace": trace, "ms": total}
            node = (node + 1) % NODES
        return {"ok": False, "trace": trace, "ms": round((time.perf_counter() - begin) * 1000, 1),
                "message": "No node confirmed this request. That is expected without a majority; a write may still be committed later."}

    # load test: the repo's own bench_client against the running cluster

    def start_load(self, clients, seconds):
        with self.lock:
            if self.load["running"] or self.leader() is None:
                return False
            self.load = {"running": True, "result": None, "error": None,
                         "clients": clients, "seconds": seconds, "since": time.time()}
            self.load_proc = subprocess.Popen(
                [f"{BIN}/bench_client", "load", self.conf, str(clients), "1", str(seconds)],
                cwd=WORKDIR, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
            self.event("load", f"Speed test started with {clients} users")
            args = (self.load_proc, self.generation, self.load)
        threading.Thread(target=self._finish_load, args=args, daemon=True).start()
        return True

    def _finish_load(self, proc, generation, load):
        try:
            _, stderr = proc.communicate(timeout=load["seconds"] + 20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            stderr = ""
        match = re.search(r"^clients=.*ops=.*$", stderr or "", re.M)
        with self.lock:
            if generation != self.generation:
                return
            load["running"] = False
            if match:
                load["result"] = {k: float(v) for k, v in re.findall(r"(\w+)=([\d.]+)", match[0])}
                self.event("load", f"Speed test finished: {load['result']['throughput']:.0f} per second")
            else:
                load["error"] = "Speed test stopped: the servers quit answering"
                self.event("load", load["error"])


cluster = Cluster()


# --- HTTP ----------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    TYPES = {"/": ("index.html", "text/html"), "/style.css": ("style.css", "text/css"),
             "/app.js": ("app.js", "text/javascript")}

    def log_message(self, *args):
        pass

    def reply(self, code, body, kind="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", f"{kind}; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def local(self):
        # Only answer to a loopback Host name, so another website cannot rebind DNS to this port.
        host = self.headers.get("Host", "").rsplit(":", 1)[0]
        return host in ("localhost", "127.0.0.1", "[::1]") or host in os.environ.get("KV_HOSTS", "").split(",")

    def do_GET(self):
        if not self.local():
            return self.reply(403, {"error": "forbidden host"})
        path = self.path.split("?")[0]
        if path == "/api/state":
            return self.reply(200, cluster.snapshot())
        if path in self.TYPES:
            name, kind = self.TYPES[path]
            with open(os.path.join(STATIC, name), "rb") as file:
                return self.reply(200, file.read(), kind)
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        # A JSON content type cannot be sent cross-origin without a preflight, which we never grant.
        if not self.local() or self.headers.get("Content-Type") != "application/json" or length > 4096:
            self.close_connection = True
            return self.reply(403, {"error": "forbidden"})
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
            if self.path == "/api/kv":
                op, key = body["op"], body["key"].encode()
                value = body.get("value", "").encode()
                if op not in ("Put", "Get", "Append") or not 0 < len(key) <= 64 or len(value) > 256:
                    raise ValueError("Key must be 1-64 bytes, value at most 256 bytes")
                return self.reply(200, cluster.execute(op, key, value))
            if self.path == "/api/node":
                node, action = int(body["node"]), body["action"]
                if not 0 <= node < NODES:
                    raise ValueError("no such node")
                return self.reply(200, {"ok": cluster.signal_node(node, action)})
            if self.path == "/api/load":
                clients, seconds = int(body["clients"]), 8
                if clients not in (1, 4, 16, 64):
                    raise ValueError("clients")
                return self.reply(200, {"ok": cluster.start_load(clients, seconds)})
            if self.path == "/api/reset":
                cluster.start()
                return self.reply(200, {"ok": True})
        except (KeyError, ValueError, TypeError, AttributeError) as error:
            return self.reply(400, {"error": str(error)})
        self.reply(404, {"error": "not found"})


if __name__ == "__main__":
    cluster.start()
    threading.Thread(target=cluster.observe_forever, daemon=True).start()
    server = ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", 8080))), Handler)
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    print("console on http://localhost:8080", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        cluster.stop()
