"""One node. Start from this file or replace it: any language is fine, only the HTTP API counts."""
import json
import os
import queue
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = [peer for peer in os.environ["PEERS"].split(",") if peer]  # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.Lock()
lamport = 0
vector_clock = {NODE_ID: 0}
messages = []
seen = set()
shown = {}
waiting = []
store = {}
used = {}
balance = 1000
snapshots = {}
peer_names = {peer.split(":")[0]: peer for peer in PEERS}
outgoing = {peer: queue.Queue() for peer in PEERS}


def deliver(peer, pending):
    while True:
        path, message = pending.get()
        data = json.dumps(message).encode()
        request = urllib.request.Request(
            f"http://{peer}{path}",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        while True:
            try:
                with urllib.request.urlopen(request, timeout=1) as response:
                    if 200 <= response.status < 300:
                        break
            except (OSError, urllib.error.URLError, TimeoutError):
                pass
            time.sleep(0.2)
        pending.task_done()


for peer, pending in outgoing.items():
    threading.Thread(target=deliver, args=(peer, pending), daemon=True).start()


def can_show(message):
    return all(shown.get(node, 0) >= count for node, count in message["seen"].items())


def show(message):
    messages.append({key: message[key] for key in ("text", "from", "lamport", "vc")})
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def show_waiting():
    global lamport
    while True:
        message = next((m for m in waiting if can_show(m)), None)
        if message is None:
            return
        waiting.remove(message)
        lamport = max(lamport, message["lamport"]) + 1
        for node, count in message["vc"].items():
            vector_clock[node] = max(vector_clock.get(node, 0), count)
        vector_clock[NODE_ID] += 1
        show(message)


def covers(x, y):
    return all(x.get(node, 0) >= count for node, count in y.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(version["vc"], new["vc"]) for version in versions):
        return
    store[key] = [version for version in versions if not covers(new["vc"], version["vc"])] + [new]


def start_snapshot(snapshot_id):
    snapshots[snapshot_id] = {
        "balance": balance,
        "in_flight": {name: [] for name in peer_names},
        "open": set(peer_names),
    }
    for pending in outgoing.values():
        pending.put(("/_marker", {"from": NODE_ID, "snapshot": snapshot_id}))


def receive_money(sender, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if sender in snapshot["open"]:
            snapshot["in_flight"][sender].append(amount)


def receive_marker(sender, snapshot_id):
    if snapshot_id not in snapshots:
        start_snapshot(snapshot_id)
    snapshots[snapshot_id]["open"].discard(sender)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                return self.reply(200, {"messages": list(messages)})
        if self.path.startswith("/kv/"):
            with lock:
                versions = store.get(unquote(self.path[len("/kv/"):]), [])
            return self.reply(200, {"versions": versions})
        if self.path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            with lock:
                snapshot = snapshots.get(self.path[len("/snapshot/"):])
                if snapshot is not None:
                    return self.reply(200, {
                        "done": not snapshot["open"],
                        "balance": snapshot["balance"],
                        "in_flight": snapshot["in_flight"],
                    })
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport, balance
        if self.path == "/say":
            body = self.body()
            if not isinstance(body.get("text"), str):
                return self.reply(400, {"error": "text must be a string"})
            with lock:
                lamport += 1
                vector_clock[NODE_ID] += 1
                message = {
                    "id": str(uuid.uuid4()),
                    "text": body["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vector_clock),
                    "seen": dict(shown),
                }
                seen.add(message["id"])
                show(message)
            for pending in outgoing.values():
                pending.put(("/_deliver", message))
            return self.reply(200, {})
        if self.path == "/_deliver":
            message = self.body()
            if not all(key in message for key in ("id", "text", "from", "lamport", "vc", "seen")) or not isinstance(message["vc"], dict):
                return self.reply(400, {"error": "invalid message"})
            with lock:
                if message["id"] not in seen:
                    seen.add(message["id"])
                    waiting.append(message)
                    show_waiting()
            return self.reply(200, {})
        if self.path == "/_replicate":
            message = self.body()
            with lock:
                add_version(message["key"], message["version"])
            return self.reply(200, {})
        if self.path == "/transfer":
            body = self.body()
            target, amount = body.get("to"), body.get("amount")
            if target not in peer_names or not isinstance(amount, int) or amount <= 0:
                return self.reply(400, {"error": "unknown node or wrong amount"})
            with lock:
                balance -= amount
                message = {"id": str(uuid.uuid4()), "from": NODE_ID, "amount": amount}
                outgoing[peer_names[target]].put(("/_money", message))
            return self.reply(200, {})
        if self.path == "/_money":
            message = self.body()
            with lock:
                if message["id"] not in seen:
                    seen.add(message["id"])
                    receive_money(message["from"], message["amount"])
            return self.reply(200, {})
        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())
            with lock:
                start_snapshot(snapshot_id)
            return self.reply(200, {"id": snapshot_id})
        if self.path == "/_marker":
            message = self.body()
            with lock:
                receive_marker(message["from"], message["snapshot"])
            return self.reply(200, {})
        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = unquote(self.path[len("/kv/"):])
            body = self.body()
            context = body.get("context") or {}
            if "value" not in body or not isinstance(context, dict):
                return self.reply(400, {"error": "value and context are required"})
            with lock:
                used[key] = max(used.get(key, 0), context.get(NODE_ID, 0)) + 1
                version = {"value": body["value"], "vc": {**context, NODE_ID: used[key]}}
                add_version(key, version)
                for pending in outgoing.values():
                    pending.put(("/_replicate", {"key": key, "version": version}))
            return self.reply(200, {})
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
