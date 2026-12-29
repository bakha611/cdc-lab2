"""One node of the cluster (Lab 2: Logical Clocks).

All data is in memory and guarded by one lock. Everything a node sends to a peer goes through that peer's
outbox: a numbered queue with one background thread. The thread repeats the oldest messages until the peer
confirms them, and the peer ignores numbers it has already handled. So every message is handled exactly once
and in the order it was sent.
"""
import json
import os
import threading
import time
import urllib.request
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                     # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}  # e.g. {"node-b": "node-b:8000", ...}

SEND_TIMEOUT = 1        # seconds; connections to a cut node hang, they do not fail
RETRY_PAUSE = 0.2       # seconds between two attempts
MAX_BATCH = 100         # messages in one request

lock = threading.RLock()
outbox_filled = threading.Condition(lock)

# ---------------------------------------------------------------- links between the nodes

outbox = {p: [] for p in PEERS}         # peer -> messages it has not confirmed yet, oldest first
sent = {p: 0 for p in PEERS}            # peer -> number of the last message put into its outbox
handled = {p: 0 for p in PEERS}         # peer -> number of the last message handled from it


def send_to_peers(kind, data):
    """Queue a message for every peer. Call with the lock held."""
    for peer in PEERS:
        send(peer, kind, data)


def send(peer, kind, data):
    sent[peer] += 1
    outbox[peer].append({"n": sent[peer], "kind": kind, "data": data})
    outbox_filled.notify_all()


def deliver_forever(peer):
    """Background thread, one per peer: repeat the oldest messages until the peer confirms them."""
    while True:
        with lock:
            while not outbox[peer]:
                outbox_filled.wait()
            batch = outbox[peer][:MAX_BATCH]
        body = json.dumps({"from": NODE_ID, "batch": batch}).encode()
        request = urllib.request.Request(f"http://{PEERS[peer]}/deliver", body, {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=SEND_TIMEOUT) as answer:
                answer.read()
        except (OSError, HTTPException):        # unreachable, or the answer was lost: send the same batch again
            time.sleep(RETRY_PAUSE)
            continue
        with lock:
            del outbox[peer][:len(batch)]


def deliver(sender, batch):
    """A peer sent us a batch. Skip what we already handled: only the confirmation was lost."""
    with lock:
        for message in batch:
            if message["n"] == handled[sender] + 1:
                HANDLERS[message["kind"]](sender, message["data"])
                handled[sender] += 1


# ---------------------------------------------------------------- chat

log = []                # messages in the order this node shows them
shown = {}              # node -> number of its messages in our log
waiting = []            # messages that arrived before a message they depend on
lamport = 0
clock = {}              # vector clock: node -> number of its events (send or receive) that we know about


def merge(x, y):
    """Vector clock that covers both x and y: the maximum of every counter."""
    return {node: max(x.get(node, 0), y.get(node, 0)) for node in x.keys() | y.keys()}


def say(text):
    global lamport
    with lock:
        lamport += 1
        clock[NODE_ID] = clock.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(clock)}
        send_to_peers("chat", {"message": message, "seen": dict(shown)})
        show(message)
        return message


def show(message):
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def on_chat(sender, data):
    """Keep the message aside, then show everything that no longer misses an earlier message."""
    waiting.append(data)
    while ready := next((w for w in waiting if can_show(w["seen"])), None):
        waiting.remove(ready)
        receive(ready["message"])


def can_show(seen):
    return all(shown.get(node, 0) >= count for node, count in seen.items())


def receive(message):
    """A message counts as received when we show it, so both clocks move here and not in on_chat."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    clock.update(merge(clock, message["vc"]))
    clock[NODE_ID] = clock.get(NODE_ID, 0) + 1
    show(message)


def get_log():
    with lock:
        return {"messages": list(log)}


# ---------------------------------------------------------------- replicated store

store = {}              # key -> versions [{"value": ..., "vc": ...}], none of them before another one
written = {}            # key -> last own counter used for a version of this key


def put(key, value, context):
    with lock:
        written[key] = max(written.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: written[key]}}
        add_version(key, version)
        send_to_peers("version", {"key": key, "version": version})
        return version


def on_version(sender, data):
    add_version(data["key"], data["version"])


def covers(x, y):
    """True if clock x is equal to y or after it."""
    return all(x.get(node, 0) >= count for node, count in y.items())


def add_version(key, new):
    """Keep only versions that no other version replaces. Two concurrent versions both stay."""
    versions = store.setdefault(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return                                  # we already have this version or a later one
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def get(key):
    with lock:
        return {"versions": list(store.get(key, []))}


HANDLERS = {"chat": on_chat, "version": on_version}

# ---------------------------------------------------------------- HTTP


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
            return self.reply(200, get_log())
        if self.path.startswith("/kv/"):
            return self.reply(200, get(unquote(self.path[len("/kv/"):])))
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        body = self.body()
        if self.path == "/say":
            return self.reply(200, say(body["text"]))
        if self.path == "/deliver":             # only used by the other nodes
            deliver(body["from"], body["batch"])
            return self.reply(200, {})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        body = self.body()
        if self.path.startswith("/kv/"):
            return self.reply(200, put(unquote(self.path[len("/kv/"):]), body["value"], body.get("context") or {}))
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for name in PEERS:
        threading.Thread(target=deliver_forever, args=(name,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
