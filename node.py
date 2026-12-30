"""One node of a three node cluster: causal chat, replicated key-value store, bank with snapshots.

All state is in memory and protected by one lock. Nodes talk to each other with POST /internal.
Every peer has its own queue and its own sender thread, so a broken link never blocks a client
or the other peer. Events in a queue are numbered and sent in order, and the receiver ignores
numbers it has already handled. This gives a reliable FIFO channel with exactly once processing.
"""
import json
import os
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
ADDRESS = {p.split(":")[0]: p for p in PEERS}   # e.g. {"node-b": "node-b:8000"}
SEND_TIMEOUT = 1                                # seconds: a cut link hangs, it does not fail
RETRY_PAUSE = 0.2
MAX_BATCH = 200

lock = threading.RLock()                        # protects everything below
queue_changed = threading.Condition(lock)


# ---------- channels between nodes ----------

outbox = {peer: [] for peer in ADDRESS}         # events the peer has not confirmed yet
next_seq = {peer: 1 for peer in ADDRESS}        # number of the next event for the peer
last_seq = {peer: 0 for peer in ADDRESS}        # last event number handled from the peer


def broadcast(event):
    for peer in ADDRESS:
        send(peer, event)


def send(peer, event):
    """Put an event into the queue of a peer. The caller holds the lock."""
    outbox[peer].append({"seq": next_seq[peer], **event})
    next_seq[peer] += 1
    queue_changed.notify_all()


def sender(peer):
    """Background thread: deliver the queue of one peer, retry until the peer confirms."""
    while True:
        with lock:
            while not outbox[peer]:
                queue_changed.wait()
            batch = outbox[peer][:MAX_BATCH]
        data = json.dumps({"from": NODE_ID, "events": batch}).encode()
        request = urllib.request.Request(f"http://{ADDRESS[peer]}/internal", data, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=SEND_TIMEOUT) as response:
                response.read()
        except OSError:
            time.sleep(RETRY_PAUSE)             # not confirmed: the same batch is sent again
            continue
        with lock:
            del outbox[peer][:len(batch)]


def receive(peer, events):
    with lock:
        for event in events:
            if event["seq"] <= last_seq[peer]:
                continue                        # duplicate after a lost confirmation
            last_seq[peer] = event["seq"]
            HANDLERS[event["type"]](peer, event)


# ---------- Parts 1 to 3: chat ----------

lamport = 0
vector = {}                                     # node -> number of events (send and receive)
log = []                                        # messages in the order this node shows them
shown = {}                                      # node -> number of its messages in the log
waiting = []                                    # messages that arrived before their causes


def say(text):
    global lamport
    with lock:
        lamport += 1
        vector[NODE_ID] = vector.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector)}
        seen = dict(shown)                      # what this node had in its log before this message
        show(message)
        broadcast({"type": "chat", "message": message, "seen": seen})


def show(message):
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def on_chat(peer, event):
    """Show every waiting message whose causes are in the log. Each one may unblock others."""
    global lamport
    waiting.append(event)
    while True:
        ready = next((e for e in waiting if all(shown.get(n, 0) >= c for n, c in e["seen"].items())), None)
        if ready is None:
            return
        waiting.remove(ready)
        message = ready["message"]
        lamport = max(lamport, message["lamport"]) + 1
        for node, count in message["vc"].items():
            vector[node] = max(vector.get(node, 0), count)
        vector[NODE_ID] = vector.get(NODE_ID, 0) + 1
        show(message)


# ---------- Part 4: replicated store ----------

store = {}                                      # key -> list of versions, no one is before another
own_writes = {}                                 # key -> highest own counter used for this key


def covers(x, y):
    """True if clock x is equal to clock y or after it."""
    return all(x.get(node, 0) >= count for node, count in y.items())


def put(key, value, context):
    with lock:
        count = max(own_writes.get(key, 0), context.get(NODE_ID, 0)) + 1
        own_writes[key] = count
        version = {"value": value, "vc": {**context, NODE_ID: count}}
        add_version(key, version)
        broadcast({"type": "write", "key": key, "version": version})
        return version


def add_version(key, new):
    versions = store.setdefault(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return                                  # late or already known version
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def on_write(peer, event):
    add_version(event["key"], event["version"])


# ---------- Part 6: bank and Chandy-Lamport snapshot ----------

balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open"}


def transfer(target, amount):
    """Returns an error text, or None if the money left."""
    global balance
    if target not in ADDRESS:
        return "unknown target"
    if type(amount) is not int or amount <= 0:
        return "amount must be a positive integer"
    with lock:
        if amount > balance:
            return "not enough money"
        balance -= amount
        send(target, {"type": "money", "amount": amount})


def on_money(peer, event):
    global balance
    balance += event["amount"]
    for snapshot in snapshots.values():
        if peer in snapshot["open"]:            # sent before the marker, received after our record
            snapshot["in_flight"][peer].append(event["amount"])


def start_snapshot(sid):
    """Record the own balance and send a marker on every channel, in one step."""
    with lock:
        snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in ADDRESS}, "open": set(ADDRESS)}
        broadcast({"type": "marker", "id": sid})


def on_marker(peer, event):
    if event["id"] not in snapshots:
        start_snapshot(event["id"])
    snapshots[event["id"]]["open"].discard(peer)    # everything after the marker is not in the snapshot


HANDLERS = {"chat": on_chat, "write": on_write, "money": on_money, "marker": on_marker}


# ---------- HTTP API ----------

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
        with lock:                              # build the answer under the lock, send it without
            status, answer = self.read_state()
        self.reply(status, answer)

    def read_state(self):
        if self.path == "/health":
            return 200, {"node": NODE_ID}
        if self.path == "/log":
            return 200, {"messages": list(log)}
        if self.path == "/balance":
            return 200, {"balance": balance}
        if self.path.startswith("/kv/"):
            return 200, {"versions": list(store.get(unquote(self.path[len("/kv/"):]), []))}
        if self.path.startswith("/snapshot/"):
            snapshot = snapshots.get(self.path[len("/snapshot/"):])
            if snapshot:
                return 200, {"done": not snapshot["open"], "balance": snapshot["balance"],
                             "in_flight": {p: list(x) for p, x in snapshot["in_flight"].items()}}
        return 404, {"error": "not found"}

    def do_POST(self):
        body = self.body()
        if self.path == "/internal":
            receive(body["from"], body["events"])
            return self.reply(200, {})
        if self.path == "/say":
            say(body["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/transfer":
            error = transfer(body.get("to"), body.get("amount"))
            return self.reply(400, {"error": error}) if error else self.reply(200, {"ok": True})
        if self.path == "/snapshot":
            sid = uuid.uuid4().hex
            start_snapshot(sid)
            return self.reply(200, {"id": sid})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        body = self.body()
        self.reply(200, put(unquote(self.path[len("/kv/"):]), body["value"], body.get("context") or {}))

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for name in ADDRESS:
        threading.Thread(target=sender, args=(name,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
