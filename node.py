"""One node of the cluster: causal chat, replicated store and bank account.

Threads and pushing. Every peer has a FIFO queue and one sender thread, which repeats the first message in
the queue until the peer confirms it. All state is protected by one lock.
"""
import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                             # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}        # {"node-b": "node-b:8000", ...}
SEND_TIMEOUT = 1        # a cut connection hangs, so give up after 1 second ...
RETRY_DELAY = 0.2       # ... and try again


def is_before(x, y):
    """Vector clock x happened before y."""
    return x != y and all(count <= y.get(node, 0) for node, count in x.items())


def is_clock(x):
    return isinstance(x, dict) and all(type(count) is int and count >= 0 for count in x.values())


class Links:
    """Reliable FIFO channel to every peer: nothing is lost, doubled or reordered."""

    def __init__(self):
        self.queues = {peer: queue.Queue() for peer in PEERS}
        self.sent = dict.fromkeys(PEERS, 0)         # number of the last message queued for each peer
        self.received = dict.fromkeys(PEERS, 0)     # number of the last message accepted from each peer

    def start(self):
        for peer in PEERS:
            threading.Thread(target=self.sender, args=(peer,), daemon=True).start()

    def send(self, peer, kind, data):
        """Call with the lock held, so that the numbers and the queue have the same order."""
        self.sent[peer] += 1
        self.queues[peer].put({"from": NODE_ID, "number": self.sent[peer], "kind": kind, "data": data})

    def broadcast(self, kind, data):
        for peer in PEERS:
            self.send(peer, kind, data)

    def is_new(self, peer, number):
        """A peer repeats a message when our confirmation got lost. Accept every number once."""
        if number != self.received[peer] + 1:
            return False
        self.received[peer] = number
        return True

    def sender(self, peer):
        while True:
            body = json.dumps(self.queues[peer].get()).encode()
            while not self.deliver(peer, body):
                time.sleep(RETRY_DELAY)

    def deliver(self, peer, body):
        request = urllib.request.Request(f"http://{PEERS[peer]}/internal", body, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=SEND_TIMEOUT) as response:
                return response.status == 200
        except Exception:                           # refused, timeout, broken answer: all mean "try again"
            return False


class Chat:
    """Parts 1-3: Lamport clock, vector clock and causal order."""

    def __init__(self):
        self.lamport = 0
        self.vc = {}
        self.log = []
        self.shown = {}         # node -> how many of its messages are in our log
        self.waiting = []       # messages that arrived before something they depend on

    def tick(self):
        self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1

    def show(self, message):
        self.log.append(message)
        self.shown[message["from"]] = self.shown.get(message["from"], 0) + 1

    def say(self, text):
        self.lamport += 1
        self.tick()
        message = {"text": text, "from": NODE_ID, "lamport": self.lamport,
                   "vc": dict(self.vc), "seen": dict(self.shown)}
        self.show(message)
        links.broadcast("chat", message)

    def receive(self, message):
        self.waiting.append(message)
        while ready := next((m for m in self.waiting if self.is_ready(m)), None):
            self.waiting.remove(ready)
            self.lamport = max(self.lamport, ready["lamport"]) + 1
            for node, count in ready["vc"].items():
                self.vc[node] = max(self.vc.get(node, 0), count)
            self.tick()
            self.show(ready)

    def is_ready(self, message):
        return all(self.shown.get(node, 0) >= count for node, count in message["seen"].items())


class Store:
    """Part 4: every key has a list of versions that are concurrent with each other."""

    def __init__(self):
        self.versions = {}      # key -> [{"value": ..., "vc": ...}]
        self.counters = {}      # key -> highest own counter used for this key

    def write(self, key, value, context):
        counter = max(self.counters.get(key, 0), context.get(NODE_ID, 0)) + 1
        self.counters[key] = counter
        version = {"value": value, "vc": {**context, NODE_ID: counter}}
        self.add(key, version)
        links.broadcast("write", {"key": key, "version": version})

    def add(self, key, new):
        old = self.versions.get(key, [])
        if any(new["vc"] == v["vc"] or is_before(new["vc"], v["vc"]) for v in old):
            return                                  # we already have this version or a newer one
        self.versions[key] = [v for v in old if not is_before(v["vc"], new["vc"])] + [new]


class Bank:
    """Part 6: account and Chandy-Lamport snapshots. Markers use the same FIFO links as the money."""

    def __init__(self):
        self.balance = 1000
        self.snapshots = {}     # id -> {"balance", "in_flight", "open": peers whose marker is missing}

    def transfer(self, to, amount):
        self.balance -= amount
        links.send(to, "money", amount)

    def receive_money(self, peer, amount):
        self.balance += amount
        for snapshot in self.snapshots.values():
            if peer in snapshot["open"]:            # sent before the peer recorded, received after we did
                snapshot["in_flight"][peer].append(amount)

    def record(self, sid):
        """Record our balance and send the markers before any later transfer."""
        self.snapshots[sid] = {"balance": self.balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
        links.broadcast("marker", sid)

    def receive_marker(self, peer, sid):
        if sid not in self.snapshots:
            self.record(sid)
        self.snapshots[sid]["open"].discard(peer)

    def result(self, sid):
        s = self.snapshots[sid]
        return {"done": not s["open"], "balance": s["balance"], "in_flight": s["in_flight"]}


lock = threading.Lock()
links, chat, store, bank = Links(), Chat(), Store(), Bank()


def receive(message):
    """A message from another node."""
    peer, kind, data = message["from"], message["kind"], message["data"]
    if not links.is_new(peer, message["number"]):
        return
    if kind == "chat":
        chat.receive(data)
    elif kind == "write":
        store.add(data["key"], data["version"])
    elif kind == "money":
        bank.receive_money(peer, data)
    elif kind == "marker":
        bank.receive_marker(peer, data)


class Handler(BaseHTTPRequestHandler):
    timeout = 10                # a connection that was cut in the middle must not keep its thread forever

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def handle_request_with(self, route):
        """Read the body, run the route with the lock held, answer after the lock is released."""
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
            with lock:
                status, answer = route(body)
                answer = json.loads(json.dumps(answer))     # copy: other threads may change it afterwards
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            status, answer = 400, {"error": f"bad request: {e!r}"}
        self.reply(status, answer)

    def do_GET(self):
        self.handle_request_with(self.get)

    def do_POST(self):
        self.handle_request_with(self.post)

    def do_PUT(self):
        self.handle_request_with(self.put)

    def get(self, _):
        if self.path == "/health":
            return 200, {"node": NODE_ID}
        if self.path == "/log":
            return 200, {"messages": chat.log}
        if self.path == "/balance":
            return 200, {"balance": bank.balance}
        if self.path.startswith("/kv/"):
            return 200, {"versions": store.versions.get(unquote(self.path[4:]), [])}
        if self.path.startswith("/snapshot/") and self.path[10:] in bank.snapshots:
            return 200, bank.result(self.path[10:])
        return 404, {"error": "not found"}

    def post(self, body):
        if self.path == "/internal":
            receive(body)
            return 200, {}
        if self.path == "/say":
            chat.say(body["text"])
            return 200, {}
        if self.path == "/transfer":
            to, amount = body["to"], body["amount"]
            if to not in PEERS or type(amount) is not int or not 0 < amount <= bank.balance:
                return 400, {"error": "unknown node, wrong amount or not enough money"}
            bank.transfer(to, amount)
            return 200, {"balance": bank.balance}
        if self.path == "/snapshot":
            sid = uuid.uuid4().hex
            bank.record(sid)
            return 200, {"id": sid}
        return 404, {"error": "not found"}

    def put(self, body):
        if self.path.startswith("/kv/"):
            context = body.get("context") or {}
            if not is_clock(context):               # it would break the comparison with every other version
                return 400, {"error": "context must be a vector clock"}
            store.write(unquote(self.path[4:]), body["value"], context)
            return 200, {}
        return 404, {"error": "not found"}

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 64


if __name__ == "__main__":
    server = Server(("0.0.0.0", 8000), Handler)
    links.start()
    server.serve_forever()
