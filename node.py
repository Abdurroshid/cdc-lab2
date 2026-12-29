"""One node: chat with Lamport + vector clocks and causal order (Parts 1-3), and a replicated key-value
store whose versions carry vector clocks (Part 4). Standard library only. All data lives in memory.

How the nodes talk to each other
--------------------------------
Every node has one FIFO "channel" to every peer. A channel numbers its items 1, 2, 3, ... and a sender
thread posts the first unconfirmed item to the peer again and again (timeout 1 s) until the peer answers
200. The receiver applies an item only if it is the next number it expects, and answers 200 for numbers
it has already applied. So every item arrives exactly once and in order, even if the network is cut and
repaired. Requests from clients never wait for the network: they only put items into a channel.
"""
import http.client
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                  # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")           # e.g. ["node-b:8000", "node-c:8000"]
PORT = int(os.environ.get("PORT", "8000"))

lock = threading.Lock()      # ONE lock for all state below. Never do network I/O while holding it.

# ----------------------------------------------------------------------------- channels (all parts)


class Channel:
    """Reliable FIFO connection to one peer: exactly-once, in order, survives partitions."""

    def __init__(self, name, addr):
        self.name, self.addr = name, addr
        self.queue = []                          # [(seq, kind, data)] not yet confirmed by the peer
        self.next_seq = 1
        self.cv = threading.Condition(lock)

    def send(self, kind, data):                  # lock must be held
        self.queue.append((self.next_seq, kind, data))
        self.next_seq += 1
        self.cv.notify()


channels = {addr.split(":")[0]: Channel(addr.split(":")[0], addr) for addr in PEERS}
recv_next = {}                                   # peer -> sequence number we expect next


def broadcast(kind, data):                       # lock must be held
    for ch in channels.values():
        ch.send(kind, data)


def post(addr, path, body):
    host, port = addr.split(":")
    try:
        conn = http.client.HTTPConnection(host, int(port), timeout=1)    # a cut peer hangs: give up after 1 s
        conn.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
        response = conn.getresponse()
        response.read()
        conn.close()
        return response.status == 200
    except (OSError, http.client.HTTPException):
        return False


def sender(ch):
    while True:
        with lock:
            while not ch.queue:
                ch.cv.wait()
            seq, kind, data = ch.queue[0]
        ok = post(ch.addr, "/internal", {"from": NODE_ID, "seq": seq, "kind": kind, "data": data})
        if ok:
            with lock:
                if ch.queue and ch.queue[0][0] == seq:
                    ch.queue.pop(0)
        else:
            time.sleep(0.2)                      # peer unreachable: try the same item again


def on_internal(body):
    """An item from a peer. Returns an HTTP status."""
    peer, seq = body["from"], body["seq"]
    with lock:
        expected = recv_next.get(peer, 1)
        if seq < expected:
            return 200                           # duplicate (our answer was lost): ignore it
        if seq > expected:
            return 409                           # not in order yet: the sender will try again
        if body["kind"] == "msg":
            accept_message(body["data"])
        elif body["kind"] == "kv":
            add_version(body["data"]["key"], body["data"]["value"], body["data"]["vc"])
        recv_next[peer] = expected + 1
        return 200


# ----------------------------------------------------------------------------- chat (Parts 1-3)

lamport = 0                  # Part 1: Lamport clock
vc = {}                      # Part 2: vector clock {node: counter}, counts sends and shown receives
log = []                     # messages shown to clients, in the order this node received (showed) them
count = {}                   # Part 3: how many messages from each node are in our log
pending = []                 # Part 3: received, but something it depends on is still missing
known = set()                # ids of all messages ever accepted (shown or pending): no duplicates
my_seq = 0                   # how many messages this node has sent


def show(m, mine):
    """Put a message into the log. This is the 'receive event' of both clocks (lock must be held)."""
    global lamport
    if not mine:
        lamport = max(lamport, m["lamport"]) + 1
        for node, c in m["vc"].items():
            vc[node] = max(vc.get(node, 0), c)
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    log.append({"text": m["text"], "from": m["from"], "lamport": m["lamport"], "vc": dict(m["vc"])})
    count[m["from"]] = count.get(m["from"], 0) + 1


def accept_message(m):
    """A message arrived from a peer (lock must be held)."""
    if m["id"] in known:
        return
    known.add(m["id"])
    pending.append(m)
    progress = True
    while progress:                              # showing one message can unlock others
        progress = False
        for p in list(pending):
            if all(count.get(node, 0) >= n for node, n in p["seen"].items()):
                pending.remove(p)                # we have everything the sender had seen: show it
                show(p, mine=False)
                progress = True


def say(text):
    global lamport, my_seq
    with lock:
        my_seq += 1
        lamport += 1                             # sending is an event
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        m = {"id": f"{NODE_ID}:{my_seq}", "text": text, "from": NODE_ID, "lamport": lamport,
             "vc": dict(vc), "seen": dict(count)}    # seen: BEFORE this message is added to our log
        known.add(m["id"])
        show(m, mine=True)
        broadcast("msg", m)                      # one send event, one copy for each peer
        return m["id"]


# ----------------------------------------------------------------------------- store (Part 4)

store = {}                   # key -> [{"value": ..., "vc": {...}}]: versions that nobody has replaced
issued = {}                  # key -> highest counter of this node that we ever used for the key


def clean(v):
    return {n: int(c) for n, c in v.items() if c}


def before(x, y):
    """x happened strictly before y."""
    nodes = x.keys() | y.keys()
    return (all(x.get(n, 0) <= y.get(n, 0) for n in nodes)
            and any(x.get(n, 0) < y.get(n, 0) for n in nodes))


def add_version(key, value, version_vc):
    """Keep a version unless another one is after it (lock must be held). Safe to repeat."""
    version_vc = clean(version_vc)
    versions = store.setdefault(key, [])
    for v in versions:
        if v["vc"] == version_vc or before(version_vc, v["vc"]):
            return                               # already known, or too old
    store[key] = [v for v in versions if not before(v["vc"], version_vc)]
    store[key].append({"value": value, "vc": version_vc})


def put(key, value, context):
    with lock:
        own = max([int(context.get(NODE_ID, 0)), issued.get(key, 0)] +
                  [v["vc"].get(NODE_ID, 0) for v in store.get(key, [])]) + 1   # never reuse a counter
        issued[key] = own
        new_vc = clean(context)
        new_vc[NODE_ID] = own
        add_version(key, value, new_vc)
        broadcast("kv", {"key": key, "value": value, "vc": new_vc})
        return new_vc


# ----------------------------------------------------------------------------- HTTP

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        try:
            return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
        except ValueError:
            return None

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                return self.reply(200, {"messages": list(log)})
        if self.path.startswith("/kv/"):
            key = unquote(self.path[4:])
            with lock:
                return self.reply(200, {"versions": [dict(v) for v in store.get(key, [])]})
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        body = self.body()
        if not isinstance(body, dict):
            return self.reply(400, {"error": "bad json"})
        if self.path == "/say":
            if "text" not in body:
                return self.reply(400, {"error": "text missing"})
            return self.reply(200, {"id": say(body["text"])})
        if self.path == "/internal":             # from another node, not from a client
            return self.reply(on_internal(body), {})
        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        body = self.body()
        if self.path.startswith("/kv/") and isinstance(body, dict) and "value" in body:
            return self.reply(200, {"vc": put(unquote(self.path[4:]), body["value"], body.get("context") or {})})
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


if __name__ == "__main__":
    for channel in channels.values():
        threading.Thread(target=sender, args=(channel,), daemon=True).start()
    Server(("0.0.0.0", PORT), Handler).serve_forever()