import json
import os
import queue
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]  # e.g. "node-a"
PEERS = [p for p in os.environ.get("PEERS", "").split(",") if p]


class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.lamport = 0
        self.seq = 0
        self.messages = []      # [{"text": ..., "from": ..., "lamport": ...}]
        self.seen_ids = set()   # id доставленных сообщений для exactly-once


state = State()
peer_queues = {peer: queue.Queue() for peer in PEERS}


def peer_worker(peer: str, q: queue.Queue):
    """Фоновый воркер: доставляет сообщения конкретному пиру строго по порядку (FIFO)."""
    while True:
        path, payload = q.get()
        data = json.dumps(payload).encode()
        url = f"http://{peer}{path}"
        while True:
            try:
                req = urllib.request.Request(
                    url,
                    data=data,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=1.0) as resp:
                    resp.read()
                    if 200 <= resp.status < 300:
                        break
            except Exception:
                time.sleep(0.15)


for _peer, _q in peer_queues.items():
    threading.Thread(target=peer_worker, args=(_peer, _q), daemon=True).start()


def broadcast(path: str, payload: dict):
    for q in peer_queues.values():
        q.put((path, payload))


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with state.lock:
                msgs = list(state.messages)
            return self.reply(200, {"messages": msgs})
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        if self.path == "/say":
            data = self.body()
            with state.lock:
                state.lamport += 1
                state.seq += 1
                msg_id = f"{NODE_ID}:{state.seq}"
                entry = {
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": state.lamport,
                }
                state.seen_ids.add(msg_id)
                state.messages.append(entry)
                payload = {"id": msg_id, **entry}
            broadcast("/internal/chat", payload)
            return self.reply(200, entry)

        if self.path == "/internal/chat":
            payload = self.body()
            msg_id = payload["id"]
            with state.lock:
                if msg_id not in state.seen_ids:
                    state.seen_ids.add(msg_id)
                    state.lamport = max(state.lamport, payload["lamport"]) + 1
                    state.messages.append({
                        "text": payload["text"],
                        "from": payload["from"],
                        "lamport": payload["lamport"],
                    })
            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    Server(("0.0.0.0", 8000), Handler).serve_forever()