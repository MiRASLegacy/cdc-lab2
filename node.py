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
        self.vc = {}                # {"node-a": 2, "node-b": 1}
        self.seq = 0
        self.messages = []          # доставленные сообщения для /log
        self.known_ids = set()      # id всех принятых (доставленных или в pending) сообщений
        self.delivered_counts = {}  # сколько сообщений от каждой ноды уже доставлено в log
        self.pending = []           # буфер сообщений, ожидающих причинные зависимости

    def _can_deliver(self, seen: dict) -> bool:
        for node_id, count in seen.items():
            if self.delivered_counts.get(node_id, 0) < count:
                return False
        return True

    def _deliver(self, msg: dict):
        # Обновляем часы Лампорта и векторные часы в момент показа (доставки)
        self.lamport = max(self.lamport, msg["lamport"]) + 1
        for k, v in msg["vc"].items():
            if v > self.vc.get(k, 0):
                self.vc[k] = v
        self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1

        sender = msg["from"]
        self.delivered_counts[sender] = self.delivered_counts.get(sender, 0) + 1
        self.messages.append({
            "text": msg["text"],
            "from": sender,
            "lamport": msg["lamport"],
            "vc": dict(msg["vc"]),
        })

    def drain_pending(self):
        progressed = True
        while progressed:
            progressed = False
            still_pending = []
            for msg in self.pending:
                if self._can_deliver(msg["seen"]):
                    self._deliver(msg)
                    progressed = True
                else:
                    still_pending.append(msg)
            self.pending = still_pending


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
                seen = dict(state.delivered_counts)
                state.lamport += 1
                state.vc[NODE_ID] = state.vc.get(NODE_ID, 0) + 1
                msg_vc = dict(state.vc)

                state.seq += 1
                msg_id = f"{NODE_ID}:{state.seq}"
                state.known_ids.add(msg_id)
                state.delivered_counts[NODE_ID] = state.delivered_counts.get(NODE_ID, 0) + 1

                entry = {
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": state.lamport,
                    "vc": msg_vc,
                }
                state.messages.append(entry)
                payload = {"id": msg_id, "seen": seen, **entry}
            broadcast("/internal/chat", payload)
            return self.reply(200, entry)

        if self.path == "/internal/chat":
            payload = self.body()
            msg_id = payload["id"]
            with state.lock:
                if msg_id not in state.known_ids:
                    state.known_ids.add(msg_id)
                    state.pending.append(payload)
                    state.drain_pending()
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