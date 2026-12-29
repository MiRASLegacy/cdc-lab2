# Notes

Team: Miras Asem

**How to run my image:**

Pull the published image from GHCR (replace `<SHA>` with the latest commit SHA on `main`) and start three nodes on a shared Docker network:

```bash
docker network create lab2-net
docker pull ghcr.io/miraslegacy/cdc-lab2:<SHA>

docker run -d --name node-a --network lab2-net -p 8001:8000 \
  -e NODE_ID=node-a -e PEERS=node-b:8000,node-c:8000 ghcr.io/miraslegacy/cdc-lab2:<SHA>
docker run -d --name node-b --network lab2-net -p 8002:8000 \
  -e NODE_ID=node-b -e PEERS=node-a:8000,node-c:8000 ghcr.io/miraslegacy/cdc-lab2:<SHA>
docker run -d --name node-c --network lab2-net -p 8003:8000 \
  -e NODE_ID=node-c -e PEERS=node-a:8000,node-b:8000 ghcr.io/miraslegacy/cdc-lab2:<SHA>
```

Check readiness with `curl http://localhost:8001/health`, send messages via `POST /say`, read logs via `GET /log`, read/write keys via `GET/PUT /kv/<key>`, or test transfers and snapshots via `/balance`, `/transfer`, and `/snapshot`.

**One design decision and why:**

I used a dedicated in-memory FIFO `queue.Queue` and background worker thread per peer (`peer_queues`) instead of spawning a new thread per message or sending peer requests inside HTTP handlers. This keeps client endpoints (`/say`, `/kv/<key>`, `/transfer`, `/snapshot`) non-blocking during network partitions, retries failed deliveries with a 1-second timeout without blocking healthy peers, and guarantees per-peer FIFO delivery required by the Chandy-Lamport snapshot algorithm. All inter-node handlers deduplicate by message/transfer ID or vector clock comparison so retries remain idempotent.

**One bug I had, how I found it, and a link to the commit that fixed it:**

In the earlier implementation (`f69ab3a`), `broadcast()` was called right after releasing `state.lock` in `/say` and `/kv/<key>`. While implementing Part 6 and reviewing concurrency between `/transfer` and `/snapshot`, I noticed a race condition: two handler threads could update shared state under the lock in order A -> B, yet enqueue their outgoing messages into `peer_queues` in order B -> A. For Chandy-Lamport snapshots this would let a marker overtake a transfer whose balance deduction was already recorded (violating the 3000 invariant). Moving the non-blocking `queue.put()` calls inside `with state.lock:` preserves strict ordering between local state mutations and channel enqueueing without holding the lock during network I/O. Fix commit: [https://github.com/MiRASLegacy/cdc-lab2/commit/]<45b0d6195f63746dc599631cc87e5c9101718d57>