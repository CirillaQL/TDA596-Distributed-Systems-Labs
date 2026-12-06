# Lab 3 Phase 3 Evaluation Report: Merging Chord and Kademlia

## 1. Architecture & Experimental Setup

To ensure an apples-to-apples comparison, both implementations share the exact same core node runtime ([node.go](./internal/node/node.go)), TCP+JSON RPC transport ([transport.go](./internal/transport/transport.go)), Chord ring maintenance (`Predecessor`, `r`-Successor List, `stabilize`, `notify`, `check_predecessor`), and Phase 2 multi-replica storage ([replication.go](./internal/node/replication.go)). Only the pluggable `routing.Router` component differs:

| Variant | Routing Table | Lookup Algorithm | CLI Entrypoint |
| :--- | :--- | :--- | :--- |
| **Chord** | 1-indexed 160-bit Finger Table (`fix_fingers`) | Iterative `find_successor` | `cmd/chord` |
| **Kademlia-Base** | 160 XOR-distance `k`-buckets (`k=8`, LRU) | `α=3` parallel `FIND_NODE` → local linear walk from single XOR-closest node | `cmd/chord-kademlia` |
| **Kademlia-Opt** | 160 XOR-distance `k`-buckets (`k=8`, LRU) | `α=3` parallel `FIND_NODE` → ring-proximity shortlist selection + successor-list skipping | `cmd/chord-kademlia --opt` |

- **Environment**: Go 1.25.1 (`darwin/arm64`), real multi-node TCP loopback clusters (`r = 4`, `--ts 200ms`, `--tff 150ms`, `--tcp 400ms`), routing tables fully populated before measurement.
- **Reproduce**: `go test -v -count=1 ./lab3/bench`

---

## 2. Experimental Measurements

### Experiment 1: Uniform SHA-1 Ring Scaling (`RTT = 0 ms`, 100 lookups per config)

| Variant | N | Avg Hops (RPCs) | P95 Hops | Avg Rounds | P95 Rounds | Avg Local Steps | P95 Local | Max Local | 0-Local % | Avg Lat (ms) | P95 Lat (ms) | Routing Table Size (peers/node) | Maint Traffic (RPC/s/node) |
| :--- | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: |
| Chord | 8 | 1.24 | 2 | 1.24 | 2 | 0.00 | 0 | 0 | 100.0% | 0.28 | 0.57 | 3.00 | 18.00 |
| Kademlia-Base | 8 | 7.85 | 8 | 2.85 | 3 | 0.85 | 1 | 1 | 15.0% | 0.58 | 0.93 | 7.00 | 60.00 |
| Kademlia-Opt | 8 | 7.85 | 8 | 2.85 | 3 | 0.85 | 1 | 1 | 15.0% | 0.67 | 1.09 | 7.00 | 60.00 |
| Chord | 16 | 1.74 | 3 | 1.74 | 3 | 0.00 | 0 | 0 | 100.0% | 0.32 | 0.55 | 4.56 | 18.00 |
| Kademlia-Base | 16 | 8.50 | 10 | 3.12 | 4 | 1.07 | 2 | 2 | 4.0% | 0.87 | 1.79 | 14.06 | 64.50 |
| Kademlia-Opt | 16 | 8.44 | 9 | 2.95 | 3 | 0.93 | 1 | 1 | 7.0% | 0.75 | 1.67 | 14.56 | 62.31 |
| Chord | 32 | 2.32 | 4 | 2.32 | 4 | 0.00 | 0 | 0 | 100.0% | 0.39 | 0.83 | 5.25 | 18.00 |
| Kademlia-Base | 32 | 8.93 | 10 | 3.35 | 5 | 1.11 | 2 | 3 | 3.0% | 0.88 | 1.51 | 22.69 | 86.16 |
| Kademlia-Opt | 32 | 8.98 | 11 | 3.25 | 4 | 0.99 | 1 | 1 | 1.0% | 1.00 | 1.79 | 22.81 | 84.62 |

### Experiment 2: Realistic Network Latency (`RTT = 15 ms`, 50 lookups per config)

| Variant | N | Avg Hops (RPCs) | P95 Hops | Avg Rounds | P95 Rounds | Avg Local Steps | P95 Local | Max Local | Avg Lat (ms) | P95 Lat (ms) |
| :--- | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: |
| Chord | 16 | 1.60 | 3 | 1.60 | 3 | 0.00 | 0 | 0 | 27.21 | 49.60 |
| Kademlia-Base | 16 | 8.72 | 10 | 3.36 | 5 | 1.36 | 3 | 4 | 54.52 | 84.91 |
| Kademlia-Opt | 16 | 8.44 | 9 | 3.00 | 3 | 0.98 | 1 | 1 | 49.76 | 50.52 |
| Chord | 32 | 2.16 | 3 | 2.16 | 3 | 0.00 | 0 | 0 | 35.07 | 50.09 |
| Kademlia-Base | 32 | 9.10 | 11 | 3.30 | 4 | 1.10 | 2 | 3 | 54.45 | 75.77 |
| Kademlia-Opt | 32 | 8.82 | 10 | 3.20 | 4 | 0.94 | 1 | 1 | 52.55 | 65.13 |

### Experiment 3: Power-of-2 Carry Boundary Worst-Case Local Search (`N = 17`, `RTT = 0 ms`)

Nodes are placed at `base + 0 .. base + 15` and `base + 32` (where `base = 2^159`), and every node looks up `target = base + 16` (true Chord owner: `base + 32`):

- `XOR(base + 0, base + 16) = 16` (closest in XOR, but **16 ring hops** behind the owner)
- `XOR(base + 15, base + 16) = 31` (1 ring hop behind the owner, yet furthest in XOR among `0..15`)
- `XOR(base + 32, base + 16) = 48` (true Chord owner, furthest of all in XOR)

| Variant | Avg Local Steps | P95 Local Steps | Max Local Steps |
| :--- | :-: | :-: | :-: |
| **Kademlia-Base** | **15.06** | **15** | **16** |
| **Kademlia-Opt** | **1.41** | **2** | **2** |

---

## 3. Analysis of the Key Questions

### Q1. How large is the local search at the end of each lookup? Is it guaranteed to be small, or can it require many iterations?

- **Average case (uniform SHA-1 IDs)**: Small (`O(1)` expected). In our uniform rings (`N = 8..32`), `Kademlia-Base` averaged **0.85–1.36** local steps (P95 = 1–3, Max = 4). Because two random IDs sharing a long common bit prefix also lie in the same aligned binary sub-interval `[c·2^b, (c+1)·2^b)`, the XOR-closest node is usually either the owner itself or 1–2 ring neighbors away.
- **Worst case (NOT guaranteed to be small — `O(N)`!)**: Local search can degenerate to **linear in the cluster size** when a key sits across a **power-of-2 carry boundary** (e.g., `0111...1` vs `1000...0`) or when IDs are skewed/clustered (e.g., custom `-i` IDs or hash prefix clustering). Crossing a carry boundary flips all lower bits in XOR, making a distant node appear XOR-closer than the adjacent ring neighbor. Experiment 3 empirically confirmed this: `Kademlia-Base` walked **15.06 avg / 16 max** linear steps across a 17-node cluster.

### Q2. Is it a good idea to merge Chord and Kademlia this way? What advantages and problems are there?

**Verdict: In general, no** — combining *Chord modular ownership* with *Kademlia XOR routing* inherits the costs of both protocols while losing key strengths of each.

**Advantages**:
1. **Passive routing-table learning & redundancy**: Every incoming `FIND_NODE` RPC populates `k`-buckets (`k=8` redundant contacts per distance band vs Chord's single finger per slot), making routing resilient to dead intermediate hops without waiting for `fix_fingers`.
2. **Parallelism & straggler tolerance**: Querying `α = 3` peers concurrently masks individual slow or crashed nodes in a round, and scales better in round count for very large networks (`N ≫ 1000`).

**Problems (quantified by our experiments)**:
1. **Metric mismatch (XOR vs modular ring)**: Kademlia minimizes `a ⊕ b`, whereas Chord ownership minimizes `(node - key) mod 2^160`. This forces an extra **serial local linear search** that adds 1–4 RTTs on uniform rings and up to `O(N)` hops at carry boundaries.
2. **Higher RPC & maintenance overhead**: At `N = 32`, Kademlia sent **~3.8× more RPCs per lookup** (`8.93` vs `2.32`) and **~4.8× more background maintenance traffic** (`86.16` vs `18.00` RPC/s/node), while storing **~4.3× more routing entries** (`22.69` vs `5.25` peers/node).
3. **Worse latency on small/medium rings**: At `N = 16..32` (`RTT = 15 ms`), Kademlia's mandatory convergence round plus serial local walk produced **54.5 ms** avg latency (`84.9 ms` P95) vs Chord's **27.2–35.1 ms** (`49.6–50.1 ms` P95).
4. **Dual state maintenance**: Nodes must still run Chord's `stabilize`/`notify`/`check_predecessor` *in addition to* Kademlia's k-bucket refreshes and LRU liveness probes.

If one wants Kademlia's routing advantages, it is far cleaner to also adopt **Kademlia's XOR-based `k`-closest ownership** (eliminating both the ring maintenance layer and the local linear walk entirely). Conversely, if ring order (e.g., range queries) is required, enhancing **Chord** with redundant fingers and parallel lookups avoids the metric mismatch.

### Q3. What simple additions improve the performance of the merged implementation?

1. **Ring-proximity selection over the entire Kademlia shortlist (implemented in `Kademlia-Opt`)**:
   Instead of starting the local walk from only the single XOR-closest node, scan all `k` candidates already gathered in the Kademlia shortlist and pick the one closest in **modular ring distance** to `targetID`. Cost: **0 extra RPCs**.
2. **Successor-list multi-hop skipping during forward local walk (implemented in `Kademlia-Opt`)**:
   Each `GetSuccessors` RPC already returns `r` successors; checking all `r` entries lets a single step jump up to `r` nodes (or immediately identify the owner inside the list).
   - **Measured impact**: On uniform rings (`N = 16, RTT = 15 ms`), P95 local steps dropped from **3 → 1** and P95 latency dropped from **84.91 ms → 50.52 ms (-40.5%)**. On the power-of-2 boundary worst case (`N = 17`), local search dropped from **15.06 → 1.41 steps (-90.6%)** (max `16 → 2`).
3. **Piggybacking `Predecessor` / `Successor` hints in `FindNode` replies (further improvement)**:
   Notice `Kademlia-Opt` still averaged ~`0.95` local steps because even when the shortlist already contained the true Chord owner, 1 extra `GetRemotePredecessor` RPC was needed to verify `targetID ∈ (pred, owner]`. Including the responder's `(Predecessor, Successor)` in `FindNodeResp` allows **immediate 0-step owner confirmation** and **early termination** of Kademlia's convergence round the moment any queried peer's `(pred, node]` interval brackets `targetID`.
