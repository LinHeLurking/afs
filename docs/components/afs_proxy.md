# Component: afs_proxy

## Purpose

Routes `Afslet.Execute` requests to one of multiple afslet backends with resource-aware scheduling and retries.
Also provides a `PrefetchImage` RPC to proactively warm container images across layerstore nodes cluster-wide.

## Provides

- gRPC service:
  - `afsletpb.Afslet.Execute` (proxy implementation)
  - `afsproxypb.AfsProxy.Status` (streaming cluster status)
  - `afsproxypb.AfsProxy.PrefetchImage` (cluster-wide image pre-warming)
- HTTP endpoints:
  - `/status`
  - `/dispatching` (backward-compatible alias)

## Talks To

- Resolves afslet backend addresses from DNS (`A` records, per-attempt re-resolve).
- Calls each afslet `GetRuntimeStatus` for capacity checks.
- Queries discovery directly (`FindImage` with empty request) to list all layerstore nodes for status and prefetch.
- Optionally queries peer proxies for cluster dispatching queue count.

## Scheduling Model

1. Filter afslet instances that can satisfy requested `cpu_cores` and `memory_mb`.
2. If none can ever satisfy request, return invalid argument.
3. If temporarily insufficient capacity, enter retry loop.
4. Select backend using power-of-two-choices among feasible candidates.
5. Retry dispatch with linear backoff + jitter until success or retry budget exhausted.

## PrefetchImage Model

`PrefetchImage` warms a container image on `prefetch-replicas` layerstore nodes (default 3):

1. Queries discovery to get the full list of layerstore nodes.
2. Fetches image manifest from registry to compute total compressed layer size.
3. Filters nodes with available cache space ≥ 5× compressed size.
4. Sorts filtered nodes by `node_id` lexicographically; takes top N (`prefetch-replicas`).
5. Selects a **seed node** (prefers local node, then most-available-space, then most-recently-seen).
6. Seed node: calls `LayerStore.PullImage` with `force_p2p=false` (may download from registry).
7. Remaining nodes: calls `LayerStore.PullImage` with `force_p2p=true` concurrently.
   - `force_p2p=true` makes the layerstore wait for a peer to have the image before pulling
     (uses discovery polling; timeout = `2 × heartbeat-interval + 30s` by default).
8. Returns success silently; returns `UNAVAILABLE` only if all nodes failed.

Call chain:
```
caller → afs-proxy.PrefetchImage
           ├─ discovery.FindImage (empty) → full layerstore node list
           ├─ registry.GetLayersForPlatform → compressed_size per layer
           ├─ seed node: grpc.Dial → LayerStore.PullImage(force_p2p=false)
           └─ rest nodes (concurrent): grpc.Dial → LayerStore.PullImage(force_p2p=true)
```

## Status APIs

- gRPC `Status` streams:
  - layerstore instances (node, endpoint, layer stats, cache max bytes),
  - afslet instances (reachable + runtime usage),
  - final summary.
- HTTP `/status` returns dispatching queue counters.
  - `include_cluster` defaults to `true`.

## Important Flags

- `-listen`
- `-http-listen`
- `-afslet-target`
- `-proxy-peers-target`
- `-discovery-target`
- `-dispatch-backoff`
- `-status-timeout`
- `-peer-http-timeout`
- `-prefetch-replicas` — number of layerstore nodes to warm per image (default `3`)
- `-heartbeat-interval` — expected grpcd heartbeat interval; used to compute `p2p_wait_timeout` (default `10s`)

