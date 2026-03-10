# Image Prefetch Interface

## Overview

AFS provides a `PrefetchImage` RPC on `afs_proxy` to proactively warm a container image
across multiple layerstore nodes before execution time. This avoids cold-pull latency when
many RL workers request the same image simultaneously.

## How It Works

1. `afs_proxy` queries discovery to get the full list of live layerstore nodes.
2. It fetches the image manifest from the registry to estimate total compressed layer size.
3. Nodes with insufficient available cache space are filtered out.
4. Up to `prefetch-replicas` nodes (default `3`) are selected, sorted by `node_id`.
5. A **seed node** downloads layers from the registry (`force_p2p=false`).
6. All remaining selected nodes pull via P2P from the seed (`force_p2p=true`), concurrently.
7. Returns success if at least one node was warmed; returns `UNAVAILABLE` only if all nodes failed.

## Python SDK Usage

```python
import asyncio
from afs_sdk.client import AfsClient

async def main():
    async with AfsClient("afs-proxy.example.com", 62051) as client:
        await client.prefetch_image(
            image="registry.example.com/myimage",
            tag="v1.2.3",
            timeout=300.0,  # seconds; omit to use server default (10 min)
        )
        print("Prefetch submitted successfully")

asyncio.run(main())
```

If prefetch completely fails (all nodes unreachable), a `grpclib.exceptions.GRPCError`
with status `UNAVAILABLE` is raised.

## gRPC API

```protobuf
// In api/afsproxy/v1/afsproxy.proto
rpc PrefetchImage(PrefetchImageRequest) returns (PrefetchImageResponse);

message PrefetchImageRequest {
  string image = 1;
  string tag   = 2;
  google.protobuf.Duration timeout = 3;  // overall timeout; default 10 min
}

message PrefetchImageResponse {}  // empty; errors reported via gRPC status code
```

## Configuration

### afs_proxy flags

| Flag | Default | Description |
|------|---------|-------------|
| `-prefetch-replicas` | `3` | Number of layerstore nodes to warm per image |
| `-heartbeat-interval` | `10s` | Expected grpcd heartbeat interval; determines P2P wait timeout |

### Helm values

```yaml
afsProxy:
  prefetch:
    replicas: 3
    heartbeatInterval: "10s"
```

### grpcd flags (for P2P wait)

| Flag | Default | Description |
|------|---------|-------------|
| `-heartbeat-interval` | `10s` | Interval between discovery heartbeats |

```yaml
grpcd:
  heartbeatInterval: "10s"
```

## LayerStore `force_p2p` Semantics

When `force_p2p=true` is set on a `PullImage` request:

- The layerstore will **not** download from registry.
- It polls discovery every 2 seconds waiting for another peer node to have the image.
- The wait timeout defaults to `2 × heartbeat-interval + 30s`.
- Returns `DEADLINE_EXCEEDED` if no peer appears within the timeout.
- Returns `CANCELED` if the caller cancels.

This ensures P2P nodes only pull after the seed has completed its registry download,
avoiding a thundering-herd on the registry.

## Notes

- Registry auth for the proxy's manifest fetch reuses the same `RegistryAuthPair`
  config as grpcd (`-auth-registry-basic` / `-auth-registry-token`), but is passed
  separately to the proxy via `Config.RegistryAuthPairs`.
- Space filtering uses `CacheMaxBytes - sum(layer.AfsSize)` as available space.
  If manifest fetch fails (e.g., anonymous registry), space filtering is skipped.
- `afslet` is **not** involved in prefetch. The call chain goes directly:
  `afs_proxy → discovery → layerstore`.
