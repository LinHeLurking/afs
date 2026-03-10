# 镜像预取接口

## 概述

AFS 在 `afs_proxy` 上提供 `PrefetchImage` RPC，用于在执行任务前主动将容器镜像预热到多个 layerstore 节点。
当大量 RL worker 同时请求同一镜像时，可以避免冷拉取带来的延迟。

## 工作原理

1. `afs_proxy` 查询 discovery，获取全量在线 layerstore 节点列表。
2. 从 registry 拉取镜像 manifest，估算所有层的压缩总大小。
3. 过滤掉可用缓存空间不足的节点。
4. 按 `node_id` 字典序排序，取前 `prefetch-replicas` 个节点（默认 `3`）。
5. 选出**种子节点**，从 registry 下载层数据（`force_p2p=false`）。
6. 其余节点以 P2P 方式并发从种子节点拉取（`force_p2p=true`）。
7. 至少一个节点预热成功即静默返回；全部节点失败则返回 `UNAVAILABLE`。

## Python SDK 用法

```python
import asyncio
from afs_sdk.client import AfsClient

async def main():
    async with AfsClient("afs-proxy.example.com", 62051) as client:
        await client.prefetch_image(
            image="registry.example.com/myimage",
            tag="v1.2.3",
            timeout=300.0,  # 秒；不传则使用服务端默认值（10 分钟）
        )
        print("预取请求已成功提交")

asyncio.run(main())
```

若预取完全失败（所有节点均不可达），会抛出 `grpclib.exceptions.GRPCError`，状态码为 `UNAVAILABLE`。

## gRPC API

```protobuf
// api/afsproxy/v1/afsproxy.proto
rpc PrefetchImage(PrefetchImageRequest) returns (PrefetchImageResponse);

message PrefetchImageRequest {
  string image = 1;
  string tag   = 2;
  google.protobuf.Duration timeout = 3;  // 整体超时；不传则服务端默认 10 分钟
}

message PrefetchImageResponse {}  // 空消息；错误通过 gRPC status code 返回
```

## 配置

### afs_proxy 启动参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `-prefetch-replicas` | `3` | 每次预热的 layerstore 节点数 |
| `-heartbeat-interval` | `10s` | 期望的 grpcd 心跳间隔，用于计算 P2P 等待超时 |

### Helm values

```yaml
afsProxy:
  prefetch:
    replicas: 3
    heartbeatInterval: "10s"
```

### grpcd 启动参数（P2P 等待相关）

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `-heartbeat-interval` | `10s` | discovery 心跳发送间隔 |

```yaml
grpcd:
  heartbeatInterval: "10s"
```

## LayerStore `force_p2p` 语义

当 `PullImage` 请求中设置 `force_p2p=true` 时：

- layerstore **不会**从 registry 下载。
- 每隔 2 秒轮询 discovery，等待其他 peer 节点已缓存该镜像。
- 等待超时默认为 `2 × heartbeat-interval + 30s`。
- 超时未找到 peer 则返回 `DEADLINE_EXCEEDED`。
- 调用方取消请求则返回 `CANCELED`。

这样可以保证 P2P 节点只在种子节点完成 registry 下载后再拉取，避免对 registry 产生惊群效应。

## 注意事项

- proxy 拉取 manifest 所需的 registry 鉴权配置通过 `Config.RegistryAuthPairs` 注入，与 grpcd 的 `-auth-registry-basic` / `-auth-registry-token` 模式一致。
- 空间过滤使用 `CacheMaxBytes - sum(layer.AfsSize)` 作为可用空间。若 manifest 拉取失败（如匿名 registry），则跳过空间过滤。
- `afslet` **不参与**预取流程，调用链直接为：`afs_proxy → discovery → layerstore`。
