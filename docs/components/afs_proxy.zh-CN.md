# 组件：afs_proxy

## 作用

把 `Afslet.Execute` 下发到多个 afslet 后端，并做资源感知调度与重试。
同时提供 `PrefetchImage` RPC，在整个集群的 layerstore 节点上主动预热容器镜像。

## 对外提供

- gRPC：
  - `afsletpb.Afslet.Execute`（代理实现）
  - `afsproxypb.AfsProxy.Status`（流式状态）
  - `afsproxypb.AfsProxy.PrefetchImage`（集群镜像预热）
- HTTP：
  - `/status`
  - `/dispatching`（兼容旧路径）

## 交互对象

- 每次下发都会重新解析 afslet DNS（A 记录）。
- 调用 afslet `GetRuntimeStatus` 做容量判断。
- 直接查询 discovery（`FindImage` 空请求）获取所有 layerstore 节点列表，用于 `Status` 和 `PrefetchImage`。
- 可选查询其他 proxy 的排队数。

## 调度策略

1. 先过滤能满足 `cpu_cores`/`memory_mb` 的节点。
2. 如果全局都不可能满足，直接返回参数错误。
3. 如果暂时无空闲，进入重试。
4. 使用 P2C（power-of-two-choices）选择相对更空闲节点。
5. 线性 backoff + jitter 重试，直到成功或达到重试上限。

## PrefetchImage 预热策略

`PrefetchImage` 在 `prefetch-replicas`（默认 3）个 layerstore 节点上预热镜像：

1. 查询 discovery 获取全量 layerstore 节点列表。
2. 查询 registry manifest，计算所有层的压缩后总大小。
3. 过滤可用缓存空间 ≥ 5× 压缩大小的节点。
4. 按 `node_id` 字典序排序，取前 N 个（`prefetch-replicas`）。
5. 选择**种子节点**（优先选本地节点，其次选可用空间最大的，再次选最近心跳的节点）。
6. 种子节点：以 `force_p2p=false` 调用 `LayerStore.PullImage`（可从 registry 下载）。
7. 其余节点：以 `force_p2p=true` 并发调用 `LayerStore.PullImage`。
   - `force_p2p=true` 会让 layerstore 等待 peer 节点先缓存好镜像再从 P2P 拉取
     （通过 discovery 轮询实现；默认超时 = `2 × heartbeat-interval + 30s`）。
8. 成功静默返回；仅当全部节点均失败时返回 `UNAVAILABLE`。

调用链路：
```
调用方 → afs-proxy.PrefetchImage
           ├─ discovery.FindImage（空请求）→ 全量 layerstore 节点列表
           ├─ registry.GetLayersForPlatform → 各层压缩大小
           ├─ 种子节点：grpc.Dial → LayerStore.PullImage(force_p2p=false)
           └─ 剩余节点（并发）：grpc.Dial → LayerStore.PullImage(force_p2p=true)
```

## 状态接口

- gRPC `Status` 流式返回：
  - layerstore 实例状态（含 layer size 与 cache 上限）
  - afslet 实例状态（可达性与资源占用）
  - 汇总信息
- HTTP `/status`：
  - 查询 dispatching 队列数
  - `include_cluster` 默认 `true`

## 重要启动参数

- `-listen`
- `-http-listen`
- `-afslet-target`
- `-proxy-peers-target`
- `-discovery-target`
- `-dispatch-backoff`
- `-status-timeout`
- `-peer-http-timeout`
- `-prefetch-replicas` — 每次预热的 layerstore 节点数（默认 `3`）
- `-heartbeat-interval` — 期望的 grpcd 心跳间隔，用于计算 `p2p_wait_timeout`（默认 `10s`）

