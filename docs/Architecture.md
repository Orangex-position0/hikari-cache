# hikari-cache 架构文档

> hikari-cache，Rust 实现的轻量级、无中心化分布式**只读**缓存。
> 本文以 `src/` 实际代码为准，描述系统结构、核心数据流与关键设计决策。

## 版本信息

- 文档版本：v0.1.0
- 对应项目版本：0.1.0
- 更新日期：2026-07-19
- 维护人：Xu Chengzi

## 版本变更日志

| 版本   | 日期       | 修改说明                                                                                                                                                                   |
| ------ | ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| v0.1.0 | 2026-07-16 | 初始版本：系统概览、模块分层、`get` 完整数据流、缓存抽象层（两套并行结构）、LRU→W-TinyLFU 驱逐演进、SingleFlight 防击穿、一致性哈希分布式、HTTP 传输层、可观测性、并发模型 |
| v0.1.0 | 2026-07-19 | 对齐 P0 后的代码现状：缓存抽象层已统一为 async `Cache` trait（§4 重写）、`ConcurrentCache<Option<Bytes>>` 实现该 trait 作为生产后端；HTTP server 接入真实 `CacheGroup`；新增 `main.rs` 多节点 CLI（§8）；W-TinyLFU scan-resistance 修复（miss 也计频率、DoorKeeper 门在 increment 侧）与 `tests/scan_resistance.rs` |

## 1. 系统概览

hikari-cache 参考 Go [groupcache](https://github.com/golang/groupcache) 的 P2P 无中心架构，并在其基础上补齐生产级特性：

| 关注点                        | 解法                            | 代码位置                                     |
| ----------------------------- | ------------------------------- | -------------------------------------------- |
| 缓存击穿（hot key 回源风暴）  | SingleFlight 请求合并           | `src/cache/singleflight.rs`                  |
| 缓存穿透（查询不存在的 key）  | 空值缓存（null cache）          | `src/group.rs`                               |
| 缓存雪崩（大批 key 同时过期） | TTL jitter ±10%                 | `src/cache/ttl.rs#apply_jitter`              |
| 命中率（偏斜负载下劣于 LRU）  | W-TinyLFU 频率感知驱逐          | `src/cache/tiny_lfu.rs`                      |
| 单点热点                      | 一致性哈希 + 虚拟节点路由       | `src/consistent_hash.rs`                     |
| 可观测性                      | Prometheus 指标 + 热点 key 发现 | `src/cache/stats.rs`、`src/cache/metrics.rs` |

**设计边界（明确不做）**：写穿透/写回、磁盘持久化、Raft 共识、替代 Redis 的定位。系统面向「弱一致、高并发读」场景。

## 2. 模块分层

```mermaid
flowchart TD
    Client([Client])

    subgraph HTTP["HTTP 传输层 (src/http)"]
        SRV["server.rs — axum Router<br/>(真实 ServerCacheGroup)"]
        CLI["client.rs — CacheClient (reqwest)"]
        RESP["http.rs — CacheResponse"]
    end

    subgraph Core["核心编排 (src)"]
        GRP["group.rs — CacheGroup"]
        SF["cache/singleflight.rs — SingleFlight"]
        PICK["peer/http_picker.rs — HttpPeerPicker"]
        CH["consistent_hash.rs — ConsistentHash"]
        GET["getter.rs — Getter trait"]
    end

    subgraph CacheStack["缓存层 (src/cache)"]
        TRAIT["cache.rs — async Cache trait<br/>ConcurrentCache 实现该 trait"]
        TTL["ttl.rs — TtlCache"]
        LRU["lru.rs — LruCache"]
        TLFU["tiny_lfu.rs — TinyLfuCache（独立）"]
        OBS["stats.rs + metrics.rs"]
    end

    MAIN["main.rs — 节点 CLI 入口<br/>(--addr / --peers)"]

    MAIN --> SRV
    Client --> SRV
    GRP --> TRAIT
    GRP --> SF
    GRP --> PICK
    GRP --> GET
    GRP --> CLI
    PICK --> CH
    CLI -. "HTTP /cache/{g}/{k}" .-> SRV
    SRV --> GRP
    TRAIT --> TTL
    TTL --> LRU
    TRAIT --> OBS
```

模块职责（详见各文件头注释）：

| 模块                            | 职责                                                                             |
| ------------------------------- | -------------------------------------------------------------------------------- |
| `group.rs`                      | **核心编排**：`CacheGroup` 串联本地缓存 → SingleFlight → peer 回源 → Getter 回源 |
| `cache/singleflight.rs`         | 同 key 并发请求合并为一次回源                                                    |
| `cache.rs`                      | `Cache` trait 抽象 + `ConcurrentCache` 异步封装（含统计/指标/热点）              |
| `cache/ttl.rs` / `cache/lru.rs` | TTL 过期 + LRU 驱逐的存储实现                                                    |
| `cache/tiny_lfu.rs`             | W-TinyLFU 频率感知驱逐（独立结构）                                               |
| `consistent_hash.rs`            | 哈希环 + 虚拟节点                                                                |
| `peer/`                         | `PeerPicker` trait 及基于一致性哈希的 HTTP 实现                                  |
| `http/`                         | axum server + reqwest client + 共享响应类型                                      |
| `getter.rs` / `error.rs`        | 回源回调抽象 / 错误类型                                                          |
| `main.rs`                       | 节点二进制入口：解析 `--addr`/`--peers`，构造一致性哈希集群并启动 HTTP 节点（内置 demo getter，仅演示，非生产数据源） |

## 3. 核心数据流：一次 `get(key)` 的完整路径

`CacheGroup::get`（`src/group.rs`）是整个系统的中枢，下图刻画其完整决策链：

```mermaid
flowchart TD
    Start([Client get key]) --> Lock["① 访问本地缓存（ConcurrentCache 取写锁，惰性过期）"]
    Lock --> Hit{"命中且未过期?"}
    Hit -- yes --> Refresh{"在 refresh 窗口内<br/>且 value=Some?"}
    Refresh -- yes --> Spawn["后台 spawn_refresh<br/>（用 refresh:key 去重）"]
    Refresh -- no --> RetStale["返回旧值（不阻塞）"]
    Spawn --> RetStale
    Hit -- no / 过期 --> Miss["② 释放读锁，进入 SingleFlight"]

    Miss --> Leader{"是否有同 key 进行中调用?"}
    Leader -- yes（follower）--> Wait["订阅 watch，await 共享结果"]
    Leader -- no（leader）--> Peer["fetch_from_peer"]
    Peer --> Pick{"pick_peer(key)"}
    Pick -- "Some(url) 远端 owner" --> HttpGet["HTTP GET peer"]
    HttpGet --> PeerOk{"peer 返回?"}
    PeerOk -- Ok(value) --> RetRemote["返回 Remote(value)<br/>【不写本地缓存】"]
    PeerOk -- Err 不可达 --> Warn["warn 日志 → 本地回退"]
    Pick -- "None（本节点 owner / 未配 peer）" --> Warn

    Warn --> Getter["getter.get(key)"]
    Getter --> Gres{"回源结果?"}
    Gres -- "Ok(Some)" --> SetTtl["set(cache_ttl) → 返回 Some"]
    Gres -- "Ok(None)" --> SetNull["set(null_cache_ttl) → 返回 None【防穿透】"]
    Gres -- "Err" --> PropErr["传播错误【不缓存错误】"]

    RetStale --> End([返回])
    Wait --> End
    RetRemote --> End
    SetTtl --> End
    SetNull --> End
    PropErr --> End
```

关键语义（均可对照 `src/group.rs` 源码）：

- **refresh-ahead**：命中后若 `elapsed ≥ cache_ttl − refresh_ahead_window` 且值非空，后台异步刷新，请求始终立即返回旧值。刷新任务用 singleflight key `refresh:{key}` 去重，避免刷新叠加。
- **peer 命中不写本地**：本节点非 owner 时，peer 取回的值**直接返回、不写入本地缓存**，避免与 owner 节点状态发散。
- **peer 不可达降级**：peer 请求失败（`CacheClientError`）被吞掉并打 warn 日志，**回退到本地 Getter**——这是「韧性优先于错误传播」的刻意设计。
- **空值缓存防穿透**：Getter 返回 `Ok(None)` 时以更短的 `null_cache_ttl`（默认 30s）缓存空标记，重复查询不回源。
- **错误不缓存**：Getter 返回 `Err` 直接向上传播、不落盘，重试会再次回源。

配置默认值（`CacheGroupConfig`）：`cache_ttl = 60s`、`null_cache_ttl = 30s`、`refresh_ahead_window = 10s`。

## 4. 缓存抽象层（已统一为 async `Cache` trait）

> ✅ P0 已完成：此前的「两套并行缓存抽象」已统一。`Cache` trait 改为 **async** 契约，`ConcurrentCache<Option<Bytes>>` 实现该 trait，作为 `CacheGroup` 与 HTTP server 的生产后端。

### 4.1 生产链路

```mermaid
flowchart LR
    GRP["CacheGroup&lt;C: Cache&gt;<br/>(group.rs)"] -->|"async get/set"| CC["ConcurrentCache&lt;Option&lt;Bytes&gt;&gt;<br/>impl Cache (cache.rs)"]
    CC -->|"RwLock 包装"| TTL["TtlCache<br/>惰性过期 + jitter"]
    TTL --> LRU["LruCache<br/>O(1) LRU"]
    CC -.->|"旁路"| OBS["stats / metrics / hot-key"]
    TLFU["TinyLfuCache<br/>(独立，未接入)"] -.->|"仅对比测试"| TEST["cache_hit_rate.rs<br/>scan_resistance.rs"]
```

`Cache` trait（`src/cache.rs`）：

```rust
#[async_trait]
pub trait Cache: Send + Sync {
    async fn get(&self, key: &str) -> Option<CacheEntry>;
    async fn set(&self, key: &str, value: Option<Bytes>, ttl: Duration);
}
```

| 结构                                        | 接口形态                              | 实现 `Cache` trait | 接入情况                                                                                          |
| ------------------------------------------- | ------------------------------------- | :----------------: | ------------------------------------------------------------------------------------------------- |
| `Cache` trait（`cache.rs`）                 | async `get -> Option<CacheEntry>`/`set` |         —          | `CacheGroup` 的泛型约束                                                                           |
| `ConcurrentCache<Option<Bytes>>`（`cache.rs`） | async `get/put`，内含 stats/metrics/hot-key | ✅（`cache.rs:174`） | `CacheGroup` 与 server 的**生产后端**（`ServerCacheGroup = CacheGroup<ConcurrentCache<Option<Bytes>>>`） |
| `TtlCache`（`ttl.rs`）                      | `&mut self`，惰性过期 + jitter        |         ❌         | 被 `ConcurrentCache` 内部 `RwLock` 包装                                                           |
| `LruCache`（`lru.rs`）                      | `&mut self`，O(1) LRU                 |         ❌         | 被 `TtlCache` 包装                                                                                |
| `TinyLfuCache`（`tiny_lfu.rs`）             | `&mut self`，字节容量                 |         ❌         | **独立**，仅命中率/扫描抗性对比测试使用                                                           |

### 4.2 统一的关键设计

- **trait 改为 async**：`get`/`set` 均为 `async fn`，让 `ConcurrentCache`（内部持有 `tokio::sync::RwLock<TtlCache>`）可直接实现 trait——`&mut self` 的存储实现被锁封装在内部，trait 层只暴露 `&self`。这正是过去「同步 trait 无法实现 `&mut self` 后端」的根因解法。
- **值类型固定为 `Option<Bytes>`**：`None` 即空值标记（null cache），供 `CacheGroup` 防缓存穿透；`get` 命中时把存储值原样塞进 `CacheEntry.value`，并把 `expire_at` 一并交给 `CacheGroup` 驱动 refresh-ahead（见 §3）。
- **测试统一用真实后端**：`MockCache` / `TestCache` / `MockCacheGroup` 已全部移除，`group.rs` 与 `http/server.rs` 的测试直接构造 `ConcurrentCache<Option<Bytes>>` + 真实/桩 `Getter`。

### 4.3 尚未纳入的：`TinyLfuCache`

`TinyLfuCache` 仍为独立结构（`&mut self`、字节容量计），未实现 `Cache` trait，也未接入 `CacheGroup`。它目前仅作为命中率与扫描抗性的**可对比驱逐后端**出现在 `tests/cache_hit_rate.rs` 与 `tests/scan_resistance.rs`。是否将其纳入统一抽象见 [`roadmap.md`](roadmap.md)。

## 5. 驱逐策略演进：LRU → W-TinyLFU

### 5.1 LruCache（`src/cache/lru.rs`）

- **结构**：`HashMap<K, usize>`（key→节点索引）+ `Vec<Entry>` 侵入式双向链表 + 空闲索引链 `free_list`。
- **复杂度**：`get` / `put` / `remove` 均 O(1)；满载时淘汰尾节点并回收索引。
- **设计点**：用 `Vec` + 索引而非指针实现链表，规避 `unsafe`；`detach`/`push_front` 先拷贝 prev/next 再借用以满足借用检查。

### 5.2 TtlCache（`src/cache/ttl.rs`）

- 在 `LruCache` 之上叠加**条目级 TTL**：`get` 命中时校验过期时间，过期则删除并返回 `None`（惰性过期，零后台开销）。
- **jitter**：`put_with_ttl` 对 TTL 施加 ±10% 随机抖动（`actual = base × (1 + U[-0.1, 0.1])`），打散过期时刻，防雪崩。

### 5.3 TinyLfuCache（W-TinyLFU，`src/cache/tiny_lfu.rs`）

W-TinyLFU 用「近期(recency) + 频率(frequency)」双信号，在偏斜负载下命中率优于纯 LRU。结构由四部分编排：

```mermaid
flowchart LR
    ACC(["每次 get/put（含 miss）"]) --> REC["record_access"]
    REC --> DK{"DoorKeeper 门控<br/>(increment 侧)"}
    DK -- "首次：仅置位" --> NOP["不计频率"]
    DK -- "重复：已置位" --> CMS["Count-Min Sketch<br/>increment"]

    PUT([put 新 key]) --> W["Window LRU<br/>1% 容量"]
    W -- "满则淘汰" --> ADM["admit_to_main"]
    ADM --> FREQ["frequency() 直接读 sketch"]
    FREQ --> POL{"candidate ≥ victim?"}
    POL -- yes --> PROB["Main Probation LRU<br/>20% × 99%"]
    POL -- no --> DROP["丢弃"]
    PROB -- "再次访问晋升" --> PROT["Main Protected LRU<br/>80% × 99%"]
```

| 组件             | 参数（默认）                                        | 作用                                                                  |
| ---------------- | --------------------------------------------------- | --------------------------------------------------------------------- |
| Window           | 1% 容量                                             | 新鲜 key 的试用期                                                     |
| Main Probation   | 容量 × 99% × 20%                                    | 准入后的试炼区                                                        |
| Main Protected   | 容量 × 99% × 80%                                    | 二次访问后晋升的保护区                                                |
| Count-Min Sketch | error_rate=0.01→width 272，confidence=0.999→depth 7 | 频率草图，原子计数器，周期性「折半衰减」实现老化                      |
| DoorKeeper       | fpp=0.03 的 Bloom Filter                            | **increment 门**：首次访问仅置位、不计频率，只有重复访问才进 CMS，过滤一次性 key |

- **miss 也计频率**：`get` 命中或未命中都调用 `record_access`。若 miss 不计，一个大于某 segment 的热集合永远攒不到被准入所需的频率，策略退化为纯 LRU——这正是扫描抗性的关键修复点，详见 `src/cache/tiny_lfu.rs` 中 `get` 与 `record_access` 的注释。
- **DoorKeeper 门在 increment 侧，不在 admission 侧**：符合 W-TinyLFU 论文（Einziger et al., 2017）的 DoorKeeper 放置——门控的是「哪些访问进入频率草图」，admission 时直接读 sketch 做 `frequency()` 比较，不再过 DoorKeeper。
- **容量按字节计**：`SizedLruCache` 以字节为单位跟踪容量，因此命中率/扫描抗性测试（`tests/common/mod.rs` 的 `lru_hit_rate`/`tinylfu_hit_rate`）用 `ENTRY_SIZE` 把字节容量对齐到 LRU 的条目数基线，两种策略跑同一 key 序列，差距纯粹来自驱逐策略。
- **准入裁决**（`admit_to_main`）：Probation 有空位直接插入；满载时候选者必须 `frequency(candidate) ≥ frequency(victim)` 才准入，否则静默丢弃。
- **已知限制**：`SizedLruCache` 用 `Vec` 模拟 LRU（O(n) recency 更新）；`TwoQueueCache` 结构已声明但为死代码（roadmap 的降级方案）。

**命中率结论**：

- **Zipf 偏斜负载**（固定 seed，1000 key / 缓存 100 / 100K 访问 / s=1.5，`tests/cache_hit_rate.rs` 断言）：W-TinyLFU 严格优于 LRU（领先约 +1.4%——偏斜负载下两者都已接近最优，差距本就不大）。
- **扫描抗性**（热集合循环 × 一次性扫描批次，`tests/scan_resistance.rs` 断言）：纯 LRU 的热集合被每个扫描批次反复驱逐，W-TinyLFU 的 DoorKeeper 准入门把低频扫描 key 挡在 Main 之外、热集合常驻，差距显著拉大。这才是 W-TinyLFU 更高 per-op 成本（`cache_bench.rs` 显示 put ≈ 9× 慢于 LRU）的正当理由。

详见 [README.md](../README.md#benchmark)。

## 6. SingleFlight 防击穿（`src/cache/singleflight.rs`）

合并同一 key 的并发回源为**一次**调用，其余请求等待共享结果。

- **核心结构**：`calls: Arc<std::sync::Mutex<HashMap<String, Arc<Call>>>>`，`Call` 持有 `tokio::sync::watch::Sender<Option<Result<V,E>>>`。
- **`do_call` 流程**：先查进行中调用→若有则 `subscribe` 后 `await` 共享结果；否则建 leader，执行回调，结果经 `tx.send` 广播给所有等待者。
- **panic 安全（`CleanupGuard`）**：leader 回调 panic 时，`Drop` 守卫从 map 移除该 entry → `Call.tx` 被 drop → watch channel 关闭 → 等待者的 `rx.changed()` 返回错误而非**永久挂起**。正常完成则置 `completed=true`，守卫不清理。
- **锁的纪律**：使用 `std::sync::Mutex`（非 tokio），且严格将 `MutexGuard` 限制在不跨 `.await` 的 `{}` 块内——这是 tokio 协作式调度下「`.await` 期间不持有非 Send 守卫」的硬性要求（见全局 `rust-tokio-conventions.md`）。

## 7. 分布式：一致性哈希与 peer 回源

### 7.1 一致性哈希（`src/consistent_hash.rs`）

作用：决定 key 由集群中的哪个节点负责（路由/分片）。集群对同一 key 算出唯一 owner，保证每个 key 只有一个权威节点回源加载，避免多节点重复回源与状态分叉。

组成：

- **哈希环**：`BTreeMap<u128, String>`，key 为 MD5 哈希值（`u128::from_le_bytes`），value 为节点地址。
- **虚拟节点**：每个真实节点插入 `replicas` 个虚拟节点（key 形如 `addr:i`），打散 key 分布、均衡负载。
- **路由**：`get(key)` 在环上顺时针找首个 ≥ hash 的节点，找不到则回绕到首节点。
- **增删节点**：`add`/`remove` 仅影响落在该节点区段的 key——测试验证增删节点时约只有 `1/N` 的 key 被重映射。

### 7.2 PeerPicker（`src/peer/`）

- `PeerPicker` trait：`pick_peer(key) -> Option<String>`，返回 `None` 表示「本节点即 owner，本地处理」。
- `HttpPeerPicker`：内含 `ConsistentHash` + `addr→base_url` 映射 + `self_addr`；当哈希命中的地址等于 `self_addr` 时返回 `None`。

### 7.3 peer 回源语义

`CacheGroup::fetch_from_peer` 在 miss 时**优先尝试 peer**：

1. `pick_peer(key)` 返回 `Some(url)` → HTTP GET 该 peer。
2. peer 返回 `Ok(value)`（含 owner 确认的 miss，即 `None`）→ 作为 `Remote(value)` 直接返回，**不写本地缓存**。
3. peer 不可达或未配置 → 回退本地 Getter（`LocalFallback`）。

## 8. HTTP 传输层（`src/http/`）

- **共享响应类型** `CacheResponse { value: Option<String>, status: "hit"|"miss" }`（`http.rs`），server 序列化、client 反序列化。
- **Server**（`server.rs`，axum）：
    - 路由 `GET /cache/{group}/{key}` → `get_cache` 处理器；`GET /metrics` → 实时渲染 Prometheus exposition。
    - 已接入真实 `CacheGroup`（type alias `ServerCacheGroup = CacheGroup<ConcurrentCache<Option<Bytes>>>`）；handler 三态映射 `Ok(Some)`→200 hit、`Ok(None)`→200 miss、`Err`→500。`MockCacheGroup` 已移除。
    - Prometheus recorder 是进程级单例，经 `OnceLock` 懒加载并跨 router 共享，避免测试中重复 `install_recorder` 冲突。
- **Client**（`client.rs`，reqwest）：`CacheClient`，`get_from(base_url, group, key)`；超时 5s / 连接超时 3s；`hit→Some(Bytes)`、`miss→None`、其余→`CacheClientError`。
- **节点入口**（`main.rs`，二进制）：多节点 CLI。解析 `--addr <ip:port>` 与 `--peers <addr1,...>`，构造 `HttpPeerPicker`（`REPLICAS=50` 虚拟节点，全集群须一致）+ 真实 `CacheGroup`（`ConcurrentCache` 容量 10000）+ 内置 `DemoGetter`，再调 `build_router` 启动 axum 节点。`DemoGetter`（每 key 返回 `value-for-{key}`）**仅演示**；生产应作为库依赖并注入自己的 `Getter`（DB/API 客户端）。README 的快速开始走「库使用 + 测试」路线，CLI 仅作集群演示。

> 完整端到端分布式验证以集成测试形式存在（`tests/distributed.rs`）：client 与 peer 节点均用真实 `CacheGroup`（peer 数据由 getter 提供），验证 key 经一致性哈希路由到 owner 并经 HTTP 取回。

## 9. 可观测性（`src/cache/stats.rs`、`src/cache/metrics.rs`）

| 能力                 | 实现                                                                                                             |
| -------------------- | ---------------------------------------------------------------------------------------------------------------- |
| 命中/未命中/驱逐计数 | `CacheStats`（原子计数器），`hit_rate()`                                                                         |
| GET 延迟             | `hikari_cache_get_duration_seconds` 直方图                                                                       |
| 驱逐策略标签         | `hikari_cache_evictions_total{strategy}`                                                                         |
| 热点 key 数量        | `hikari_cache_hot_keys` Gauge，每 100 次访问采样刷新（摊薄 O(n) 扫描）                                           |
| 热点 key 发现        | `HotKeyTracker`：每 key 一个 `SlidingWindowCounter`（默认 10s 窗口、阈值 100），`get_hot_keys(top_n)` 按频率排序 |

**已知限制**（见 roadmap）：`SlidingWindowCounter` 基于 `Vec`，高并发下频繁扩容；`windows` HashMap 会无限增长（即使 key 不再被访问）；`get_hot_keys` 的遍历+排序在 key 量很大时是瓶颈。

## 10. 并发模型

| 共享状态                | 锁类型                | 说明                                                                         |
| ----------------------- | --------------------- | ---------------------------------------------------------------------------- |
| `CacheGroup.cache`      | `tokio::sync::RwLock` | 读锁在 SingleFlight 前**释放**；写锁仅覆盖同步 `set`，不跨 await             |
| `ConcurrentCache.inner` | `tokio::sync::RwLock` | `get` 取**写锁**（`TtlCache::get` 需 `&mut self` 做惰性过期与 recency 更新） |
| `SingleFlight.calls`    | `std::sync::Mutex`    | 守卫严格不跨 await（见 §6）                                                  |
| `HotKeyTracker.windows` | `std::sync::RwLock`   | 仅短临界区                                                                   |

异步约定遵循全局 `rust-tokio-conventions.md`：不在 `.await` 期间持有 `std` 锁守卫；`select!` 此处未使用（合并依赖 watch 而非 select）。

## 11. 当前限制与后续演进

- `TinyLfuCache` 仍是独立结构，未接入 `CacheGroup`/`Cache` trait，仅用于命中率（`tests/cache_hit_rate.rs`）与扫描抗性（`tests/scan_resistance.rs`）的对比测试；是否作为可替换驱逐后端纳入见 roadmap P2。
- `SizedLruCache` / `SlidingWindowCounter` 的 `Vec` 实现、热点 map 无界增长等性能/正确性债（见 roadmap，部分由后续 change 修复）。

详细的待办与计划见 [`roadmap.md`](roadmap.md)。
