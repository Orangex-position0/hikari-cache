# hikari-cache

> 轻量级、无中心化的分布式只读缓存系统，用 Rust 实现。
> 参考 Go [groupcache](https://github.com/golang/groupcache) 的 P2P 架构，
> 补齐 W-TinyLFU 驱逐、TTL jitter、SingleFlight 防击穿、热点 key 发现等生产级特性。

## 架构

`CacheGroup` 是核心编排组件，一次 `get(key)` 的完整流程：

```
                   ┌───────────────────────────────────────────┐
            get()  │                CacheGroup                  │
 Client ─────────► │                                            │
                   │  1. 查本地缓存 (impl Cache)                │
                   │     ├─ 命中且未过期 → 直接返回              │
                   │     │  （进入 refresh 窗口 → 后台异步刷新） │
                   │     └─ 未命中 ↓                             │
                   │  2. SingleFlight 合并同一 key 的并发请求    │
                   │     ├─ PeerPicker（一致性哈希）命中远端 →   │
                   │     │   HTTP 取回；失败则回退本地 ↓         │
                   │     └─ 本节点为 owner / 未配置 peer ↓      │
                   │  3. Getter 回源 → 写入本地缓存             │
                   │     （Some → cache_ttl；None → 空值缓存）  │
                   └───────────────────────────────────────────┘
```

## 特性

- **W-TinyLFU 驱逐**：Window + Main（Probation / Protected）SLRU + Count-Min Sketch 频率草图 + DoorKeeper 准入过滤，偏斜负载下命中率优于纯 LRU
- **条目级 TTL + Jitter**：惰性过期，写入时对 TTL 施加随机抖动，避免大批 key 同时过期引发雪崩
- **SingleFlight 防击穿**：基于 `tokio::sync::watch` 通道广播，同一 key 的并发回源只执行一次；附带 `CleanupGuard`，回源 panic 时也能唤醒等待者，避免永久挂起
- **空值缓存防穿透**：Getter 返回 `None` 时缓存空标记（`null_cache_ttl`），重复查询不回源
- **异步提前刷新（refreshAhead）**：缓存即将到期时后台加载新值，请求始终返回旧值不被阻塞
- **热点 key 发现**：滑动窗口计数 + 阈值判定，定期刷新到指标
- **Prometheus 指标**：内置命中 / 未命中 / 驱逐计数、GET 延迟直方图、热点 key 数量
- **P2P 无中心**：一致性哈希 + 虚拟节点，key 自动路由到 owner 节点

## 快速开始

```bash
# 构建
cargo build --release

# 运行全部测试
cargo test

# 运行基准测试（生成 HTML 报告到 target/criterion/）
cargo bench
```

### 库使用示例

`CacheGroup` 需要调用方提供一个本地缓存（实现 `Cache` trait）和一个回源 `Getter`：

```rust
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;

use hikari_cache::cache::{Cache, CacheEntry};
use hikari_cache::error::CacheError;
use hikari_cache::getter::Getter;
use hikari_cache::group::{CacheGroup, CacheGroupConfig};

// 1. A minimal local cache implementing the `Cache` trait.
//    The crate does not ship a Cache implementation, so callers supply one
//    (a fuller reference lives in tests/distributed.rs::TestCache).
struct HashMapCache {
    data: std::sync::RwLock<std::collections::HashMap<String, (Option<Bytes>, Instant)>>,
}

impl HashMapCache {
    fn new() -> Self {
        Self {
            data: std::sync::RwLock::new(std::collections::HashMap::new()),
        }
    }
}

impl Cache for HashMapCache {
    fn get(&self, key: &str) -> Option<CacheEntry> {
        let data = self.data.read().expect("lock poisoned");
        data.get(key).and_then(|(value, expire_at)| {
            // Lazy expiry: a stale entry is treated as a miss.
            (Instant::now() < *expire_at).then(|| CacheEntry {
                value: value.clone(),
                expire_at: *expire_at,
            })
        })
    }

    fn set(&self, key: &str, value: Option<Bytes>, ttl: Duration) {
        let mut data = self.data.write().expect("lock poisoned");
        data.insert(key.to_string(), (value, Instant::now() + ttl));
    }
}

// 2. A source-of-truth getter (e.g. a database client).
struct MyGetter;

#[async_trait]
impl Getter for MyGetter {
    async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError> {
        Ok(Some(Bytes::from(format!("value-for-{key}"))))
    }
}

// 3. Build the group; a cache miss transparently loads from the getter.
let group = CacheGroup::new(
    "my-group",
    HashMapCache::new(),
    Arc::new(MyGetter),
    CacheGroupConfig::default(),
);
let value = group.get("hot-key").await?; // Option<Bytes>
```

### 分布式

多节点一致性哈希 + peer 回源的端到端验证见 `tests/distributed.rs`：它启动 3 个节点，
验证 key 经一致性哈希路由到 owner 节点并经 HTTP 取回。

> **当前状态**：HTTP server 已接入真实 `CacheGroup`（`MockCacheGroup` 已移除），
> `main.rs` 提供 `--addr` / `--peers` 多节点 CLI（demo getter）启动真实集群节点。
> 完整的端到端分布式验证以 `tests/distributed.rs` 全真实节点集成测试形式存在。

## Benchmark

微基准测量单操作延迟（Criterion，预热 1000 entries，release）。命中率作为**正确性指标**，
由集成测试 `tests/cache_hit_rate.rs` 断言，不混入时间基准。

### 单操作延迟

| 操作                | LRU     | W-TinyLFU | 说明                                            |
| ------------------- | ------- | --------- | ----------------------------------------------- |
| get（命中）         | 29.8 ns | 42.8 ns   | W-TinyLFU 每次访问更新 CMS 频率草图             |
| put（满载触发驱逐） | 155 ns  | 1453 ns   | W-TinyLFU 触发 DoorKeeper 准入 + 多段 SLRU 迁移 |
| 混合读写 9:1        | 43.3 ns | 97.2 ns   | 读热 key + 周期写新 key                         |

### 命中率对比

两类负载下 LRU vs W-TinyLFU 的命中率（集成测试断言 `tinylfu > lru`，数字经 `--nocapture` 可观察）：

**偏斜负载（Zipf）** —— 固定 seed，1000 个 key，缓存 100 entries，100K 次访问，s=1.5：

| 策略      | 命中率     |
| --------- | ---------- |
| LRU       | 92.06%     |
| W-TinyLFU | 93.47%     |
| **Delta** | **+1.41%** |

**扫描负载（scan resistance）** —— 热点集 15 key 循环访问 + 周期性一次性扫描 200 个冷 key，缓存 100 entries：

| 策略      | 命中率     |
| --------- | ---------- |
| LRU       | 21.82%     |
| W-TinyLFU | 27.16%     |
| **Delta** | **+5.35%** |

### 结论

W-TinyLFU 用更高的单操作延迟（频率追踪 + 准入过滤开销）换取命中率优势，优势大小取决于负载形态：
在 s=1.5 的极端偏度下两者都已接近最优，W-TinyLFU 仅 +1.41%；**而当工作集夹杂一次性扫描时**，
纯 LRU 被扫描反复冲刷、命中率掉到 21.82%，W-TinyLFU 靠 DoorKeeper 准入过滤保住热点，领先 5.35%
（相对 +24.5%，是偏斜场景的约 4 倍）——这才是频率感知驱逐策略的核心卖点。

> 绝对数值受机器与 Rust 版本影响，**相对对比**比绝对值更可靠。命中率由 `tests/cache_hit_rate.rs`
> 与 `tests/scan_resistance.rs` 断言；运行 `cargo test -- --nocapture` 可在本机复现。
> Criterion 的延迟基准（`target/criterion/`）单独由 `cargo bench` 产出。

## 设计决策

| 决策         | 选择                          | 理由                                  |
| ------------ | ----------------------------- | ------------------------------------- |
| HTTP 框架    | axum（基于 hyper）            | 高层抽象，减少样板代码                |
| 并发模型     | `tokio::sync::RwLock`         | 读多写少，允许多读者并发              |
| SingleFlight | `tokio::sync::watch`          | 多消费者广播，天然适合请求合并        |
| 驱逐策略     | W-TinyLFU                     | 频率 + 时效双重考量，命中率优于纯 LRU |
| 频率草图     | Count-Min Sketch + DoorKeeper | W-TinyLFU 论文标准结构                |
| TTL 过期     | 惰性过期 + jitter             | 零后台开销，jitter 防雪崩             |
| 节点通信     | HTTP                          | 文本可读、调试方便，后续可迁移 gRPC   |

详细设计见 `docs/design/implementation-plan.md` 与 `docs/Architecture.md`。

## 竞品对比

hikari-cache 的独特生态位：**同时具备分布式能力与生产级驱逐特性**。

| 维度         | hikari-cache | groupcache  | Caffeine | Moka         | foyer |
| ------------ | ------------ | ----------- | -------- | ------------ | ----- |
| 分布式       | ✅           | ✅          | ❌       | ❌           | ❌    |
| W-TinyLFU    | ✅           | ❌ (LRU)    | ✅       | ❌ (TinyLFU) | ✅    |
| TTL          | ✅           | ❌          | ✅       | ✅           | ❌    |
| SingleFlight | ✅           | ✅          | ✅       | ❌           | ✅    |
| 热点发现     | ✅           | ✅ (启发式) | ❌       | ❌           | ❌    |
| Prometheus   | ✅           | ❌          | ✅       | ❌           | ✅    |

## 项目结构

```
src/
├── lib.rs              # 库入口
├── main.rs             # 二进制入口（安装 Prometheus 指标导出器）
├── cache.rs            # ConcurrentCache（异步包装）+ Cache trait
├── cache/
│   ├── lru.rs          # LRU（HashMap + Vec 双向链表）
│   ├── ttl.rs          # TTL 缓存 + jitter
│   ├── tiny_lfu.rs     # W-TinyLFU（Window + Main SLRU + CMS + DoorKeeper）
│   ├── singleflight.rs # 请求合并（watch channel）
│   ├── stats.rs        # 命中/未命中/驱逐统计 + 热点 key 发现
│   └── metrics.rs      # Prometheus 指标
├── group.rs            # CacheGroup 核心编排
├── consistent_hash.rs  # 一致性哈希 + 虚拟节点
├── getter.rs           # Getter trait（回源回调）
├── peer.rs / peer/     # PeerPicker（节点选择）
├── http.rs / http/     # HTTP server + client
└── error.rs            # 错误类型
benches/
└── cache_bench.rs      # Criterion 微基准（get / put / 混合读写）
tests/
├── cache_hit_rate.rs    # LRU vs W-TinyLFU 命中率对比（Zipf 偏斜负载）
├── scan_resistance.rs   # 扫描抗性对比（一次性扫描负载）
├── distributed.rs       # 多节点一致性哈希端到端
├── http_integration.rs  # HTTP 层集成
└── common/mod.rs        # 共享测试 helper（命中率统计、CacheGroup 构造）
```

## 技术栈

| crate                                 | 用途         | 版本        |
| ------------------------------------- | ------------ | ----------- |
| tokio                                 | 异步运行时   | 1           |
| axum                                  | HTTP 框架    | 0.8         |
| reqwest                               | HTTP 客户端  | 0.12        |
| bytes                                 | 高效字节缓冲 | 1           |
| serde / serde_json                    | 序列化       | 1           |
| thiserror                             | 错误类型     | 2           |
| tracing                               | 结构化日志   | 0.1         |
| metrics + metrics-exporter-prometheus | 指标         | 0.23 / 0.15 |
| async-trait                           | async trait  | 0.1         |
| criterion                             | 基准测试     | 0.5         |
| proptest                              | 属性测试     | 1           |

## 开发

```bash
# 格式化
cargo fmt --all -- --check

# Lint（warnings 视为错误）
cargo clippy --locked --all-targets --all-features -- -D warnings

# 测试
cargo test
```

## License

本项目采用双重许可（MIT 或 Apache-2.0），使用者可任选其一。This project is licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
