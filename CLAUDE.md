# hikari-cache 项目说明

分布式只读缓存系统（hikari-cache），Rust 实现。项目目标与范围见 `MISSION.md`。

## 语言约定（覆盖全局规则）

- **代码注释与字符串字面量使用英文**：本项目的代码注释（`//`、`///`、`//!`）以及 panic / assert / tracing 日志等字符串字面量统一使用英文。此约定**覆盖**全局 `CLAUDE.md` 中“代码注释应使用中文”的规则。
- 测试函数命名用英文 snake_case。
- 交流语言（与用户对话）仍按全局规则使用简体中文。

## 开发命令

```bash
cargo fmt --all -- --check                                          # 格式化检查
cargo clippy --locked --all-targets --all-features -- -D warnings  # Lint（warnings 视为错误）
cargo test                                                          # 全部测试
cargo bench                                                         # 基准测试（HTML 报告输出到 target/criterion/）
```

## 开发流程与规范

遵循全局规范，不在此重复：TDD 流程见 `tdd-development-flow.md` / `tdd-rust.md`，Rust 编码见 `rust-conventions.md`，错误处理见 `rust-error-handling.md`，异步见 `rust-tokio-conventions.md`，基准测试见 `performance-benchmark.md`。

项目特定约束：

- **命中率是正确性指标，用集成测试断言**（见 `tests/cache_hit_rate.rs`）；吞吐才是 benchmark 对象。不要把命中率写进 Criterion。
- **禁止手写 `Instant` 单次计时、起真实 server 的网络 IO 微基准**——这是 performance-benchmark.md §5 明确的反模式，不要新增此类 benchmark。
- **禁止裸 `.unwrap()` 进入非测试代码**（见 rust-error-handling.md）。
- **禁止伪造实现**：文档中不写当前代码跑不通的命令（见下方“当前状态”）。

## 当前状态与已知 TODO（修改前必读）

- HTTP server **已接入真实 `CacheGroup`**（type alias `ServerCacheGroup = CacheGroup<ConcurrentCache<Option<Bytes>>>`，见 `src/http/server.rs`），`MockCacheGroup` 已移除。handler 三态映射：`Ok(Some)`→200 hit、`Ok(None)`→200 miss、`Err`→500。端到端分布式验证以 `tests/distributed.rs` 全真实节点集成测试形式存在。
- `main.rs` 已具备多节点 CLI（`--addr <ip:port>` / `--peers <addr1,...>`），用 demo getter 启动真实集群节点；README 的快速开始仍走“库使用 + 测试”路线（CLI 仅作演示，非生产数据源）。
- **剩余 TODO**：docker-compose / release.yml（CICD，依赖本 CLI 落地，下一步）；节点动态成员变更、TLS/鉴权（远期）。
- `Cache` trait 已统一为 async 契约，`ConcurrentCache<Option<Bytes>>` 实现该 trait 作为 `CacheGroup` 生产后端（见 `src/cache.rs`）；`MockCache` / `TestCache` / `MockCacheGroup` 均已移除，测试统一用真实后端。

## 项目结构

详见 `README.md`。核心模块：`cache/`（LRU / TTL / W-TinyLFU / SingleFlight / stats / metrics）、`group.rs`（CacheGroup 编排）、`consistent_hash.rs`、`getter.rs`、`peer/`、`http/`。
