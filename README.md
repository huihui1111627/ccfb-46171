# 海水淡化站大消息队列仿真（mqsim）

在**单个进程**里模拟消息队列服务端、生产方/消费方客户端库、外部对象存储，以及
化验（lab）、运维（ops）、厂家（vendor）三家订阅方，解决大消息（膜组检测报告、
水下机器人巡检视频、加药泵高频采样包，单条可达几百兆）堵塞消息队列的问题。

## 它如何对应五条需求

| 需求 | 实现机制 | 代码位置 |
| --- | --- | --- |
| 1. 超阈值消息自动外置，业务无感知 | 生产方 `Send` 时按 `LargeThreshold` 判定，超阈值自动 `Put` 到外部存储，队列里只放 `TicketRef`（key+大小+SHA-256）；消费方 `materialize` 自动取回并校验，业务 Handler 只看到完整 `Message` | `mq/producer.go`、`mq/consumer.go` |
| 2. 进失败队列/延迟重投时凭据仍可用 | 凭据按订阅组引用计数（入队/在途 `AcquireRef`，终态 `ReleaseRef`），DLQ 条目同样持有引用；GC 只回收引用归零对象，杜绝“拿到路径时文件已删” | `internal/storage`、`internal/broker` |
| 3. 外部存储不可用时不卡死队列 | 生产方有界指数退避重试，预算耗尽返回 `ErrStorageUnavailable`（消息不进 broker，不堵队列）；消费方在独立的取件预算内退避重试且持续续租，耗尽才进 DLQ，恢复后可重放 | `mq/producer.go uploadWithRetry`、`mq/consumer.go fetchWithRetry` |
| 4. 取正文慢不被判超时重投 | 两阶段租约：**fetch 租约**（取正文，按大小放宽 + 自动续租）与 **process 租约**（业务处理，正文就位后重新全额计时）。取件耗时不占处理预算 | `internal/broker` 的 `RenewFetchLease`/`FetchSucceeded` |
| 5. 保序/不保序主题可配置 | 主题级 `ordered` 开关。保序主题同组同时只有一条在途，后面的小消息等队首；不保序主题按 `MaxInflightPerGroup` 并发，小消息不被大消息堵 | `broker.CreateTopic`、`tryDispatchLocked` |

## 目录结构

```
internal/clock     虚拟时钟：确定性事件循环，几天流量几秒跑完（含 RealClock 供真实部署）
internal/storage   外部对象存储：磁盘文件 + 模拟带宽/抖动/故障 + 引用计数 GC
internal/broker    消息队列服务端：主题/订阅组、保序与并发、两阶段租约、延迟堆、DLQ、GC
internal/telemetry 全生命周期事件与消息状态聚合（网页与自测共用一份数据）
internal/randutil  线程安全的确定性随机源
internal/sim       全链路仿真：固定种子流量、崩溃/重启/存储故障注入、核对与拖慢统计
internal/web       监控网页（embed 单页前端 + /api/state JSON）
mq                 面向业务的生产方/消费方客户端库（大消息外置对业务透明）
cmd/mqsim          命令行入口
```

## 运行

```bash
# 完整自测：固定种子、360 条消息、72 虚拟小时、单条最大 320MB
go run ./cmd/mqsim -dir ./run-data

# 同时开监控网页（结束后保留 10 分钟供查看）
go run ./cmd/mqsim -dir ./run-data -web :8080

# 换种子 / 调规模
go run ./cmd/mqsim -seed 42 -messages 200 -duration 36h -max-large 134217728
```

网页展示：最近每条大消息的正文位置（外部存储 key / 内联）、几家订阅、
几家已处理完、每条投递的实时时限、外部存储占用（存活/待 GC/总量/配额）、
主题保序配置、队列计数、生命周期事件，以及结束后的自测核对报告与拖慢统计。

## 自测核对了什么

仿真在固定种子下注入随机大小消息（几百字节到几百兆）、生产方崩溃与重启、
消费组随机重新消费、外部存储随机不可用，结束后核对：

1. 每条被消费的大消息都取到**完整正确**的正文（确定性载荷逐块比对 + SHA-256）；
2. **没有一条**消息因取正文慢被判超时重复投递（慢取件全部走续租）；
3. 凭据在延迟重投/DLQ 期间始终有效，无对象被提前删除；
4. 成功发布的消息无丢失，各订阅组全部到达 ack 终态（发布失败单独统计，不算丢失）；
5. 保序主题处理顺序严格等于发布顺序；
6. DLQ 在收尾重放后清空；
7. 统计小消息被大消息拖慢的程度（p50/p95/p99/max/均值等待 + 被在途大消息阻塞条数）。

## 测试

```bash
go test ./...                 # 全量单元测试
go test -race ./...           # 竞态检测（虚拟时钟多 goroutine 派发路径）
```
