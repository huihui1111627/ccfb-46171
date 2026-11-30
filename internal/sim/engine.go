package sim

import (
	"context"
	"math/rand"
	"path/filepath"
	"sync"
	"time"

	"mqsim/internal/broker"
	"mqsim/internal/clock"
	"mqsim/internal/randutil"
	"mqsim/internal/storage"
	"mqsim/internal/telemetry"
	"mqsim/mq"
)

// 仿真场景里的角色。
const (
	TopicInspection = "membrane-inspection" // 膜组检测报告（保序）
	TopicRobot      = "robot-patrol"        // 水下机器人巡检视频（不保序）
	TopicDosing     = "dosing-pump"         // 加药泵高频采样（保序）
	TopicAlarm      = "plant-alarm"         // 告警与小报文（不保序）

	GroupLab    = "lab"    // 化验
	GroupOps    = "ops"    // 运维
	GroupVendor = "vendor" // 厂家
)

// TopicSpec 描述一个主题的保序配置与订阅组。
type TopicSpec struct {
	Name    string
	Ordered bool
	Groups  []string
}

// DefaultTopics 是需求里的四家业务主题。
func DefaultTopics() []TopicSpec {
	return []TopicSpec{
		{TopicInspection, true, []string{GroupLab, GroupOps, GroupVendor}},
		{TopicRobot, false, []string{GroupOps, GroupVendor}},
		{TopicDosing, true, []string{GroupLab, GroupOps}},
		{TopicAlarm, false, []string{GroupOps, GroupVendor}},
	}
}

// Config 控制仿真规模与故障强度。
type Config struct {
	Seed             int64
	Duration         time.Duration // 虚拟时长
	MessageCount     int           // 计划消息总数
	BurstCount       int           // 保序主题突发批次数（大消息后紧跟小消息）
	MaxLargeBytes    int64         // 单条消息最大字节
	TotalByteCap     int64         // 总注入字节上限（控制磁盘占用）
	DataDir          string        // 外部存储目录
	WorkDir          string        // 生产方暂存与状态日志目录
	ProducerCrashes  int           // 生产方崩溃次数
	ConsumerRestarts int           // 消费组重启次数
	StorageOutages   int           // 存储故障窗口次数
	OutageMin        time.Duration
	OutageMax        time.Duration
	HandlerErrorRate float64 // 业务处理随机失败概率（触发 nack 重投）
}

// DefaultConfig 返回覆盖“几天收发”的默认场景。
func DefaultConfig(baseDir string) Config {
	return Config{
		Seed:             20261201,
		Duration:         72 * time.Hour,
		MessageCount:     360,
		BurstCount:       14,                // 保序主题的大+小消息突发批次，压队首阻塞
		MaxLargeBytes:    320 * 1024 * 1024, // 320MiB，模拟几百兆采样包
		TotalByteCap:     6 * 1024 * 1024 * 1024,
		DataDir:          filepath.Join(baseDir, "objectstore"),
		WorkDir:          filepath.Join(baseDir, "work"),
		ProducerCrashes:  6,
		ConsumerRestarts: 10,
		StorageOutages:   9,
		OutageMin:        30 * time.Second,
		OutageMax:        10 * time.Minute,
		HandlerErrorRate: 0.03,
	}
}

// plannedMessage 是预生成的发送计划（保证确定性）。
type plannedMessage struct {
	seq       int
	topic     string
	size      int64
	payloadID uint64 // 确定性正文种子
	at        time.Time
}

// Engine 持有仿真全部组件。
type Engine struct {
	cfg    Config
	clk    *clock.SimClock
	rec    *telemetry.MemoryRecorder
	store  *storage.ObjectStore
	brk    *broker.Broker
	topics []TopicSpec

	producers map[string]*mq.Producer
	consumers map[string]*mq.Consumer // key: group
	handlers  map[string]*simHandler

	plan      []plannedMessage
	payloadMu sync.Mutex
	payloads  map[string]uint64 // msgID -> payloadID
	bytesSent int64

	start time.Time
	rng   *rand.Rand

	// 结束标志与协调。
	doneCh chan struct{}

	reportOnce sync.Once
	report     *Report
}

// IsRunning 报告仿真是否仍在推进。
func (e *Engine) IsRunning() bool {
	select {
	case <-e.doneCh:
		return false
	default:
		return true
	}
}

// MaybeReport 返回自测报告；仿真未结束时为 nil。
func (e *Engine) MaybeReport() *Report {
	e.reportOnce.Do(func() {
		if !e.IsRunning() {
			e.report = e.Verify()
		}
	})
	return e.report
}

// New 构造引擎（不启动流量）。
func New(cfg Config) (*Engine, error) {
	start := time.Date(2026, 11, 28, 8, 0, 0, 0, time.UTC)
	clk := clock.NewSimClock(start)
	rng := rand.New(rand.NewSource(cfg.Seed))

	store, err := storage.New(storage.Config{
		DataDir: cfg.DataDir,
		// 模拟厂区到对象存储的现实网络带宽（虚拟时间，不占真实耗时）。
		// 取件租约基数 30s + 每 MB 2s；该带宽下 128MB 正文取件约 16s，
		// 叠加抖动与故障退避会触发取件续租，覆盖需求 4 的慢取件路径。
		WriteBPS:     12 * 1024 * 1024,
		ReadBPS:      8 * 1024 * 1024,
		Jitter:       0.25,
		IOErrorRate:  0.02,
		SegmentLimit: 6 * 1024 * 1024 * 1024,
	}, clk, randutil.New(cfg.Seed+1))
	if err != nil {
		return nil, err
	}

	rec := telemetry.NewMemoryRecorder()
	brk := broker.New(broker.DefaultConfig(), clk, store, rec)
	for _, t := range DefaultTopics() {
		brk.CreateTopic(t.Name, t.Ordered)
	}

	e := &Engine{
		cfg:       cfg,
		clk:       clk,
		rec:       rec,
		store:     store,
		brk:       brk,
		topics:    DefaultTopics(),
		producers: make(map[string]*mq.Producer),
		consumers: make(map[string]*mq.Consumer),
		handlers:  make(map[string]*simHandler),
		payloads:  make(map[string]uint64),
		start:     start,
		rng:       rng,
		doneCh:    make(chan struct{}),
	}
	e.plan = e.buildPlan(rand.New(rand.NewSource(cfg.Seed + 2)))
	return e, nil
}

// Recorder 暴露事件库（网页与核对用）。
func (e *Engine) Recorder() *telemetry.MemoryRecorder { return e.rec }

// Broker 暴露 broker（网页用）。
func (e *Engine) Broker() *broker.Broker { return e.brk }

// Store 暴露外部存储（网页用）。
func (e *Engine) Store() *storage.ObjectStore { return e.store }

// Clock 暴露虚拟时钟。
func (e *Engine) Clock() *clock.SimClock { return e.clk }

// Plan 返回消息计划（核对用）。
func (e *Engine) Plan() []plannedMessage { return e.plan }

// PayloadID 返回消息对应的确定性正文种子。
func (e *Engine) PayloadID(msgID string) (uint64, bool) {
	e.payloadMu.Lock()
	defer e.payloadMu.Unlock()
	id, ok := e.payloads[msgID]
	return id, ok
}

// buildPlan 在仿真开始前用独立 RNG 生成全部发送计划，保证可复现。
func (e *Engine) buildPlan(rng *rand.Rand) []plannedMessage {
	threshold := int64(mq.DefaultLargeThreshold)
	plan := make([]plannedMessage, 0, e.cfg.MessageCount)
	var bytes int64
	for i := 0; i < e.cfg.MessageCount; i++ {
		topic := e.topics[rng.Intn(len(e.topics))].Name
		size := randSize(rng, threshold, e.cfg.MaxLargeBytes)
		if bytes+size > e.cfg.TotalByteCap {
			size = threshold / 2 // 超总预算时退化为小消息，保证计划条数不缩水
		}
		bytes += size
		// 发送时刻在整个虚拟时长内均匀分布，加抖动。
		step := e.cfg.Duration / time.Duration(e.cfg.MessageCount)
		at := e.start.Add(step*time.Duration(i) + time.Duration(rng.Int63n(int64(step))))
		plan = append(plan, plannedMessage{
			seq:       i,
			topic:     topic,
			size:      size,
			payloadID: uint64(e.cfg.Seed*1_000_003 + int64(i)*7919),
			at:        at,
		})
	}
	e.bytesSent = bytes
	return plan
}

// Start 构建客户端、注册消费处理、注入故障并启动时钟。
func (e *Engine) Start() {
	// 三个生产方，分别对应不同业务系统。
	producerIDs := []string{"scada", "robot-gw", "dosing-gw"}
	for i, pid := range producerIDs {
		p, err := mq.NewProducer(mq.ProducerConfig{
			ID:             pid,
			StateDir:       filepath.Join(e.cfg.WorkDir, "state"),
			SpoolDir:       filepath.Join(e.cfg.WorkDir, "spool"),
			LargeThreshold: mq.DefaultLargeThreshold,
		}, e.brk, e.store, e.clk, e.rec)
		if err != nil {
			panic(err)
		}
		_ = i
		e.producers[pid] = p
	}

	// 三个订阅组各一个 Consumer，业务处理由 simHandler 模拟。
	for _, g := range []string{GroupLab, GroupOps, GroupVendor} {
		c := mq.NewConsumer(mq.ConsumerConfig{ID: g}, e.brk, e.store, e.clk, e.rec)
		h := newSimHandler(g, e, randutil.New(e.cfg.Seed+100+int64(len(g))))
		e.handlers[g] = h
		e.consumers[g] = c
		for _, t := range e.topics {
			for _, gg := range t.Groups {
				if gg == g {
					if err := c.Subscribe(t.Name, g, h); err != nil {
						panic(err)
					}
				}
			}
		}
	}

	// broker 每次投递后唤醒对应消费组（事件驱动，无轮询、无常驻 goroutine）。
	e.brk.SetDeliveryHook(func(topic, group string) {
		if c, ok := e.consumers[group]; ok {
			c.Notify()
		}
	})

	e.brk.Start()
	e.scheduleTraffic()
	e.scheduleChaos()

	go func() {
		e.clk.Run()
		close(e.doneCh)
	}()
}

// scheduleTraffic 把计划消息挂到虚拟时钟上逐个发送。
func (e *Engine) scheduleTraffic() {
	producers := make([]string, 0, len(e.producers))
	for pid := range e.producers {
		producers = append(producers, pid)
	}
	// map 顺序不稳定，排序保证确定性。
	sortStrings(producers)
	for i, pm := range e.plan {
		pid := producers[i%len(producers)]
		delay := pm.at.Sub(e.start)
		pm := pm
		e.clk.AfterFunc(delay, func() {
			e.sendMessage(pid, pm)
		})
	}
	// 虚拟时长结束后收尾。
	e.clk.AfterFunc(e.cfg.Duration+time.Second, func() { e.finish() })
	e.scheduleBursts(rand.New(rand.NewSource(e.cfg.Seed + 4)))
}

// scheduleBursts 在随机时刻向保序主题注入“大消息 + 紧跟小消息”的突发批次，
// 确定性地压出保序主题的队首阻塞语义（小消息必须等大消息处理完）。
func (e *Engine) scheduleBursts(rng *rand.Rand) {
	orderedTopics := make([]string, 0)
	for _, t := range e.topics {
		if t.Ordered {
			orderedTopics = append(orderedTopics, t.Name)
		}
	}
	producers := make([]string, 0, len(e.producers))
	for pid := range e.producers {
		producers = append(producers, pid)
	}
	sortStrings(producers)
	for b := 0; b < e.cfg.BurstCount; b++ {
		topic := orderedTopics[b%len(orderedTopics)]
		pid := producers[b%len(producers)]
		at := time.Duration(float64(e.cfg.Duration) * (0.05 + 0.9*rng.Float64()))
		// 大消息 8~48MB，后跟 2~4 条小消息，全部几乎同时发出。
		largeSize := 8*1024*1024 + rng.Int63n(40*1024*1024)
		nSmall := 2 + rng.Intn(3)
		b := b
		e.clk.AfterFunc(at, func() { e.sendBurst(pid, topic, largeSize, nSmall, b) })
	}
}

// sendBurst 同步发出一条大消息和若干紧跟的小消息（同一保序主题）。
func (e *Engine) sendBurst(pid, topic string, largeSize int64, nSmall, burstID int) {
	p := e.producers[pid]
	if p == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// 大消息。
	largeID := uint64(e.cfg.Seed)*7 + uint64(burstID)*131071
	lr := NewPayloadReader(largeID, largeSize)
	msgID, err := p.SendStream(ctx, topic, lr)
	if err != nil {
		return
	}
	e.payloadMu.Lock()
	e.payloads[msgID] = largeID
	e.payloadMu.Unlock()
	// 紧跟的小消息（同一时刻、同一保序主题，必然排队在大消息后面）。
	threshold := int64(mq.DefaultLargeThreshold)
	for k := 0; k < nSmall; k++ {
		sz := threshold/4 + int64(k)*1024
		sid := largeID + uint64(k+1)
		buf := make([]byte, sz)
		ioReadFull(NewPayloadReader(sid, sz), buf)
		smID, serr := p.Send(ctx, topic, buf)
		if serr == nil {
			e.payloadMu.Lock()
			e.payloads[smID] = sid
			e.payloadMu.Unlock()
		}
	}
}

// sendMessage 用确定性正文流发送计划消息。
func (e *Engine) sendMessage(pid string, pm plannedMessage) {
	p := e.producers[pid]
	if p == nil {
		return // 崩溃后尚未重启的窗口
	}
	// 发送侧的重试上限由 mq 客户端内部控制，context 仅作取消句柄。
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	r := NewPayloadReader(uint64(pm.payloadID), pm.size)
	var msgID string
	var err error
	if pm.size > 4*1024*1024 {
		msgID, err = p.SendStream(ctx, pm.topic, r)
	} else {
		// 小路径全量读入（最大 4MB，内存可控）。
		buf := make([]byte, pm.size)
		ioReadFull(r, buf)
		msgID, err = p.Send(ctx, pm.topic, buf)
	}
	if err != nil {
		// 存储长期不可用导致的有界失败：记录但不中断仿真，核对时单独统计。
		e.rec.Record(telemetry.Event{
			VirtualTime: e.clk.Now(), Type: telemetry.EvPublishFailed,
			Topic: pm.topic, Size: pm.size, Detail: err.Error(),
		})
		return
	}
	e.payloadMu.Lock()
	e.payloads[msgID] = pm.payloadID
	e.payloadMu.Unlock()
}

// scheduleChaos 注入生产方崩溃、消费组重启、存储故障三类事件。
func (e *Engine) scheduleChaos() {
	rng := rand.New(rand.NewSource(e.cfg.Seed + 3))

	// 生产方崩溃：崩溃后在下一个虚拟时刻重建（带状态日志恢复）。
	pids := make([]string, 0, len(e.producers))
	for pid := range e.producers {
		pids = append(pids, pid)
	}
	sortStrings(pids)
	for i := 0; i < e.cfg.ProducerCrashes; i++ {
		pid := pids[rng.Intn(len(pids))]
		at := time.Duration(float64(e.cfg.Duration) * rng.Float64())
		recoverAt := at + time.Duration(1+rng.Int63n(60))*time.Second
		e.clk.AfterFunc(at, func() {
			if p := e.producers[pid]; p != nil {
				p.Crash()
			}
		})
		e.clk.AfterFunc(recoverAt, func() { e.rebuildProducer(pid) })
	}

	// 消费组随机重启（模拟重新消费）。
	groups := []string{GroupLab, GroupOps, GroupVendor}
	for i := 0; i < e.cfg.ConsumerRestarts; i++ {
		g := groups[rng.Intn(len(groups))]
		at := time.Duration(float64(e.cfg.Duration) * rng.Float64())
		e.clk.AfterFunc(at, func() {
			if c := e.consumers[g]; c != nil {
				c.Restart()
			}
		})
	}

	// 外部存储随机不可用。
	for i := 0; i < e.cfg.StorageOutages; i++ {
		at := time.Duration(float64(e.cfg.Duration) * rng.Float64())
		d := e.cfg.OutageMin + time.Duration(rng.Int63n(int64(e.cfg.OutageMax-e.cfg.OutageMin)))
		e.clk.AfterFunc(at, func() {
			e.store.SetDown(d)
			e.rec.Record(telemetry.Event{
				VirtualTime: e.clk.Now(), Type: telemetry.EvStorageOutage,
				Detail: d.String(),
			})
			e.clk.AfterFunc(d, func() {
				e.rec.Record(telemetry.Event{
					VirtualTime: e.clk.Now(), Type: telemetry.EvStorageRecover,
				})
			})
		})
	}
}

// rebuildProducer 按相同 ID 重建生产方，回放状态日志实现崩溃恢复。
func (e *Engine) rebuildProducer(pid string) {
	p, err := mq.NewProducer(mq.ProducerConfig{
		ID:             pid,
		StateDir:       filepath.Join(e.cfg.WorkDir, "state"),
		SpoolDir:       filepath.Join(e.cfg.WorkDir, "spool"),
		LargeThreshold: mq.DefaultLargeThreshold,
	}, e.brk, e.store, e.clk, e.rec)
	if err != nil {
		panic(err)
	}
	e.producers[pid] = p
}

// finish 在虚拟时长结束后：反复排空 DLQ/延迟/在途消息直到全部走到终态，
// 再做 GC 并停时钟。
//
// 必须循环而非只重放一次：仿真末尾若遇长存储故障，一条消息可能在首次
// DLQ 重放之后才耗尽取件预算进入 DLQ，单次重放会让它永久滞留。
func (e *Engine) finish() {
	const drainRounds = 12
	e.clk.AfterFunc(2*time.Minute, func() { e.drainDLQ(0, drainRounds) })
}

// drainDLQ 每轮重放所有 DLQ 并等待一个处理窗口，最多 maxRounds 轮。
func (e *Engine) drainDLQ(round, maxRounds int) {
	for _, t := range e.topics {
		for _, g := range t.Groups {
			e.brk.ReplayDLQ(t.Name, g)
		}
	}
	if round+1 >= maxRounds {
		// 最后一轮后做 GC 并停止。
		e.clk.AfterFunc(2*time.Minute, func() {
			e.brk.ForceGC()
			e.clk.AfterFunc(time.Minute, e.brk.ForceGC)
			e.clk.AfterFunc(2*time.Minute, func() { e.clk.Stop() })
		})
		return
	}
	// 等一个足以覆盖取件退避与处理的窗口，再排下一轮。
	e.clk.AfterFunc(90*time.Second, func() { e.drainDLQ(round+1, maxRounds) })
}

// Wait 阻塞到仿真结束。
func (e *Engine) Wait() { <-e.doneCh }

// Cleanup 清理磁盘文件。
func (e *Engine) Cleanup() {
	e.store.Purge()
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
}

func ioReadFull(r interface{ Read([]byte) (int, error) }, buf []byte) {
	off := 0
	for off < len(buf) {
		n, err := r.Read(buf[off:])
		off += n
		if err != nil {
			break
		}
	}
}
