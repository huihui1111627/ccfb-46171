// Package broker 是进程内模拟的消息队列服务端。
//
// 核心能力：
//   - 主题（topic）可配置是否保序；
//   - 每个主题可被多个订阅组（group）独立消费，组间互不影响；
//   - 大消息在队列里只有一张取件凭据（TicketRef），正文不在队列内流转；
//   - 两阶段租约：取正文阶段（Fetch）与业务处理阶段（Process）分别计时，
//     取正文耗时不会挤占业务处理时限，慢取件只续期不判超时；
//   - 延迟重投堆 + 失败队列（DLQ），流转期间外部存储凭据始终有效；
//   - 周期 GC：仅当凭据在所有订阅组都走到终态、引用计数归零后才回收对象。
package broker

import (
	"errors"
	"sync"
	"time"

	"mqsim/internal/clock"
	"mqsim/internal/storage"
	"mqsim/internal/telemetry"
)

// 租约阶段。
const (
	LeaseFetch   = "fetch"   // 消费方正在取外部正文
	LeaseProcess = "process" // 正文已就位，业务处理中
)

// 重投/失败原因码。
const (
	ReasonFetchLease   = "fetch_lease_expired"
	ReasonProcessLease = "process_lease_expired"
	ReasonNack         = "consumer_nack"
	ReasonFetchBudget  = "fetch_attempts_exhausted"
)

// Config 是 broker 的可调参数。
type Config struct {
	// 投递并发度（不保序主题每个订阅组最多多少条同时在途）。
	MaxInflightPerGroup int
	// 租约与重试参数。
	FetchLeaseBase     time.Duration // 取正文租约基础值
	FetchLeasePerMB    time.Duration // 每 MB 额外租约
	FetchRenewInterval time.Duration // 取件租约续期间隔
	ProcessLeaseBase   time.Duration // 业务处理租约基础值
	ProcessLeasePerMB  time.Duration // 每 MB 额外处理时限
	MaxAttempts        int           // 最大投递次数，超过进 DLQ
	NackBackoffBase    time.Duration // 显式 nack 的退避基数
	LeaseBackoffBase   time.Duration // 租约到期重投的退避基数
	SweepInterval      time.Duration // 租约扫描间隔
	PumpInterval       time.Duration // 订阅派发泵的固定周期
	GCInterval         time.Duration // 外部存储 GC 间隔
	DedupWindowSize    int           // 幂等去重的环形窗口大小
}

// DefaultConfig 返回仿真使用的默认参数。
func DefaultConfig() Config {
	return Config{
		MaxInflightPerGroup: 4,
		FetchLeaseBase:      30 * time.Second,
		FetchLeasePerMB:     2 * time.Second,
		FetchRenewInterval:  10 * time.Second,
		ProcessLeaseBase:    30 * time.Second,
		ProcessLeasePerMB:   1 * time.Second,
		MaxAttempts:         4,
		NackBackoffBase:     20 * time.Second,
		LeaseBackoffBase:    10 * time.Second,
		SweepInterval:       1 * time.Second,
		PumpInterval:        250 * time.Millisecond,
		GCInterval:          60 * time.Second,
		DedupWindowSize:     4096,
	}
}

// TicketRef 是大消息的取件凭据（队列里实际流转的东西）。
type TicketRef struct {
	StorageKey string `json:"storageKey"`
	Size       int64  `json:"size"`
	Checksum   string `json:"checksum"`
}

// Envelope 是队列里的一条消息。大消息的 Payload 为 nil，正文看 Ticket。
type Envelope struct {
	ID          string     `json:"id"`
	Topic       string     `json:"topic"`
	ProducerID  string     `json:"producerId"`
	Payload     []byte     `json:"payload,omitempty"` // 小消息内联
	Ticket      *TicketRef `json:"ticket,omitempty"`  // 大消息凭据
	Size        int64      `json:"size"`
	PublishedAt time.Time  `json:"publishedAt"`
	// 幂等键：生产方崩溃恢复后重发同一条消息，用它去重。
	DedupKey string `json:"dedupKey"`
}

// IsLarge 报告是否走外部存储。
func (e *Envelope) IsLarge() bool { return e.Ticket != nil }

// inflightState 是一条在途消息的租约状态。
type inflightState struct {
	env       *Envelope
	attempt   int
	leaseKind string
	deadline  time.Time
	startedAt time.Time
	fetching  bool
	// fetch 阶段的独立尝试计数（存储故障下的重试，不消耗业务投递次数）。
	fetchAttempts int
}

// delayedItem 是延迟重投堆里的条目。
type delayedItem struct {
	env     *Envelope
	group   string
	readyAt time.Time
	reason  string
	attempt int
	seq     uint64
}

type delayHeap []*delayedItem

func (h delayHeap) Len() int { return len(h) }
func (h delayHeap) Less(i, j int) bool {
	if h[i].readyAt.Equal(h[j].readyAt) {
		return h[i].seq < h[j].seq
	}
	return h[i].readyAt.Before(h[j].readyAt)
}
func (h delayHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *delayHeap) Push(x any)   { *h = append(*h, x.(*delayedItem)) }
func (h *delayHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return it
}

// subscription 是一个“主题 × 订阅组”的独立消费状态。
type subscription struct {
	topic    string
	group    string
	ordered  bool
	queue    []*Envelope
	inflight map[string]*inflightState
	// attempts 记录每条消息在本订阅组已经是第几次投递，跨重投/DLQ 保留，
	// ack 或 DLQ 终态后清理。
	attempts map[string]int
	delays   delayHeap
	// redelivering / redeliverReason 标记从延迟堆回来的消息，供投递时发重投事件。
	redelivering    map[string]bool
	redeliverReason map[string]string
	dlq             []*dlqEntry
	closed          bool
	// pumpScheduled 标记是否已挂了一个扫描 job，避免重复注册。
	pumpScheduled bool
}

type dlqEntry struct {
	env     *Envelope
	attempt int
	reason  string
	at      time.Time
}

// topicMeta 记录主题级配置。
type topicMeta struct {
	ordered bool
	groups  []string // 稳定顺序，保证确定性
}

// Stats 是 broker 视角的计数（网页用）。
type Stats struct {
	Topics           int   `json:"topics"`
	Subscriptions    int   `json:"subscriptions"`
	QueuedMessages   int   `json:"queuedMessages"`
	InflightMessages int   `json:"inflightMessages"`
	DelayedMessages  int   `json:"delayedMessages"`
	DLQMessages      int   `json:"dlqMessages"`
	TotalPublished   int64 `json:"totalPublished"`
	TotalAcked       int64 `json:"totalAcked"`
	TotalRedelivered int64 `json:"totalRedelivered"`
	TotalDLQ         int64 `json:"totalDlq"`
}

// Broker 是消息队列服务端。
type Broker struct {
	cfg   Config
	clk   clock.Clock
	store *storage.ObjectStore
	rec   telemetry.Recorder

	mu       sync.Mutex
	topics   map[string]*topicMeta
	subs     map[string]*subscription // key: topic + "\x00" + group
	seen     map[string]bool          // 幂等去重窗口
	seenRing []string
	delaySeq uint64
	stats    Stats

	closeCh chan struct{}
	closed  bool

	// onDelivery 在每次尝试投递（含重投）后回调，参数为 topic/group。
	// 消费方客户端用它做事件驱动唤醒，避免轮询。
	onDelivery func(topic, group string)
}

// ErrClosed broker 已关闭。
var ErrClosed = errors.New("broker closed")

// New 构造 broker。
func New(cfg Config, clk clock.Clock, store *storage.ObjectStore, rec telemetry.Recorder) *Broker {
	return &Broker{
		cfg:     cfg,
		clk:     clk,
		store:   store,
		rec:     rec,
		topics:  make(map[string]*topicMeta),
		subs:    make(map[string]*subscription),
		seen:    make(map[string]bool),
		closeCh: make(chan struct{}),
	}
}

// SetDeliveryHook 注册投递回调（消费方事件驱动唤醒用）。
func (b *Broker) SetDeliveryHook(fn func(topic, group string)) {
	b.mu.Lock()
	b.onDelivery = fn
	b.mu.Unlock()
}

// CreateTopic 注册主题并声明是否保序；订阅组通过 Subscribe 加入。
func (b *Broker) CreateTopic(topic string, ordered bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.topics[topic]; !ok {
		b.topics[topic] = &topicMeta{ordered: ordered}
	}
}

// IsOrdered 返回主题是否保序（供客户端库与网页使用）。
func (b *Broker) IsOrdered(topic string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if t, ok := b.topics[topic]; ok {
		return t.ordered
	}
	return false
}

// Subscribe 让 group 订阅 topic。组按首次订阅顺序登记，保证确定性。
func (b *Broker) Subscribe(topic, group string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.topics[topic]
	if !ok {
		return errors.New("unknown topic: " + topic)
	}
	key := topic + "\x00" + group
	if _, exists := b.subs[key]; exists {
		return nil
	}
	for _, g := range t.groups {
		if g == group {
			return nil
		}
	}
	t.groups = append(t.groups, group)
	b.subs[key] = &subscription{
		topic:           topic,
		group:           group,
		ordered:         t.ordered,
		inflight:        make(map[string]*inflightState),
		attempts:        make(map[string]int),
		redelivering:    make(map[string]bool),
		redeliverReason: make(map[string]string),
	}
	return nil
}

// GroupsOf 返回主题的订阅组（稳定顺序副本）。
func (b *Broker) GroupsOf(topic string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.topics[topic]
	if !ok {
		return nil
	}
	return append([]string(nil), t.groups...)
}

// Topics 返回所有主题名（确定性排序由调用方处理）。
func (b *Broker) Topics() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, 0, len(b.topics))
	for name := range b.topics {
		out = append(out, name)
	}
	return out
}

func subKey(topic, group string) string { return topic + "\x00" + group }

// kick 调度一次该订阅的扫描 job（协作式事件循环，非阻塞、可合并）。
// 必须在持有 b.mu 时调用。用固定的泵间隔而非 0，避免无限自调用链。
func (b *Broker) kick(s *subscription) {
	if s.closed || s.pumpScheduled {
		return
	}
	s.pumpScheduled = true
	b.clk.AfterFunc(b.cfg.PumpInterval, func() { b.pump(s) })
}
