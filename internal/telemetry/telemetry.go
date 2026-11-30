// Package telemetry 收集消息全生命周期事件。
//
// broker / mq 客户端只依赖这里的 Recorder 接口，仿真里接入内存实现，
// 生产部署可以换成 Prometheus / 日志后端。网页快照和自测核对用的是同一份事件流。
package telemetry

import (
	"sort"
	"sync"
	"time"
)

// 事件类型，覆盖一条消息从生产到终态的全部关键节点。
const (
	EvPublished       = "published"        // 生产方成功写入 broker
	EvPublishFailed   = "publish_failed"   // 生产方发送失败（已退避/重试）
	EvProducerCrash   = "producer_crash"   // 生产方崩溃（模拟）
	EvDelivery        = "delivery"         // broker 把消息投给某订阅组
	EvFetchStart      = "fetch_start"      // 消费方开始取外部正文
	EvFetchDone       = "fetch_done"       // 正文取回完成
	EvFetchFail       = "fetch_fail"       // 取正文失败（存储不可用等）
	EvLeaseExtended   = "lease_extended"   // 取正文期间续了取件租约
	EvAcked           = "acked"            // 消费方处理成功
	EvNacked          = "nacked"           // 消费方显式失败，进入重投
	EvRedelivered     = "redelivered"      // 租约到期重投
	EvDLQ             = "dlq"              // 进入失败队列
	EvDLQReplayed     = "dlq_replayed"     // 失败队列消息被重新投递
	EvGC              = "gc"               // 外部对象被 GC 回收
	EvStorageOutage   = "storage_outage"   // 存储进入故障窗口
	EvStorageRecover  = "storage_recover"  // 存储恢复
	EvConsumerRestart = "consumer_restart" // 消费组重启（模拟）
)

// Event 是一条不可变的生命周期事件。
type Event struct {
	VirtualTime time.Time `json:"virtualTime"`
	WallTime    time.Time `json:"wallTime"`
	Type        string    `json:"type"`
	MsgID       string    `json:"msgId,omitempty"`
	Topic       string    `json:"topic,omitempty"`
	Group       string    `json:"group,omitempty"`
	Size        int64     `json:"size,omitempty"`
	Attempt     int       `json:"attempt,omitempty"`
	Reason      string    `json:"reason,omitempty"`
	DurationMS  int64     `json:"durationMs,omitempty"`
	Detail      string    `json:"detail,omitempty"`
}

// 每条消息在每个订阅组的处理状态。
const (
	StatePending   = "pending"   // 排队中
	StateInflight  = "inflight"  // 已投递，处理中（可能正在取正文）
	StateAcked     = "acked"     // 已处理完成
	StateDLQ       = "dlq"       // 失败队列
	StateRedeliver = "redeliver" // 等待重投
)

// GroupState 是一条消息在某个订阅组下的状态视图。
type GroupState struct {
	Group        string     `json:"group"`
	State        string     `json:"state"`
	Attempts     int        `json:"attempts"`
	DeliveredAt  *time.Time `json:"deliveredAt,omitempty"`
	Deadline     *time.Time `json:"deadline,omitempty"` // 网页上展示的投递时限
	AckedAt      *time.Time `json:"ackedAt,omitempty"`
	Fetching     bool       `json:"fetching"`
	FetchMS      int64      `json:"fetchMs"`
	Redeliveries int        `json:"redeliveries"`
	RedelReasons []string   `json:"redeliverReasons,omitempty"`
	LastError    string     `json:"lastError,omitempty"`
}

// MsgRecord 是一条消息的聚合视图（网页主表用）。
type MsgRecord struct {
	ID          string       `json:"id"`
	Topic       string       `json:"topic"`
	Size        int64        `json:"size"`
	Large       bool         `json:"large"`
	StorageKey  string       `json:"storageKey,omitempty"` // 正文放在外部存储哪里；小消息为空表示内联在 broker
	Checksum    string       `json:"checksum,omitempty"`
	PublishedAt time.Time    `json:"publishedAt"`
	Groups      []GroupState `json:"groups"`
	// 生产方信息
	Producer string `json:"producer"`
}

// Recorder 是业务库依赖的遥测接口。
type Recorder interface {
	Record(ev Event)
	// SetDeadline 由 broker 在投递/续租时调用，更新网页展示的投递时限。
	SetDeadline(msgID, group string, deadline time.Time)
	// SetStorageKey 由生产方在消息落外部存储后调用。
	SetStorageKey(msgID, key, checksum string, large bool)
	// SetProducer 标记消息来源。
	SetProducer(msgID, producer string)
}

// NopRecorder 是丢弃所有聚合更新的空实现（可嵌入做最小后端）。
type NopRecorder struct{}

func (NopRecorder) Record(Event)                               {}
func (NopRecorder) SetDeadline(string, string, time.Time)      {}
func (NopRecorder) SetStorageKey(string, string, string, bool) {}
func (NopRecorder) SetProducer(string, string)                 {}

// MemoryRecorder 是线程安全的内存事件库 + 消息状态聚合。
type MemoryRecorder struct {
	mu     sync.RWMutex
	events []Event
	msgs   map[string]*MsgRecord
	order  []string // 消息 ID 的发布顺序
}

func NewMemoryRecorder() *MemoryRecorder {
	return &MemoryRecorder{msgs: make(map[string]*MsgRecord)}
}

// Record 记录事件并增量维护聚合状态。
func (r *MemoryRecorder) Record(ev Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ev.WallTime = time.Now()
	r.events = append(r.events, ev)

	if ev.MsgID == "" {
		return
	}
	rec := r.msgs[ev.MsgID]
	if rec == nil {
		rec = &MsgRecord{ID: ev.MsgID, Topic: ev.Topic, Size: ev.Size, PublishedAt: ev.VirtualTime}
		r.msgs[ev.MsgID] = rec
		r.order = append(r.order, ev.MsgID)
	} else if !r.inOrder(ev.MsgID) {
		// 惰性创建（SetStorageKey/SetProducer 早于 Publish）的 record 补登记。
		r.order = append(r.order, ev.MsgID)
	}
	if ev.Size > 0 {
		rec.Size = ev.Size
	}
	if ev.Topic != "" {
		rec.Topic = ev.Topic
	}

	switch ev.Type {
	case EvPublished:
		rec.PublishedAt = ev.VirtualTime
	case EvDelivery, EvRedelivered, EvDLQReplayed:
		gs := rec.ensureGroup(ev.Group)
		gs.Attempts++
		gs.State = StateInflight
		t := ev.VirtualTime
		gs.DeliveredAt = &t
		gs.Fetching = false
		if ev.Type == EvRedelivered {
			gs.Redeliveries++
			gs.RedelReasons = append(gs.RedelReasons, ev.Reason)
		}
	case EvFetchStart:
		gs := rec.ensureGroup(ev.Group)
		gs.Fetching = true
	case EvFetchDone:
		gs := rec.ensureGroup(ev.Group)
		gs.Fetching = false
		gs.FetchMS = ev.DurationMS
	case EvFetchFail:
		gs := rec.ensureGroup(ev.Group)
		gs.Fetching = false
		gs.LastError = ev.Detail
	case EvLeaseExtended:
		rec.ensureGroup(ev.Group)
	case EvAcked:
		gs := rec.ensureGroup(ev.Group)
		gs.State = StateAcked
		t := ev.VirtualTime
		gs.AckedAt = &t
		gs.Fetching = false
	case EvNacked:
		gs := rec.ensureGroup(ev.Group)
		gs.State = StateRedeliver
		gs.LastError = ev.Detail
	case EvDLQ:
		gs := rec.ensureGroup(ev.Group)
		gs.State = StateDLQ
		gs.LastError = ev.Detail
	}
}

// SetDeadline 由 broker 在投递时调用，更新网页展示的投递时限。
func (r *MemoryRecorder) SetDeadline(msgID, group string, deadline time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec := r.msgs[msgID]; rec != nil {
		gs := rec.ensureGroup(group)
		d := deadline
		gs.Deadline = &d
	}
}

// SetStorageKey 由生产方在消息落外部存储后调用。
// 可能早于 Publish 事件，因此 record 不存在时惰性创建。
func (r *MemoryRecorder) SetStorageKey(msgID, key, checksum string, large bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.msgs[msgID]
	if rec == nil {
		rec = &MsgRecord{ID: msgID}
		r.msgs[msgID] = rec
	}
	rec.StorageKey = key
	rec.Checksum = checksum
	rec.Large = large
}

// SetProducer 标记消息来源。同样可能早于 Publish，惰性创建。
func (r *MemoryRecorder) SetProducer(msgID, producer string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.msgs[msgID]
	if rec == nil {
		rec = &MsgRecord{ID: msgID}
		r.msgs[msgID] = rec
	}
	rec.Producer = producer
}

func (r *MemoryRecorder) inOrder(msgID string) bool {
	for _, id := range r.order {
		if id == msgID {
			return true
		}
	}
	return false
}

func (r *MsgRecord) ensureGroup(group string) *GroupState {
	for i := range r.Groups {
		if r.Groups[i].Group == group {
			return &r.Groups[i]
		}
	}
	r.Groups = append(r.Groups, GroupState{Group: group, State: StatePending})
	return &r.Groups[len(r.Groups)-1]
}

// Events 返回事件流副本。
func (r *MemoryRecorder) Events() []Event {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Event, len(r.events))
	copy(out, r.events)
	return out
}

// RecentMessages 返回最近 n 条消息的深拷贝（网页用）。
func (r *MemoryRecorder) RecentMessages(n int) []MsgRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	start := 0
	if n > 0 && len(r.order) > n {
		start = len(r.order) - n
	}
	out := make([]MsgRecord, 0, len(r.order)-start)
	for _, id := range r.order[start:] {
		rec := r.msgs[id]
		cp := *rec
		cp.Groups = append([]GroupState(nil), rec.Groups...)
		out = append(out, cp)
	}
	// 最新的在前。
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].PublishedAt.After(out[j].PublishedAt)
	})
	return out
}

// Message 返回单条消息深拷贝。
func (r *MemoryRecorder) Message(id string) (MsgRecord, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rec, ok := r.msgs[id]
	if !ok {
		return MsgRecord{}, false
	}
	cp := *rec
	cp.Groups = append([]GroupState(nil), rec.Groups...)
	return cp, true
}

// MessageCount 返回已发布消息总数。
func (r *MemoryRecorder) MessageCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.order)
}
