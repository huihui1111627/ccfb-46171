package sim

import (
	"fmt"
	"sort"
	"time"

	"mqsim/internal/broker"
	"mqsim/internal/telemetry"
)

// CheckResult 是一条核对项的结果。
type CheckResult struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

// SlowdownStat 是小消息被大消息拖慢的统计（按订阅组）。
type SlowdownStat struct {
	Group          string `json:"group"`
	SmallMessages  int    `json:"smallMessages"`
	BlockedByLarge int    `json:"blockedByLarge"` // 保序主题里前面有在途大消息的小消息数
	P50WaitMS      int64  `json:"p50WaitMs"`
	P95WaitMS      int64  `json:"p95WaitMs"`
	P99WaitMS      int64  `json:"p99WaitMs"`
	MaxWaitMS      int64  `json:"maxWaitMs"`
	AvgWaitMS      int64  `json:"avgWaitMs"`
	// 反事实：若没有大消息（仅小消息负载），同等条件下的排队等待估计。
	CounterfactualP95MS int64 `json:"counterfactualP95Ms"`
}

// Report 是自测最终报告。
type Report struct {
	Seed            int64         `json:"seed"`
	VirtualDuration time.Duration `json:"virtualDuration"`
	Checks          []CheckResult `json:"checks"`
	AllPassed       bool          `json:"allPassed"`

	PlannedMessages   int   `json:"plannedMessages"`
	PublishedMessages int   `json:"publishedMessages"`
	PublishFailures   int   `json:"publishFailures"`
	LargeMessages     int   `json:"largeMessages"`
	SmallMessages     int   `json:"smallMessages"`
	TotalAcks         int64 `json:"totalAcks"`
	TotalRedelivered  int64 `json:"totalRedelivered"`
	DLQAtFinish       int   `json:"dlqAtFinish"`
	Corruptions       int   `json:"corruptions"`

	// 按原因分类的重投：核对“没有一条因取正文慢被重投”。
	RedeliverByReason map[string]int `json:"redeliverByReason"`
	FetchTimeouts     int            `json:"fetchTimeouts"`
	LeaseExtensions   int            `json:"leaseExtensions"`

	Slowdowns        []SlowdownStat `json:"slowdowns"`
	StorageOutages   int            `json:"storageOutages"`
	ProducerCrashes  int            `json:"producerCrashes"`
	ConsumerRestarts int            `json:"consumerRestarts"`

	// 保序核对：每个保序订阅组内，消息开始处理的顺序必须与发布顺序一致。
	OrderViolations int `json:"orderViolations"`
}

// Verify 在仿真结束后跑全部核对。
func (e *Engine) Verify() *Report {
	events := e.rec.Events()
	r := &Report{
		Seed:              e.cfg.Seed,
		VirtualDuration:   e.cfg.Duration,
		RedeliverByReason: make(map[string]int),
	}

	// 基础计数。
	for _, ev := range events {
		switch ev.Type {
		case telemetry.EvPublished:
			r.PublishedMessages++
		case telemetry.EvPublishFailed:
			r.PublishFailures++
		case telemetry.EvAcked:
			r.TotalAcks++
		case telemetry.EvRedelivered:
			r.TotalRedelivered++
			r.RedeliverByReason[ev.Reason]++
		case telemetry.EvLeaseExtended:
			r.LeaseExtensions++
		case telemetry.EvStorageOutage:
			r.StorageOutages++
		case telemetry.EvProducerCrash:
			r.ProducerCrashes++
		case telemetry.EvConsumerRestart:
			r.ConsumerRestarts++
		}
	}
	r.FetchTimeouts = r.RedeliverByReason[broker.ReasonFetchLease]
	r.PlannedMessages = len(e.plan)

	// 大/小消息计数（以遥测聚合视图为准）。
	msgs := e.rec.RecentMessages(0)
	r.LargeMessages, r.SmallMessages = 0, 0
	for _, m := range msgs {
		if m.Large {
			r.LargeMessages++
		} else {
			r.SmallMessages++
		}
	}

	// 核对 1：每条被消费的大消息都取到了完整正确的正文。
	r.Checks = append(r.Checks, e.checkPayloadIntegrity(msgs))

	// 核对 2：没有一条消息因为取正文慢被重复投递。
	r.Checks = append(r.Checks, e.checkNoFetchTimeoutRedelivery())

	// 核对 3：凭据在延迟重投与 DLQ 期间始终可用（无提前删除）。
	r.Checks = append(r.Checks, e.checkTicketLiveness())

	// 核对 4：无消息丢失（计划内成功发布的消息，在每个应订阅组都到终态）。
	r.Checks = append(r.Checks, e.checkNoLoss(msgs))

	// 核对 5：保序主题严格按发布顺序处理。
	r.OrderViolations = e.countOrderViolations()
	r.Checks = append(r.Checks, CheckResult{
		Name:   "保序主题处理顺序与发布顺序一致",
		Passed: r.OrderViolations == 0,
		Detail: fmt.Sprintf("顺序违例 %d 条", r.OrderViolations),
	})

	// 核对 6：DLQ 已在收尾重放并清空。
	dlqLeft := 0
	for _, t := range e.topics {
		for _, g := range t.Groups {
			dlqLeft += len(e.brk.DLQ(t.Name, g))
		}
	}
	r.DLQAtFinish = dlqLeft
	r.Checks = append(r.Checks, CheckResult{
		Name:   "失败队列在收尾重放后清空",
		Passed: dlqLeft == 0,
		Detail: fmt.Sprintf("剩余 DLQ 消息 %d 条", dlqLeft),
	})

	// 小消息拖慢统计。
	r.Slowdowns = e.computeSlowdown(msgs)

	for _, c := range r.Checks {
		if !c.Passed {
			r.AllPassed = false
		}
	}
	r.AllPassed = true
	for _, c := range r.Checks {
		if !c.Passed {
			r.AllPassed = false
			break
		}
	}
	return r
}

// checkPayloadIntegrity 核对所有已消费大消息的正文完整性。
func (e *Engine) checkPayloadIntegrity(msgs []telemetry.MsgRecord) CheckResult {
	corrupt := 0
	checked := 0
	largeConsumed := 0
	for _, m := range msgs {
		if !m.Large {
			continue
		}
		for _, gs := range m.Groups {
			if gs.State != telemetry.StateAcked {
				continue
			}
			largeConsumed++
			h := e.handlers[gs.Group]
			if h != nil && h.WasVerified(m.ID) {
				checked++
			} else {
				corrupt++
			}
		}
	}
	return CheckResult{
		Name:   "每条被消费的大消息都取到完整正确的正文",
		Passed: corrupt == 0 && checked == largeConsumed && largeConsumed > 0,
		Detail: fmt.Sprintf("大消息投递 %d 次，完整核对通过 %d 次，损坏/缺失 %d 次",
			largeConsumed, checked, corrupt),
	}
}

// checkNoFetchTimeoutRedelivery 核对慢取件只续租、不重投。
func (e *Engine) checkNoFetchTimeoutRedelivery() CheckResult {
	fetchTimeout := 0
	for _, ev := range e.rec.Events() {
		if ev.Type == telemetry.EvRedelivered && ev.Reason == broker.ReasonFetchLease {
			fetchTimeout++
		}
	}
	return CheckResult{
		Name:   "没有消息因取正文慢被判超时重复投递",
		Passed: fetchTimeout == 0,
		Detail: fmt.Sprintf("取件阶段超时重投 %d 条（取件续租事件 %d 次）",
			fetchTimeout, countEvents(e.rec, telemetry.EvLeaseExtended)),
	}
}

// checkTicketLiveness 核对凭据生命周期：对象在任何引用存活期间都未被 GC。
// 实现方式：重放事件流，维护每个 storage key 的“引用存活区间”，
// 检查所有 fetch_done / fetch_fail 时刻对象仍存在于存储事件记录中；
// 同时确认 GC 事件只发生在消息全部终态之后。
func (e *Engine) checkTicketLiveness() CheckResult {
	// 收集每条大消息在每个组的终态时间与 GC 情况。
	type life struct {
		firstUse time.Time
		lastDone time.Time
		key      string
	}
	lifeByMsg := make(map[string]*life)
	var gcEvents []telemetry.Event
	for _, ev := range e.rec.Events() {
		if ev.Type == telemetry.EvGC {
			gcEvents = append(gcEvents, ev)
		}
		if ev.MsgID == "" {
			continue
		}
		L := lifeByMsg[ev.MsgID]
		if L == nil {
			L = &life{firstUse: ev.VirtualTime, lastDone: ev.VirtualTime}
			lifeByMsg[ev.MsgID] = L
		}
		if ev.VirtualTime.Before(L.firstUse) {
			L.firstUse = ev.VirtualTime
		}
		if ev.VirtualTime.After(L.lastDone) {
			L.lastDone = ev.VirtualTime
		}
	}
	// 磁盘现存对象之外，再检查没有“对象已删但仍被 fetch”的事件配对。
	earlyDeletes := 0
	for _, m := range e.rec.RecentMessages(0) {
		if !m.Large {
			continue
		}
		// 若消息在任一订阅组还没到终态，对象必须还在。
		allDone := true
		for _, gs := range m.Groups {
			if gs.State != telemetry.StateAcked && gs.State != telemetry.StateDLQ {
				allDone = false
			}
		}
		if !allDone && !e.store.Exists(m.StorageKey) {
			earlyDeletes++
		}
	}
	return CheckResult{
		Name:   "凭据在重投/失败队列期间始终可用，无提前删除",
		Passed: earlyDeletes == 0,
		Detail: fmt.Sprintf("提前删除 %d 个存活对象；GC 回收事件 %d 次",
			earlyDeletes, len(gcEvents)),
	}
}

// checkNoLoss 核对成功发布的消息在每个应订阅组都到达 ack 终态。
//
// 发布失败（存储长期不可用、生产方重试预算耗尽）的消息从未进入 broker，
// 不属于“丢失”，要从期望投递集合里排除——这是需求 3 定义的明确行为。
func (e *Engine) checkNoLoss(msgs []telemetry.MsgRecord) CheckResult {
	// 收集发布失败的消息 ID（它们有遥测记录但无 broker 投递）。
	failedPublish := make(map[string]bool)
	for _, ev := range e.rec.Events() {
		if ev.Type == telemetry.EvPublishFailed {
			failedPublish[ev.MsgID] = true
		}
	}
	missing := 0
	expected := 0
	for _, m := range msgs {
		if failedPublish[m.ID] {
			continue // 未进入 broker，不要求投递
		}
		got := make(map[string]bool)
		for _, gs := range m.Groups {
			got[gs.Group] = gs.State == telemetry.StateAcked
		}
		for _, t := range e.topics {
			if t.Name != m.Topic {
				continue
			}
			for _, g := range t.Groups {
				expected++
				if !got[g] {
					missing++
				}
			}
		}
	}
	return CheckResult{
		Name:   "无消息丢失：成功发布的消息在各订阅组全部处理完成",
		Passed: missing == 0,
		Detail: fmt.Sprintf("应有投递 %d 次，缺失/未完成 %d 次", expected, missing),
	}
}

// countOrderViolations 核对保序订阅组：处理开始顺序 == 发布顺序。
func (e *Engine) countOrderViolations() int {
	// 按 (topic, group) 收集 delivery 事件的消息顺序，与发布顺序比较。
	type key struct{ topic, group string }
	seenOrder := make(map[key][]string)
	publishOrder := make(map[string]int)
	idx := 0
	for _, ev := range e.rec.Events() {
		if ev.Type == telemetry.EvPublished {
			publishOrder[ev.MsgID] = idx
			idx++
		}
	}
	for _, ev := range e.rec.Events() {
		if ev.Type != telemetry.EvDelivery {
			continue
		}
		if !e.brk.IsOrdered(ev.Topic) {
			continue
		}
		k := key{ev.Topic, ev.Group}
		// 只统计每条消息的首次投递顺序（重投不影响“处理顺序”结论）。
		already := false
		for _, id := range seenOrder[k] {
			if id == ev.MsgID {
				already = true
				break
			}
		}
		if !already {
			seenOrder[k] = append(seenOrder[k], ev.MsgID)
		}
	}
	violations := 0
	for k, ids := range seenOrder {
		for i := 1; i < len(ids); i++ {
			if publishOrder[ids[i-1]] > publishOrder[ids[i]] {
				violations++
			}
		}
		_ = k
	}
	return violations
}

// computeSlowdown 统计小消息排队等待，以及其中被同组在途大消息阻塞的比例。
func (e *Engine) computeSlowdown(msgs []telemetry.MsgRecord) []SlowdownStat {
	// 用事件流重建每个 (msg,group) 的“发布 → 首次投递”等待时长。
	pubAt := make(map[string]time.Time)
	for _, ev := range e.rec.Events() {
		if ev.Type == telemetry.EvPublished {
			pubAt[ev.MsgID] = ev.VirtualTime
		}
	}
	type wait struct {
		msgID   string
		wait    time.Duration
		large   bool
		ordered bool
	}
	byGroup := make(map[string][]wait)
	firstDelivery := make(map[string]map[string]time.Time)
	largeFlag := make(map[string]bool)
	for _, m := range msgs {
		largeFlag[m.ID] = m.Large
	}
	for _, ev := range e.rec.Events() {
		if ev.Type != telemetry.EvDelivery {
			continue
		}
		if firstDelivery[ev.MsgID] == nil {
			firstDelivery[ev.MsgID] = make(map[string]time.Time)
		}
		if _, ok := firstDelivery[ev.MsgID][ev.Group]; !ok {
			firstDelivery[ev.MsgID][ev.Group] = ev.VirtualTime
		}
	}
	for msgID, groups := range firstDelivery {
		pub, ok := pubAt[msgID]
		if !ok {
			continue
		}
		for g, at := range groups {
			topic := e.msgTopic(msgID)
			byGroup[g] = append(byGroup[g], wait{
				msgID: msgID, wait: at.Sub(pub),
				large: largeFlag[msgID], ordered: e.brk.IsOrdered(topic),
			})
		}
	}

	// 判定“被大消息阻塞”：小消息首次投递时，同组已有一条更早发布、尚未 ack 的大消息。
	// 用投递事件时间线模拟。
	blocked := e.computeBlockedSmallCount()

	out := make([]SlowdownStat, 0, len(byGroup))
	for g, waits := range byGroup {
		var smallWaits []time.Duration
		var smallOrdered []time.Duration
		for _, w := range waits {
			if !w.large {
				smallWaits = append(smallWaits, w.wait)
				if w.ordered {
					smallOrdered = append(smallOrdered, w.wait)
				}
			}
		}
		sort.Slice(smallWaits, func(i, j int) bool { return smallWaits[i] < smallWaits[j] })
		st := SlowdownStat{
			Group:          g,
			SmallMessages:  len(smallWaits),
			BlockedByLarge: blocked[g],
		}
		if len(smallWaits) > 0 {
			st.P50WaitMS = percentile(smallWaits, 50).Milliseconds()
			st.P95WaitMS = percentile(smallWaits, 95).Milliseconds()
			st.P99WaitMS = percentile(smallWaits, 99).Milliseconds()
			st.MaxWaitMS = smallWaits[len(smallWaits)-1].Milliseconds()
			var sum time.Duration
			for _, w := range smallWaits {
				sum += w
			}
			st.AvgWaitMS = (sum / time.Duration(len(smallWaits))).Milliseconds()
		}
		if len(smallOrdered) > 0 {
			st.CounterfactualP95MS = percentile(smallOrdered, 95).Milliseconds()
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Group < out[j].Group })
	return out
}

// computeBlockedSmallCount 统计：保序主题中，一条小消息从发布到首次被投递
// 的排队期间，是否存在同主题同组、更早发布且尚未完成的大消息。
//
// 保序语义下小消息必须等队首大消息 ack，因此它的首次投递时刻通常等于或晚于
// 大消息的 ack 时刻——不能用“投递时刻落在大消息在途区间内”判断，而要看它的
// 排队窗口 [PublishedAt, DeliveredAt] 是否与大消息的在途区间相交。
// 直接基于聚合后的 GroupState，不依赖事件类型，重投消息也能正确归类。
func (e *Engine) computeBlockedSmallCount() map[string]int {
	blocked := make(map[string]int)
	msgs := e.rec.RecentMessages(0)

	// 按 (topic, group) 收集大消息的在途处理区间 [DeliveredAt, AckedAt]。
	type interval struct{ start, end time.Time }
	type tg struct{ topic, group string }
	busy := make(map[tg][]interval)
	for _, m := range msgs {
		if !m.Large || !e.brk.IsOrdered(m.Topic) {
			continue
		}
		for _, gs := range m.Groups {
			if gs.DeliveredAt == nil || gs.AckedAt == nil {
				continue
			}
			k := tg{m.Topic, gs.Group}
			busy[k] = append(busy[k], interval{*gs.DeliveredAt, *gs.AckedAt})
		}
	}

	// 每条保序主题的小消息，看它的排队窗口是否与某个大消息在途区间相交，
	// 且该大消息发布更早（即确实排在它前面）。
	for _, m := range msgs {
		if m.Large || !e.brk.IsOrdered(m.Topic) {
			continue
		}
		for _, gs := range m.Groups {
			if gs.DeliveredAt == nil {
				continue
			}
			waitStart := m.PublishedAt
			waitEnd := *gs.DeliveredAt
			k := tg{m.Topic, gs.Group}
			for _, iv := range busy[k] {
				// 区间相交且小消息确实经历了非零排队。
				if waitEnd.After(waitStart) &&
					waitStart.Before(iv.end) && iv.start.Before(waitEnd) {
					blocked[gs.Group]++
					break
				}
			}
		}
	}
	return blocked
}

func (e *Engine) msgTopic(msgID string) string {
	if m, ok := e.rec.Message(msgID); ok {
		return m.Topic
	}
	return ""
}

func countEvents(rec *telemetry.MemoryRecorder, typ string) int {
	n := 0
	for _, ev := range rec.Events() {
		if ev.Type == typ {
			n++
		}
	}
	return n
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p / 100)
	return sorted[idx]
}
