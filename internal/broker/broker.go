package broker

import (
	"container/heap"
	"errors"
	"time"

	"mqsim/internal/telemetry"
)

// Publish 是生产方客户端调用的入口。
//
// 幂等：相同 DedupKey 的消息（生产方崩溃恢复重发）只生效一次。
// 大消息进入队列前，凭据对应的外部对象会为每个订阅组取得引用，
// 因此后续无论延迟重投还是进 DLQ，凭据都一直可用。
func (b *Broker) Publish(env *Envelope) error {
	b.mu.Lock()
	t, ok := b.topics[env.Topic]
	if !ok {
		b.mu.Unlock()
		return errors.New("unknown topic: " + env.Topic)
	}
	if env.DedupKey != "" {
		if b.seen[env.DedupKey] {
			b.mu.Unlock()
			return nil // 幂等忽略重复发送
		}
		b.rememberDedupLocked(env.DedupKey)
	}
	if env.PublishedAt.IsZero() {
		env.PublishedAt = b.clk.Now()
	}
	b.stats.TotalPublished++
	for _, g := range t.groups {
		s := b.subs[subKey(env.Topic, g)]
		s.queue = append(s.queue, env)
		if env.IsLarge() {
			// 每个订阅组一个引用，终态时释放。
			b.store.AcquireRef(env.Ticket.StorageKey)
		}
		b.kick(s)
	}
	b.mu.Unlock()

	b.rec.Record(telemetry.Event{
		VirtualTime: b.clk.Now(),
		Type:        telemetry.EvPublished,
		MsgID:       env.ID,
		Topic:       env.Topic,
		Size:        env.Size,
		Detail:      env.ProducerID,
	})
	return nil
}

func (b *Broker) rememberDedupLocked(key string) {
	b.seen[key] = true
	b.seenRing = append(b.seenRing, key)
	if len(b.seenRing) > b.cfg.DedupWindowSize {
		drop := b.seenRing[0]
		b.seenRing = b.seenRing[1:]
		delete(b.seen, drop)
	}
}

// FetchLease 返回取正文阶段的租约时长（按正文大小放宽）。
func (b *Broker) FetchLease(size int64) time.Duration {
	return b.cfg.FetchLeaseBase + time.Duration(size/(1024*1024))*b.cfg.FetchLeasePerMB
}

// ProcessLease 返回业务处理阶段的租约时长（按正文大小放宽）。
func (b *Broker) ProcessLease(size int64) time.Duration {
	return b.cfg.ProcessLeaseBase + time.Duration(size/(1024*1024))*b.cfg.ProcessLeasePerMB
}

// pump 是某个订阅组的一次扫描（由虚拟时钟周期派发）。
// 它搬运到期的延迟重投，再按保序/并发规则投递队列消息。
// 泵是常驻的：只要订阅未关闭，就按固定间隔自我续期，绝不会因为某轮
// “没有可见工作”而停摆（处理完在途消息后仍会被下一轮重新唤醒）。
func (b *Broker) pump(s *subscription) {
	b.mu.Lock()
	if b.closed || s.closed {
		s.pumpScheduled = false
		b.mu.Unlock()
		return
	}
	s.pumpScheduled = false
	topic := s.topic
	notified := b.moveDueDelaysLocked(s)
	dispatched := b.tryDispatchLocked(topic, s)
	notified = append(notified, dispatched...)
	// 常驻续期：固定间隔，保证延迟重投到期与新消息都能被及时扫描。
	b.kick(s)
	hook := b.onDelivery
	b.mu.Unlock()

	// 锁外通知消费方，避免重入死锁。
	for _, g := range dedupGroups(notified) {
		if hook != nil {
			hook(topic, g)
		}
	}
}

func dedupGroups(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := in[:0]
	for _, g := range in {
		if !seen[g] {
			seen[g] = true
			out = append(out, g)
		}
	}
	return out
}

// moveDueDelaysLocked 把到期的延迟重投消息搬回队列头部。
// 返回刚搬入的消息所属订阅组（恒为当前 s.group），用于通知。
func (b *Broker) moveDueDelaysLocked(s *subscription) []string {
	now := b.clk.Now()
	var moved bool
	for len(s.delays) > 0 && !s.delays[0].readyAt.After(now) {
		it := heap.Pop(&s.delays).(*delayedItem)
		b.stats.DelayedMessages--
		// 标记重投，tryDispatch 投递时据此发 EvRedelivered。
		s.redelivering[it.env.ID] = true
		if it.reason != "" {
			s.redeliverReason[it.env.ID] = it.reason
		}
		// 放回队列头部：延迟重投优先于新来的消息，避免无限饿死。
		s.queue = append([]*Envelope{it.env}, s.queue...)
		moved = true
	}
	if moved {
		return []string{s.group}
	}
	return nil
}

// tryDispatchLocked 按保序/并发规则把队列消息转成在途。
// 返回本次实际投递到的订阅组列表（锁外通知用）。
func (b *Broker) tryDispatchLocked(topic string, s *subscription) []string {
	var dispatched []string
	for len(s.queue) > 0 {
		if len(s.inflight) >= b.cfg.MaxInflightPerGroup {
			return dispatched
		}
		env := s.queue[0]
		// 保序主题：本订阅组内只允许队首一条在途，后面的小消息必须等它处理完。
		if s.ordered && len(s.inflight) > 0 {
			return dispatched
		}
		s.queue = s.queue[1:]

		// 尝试次数跨重投保留：首次投递为 1，重投沿用 attempts 表。
		attempt := s.attempts[env.ID] + 1
		s.attempts[env.ID] = attempt
		// 是否为重投：延迟堆搬回的消息带 redeliver 标记。
		isRedeliver := s.redelivering[env.ID]
		delete(s.redelivering, env.ID)
		st := &inflightState{
			env:           env,
			attempt:       attempt,
			leaseKind:     LeaseFetch,
			deadline:      b.clk.Now().Add(b.FetchLease(env.Size)),
			startedAt:     b.clk.Now(),
			fetching:      true,
			fetchAttempts: 0,
		}
		s.inflight[env.ID] = st
		b.stats.InflightMessages++

		evType := telemetry.EvDelivery
		if isRedeliver {
			evType = telemetry.EvRedelivered
			b.stats.TotalRedelivered++
		}
		b.rec.Record(telemetry.Event{
			VirtualTime: b.clk.Now(),
			Type:        evType,
			MsgID:       env.ID,
			Topic:       topic,
			Group:       s.group,
			Size:        env.Size,
			Attempt:     attempt,
			Reason:      s.redeliverReason[env.ID],
		})
		delete(s.redeliverReason, env.ID)
		b.rec.SetDeadline(env.ID, s.group, st.deadline)
		dispatched = append(dispatched, s.group)
	}
	return dispatched
}

// CurrentDelivery 供消费方客户端查询一条在途消息（非阻塞）。
func (b *Broker) CurrentDelivery(topic, group, msgID string) *inflightState {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		return nil
	}
	return s.inflight[msgID]
}

// Env 返回在途消息的信封（inflightState 是内部类型，通过方法暴露数据）。
func (st *inflightState) Env() *Envelope { return st.env }

// Attempt 返回当前投递尝试次数。
func (st *inflightState) Attempt() int { return st.attempt }

// Deadline 返回当前租约截止时刻。
func (st *inflightState) Deadline() time.Time { return st.deadline }

// LeaseKind 返回当前租约阶段（fetch / process）。
func (st *inflightState) LeaseKind() string { return st.leaseKind }

// PendingDeliveries 返回某订阅组当前全部在途消息 ID。
func (b *Broker) PendingDeliveries(topic, group string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		return nil
	}
	out := make([]string, 0, len(s.inflight))
	for id := range s.inflight {
		out = append(out, id)
	}
	return out
}

// RenewFetchLease 取正文期间续租。返回 false 表示该投递已不存在。
// 关键性质：取正文慢只会续租，绝不会因为取件耗时被判处理超时。
func (b *Broker) RenewFetchLease(topic, group, msgID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		return false
	}
	st, ok := s.inflight[msgID]
	if !ok || st.leaseKind != LeaseFetch {
		return false
	}
	st.deadline = b.clk.Now().Add(b.FetchLease(st.env.Size))
	b.rec.SetDeadline(msgID, group, st.deadline)
	b.rec.Record(telemetry.Event{
		VirtualTime: b.clk.Now(),
		Type:        telemetry.EvLeaseExtended,
		MsgID:       msgID,
		Topic:       topic,
		Group:       group,
	})
	return true
}

// FetchSucceeded 正文取回完成：租约从 fetch 切到 process，处理时限重新全额计算。
func (b *Broker) FetchSucceeded(topic, group, msgID string) (time.Duration, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		return 0, false
	}
	st, ok := s.inflight[msgID]
	if !ok {
		return 0, false
	}
	st.leaseKind = LeaseProcess
	st.fetching = false
	st.deadline = b.clk.Now().Add(b.ProcessLease(st.env.Size))
	b.rec.SetDeadline(msgID, group, st.deadline)
	return b.clk.Now().Sub(st.startedAt), true
}

// NoteFetchAttempt 记录一次取正文尝试（含失败）。
func (b *Broker) NoteFetchAttempt(topic, group, msgID string, failed bool, detail string) {
	b.mu.Lock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		b.mu.Unlock()
		return
	}
	st, ok := s.inflight[msgID]
	if !ok {
		b.mu.Unlock()
		return
	}
	st.fetchAttempts++
	attempts := st.fetchAttempts
	b.mu.Unlock()

	if failed {
		b.rec.Record(telemetry.Event{
			VirtualTime: b.clk.Now(),
			Type:        telemetry.EvFetchFail,
			MsgID:       msgID,
			Topic:       topic,
			Group:       group,
			Attempt:     attempts,
			Detail:      detail,
		})
	}
}

// FetchAttempts 返回当前取件尝试次数。
func (b *Broker) FetchAttempts(topic, group, msgID string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		return 0
	}
	if st, ok := s.inflight[msgID]; ok {
		return st.fetchAttempts
	}
	return 0
}

// Ack 消费方处理成功。终态：释放外部存储引用。
func (b *Broker) Ack(topic, group, msgID string) error {
	b.mu.Lock()
	s, st, err := b.lookupInflight(topic, group, msgID)
	if err != nil {
		b.mu.Unlock()
		return err
	}
	env := st.env
	delete(s.inflight, msgID)
	delete(s.attempts, msgID)
	b.stats.InflightMessages--
	b.stats.TotalAcked++
	if env.IsLarge() {
		b.store.ReleaseRef(env.Ticket.StorageKey)
	}
	b.kick(s)
	b.mu.Unlock()

	b.rec.Record(telemetry.Event{
		VirtualTime: b.clk.Now(),
		Type:        telemetry.EvAcked,
		MsgID:       msgID,
		Topic:       topic,
		Group:       group,
		Size:        env.Size,
		Attempt:     st.attempt,
	})
	return nil
}

// Nack 消费方显式失败：退避后重投，超过最大次数进 DLQ。
func (b *Broker) Nack(topic, group, msgID, detail string) error {
	b.mu.Lock()
	s, st, err := b.lookupInflight(topic, group, msgID)
	if err != nil {
		b.mu.Unlock()
		return err
	}
	env := st.env
	attempt := st.attempt
	delete(s.inflight, msgID)
	b.stats.InflightMessages--
	b.mu.Unlock()

	b.rec.Record(telemetry.Event{
		VirtualTime: b.clk.Now(),
		Type:        telemetry.EvNacked,
		MsgID:       msgID,
		Topic:       topic,
		Group:       group,
		Detail:      detail,
		Attempt:     attempt,
	})
	b.requeueOrDLQ(topic, s, env, attempt, ReasonNack, detail)
	return nil
}

// requeueOrDLQ 决定失败消息是延迟重投还是进失败队列。
// 无论走哪条路，外部对象引用都保持有效（DLQ 条目同样持有引用）。
func (b *Broker) requeueOrDLQ(topic string, s *subscription, env *Envelope, attempt int, reason, detail string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if attempt >= b.cfg.MaxAttempts {
		s.dlq = append(s.dlq, &dlqEntry{
			env: env, attempt: attempt, reason: reason, at: b.clk.Now(),
		})
		delete(s.attempts, env.ID)
		b.stats.TotalDLQ++
		b.stats.DLQMessages++
		// 引用不释放：DLQ 期间凭据必须仍然能用（需求 2）。
		b.rec.Record(telemetry.Event{
			VirtualTime: b.clk.Now(),
			Type:        telemetry.EvDLQ,
			MsgID:       env.ID,
			Topic:       topic,
			Group:       s.group,
			Detail:      reason + ": " + detail,
			Attempt:     attempt,
		})
		return
	}
	b.delayLocked(s, env, attempt, reason, b.cfg.NackBackoffBase)
	b.kick(s)
}

func (b *Broker) delayLocked(s *subscription, env *Envelope, attempt int, reason string, base time.Duration) {
	b.delaySeq++
	// 指数退避，带确定性上界。
	backoff := base
	for i := 1; i < attempt; i++ {
		backoff *= 2
	}
	if backoff > 10*time.Minute {
		backoff = 10 * time.Minute
	}
	heap.Push(&s.delays, &delayedItem{
		env:     env,
		group:   s.group,
		readyAt: b.clk.Now().Add(backoff),
		reason:  reason,
		attempt: attempt,
		seq:     b.delaySeq,
	})
	b.stats.DelayedMessages++
}

func (b *Broker) lookupInflight(topic, group, msgID string) (*subscription, *inflightState, error) {
	s := b.subs[subKey(topic, group)]
	if s == nil || s.closed {
		return nil, nil, ErrClosed
	}
	st, ok := s.inflight[msgID]
	if !ok {
		return nil, nil, errors.New("delivery not found or already settled: " + msgID)
	}
	return s, st, nil
}

// sweepLeases 周期扫描：租约到期的在途消息按阶段分别处理。
func (b *Broker) sweepLeases() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	now := b.clk.Now()
	type expired struct {
		topic string
		s     *subscription
		st    *inflightState
	}
	var exs []expired
	for topic, t := range b.topics {
		for _, g := range t.groups {
			s := b.subs[subKey(topic, g)]
			if s == nil || s.closed {
				continue
			}
			for _, st := range s.inflight {
				if st.deadline.After(now) {
					continue
				}
				exs = append(exs, expired{topic: topic, s: s, st: st})
			}
		}
	}
	b.mu.Unlock()

	for _, ex := range exs {
		b.handleExpired(ex.topic, ex.s, ex.st)
	}
}

// handleExpired 处理租约到期。
//
// fetch 阶段到期：消费方在取正文且没及时续租。正常路径下客户端自动续租，
// 因此自测会核对没有任何重投原因是“取正文慢”（慢取件都被续租覆盖）。
func (b *Broker) handleExpired(topic string, s *subscription, st *inflightState) {
	env := st.env
	reason := ReasonProcessLease
	if st.leaseKind == LeaseFetch {
		reason = ReasonFetchLease
	}
	b.mu.Lock()
	if _, ok := s.inflight[env.ID]; !ok {
		b.mu.Unlock()
		return // 已被并发处理
	}
	delete(s.inflight, env.ID)
	b.stats.InflightMessages--
	attempt := st.attempt
	// 重投事件与计数统一在 tryDispatch 实际投递时记录，这里只入延迟堆。
	b.delayLocked(s, env, attempt, reason, b.cfg.LeaseBackoffBase)
	b.kick(s)
	b.mu.Unlock()
}

// RequeueExpired 供消费方重启场景调用：把未确认的在途消息立即重投。
func (b *Broker) RequeueExpired(topic, group string) int {
	b.mu.Lock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		b.mu.Unlock()
		return 0
	}
	var ids []string
	for id := range s.inflight {
		ids = append(ids, id)
	}
	b.mu.Unlock()

	n := 0
	for _, id := range ids {
		b.mu.Lock()
		st, ok := s.inflight[id]
		if !ok {
			b.mu.Unlock()
			continue
		}
		env := st.env
		attempt := st.attempt
		delete(s.inflight, id)
		b.stats.InflightMessages--
		b.delaySeq++
		// 重投事件与计数统一在 tryDispatch 实际投递时记录。
		heap.Push(&s.delays, &delayedItem{
			env: env, group: group, readyAt: b.clk.Now(),
			reason: "consumer_restart", attempt: attempt, seq: b.delaySeq,
		})
		b.stats.DelayedMessages++
		b.kick(s)
		b.mu.Unlock()
		n++
	}
	return n
}

// ReplayDLQ 重新投递失败队列里的消息（仿真收尾 / 运维干预）。
func (b *Broker) ReplayDLQ(topic, group string) int {
	b.mu.Lock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		b.mu.Unlock()
		return 0
	}
	entries := s.dlq
	s.dlq = nil
	b.stats.DLQMessages -= len(entries)
	b.mu.Unlock()

	n := 0
	for _, e := range entries {
		b.mu.Lock()
		// 重置尝试次数，给一次全新机会；引用继续持有，直到 ack。
		delete(s.attempts, e.env.ID)
		b.delaySeq++
		heap.Push(&s.delays, &delayedItem{
			env: e.env, group: group, readyAt: b.clk.Now(),
			reason: "dlq_replay", attempt: 0, seq: b.delaySeq,
		})
		b.stats.DelayedMessages++
		b.kick(s)
		b.mu.Unlock()
		b.rec.Record(telemetry.Event{
			VirtualTime: b.clk.Now(),
			Type:        telemetry.EvDLQReplayed,
			MsgID:       e.env.ID,
			Topic:       topic,
			Group:       group,
		})
		n++
	}
	return n
}

// DLQ 返回失败队列快照。
func (b *Broker) DLQ(topic, group string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		return nil
	}
	out := make([]string, 0, len(s.dlq))
	for _, e := range s.dlq {
		out = append(out, e.env.ID)
	}
	return out
}

// CloseGroup 暂停某订阅组（模拟消费方下线）。
func (b *Broker) CloseGroup(topic, group string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if s := b.subs[subKey(topic, group)]; s != nil {
		s.closed = true
	}
}

// OpenGroup 恢复订阅组并触发重新扫描。
func (b *Broker) OpenGroup(topic, group string) {
	b.mu.Lock()
	s := b.subs[subKey(topic, group)]
	if s == nil {
		b.mu.Unlock()
		return
	}
	s.closed = false
	b.kick(s)
	b.mu.Unlock()
}

// runGC 周期回收“所有订阅组都已终态”的外部对象。
func (b *Broker) runGC() {
	reclaimed := b.store.RunGC()
	if reclaimed > 0 {
		b.rec.Record(telemetry.Event{
			VirtualTime: b.clk.Now(),
			Type:        telemetry.EvGC,
			Detail:      "reclaimed bytes",
			DurationMS:  reclaimed,
		})
	}
}

// ForceGC 立即执行一轮外部存储 GC（仿真收尾/运维接口用）。
func (b *Broker) ForceGC() { b.runGC() }

// Start 注册周期性的租约扫描与 GC job（协作式事件循环，非常驻 goroutine）。
func (b *Broker) Start() {
	b.scheduleSweeper()
	b.scheduleGC()
	// 为每个已存在的订阅挂一个初始扫描。
	b.mu.Lock()
	for _, s := range b.subs {
		b.kick(s)
	}
	b.mu.Unlock()
}

func (b *Broker) scheduleSweeper() {
	b.clk.AfterFunc(b.cfg.SweepInterval, func() {
		if b.isClosed() {
			return
		}
		b.sweepLeases()
		b.scheduleSweeper() // 自我续期，形成周期任务。
	})
}

func (b *Broker) scheduleGC() {
	b.clk.AfterFunc(b.cfg.GCInterval, func() {
		if b.isClosed() {
			return
		}
		b.runGC()
		b.scheduleGC()
	})
}

// isClosed 线程安全地读取关闭标志。
func (b *Broker) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

// Close 标记关闭（协作式模型下没有常驻 goroutine 需要回收）。
func (b *Broker) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	close(b.closeCh)
	b.mu.Unlock()
}

// SnapshotStats 返回计数快照。
func (b *Broker) SnapshotStats() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.stats
	st.Topics = len(b.topics)
	for _, s := range b.subs {
		st.Subscriptions++
		st.QueuedMessages += len(s.queue)
		st.DelayedMessages += len(s.delays)
	}
	return st
}

// TopicView 是网页用的主题/订阅视图。
type TopicView struct {
	Name    string   `json:"name"`
	Ordered bool     `json:"ordered"`
	Groups  []string `json:"groups"`
}

// TopicViews 返回主题配置视图。
func (b *Broker) TopicViews() []TopicView {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]TopicView, 0, len(b.topics))
	for name, t := range b.topics {
		out = append(out, TopicView{Name: name, Ordered: t.ordered, Groups: append([]string(nil), t.groups...)})
	}
	return out
}
