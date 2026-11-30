package mq

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"sync"
	"time"

	"mqsim/internal/broker"
	"mqsim/internal/clock"
	"mqsim/internal/storage"
	"mqsim/internal/telemetry"
)

// ConsumerConfig 配置消费方。
type ConsumerConfig struct {
	ID string
}

// subscriptionHandle 是一个“主题 × 组 × Handler”的登记。
type subscriptionHandle struct {
	topic   string
	group   string
	handler Handler
}

// inflightJob 跟踪一条消息当前代际的处理。
type inflightJob struct {
	generation int
	ctxVal     context.Context
	cancel     context.CancelFunc
}

// ctx 返回该代际绑定的 context（Restart 时被取消）。
func (j *inflightJob) ctx() context.Context { return j.ctxVal }

// Consumer 是消费方客户端。一个 Consumer 承载多个订阅，全部事件驱动：
// broker 投递后通过 Notify 唤醒，处理步骤作为虚拟时钟 job 执行。
//
// 每条消息带“代际(generation)”：重启或重投会让代际 +1，旧 job 醒来后
// 发现代际失效就静默退出，绝不会去 Ack/Nack 已经属于新一代的投递，
// 从机制上杜绝重复处理与幽灵确认。
type Consumer struct {
	cfg   ConsumerConfig
	brk   *broker.Broker
	store *storage.ObjectStore
	clk   clock.Clock
	rec   telemetry.Recorder

	mu      sync.Mutex
	handles map[string]*subscriptionHandle // key: topic
	jobs    map[string]*inflightJob        // key: msgID
	stopped bool
}

// NewConsumer 构造消费方。
func NewConsumer(cfg ConsumerConfig, brk *broker.Broker, store *storage.ObjectStore,
	clk clock.Clock, rec telemetry.Recorder) *Consumer {
	return &Consumer{
		cfg:     cfg,
		brk:     brk,
		store:   store,
		clk:     clk,
		rec:     rec,
		handles: make(map[string]*subscriptionHandle),
		jobs:    make(map[string]*inflightJob),
	}
}

// Subscribe 注册一个订阅。真正的处理由 Notify 触发。
func (c *Consumer) Subscribe(topic, group string, h Handler) error {
	if err := c.brk.Subscribe(topic, group); err != nil {
		return err
	}
	c.mu.Lock()
	c.handles[topic] = &subscriptionHandle{topic: topic, group: group, handler: h}
	c.mu.Unlock()
	return nil
}

// Notify 由 broker 投递回调驱动，扫描在途消息，为没有当前代际 job 的消息启动处理。
func (c *Consumer) Notify() {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	handles := make([]*subscriptionHandle, 0, len(c.handles))
	for _, h := range c.handles {
		handles = append(handles, h)
	}
	c.mu.Unlock()

	for _, sh := range handles {
		ids := c.brk.PendingDeliveries(sh.topic, sh.group)
		for _, id := range ids {
			if c.startIfNew(sh, id) {
				handle := sh
				msgID := id
				c.clk.AfterFunc(0, func() { c.runOne(handle, msgID) })
			}
		}
	}
}

// startIfNew 为消息登记一个新代际的 job；已存在则返回 false。
func (c *Consumer) startIfNew(_ *subscriptionHandle, msgID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return false
	}
	if _, ok := c.jobs[msgID]; ok {
		return false
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.jobs[msgID] = &inflightJob{generation: 1, ctxVal: ctx, cancel: cancel}
	return true
}

// generation 返回消息当前代际；不存在返回 0。
func (c *Consumer) generation(msgID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if j, ok := c.jobs[msgID]; ok {
		return j.generation
	}
	return 0
}

// runOne 是单条消息的完整处理 job。
func (c *Consumer) runOne(sh *subscriptionHandle, msgID string) {
	gen := c.generation(msgID)
	st := c.brk.CurrentDelivery(sh.topic, sh.group, msgID)
	if st == nil {
		c.removeJob(msgID, gen)
		return
	}
	env := st.Env()

	// 第一步：透明取回正文（含存储故障退避重试与续租）。
	msg, err := c.materialize(sh, env, gen)
	if err != nil {
		if c.isCurrent(msgID, gen) {
			c.handleFetchFailure(sh, env, err)
			c.removeJob(msgID, gen)
		}
		return
	}
	if !c.isCurrent(msgID, gen) {
		if msg.cleanup != nil {
			msg.cleanup()
		}
		return
	}

	// 第二步：正文就位，租约切到 process，处理时限重新全额计算。
	fetchMS, ok := c.brk.FetchSucceeded(sh.topic, sh.group, msgID)
	if !ok {
		c.removeJob(msgID, gen)
		return
	}
	c.rec.Record(telemetry.Event{
		VirtualTime: c.clk.Now(),
		Type:        telemetry.EvFetchDone,
		MsgID:       msgID,
		Topic:       sh.topic,
		Group:       sh.group,
		Size:        env.Size,
		DurationMS:  fetchMS.Milliseconds(),
	})

	// 第三步：业务处理。
	ctx, cancel := c.contextOf(msgID)
	defer cancel()
	herr := sh.handler.Handle(ctx, msg)
	if msg.cleanup != nil {
		msg.cleanup()
	}
	if !c.isCurrent(msgID, gen) {
		return // 已被重启/重投取代，旧 job 不得确认
	}

	if herr != nil {
		if err := c.brk.Nack(sh.topic, sh.group, msgID, herr.Error()); err != nil {
			_ = err
		}
		c.removeJob(msgID, gen)
		// nack 后消息进入延迟堆，到期重新投递，下一轮 Notify 会以新代际启动。
		return
	}
	if err := c.brk.Ack(sh.topic, sh.group, msgID); err != nil {
		_ = err
	}
	c.removeJob(msgID, gen)
}

func (c *Consumer) isCurrent(msgID string, gen int) bool {
	return c.generation(msgID) == gen
}

func (c *Consumer) removeJob(msgID string, gen int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if j, ok := c.jobs[msgID]; ok && j.generation == gen {
		delete(c.jobs, msgID)
	}
}

func (c *Consumer) contextOf(msgID string) (context.Context, context.CancelFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if j, ok := c.jobs[msgID]; ok {
		// 复用代际登记的 ctx；返回一个 no-op cancel，真正取消由 Restart 触发。
		return j.ctx(), func() {}
	}
	return context.WithCancel(context.Background())
}

// materialize 把消息正文准备成业务可读的 Message，对业务完全透明。
func (c *Consumer) materialize(sh *subscriptionHandle, env *broker.Envelope, gen int) (*Message, error) {
	if !env.IsLarge() {
		return &Message{
			ID: env.ID, Topic: env.Topic, Group: sh.group,
			Size: env.Size, Large: false, msg: env, body: env.Payload,
		}, nil
	}

	c.rec.Record(telemetry.Event{
		VirtualTime: c.clk.Now(),
		Type:        telemetry.EvFetchStart,
		MsgID:       env.ID,
		Topic:       sh.topic,
		Group:       sh.group,
		Size:        env.Size,
	})

	// 取件期间持续续租：周期性续租 job，代际失效即停止。
	stop := make(chan struct{})
	var renewTimer *clock.Timer
	var scheduleRenew func()
	scheduleRenew = func() {
		renewTimer = c.clk.AfterFunc(c.brkRenewInterval(), func() {
			select {
			case <-stop:
				return
			default:
			}
			if c.isCurrent(env.ID, gen) && c.brk.RenewFetchLease(sh.topic, sh.group, env.ID) {
				scheduleRenew()
			}
		})
	}
	scheduleRenew()
	defer func() {
		close(stop)
		if renewTimer != nil {
			renewTimer.Stop()
		}
	}()

	data, err := c.fetchWithRetry(sh, env, gen)
	if err != nil {
		return nil, err
	}
	return &Message{
		ID: env.ID, Topic: env.Topic, Group: sh.group,
		Size: env.Size, Large: true, msg: env, body: data,
	}, nil
}

func (c *Consumer) brkRenewInterval() time.Duration {
	return 10 * time.Second // 显著小于取件租约 30s 基数
}

// fetchWithRetry 在存储不可用时退避重试，重试期间续租循环保持租约有效。
// 每次循环顶部检查代际，重启后旧 job 在下一个唤醒点立即退出。
//
// 退避直接用时钟 Sleep（同步让出虚拟时间），不额外创建定时器 channel，
// 避免海量消息同时退避时定时器堆积。
func (c *Consumer) fetchWithRetry(sh *subscriptionHandle, env *broker.Envelope, gen int) ([]byte, error) {
	backoff := fetchBackoffBase
	var lastErr error
	for attempt := 1; attempt <= maxFetchAttempts; attempt++ {
		if !c.isCurrent(env.ID, gen) {
			return nil, errStaleGeneration
		}
		rc, size, checksum, err := c.store.Get(env.Ticket.StorageKey)
		if err == nil {
			h := sha256.New()
			data, copyErr := io.ReadAll(io.TeeReader(rc, h))
			rc.Close()
			if copyErr != nil {
				lastErr = copyErr
				c.brk.NoteFetchAttempt(sh.topic, sh.group, env.ID, true, copyErr.Error())
			} else if size != env.Ticket.Size || hex.EncodeToString(h.Sum(nil)) != checksum {
				lastErr = storage.ErrChecksum
				c.brk.NoteFetchAttempt(sh.topic, sh.group, env.ID, true, "checksum mismatch")
			} else {
				c.brk.NoteFetchAttempt(sh.topic, sh.group, env.ID, false, "")
				return data, nil
			}
		} else {
			lastErr = err
			c.brk.NoteFetchAttempt(sh.topic, sh.group, env.ID, true, err.Error())
		}
		// 同步退避：当前 job goroutine 睡虚拟时间，续租 job 由时钟在别的
		// goroutine 到期执行，互不阻塞。
		c.clk.Sleep(backoff)
		backoff *= 2
		if backoff > fetchBackoffMax {
			backoff = fetchBackoffMax
		}
	}
	return nil, lastErr
}

// handleFetchFailure 取件预算耗尽：通过 nack 走 broker 重试/DLQ 状态机。
func (c *Consumer) handleFetchFailure(sh *subscriptionHandle, env *broker.Envelope, err error) {
	if err == errStaleGeneration {
		return
	}
	c.rec.Record(telemetry.Event{
		VirtualTime: c.clk.Now(),
		Type:        telemetry.EvFetchFail,
		MsgID:       env.ID,
		Topic:       sh.topic,
		Group:       sh.group,
		Detail:      broker.ReasonFetchBudget + ": " + err.Error(),
	})
	for i := c.brk.FetchAttempts(sh.topic, sh.group, env.ID); i < maxFetchAttempts; i++ {
		c.brk.NoteFetchAttempt(sh.topic, sh.group, env.ID, true, err.Error())
	}
	_ = c.brk.Nack(sh.topic, sh.group, env.ID, broker.ReasonFetchBudget+": "+err.Error())
}

// Restart 模拟消费方崩溃后重启：作废所有在途 job 的代际并取消其 context，
// broker 立即重投，再以新代际重新认领。旧 job 醒来因代际失效而静默退出。
func (c *Consumer) Restart() {
	c.mu.Lock()
	handles := make([]*subscriptionHandle, 0, len(c.handles))
	for _, h := range c.handles {
		handles = append(handles, h)
	}
	// 取消并清空所有当前 job。旧 job 之后查 generation 得到 0，与自身 gen 不符，退出。
	for _, j := range c.jobs {
		j.cancel()
	}
	c.jobs = make(map[string]*inflightJob)
	c.mu.Unlock()

	for _, sh := range handles {
		c.brk.RequeueExpired(sh.topic, sh.group)
	}
	c.rec.Record(telemetry.Event{
		VirtualTime: c.clk.Now(), Type: telemetry.EvConsumerRestart, Detail: c.cfg.ID,
	})
	c.clk.AfterFunc(0, c.Notify)
}

// Close 停止接收新处理 job。
func (c *Consumer) Close() {
	c.mu.Lock()
	c.stopped = true
	for _, j := range c.jobs {
		j.cancel()
	}
	c.mu.Unlock()
}

// errStaleGeneration 表示当前 job 已被更新代际取代。
var errStaleGeneration = context.Canceled
