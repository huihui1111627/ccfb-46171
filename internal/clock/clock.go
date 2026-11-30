// Package clock 抽象时间来源。
//
// 仿真使用 SimClock：确定性的虚拟时间 + 多 goroutine 事件驱动。
//
// 模型：
//   - 每个定时器到期后，其回调在独立 goroutine 里执行；
//   - 时钟维护 running（正在执行 CPU/IO 的 job）与 waiting（Sleep 中、
//     其唤醒定时器已在堆里的 job）两个计数；
//   - 只要 running>0，时间绝不前进（job 可能注册新定时器）；
//   - running 归零后，时间才能跳到下一个定时器；
//   - running==0 且堆空且无等待者，仿真结束。
//
// 关键不变量：一个 job goroutine 从创建到退出，全程计入 active；
// 它在两次 Sleep 之间做的任何工作（CPU、真实磁盘 IO）期间 running>0，
// 因此时钟不会再把“工作间隙”误判成空闲而提前跳光时间。
//
// RealClock 包装标准库 time，用于真实部署，业务库只依赖 Clock 接口。
package clock

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

// Clock 是整套系统唯一的时间抽象。
type Clock interface {
	Now() time.Time
	Sleep(d time.Duration)
	SleepCtx(ctx context.Context, d time.Duration) error
	AfterFunc(d time.Duration, fn func()) *Timer
	AfterChan(d time.Duration) (<-chan struct{}, func())
	NewContext(d time.Duration) (context.Context, context.CancelFunc)
}

// Timer 是 AfterFunc 返回的定时器句柄。
type Timer struct {
	stop func() bool
}

// Stop 取消定时器，返回 false 表示已经触发或已取消。
func (t *Timer) Stop() bool { return t.stop() }

type simTimer struct {
	at      time.Time
	seq     uint64
	fn      func()
	stopped bool
	index   int
}

type timerHeap []*simTimer

func (h timerHeap) Len() int { return len(h) }
func (h timerHeap) Less(i, j int) bool {
	if h[i].at.Equal(h[j].at) {
		return h[i].seq < h[j].seq
	}
	return h[i].at.Before(h[j].at)
}
func (h timerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *timerHeap) Push(x any) {
	t := x.(*simTimer)
	t.index = len(*h)
	*h = append(*h, t)
}
func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return t
}

// SimClock 是确定性的虚拟时钟。
type SimClock struct {
	mu      sync.Mutex
	cond    *sync.Cond
	now     time.Time
	h       timerHeap
	seq     uint64
	stopped bool
	running int // 正在执行（未 Sleep）的 job goroutine 数
	waiting int // Sleep 中的 job goroutine 数（唤醒定时器必在堆中）
}

// NewSimClock 创建虚拟时钟，起始时间固定（确定性）。
func NewSimClock(start time.Time) *SimClock {
	c := &SimClock{h: timerHeap{}, now: start}
	c.cond = sync.NewCond(&c.mu)
	return c
}

func (c *SimClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *SimClock) scheduleLocked(d time.Duration, fn func()) *simTimer {
	c.seq++
	t := &simTimer{at: c.now.Add(d), seq: c.seq, fn: fn, index: -1}
	if d <= 0 {
		t.at = c.now
	}
	heap.Push(&c.h, t)
	return t
}

// AfterFunc 注册一个在虚拟时间 d 后执行的 job。
func (c *SimClock) AfterFunc(d time.Duration, fn func()) *Timer {
	c.mu.Lock()
	t := c.scheduleLocked(d, fn)
	c.cond.Broadcast()
	c.mu.Unlock()
	return &Timer{stop: func() bool { return c.stopTimer(t) }}
}

func (c *SimClock) stopTimer(t *simTimer) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.stopped || t.index < 0 {
		return false
	}
	t.stopped = true
	heap.Remove(&c.h, t.index)
	t.index = -1
	c.cond.Broadcast()
	return true
}

// beginWait 把当前 job 从 running 转为 waiting（调用方持锁）。
func (c *SimClock) beginWaitLocked() {
	c.running--
	c.waiting++
}

// endWait 唤醒后把当前 job 从 waiting 转回 running。
func (c *SimClock) endWait() {
	c.mu.Lock()
	c.waiting--
	c.running++
	c.cond.Broadcast()
	c.mu.Unlock()
}

// Sleep 阻塞虚拟时间 d。
func (c *SimClock) Sleep(d time.Duration) {
	if d <= 0 {
		return
	}
	ch := make(chan struct{})
	c.mu.Lock()
	c.beginWaitLocked()
	c.scheduleLocked(d, func() { close(ch) })
	c.cond.Broadcast()
	c.mu.Unlock()
	<-ch
	c.endWait()
}

// SleepCtx 同 Sleep，但 ctx 取消时提前返回。
func (c *SimClock) SleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	done := make(chan struct{})
	c.mu.Lock()
	c.beginWaitLocked()
	t := c.scheduleLocked(d, func() { close(done) })
	c.cond.Broadcast()
	c.mu.Unlock()

	select {
	case <-done:
		c.endWait()
		return nil
	case <-ctx.Done():
		c.stopTimer(t)
		c.endWait()
		return ctx.Err()
	}
}

// AfterChan 适配成 channel；cancel 停止底层定时器。
// 注意：调用方若提前 cancel，需自行保证后续不再等待该 channel。
func (c *SimClock) AfterChan(d time.Duration) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	t := c.AfterFunc(d, func() { close(ch) })
	return ch, func() { t.Stop() }
}

// NewContext 实现 Clock 接口。
func (c *SimClock) NewContext(d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	c.AfterFunc(d, cancel)
	return ctx, cancel
}

// Stop 终止 Run 循环。
func (c *SimClock) Stop() {
	c.mu.Lock()
	c.stopped = true
	c.cond.Broadcast()
	c.mu.Unlock()
}

// fire 在独立 goroutine 里执行一个到期定时器。
// running 计数由 Run 在派发前预增，这里退出时负责递减。
func (c *SimClock) fire(t *simTimer) {
	defer func() {
		c.mu.Lock()
		c.running--
		c.cond.Broadcast()
		c.mu.Unlock()
	}()
	t.fn()
}

// Run 驱动虚拟时间，直到 Stop 或没有任何 job（运行中与定时器均无）。
//
// 不按批次同步等待：派发后立即回到 cond.Wait，由 running 计数判断 job 是否
// 全部结束或进入 Sleep。Sleep 的 job 把自己从 running 转为 waiting 并把唤醒
// 定时器入堆，Run 因此能继续推进时间去唤醒它，不会自死锁。
func (c *SimClock) Run() {
	c.mu.Lock()
	for {
		if c.stopped {
			c.mu.Unlock()
			return
		}
		// 还有 job 在跑（含尚未首次调度的预增计数）：等它 Sleep 或结束。
		if c.running > 0 {
			c.cond.Wait()
			continue
		}
		// 没有运行中的 job。
		if len(c.h) == 0 {
			if c.waiting == 0 {
				c.mu.Unlock()
				return // 真正空闲：仿真结束
			}
			// waiting>0 却没有定时器是内部不变量被破坏，防御性等待。
			c.cond.Wait()
			continue
		}
		// 安全地把时间跳到下一个定时器，并取出所有同时到期的 job。
		c.now = c.h[0].at
		var due []*simTimer
		for len(c.h) > 0 && !c.h[0].at.After(c.now) {
			t := heap.Pop(&c.h).(*simTimer)
			t.index = -1
			if !t.stopped {
				due = append(due, t)
			}
		}
		// 预增 running，保证 goroutine 尚未启动时 Run 也不会误判空闲。
		c.running += len(due)
		c.mu.Unlock()
		for _, t := range due {
			go c.fire(t)
		}
		c.mu.Lock()
	}
}

// Pending 返回尚未触发的定时器数（诊断用）。
func (c *SimClock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.h)
}

// RealClock 包装标准库 time，用于真实部署。
type RealClock struct{}

func NewRealClock() *RealClock { return &RealClock{} }

func (RealClock) Now() time.Time        { return time.Now() }
func (RealClock) Sleep(d time.Duration) { time.Sleep(d) }

func (RealClock) SleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (RealClock) AfterFunc(d time.Duration, fn func()) *Timer {
	st := time.AfterFunc(d, fn)
	return &Timer{stop: st.Stop}
}

func (RealClock) AfterChan(d time.Duration) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	t := time.AfterFunc(d, func() { close(ch) })
	return ch, func() { t.Stop() }
}

func (RealClock) NewContext(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}
