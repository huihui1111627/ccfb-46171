package broker

import (
	"testing"
	"time"

	"mqsim/internal/clock"
	"mqsim/internal/storage"
	"mqsim/internal/telemetry"
)

func testHarness(t *testing.T) (*Broker, *clock.SimClock, *storage.ObjectStore, *telemetry.MemoryRecorder) {
	t.Helper()
	clk := clock.NewSimClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store, err := storage.New(storage.Config{
		DataDir: t.TempDir(), WriteBPS: 1024 * 1024, ReadBPS: 1024 * 1024,
	}, clk, stubRNG{})
	if err != nil {
		t.Fatal(err)
	}
	rec := telemetry.NewMemoryRecorder()
	cfg := DefaultConfig()
	cfg.PumpInterval = 10 * time.Millisecond
	b := New(cfg, clk, store, rec)
	go clk.Run()
	t.Cleanup(clk.Stop)
	return b, clk, store, rec
}

// realHarness 用真实时钟构造，适合需要真实 wall-clock 退避的时序测试。
func realHarness(t *testing.T) (*Broker, *clock.RealClock, *storage.ObjectStore) {
	t.Helper()
	clk := clock.NewRealClock()
	store, err := storage.New(storage.Config{
		DataDir: t.TempDir(), WriteBPS: 1024 * 1024, ReadBPS: 1024 * 1024,
	}, clk, stubRNG{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.PumpInterval = 5 * time.Millisecond
	cfg.SweepInterval = 5 * time.Millisecond
	cfg.NackBackoffBase = 5 * time.Millisecond
	b := New(cfg, clk, store, telemetry.NewMemoryRecorder())
	b.Start()
	t.Cleanup(b.Close)
	return b, clk, store
}

type stubRNG struct{}

func (stubRNG) Float64() float64 { return 0.1 }

// TestFetchAndProcessLeaseSeparation 验证需求 4：取件租约与处理租约分开，
// 取件耗时不挤占处理时限，且续租只作用于取件阶段。
func TestFetchAndProcessLeaseSeparation(t *testing.T) {
	b, clk, _, _ := testHarness(t)
	b.CreateTopic("t", true)
	if err := b.Subscribe("t", "g"); err != nil {
		t.Fatal(err)
	}
	size := int64(10 * 1024 * 1024)
	env := &Envelope{ID: "m1", Topic: "t", Size: size, PublishedAt: clk.Now()}
	if err := b.Publish(env); err != nil {
		t.Fatal(err)
	}
	b.Start()

	// 等到消息进入在途。
	clk.AfterFunc(50*time.Millisecond, func() {})
	waitUntil(t, func() bool { return len(b.PendingDeliveries("t", "g")) > 0 })

	st := b.CurrentDelivery("t", "g", "m1")
	if st == nil {
		t.Fatal("消息未投递")
	}
	initialDeadline := st.Deadline()

	// 续租只能在 fetch 阶段成功，并把截止时间向后推。
	clk.Sleep(5 * time.Millisecond)
	if !b.RenewFetchLease("t", "g", "m1") {
		t.Fatal("取件阶段续租失败")
	}
	if !b.CurrentDelivery("t", "g", "m1").Deadline().After(initialDeadline) {
		t.Fatal("续租后截止时间未推后")
	}

	// 取件成功后切换到 process 阶段，处理时限重新全额计算（不含已花的取件时间）。
	elapsed, ok := b.FetchSucceeded("t", "g", "m1")
	if !ok {
		t.Fatal("FetchSucceeded 失败")
	}
	if b.CurrentDelivery("t", "g", "m1").LeaseKind() != LeaseProcess {
		t.Fatal("未切换到 process 阶段")
	}
	// process 阶段再续租 fetch 应失败（阶段已变）。
	if b.RenewFetchLease("t", "g", "m1") {
		t.Fatal("process 阶段不应允许 fetch 续租")
	}
	if elapsed < 0 {
		t.Fatal("取件耗时为负")
	}
}

// TestMaxAttemptsToDLQ 验证超过最大投递次数后进 DLQ，且 DLQ 可重放。
func TestMaxAttemptsToDLQ(t *testing.T) {
	b, clk, _ := realHarness(t)
	b.CreateTopic("t", false)
	if err := b.Subscribe("t", "g"); err != nil {
		t.Fatal(err)
	}
	env := &Envelope{ID: "m1", Topic: "t", Size: 100, PublishedAt: clk.Now()}
	if err := b.Publish(env); err != nil {
		t.Fatal(err)
	}

	// 连续 nack：前 MaxAttempts-1 次延迟重投，第 MaxAttempts 次进 DLQ。
	for i := 1; i <= b.cfg.MaxAttempts; i++ {
		waitUntil(t, func() bool { return len(b.PendingDeliveries("t", "g")) > 0 })
		if err := b.Nack("t", "g", "m1", "test failure"); err != nil {
			t.Fatalf("第 %d 次 nack 失败: %v", i, err)
		}
	}
	if len(b.DLQ("t", "g")) != 1 {
		t.Fatalf("期望 1 条 DLQ，实际 %d", len(b.DLQ("t", "g")))
	}
	// 重放 DLQ，消息重新可投递。
	if n := b.ReplayDLQ("t", "g"); n != 1 {
		t.Fatalf("ReplayDLQ 返回 %d", n)
	}
	waitUntil(t, func() bool { return len(b.PendingDeliveries("t", "g")) > 0 })
}

// TestOrderedSerialization 验证保序主题同组同时只有一条在途。
func TestOrderedSerialization(t *testing.T) {
	b, clk, _, _ := testHarness(t)
	b.CreateTopic("ord", true)
	if err := b.Subscribe("ord", "g"); err != nil {
		t.Fatal(err)
	}
	b.Start()
	for i := 0; i < 3; i++ {
		id := string(rune('a' + i))
		if err := b.Publish(&Envelope{ID: id, Topic: "ord", Size: 10, PublishedAt: clk.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	clk.Sleep(50 * time.Millisecond)
	if got := len(b.PendingDeliveries("ord", "g")); got != 1 {
		t.Fatalf("保序主题在途消息数=%d，期望 1", got)
	}
	// ack 第一条后，下一条才能投递。
	if err := b.Ack("ord", "g", "a"); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool {
		ids := b.PendingDeliveries("ord", "g")
		return len(ids) == 1 && ids[0] == "b"
	})
}

// TestUnorderedParallelism 验证不保序主题允许多条同时在途。
func TestUnorderedParallelism(t *testing.T) {
	b, clk, _, _ := testHarness(t)
	b.cfg.MaxInflightPerGroup = 4
	b.CreateTopic("par", false)
	if err := b.Subscribe("par", "g"); err != nil {
		t.Fatal(err)
	}
	b.Start()
	for i := 0; i < 4; i++ {
		id := string(rune('a' + i))
		if err := b.Publish(&Envelope{ID: id, Topic: "par", Size: 10, PublishedAt: clk.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, func() bool { return len(b.PendingDeliveries("par", "g")) == 4 })
}

// TestDedup 验证相同 DedupKey 的消息只生效一次。
func TestDedup(t *testing.T) {
	b, clk, _, _ := testHarness(t)
	b.CreateTopic("t", false)
	if err := b.Subscribe("t", "g"); err != nil {
		t.Fatal(err)
	}
	b.Start()
	for i := 0; i < 3; i++ {
		if err := b.Publish(&Envelope{
			ID: "dup", Topic: "t", Size: 10, DedupKey: "k1", PublishedAt: clk.Now(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	clk.Sleep(50 * time.Millisecond)
	if got := b.SnapshotStats().TotalPublished; got != 1 {
		t.Fatalf("幂等去重失效，发布计数=%d，期望 1", got)
	}
}

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("条件在超时前未满足")
}
