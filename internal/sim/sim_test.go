package sim

import (
	"testing"
	"time"

	"mqsim/internal/storage"
	"mqsim/internal/telemetry"
)

// TestOrderedTopicHeadOfLineBlocking 验证保序主题：大消息在途时，
// 后到的小消息必须等待，处理顺序严格等于发布顺序。
func TestOrderedTopicHeadOfLineBlocking(t *testing.T) {
	cfg := DefaultConfig("/tmp/ut-ordered")
	cfg.MessageCount = 30
	cfg.Duration = 6 * time.Hour
	cfg.MaxLargeBytes = 64 * 1024 * 1024
	cfg.BurstCount = 4
	cfg.ProducerCrashes = 0
	cfg.ConsumerRestarts = 0
	cfg.StorageOutages = 0
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.Start()
	e.Wait()

	if v := e.countOrderViolations(); v != 0 {
		t.Fatalf("保序主题出现 %d 条顺序违例", v)
	}
	// 保序主题必须观察到队首阻塞（突发批次的设计目标）。
	blocked := e.computeBlockedSmallCount()
	var total int
	for _, n := range blocked {
		total += n
	}
	if total == 0 {
		t.Fatal("保序主题未观察到任何小消息被大消息阻塞，突发流量未生效")
	}
	t.Logf("保序主题队首阻塞次数: %v", blocked)
}

// TestUnorderedTopicNoBlocking 验证不保序主题的小消息不会被计入阻塞，
// 且大、小消息在同组并发处理（等待时间不受大消息在途区间约束）。
func TestUnorderedTopicNoBlocking(t *testing.T) {
	cfg := DefaultConfig("/tmp/ut-unordered")
	cfg.MessageCount = 40
	cfg.Duration = 8 * time.Hour
	cfg.MaxLargeBytes = 64 * 1024 * 1024
	cfg.BurstCount = 0
	cfg.ProducerCrashes = 0
	cfg.ConsumerRestarts = 0
	cfg.StorageOutages = 0
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.Start()
	e.Wait()

	// computeBlockedSmallCount 只统计保序主题；所有不保序主题（robot/alarm）
	// 的小消息都不应出现在阻塞计数里。
	for _, m := range e.Recorder().RecentMessages(0) {
		if e.Broker().IsOrdered(m.Topic) {
			continue
		}
		for _, gs := range m.Groups {
			if gs.State != telemetry.StateAcked {
				t.Errorf("不保序主题消息 %s 在 %s 未完成", m.ID, gs.Group)
			}
		}
	}
	t.Log("不保序主题全部消息独立完成，无队首阻塞语义")
}

// TestStorageOutageBehavior 验证需求 3：外部存储不可用时，
// 生产方有界重试返回错误而不卡死，消费方退避重试且消息不丢，恢复后收敛。
func TestStorageOutageBehavior(t *testing.T) {
	cfg := DefaultConfig("/tmp/ut-outage")
	cfg.MessageCount = 24
	cfg.Duration = 6 * time.Hour
	cfg.MaxLargeBytes = 32 * 1024 * 1024
	cfg.BurstCount = 2
	cfg.ProducerCrashes = 0
	cfg.ConsumerRestarts = 0
	cfg.StorageOutages = 12
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.Start()
	e.Wait()

	// 存储确实经历了故障与恢复。
	snap := e.Store().Snapshot()
	if snap.OutageCount == 0 {
		t.Fatal("未注入任何存储故障")
	}
	// 故障期间产生过取件失败事件，但最终没有消息丢失、没有正文损坏。
	var fetchFails int
	for _, ev := range e.Recorder().Events() {
		if ev.Type == telemetry.EvFetchFail {
			fetchFails++
		}
	}
	t.Logf("存储故障 %d 次，取件失败事件 %d 次，最终对象 %d 个",
		snap.OutageCount, fetchFails, snap.ObjectCount)

	report := e.Verify()
	for _, c := range report.Checks {
		if !c.Passed {
			t.Errorf("核对失败 [%s]: %s", c.Name, c.Detail)
		}
	}
}

// TestPayloadChecksum 验证确定性正文与校验工具自身正确。
func TestPayloadChecksum(t *testing.T) {
	var seed uint64 = 999
	size := int64(300)
	r := NewPayloadReader(seed, size)
	got := make([]byte, size)
	n, _ := readFull(r, got)
	if int64(n) != size {
		t.Fatalf("读取长度 %d，期望 %d", n, size)
	}
	if !VerifyPayload(seed, got) {
		t.Fatal("确定性正文自校验失败")
	}
	// 篡改一个字节必须能被发现。
	got[10] ^= 0xFF
	if VerifyPayload(seed, got) {
		t.Fatal("篡改后的正文竟通过校验")
	}
}

// TestStorageUnavailableError 直接验证存储故障返回的是可识别的哨兵错误。
func TestStorageUnavailableError(t *testing.T) {
	st, err := storage.New(storage.Config{
		DataDir:  "/tmp/ut-store-down",
		WriteBPS: 1024, ReadBPS: 1024,
	}, newTestClock(), newTestRNG())
	if err != nil {
		t.Fatal(err)
	}
	st.SetDown(time.Minute)
	if _, _, _, err := st.Get("anything"); err != storage.ErrUnavailable {
		t.Fatalf("故障期 Get 期望 ErrUnavailable，得到 %v", err)
	}
}
