package sim

import (
	"context"
	"errors"
	"sync"
	"time"

	"mqsim/internal/randutil"
	"mqsim/mq"
)

// simHandler 是仿真里的业务消费回调：
//   - 按消息大小模拟业务处理耗时（化验/运维/厂家处理速度不同）；
//   - 按配置概率随机失败一次，触发 nack → 退避重投；
//   - 每条被消费的消息都在这里做完整正文核对（逐块内容比对），
//     核对结果计入最终报告，任何字节错误都会被抓到。
type simHandler struct {
	group      string
	engine     *Engine
	rng        *randutil.SafeRand
	mu         sync.Mutex
	verified   map[string]bool // msgID -> 本 group 是否核对通过
	failedOnce map[string]bool // msgID -> 是否已制造过一次业务失败
}

func newSimHandler(group string, e *Engine, rng *randutil.SafeRand) *simHandler {
	return &simHandler{
		group:      group,
		engine:     e,
		rng:        rng,
		verified:   make(map[string]bool),
		failedOnce: make(map[string]bool),
	}
}

// VerifiedCount 返回该组核对通过的消息数。
func (h *simHandler) VerifiedCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, ok := range h.verified {
		if ok {
			n++
		}
	}
	return n
}

// WasVerified 报告某条消息在本组是否核对通过。
func (h *simHandler) WasVerified(msgID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.verified[msgID]
}

// Handle 实现 mq.Handler。
func (h *simHandler) Handle(ctx context.Context, msg *mq.Message) error {
	data, err := msg.ReadAll()
	if err != nil {
		return err
	}

	// 正文完整性核对：长度 + 确定性内容逐块比较。
	payloadID, known := h.engine.PayloadID(msg.ID)
	if known {
		if int64(len(data)) != msg.Size {
			return errors.New("payload size mismatch: " + msg.ID)
		}
		if !VerifyPayload(uint64(payloadID), data) {
			return errors.New("payload content corruption detected: " + msg.ID)
		}
		h.mu.Lock()
		h.verified[msg.ID] = true
		h.mu.Unlock()
	}

	// 模拟业务处理耗时：与正文大小相关，叠加组间差异（虚拟时间）。
	work := 200*time.Millisecond + time.Duration(msg.Size/(1024*1024))*h.groupCost()
	if work > 8*time.Second {
		work = 8 * time.Second
	}
	if err := h.engine.Clock().SleepCtx(ctx, work); err != nil {
		return err
	}

	// 随机业务失败：每条消息最多失败一次，保证重试后能收敛到 ack。
	h.mu.Lock()
	shouldFail := !h.failedOnce[msg.ID] && h.rng.Float64() < h.engine.cfg.HandlerErrorRate
	if shouldFail {
		h.failedOnce[msg.ID] = true
	}
	h.mu.Unlock()
	if shouldFail {
		return errors.New("simulated business processing failure")
	}
	return nil
}

// groupCost 是每个订阅组处理每 MB 的模拟耗时差异。
func (h *simHandler) groupCost() time.Duration {
	switch h.group {
	case GroupLab:
		return 400 * time.Millisecond // 化验流程最慢
	case GroupVendor:
		return 150 * time.Millisecond
	default:
		return 250 * time.Millisecond // 运维
	}
}
