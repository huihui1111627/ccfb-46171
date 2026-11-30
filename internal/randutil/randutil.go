// Package randutil 提供线程安全的确定性随机源。
//
// 仿真里多个 job goroutine 会并发取随机数（存储抖动、业务失败判定等），
// 而标准库 math/rand.Rand 不是并发安全的。SafeRand 用互斥锁包装，
// 同时保留固定种子下的确定性（同种子、同调用序列产生同结果，
// 只是并发交织不影响各自取值，因为每次取值都是原子的）。
package randutil

import (
	"math/rand"
	"sync"
)

// SafeRand 是带锁的 *rand.Rand 包装。
type SafeRand struct {
	mu  sync.Mutex
	rng *rand.Rand
}

// New 用给定种子构造安全随机源。
func New(seed int64) *SafeRand {
	return &SafeRand{rng: rand.New(rand.NewSource(seed))}
}

// Float64 返回 [0.0, 1.0) 的伪随机数。
func (s *SafeRand) Float64() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rng.Float64()
}

// Int63n 返回 [0, n) 的伪随机整数。
func (s *SafeRand) Int63n(n int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rng.Int63n(n)
}

// Intn 返回 [0, n) 的伪随机整数。
func (s *SafeRand) Intn(n int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rng.Intn(n)
}
