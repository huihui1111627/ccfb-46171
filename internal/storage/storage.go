// Package storage 模拟外部对象存储（如 MinIO / S3 / NAS 共享盘）。
//
// 真实对象以文件形式落在 dataDir；读写延迟按“正文大小 / 模拟带宽”计算，
// 再叠加抖动，全部走虚拟时钟，所以几百兆的消息在仿真里只消耗微秒级真实时间。
//
// 关键设计：对象删除是引用计数 + GC 显式触发的，任何还在使用凭据的投递
// 都持有引用，GC 绝不会把它删掉 —— 从机制上杜绝“消费方拿到路径时文件已删”。
package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"mqsim/internal/clock"
)

// ErrUnavailable 存储处于故障窗口时返回。
var ErrUnavailable = errors.New("object storage unavailable (simulated outage)")

// ErrNotFound 对象不存在（已被 GC 或凭据错误）。
var ErrNotFound = errors.New("storage object not found")

// ErrChecksum 下载内容校验和与凭据不符。
var ErrChecksum = errors.New("storage object checksum mismatch")

// Config 控制存储的模拟带宽与故障行为。
type Config struct {
	DataDir      string
	WriteBPS     int64   // 模拟写带宽，字节/秒
	ReadBPS      int64   // 模拟读带宽
	Jitter       float64 // 单次传输的随机抖动比例，0.25 表示 ±25%
	IOErrorRate  float64 // 非故障窗口下的随机瞬时 IO 错误概率
	SegmentLimit int64   // 磁盘占用上限（字节），超过后 Put 失败
}

// Stats 是存储占用快照（供网页展示）。
type Stats struct {
	ObjectCount  int   `json:"objectCount"`
	LiveBytes    int64 `json:"liveBytes"`    // 仍被至少一个引用持有的对象字节
	GarbageBytes int64 `json:"garbageBytes"` // 引用归零、等待 GC 的字节
	TotalBytes   int64 `json:"totalBytes"`   // 磁盘上实际字节
	SegmentLimit int64 `json:"segmentLimit"`
	Available    bool  `json:"available"`
	PutCount     int64 `json:"putCount"`
	GetCount     int64 `json:"getCount"`
	OutageCount  int64 `json:"outageCount"`
	IOErrors     int64 `json:"ioErrors"`
}

type object struct {
	key       string
	size      int64
	checksum  string
	refs      int // 引用计数：凭据每次进入队列/在途 +1，终态 -1
	garbage   bool
	createdAt time.Time
}

// RNG 是存储需要的最小随机源接口（*rand.Rand 与 randutil.SafeRand 都满足）。
type RNG interface {
	Float64() float64
}

// ObjectStore 是进程内模拟的外部文件存储。
type ObjectStore struct {
	cfg       Config
	clk       clock.Clock
	rng       RNG
	mu        sync.Mutex
	objs      map[string]*object
	available bool
	downUntil time.Time
	stats     Stats
}

// New 构造存储实例。
func New(cfg Config, clk clock.Clock, rng RNG) (*ObjectStore, error) {
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	s := &ObjectStore{
		cfg:       cfg,
		clk:       clk,
		rng:       rng,
		objs:      make(map[string]*object),
		available: true,
	}
	s.stats.Available = true
	s.stats.SegmentLimit = cfg.SegmentLimit
	return s, nil
}

// path 返回对象在磁盘上的路径（不暴露给业务库，凭据里只存 key）。
func (s *ObjectStore) path(key string) string {
	return filepath.Join(s.cfg.DataDir, key+".bin")
}

// DataPath 返回某 key 对应对象的磁盘路径（测试/运维核查用）。
func (s *ObjectStore) DataPath(key string) string { return s.path(key) }

// transferDelay 按大小和带宽计算一次传输的虚拟耗时（含抖动）。
func (s *ObjectStore) transferDelay(size int64, bps int64) time.Duration {
	if bps <= 0 || size <= 0 {
		return 0
	}
	base := float64(size) / float64(bps)
	j := 1.0 + (s.rng.Float64()*2-1)*s.cfg.Jitter
	if j < 0.25 {
		j = 0.25
	}
	return time.Duration(base * j * float64(time.Second))
}

// availabilityCheck 必须在持锁状态下调用；故障窗口到期自动恢复。
func (s *ObjectStore) availabilityCheckLocked() error {
	if !s.available {
		if s.clk.Now().Before(s.downUntil) {
			return ErrUnavailable
		}
		// 故障窗口结束，自动恢复。
		s.available = true
		s.stats.Available = true
	}
	return nil
}

// SetDown 注入一段故障窗口（测试/仿真用）。
func (s *ObjectStore) SetDown(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.available = false
	s.downUntil = s.clk.Now().Add(d)
	s.stats.Available = false
	s.stats.OutageCount++
}

// SetUp 强制恢复。
func (s *ObjectStore) SetUp() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.available = true
	s.downUntil = time.Time{}
	s.stats.Available = true
}

func (s *ObjectStore) transientIOError() bool {
	if s.cfg.IOErrorRate <= 0 {
		return false
	}
	if s.rng.Float64() < s.cfg.IOErrorRate {
		s.mu.Lock()
		s.stats.IOErrors++
		s.mu.Unlock()
		return true
	}
	return false
}

// PutResult 是上传结果。
type PutResult struct {
	Key      string
	Size     int64
	Checksum string
}

// Put 把 r 的全部内容写入外部存储，返回取件凭据所需信息。
// 存储不可用或磁盘超限返回错误，调用方自行退避重试，不会阻塞队列。
func (s *ObjectStore) Put(key string, r io.Reader, expectedChecksum string) (PutResult, error) {
	s.mu.Lock()
	if err := s.availabilityCheckLocked(); err != nil {
		s.mu.Unlock()
		return PutResult{}, err
	}
	s.mu.Unlock()

	if s.transientIOError() {
		return PutResult{}, fmt.Errorf("transient write io error: %w", ErrUnavailable)
	}

	tmp := s.path(key) + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return PutResult{}, err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), r)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return PutResult{}, err
	}
	checksum := hex.EncodeToString(h.Sum(nil))
	if expectedChecksum != "" && checksum != expectedChecksum {
		os.Remove(tmp)
		return PutResult{}, fmt.Errorf("put checksum mismatch: got %s want %s", checksum, expectedChecksum)
	}

	// 模拟上传耗时（虚拟时间）。
	s.clk.Sleep(s.transferDelay(n, s.cfg.WriteBPS))

	if err := os.Rename(tmp, s.path(key)); err != nil {
		os.Remove(tmp)
		return PutResult{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cfg.SegmentLimit > 0 && s.stats.TotalBytes+n > s.cfg.SegmentLimit {
		os.Remove(s.path(key))
		return PutResult{}, fmt.Errorf("storage segment limit %d exceeded", s.cfg.SegmentLimit)
	}
	if _, exists := s.objs[key]; exists {
		// 幂等重传（生产方崩溃恢复后重发同一条）：覆盖，保留原引用计数。
		old := s.objs[key]
		s.stats.TotalBytes += n - old.size
		old.size = n
		old.checksum = checksum
	} else {
		s.objs[key] = &object{key: key, size: n, checksum: checksum, createdAt: s.clk.Now()}
		s.stats.TotalBytes += n
	}
	s.stats.PutCount++
	return PutResult{Key: key, Size: n, Checksum: checksum}, nil
}

// Get 打开凭据对应的对象，返回 ReadCloser、大小与校验和。
// 调用方必须 Close；读取期间的耗时同样按带宽模拟。
func (s *ObjectStore) Get(key string) (io.ReadCloser, int64, string, error) {
	s.mu.Lock()
	if err := s.availabilityCheckLocked(); err != nil {
		s.mu.Unlock()
		return nil, 0, "", err
	}
	obj, ok := s.objs[key]
	if !ok || obj.garbage {
		s.mu.Unlock()
		return nil, 0, "", ErrNotFound
	}
	s.mu.Unlock()

	if s.transientIOError() {
		return nil, 0, "", fmt.Errorf("transient read io error: %w", ErrUnavailable)
	}

	f, err := os.Open(s.path(key))
	if err != nil {
		return nil, 0, "", ErrNotFound
	}
	// 模拟下载耗时（虚拟时间，不占真实 wall-clock）。
	s.clk.Sleep(s.transferDelay(obj.size, s.cfg.ReadBPS))

	s.mu.Lock()
	s.stats.GetCount++
	s.mu.Unlock()
	return f, obj.size, obj.checksum, nil
}

// AcquireRef 为凭据增加一个引用（消息进入某个订阅队列/在途时调用）。
func (s *ObjectStore) AcquireRef(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objs[key]
	if !ok || obj.garbage {
		return false
	}
	obj.refs++
	return true
}

// ReleaseRef 释放一个引用（消息在该订阅走到终态 ack/DLQ 时调用）。
func (s *ObjectStore) ReleaseRef(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objs[key]
	if !ok {
		return
	}
	if obj.refs > 0 {
		obj.refs--
	}
}

// Refs 返回当前引用数（测试/展示用）。
func (s *ObjectStore) Refs(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if obj, ok := s.objs[key]; ok {
		return obj.refs
	}
	return -1
}

// Exists 报告对象是否仍在磁盘上。
func (s *ObjectStore) Exists(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objs[key]
	return ok
}

// RunGC 删除引用归零的对象，返回回收字节数。broker 周期性调用。
func (s *ObjectStore) RunGC() int64 {
	s.mu.Lock()
	var toDelete []string
	var reclaimed int64
	for key, obj := range s.objs {
		if obj.refs <= 0 && !obj.garbage {
			obj.garbage = true
			toDelete = append(toDelete, key)
			reclaimed += obj.size
		}
	}
	s.mu.Unlock()

	for _, key := range toDelete {
		if err := os.Remove(s.path(key)); err != nil && !os.IsNotExist(err) {
			// 删除失败留到下一轮 GC，不影响主流程。
			continue
		}
		s.mu.Lock()
		if obj, ok := s.objs[key]; ok && obj.garbage {
			s.stats.TotalBytes -= obj.size
			s.stats.GarbageBytes += obj.size
			delete(s.objs, key)
		}
		s.mu.Unlock()
	}
	return reclaimed
}

// Snapshot 返回占用快照（线程安全）。
func (s *ObjectStore) Snapshot() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	var live, garbage int64
	for _, obj := range s.objs {
		if obj.refs > 0 {
			live += obj.size
		} else {
			garbage += obj.size
		}
	}
	st := s.stats
	st.ObjectCount = len(s.objs)
	st.LiveBytes = live
	st.GarbageBytes = garbage
	st.Available = s.available && s.clk.Now().After(s.downUntil)
	return st
}

// Purge 清空磁盘（仅测试结束后调用）。
func (s *ObjectStore) Purge() {
	os.RemoveAll(s.cfg.DataDir)
}
