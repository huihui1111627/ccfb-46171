package storage

import (
	"io"
	"strings"
	"testing"
	"time"

	"mqsim/internal/clock"
)

func newStore(t *testing.T) *ObjectStore {
	t.Helper()
	clk := clock.NewRealClock()
	st, err := New(Config{
		DataDir: t.TempDir(), WriteBPS: 1024, ReadBPS: 1024,
	}, clk, rngStub{})
	if err != nil {
		t.Fatal(err)
	}
	return st
}

type rngStub struct{}

func (rngStub) Float64() float64 { return 0.1 }

// TestRefCountGC 验证引用计数：仍被引用的对象不会被 GC，
// 引用全部释放后才回收——这是凭据在重投/DLQ 期间不被提前删除的保证。
func TestRefCountGC(t *testing.T) {
	st := newStore(t)
	key := "obj-x"
	if _, err := st.Put(key, strings.NewReader("hello-world"), ""); err != nil {
		t.Fatal(err)
	}
	// 两个引用（模拟两个订阅组各持一份凭据）。
	if !st.AcquireRef(key) || !st.AcquireRef(key) {
		t.Fatal("AcquireRef 应成功")
	}
	// 引用未归零，GC 不能删。
	if reclaimed := st.RunGC(); reclaimed != 0 {
		t.Fatalf("引用存活时不应回收，实际回收 %d 字节", reclaimed)
	}
	if !st.Exists(key) {
		t.Fatal("存活对象被错误删除")
	}
	// 释放一个引用，仍有一个，GC 还是不能删。
	st.ReleaseRef(key)
	st.RunGC()
	if !st.Exists(key) {
		t.Fatal("仍有一个引用时对象被删除")
	}
	// 最后一个引用释放，GC 回收。
	st.ReleaseRef(key)
	if reclaimed := st.RunGC(); reclaimed == 0 {
		t.Fatal("引用归零后 GC 应回收对象")
	}
	if st.Exists(key) {
		t.Fatal("对象回收后仍存在")
	}
}

// TestPutGetChecksum 验证写入后可读出且校验和一致。
func TestPutGetChecksum(t *testing.T) {
	st := newStore(t)
	content := "checksum-payload-content"
	res, err := st.Put("k", strings.NewReader(content), "")
	if err != nil {
		t.Fatal(err)
	}
	rc, size, checksum, err := st.Get("k")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	data, _ := io.ReadAll(rc)
	if string(data) != content {
		t.Fatal("读出内容不一致")
	}
	if size != int64(len(content)) {
		t.Fatalf("大小不符: %d", size)
	}
	if checksum != res.Checksum {
		t.Fatal("校验和不一致")
	}
}

// TestOutageBlocksIO 验证故障窗口内 Put/Get 返回 ErrUnavailable，恢复后正常。
func TestOutageBlocksIO(t *testing.T) {
	st := newStore(t)
	st.SetDown(time.Minute)
	if _, err := st.Put("k", strings.NewReader("x"), ""); err != ErrUnavailable {
		t.Fatalf("故障期 Put 期望 ErrUnavailable，得到 %v", err)
	}
	if _, _, _, err := st.Get("k"); err != ErrUnavailable {
		t.Fatalf("故障期 Get 期望 ErrUnavailable，得到 %v", err)
	}
	st.SetUp()
	if _, err := st.Put("k", strings.NewReader("x"), ""); err != nil {
		t.Fatalf("恢复后 Put 应成功: %v", err)
	}
}

// TestSegmentLimit 验证磁盘配额超限 Put 失败。
func TestSegmentLimit(t *testing.T) {
	clk := clock.NewRealClock()
	st, err := New(Config{
		DataDir: t.TempDir(), WriteBPS: 1024, ReadBPS: 1024, SegmentLimit: 5,
	}, clk, rngStub{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Put("big", strings.NewReader("this is way more than five bytes"), ""); err == nil {
		t.Fatal("超配额的 Put 应失败")
	}
}
