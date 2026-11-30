// Package sim 是全链路仿真：在一个进程里跑 broker、外部存储、生产方库、
// 三家消费方库，用固定种子注入几天的流量与故障，最后逐条核对正确性。
package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"math/rand"
)

// payloadReader 用确定性伪随机算法生成任意长度的正文，不占内存。
//
// 生成方式：以 seed 为密钥的分块哈希流 —— 第 i 块 = SHA256(seed || i)，
// 重复拼接直到目标长度。消费端核对时用同样算法重建，逐块比较即可，
// 不需要把几百兆原文留在任何地方。
type payloadReader struct {
	seed    []byte
	remain  int64
	block   []byte
	blockID uint64
	pos     int
}

// NewPayloadReader 构造确定性正文流。
func NewPayloadReader(seed uint64, size int64) io.Reader {
	return &payloadReader{seed: seedBytes(seed), remain: size}
}

func seedBytes(seed uint64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, seed)
	return b
}

func (r *payloadReader) Read(p []byte) (int, error) {
	if r.remain <= 0 {
		return 0, io.EOF
	}
	if r.pos >= len(r.block) {
		r.blockID++
		h := sha256.New()
		h.Write(r.seed)
		var idb [8]byte
		binary.LittleEndian.PutUint64(idb[:], r.blockID)
		h.Write(idb[:])
		r.block = h.Sum(nil)
		r.pos = 0
	}
	n := copy(p, r.block[r.pos:])
	if int64(n) > r.remain {
		n = int(r.remain)
	}
	r.pos += n
	r.remain -= int64(n)
	if r.remain == 0 {
		return n, io.EOF
	}
	return n, nil
}

// PayloadChecksum 计算某 seed/size 正文的 SHA-256（流式，低内存）。
func PayloadChecksum(seed uint64, size int64) string {
	h := sha256.New()
	io.Copy(h, NewPayloadReader(seed, size))
	return hex.EncodeToString(h.Sum(nil))
}

// VerifyPayload 逐块核对实际正文与确定性生成结果是否完全一致。
func VerifyPayload(seed uint64, got []byte) bool {
	want := NewPayloadReader(seed, int64(len(got)))
	buf := make([]byte, 32*1024)
	off := 0
	for {
		n, err := want.Read(buf)
		for i := 0; i < n; i++ {
			if got[off+i] != buf[i] {
				return false
			}
		}
		off += n
		if err == io.EOF {
			break
		}
		if err != nil {
			return false
		}
	}
	return off == len(got)
}

// randSize 按混合分布生成消息大小：多数小消息，少数跨阈值，极少数超大消息。
// 范围从几百字节到 maxLarge 字节。
func randSize(rng *rand.Rand, threshold, maxLarge int64) int64 {
	u := rng.Float64()
	switch {
	case u < 0.55:
		// 小消息：200B ~ 阈值的一半
		lo := int64(200)
		hi := threshold / 2
		return lo + rng.Int63n(hi-lo+1)
	case u < 0.80:
		// 临界区：阈值附近，专门压卸载边界
		span := threshold / 4
		return threshold - span + rng.Int63n(2*span+1)
	case u < 0.97:
		// 常规大消息：1MB ~ 32MB
		hi := int64(32 * 1024 * 1024)
		return threshold + rng.Int63n(hi-threshold+1)
	default:
		// 超大消息：32MB ~ maxLarge（模拟几百兆检测包）
		return int64(32*1024*1024) + rng.Int63n(maxLarge-int64(32*1024*1024)+1)
	}
}
