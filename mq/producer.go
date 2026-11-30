// Package mq 是面向业务代码的消息队列客户端库。
//
// 业务代码只看到 Message（可读正文）和 Send/Subscribe 两个入口，完全感知不到
// “超过阈值先落外部存储、队列里只传凭据、消费端再取回”这套机制：
//
//	producer.Send(ctx, topic, payload)            // 生产方
//	consumer.Subscribe(topic, group, HandlerFunc) // 消费方
//
// 透明卸载的关键约定：
//   - 超过 MaxLargeSize 的消息，正文自动 Put 到外部对象存储，broker 里只有凭据；
//   - 消费方收到消息时，客户端先自动取回并校验 SHA-256，再交给业务 Handler；
//   - 存储不可用：生产方有界退避重试后返回错误（不阻塞其它消息），
//     消费方在取件阶段独立重试并持续续租，取件预算耗尽才把消息打入失败队列；
//   - 取正文阶段与业务处理阶段是两套租约，取件耗时不会挤占处理时限。
package mq

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"mqsim/internal/broker"
	"mqsim/internal/clock"
	"mqsim/internal/storage"
	"mqsim/internal/telemetry"
)

// DefaultLargeThreshold 正文超过该大小即自动卸载到外部存储。
const DefaultLargeThreshold = 1024 * 1024 // 1 MiB

// 取件阶段的重试预算（独立于业务投递次数 MaxAttempts）。
const (
	maxFetchAttempts = 8
	fetchBackoffBase = 5 * time.Second
	fetchBackoffMax  = 2 * time.Minute
	// 存储不可用时生产方的最大重试次数。
	maxPutAttempts = 10
	putBackoffBase = 3 * time.Second
)

// ErrStorageUnavailable 生产方在有界重试后仍无法写入外部存储。
var ErrStorageUnavailable = errors.New("external storage unavailable after retries")

// Message 是业务 Handler 看到的消息。
type Message struct {
	ID      string
	Topic   string
	Group   string
	Size    int64
	Large   bool
	msg     *broker.Envelope
	body    []byte // 小消息或已整体读入的大消息
	stream  io.ReadCloser
	cleanup func() // 大消息临时句柄的清理
}

// ReadAll 读取完整正文。大消息会边读边校验 SHA-256，校验失败返回错误。
func (m *Message) ReadAll() ([]byte, error) {
	if m.body != nil {
		return m.body, nil
	}
	if m.stream == nil {
		return nil, errors.New("message body not available")
	}
	defer m.stream.Close()
	if m.cleanup != nil {
		defer m.cleanup()
	}
	data, err := io.ReadAll(m.stream)
	if err != nil {
		return nil, err
	}
	if m.msg.IsLarge() {
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != m.msg.Ticket.Checksum {
			return nil, storage.ErrChecksum
		}
	}
	m.body = data
	return data, nil
}

// Body 小消息便捷取正文；大消息请用 ReadAll。
func (m *Message) Body() []byte { return m.body }

// Handler 是业务消费回调。返回 error 视为 nack，nil 视为 ack。
type Handler interface {
	Handle(ctx context.Context, msg *Message) error
}

// HandlerFunc 适配普通函数为 Handler。
type HandlerFunc func(ctx context.Context, msg *Message) error

func (f HandlerFunc) Handle(ctx context.Context, msg *Message) error { return f(ctx, msg) }

// stateEntry 是生产方持久化日志的一行（崩溃恢复用）。
type stateEntry struct {
	Seq      int64             `json:"seq"`
	MsgID    string            `json:"msgId"`
	DedupKey string            `json:"dedupKey"`
	Topic    string            `json:"topic"`
	Size     int64             `json:"size"`
	Ticket   *broker.TicketRef `json:"ticket,omitempty"`
	Done     bool              `json:"done"`
}

// ProducerConfig 配置生产方。
type ProducerConfig struct {
	ID             string
	LargeThreshold int64
	StateDir       string // 崩溃恢复日志目录；为空则不持久化
	SpoolDir       string // 流式大消息的本地暂存目录
	// 可选重试参数；零值使用包级默认常量。测试可用小值加速。
	MaxPutAttempts int
	PutBackoffBase time.Duration
}

// Producer 是生产方客户端。
type Producer struct {
	cfg   ProducerConfig
	brk   *broker.Broker
	store *storage.ObjectStore
	clk   clock.Clock
	rec   telemetry.Recorder

	maxPutAttempts int
	putBackoffBase time.Duration
	putBackoffMax  time.Duration

	mu      sync.Mutex
	seq     int64
	stateF  *os.File
	stateW  *bufio.Writer
	spooled map[string]string // msgID -> 本地暂存文件
}

// NewProducer 构造生产方并回放状态日志（模拟崩溃后重启）。
func NewProducer(cfg ProducerConfig, brk *broker.Broker, store *storage.ObjectStore,
	clk clock.Clock, rec telemetry.Recorder) (*Producer, error) {
	if cfg.LargeThreshold <= 0 {
		cfg.LargeThreshold = DefaultLargeThreshold
	}
	p := &Producer{
		cfg:     cfg,
		brk:     brk,
		store:   store,
		clk:     clk,
		rec:     rec,
		spooled: make(map[string]string),
	}
	if cfg.MaxPutAttempts <= 0 {
		p.maxPutAttempts = maxPutAttempts
	} else {
		p.maxPutAttempts = cfg.MaxPutAttempts
	}
	if cfg.PutBackoffBase <= 0 {
		p.putBackoffBase = putBackoffBase
	} else {
		p.putBackoffBase = cfg.PutBackoffBase
	}
	// 退避上界默认为基数的 8 倍，测试小基数下整体退避依然很快。
	p.putBackoffMax = p.putBackoffBase * 8
	if cfg.StateDir != "" {
		if err := os.MkdirAll(cfg.StateDir, 0o755); err != nil {
			return nil, err
		}
		path := filepath.Join(cfg.StateDir, "producer-"+cfg.ID+".log")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			return nil, err
		}
		p.stateF = f
		p.stateW = bufio.NewWriter(f)
		if err := p.replayState(); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// replayState 回放日志，恢复序列号并清理未完成的暂存文件。
func (p *Producer) replayState() error {
	if _, err := p.stateF.Seek(0, io.SeekStart); err != nil {
		return err
	}
	sc := bufio.NewScanner(p.stateF)
	sc.Buffer(make([]byte, 1024*1024), 16*1024*1024)
	latest := map[string]stateEntry{}
	var maxSeq int64
	for sc.Scan() {
		var e stateEntry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			continue
		}
		latest[e.MsgID] = e
		if e.Seq > maxSeq {
			maxSeq = e.Seq
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	p.seq = maxSeq
	// 未完成的消息：暂存文件保留，重发时按相同 MsgID/DedupKey 走幂等路径。
	for id, e := range latest {
		if !e.Done && e.Ticket != nil {
			sp := filepath.Join(p.cfg.SpoolDir, id+".spool")
			if _, err := os.Stat(sp); err == nil {
				p.spooled[id] = sp
			}
		}
	}
	if _, err := p.stateF.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	return nil
}

func (p *Producer) appendState(e stateEntry) error {
	if p.stateW == nil {
		return nil
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if _, err := p.stateW.Write(append(data, '\n')); err != nil {
		return err
	}
	return p.stateW.Flush()
}

// nextID 生成确定性消息 ID（不依赖随机数，崩溃前后一致）。
func (p *Producer) nextID() (int64, string, string) {
	p.seq++
	seq := p.seq
	msgID := fmt.Sprintf("%s-m%06d", p.cfg.ID, seq)
	dedup := fmt.Sprintf("%s:d%06d", p.cfg.ID, seq)
	return seq, msgID, dedup
}

// Send 发送一条字节切片消息，业务无感知大消息卸载。
func (p *Producer) Send(ctx context.Context, topic string, payload []byte) (string, error) {
	p.mu.Lock()
	seq, msgID, dedup := p.nextID()
	p.mu.Unlock()
	return p.sendWithID(ctx, topic, msgID, dedup, seq, int64(len(payload)),
		func() (io.ReadCloser, error) {
			return io.NopCloser(newBytesView(payload)), nil
		})
}

// SendStream 发送流式消息（几百兆正文用，避免整体驻留内存）。
// 内容会先落本地暂存文件以便崩溃重试，再上传外部存储。
func (p *Producer) SendStream(ctx context.Context, topic string, r io.Reader) (string, error) {
	if p.cfg.SpoolDir == "" {
		// 没有暂存目录时退化为全量读入。
		data, err := io.ReadAll(r)
		if err != nil {
			return "", err
		}
		return p.Send(ctx, topic, data)
	}
	if err := os.MkdirAll(p.cfg.SpoolDir, 0o755); err != nil {
		return "", err
	}
	p.mu.Lock()
	seq, msgID, dedup := p.nextID()
	spool := filepath.Join(p.cfg.SpoolDir, msgID+".spool")
	p.spooled[msgID] = spool
	p.mu.Unlock()

	f, err := os.Create(spool)
	if err != nil {
		return "", err
	}
	n, err := io.Copy(f, r)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(spool)
		return "", err
	}
	return p.sendWithID(ctx, topic, msgID, dedup, seq, n, func() (io.ReadCloser, error) {
		return os.Open(spool)
	})
}

// readerOpener 延迟打开正文（重试时需要重新读）。
type readerOpener func() (io.ReadCloser, error)

func (p *Producer) sendWithID(ctx context.Context, topic, msgID, dedup string, seq int64, size int64,
	open readerOpener) (string, error) {
	env := &broker.Envelope{
		ID:          msgID,
		Topic:       topic,
		ProducerID:  p.cfg.ID,
		Size:        size,
		PublishedAt: p.clk.Now(),
		DedupKey:    dedup,
	}
	p.rec.SetProducer(msgID, p.cfg.ID)

	if err := p.appendState(stateEntry{Seq: seq, MsgID: msgID, DedupKey: dedup, Topic: topic, Size: size}); err != nil {
		return "", err
	}

	if size <= p.cfg.LargeThreshold {
		// 小消息：正文内联进队列。
		rc, err := open()
		if err != nil {
			return "", err
		}
		data, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			return "", err
		}
		env.Payload = data
		p.rec.SetStorageKey(msgID, "", "", false)
	} else {
		// 大消息：正文上传外部存储，队列里只放凭据。有界重试，不卡死队列。
		ticket, err := p.uploadWithRetry(ctx, msgID, size, open)
		if err != nil {
			p.rec.Record(telemetry.Event{
				VirtualTime: p.clk.Now(), Type: telemetry.EvPublishFailed,
				MsgID: msgID, Topic: topic, Size: size, Detail: err.Error(),
			})
			return "", err
		}
		env.Ticket = ticket
		p.rec.SetStorageKey(msgID, ticket.StorageKey, ticket.Checksum, true)
	}

	if err := p.brk.Publish(env); err != nil {
		return "", err
	}
	if err := p.appendState(stateEntry{Seq: seq, MsgID: msgID, DedupKey: dedup,
		Topic: topic, Size: size, Ticket: env.Ticket, Done: true}); err != nil {
		return "", err
	}
	// 发送成功后清理本地暂存。
	p.mu.Lock()
	if sp, ok := p.spooled[msgID]; ok {
		os.Remove(sp)
		delete(p.spooled, msgID)
	}
	p.mu.Unlock()
	return msgID, nil
}

// uploadWithRetry 在存储不可用时按指数退避有界重试。
// 重试期间消息根本没有进入 broker，因此不会堵塞任何队列；
// 超过预算后返回错误，由业务决定丢弃还是稍后重发。
func (p *Producer) uploadWithRetry(ctx context.Context, msgID string, size int64,
	open readerOpener) (*broker.TicketRef, error) {
	backoff := p.putBackoffBase
	var lastErr error
	for attempt := 1; attempt <= p.maxPutAttempts; attempt++ {
		rc, err := open()
		if err != nil {
			return nil, err
		}
		// 边传边算校验和，broker 凭据与消费端校验共用同一个 hash。
		h := sha256.New()
		tee := io.TeeReader(rc, h)
		key := "obj-" + msgID
		res, err := p.store.Put(key, tee, "")
		rc.Close()
		if err == nil {
			return &broker.TicketRef{
				StorageKey: key,
				Size:       res.Size,
				Checksum:   res.Checksum,
			}, nil
		}
		lastErr = err
		if !errors.Is(err, storage.ErrUnavailable) && !errors.Is(err, storage.ErrNotFound) {
			return nil, err // 磁盘满等确定性错误，重试无意义
		}
		if ctxErr := p.clk.SleepCtx(ctx, backoff); ctxErr != nil {
			return nil, ctxErr
		}
		backoff *= 2
		if backoff > p.putBackoffMax {
			backoff = p.putBackoffMax
		}
	}
	return nil, fmt.Errorf("%w: %v", ErrStorageUnavailable, lastErr)
}

// Crash 模拟生产方进程崩溃：关闭状态日志并丢弃内存状态（暂存文件保留）。
func (p *Producer) Crash() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stateF != nil {
		p.stateF.Close()
		p.stateF = nil
		p.stateW = nil
	}
	p.rec.Record(telemetry.Event{
		VirtualTime: p.clk.Now(), Type: telemetry.EvProducerCrash, Detail: p.cfg.ID,
	})
}

// Close 正常关闭。
func (p *Producer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stateF != nil {
		if err := p.stateW.Flush(); err != nil {
			return err
		}
		return p.stateF.Close()
	}
	return nil
}

// bytesView 是零拷贝的只读字节视图。
type bytesView struct {
	b []byte
	i int
}

func newBytesView(b []byte) *bytesView { return &bytesView{b: b} }
func (v *bytesView) Read(p []byte) (int, error) {
	if v.i >= len(v.b) {
		return 0, io.EOF
	}
	n := copy(p, v.b[v.i:])
	v.i += n
	return n, nil
}
func (v *bytesView) Close() error { return nil }
