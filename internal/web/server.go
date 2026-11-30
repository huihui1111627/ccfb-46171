// Package web 提供仿真监控网页。
//
// 页面展示需求要求的全部信息：
//   - 最近每条大消息：正文位置（内联/外部存储 key）、几家订阅、几家处理完、投递时限；
//   - 外部存储占用（存活/待回收/总字节、对象数、可用状态）；
//   - 主题保序配置、broker 队列计数、故障与重投事件；
//   - 仿真结束后的自测核对报告。
package web

import (
	"embed"
	"encoding/json"
	"net/http"
	"time"

	"mqsim/internal/broker"
	"mqsim/internal/sim"
	"mqsim/internal/storage"
	"mqsim/internal/telemetry"
)

//go:embed static/*
var staticFS embed.FS

// Server 是监控网页 HTTP 服务。
type Server struct {
	eng  *sim.Engine
	addr string
}

// New 构造网页服务。
func New(eng *sim.Engine, addr string) *Server {
	return &Server{eng: eng, addr: addr}
}

// Snapshot 是 /api/state 返回的完整视图。
type Snapshot struct {
	VirtualTime time.Time             `json:"virtualTime"`
	Storage     storage.Stats         `json:"storage"`
	Broker      broker.Stats          `json:"broker"`
	Topics      []broker.TopicView    `json:"topics"`
	Messages    []telemetry.MsgRecord `json:"messages"`
	RecentEvent []telemetry.Event     `json:"recentEvents"`
	Report      *sim.Report           `json:"report,omitempty"`
	Running     bool                  `json:"running"`
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	eng := s.eng
	events := eng.Recorder().Events()
	recent := events
	if len(recent) > 60 {
		recent = recent[len(recent)-60:]
	}
	// 事件倒序，最新在前。
	out := make([]telemetry.Event, len(recent))
	for i, ev := range recent {
		out[len(recent)-1-i] = ev
	}
	snap := Snapshot{
		VirtualTime: eng.Clock().Now(),
		Storage:     eng.Store().Snapshot(),
		Broker:      eng.Broker().SnapshotStats(),
		Topics:      eng.Broker().TopicViews(),
		Messages:    eng.Recorder().RecentMessages(120),
		RecentEvent: out,
		Running:     eng.IsRunning(),
	}
	if !eng.IsRunning() {
		snap.Report = eng.MaybeReport()
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	json.NewEncoder(w).Encode(snap)
}

func (s *Server) routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/state", s.handleState)
	mux.Handle("/", http.FileServer(http.FS(staticFS)))
	return mux
}

// ListenAndServe 启动 HTTP 服务（阻塞）。
func (s *Server) ListenAndServe() error {
	return http.ListenAndServe(s.addr, s.routes())
}
