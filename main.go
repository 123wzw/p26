package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// App 聚合 Snowflake 生成器与选主组件
type App struct {
	cfg       *Config
	snowflake *Snowflake
	election  *Election
	metrics   *Metrics
}

// IDResponse /id 接口响应
type IDResponse struct {
	ID       int64  `json:"id"`
	NodeID   string `json:"node_id"`
	IsLeader bool   `json:"is_leader"`
}

// StatusResponse /status 接口响应
type StatusResponse struct {
	NodeID        string `json:"node_id"`
	IsLeader      bool   `json:"is_leader"`
	CurrentLeader string `json:"current_leader"`
	DatacenterID  int64  `json:"datacenter_id"`
	MachineID     int64  `json:"machine_id"`
}

func main() {
	cfg := LoadConfig()

	sf, err := NewSnowflake(cfg.MachineID, cfg.DatacenterID, cfg.MaxBackwardMillis)
	if err != nil {
		log.Fatalf("create snowflake failed: %v", err)
	}

	election, err := NewElection(cfg.EtcdEndpoints, cfg.ElectionKey, cfg.NodeID, cfg.LeaseTTL)
	if err != nil {
		log.Fatalf("create election failed: %v", err)
	}
	defer election.Close()

	// 初始化 Prometheus 指标
	metrics := NewMetrics(
		func() float64 { return float64(sf.TotalGenerated()) },
		func() float64 { return float64(sf.TotalBackward()) },
		func() float64 {
			if election.IsLeader() {
				return 1
			}
			return 0
		},
		cfg.NodeID,
		cfg.DatacenterID,
		cfg.MachineID,
	)

	app := &App{cfg: cfg, snowflake: sf, election: election, metrics: metrics}

	// 背景运行选主循环
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		if err := election.Campaign(ctx); err != nil && err != context.Canceled {
			log.Printf("[election] campaign exit: %v", err)
		}
	}()

	// 注册 HTTP 路由
	mux := http.NewServeMux()
	mux.HandleFunc("/id", app.handleID)
	mux.HandleFunc("/status", app.handleStatus)
	mux.Handle("/metrics", app.metrics.Handler())

	server := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: mux,
	}

	// 优雅关闭
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("shutting down...")
		cancel()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	log.Printf("server listening on %s (node=%s, dc=%d, machine=%d, max-backward=%dms)",
		cfg.HTTPAddr, cfg.NodeID, cfg.DatacenterID, cfg.MachineID, cfg.MaxBackwardMillis)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}

// handleID 生成 ID：仅 Leader 节点允许对外提供 ID 服务，Follower 返回 503
func (a *App) handleID(w http.ResponseWriter, r *http.Request) {
	if !a.election.IsLeader() {
		http.Error(w, "not leader", http.StatusServiceUnavailable)
		return
	}
	id, err := a.snowflake.NextID()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp := IDResponse{
		ID:       id,
		NodeID:   a.cfg.NodeID,
		IsLeader: true,
	}
	writeJSON(w, resp)
}

// handleStatus 查询当前节点状态（是否 Leader、当前 Leader 是谁等）
func (a *App) handleStatus(w http.ResponseWriter, r *http.Request) {
	currentLeader := ""
	if a.election.IsLeader() {
		currentLeader = a.cfg.NodeID
	} else {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		v, err := a.election.QueryLeader(ctx)
		if err == nil {
			currentLeader = v
		}
	}
	resp := StatusResponse{
		NodeID:        a.cfg.NodeID,
		IsLeader:      a.election.IsLeader(),
		CurrentLeader: currentLeader,
		DatacenterID:  a.cfg.DatacenterID,
		MachineID:     a.cfg.MachineID,
	}
	writeJSON(w, resp)
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
