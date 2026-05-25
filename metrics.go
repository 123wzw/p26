package main

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics 聚合所有 Prometheus 指标
type Metrics struct {
	nodeRole          prometheus.Gauge
	idGeneratedTotal  prometheus.CounterFunc
	clockBackwardTotal prometheus.CounterFunc
}

// NewMetrics 创建并注册所有指标
// getGenerated: 获取已生成 ID 总数的函数
// getBackward: 获取时钟回拨次数的函数
// getRole: 获取当前角色（1=Leader, 0=Follower）的函数
// nodeID, datacenterID, machineID: 用于标签
func NewMetrics(
	getGenerated func() float64,
	getBackward func() float64,
	getRole func() float64,
	nodeID string,
	datacenterID int64,
	machineID int64,
) *Metrics {
	m := &Metrics{}

	// 节点角色：1 = Leader, 0 = Follower
	m.nodeRole = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "snowflake_node_role",
		Help: "Current node role: 1 for Leader, 0 for Follower",
		ConstLabels: prometheus.Labels{
			"node_id":       nodeID,
			"datacenter_id": int64ToStr(datacenterID),
			"machine_id":    int64ToStr(machineID),
		},
	}, getRole)
	prometheus.MustRegister(m.nodeRole)

	// 已生成 ID 总数
	m.idGeneratedTotal = prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "snowflake_id_generated_total",
		Help: "Total number of IDs generated",
		ConstLabels: prometheus.Labels{
			"node_id":       nodeID,
			"datacenter_id": int64ToStr(datacenterID),
			"machine_id":    int64ToStr(machineID),
		},
	}, getGenerated)
	prometheus.MustRegister(m.idGeneratedTotal)

	// 时钟回拨发生次数
	m.clockBackwardTotal = prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "snowflake_clock_backward_total",
		Help: "Total number of clock backward occurrences",
		ConstLabels: prometheus.Labels{
			"node_id":       nodeID,
			"datacenter_id": int64ToStr(datacenterID),
			"machine_id":    int64ToStr(machineID),
		},
	}, getBackward)
	prometheus.MustRegister(m.clockBackwardTotal)

	return m
}

// Handler 返回 /metrics HTTP handler
func (m *Metrics) Handler() http.Handler {
	return promhttp.Handler()
}
