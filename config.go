package main

import (
	"flag"
	"os"
	"strconv"
)

// Config 存放所有运行时配置
type Config struct {
	// Snowflake 相关
	MachineID         int64
	DatacenterID      int64
	MaxBackwardMillis int64

	// HTTP 服务
	HTTPAddr string

	// Etcd 相关
	EtcdEndpoints []string
	// 选主用的 key，所有参与竞选的节点使用同一个 key
	ElectionKey string
	// 会话 TTL（秒），Leader 宕机后经过此时间会被重新选举
	LeaseTTL int64

	// 当前节点标识，用于 etcd 竞选时写入 value 让其他节点知道谁是 Leader
	NodeID string
}

// LoadConfig 从环境变量 / 命令行参数加载配置。命令行参数优先级高于环境变量。
func LoadConfig() *Config {
	cfg := &Config{}

	flag.Int64Var(&cfg.MachineID, "machine-id", envInt64("MACHINE_ID", 1), "机器 ID (0-31)")
	flag.Int64Var(&cfg.DatacenterID, "datacenter-id", envInt64("DATACENTER_ID", 1), "数据中心 ID (0-31)")
	flag.Int64Var(&cfg.MaxBackwardMillis, "max-backward-ms", envInt64("MAX_BACKWARD_MS", 5), "允许的最大时钟回拨毫秒数，超出则报错")
	flag.StringVar(&cfg.HTTPAddr, "http-addr", envStr("HTTP_ADDR", ":8080"), "HTTP 服务监听地址")
	flag.StringVar(&cfg.ElectionKey, "election-key", envStr("ELECTION_KEY", "/snowflake/leader"), "Etcd 选主 key")
	flag.Int64Var(&cfg.LeaseTTL, "lease-ttl", envInt64("LEASE_TTL", 5), "Etcd 租约 TTL (秒)")
	flag.StringVar(&cfg.NodeID, "node-id", envStr("NODE_ID", hostname()), "当前节点 ID")

	endpoints := flag.String("etcd-endpoints", envStr("ETCD_ENDPOINTS", "127.0.0.1:2379"), "Etcd 集群地址，逗号分隔")

	flag.Parse()

	cfg.EtcdEndpoints = splitAndTrim(*endpoints)
	return cfg
}

func envStr(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envInt64(key string, def int64) int64 {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		if i, err := strconv.ParseInt(v, 10, 64); err == nil {
			return i
		}
	}
	return def
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}

func splitAndTrim(s string) []string {
	if s == "" {
		return nil
	}
	// 用逗号分隔，去除空白
	var result []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			part := trimSpace(s[start:i])
			if part != "" {
				result = append(result, part)
			}
			start = i + 1
		}
	}
	part := trimSpace(s[start:])
	if part != "" {
		result = append(result, part)
	}
	return result
}

func trimSpace(s string) string {
	start, end := 0, len(s)
	for start < end && (s[start] == ' ' || s[start] == '\t') {
		start++
	}
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}
	return s[start:end]
}
