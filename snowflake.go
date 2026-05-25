package main

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Snowflake ID 结构 (64 bit)
// 0 - 41 bit 时间戳（毫秒） - 10 bit 机器 ID - 12 bit 序列号
//
// 其中 10 bit 机器 ID 再拆成 5 bit DatacenterID + 5 bit MachineID

const (
	// 自定义起始时间戳（毫秒）：2020-01-01 00:00:00 UTC
	epoch int64 = 1577836800000

	machineIDBits    uint8 = 5
	datacenterIDBits uint8 = 5
	sequenceBits     uint8 = 12

	maxMachineID    int64 = -1 ^ (-1 << machineIDBits)    // 31
	maxDatacenterID int64 = -1 ^ (-1 << datacenterIDBits) // 31
	maxSequence     int64 = -1 ^ (-1 << sequenceBits)     // 4095

	machineIDShift    = sequenceBits
	datacenterIDShift = sequenceBits + machineIDBits
	timestampShift    = sequenceBits + machineIDBits + datacenterIDBits
)

// Snowflake Snowflake 生成器
type Snowflake struct {
	mu sync.Mutex
	// 可容忍的最大时钟回拨毫秒数。
	// 回拨在此阈值内 → 等待时钟追平 lastTime；超出 → 报错。
	maxBackwardMillis int64
	machineID         int64
	datacenterID      int64
	sequence          int64
	lastTime          int64

	// 监控指标用的原子计数器
	totalGenerated   atomic.Int64
	totalBackward    atomic.Int64
}

// NewSnowflake 创建 Snowflake 生成器
// maxBackwardMillis: 允许的最大时钟回拨毫秒数（建议 3~5），超过则返回错误
func NewSnowflake(machineID, datacenterID, maxBackwardMillis int64) (*Snowflake, error) {
	if machineID < 0 || machineID > maxMachineID {
		return nil, errors.New("machineID out of range (0-31)")
	}
	if datacenterID < 0 || datacenterID > maxDatacenterID {
		return nil, errors.New("datacenterID out of range (0-31)")
	}
	if maxBackwardMillis < 0 {
		return nil, errors.New("maxBackwardMillis must be >= 0")
	}
	return &Snowflake{
		machineID:         machineID,
		datacenterID:      datacenterID,
		maxBackwardMillis: maxBackwardMillis,
	}, nil
}

// NextID 生成下一个全局唯一 ID
func (s *Snowflake) NextID() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := currentMillis()
	if now < s.lastTime {
		s.totalBackward.Add(1)
		offset := s.lastTime - now
		if offset <= s.maxBackwardMillis && s.maxBackwardMillis > 0 {
			// 小幅度回拨：等待时钟追平 lastTime
			now = waitUntil(s.lastTime)
			// 等待结束后再次检查，防止时钟在此期间再次回拨
			if now < s.lastTime {
				return 0, errors.New("clock moved backwards after wait, refusing to generate id")
			}
		} else {
			// 大幅度回拨：直接报错，避免生成重复 ID
			return 0, errors.New("clock moved backwards by " +
				int64ToStr(offset) + "ms, exceeding max tolerance " +
				int64ToStr(s.maxBackwardMillis) + "ms")
		}
	}

	if now == s.lastTime {
		s.sequence = (s.sequence + 1) & maxSequence
		if s.sequence == 0 {
			// 同一毫秒内序列号已用尽，等待下一毫秒
			now = waitNextMillis(s.lastTime)
		}
	} else {
		// 不同毫秒：序列号重置为 0
		s.sequence = 0
	}

	s.lastTime = now

	id := ((now - epoch) << timestampShift) |
		(s.datacenterID << datacenterIDShift) |
		(s.machineID << machineIDShift) |
		s.sequence
	s.totalGenerated.Add(1)
	return id, nil
}

// waitUntil 阻塞等待，直到系统时间 >= target（毫秒时间戳）
func waitUntil(target int64) int64 {
	now := currentMillis()
	for now < target {
		// 按剩余时间 sleep，避免每毫秒轮询
		time.Sleep(time.Duration(target-now) * time.Millisecond)
		now = currentMillis()
	}
	return now
}

// waitNextMillis 等待当前时间戳严格大于 last
func waitNextMillis(last int64) int64 {
	now := currentMillis()
	for now <= last {
		time.Sleep(time.Millisecond)
		now = currentMillis()
	}
	return now
}

// TotalGenerated 返回已生成 ID 总数
func (s *Snowflake) TotalGenerated() int64 {
	return s.totalGenerated.Load()
}

// TotalBackward 返回时钟回拨发生次数
func (s *Snowflake) TotalBackward() int64 {
	return s.totalBackward.Load()
}

// int64ToStr 简单的 int64 转字符串，避免引入 strconv 依赖
func int64ToStr(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	pos := len(buf)
	for n > 0 {
		pos--
		buf[pos] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		pos--
		buf[pos] = '-'
	}
	return string(buf[pos:])
}
