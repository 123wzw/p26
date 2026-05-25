package main

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// Election 基于 Etcd 的选主封装
// 使用 etcd 的 concurrency 包实现：所有参与者用同一个 session，
// 同一个 key 去争抢 Mutex，抢到的即为 Leader。
// Leader 会周期性地续租 session 来维持 Leader 身份。
type Election struct {
	client      *clientv3.Client
	key         string
	nodeID      string
	leaseTTL    int64
	isLeader    int32 // 0 = follower, 1 = leader (原子读写)
	leaderValue string
	stopCh      chan struct{}
}

// NewElection 创建 Election 实例
func NewElection(endpoints []string, key, nodeID string, leaseTTL int64) (*Election, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("create etcd client failed: %w", err)
	}
	return &Election{
		client:   cli,
		key:      key,
		nodeID:   nodeID,
		leaseTTL: leaseTTL,
		stopCh:   make(chan struct{}),
	}, nil
}

// IsLeader 当前节点是否是 Leader
func (e *Election) IsLeader() bool {
	return atomic.LoadInt32(&e.isLeader) == 1
}

// LeaderValue 获取当前 Leader 写入的 value（节点 ID）
// 如果当前节点就是 Leader，返回自己的 nodeID
func (e *Election) LeaderValue() string {
	if e.IsLeader() {
		return e.nodeID
	}
	return e.leaderValue
}

// Close 关闭 Election，释放 etcd 资源
func (e *Election) Close() error {
	close(e.stopCh)
	return e.client.Close()
}

// Campaign 启动选主。该方法会阻塞运行，直到 ctx 被取消或发生致命错误。
// 实现思路：
//  1. 使用 concurrency.NewSession 创建一个带租约的会话；
//  2. 用 session 创建一个 Election，以 nodeID 作为竞选值；
//  3. 调用 Campaign 阻塞等待成为 Leader；
//  4. 成为 Leader 后把 isLeader 置为 1，同时开启一个 goroutine 观察 resign；
//  5. 当 session 断开或主动 resign，则回到 follower 状态并重新进入竞选循环。
func (e *Election) Campaign(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-e.stopCh:
			return nil
		default:
		}

		if err := e.runOnce(ctx); err != nil {
			log.Printf("[election] run once error: %v", err)
		}

		// 退避一下避免 tight loop
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(1 * time.Second):
		}
	}
}

func (e *Election) runOnce(parentCtx context.Context) error {
	session, err := concurrency.NewSession(e.client,
		concurrency.WithTTL(int(e.leaseTTL)))
	if err != nil {
		return fmt.Errorf("new session failed: %w", err)
	}
	defer session.Close()

	election := concurrency.NewElection(session, e.key)

	// 成为 Leader 之前，先把自己标记为 follower
	atomic.StoreInt32(&e.isLeader, 0)

	log.Printf("[election] node %s campaigning for key %s", e.nodeID, e.key)

	// Campaign 会阻塞到自己成为 Leader 或 session 失效 / ctx 取消
	if err := election.Campaign(parentCtx, e.nodeID); err != nil {
		return fmt.Errorf("campaign failed: %w", err)
	}

	// 已经成为 Leader
	atomic.StoreInt32(&e.isLeader, 1)
	e.leaderValue = e.nodeID
	log.Printf("[election] node %s became LEADER", e.nodeID)

	// 监听 session 是否断开；一旦断开，就会自动失去 Leader 身份
	// 同时监听上层 ctx 的取消
	select {
	case <-parentCtx.Done():
		log.Printf("[election] node %s resigning leader (ctx cancelled)", e.nodeID)
		_ = election.Resign(context.Background())
	case <-session.Done():
		log.Printf("[election] node %s session lost, stepping down", e.nodeID)
	}
	atomic.StoreInt32(&e.isLeader, 0)
	e.leaderValue = ""
	return nil
}

// QueryLeader 查询当前 Leader 的 value（节点 ID）
// 如果当前没有 Leader 则返回空字符串
func (e *Election) QueryLeader(ctx context.Context) (string, error) {
	resp, err := e.client.Get(ctx, e.key, clientv3.WithFirstCreate()...)
	if err != nil {
		return "", err
	}
	if len(resp.Kvs) == 0 {
		return "", nil
	}
	return string(resp.Kvs[0].Value), nil
}
