package ha

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/graft"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const redirectKey = "redirect"

type StaticLeader struct {
	Target string
}

func (s *StaticLeader) IsLeader() bool {
	return s.Target == ""
}

func (s *StaticLeader) RedirectTarget() string {
	return s.Target
}

func (s *StaticLeader) Ready() chan struct{} {
	c := make(chan struct{}, 1)
	c <- struct{}{}
	return c
}

func (s *StaticLeader) IsReady() bool {
	return true
}

type DynamicLeader struct {
	node        *graft.Node
	readyCh     chan struct{}
	mu          sync.RWMutex
	localTarget string
	target      string
}

func (d *DynamicLeader) Ready() chan struct{} {
	return d.readyCh
}

func (d *DynamicLeader) IsLeader() bool {
	d.mu.RLock()
	target := d.target
	d.mu.RUnlock()
	return d.node.State() == graft.LEADER && target == d.localTarget
}

func (d *DynamicLeader) RedirectTarget() string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.target
}

func (d *DynamicLeader) IsReady() bool {
	return d.RedirectTarget() != ""
}

func (d *DynamicLeader) setTarget(newTarget string) {
	d.mu.Lock()
	oldTarget := d.target
	d.target = newTarget
	d.mu.Unlock()

	if oldTarget == "" && newTarget != "" {
		select {
		case d.readyCh <- struct{}{}:
		default:
		}
	}
	if newTarget != oldTarget {
		slog.Info("leader election has a new target", "old", oldTarget, "new", newTarget, "leader", d.node.Leader())
	}
}

func StartLeaderElection(ctx context.Context, redirectTarget string, nc *nats.Conn, subject string, clusterSize int, replicas int, logFile string) (*DynamicLeader, error) {
	rpc, err := graft.NewNatsRpcFromConn(nc)
	if err != nil {
		return nil, err
	}
	errChan := make(chan error)
	stateChangeChan := make(chan graft.StateChange)
	handler := graft.NewChanHandler(stateChangeChan, errChan)
	clusterName := strings.ReplaceAll(subject, ".", "_")

	node, err := graft.New(graft.ClusterInfo{
		Name: clusterName,
		Size: clusterSize,
	}, handler, rpc, logFile)
	if err != nil {
		return nil, err
	}

	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}

	// The bucket holds the only copy of the redirect target. Keep it on as many
	// replicas as the replication stream, otherwise it is lost together with the
	// node that created it and the newly elected leader can neither read nor
	// write the redirect key.
	kv, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:   clusterName,
		TTL:      1 * time.Minute,
		Replicas: replicas,
	})
	if err != nil {
		return nil, err
	}

	dl := DynamicLeader{
		node:        node,
		localTarget: redirectTarget,
		readyCh:     make(chan struct{}, 1),
	}

	ticker := time.NewTicker(3 * time.Second)
	go func() {
		var retries int
		for {
			select {
			case sc := <-stateChangeChan:
				if sc.To == graft.LEADER {
					slog.Debug("i am the leader")
					_, err := kv.PutString(ctx, redirectKey, redirectTarget)
					if err != nil {
						slog.Error("leader failed to store redirect target", "error", err)
						continue
					}
					retries = 0
					dl.setTarget(redirectTarget)
					continue
				}
				if sc.From == graft.LEADER {
					slog.Debug("i am not the leader anymore")
				}
				redirect, err := kv.Get(ctx, redirectKey)
				if err != nil {
					slog.Error("failed to get redirect target", "error", err)
					dl.setTarget("")
					continue
				}
				retries = 0
				dl.setTarget(string(redirect.Value()))
			case err := <-errChan:
				slog.Error("leader election", "error", err)
			case <-ticker.C:
				if node.State() == graft.LEADER {
					_, err := kv.PutString(ctx, redirectKey, redirectTarget)
					if err != nil {
						retries++
						if retries >= 3 {
							slog.Error("leader failed to store redirect target", "error", err)
							dl.setTarget("")
							retries = 0
						}
						continue
					}
					retries = 0
					dl.setTarget(redirectTarget)
					continue
				}
				redirect, err := kv.Get(ctx, redirectKey)
				if err != nil {
					retries++
					if retries >= 3 {
						slog.Error("failed to get redirect target", "error", err)
						dl.setTarget("")
						retries = 0
					}
					continue
				}
				retries = 0
				dl.setTarget(string(redirect.Value()))
			case <-ctx.Done():
				ticker.Stop()
				node.Close()
				return
			}
		}
	}()
	return &dl, nil
}
