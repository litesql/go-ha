package ha

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	haconnect "github.com/litesql/go-ha/connect"
)

type NoopSubscriber struct{}

func (s *NoopSubscriber) DB() *sql.DB {
	return nil
}

func (s *NoopSubscriber) SetDB(db *sql.DB) {}

func (s *NoopSubscriber) Start() error {
	return nil
}

func (s *NoopSubscriber) LatestSeq() uint64 {
	return 0
}

func (*NoopSubscriber) RemoveConsumer(ctx context.Context, name string) error {
	return nil
}

func (*NoopSubscriber) DeliveredInfo(ctx context.Context, name string) (any, error) {
	return "", nil
}

func (*NoopSubscriber) HistoryBySeq(ctx context.Context, startSeq uint64) ([]haconnect.HistoryItem, error) {
	return nil, nil
}

func (*NoopSubscriber) HistoryByTime(ctx context.Context, duration time.Duration) ([]haconnect.HistoryItem, error) {
	return nil, nil
}

func (*NoopSubscriber) UndoBySeq(ctx context.Context, startSeq uint64, filter haconnect.UndoFilter, filterEntities map[string][]int64) error {
	return nil
}

func (*NoopSubscriber) UndoByTime(ctx context.Context, duration time.Duration, filter haconnect.UndoFilter, filterEntities map[string][]int64) error {
	return nil
}

func NewNoopSubscriber() *NoopSubscriber {
	return &NoopSubscriber{}
}

type NATSSubscriber struct {
	mu            sync.Mutex
	seqMu         sync.RWMutex
	started       bool
	nc            *nats.Conn
	js            jetstream.JetStream
	consumer      jetstream.Consumer
	consumeCtx    jetstream.ConsumeContext
	node          string
	durable       string
	stream        string
	subject       string
	streamSeq     uint64
	db            *sql.DB
	connProvider  ConnHooksProvider
	interceptor   ChangeSetInterceptor
	applyStrategy sqlStrategy
	telemetry     *openTelemetry
	seqNotify     seqBroadcaster
}

type NATSSubscriberConfig struct {
	Node         string
	Durable      string
	NatsConn     *nats.Conn
	Stream       string
	Subject      string
	Policy       string
	DB           *sql.DB
	ConnProvider ConnHooksProvider
	Interceptor  ChangeSetInterceptor
	RowIdentify  RowIdentify
}

func NewNATSSubscriber(cfg NATSSubscriberConfig) (*NATSSubscriber, error) {
	var (
		deliverPolicy jetstream.DeliverPolicy
		startSeq      uint64
		startTime     *time.Time
	)
	switch cfg.Policy {
	case "all", "":
		deliverPolicy = jetstream.DeliverAllPolicy
	case "last":
		deliverPolicy = jetstream.DeliverLastPolicy
	case "new":
		deliverPolicy = jetstream.DeliverNewPolicy
	default:
		matched, err := regexp.MatchString(`^by_start_sequence=\d+`, cfg.Policy)
		if err != nil {
			return nil, err
		}
		if matched {
			deliverPolicy = jetstream.DeliverByStartSequencePolicy
			_, err := fmt.Sscanf(cfg.Policy, "by_start_sequence=%d", &startSeq)
			if err != nil {
				return nil, fmt.Errorf("invalid subscriber start sequence: %w", err)
			}
			break
		}
		matched, err = regexp.MatchString(`^by_start_time=\w+`, cfg.Policy)
		if err != nil {
			return nil, err
		}
		if matched {
			deliverPolicy = jetstream.DeliverByStartTimePolicy
			dateTime := strings.TrimPrefix(cfg.Policy, "by_start_time=")
			t, err := time.Parse(time.DateTime, dateTime)
			if err != nil {
				return nil, fmt.Errorf("invalid subscriber start time: %w", err)
			}
			startTime = &t
			break
		}
		return nil, fmt.Errorf("invalid deliver policy: %s", cfg.Policy)
	}

	js, err := jetstream.New(cfg.NatsConn)
	if err != nil {
		return nil, err
	}

	strategy, err := getSqlStrategy(cfg.RowIdentify)
	if err != nil {
		return nil, err
	}

	s := NATSSubscriber{
		nc:            cfg.NatsConn,
		js:            js,
		node:          cfg.Node,
		durable:       cfg.Durable,
		stream:        cfg.Stream,
		subject:       cfg.Subject,
		db:            cfg.DB,
		connProvider:  cfg.ConnProvider,
		interceptor:   cfg.Interceptor,
		applyStrategy: strategy,
	}

	consumer, err := s.js.CreateConsumer(context.Background(), s.stream, jetstream.ConsumerConfig{
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: s.subject,
		Durable:       s.durable,
		Description:   s.node,
		DeliverPolicy: deliverPolicy,
		OptStartSeq:   startSeq,
		OptStartTime:  startTime,
		MaxAckPending: 1,
	})
	if err != nil {
		if !errors.Is(err, jetstream.ErrConsumerExists) {
			return nil, err
		}
		consumer, err = s.js.Consumer(context.Background(), s.stream, s.durable)
		if err != nil {
			return nil, err
		}
	}

	s.consumer = consumer
	return &s, nil
}

func (s *NATSSubscriber) DB() *sql.DB {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db
}

func (s *NATSSubscriber) SetDB(db *sql.DB) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.db = db
}

func (s *NATSSubscriber) Start() error {
	db := s.DB()
	if db == nil {
		return errors.New("subscriber database is not initialized")
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		return err
	}
	defer conn.Close()

	if s.connProvider != nil {
		err = s.connProvider.DisableHooks(conn)
		if err != nil {
			return err
		}
		defer s.connProvider.EnableHooks(conn)
	}

	ctx := ContextLocalDB(context.Background(), true)

	_, err = conn.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+controlTableName+"(subject TEXT UNIQUE, received_seq, updated_at DATETIME)")
	if err != nil {
		return err
	}

	var recv uint64
	err = conn.QueryRowContext(ctx, "SELECT received_seq FROM "+controlTableName+" WHERE subject = ?", s.subject).Scan(&recv)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	s.seqMu.Lock()
	s.streamSeq = recv
	s.seqMu.Unlock()
	s.seqNotify.broadcast()

	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return nil
	}
	consumeCtx, err := s.consumer.Consume(s.handler)
	if err != nil {
		s.mu.Unlock()
		slog.Error("failed to start replication consumer", "error", err, "durable", s.durable, "subject", s.subject)
		return err
	}
	s.consumeCtx = consumeCtx
	s.started = true
	s.mu.Unlock()

	return nil
}

func (s *NATSSubscriber) Close() error {
	s.mu.Lock()
	consumeCtx := s.consumeCtx
	s.consumeCtx = nil
	s.started = false
	s.mu.Unlock()
	if consumeCtx != nil {
		consumeCtx.Stop()
	}
	return nil
}

func (s *NATSSubscriber) LatestSeq() uint64 {
	s.seqMu.RLock()
	defer s.seqMu.RUnlock()
	return s.streamSeq
}

func (s *NATSSubscriber) SeqNotifyCh() <-chan struct{} {
	return s.seqNotify.notifyCh()
}

func (s *NATSSubscriber) RemoveConsumer(ctx context.Context, name string) error {
	stream, err := s.js.Stream(ctx, s.stream)
	if err != nil {
		return err
	}
	return stream.DeleteConsumer(ctx, name)
}

func (s *NATSSubscriber) DeliveredInfo(ctx context.Context, name string) (any, error) {
	stream, err := s.js.Stream(ctx, s.stream)
	if err != nil {
		return nil, err
	}
	if name != "" {
		consumer, err := stream.Consumer(ctx, name)
		if err != nil {
			return nil, err
		}
		info, err := consumer.Info(ctx)
		if err != nil {
			return nil, err
		}
		return info, nil
	}
	listConsumers := stream.ListConsumers(ctx)
	listInfo := make([]*jetstream.ConsumerInfo, 0)
	for info := range listConsumers.Info() {
		listInfo = append(listInfo, info)
	}
	if listConsumers.Err() != nil {
		return nil, listConsumers.Err()
	}
	return listInfo, nil
}

func (s *NATSSubscriber) HistoryBySeq(ctx context.Context, startSeq uint64) ([]haconnect.HistoryItem, error) {
	max := s.LatestSeq()
	if startSeq == 0 {
		startSeq = max
	}
	if startSeq == 0 || startSeq > max {
		return nil, fmt.Errorf("cannot retrieve history from %d transactions sequence, only %d transactions available in stream", startSeq, max)
	}

	slog.Debug("retrieve history", "subject", s.subject, "start_seq", startSeq)
	return s.history(ctx, jetstream.ConsumerConfig{
		AckPolicy:         jetstream.AckExplicitPolicy,
		FilterSubject:     s.subject,
		DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:       startSeq,
		MaxAckPending:     1,
		InactiveThreshold: 5 * time.Second,
	}, max)
}

func (s *NATSSubscriber) HistoryByTime(ctx context.Context, duration time.Duration) ([]haconnect.HistoryItem, error) {
	if duration <= 0 {
		return nil, fmt.Errorf("duration must be greater than 0")
	}
	startTime := time.Now().Add(-duration)
	s.mu.Lock()
	defer s.mu.Unlock()
	max := s.LatestSeq()
	slog.Debug("retrieve history by time", "subject", s.subject, "start_time", startTime)
	return s.history(ctx, jetstream.ConsumerConfig{
		AckPolicy:         jetstream.AckExplicitPolicy,
		FilterSubject:     s.subject,
		DeliverPolicy:     jetstream.DeliverByStartTimePolicy,
		OptStartTime:      &startTime,
		MaxAckPending:     1,
		InactiveThreshold: 5 * time.Second,
	}, max)
}

func (s *NATSSubscriber) UndoBySeq(ctx context.Context, startSeq uint64, filterType haconnect.UndoFilter, filterEntities map[string][]int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	max := s.LatestSeq()
	if startSeq == 0 {
		startSeq = max
	}
	if startSeq == 0 || startSeq > max {
		return fmt.Errorf("invalid transaction sequence %d, current stream sequence is %d", startSeq, max)
	}
	slog.Debug("starting undo", "subject", s.subject, "start_seq", startSeq)
	return s.undo(ctx, jetstream.ConsumerConfig{
		AckPolicy:         jetstream.AckExplicitPolicy,
		FilterSubject:     s.subject,
		DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:       startSeq,
		MaxAckPending:     1,
		InactiveThreshold: 5 * time.Second,
	}, max, filterType, filterEntities)
}

func (s *NATSSubscriber) UndoByTime(ctx context.Context, duration time.Duration, filterType haconnect.UndoFilter, filterEntities map[string][]int64) error {
	if duration <= 0 {
		return fmt.Errorf("duration must be greater than 0")
	}
	startTime := time.Now().Add(-duration)
	s.mu.Lock()
	defer s.mu.Unlock()
	max := s.LatestSeq()
	slog.Debug("starting undo by time", "subject", s.subject, "start_time", startTime)
	return s.undo(ctx, jetstream.ConsumerConfig{
		AckPolicy:         jetstream.AckExplicitPolicy,
		FilterSubject:     s.subject,
		DeliverPolicy:     jetstream.DeliverByStartTimePolicy,
		OptStartTime:      &startTime,
		MaxAckPending:     1,
		InactiveThreshold: 5 * time.Second,
	}, max, filterType, filterEntities)
}

func (s *NATSSubscriber) resolveSubjectTargetSeq(ctx context.Context, capSeq uint64) uint64 {
	stream, err := s.js.Stream(ctx, s.stream)
	if err != nil {
		return capSeq
	}
	lastMsg, err := stream.GetLastMsgForSubject(ctx, s.subject)
	if err != nil || lastMsg == nil {
		return 0
	}
	if capSeq > 0 && lastMsg.Sequence > capSeq {
		return capSeq
	}
	return lastMsg.Sequence
}

func (s *NATSSubscriber) deleteEphemeralConsumer(cons jetstream.Consumer) {
	if cons == nil || cons.CachedInfo() == nil || cons.CachedInfo().Name == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = s.js.DeleteConsumer(cleanupCtx, s.stream, cons.CachedInfo().Name)
}

func (s *NATSSubscriber) history(ctx context.Context, cc jetstream.ConsumerConfig, max uint64) ([]haconnect.HistoryItem, error) {
	targetSeq := s.resolveSubjectTargetSeq(ctx, max)
	if targetSeq == 0 {
		return nil, nil
	}
	cons, err := s.js.CreateConsumer(ctx, s.stream, cc)
	if err != nil {
		return nil, err
	}
	defer s.deleteEphemeralConsumer(cons)

	if info := cons.CachedInfo(); info != nil && info.NumPending == 0 {
		return []haconnect.HistoryItem{}, nil
	}

	var (
		stateMu  sync.Mutex
		items    = make([]haconnect.HistoryItem, 0)
		dedup    = make(map[uint64]struct{})
		done     = make(chan struct{}, 1)
		doneOnce sync.Once
		hasData  atomic.Bool
	)
	signalDone := func() {
		doneOnce.Do(func() {
			done <- struct{}{}
		})
	}

	iter, err := cons.Consume(func(msg jetstream.Msg) {
		hasData.Store(true)
		meta, err := msg.Metadata()
		if err != nil {
			slog.Error("failed to get message metadata for history", "error", err, "subject", msg.Subject())
			return
		}
		stateMu.Lock()
		if _, ok := dedup[meta.Sequence.Stream]; ok {
			stateMu.Unlock()
			if err := msg.Ack(); err != nil {
				slog.Error("failed to ack message for history", "error", err, "subject", msg.Subject(), "stream_seq", meta.Sequence.Stream)
			}
			if meta.Sequence.Stream >= targetSeq {
				signalDone()
			}
			return
		}
		dedup[meta.Sequence.Stream] = struct{}{}
		stateMu.Unlock()

		var cs ChangeSet
		err = json.Unmarshal(msg.Data(), &cs)
		if err != nil {
			slog.Error("failed to unmarshal replication message", "error", err, "stream_seq", meta.Sequence.Stream)
			_ = msg.Ack()
			if meta.Sequence.Stream >= targetSeq {
				signalDone()
			}
			return
		}
		if meta.Sequence.Stream <= max {
			cs.StreamSeq = meta.Sequence.Stream
			cs.SetStrategy(s.applyStrategy)
			item := cs.toItem()
			if len(item.SQL) > 0 {
				stateMu.Lock()
				items = append(items, item)
				stateMu.Unlock()
			}
		}
		if err := msg.Ack(); err != nil {
			slog.Error("failed to ack message for history", "error", err, "subject", msg.Subject(), "stream_seq", meta.Sequence.Stream)
		}
		if meta.Sequence.Stream >= targetSeq {
			signalDone()
		}
	})
	if err != nil {
		return nil, err
	}
	defer iter.Stop()

	timeout := time.NewTimer(30 * time.Second)
	defer timeout.Stop()

	select {
	case <-iter.Closed():
		return nil, fmt.Errorf("consumer was closed while retrieving history")
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-done:
		stateMu.Lock()
		defer stateMu.Unlock()
		return items, nil
	case <-timeout.C:
		if !hasData.Load() {
			return nil, fmt.Errorf("timed out: no history data available in stream")
		}
		stateMu.Lock()
		defer stateMu.Unlock()
		return items, nil
	}
}

func (s *NATSSubscriber) undo(ctx context.Context, cc jetstream.ConsumerConfig, max uint64, filter haconnect.UndoFilter, tableIds map[string][]int64) error {
	targetSeq := s.resolveSubjectTargetSeq(ctx, max)
	if targetSeq == 0 {
		return nil
	}
	cons, err := s.js.CreateConsumer(ctx, s.stream, cc)
	if err != nil {
		return err
	}
	defer s.deleteEphemeralConsumer(cons)

	if info := cons.CachedInfo(); info != nil && info.NumPending == 0 {
		return nil
	}

	var undoChangeSet ChangeSet
	undoChangeSet.ProcessID = processID
	undoChangeSet.Node = s.node
	undoChangeSet.Subject = s.subject
	undoChangeSet.SetStrategy(s.applyStrategy)
	undoChangeSet.SetConnProvider(s.connProvider)
	undoChangeSet.SetInterceptor(s.interceptor)

	var (
		stateMu  sync.Mutex
		dedup    = make(map[uint64]struct{})
		done     = make(chan struct{}, 1)
		doneOnce sync.Once
		hasData  atomic.Bool
		first    = true
	)
	signalDone := func() {
		doneOnce.Do(func() {
			done <- struct{}{}
		})
	}

	iter, err := cons.Consume(func(msg jetstream.Msg) {
		hasData.Store(true)
		meta, err := msg.Metadata()
		if err != nil {
			slog.Error("failed to get message metadata for undo", "error", err, "subject", msg.Subject())
			return
		}
		stateMu.Lock()
		if _, ok := dedup[meta.Sequence.Stream]; ok {
			stateMu.Unlock()
			if err := msg.Ack(); err != nil {
				slog.Error("failed to ack message for undo", "error", err, "subject", msg.Subject(), "stream_seq", meta.Sequence.Stream)
			}
			if meta.Sequence.Stream >= targetSeq {
				signalDone()
			}
			return
		}
		dedup[meta.Sequence.Stream] = struct{}{}
		stateMu.Unlock()

		var cs ChangeSet
		err = json.Unmarshal(msg.Data(), &cs)
		if err != nil {
			slog.Error("failed to unmarshal replication message", "error", err, "stream_seq", meta.Sequence.Stream)
			if err := msg.Ack(); err != nil {
				slog.Error("failed to ack message for undo", "error", err, "subject", msg.Subject(), "stream_seq", meta.Sequence.Stream)
			}
			if meta.Sequence.Stream >= targetSeq {
				signalDone()
			}
			return
		}
		if meta.Sequence.Stream <= max {
			stateMu.Lock()
			if first && len(tableIds) == 0 && filter != haconnect.UndoFilterNone {
				first = false
				tableIds = make(map[string][]int64)
				for _, change := range cs.Changes {
					switch change.Operation {
					case "INSERT":
						tableIds[change.Table] = append(tableIds[change.Table], change.NewRowID)
					case "DELETE":
						tableIds[change.Table] = append(tableIds[change.Table], change.OldRowID)
					case "UPDATE":
						tableIds[change.Table] = append(tableIds[change.Table], change.OldRowID, change.NewRowID)
					}
				}
				slog.Debug("filtering undo changes by affected tables and rowids", "subject", s.subject, "table_ids", tableIds)
			}
			affected := true
			if filter == haconnect.UndoFilterTransaction {
				affected = false
				for _, change := range cs.Changes {
					for _, rowid := range tableIds[change.Table] {
						if change.OldRowID == rowid || change.NewRowID == rowid {
							affected = true
							break
						}
					}
					if affected {
						break
					}
				}
			}

			if affected {
				undoChangeSet.Changes = append(undoChangeSet.Changes, cs.Changes...)
			}
			stateMu.Unlock()
		}
		if err := msg.Ack(); err != nil {
			slog.Error("failed to ack message for undo", "error", err, "subject", msg.Subject(), "stream_seq", meta.Sequence.Stream)
		}
		if meta.Sequence.Stream >= targetSeq {
			signalDone()
		}
	})
	if err != nil {
		return err
	}
	defer iter.Stop()

	timeout := time.NewTimer(30 * time.Second)
	defer timeout.Stop()

	select {
	case <-iter.Closed():
		return fmt.Errorf("consumer was closed while retrieving history for undo")
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		iter.Stop()
		stateMu.Lock()
		if filter == haconnect.UndoFilterEntity {
			undoChangeSet.Changes = filterEntityChanges(undoChangeSet.Changes, tableIds)
		}
		undoChangeSet.Changes = reverseChanges(undoChangeSet.Changes)
		slices.Reverse(undoChangeSet.Changes)
		stateMu.Unlock()
		return propagateChangeSet(ctx, undoChangeSet, s.DB())
	case <-timeout.C:
		if !hasData.Load() {
			return fmt.Errorf("timed out: no history data available in stream for undo")
		}
		iter.Stop()
		stateMu.Lock()
		if filter == haconnect.UndoFilterEntity {
			undoChangeSet.Changes = filterEntityChanges(undoChangeSet.Changes, tableIds)
		}
		undoChangeSet.Changes = reverseChanges(undoChangeSet.Changes)
		slices.Reverse(undoChangeSet.Changes)
		stateMu.Unlock()
		return propagateChangeSet(ctx, undoChangeSet, s.DB())
	}
}

func propagateChangeSet(ctx context.Context, cs ChangeSet, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return cs.propagate(ctx, conn)
}

func (s *NATSSubscriber) recordSelfSequence(meta *jetstream.MsgMetadata, cs *ChangeSet) error {
	db := s.DB()
	conn, err := db.Conn(context.Background())
	if err != nil {
		slog.Error("failed to get db conn to process replication message", "error", err)
		return err
	}
	defer conn.Close()

	if s.connProvider != nil {
		err = s.connProvider.DisableHooks(conn)
		if err != nil {
			slog.Error("failed to disable hooks on db conn to process replication message", "error", err)
			return err
		}
		defer s.connProvider.EnableHooks(conn)
	}

	localCtx := ContextLocalDB(context.Background(), true)
	if cs != nil {
		if recorder, ok := s.interceptor.(selfChangeSetRecorder); ok {
			if err := recorder.recordSelfChangeSet(localCtx, cs, conn); err != nil {
				slog.Debug("failed to record self changeset in interceptor", "subject", s.subject, "seq", meta.Sequence.Stream, "error", err)
			}
		}
	}

	_, err = conn.ExecContext(localCtx,
		"REPLACE INTO "+controlTableName+"(subject, received_seq, updated_at) VALUES(?, ?, ?)",
		s.subject, meta.Sequence.Stream, time.Now().Format(time.RFC3339Nano))
	if err != nil {
		slog.Debug("failed to update "+controlTableName+" table", "subject", s.subject, "seq", meta.Sequence.Stream, "error", err)
	}
	return nil
}

func (s *NATSSubscriber) handler(msg jetstream.Msg) {
	meta, err := msg.Metadata()
	if err != nil {
		slog.Error("failed to get message metadata", "error", err, "subject", msg.Subject())
		return
	}

	// Fast-path: skip JSON unmarshaling of our own published messages when NATS headers
	// identify this process and the configured interceptor does not need the ChangeSet payload.
	_, needsSelfRecord := s.interceptor.(selfChangeSetRecorder)
	if !needsSelfRecord {
		if hdrs := msg.Headers(); len(hdrs) > 0 &&
			hdrs.Get(natsHeaderNode) == s.node &&
			hdrs.Get(natsHeaderProcessID) == processIDStr {
			if err := s.recordSelfSequence(meta, nil); err != nil {
				return
			}
			s.ack(msg, meta)
			return
		}
	}

	var cs ChangeSet
	cs.StreamSeq = meta.Sequence.Stream
	cs.Subject = s.subject
	cs.SetStrategy(s.applyStrategy)
	cs.SetConnProvider(s.connProvider)
	cs.SetInterceptor(s.interceptor)
	err = json.Unmarshal(msg.Data(), &cs)
	if err != nil {
		slog.Error("failed to unmarshal replication message", "error", err, "stream_seq", cs.StreamSeq)
		s.ack(msg, meta)
		return
	}
	if cs.Node == s.node && cs.ProcessID == processID {
		// Ignore changes originated from this process and node itself
		if err := s.recordSelfSequence(meta, &cs); err != nil {
			return
		}
		s.ack(msg, meta)
		return
	}
	slog.Debug("received replication message", "subject", msg.Subject(), "node", cs.Node, "changes", len(cs.Changes), "seq", meta.Sequence.Stream)
	var (
		ctx     = context.Background()
		span    trace.Span
		started time.Time
	)
	if s.telemetry != nil {
		ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(cs.TraceContext))
		ctx, span = s.telemetry.tracer.Start(ctx, "go_ha.replication.apply")
		started = time.Now()
		span.SetAttributes(
			attribute.String("node", s.node),
			attribute.String("replication_id", cs.Filename),
			attribute.Int64("replication.sequence", sequenceToInt64(meta.Sequence.Stream)),
			attribute.Int("changeset.change_count", len(cs.Changes)),
		)
	}
	err = cs.Apply(ctx, s.DB())
	if s.telemetry != nil {
		s.telemetry.recordApply(ctx, started, err, s.node, cs.Filename)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}
	if err != nil {
		slog.Error("failed to apply replication message", "error", err, "stream_seq", cs.StreamSeq)
		return
	}
	s.ack(msg, meta)
}

func (s *NATSSubscriber) ack(msg jetstream.Msg, meta *jetstream.MsgMetadata) {
	err := msg.Ack()
	if err != nil {
		slog.Error("failed to ack message", "error", err, "subject", msg.Subject(), "stream_seq", meta.Sequence.Stream)
	}
	advanced := false
	s.seqMu.Lock()
	if meta.Sequence.Stream > s.streamSeq {
		s.streamSeq = meta.Sequence.Stream
		advanced = true
	}
	s.seqMu.Unlock()
	if advanced {
		s.seqNotify.broadcast()
	}
}

type DBSubscriber struct {
	historyDB     *sql.DB
	db            *sql.DB
	mu            sync.RWMutex
	connProvider  ConnHooksProvider
	interceptor   ChangeSetInterceptor
	applyStrategy sqlStrategy
	cachedSeq     atomic.Uint64
	seqShared     atomic.Bool
	seqNotify     seqBroadcaster

	subject string
}

type DBSubscriberConfig struct {
	HistoryDB    *sql.DB
	DB           *sql.DB
	ConnProvider ConnHooksProvider
	Interceptor  ChangeSetInterceptor
	RowIdentify  RowIdentify
}

func NewDBSubscriber(cfg DBSubscriberConfig) (*DBSubscriber, error) {
	strategy, err := getSqlStrategy(cfg.RowIdentify)
	if err != nil {
		return nil, err
	}
	return &DBSubscriber{
		historyDB:     cfg.HistoryDB,
		db:            cfg.DB,
		connProvider:  cfg.ConnProvider,
		interceptor:   cfg.Interceptor,
		applyStrategy: strategy,
	}, nil
}

func (s *DBSubscriber) DB() *sql.DB {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.db
}

func (s *DBSubscriber) SetDB(db *sql.DB) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.db = db
}

func (s *DBSubscriber) notifySequence(seq uint64) {
	for {
		cur := s.cachedSeq.Load()
		if seq <= cur {
			return
		}
		if s.cachedSeq.CompareAndSwap(cur, seq) {
			s.seqShared.Store(true)
			s.seqNotify.broadcast()
			return
		}
	}
}

func (s *DBSubscriber) SeqNotifyCh() <-chan struct{} {
	return s.seqNotify.notifyCh()
}

func (s *DBSubscriber) Start() error {
	var seq sql.NullInt64
	if err := s.historyDB.QueryRowContext(ContextLocalDB(context.Background(), true), "SELECT MAX(seq) FROM ha_changesets").Scan(&seq); err == nil && seq.Valid && seq.Int64 > 0 {
		s.cachedSeq.Store(uint64(seq.Int64))
	}
	return s.historyDB.QueryRowContext(ContextLocalDB(context.Background(), true), "SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&s.subject)
}

func (s *DBSubscriber) LatestSeq() uint64 {
	if s.historyDB == nil {
		return 0
	}
	if s.seqShared.Load() {
		return s.cachedSeq.Load()
	}
	var seq sql.NullInt64
	err := s.historyDB.QueryRowContext(ContextLocalDB(context.Background(), true), "SELECT MAX(seq) FROM ha_changesets").Scan(&seq)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0
		}
		slog.Error("failed to get latest changeset sequence", "error", err)
		return 0
	}
	if !seq.Valid || seq.Int64 <= 0 {
		return 0
	}
	return uint64(seq.Int64)
}

func (s *DBSubscriber) RemoveConsumer(ctx context.Context, name string) error {
	return nil
}

func (s *DBSubscriber) DeliveredInfo(ctx context.Context, name string) (any, error) {
	return nil, nil
}

func (s *DBSubscriber) HistoryBySeq(ctx context.Context, startSeq uint64) ([]haconnect.HistoryItem, error) {
	if startSeq == 0 {
		startSeq = s.LatestSeq()
	}
	rows, err := s.historyDB.QueryContext(ContextLocalDB(ctx, true), "SELECT seq, changeset FROM ha_changesets WHERE seq >= ? ORDER BY seq ASC", startSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]haconnect.HistoryItem, 0)
	for rows.Next() {
		var seq uint64
		var data []byte
		err = rows.Scan(&seq, &data)
		if err != nil {
			slog.Error("failed to scan changeset row", "error", err)
			continue
		}
		var cs ChangeSet
		err = json.Unmarshal(data, &cs)
		if err != nil {
			slog.Error("failed to unmarshal changeset data", "error", err, "seq", seq)
			continue
		}
		cs.StreamSeq = seq
		cs.SetStrategy(s.applyStrategy)
		item := cs.toItem()
		if len(item.SQL) > 0 {
			items = append(items, item)
		}
	}
	return items, rows.Err()
}

func (s *DBSubscriber) HistoryByTime(ctx context.Context, duration time.Duration) ([]haconnect.HistoryItem, error) {
	rows, err := s.historyDB.QueryContext(ContextLocalDB(ctx, true), "SELECT seq, changeset FROM ha_changesets WHERE timestamp >= ? ORDER BY seq ASC", fmt.Sprint(time.Now().Add(-duration).UnixNano()))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]haconnect.HistoryItem, 0)
	for rows.Next() {
		var seq uint64
		var data []byte
		err = rows.Scan(&seq, &data)
		if err != nil {
			slog.Error("failed to scan changeset row", "error", err)
			continue
		}
		var cs ChangeSet
		err = json.Unmarshal(data, &cs)
		if err != nil {
			slog.Error("failed to unmarshal changeset data", "error", err, "seq", seq)
			continue
		}
		cs.StreamSeq = seq
		cs.SetStrategy(s.applyStrategy)
		item := cs.toItem()
		if len(item.SQL) > 0 {
			items = append(items, item)
		}
	}
	return items, rows.Err()
}

func (s *DBSubscriber) UndoBySeq(ctx context.Context, startSeq uint64, filter haconnect.UndoFilter, filterEntities map[string][]int64) error {
	max := s.LatestSeq()
	if startSeq == 0 {
		startSeq = max
	}
	if startSeq == 0 || startSeq > max {
		return fmt.Errorf("invalid transaction sequence %d, current stream sequence is %d", startSeq, max)
	}
	slog.Debug("starting undo", "subject", s.subject, "start_seq", startSeq)
	return s.undo(ctx, filter, filterEntities, "SELECT changeset FROM ha_changesets WHERE seq >= ? ORDER BY seq ASC", startSeq)
}

func (s *DBSubscriber) UndoByTime(ctx context.Context, duration time.Duration, filterType haconnect.UndoFilter, filterEntities map[string][]int64) error {
	if duration <= 0 {
		return fmt.Errorf("duration must be greater than 0")
	}

	startTime := time.Now().Add(-duration)
	slog.Debug("starting undo by time", "subject", s.subject, "start_time", startTime)
	return s.undo(ctx, filterType, filterEntities, "SELECT changeset FROM ha_changesets WHERE timestamp >= ? ORDER BY seq ASC", fmt.Sprint(startTime.UnixNano()))
}

func (s *DBSubscriber) undo(ctx context.Context, filter haconnect.UndoFilter, tableIds map[string][]int64, query string, args ...any) error {
	var undoChangeSet ChangeSet
	undoChangeSet.ProcessID = processID
	undoChangeSet.Subject = s.subject
	undoChangeSet.SetStrategy(s.applyStrategy)
	undoChangeSet.SetConnProvider(s.connProvider)
	undoChangeSet.SetInterceptor(s.interceptor)
	rows, err := s.historyDB.QueryContext(ContextLocalDB(ctx, true), query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	first := true
	for rows.Next() {
		var data []byte
		err = rows.Scan(&data)
		if err != nil {
			return fmt.Errorf("failed to scan changeset row for undo: %w", err)
		}
		var cs ChangeSet
		err = json.Unmarshal(data, &cs)
		if err != nil {
			return fmt.Errorf("failed to unmarshal changeset data for undo: %w", err)
		}
		if first && len(tableIds) == 0 && filter != haconnect.UndoFilterNone {
			first = false
			tableIds = make(map[string][]int64)
			for _, change := range cs.Changes {
				switch change.Operation {
				case "INSERT":
					tableIds[change.Table] = append(tableIds[change.Table], change.NewRowID)
				case "DELETE":
					tableIds[change.Table] = append(tableIds[change.Table], change.OldRowID)
				case "UPDATE":
					tableIds[change.Table] = append(tableIds[change.Table], change.OldRowID, change.NewRowID)
				}
			}
			slog.Debug("filtering undo changes by affected tables and rowids", "subject", s.subject, "table_ids", tableIds, "undo_filter", filter)
		}
		if filter == haconnect.UndoFilterTransaction {
			affected := false
			for _, change := range cs.Changes {
				for _, rowid := range tableIds[change.Table] {
					if change.OldRowID == rowid || change.NewRowID == rowid {
						affected = true
						break
					}
				}
				if affected {
					break
				}
			}
			if !affected {
				continue
			}
		}
		undoChangeSet.Changes = append(undoChangeSet.Changes, cs.Changes...)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if filter == haconnect.UndoFilterEntity {
		undoChangeSet.Changes = filterEntityChanges(undoChangeSet.Changes, tableIds)
	}
	undoChangeSet.Changes = reverseChanges(undoChangeSet.Changes)
	slices.Reverse(undoChangeSet.Changes)
	return propagateChangeSet(ctx, undoChangeSet, s.DB())
}

func filterEntityChanges(changes []Change, tableIds map[string][]int64) []Change {
	if len(tableIds) == 0 {
		return []Change{}
	}
	var filtered []Change
	for _, change := range changes {
		for _, rowid := range tableIds[change.Table] {
			if change.OldRowID == rowid || change.NewRowID == rowid {
				filtered = append(filtered, change)
				break
			}
		}
	}
	return filtered
}

func reverseChanges(changes []Change) []Change {
	reversed := make([]Change, 0, len(changes))
	for _, change := range changes {
		if change.Operation == "INSERT" || change.Operation == "DELETE" || change.Operation == "UPDATE" {
			reversed = append(reversed, change.Reverse())
		}
	}
	return reversed
}

func getSqlStrategy(rowIdentify RowIdentify) (sqlStrategy, error) {
	var strategy sqlStrategy
	switch rowIdentify {
	case PK:
		strategy = pkIdentifyStrategy{}
	case Rowid:
		strategy = rowidIdentifyStrategy{}
	case Full:
		strategy = fullIdentifyStrategy{}
	default:
		return nil, fmt.Errorf("invalid row identify strategy: %v", rowIdentify)
	}
	return strategy, nil
}
