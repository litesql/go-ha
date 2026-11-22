package ha

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type SequenceProvider interface {
	LatestSeq() uint64
}

type NoopSnapshotter struct {
	seq uint64
}

func (s *NoopSnapshotter) LatestSnapshotTime() time.Time {
	return time.Time{}
}

func (s *NoopSnapshotter) DB() *sql.DB {
	return nil
}

func (s *NoopSnapshotter) SetDB(_ *sql.DB) {}

func (s *NoopSnapshotter) Start() {}

func (s *NoopSnapshotter) TakeSnapshot(ctx context.Context) (sequence uint64, err error) {
	s.seq++
	return s.seq, nil
}

func (s *NoopSnapshotter) LatestSnapshot(ctx context.Context) (uint64, io.ReadCloser, error) {
	return s.seq, io.NopCloser(bytes.NewReader([]byte{})), nil
}

func NewNoopSnapshotter() *NoopSnapshotter {
	return &NoopSnapshotter{}
}

type BackupFn func(context.Context, *sql.DB, io.Writer) error

type NATSSnapshotter struct {
	started           bool
	backupFn          BackupFn
	objectStore       jetstream.ObjectStore
	seqProvider       SequenceProvider
	objectName        string
	latestSnapshotSeq uint64
	latestSnapshotAt  time.Time
	db                *sql.DB
	interval          time.Duration
	telemetry         *openTelemetry
	nodeName          string
	replicationID     string
	stopCh            chan struct{}
	closeOnce         sync.Once
	mu                sync.Mutex
}

func NewNATSSnapshotter(ctx context.Context, nc *nats.Conn, replicas int, stream string, db *sql.DB, backupFn BackupFn, interval time.Duration, sequenceProvider SequenceProvider, objectName string) (*NATSSnapshotter, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	bucketName := stream + "_SNAPSHOTS"
	objectStore, err := js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{
		Bucket:      bucketName,
		Storage:     jetstream.FileStorage,
		Compression: true,
		Replicas:    replicas,
	})
	if err != nil {
		if !errors.Is(err, jetstream.ErrBucketExists) {
			return nil, err
		}
		objectStore, err = js.ObjectStore(ctx, bucketName)
		if err != nil {
			return nil, err
		}
	}
	s := &NATSSnapshotter{
		backupFn:    backupFn,
		objectStore: objectStore,
		seqProvider: sequenceProvider,
		objectName:  objectName,
		db:          db,
		interval:    interval,
		stopCh:      make(chan struct{}),
	}
	s.latestSnapshotSeq, _ = s.LatestSnapshotSequence(ctx)
	if info, err := objectStore.GetInfo(ctx, objectName); err == nil {
		s.latestSnapshotAt = info.ModTime
	}
	return s, nil
}

func (s *NATSSnapshotter) DB() *sql.DB {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db
}

func (s *NATSSnapshotter) SetDB(db *sql.DB) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.db = db
}

func (s *NATSSnapshotter) LatestSnapshotTime() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.latestSnapshotAt
}

func (s *NATSSnapshotter) Close() error {
	s.closeOnce.Do(func() {
		if s.stopCh != nil {
			close(s.stopCh)
		}
	})
	return nil
}

func (s *NATSSnapshotter) Start() {
	if s.interval <= 0 {
		return
	}
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	if s.stopCh == nil {
		s.stopCh = make(chan struct{})
	}
	stopCh := s.stopCh
	s.started = true
	s.mu.Unlock()
	go func() {
		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			default:
			}
			sequence, err := s.TakeSnapshot(context.Background())
			if err != nil {
				slog.Error("failed to take snapshot", "error", err)
			} else if sequence > 0 {
				slog.Debug("snapshot taken", "sequence", sequence)
			}
			select {
			case <-stopCh:
				return
			case <-ticker.C:
			}
		}
	}()
}

func (s *NATSSnapshotter) TakeSnapshot(ctx context.Context) (sequence uint64, err error) {
	var started time.Time
	var span trace.Span
	if s.telemetry != nil {
		ctx, span = s.telemetry.tracer.Start(ctx, "go_ha.snapshot.create")
		started = time.Now()
		defer func() {
			s.telemetry.recordSnapshot(ctx, started, sequence, err, s.nodeName, s.replicationID)
			span.SetAttributes(attribute.Int64("snapshot.sequence", sequenceToInt64(sequence)))
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			span.End()
		}()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sequence = s.seqProvider.LatestSeq()
	if sequence <= s.latestSnapshotSeq {
		return 0, nil
	}
	headers := make(nats.Header)
	headers.Set("seq", fmt.Sprint(sequence))
	bkpFile := fmt.Sprintf("bkp_%s_%d", s.objectName, time.Now().UnixNano())
	if err := s.objectStore.UpdateMeta(ctx, s.objectName, jetstream.ObjectMeta{
		Name: bkpFile,
	}); err != nil && !errors.Is(err, jetstream.ErrUpdateMetaDeleted) {
		return 0, err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err == nil {
			_ = s.objectStore.Delete(cleanupCtx, bkpFile)
		} else {
			_ = s.objectStore.UpdateMeta(cleanupCtx, bkpFile, jetstream.ObjectMeta{
				Name: s.objectName,
			})
		}
	}()

	reader, writer := io.Pipe()
	errReaderCh := make(chan error, 1)
	errWriterCh := make(chan error, 1)
	db := s.db
	go func() {
		errWriterCh <- s.backupFn(ctx, db, writer)
	}()

	go func() {
		info, putErr := s.objectStore.Put(ctx, jetstream.ObjectMeta{
			Name:    s.objectName,
			Headers: headers,
		}, reader)
		if putErr != nil {
			_ = reader.CloseWithError(putErr)
			errReaderCh <- putErr
		} else {
			s.latestSnapshotSeq = sequence
			s.latestSnapshotAt = info.ModTime
			slog.Debug("snapshot stored", "bucket", info.Bucket, "name", info.Name, "size", info.Size, "modTime", info.ModTime)
			errReaderCh <- nil
		}
	}()

	select {
	case err2 := <-errWriterCh:
		if err2 != nil {
			_ = writer.CloseWithError(err2)
			err = errors.Join(err, err2)
		} else {
			_ = writer.Close()
		}
		select {
		case err2 := <-errReaderCh:
			err = errors.Join(err, err2)
		case <-ctx.Done():
			_ = reader.CloseWithError(ctx.Err())
			err = errors.Join(err, ctx.Err())
		}
	case err2 := <-errReaderCh:
		err = errors.Join(err, err2)
		select {
		case err2 := <-errWriterCh:
			if err2 != nil {
				_ = writer.CloseWithError(err2)
				err = errors.Join(err, err2)
			} else {
				_ = writer.Close()
			}
		case <-ctx.Done():
			_ = writer.CloseWithError(ctx.Err())
			err = errors.Join(err, ctx.Err())
		}
	case <-ctx.Done():
		_ = writer.CloseWithError(ctx.Err())
		_ = reader.CloseWithError(ctx.Err())
		err = ctx.Err()
	}

	return
}

func (s *NATSSnapshotter) LatestSnapshot(ctx context.Context) (uint64, io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	info, err := s.objectStore.GetInfo(ctx, s.objectName)
	if err != nil {
		return 0, nil, err
	}
	sequenceStr := info.Headers.Get("seq")
	var sequence uint64
	if sequenceStr != "" {
		sequence, err = strconv.ParseUint(sequenceStr, 10, 64)
		if err != nil {
			return 0, nil, fmt.Errorf("convert sequence header: %w", err)
		}
	}

	reader, err := s.objectStore.Get(ctx, s.objectName)
	return sequence, reader, err
}

func (s *NATSSnapshotter) LatestSnapshotSequence(ctx context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	info, err := s.objectStore.GetInfo(ctx, s.objectName)
	if err != nil {
		return 0, err
	}
	sequenceStr := info.Headers.Get("seq")
	var sequence uint64
	if sequenceStr != "" {
		sequence, err = strconv.ParseUint(sequenceStr, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("convert sequence header: %w", err)
		}
	}
	return sequence, err
}
