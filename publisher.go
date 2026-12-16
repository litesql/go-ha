package ha

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	sqlv1 "github.com/litesql/go-ha/api/sql/v1"
	haconnect "github.com/litesql/go-ha/connect"
)

const (
	natsHeaderNode      = "Ha-Node"
	natsHeaderProcessID = "Ha-Process-Id"
)

var (
	processID    = time.Now().UnixNano()
	processIDStr = strconv.FormatInt(processID, 10)
)

type NoopPublisher struct{}

func (p *NoopPublisher) Publish(ctx context.Context, cs *ChangeSet) error {
	return nil
}

func (p *NoopPublisher) Sequence() uint64 {
	return 0
}

func NewNoopPublisher() *NoopPublisher {
	return &NoopPublisher{}
}

type ChangeSetSerializer func(*ChangeSet) ([]byte, error)

type WriterPublisher struct {
	writer     io.Writer
	serializer ChangeSetSerializer
}

func NewWriterPublisher(w io.Writer, serializer ChangeSetSerializer) *WriterPublisher {
	return &WriterPublisher{
		writer:     w,
		serializer: serializer,
	}
}

func (p *WriterPublisher) Publish(ctx context.Context, cs *ChangeSet) error {
	b, err := p.serializer(cs)
	if err != nil {
		return err
	}
	_, err = p.writer.Write(b)
	return err
}

func (p *WriterPublisher) Sequence() uint64 {
	return 0
}

func NewJSONPublisher(w io.Writer) *JSONPublisher {
	return &JSONPublisher{
		writer: w,
	}
}

type JSONPublisher struct {
	writer io.Writer
}

func (p *JSONPublisher) Publish(ctx context.Context, cs *ChangeSet) error {
	b, err := json.Marshal(cs)
	if err != nil {
		return err
	}
	_, err = p.writer.Write(b)
	return err
}

func (p *JSONPublisher) Sequence() uint64 {
	return 0
}

type NATSPublisher struct {
	nc              *nats.Conn
	js              jetstream.JetStream
	timeout         time.Duration
	seqMu           sync.RWMutex
	sequence        uint64
	contiguousStart uint64
	subject         string
	seqNotify       seqBroadcaster
}

func NewNATSPublisher(nc *nats.Conn, subject string, timeout time.Duration, streamConfig *jetstream.StreamConfig) (*NATSPublisher, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if streamConfig != nil {
		// Create a stream to hold the Replication messages
		_, err = js.CreateOrUpdateStream(ctx, *streamConfig)
		if err != nil {
			return nil, err
		}
	}
	return &NATSPublisher{
		nc:      nc,
		js:      js,
		timeout: timeout,
		subject: subject,
	}, nil
}

func (p *NATSPublisher) Publish(ctx context.Context, cs *ChangeSet) error {
	cs.ProcessID = processID
	data, err := json.Marshal(cs)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	messageID := sha256.Sum256(data)

	hdr := make(nats.Header, 2)
	hdr.Set(natsHeaderNode, cs.Node)
	hdr.Set(natsHeaderProcessID, processIDStr)
	msg := &nats.Msg{
		Subject: p.subject,
		Header:  hdr,
		Data:    data,
	}
	pubAck, err := p.js.PublishMsg(ctx, msg, jetstream.WithMsgID(hex.EncodeToString(messageID[:])))
	if err != nil {
		return err
	}
	advanced := false
	p.seqMu.Lock()
	if pubAck.Sequence > p.sequence {
		if p.sequence > 0 && pubAck.Sequence == p.sequence+1 {
			p.sequence = pubAck.Sequence
		} else {
			p.contiguousStart = pubAck.Sequence
			p.sequence = pubAck.Sequence
		}
		advanced = true
	}
	p.seqMu.Unlock()
	if advanced {
		p.seqNotify.broadcast()
	}
	slog.Debug("published replication message", "stream", pubAck.Stream, "seq", pubAck.Sequence, "subject", p.subject, "duplicate", pubAck.Duplicate)
	return nil
}

func (p *NATSPublisher) Sequence() uint64 {
	p.seqMu.RLock()
	defer p.seqMu.RUnlock()
	return p.sequence
}

func (p *NATSPublisher) SequenceRange() (uint64, uint64) {
	p.seqMu.RLock()
	defer p.seqMu.RUnlock()
	return p.contiguousStart, p.sequence
}

func (p *NATSPublisher) SeqNotifyCh() <-chan struct{} {
	return p.seqNotify.notifyCh()
}

func NewAsyncNATSPublisher(nc *nats.Conn, subject string, timeout time.Duration, streamConfig *jetstream.StreamConfig, outboxBatchSize int) (*OutboxPublisher, error) {
	pub, err := NewNATSPublisher(nc, subject, timeout, streamConfig)
	if err != nil {
		return nil, err
	}

	return NewOutboxPublisher(pub, subject, outboxBatchSize), nil
}

type DBPublisher struct {
	db        *sql.DB
	mu        sync.Mutex
	maxAge    time.Duration
	closeOnce sync.Once
	quit      chan struct{}
	cachedSeq atomic.Uint64
	seqLoaded atomic.Bool
	seqNotify seqBroadcaster
	sharedSub *DBSubscriber
}

func NewDBPublisher(db *sql.DB, maxAge time.Duration) (*DBPublisher, error) {
	p := &DBPublisher{
		db:     db,
		maxAge: maxAge,
		quit:   make(chan struct{}),
	}
	go p.cleaner()
	return p, nil
}

func (p *DBPublisher) Publish(ctx context.Context, cs *ChangeSet) error {
	data, err := json.Marshal(cs)
	if err != nil {
		return err
	}
	p.mu.Lock()
	res, err := p.db.Exec("INSERT INTO ha_changesets(changeset) VALUES(?)", data)
	if err != nil {
		p.mu.Unlock()
		return err
	}
	var seq uint64
	if id, idErr := res.LastInsertId(); idErr == nil && id > 0 {
		seq = uint64(id)
		p.cachedSeq.Store(seq)
		p.seqLoaded.Store(true)
	} else {
		p.seqLoaded.Store(false)
	}
	p.mu.Unlock()

	if p.sharedSub != nil && seq > 0 {
		p.sharedSub.notifySequence(seq)
	}
	p.seqNotify.broadcast()
	return nil
}

func (p *DBPublisher) Sequence() uint64 {
	if p.db == nil {
		return 0
	}
	if p.seqLoaded.Load() {
		return p.cachedSeq.Load()
	}
	var seq sql.NullInt64
	err := p.db.QueryRow("SELECT MAX(seq) FROM ha_changesets").Scan(&seq)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			slog.Error("db publisher query last sequence", "error", err)
		}
		return 0
	}
	if !seq.Valid || seq.Int64 <= 0 {
		p.cachedSeq.Store(0)
		p.seqLoaded.Store(true)
		return 0
	}
	val := uint64(seq.Int64)
	p.cachedSeq.Store(val)
	p.seqLoaded.Store(true)
	return val
}

func (p *DBPublisher) SeqNotifyCh() <-chan struct{} {
	return p.seqNotify.notifyCh()
}

func (p *DBPublisher) Close() error {
	p.closeOnce.Do(func() {
		if p.quit != nil {
			close(p.quit)
		}
	})
	return nil
}

func (p *DBPublisher) cleaner() {
	if p.maxAge <= 0 {
		return
	}
	ticker := time.NewTicker(p.maxAge / 2)
	defer ticker.Stop()
	for {
		select {
		case <-p.quit:
			return
		case <-ticker.C:
			if p.db == nil {
				continue
			}
			p.mu.Lock()
			slog.Debug("start cleaning local transactions history")
			for {
				now := time.Now()
				res, err := p.db.Exec(`DELETE FROM ha_changesets WHERE seq IN (
					SELECT seq FROM ha_changesets WHERE timestamp < ? LIMIT 1000
				)`, fmt.Sprint(time.Now().Add(-p.maxAge).UnixNano()))
				if err != nil {
					slog.Error("cleaning local transactions history", "error", err)
					break
				}
				rowsAffected, _ := res.RowsAffected()
				slog.Debug("cleaning local transactions history", "count", rowsAffected, "duration", time.Since(now))
				if rowsAffected < 1000 {
					break
				}
			}
			p.mu.Unlock()
		}
	}
}

type TwoPhaseCommitPublisher struct {
	mu          sync.Mutex
	sequence    uint64
	timeout     time.Duration
	workers     map[string]sqlv1.DatabaseServiceClient
	clientConns []*grpc.ClientConn
	workerKeys  map[string]string
	localDB     *sql.DB
	closeOnce   sync.Once
}

// TwoPhaseCommitDecisionTable stores local commit decisions for crash recovery.
const TwoPhaseCommitDecisionTable = "ha_2pc_decisions"

// ErrTwoPhaseCommitPending marks a transaction committed locally but awaiting remote recovery.
var ErrTwoPhaseCommitPending = errors.New("two-phase commit is committed locally and pending remote recovery")

// TwoPhaseCommitDecisionWriter records the commit decision in the origin transaction.
type TwoPhaseCommitDecisionWriter func(context.Context, string, ...any) error

// TwoPhaseCommitPreparer starts the remote prepare phase for an origin transaction.
type TwoPhaseCommitPreparer interface {
	PrepareTwoPhaseCommit(context.Context, *ChangeSet) (PreparedTwoPhaseCommit, error)
}

// PreparedTwoPhaseCommit finalizes or aborts a transaction after remote preparation.
type PreparedTwoPhaseCommit interface {
	RecordCommitDecision(context.Context, TwoPhaseCommitDecisionWriter) error
	Commit(context.Context) error
	Abort() error
	ResolveCommit(context.Context) (bool, error)
	Close()
}

type preparedTwoPhaseCommit struct {
	publisher *TwoPhaseCommitPublisher
	req       *sqlv1.ChangeSetRequest
	streams   map[string]grpc.BidiStreamingClient[sqlv1.ChangeSetRequest, sqlv1.ChangeSetResponse]
	cancel    context.CancelFunc
	recorded  bool
	finish    sync.Once
}

func NewTwoPhaseCommitPublisher(workersKeys map[string]string, timeout time.Duration) (*TwoPhaseCommitPublisher, error) {
	workers, clientConns, err := connectTwoPhaseCommitWorkers(workersKeys)
	if err != nil {
		return nil, err
	}

	var sequence uint64 = 1
	p := TwoPhaseCommitPublisher{
		sequence:    sequence,
		timeout:     timeout,
		workers:     workers,
		clientConns: clientConns,
		workerKeys:  maps.Clone(workersKeys),
	}

	return &p, nil
}

func (p *TwoPhaseCommitPublisher) Close() error {
	var err error
	p.closeOnce.Do(func() {
		p.mu.Lock()
		conns := p.clientConns
		p.clientConns = nil
		p.mu.Unlock()
		for _, cc := range conns {
			err = errors.Join(err, cc.Close())
		}
	})
	return err
}

// BindLocalDB configures the origin database used to persist and recover decisions.
func (p *TwoPhaseCommitPublisher) BindLocalDB(db *sql.DB) error {
	if db == nil {
		return errors.New("local database is required for two-phase commit recovery")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.localDB = db
	if _, err := db.ExecContext(context.Background(),
		`CREATE TABLE IF NOT EXISTS `+TwoPhaseCommitDecisionTable+` (
			transaction_id TEXT PRIMARY KEY,
			changeset JSONB NOT NULL,
			workers JSONB NOT NULL
		);
		CREATE TABLE IF NOT EXISTS `+haconnect.TwoPhaseCommitTransactionTable+` (
			transaction_id TEXT PRIMARY KEY,
			state TEXT NOT NULL,
			updated_at INTEGER
		);
		CREATE INDEX IF NOT EXISTS idx_`+haconnect.TwoPhaseCommitTransactionTable+`_state_updated ON `+haconnect.TwoPhaseCommitTransactionTable+`(state, updated_at)`); err != nil {
		return fmt.Errorf("create two-phase commit manager tables: %w", err)
	}
	return p.recoverLocalDecisions(context.Background(), db)
}

// RecoverTwoPhaseCommits replays durable local decisions before new transactions begin.
func (p *TwoPhaseCommitPublisher) RecoverTwoPhaseCommits(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.localDB == nil {
		return errors.New("two-phase commit publisher is not bound to its local database")
	}
	return p.recoverLocalDecisions(ctx, p.localDB)
}

func cloneChangeSetRequestWithType(base *sqlv1.ChangeSetRequest, typ sqlv1.CangeSetRequestType) *sqlv1.ChangeSetRequest {
	cp := proto.Clone(base).(*sqlv1.ChangeSetRequest)
	cp.Type = typ
	return cp
}

// PrepareTwoPhaseCommit prepares each configured remote participant concurrently.
func (p *TwoPhaseCommitPublisher) PrepareTwoPhaseCommit(ctx context.Context, cs *ChangeSet) (PreparedTwoPhaseCommit, error) {
	if p.localDB == nil {
		return nil, errors.New("two-phase commit publisher is not bound to its local database")
	}
	if len(cs.Changes) == 0 {
		return nil, errors.New("cannot prepare an empty changeset")
	}
	p.mu.Lock()
	if cs.TransactionID == "" {
		cs.TransactionID = uuid.NewString()
	}
	if cs.Timestamp == 0 {
		cs.Timestamp = time.Now().UnixNano()
	}
	req, err := changeSetToProto(cs)
	if err != nil {
		p.mu.Unlock()
		return nil, err
	}
	req.Type = sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_PREPARE
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	prepared := &preparedTwoPhaseCommit{
		publisher: p,
		req:       req,
		streams:   make(map[string]grpc.BidiStreamingClient[sqlv1.ChangeSetRequest, sqlv1.ChangeSetResponse], len(p.workers)),
		cancel:    cancel,
	}

	var (
		streamsMu  sync.Mutex
		prepareErr error
		wg         sync.WaitGroup
	)
	prepareReq := cloneChangeSetRequestWithType(req, sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_PREPARE)
	for remote, worker := range p.workers {
		wg.Go(func() {
			stream, sErr := worker.ChangeSet(ctx)
			if sErr != nil {
				streamsMu.Lock()
				prepareErr = errors.Join(prepareErr, sErr)
				streamsMu.Unlock()
				return
			}
			streamsMu.Lock()
			prepared.streams[remote] = stream
			streamsMu.Unlock()

			if sErr := stream.Send(prepareReq); sErr != nil {
				streamsMu.Lock()
				prepareErr = errors.Join(prepareErr, sErr)
				streamsMu.Unlock()
				return
			}
			resp, rErr := stream.Recv()
			if rErr != nil {
				streamsMu.Lock()
				prepareErr = errors.Join(prepareErr, rErr)
				streamsMu.Unlock()
				return
			}
			if resp.Error != "" {
				streamsMu.Lock()
				prepareErr = errors.Join(prepareErr, fmt.Errorf("worker prepare: %s", resp.Error))
				streamsMu.Unlock()
			}
		})
	}
	wg.Wait()
	if prepareErr != nil {
		_ = prepared.abortPrepared()
		prepared.close()
		return nil, prepareErr
	}
	return prepared, nil
}

func (tx *preparedTwoPhaseCommit) RecordCommitDecision(ctx context.Context, write TwoPhaseCommitDecisionWriter) error {
	if write == nil {
		return errors.New("decision writer is required")
	}
	if tx.recorded {
		return errors.New("commit decision already recorded")
	}
	changeset, err := json.Marshal(tx.req)
	if err != nil {
		return err
	}
	workers, err := json.Marshal(tx.publisher.workerKeys)
	if err != nil {
		return err
	}
	err = write(ctx, `INSERT INTO `+TwoPhaseCommitDecisionTable+`(transaction_id, changeset, workers) VALUES(?, ?, ?)`, tx.req.TransactionId, string(changeset), string(workers))
	if err == nil {
		tx.recorded = true
	}
	return err
}

func (tx *preparedTwoPhaseCommit) Commit(ctx context.Context) error {
	if !tx.recorded {
		tx.close()
		return errors.New("commit decision was not recorded with the local transaction")
	}
	commitReq := cloneChangeSetRequestWithType(tx.req, sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_COMMIT)
	var (
		errMu     sync.Mutex
		commitErr error
		wg        sync.WaitGroup
	)
	for _, stream := range tx.streams {
		wg.Go(func() {
			if err := stream.Send(commitReq); err != nil {
				errMu.Lock()
				commitErr = errors.Join(commitErr, fmt.Errorf("send worker commit: %w", err))
				errMu.Unlock()
				return
			}
			resp, err := stream.Recv()
			if err != nil {
				errMu.Lock()
				commitErr = errors.Join(commitErr, fmt.Errorf("receive worker commit: %w", err))
				errMu.Unlock()
				return
			}
			if resp.Error != "" {
				errMu.Lock()
				commitErr = errors.Join(commitErr, fmt.Errorf("worker commit: %s", resp.Error))
				errMu.Unlock()
			}
		})
	}
	wg.Wait()
	if commitErr != nil {
		tx.close()
		return commitErr
	}

	if _, err := tx.publisher.localDB.ExecContext(ctx, `DELETE FROM `+TwoPhaseCommitDecisionTable+` WHERE transaction_id = ?`, tx.req.TransactionId); err != nil {
		tx.close()
		return fmt.Errorf("delete completed two-phase commit decision: %w", err)
	}
	tx.publisher.sequence++
	tx.close()
	return nil
}

func (tx *preparedTwoPhaseCommit) Abort() error {
	err := tx.abortPrepared()
	tx.close()
	return err
}

func (tx *preparedTwoPhaseCommit) ResolveCommit(ctx context.Context) (bool, error) {
	var exists int
	err := tx.publisher.localDB.QueryRowContext(ctx, `SELECT 1 FROM `+TwoPhaseCommitDecisionTable+` WHERE transaction_id = ?`, tx.req.TransactionId).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, tx.Abort()
	}
	if err != nil {
		tx.Close()
		return false, err
	}
	tx.recorded = true
	return true, tx.Commit(ctx)
}

func (tx *preparedTwoPhaseCommit) Close() {
	tx.close()
}

func (tx *preparedTwoPhaseCommit) abortPrepared() error {
	abortReq := cloneChangeSetRequestWithType(tx.req, sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_ABORT)
	var (
		errMu  sync.Mutex
		result error
		wg     sync.WaitGroup
	)
	for _, stream := range tx.streams {
		wg.Go(func() {
			if err := stream.Send(abortReq); err != nil {
				errMu.Lock()
				result = errors.Join(result, err)
				errMu.Unlock()
				return
			}
			if _, err := stream.Recv(); err != nil {
				errMu.Lock()
				result = errors.Join(result, err)
				errMu.Unlock()
			}
		})
	}
	wg.Wait()
	return result
}

func (tx *preparedTwoPhaseCommit) close() {
	tx.finish.Do(func() {
		for _, stream := range tx.streams {
			_ = stream.CloseSend()
		}
		tx.cancel()
		tx.publisher.mu.Unlock()
	})
}

func (p *TwoPhaseCommitPublisher) recoverLocalDecisions(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `SELECT transaction_id, changeset, workers FROM `+TwoPhaseCommitDecisionTable)
	if err != nil {
		return fmt.Errorf("read pending two-phase commit decisions: %w", err)
	}
	type decision struct {
		id        string
		changeset []byte
		workers   []byte
	}
	var decisions []decision
	for rows.Next() {
		var item decision
		if err := rows.Scan(&item.id, &item.changeset, &item.workers); err != nil {
			rows.Close()
			return err
		}
		decisions = append(decisions, item)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, item := range decisions {
		var req sqlv1.ChangeSetRequest
		var workerKeys map[string]string
		if err := json.Unmarshal(item.changeset, &req); err != nil {
			return fmt.Errorf("decode pending changeset %s: %w", item.id, err)
		}
		if err := json.Unmarshal(item.workers, &workerKeys); err != nil {
			return fmt.Errorf("decode pending workers %s: %w", item.id, err)
		}

		workers := p.workers
		var tempConns []*grpc.ClientConn
		if !maps.Equal(workerKeys, p.workerKeys) {
			var connErr error
			workers, tempConns, connErr = connectTwoPhaseCommitWorkers(workerKeys)
			if connErr != nil {
				return fmt.Errorf("connect workers for pending transaction %s: %w", item.id, connErr)
			}
		}
		closeTempConns := func() {
			for _, cc := range tempConns {
				_ = cc.Close()
			}
		}

		itemCtx, cancel := context.WithTimeout(ctx, p.timeout)
		for remote, worker := range workers {
			stream, err := worker.ChangeSet(itemCtx)
			if err != nil {
				cancel()
				closeTempConns()
				return err
			}
			req.Type = sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_STATUS
			if err = stream.Send(&req); err == nil {
				var resp *sqlv1.ChangeSetResponse
				resp, err = stream.Recv()
				if err == nil && resp.Error != "" {
					err = errors.New(resp.Error)
				}
				if err == nil && resp.State != sqlv1.TransactionState_TRANSACTION_STATE_COMMITTED {
					req.Type = sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_COMMIT
					err = stream.Send(&req)
					if err == nil {
						var commitResp *sqlv1.ChangeSetResponse
						commitResp, err = stream.Recv()
						if err == nil && commitResp.Error != "" {
							err = errors.New(commitResp.Error)
						}
					}
				}
			}
			_ = stream.CloseSend()
			if err != nil {
				cancel()
				closeTempConns()
				return fmt.Errorf("recover transaction %s on %s: %w", item.id, remote, err)
			}
		}
		cancel()
		closeTempConns()
		if _, err := db.ExecContext(context.Background(), `DELETE FROM `+TwoPhaseCommitDecisionTable+` WHERE transaction_id = ?`, item.id); err != nil {
			return fmt.Errorf("clear recovered transaction %s: %w", item.id, err)
		}
	}
	return nil
}

func (p *TwoPhaseCommitPublisher) Publish(ctx context.Context, cs *ChangeSet) (err error) {
	if len(cs.Changes) == 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if cs.TransactionID == "" {
		cs.TransactionID = uuid.NewString()
	}
	req, err := changeSetToProto(cs)
	if err != nil {
		return err
	}
	req.Type = sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_PREPARE

	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	var streams []grpc.BidiStreamingClient[sqlv1.ChangeSetRequest, sqlv1.ChangeSetResponse]

	defer func() {
		for _, stream := range streams {
			_ = stream.CloseSend()
		}
	}()

	// connect
	for _, w := range p.workers {
		stream, err := w.ChangeSet(ctx)
		if err != nil {
			return err
		}
		streams = append(streams, stream)
	}

	// prepare
	for _, stream := range streams {
		err = stream.Send(req)
		if err != nil {
			return err
		}

		resp, err := stream.Recv()
		if err != nil {
			return err
		}
		if resp.Error != "" {
			return fmt.Errorf("worker prepare: %s", resp.Error)
		}
	}

	req.Type = sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_COMMIT
	for _, stream := range streams {
		err = stream.Send(req)
		if err != nil {
			return
		}

		var resp *sqlv1.ChangeSetResponse
		resp, err = stream.Recv()
		if err != nil {
			return
		}
		if resp.Error != "" {
			err = fmt.Errorf("worker commit: %s", resp.Error)
			return
		}
	}

	return nil
}

func (p *TwoPhaseCommitPublisher) Sequence() uint64 {
	return 0
}

func connectTwoPhaseCommitWorkers(workersKeys map[string]string) (map[string]sqlv1.DatabaseServiceClient, []*grpc.ClientConn, error) {
	workers := make(map[string]sqlv1.DatabaseServiceClient, len(workersKeys))
	conns := make([]*grpc.ClientConn, 0, len(workersKeys))
	closeOpened := func() {
		for _, cc := range conns {
			_ = cc.Close()
		}
	}
	for remote, token := range workersKeys {
		u, err := url.Parse(remote)
		if err != nil {
			slog.Error("parse url", "error", err)
			closeOpened()
			return nil, nil, err
		}

		var dialOpts []grpc.DialOption

		if strings.HasPrefix(remote, "http://") {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
		} else {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{})))
		}
		if token != "" {
			dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(grpcCredentials{token: token}))
		}

		cc, err := grpc.NewClient(u.Host, dialOpts...)
		if err != nil {
			slog.Error("grpc connect", "error", err)
			closeOpened()
			return nil, nil, err
		}
		conns = append(conns, cc)
		workers[remote] = sqlv1.NewDatabaseServiceClient(cc)
	}
	return workers, conns, nil
}

type grpcCredentials struct {
	token string
}

func (c grpcCredentials) GetRequestMetadata(ctx context.Context, in ...string) (map[string]string, error) {
	tok := c.token
	if len(tok) < 7 || !strings.EqualFold(tok[:7], "Bearer ") {
		tok = "Bearer " + tok
	}
	return map[string]string{
		"authorization": tok,
	}, nil
}

func (c grpcCredentials) RequireTransportSecurity() bool {
	return false
}

type OutboxPublisher struct {
	publisher    Publisher
	subject      string
	localDB      *sql.DB
	batchSize    int
	dbMu         sync.RWMutex
	close        chan struct{}
	notifyCh     chan struct{}
	wg           sync.WaitGroup
	tableEnsured atomic.Bool
	closeOnce    sync.Once
}

// OutboxTable stores local changeset for async publishing.
const OutboxTable = "ha_outbox"

const outboxDefaultRelayBatchSize = 100

var lastOutboxSeqNano atomic.Int64

// nextOutboxIDAndSeq returns a strictly monotonic nanosecond sequence (preserving commit
// order across concurrent goroutines) and a positive 63-bit rowid with 15 random high bits
// so concurrent writers neither invoke OP_NewRowid (MAX(rowid)+1) nor collide on one leaf page.
func nextOutboxIDAndSeq() (rowid int64, seqNano int64) {
	now := time.Now().UnixNano()
	for {
		prev := lastOutboxSeqNano.Load()
		next := now
		if next <= prev {
			next = prev + 1
		}
		if lastOutboxSeqNano.CompareAndSwap(prev, next) {
			seqNano = next
			break
		}
	}
	shardPrefix := uint64(rand.UintN(1 << 15)) // bits 62..48 (keeps sign bit 0)
	low48 := uint64(seqNano) & ((uint64(1) << 48) - 1)
	rowid = int64((shardPrefix << 48) | low48)
	return rowid, seqNano
}

type preparedOutboxCommit struct {
	cs        *ChangeSet
	publisher *OutboxPublisher
}

func NewOutboxPublisher(publisher Publisher, subject string, batchSize int) *OutboxPublisher {
	if batchSize <= 0 {
		batchSize = outboxDefaultRelayBatchSize
	}
	pub := &OutboxPublisher{
		publisher: publisher,
		subject:   subject,
		batchSize: batchSize,
		close:     make(chan struct{}),
		notifyCh:  make(chan struct{}, 1),
	}
	pub.wg.Add(1)
	go pub.start()
	return pub
}

const createOutboxTableSQL = `CREATE TABLE IF NOT EXISTS ` + OutboxTable + ` (
        rowid INTEGER PRIMARY KEY,
        subject TEXT,
        changeset JSONB,
        timestamp INTEGER
    );
    DROP INDEX IF EXISTS idx_` + OutboxTable + `_subject_ts;`

// BindLocalDB configures the origin database used to persist outbox records.
func (p *OutboxPublisher) BindLocalDB(db *sql.DB) error {
	if db == nil {
		return errors.New("local database is required for outbox publisher")
	}
	if _, err := db.ExecContext(context.Background(),
		createOutboxTableSQL); err != nil {
		return fmt.Errorf("create outbox table: %w", err)
	}
	p.tableEnsured.Store(true)
	p.dbMu.Lock()
	p.localDB = db
	p.dbMu.Unlock()
	p.signalRelay()
	return nil
}

func (p *OutboxPublisher) signalRelay() {
	if p.notifyCh == nil {
		return
	}
	select {
	case p.notifyCh <- struct{}{}:
	default:
	}
}

func (p *OutboxPublisher) getLocalDB() *sql.DB {
	p.dbMu.RLock()
	defer p.dbMu.RUnlock()
	return p.localDB
}

func (p *OutboxPublisher) PrepareTwoPhaseCommit(_ context.Context, cs *ChangeSet) (PreparedTwoPhaseCommit, error) {
	if len(cs.Changes) == 0 {
		return nil, errors.New("cannot prepare an empty changeset")
	}
	cs.ProcessID = processID
	if cs.Timestamp == 0 {
		cs.Timestamp = time.Now().UnixNano()
	}

	return &preparedOutboxCommit{
		cs:        cs,
		publisher: p,
	}, nil
}

func (p *OutboxPublisher) Publish(ctx context.Context, cs *ChangeSet) error {
	return nil
}

func (p *OutboxPublisher) Sequence() uint64 {
	return p.publisher.Sequence()
}

func (p *OutboxPublisher) SequenceRange() (uint64, uint64) {
	if rp, ok := p.publisher.(interface{ SequenceRange() (uint64, uint64) }); ok {
		return rp.SequenceRange()
	}
	seq := p.publisher.Sequence()
	return seq, seq
}

func (p *OutboxPublisher) SeqNotifyCh() <-chan struct{} {
	if sn, ok := p.publisher.(SequenceNotifier); ok {
		return sn.SeqNotifyCh()
	}
	return nil
}

func (p *OutboxPublisher) Close() error {
	p.closeOnce.Do(func() {
		if p.close != nil {
			close(p.close)
		}
	})
	p.wg.Wait()
	return nil
}

func (p *OutboxPublisher) isClosed() bool {
	select {
	case <-p.close:
		return true
	default:
		return false
	}
}

func (p *OutboxPublisher) start() {
	defer p.wg.Done()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		if p.isClosed() {
			return
		}
		if p.getLocalDB() != nil {
			for p.relayBatch() {
				if p.isClosed() {
					return
				}
			}
		}
		select {
		case <-p.close:
			return
		case <-p.notifyCh:
		case <-ticker.C:
		}
	}
}

func (p *OutboxPublisher) relay() {
	_ = p.relayBatch()
}

// relayBatch drains up to outboxBatchSize records and returns true when a full batch
// was published without error (indicating more records may be immediately available).
func (p *OutboxPublisher) relayBatch() bool {
	db := p.getLocalDB()
	if db == nil {
		return false
	}
	if p.isClosed() {
		return false
	}
	rows, err := db.Query(
		fmt.Sprintf("SELECT rowid, changeset FROM `%s` WHERE subject = ? ORDER BY timestamp ASC, rowid ASC LIMIT %d", OutboxTable, p.batchSize),
		p.subject,
	)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) && !p.isClosed() {
			slog.Error("outbox publisher relay query", "error", err)
		}
		return false
	}

	type outboxRecord struct {
		id        int64
		changeset []byte
	}
	records := make([]outboxRecord, 0, p.batchSize)
	for rows.Next() {
		var record outboxRecord
		if err := rows.Scan(&record.id, &record.changeset); err != nil {
			slog.Error("outbox publisher relay scan", "error", err)
			_ = rows.Close()
			return false
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		slog.Error("outbox publisher relay query", "error", err)
		_ = rows.Close()
		return false
	}
	if err := rows.Close(); err != nil {
		slog.Error("outbox publisher relay close query", "error", err)
		return false
	}
	if len(records) == 0 {
		return false
	}

	publishedIDs := make([]int64, 0, len(records))
	retryDelay := false
	for _, record := range records {
		var cs ChangeSet
		if err := json.Unmarshal(record.changeset, &cs); err != nil {
			slog.Error("outbox publisher relay unmarshal", "error", err)
			break
		}
		if err := p.publisher.Publish(context.Background(), &cs); err != nil {
			slog.Error("outbox publisher relay publish", "error", err)
			retryDelay = true
			break
		}
		publishedIDs = append(publishedIDs, record.id)
	}

	if len(publishedIDs) > 0 {
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(publishedIDs)), ",")
		args := make([]any, len(publishedIDs))
		for i, id := range publishedIDs {
			args[i] = id
		}
		deleteSQL := "DELETE FROM " + OutboxTable + " WHERE rowid IN (" + placeholders + ")"
		for attempt := range 32 {
			_, err = db.Exec(deleteSQL, args...)
			if err == nil || !isSQLiteBusyError(err) || p.isClosed() {
				break
			}
			_ = sleepBusyBackoff(context.Background(), attempt)
		}
	}
	if err != nil {
		slog.Error("async publisher relay remove from outbox", "error", err)
	}
	if retryDelay {
		select {
		case <-p.close:
		case <-time.After(5 * time.Second):
		}
		return false
	}
	return len(publishedIDs) == p.batchSize && err == nil
}

func (tx *preparedOutboxCommit) RecordCommitDecision(ctx context.Context, write TwoPhaseCommitDecisionWriter) error {
	if write == nil {
		return errors.New("outbox writer is required")
	}
	rowid, seqNano := nextOutboxIDAndSeq()
	tx.cs.Timestamp = seqNano
	changeset, err := json.Marshal(tx.cs)
	if err != nil {
		return err
	}

	if !tx.publisher.tableEnsured.Load() {
		if err := write(ctx, createOutboxTableSQL); err != nil {
			if isSQLiteBusyError(err) {
				return err
			}
			slog.Error("outbox publisher create table", "error", err)
		}
	}
	return write(
		ctx,
		`INSERT INTO `+OutboxTable+`(rowid, subject, changeset, timestamp) VALUES(?, ?, ?, ?)`,
		rowid, tx.publisher.subject, string(changeset), seqNano,
	)
}

func (tx *preparedOutboxCommit) Commit(ctx context.Context) error {
	tx.publisher.tableEnsured.Store(true)
	tx.publisher.signalRelay()
	return nil
}

func (tx *preparedOutboxCommit) Abort() error {
	return nil
}

func (tx *preparedOutboxCommit) ResolveCommit(ctx context.Context) (bool, error) {
	// The outbox INSERT runs inside the same local SQLite transaction that failed Commit()
	// and was rolled back, so the transaction was not committed.
	return false, nil
}

func (tx *preparedOutboxCommit) Close() {}

type CompositePublisher struct {
	publishers []Publisher
}

func NewCompositePublisher(publishers ...Publisher) *CompositePublisher {
	return &CompositePublisher{
		publishers: publishers,
	}
}

func (p *CompositePublisher) Publish(ctx context.Context, cs *ChangeSet) error {
	for _, pub := range p.publishers {
		err := pub.Publish(ctx, cs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *CompositePublisher) Sequence() uint64 {
	var max uint64
	for _, pub := range p.publishers {
		x := pub.Sequence()
		if max < x {
			max = x
		}
	}
	return max
}

func (p *CompositePublisher) Close() error {
	var err error
	for _, pub := range p.publishers {
		if closer, ok := pub.(io.Closer); ok {
			err = errors.Join(err, closer.Close())
		}
	}
	return err
}

type delayedStartPublisher struct {
	pub Publisher
}

func (p *delayedStartPublisher) Publish(_ context.Context, _ *ChangeSet) error {
	return nil
}

func (p *delayedStartPublisher) Sequence() uint64 {
	return 0
}
