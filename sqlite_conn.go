package ha

import (
	"bytes"
	"context"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	sqlv1 "github.com/litesql/go-ha/api/sql/v1"
	haconnect "github.com/litesql/go-ha/connect"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var ErrTimedOut = errors.New("Timed out")

const defaultGrpcQueryChunkSize = 512

var (
	queryRouterHintMatcher = regexp.MustCompile(`(?i)/\*\+\s*db=(.*?)\s*\*/`).FindStringSubmatch
	routerRegexCache, _    = lru.New[string, *regexp.Regexp](256)
)

func compileCachedQueryRouter(pattern string) (*regexp.Regexp, error) {
	if re, ok := routerRegexCache.Get(pattern); ok {
		return re, nil
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	routerRegexCache.Add(pattern, re)
	return re, nil
}

type sqliteContextKey int

const ignoreQueryRouterKey sqliteContextKey = iota

type ProxiedQuerierExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

type SQLiteConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	Deserialize(b []byte, schema string) error
}

// grpcRedirectSession manages a single bidirectional gRPC Query stream to the active leader,
// serializing requests and keepalive pings so responses can never interleave or leak goroutines.
type grpcRedirectSession struct {
	target    string
	cc        *grpc.ClientConn
	stream    grpc.BidiStreamingClient[sqlv1.QueryRequest, sqlv1.QueryResponse]
	sendMu    sync.Mutex
	resCh     chan *sqlv1.QueryResponse
	closeCh   chan struct{}
	closeOnce sync.Once
	broken    atomic.Bool
}

func newGrpcRedirectSession(target string, insecureFlag bool, token string) (*grpcRedirectSession, error) {
	var dialOpts []grpc.DialOption
	if insecureFlag {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{})))
	}
	if token != "" {
		dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(grpcCredentials{token: token}))
	}

	cc, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		slog.Debug("connect to grpc", "target", target, "error", err)
		return nil, driver.ErrBadConn
	}
	client := sqlv1.NewDatabaseServiceClient(cc)
	stream, err := client.Query(context.Background())
	if err != nil {
		_ = cc.Close()
		slog.Debug("query over grpc", "target", target, "error", err)
		return nil, driver.ErrBadConn
	}

	sess := &grpcRedirectSession{
		target:  target,
		cc:      cc,
		stream:  stream,
		resCh:   make(chan *sqlv1.QueryResponse, 1),
		closeCh: make(chan struct{}),
	}

	go sess.recvLoop()
	go sess.pingLoop()
	return sess, nil
}

func (s *grpcRedirectSession) recvLoop() {
	for {
		msg, err := s.stream.Recv()
		if err != nil {
			s.broken.Store(true)
			if err != io.EOF {
				st, ok := status.FromError(err)
				if !ok || st.Code() != codes.Canceled {
					slog.Debug("failed to receive message", "error", err)
					select {
					case s.resCh <- &sqlv1.QueryResponse{Error: err.Error()}:
					default:
					}
				}
			}
			s.close()
			return
		}
		select {
		case s.resCh <- msg:
		case <-s.closeCh:
			return
		}
	}
}

func (s *grpcRedirectSession) pingLoop() {
	ticker := time.NewTicker(25 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.closeCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := s.send(ctx, &sqlv1.QueryRequest{
				Type: sqlv1.QueryType_QUERY_TYPE_PING,
			})
			cancel()
			if err != nil {
				slog.Debug("failed to ping leader stream", "error", err)
				s.broken.Store(true)
				_ = s.close()
				return
			}
		}
	}
}

func (s *grpcRedirectSession) close() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.closeCh)
		_ = s.stream.CloseSend()
		err = s.cc.Close()
	})
	return err
}

type Conn struct {
	SQLiteConn

	context context.Context

	connector      *Connector
	telemetry      *sqliteTelemetry
	hooksAdapter   SQLiteHooksAdapter
	changeSet      *ChangeSet
	enableRedirect bool

	redirectMu            sync.Mutex
	currentRedirectTarget string
	redirectSession       *grpcRedirectSession

	reqCh chan *sqlv1.QueryRequest
	resCh chan *sqlv1.QueryResponse

	txseq uint64

	activeTransaction bool

	txseqTracker TxSeqTracker

	invalid atomic.Bool

	proxiedTxExecer           ProxiedQuerierExecer
	currentWritePosition      uint64
	latestTransactionPosition uint64
}

func (c *Conn) Context() context.Context {
	if c.context == nil {
		return context.Background()
	}
	return c.context
}

func (c *Conn) Ping(ctx context.Context) error {
	if pinger, ok := c.SQLiteConn.(driver.Pinger); ok {
		return pinger.Ping(ctx)
	}
	return nil
}

func (c *Conn) CheckNamedValue(nv *driver.NamedValue) error {
	if checker, ok := c.SQLiteConn.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func (c *Conn) baseExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if execer, ok := c.SQLiteConn.(driver.ExecerContext); ok {
		res, err := execer.ExecContext(ctx, query, args)
		if !errors.Is(err, driver.ErrSkip) {
			return res, err
		}
	}
	stmt, err := c.SQLiteConn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	if stmtExec, ok := stmt.(driver.StmtExecContext); ok {
		return stmtExec.ExecContext(ctx, args)
	}
	vals := make([]driver.Value, len(args))
	for i, arg := range args {
		vals[i] = arg.Value
	}
	return stmt.Exec(vals)
}

func (c *Conn) baseQueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if queryer, ok := c.SQLiteConn.(driver.QueryerContext); ok {
		rows, err := queryer.QueryContext(ctx, query, args)
		if !errors.Is(err, driver.ErrSkip) {
			return rows, err
		}
	}
	stmt, err := c.SQLiteConn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	if stmtQuery, ok := stmt.(driver.StmtQueryContext); ok {
		rows, err := stmtQuery.QueryContext(ctx, args)
		if err != nil {
			_ = stmt.Close()
			return nil, err
		}
		return &stmtRows{Rows: rows, stmt: stmt}, nil
	}
	vals := make([]driver.Value, len(args))
	for i, arg := range args {
		vals[i] = arg.Value
	}
	rows, err := stmt.Query(vals)
	if err != nil {
		_ = stmt.Close()
		return nil, err
	}
	return &stmtRows{Rows: rows, stmt: stmt}, nil
}

func (c *Conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (result driver.Result, retErr error) {
	ctx, finish := c.telemetry.startOperation(ctx, "exec")
	defer func() { finish(retErr) }()
	c.context = ctx

	if !LocalDB(ctx) && !c.activeTransaction {
		_ = c.ensureRedirectSession()
	}

	var (
		modifies bool
		stmts    []*Statement
	)
	if c.redirectToGrpc(true) || !c.connector.DisableDDLSync() || c.connector.ProxiedDB() != nil || c.twoPhaseEnabled() {
		var err error
		stmts, err = Parse(ctx, query)
		if err != nil {
			if !LocalDB(ctx) {
				if c.redirectToGrpc(true) {
					slog.Debug("invalid sqlite syntax, redirecting to leader", "error", err)
					res, err2 := c.redirectExecToGrpc(ctx, query, args)
					if err2 != nil {
						return nil, errors.Join(err, err2)
					}
					return res, nil
				} else if c.connector.ProxiedDB() != nil {
					slog.Debug("invalid sqlite syntax, redirecting to proxied db", "error", err)
					setOperationRoute(ctx, "proxied_db")
					res, err2 := c.proxiedQuerierExecer().ExecContext(ctx, query, toSqlValues(args)...)
					if err2 != nil {
						return nil, errors.Join(err, err2)
					}
					c.updateProxiedPosition(ctx)
					return res, nil
				}
			}
			return nil, err
		}

		for _, stmt := range stmts {
			if !LocalDB(ctx) && c.twoPhaseEnabled() && isTransactionControl(stmt) {
				return nil, errors.New("use database/sql transaction methods when two-phase commit is enabled")
			}
			if stmt.ModifiesDatabase() {
				modifies = true
				break
			}
		}
	}
	if !LocalDB(ctx) && c.redirectToGrpc(modifies) {
		return c.redirectExecToGrpc(ctx, query, args)
	}

	var ddlCommands strings.Builder
	if !c.connector.DisableDDLSync() {
		for _, stmt := range stmts {
			if stmt.DDL() {
				ddlCommands.WriteString(stmt.SourceWithIfExists())
			}
		}
	}
	ddlSQL := ddlCommands.String()

	if c.connector.ProxiedDB() != nil && modifies && !LocalDB(ctx) {
		if ddlSQL != "" {
			ClearTableSchemaCache(c.connector.ReplicationID())
			if err := c.addSQLChange(ddlSQL, nil); err != nil {
				return nil, err
			}
		}
		setOperationRoute(ctx, "proxied_db")
		res, err := c.proxiedQuerierExecer().ExecContext(ctx, query, toSqlValues(args)...)
		if err != nil && ddlSQL != "" {
			_ = c.removeLastChange()
		} else if err == nil {
			c.updateProxiedPosition(ctx)
		}
		return res, err
	}

	if c.activeTransaction || LocalDB(ctx) {
		prevLen := 0
		if c.changeSet != nil {
			prevLen = len(c.changeSet.Changes)
		}
		if ddlSQL != "" {
			ClearTableSchemaCache(c.connector.ReplicationID())
			if !LocalDB(ctx) {
				if err := c.addSQLChange(ddlSQL, nil); err != nil {
					return nil, err
				}
			}
		}
		res, err := c.baseExecContext(ctx, query, args)
		if err != nil && !LocalDB(ctx) && c.changeSet != nil && len(c.changeSet.Changes) > prevLen {
			c.changeSet.Changes = c.changeSet.Changes[:prevLen]
		}
		return res, err
	}

	if modifies && c.twoPhaseEnabled() {
		setOperationRoute(ctx, "local_2pc")
		return c.execLocalTwoPhaseWithDDL(ctx, query, args, ddlSQL)
	}

	maxAttempts := 1
	if c.isMultiwriter() {
		maxAttempts = haconnect.DefaultMaxRetries
	}
	for attempt := range maxAttempts {
		if attempt > 0 {
			c.clearChangeSet()
		}
		if ddlSQL != "" {
			ClearTableSchemaCache(c.connector.ReplicationID())
			if err := c.addSQLChange(ddlSQL, nil); err != nil {
				return nil, err
			}
		}
		res, err := c.baseExecContext(ctx, query, args)
		if err == nil {
			return res, nil
		}
		c.clearChangeSet()
		if attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(err) {
			if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
				return nil, backoffErr
			}
			continue
		}
		return nil, err
	}
	return nil, context.Canceled
}

func (c *Conn) Exec(query string, args []driver.Value) (driver.Result, error) {
	return c.ExecContext(context.Background(), query, toNamedValues(args))
}

func (c *Conn) IsValid() bool {
	return !c.invalid.Load()
}

func (c *Conn) waitForTxSeq(ctx context.Context, targetSeq uint64) bool {
	if c.txseqTracker == nil || c.txseqTracker.LatestSeq() >= targetSeq {
		return true
	}
	ctxTimeout, cancel := context.WithTimeout(ctx, c.connector.GrpcTimeout())
	defer cancel()

	if notifier, ok := c.txseqTracker.(SequenceNotifier); ok {
		for {
			ch := notifier.SeqNotifyCh()
			if c.txseqTracker.LatestSeq() >= targetSeq {
				return true
			}
			if ch == nil {
				break
			}
			select {
			case <-ctxTimeout.Done():
				return c.txseqTracker.LatestSeq() >= targetSeq
			case <-ch:
			}
		}
	}

	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if c.txseqTracker.LatestSeq() >= targetSeq {
			return true
		}
		select {
		case <-ctxTimeout.Done():
			return c.txseqTracker.LatestSeq() >= targetSeq
		case <-ticker.C:
		}
	}
}

func (c *Conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (result driver.Rows, retErr error) {
	ctx, finish := c.telemetry.startOperation(ctx, "query")
	defer func() { finish(retErr) }()
	c.context = ctx
	if LocalDB(ctx) {
		return c.baseQueryContext(ctx, query, args)
	}
	if !c.activeTransaction {
		_ = c.ensureRedirectSession()
	}
	var (
		modifies bool
		stmts    []*Statement
	)
	if c.redirectToGrpc(true) || !c.connector.DisableDDLSync() || c.connector.ProxiedDB() != nil || c.twoPhaseEnabled() {
		var err error
		stmts, err = Parse(ctx, query)
		if err != nil {
			if c.redirectToGrpc(true) {
				slog.Debug("invalid sqlite syntax, redirecting to leader", "error", err)
				setOperationRoute(ctx, "leader_grpc")
				res, err2 := c.redirectQuery(ctx, query, args)
				if err2 != nil {
					return nil, errors.Join(err, err2)
				}
				return res, nil
			} else if c.connector.ProxiedDB() != nil {
				slog.Debug("invalid sqlite syntax, redirecting to proxied db", "error", err)
				setOperationRoute(ctx, "proxied_db")
				res, err2 := c.redirectQueryToProxied(ctx, query, args)
				if err2 != nil {
					return nil, errors.Join(err, err2)
				}
				return res, nil
			}
			return nil, err
		}

		for _, stmt := range stmts {
			if c.twoPhaseEnabled() && isTransactionControl(stmt) {
				return nil, errors.New("use database/sql transaction methods when two-phase commit is enabled")
			}
			if stmt.ModifiesDatabase() {
				modifies = true
				break
			}
		}
	}
	if c.redirectToGrpc(modifies) {
		return c.redirectQuery(ctx, query, args)
	}

	if c.txseq > 0 && !c.waitForTxSeq(ctx, c.txseq) {
		if c.redirectToGrpc(true) {
			return c.redirectQuery(ctx, query, args)
		}
	}
	if len(stmts) == 1 && !c.ignoreQueryRouter(ctx) {
		qr := c.connector.QueryRouter()
		queryRouterExp := queryRouterHintMatcher(query)
		if len(queryRouterExp) == 2 {
			if exp, err := compileCachedQueryRouter(strings.TrimSpace(queryRouterExp[1])); err == nil {
				qr = exp
			}
		}
		if qr != nil && qr.String() != "self" {
			setOperationRoute(ctx, "cross_shard")
			return CrossShardQuery(context.WithValue(ctx, ignoreQueryRouterKey, true), stmts[0], args, qr, func(conn *sql.Conn) (driver.QueryerContext, error) {
				return sqliteConnQuerierContext(conn)
			})
		}
	}
	if c.connector.ProxiedDB() != nil && (modifies || c.activeTransaction) {
		setOperationRoute(ctx, "proxied_db")
		rows, err := c.redirectQueryToProxied(ctx, query, args)
		if err != nil {
			return nil, err
		}
		if modifies {
			c.updateProxiedPosition(ctx)
		}
		return rows, err
	}

	if c.currentWritePosition == 0 || c.connector.ProxiedDB() == nil || c.connector.ProxiedPositionProvider() == nil {
		return c.queryLocal(ctx, query, args, modifies)
	}

	ctxRYWTimeout, cancel := context.WithTimeout(ctx, c.connector.GrpcTimeout())
	defer cancel()
	backoff := time.Millisecond
LOOPRYW: // RYW = Read Your Writes
	for {
		replicaPosition, err := c.connector.ProxiedPositionProvider().ReplicaPosition(ctxRYWTimeout)
		if err != nil {
			slog.Debug("get replica position", "error", err)
		}
		slog.Debug("checking positions", "replica", replicaPosition, "currentWritePosition", c.currentWritePosition)
		if replicaPosition >= c.currentWritePosition {
			break LOOPRYW
		}

		timer := time.NewTimer(backoff)
		select {
		case <-ctxRYWTimeout.Done():
			timer.Stop()
			return c.redirectQueryToProxied(ctx, query, args)
		case <-timer.C:
			if backoff < 10*time.Millisecond {
				backoff *= 2
			}
		}
	}
	return c.queryLocal(ctx, query, args, modifies)
}

func (c *Conn) twoPhaseEnabled() bool {
	_, ok := c.connector.Publisher().(TwoPhaseCommitPreparer)
	return ok
}

func (c *Conn) isMultiwriter() bool {
	if c == nil || c.connector == nil {
		return false
	}
	if !c.connector.multiwriterChecked.Load() && !c.activeTransaction && c.SQLiteConn != nil {
		c.connector.detectMultiwriterOnConn(c.Context(), c.SQLiteConn)
	}
	return c.connector.IsMultiwriter()
}

func isLocalAtomicTwoPhasePublisher(pub Publisher) bool {
	for pub != nil {
		switch p := pub.(type) {
		case *OutboxPublisher:
			return true
		case *telemetryTwoPhaseCommitPublisher:
			pub = p.publisher
		case *telemetryPublisher:
			pub = p.publisher
		case *delayedStartPublisher:
			pub = p.pub
		default:
			return false
		}
	}
	return false
}

func isTransactionControl(stmt *Statement) bool {
	switch stmt.Type() {
	case TypeBegin, TypeCommit, TypeRollback, TypeSavepoint, TypeRelease:
		return true
	default:
		return false
	}
}

func (c *Conn) recoverTwoPhase(ctx context.Context) (retErr error) {
	if LocalDB(ctx) {
		return nil
	}
	recoverer, ok := c.connector.Publisher().(interface{ RecoverTwoPhaseCommits(context.Context) error })
	if !ok {
		return nil
	}
	ctx, finish := c.telemetry.startOperation(ctx, "transaction.2pc.recover")
	setOperationRoute(ctx, "two_phase_commit")
	defer func() { finish(retErr) }()
	return recoverer.RecoverTwoPhaseCommits(ctx)
}

func (c *Conn) execLocalTwoPhase(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.execLocalTwoPhaseWithDDL(ctx, query, args, "")
}

func (c *Conn) execLocalTwoPhaseWithDDL(ctx context.Context, query string, args []driver.NamedValue, ddlSQL string) (driver.Result, error) {
	multiwriter := c.isMultiwriter()
	localAtomic := isLocalAtomicTwoPhasePublisher(c.connector.Publisher())
	maxAttempts := 1
	if multiwriter {
		maxAttempts = haconnect.DefaultMaxRetries
	}

	for attempt := range maxAttempts {
		if attempt > 0 {
			c.clearChangeSet()
		}
		if ddlSQL != "" {
			ClearTableSchemaCache(c.connector.ReplicationID())
			if err := c.addSQLChange(ddlSQL, nil); err != nil {
				return nil, err
			}
		}
		if err := c.recoverTwoPhase(ctx); err != nil {
			c.clearChangeSet()
			if attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(err) {
				if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
					return nil, backoffErr
				}
				continue
			}
			return nil, err
		}
		tx, err := c.SQLiteConn.BeginTx(ctx, driver.TxOptions{})
		if err != nil {
			c.clearChangeSet()
			if attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(err) {
				if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
					return nil, backoffErr
				}
				continue
			}
			return nil, err
		}
		c.activeTransaction = true
		res, err := c.baseExecContext(ctx, query, args)
		if err != nil {
			c.activeTransaction = false
			rbErr := tx.Rollback()
			c.clearChangeSet()
			if attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(err) {
				if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
					return nil, backoffErr
				}
				continue
			}
			return nil, errors.Join(err, rbErr)
		}
		commitErr := (&txLocal{Tx: tx, c: c, ctx: ctx}).Commit()
		if commitErr == nil {
			return res, nil
		}
		c.activeTransaction = false
		c.clearChangeSet()
		if localAtomic && attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(commitErr) {
			if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
				return nil, backoffErr
			}
			continue
		}
		return nil, commitErr
	}
	return nil, context.Canceled
}

func (c *Conn) queryLocal(ctx context.Context, query string, args []driver.NamedValue, modifies bool) (driver.Rows, error) {
	if c.activeTransaction || LocalDB(ctx) {
		return c.baseQueryContext(ctx, query, args)
	}
	multiwriter := c.isMultiwriter()
	if !modifies {
		maxAttempts := 1
		if multiwriter {
			maxAttempts = haconnect.DefaultMaxRetries
		}
		for attempt := range maxAttempts {
			rows, err := c.baseQueryContext(ctx, query, args)
			if err == nil {
				return rows, nil
			}
			if attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(err) {
				if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
					return nil, backoffErr
				}
				continue
			}
			return nil, err
		}
		return nil, context.Canceled
	}

	if !c.twoPhaseEnabled() {
		if !multiwriter {
			return c.baseQueryContext(ctx, query, args)
		}
		for attempt := range haconnect.DefaultMaxRetries {
			c.clearChangeSet()
			rows, err := c.baseQueryContext(ctx, query, args)
			if err == nil {
				mRows, mErr := materializeDriverRows(rows)
				if mErr == nil {
					return mRows, nil
				}
				err = mErr
			}
			c.clearChangeSet()
			if attempt+1 < haconnect.DefaultMaxRetries && ctx.Err() == nil && isSQLiteBusyError(err) {
				if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
					return nil, backoffErr
				}
				continue
			}
			return nil, err
		}
		return nil, context.Canceled
	}

	setOperationRoute(ctx, "local_2pc")
	localAtomic := isLocalAtomicTwoPhasePublisher(c.connector.Publisher())
	maxAttempts := 1
	if multiwriter {
		maxAttempts = haconnect.DefaultMaxRetries
	}

	for attempt := range maxAttempts {
		c.clearChangeSet()
		if err := c.recoverTwoPhase(ctx); err != nil {
			c.clearChangeSet()
			if attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(err) {
				if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
					return nil, backoffErr
				}
				continue
			}
			return nil, err
		}
		tx, err := c.SQLiteConn.BeginTx(ctx, driver.TxOptions{})
		if err != nil {
			c.clearChangeSet()
			if attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(err) {
				if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
					return nil, backoffErr
				}
				continue
			}
			return nil, err
		}
		c.activeTransaction = true
		rows, err := c.baseQueryContext(ctx, query, args)
		if err != nil {
			c.activeTransaction = false
			rbErr := tx.Rollback()
			c.clearChangeSet()
			if attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(err) {
				if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
					return nil, backoffErr
				}
				continue
			}
			return nil, errors.Join(err, rbErr)
		}
		mRows, mErr := materializeDriverRows(rows)
		if mErr != nil {
			c.activeTransaction = false
			rbErr := tx.Rollback()
			c.clearChangeSet()
			if attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(mErr) {
				if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
					return nil, backoffErr
				}
				continue
			}
			return nil, errors.Join(mErr, rbErr)
		}
		commitErr := (&txLocal{Tx: tx, c: c, ctx: ctx}).Commit()
		if commitErr == nil {
			return mRows, nil
		}
		c.activeTransaction = false
		c.clearChangeSet()
		if localAtomic && attempt+1 < maxAttempts && ctx.Err() == nil && isSQLiteBusyError(commitErr) {
			if backoffErr := sleepBusyBackoff(ctx, attempt); backoffErr != nil {
				return nil, backoffErr
			}
			continue
		}
		return nil, commitErr
	}
	return nil, context.Canceled
}

type materializedNullableMeta struct {
	nullable bool
	ok       bool
}

type materializedResultSet struct {
	cols     []string
	typeName []string
	scanType []reflect.Type
	nullable []materializedNullableMeta
	rows     [][]driver.Value
}

type materializedDriverRows struct {
	sets   []materializedResultSet
	setIdx int
	rowIdx int
	closed bool
}

func materializeDriverRows(rows driver.Rows) (*materializedDriverRows, error) {
	var sets []materializedResultSet
	for {
		cols := slices.Clone(rows.Columns())
		rs := materializedResultSet{
			cols: cols,
		}
		if dt, ok := rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
			rs.typeName = make([]string, len(cols))
			for i := range cols {
				rs.typeName[i] = dt.ColumnTypeDatabaseTypeName(i)
			}
		}
		if st, ok := rows.(driver.RowsColumnTypeScanType); ok {
			rs.scanType = make([]reflect.Type, len(cols))
			for i := range cols {
				rs.scanType[i] = st.ColumnTypeScanType(i)
			}
		}
		if nl, ok := rows.(driver.RowsColumnTypeNullable); ok {
			rs.nullable = make([]materializedNullableMeta, len(cols))
			for i := range cols {
				n, okVal := nl.ColumnTypeNullable(i)
				rs.nullable[i] = materializedNullableMeta{nullable: n, ok: okVal}
			}
		}
		dest := make([]driver.Value, len(cols))
		for {
			err := rows.Next(dest)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = rows.Close()
				return nil, err
			}
			rowCopy := make([]driver.Value, len(cols))
			for i, v := range dest {
				if b, ok := v.([]byte); ok && b != nil {
					rowCopy[i] = bytes.Clone(b)
				} else {
					rowCopy[i] = v
				}
			}
			rs.rows = append(rs.rows, rowCopy)
		}
		sets = append(sets, rs)

		nr, ok := rows.(driver.RowsNextResultSet)
		if !ok || !nr.HasNextResultSet() {
			break
		}
		if err := nr.NextResultSet(); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			_ = rows.Close()
			return nil, err
		}
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return &materializedDriverRows{sets: sets}, nil
}

func (r *materializedDriverRows) Columns() []string {
	if r.setIdx >= len(r.sets) {
		return nil
	}
	return r.sets[r.setIdx].cols
}

func (r *materializedDriverRows) Close() error {
	r.closed = true
	return nil
}

func (r *materializedDriverRows) Next(dest []driver.Value) error {
	if r.closed || r.setIdx >= len(r.sets) {
		return io.EOF
	}
	rs := &r.sets[r.setIdx]
	if r.rowIdx >= len(rs.rows) {
		return io.EOF
	}
	copy(dest, rs.rows[r.rowIdx])
	r.rowIdx++
	return nil
}

func (r *materializedDriverRows) HasNextResultSet() bool {
	return r.setIdx+1 < len(r.sets)
}

func (r *materializedDriverRows) NextResultSet() error {
	if r.setIdx+1 >= len(r.sets) {
		return io.EOF
	}
	r.setIdx++
	r.rowIdx = 0
	return nil
}

func (r *materializedDriverRows) ColumnTypeDatabaseTypeName(index int) string {
	if r.setIdx < len(r.sets) && index >= 0 && index < len(r.sets[r.setIdx].typeName) {
		return r.sets[r.setIdx].typeName[index]
	}
	return ""
}

func (r *materializedDriverRows) ColumnTypeScanType(index int) reflect.Type {
	if r.setIdx < len(r.sets) && index >= 0 && index < len(r.sets[r.setIdx].scanType) && r.sets[r.setIdx].scanType[index] != nil {
		return r.sets[r.setIdx].scanType[index]
	}
	return reflect.TypeOf(new(any)).Elem()
}

func (r *materializedDriverRows) ColumnTypeNullable(index int) (bool, bool) {
	if r.setIdx < len(r.sets) && index >= 0 && index < len(r.sets[r.setIdx].nullable) {
		m := r.sets[r.setIdx].nullable[index]
		return m.nullable, m.ok
	}
	return false, false
}

type stmtRows struct {
	driver.Rows
	stmt driver.Stmt
}

func (s *stmtRows) Close() error {
	return errors.Join(s.Rows.Close(), s.stmt.Close())
}

func (c *Conn) updateProxiedPosition(ctx context.Context) {
	if c.connector.ProxiedPositionProvider() == nil {
		return
	}
	position, err := c.connector.ProxiedPositionProvider().SourcePosition(ctx)
	if err == nil {
		c.currentWritePosition = position
	}
}

func (c *Conn) sendRedirectRequest(ctx context.Context, req *sqlv1.QueryRequest) (*sqlv1.QueryResponse, error) {
	c.redirectMu.Lock()
	sess := c.redirectSession
	c.redirectMu.Unlock()
	if sess == nil {
		if err := c.ensureRedirectSession(); err != nil {
			return nil, err
		}
		c.redirectMu.Lock()
		sess = c.redirectSession
		c.redirectMu.Unlock()
		if sess == nil {
			return nil, driver.ErrBadConn
		}
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, c.connector.GrpcTimeout())
	defer cancel()

	res, err := sess.send(ctxTimeout, req)
	if err != nil {
		c.invalidateSession(sess)
		if errors.Is(err, context.DeadlineExceeded) && c.activeTransaction {
			return nil, ErrTimedOut
		}
		if c.activeTransaction {
			return nil, ErrTimedOut
		}
		return nil, driver.ErrBadConn
	}
	return res, nil
}

func (s *grpcRedirectSession) send(ctx context.Context, req *sqlv1.QueryRequest) (*sqlv1.QueryResponse, error) {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()

	if s.broken.Load() {
		return nil, driver.ErrBadConn
	}
	select {
	case <-s.closeCh:
		return nil, driver.ErrBadConn
	default:
	}

	if err := s.stream.Send(req); err != nil {
		s.broken.Store(true)
		_ = s.close()
		return nil, driver.ErrBadConn
	}

	select {
	case res := <-s.resCh:
		if res == nil {
			return nil, driver.ErrBadConn
		}
		return res, nil
	case <-s.closeCh:
		return nil, driver.ErrBadConn
	case <-ctx.Done():
		s.broken.Store(true)
		_ = s.close()
		return nil, ctx.Err()
	}
}

func encodeNamedValuesProto(args []driver.NamedValue) ([]*sqlv1.NamedValue, error) {
	params := make([]*sqlv1.NamedValue, len(args))
	for i, arg := range args {
		typedVal, err := haconnect.ToTypedValue(arg.Value)
		if err != nil {
			return nil, err
		}
		params[i] = &sqlv1.NamedValue{
			Name:    arg.Name,
			Ordinal: int64(arg.Ordinal),
			Value:   typedVal,
		}
	}
	return params, nil
}

func (c *Conn) redirectExecToGrpc(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	setOperationRoute(ctx, "leader_grpc")
	slog.Debug("Redirecting", "to", c.connector.LeaderProvider().RedirectTarget(), "query", query)
	params, err := encodeNamedValuesProto(args)
	if err != nil {
		return nil, err
	}

	res, err := c.sendRedirectRequest(ctx, &sqlv1.QueryRequest{
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           query,
		Params:        params,
		ReplicationId: c.connector.ReplicationID(),
	})
	if err != nil {
		return nil, err
	}
	if res.Error != "" {
		return nil, errors.New(res.Error)
	}
	if res.Txseq > 0 {
		c.txseq = res.Txseq
	}
	return sqliteResult{
		lastInsertId: res.LastInsertId,
		rowsAffected: res.RowsAffected,
	}, nil
}

func (c *Conn) proxiedQuerierExecer() ProxiedQuerierExecer {
	if c.proxiedTxExecer != nil {
		return c.proxiedTxExecer
	}
	return c.connector.ProxiedDB()
}

func (c *Conn) redirectQueryToProxied(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	setOperationRoute(ctx, "proxied_db")
	rows, err := c.proxiedQuerierExecer().QueryContext(ctx, query, toSqlValues(args)...)
	if err != nil {
		return nil, err
	}

	columns, err := rows.Columns()
	if err != nil {
		_ = rows.Close()
		return nil, err
	}

	if len(columns) == 0 {
		_ = rows.Close()
		return nil, fmt.Errorf("no columns")
	}

	values := make([]any, len(columns))
	valuePtrs := make([]any, len(columns))
	for i := range values {
		valuePtrs[i] = &values[i]
	}

	return &proxiedRows{
		rows:      rows,
		columns:   columns,
		values:    values,
		valuePtrs: valuePtrs,
	}, nil
}

type proxiedRows struct {
	rows      *sql.Rows
	columns   []string
	values    []any
	valuePtrs []any
}

func (r *proxiedRows) Columns() []string {
	return r.columns
}

func (r *proxiedRows) Next(dest []driver.Value) error {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	if err := r.rows.Scan(r.valuePtrs...); err != nil {
		return err
	}
	for i, val := range r.values {
		if b, ok := val.([]uint8); ok {
			dest[i] = string(b)
		} else {
			dest[i] = val
		}
	}
	return nil
}

func (r *proxiedRows) Close() error {
	return r.rows.Close()
}

func (c *Conn) ignoreQueryRouter(ctx context.Context) bool {
	val := ctx.Value(ignoreQueryRouterKey)
	if val == nil {
		return false
	}
	return val.(bool)
}

func (c *Conn) Query(query string, args []driver.Value) (driver.Rows, error) {
	return c.QueryContext(context.Background(), query, toNamedValues(args))
}

func (c *Conn) BeginTx(ctx context.Context, opts driver.TxOptions) (tx driver.Tx, retErr error) {
	requestCtx := ctx
	ctx, finish := c.telemetry.startOperation(ctx, "transaction.begin")
	defer func() { finish(retErr) }()
	c.context = ctx
	if !LocalDB(ctx) {
		_ = c.ensureRedirectSession()
	}
	if !LocalDB(ctx) && c.redirectToGrpc(true) {
		setOperationRoute(ctx, "leader_grpc")
		res, err := c.sendRedirectRequest(ctx, &sqlv1.QueryRequest{
			Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
			Sql:           "BEGIN",
			ReplicationId: c.connector.ReplicationID(),
		})
		if err != nil {
			return nil, driver.ErrBadConn
		}
		if res.Error != "" {
			return nil, errors.New(res.Error)
		}
		c.activeTransaction = true
		return &txGRPC{
			Conn: c,
		}, nil
	}
	if c.connector.ProxiedDB() != nil && !LocalDB(ctx) {
		setOperationRoute(ctx, "proxied_db")
		proxiedTx, err := c.connector.ProxiedDB().BeginTx(ctx, &sql.TxOptions{
			Isolation: sql.IsolationLevel(opts.Isolation),
			ReadOnly:  opts.ReadOnly,
		})
		if err != nil {
			return nil, err
		}
		c.proxiedTxExecer = proxiedTx
		c.activeTransaction = true
		c.latestTransactionPosition = c.currentWritePosition
		return &txProxied{
			Tx: proxiedTx,
			c:  c,
		}, nil
	}
	if err := c.recoverTwoPhase(ctx); err != nil {
		return nil, err
	}
	tx, err := c.SQLiteConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	c.activeTransaction = true
	return &txLocal{Tx: tx, c: c, ctx: requestCtx}, nil
}

func (c *Conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (s *grpcRedirectSession) sendStreamQuery(ctx context.Context, req *sqlv1.QueryRequest) (*sqlv1.QueryResponse, bool, error) {
	s.sendMu.Lock()

	if s.broken.Load() {
		s.sendMu.Unlock()
		return nil, false, driver.ErrBadConn
	}
	select {
	case <-s.closeCh:
		s.sendMu.Unlock()
		return nil, false, driver.ErrBadConn
	default:
	}

	if err := s.stream.Send(req); err != nil {
		s.broken.Store(true)
		_ = s.close()
		s.sendMu.Unlock()
		return nil, false, driver.ErrBadConn
	}

	select {
	case res := <-s.resCh:
		if res == nil {
			s.sendMu.Unlock()
			return nil, false, driver.ErrBadConn
		}
		if res.Error != "" || !res.HasMore {
			s.sendMu.Unlock()
			return res, false, nil
		}
		// Keep sendMu locked while multi-chunk query results are still streaming.
		return res, true, nil
	case <-s.closeCh:
		s.sendMu.Unlock()
		return nil, false, driver.ErrBadConn
	case <-ctx.Done():
		s.broken.Store(true)
		_ = s.close()
		s.sendMu.Unlock()
		return nil, false, ctx.Err()
	}
}

func (s *grpcRedirectSession) nextChunk(timeout time.Duration) (*sqlv1.QueryResponse, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-s.resCh:
		if res == nil {
			return nil, driver.ErrBadConn
		}
		return res, nil
	case <-s.closeCh:
		return nil, driver.ErrBadConn
	case <-timer.C:
		s.broken.Store(true)
		_ = s.close()
		return nil, ErrTimedOut
	}
}

func (c *Conn) redirectQuery(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	setOperationRoute(ctx, "leader_grpc")
	slog.Debug("Redirecting query", "to", c.connector.LeaderProvider().RedirectTarget(), "query", query)
	params, err := encodeNamedValuesProto(args)
	if err != nil {
		return nil, err
	}

	c.redirectMu.Lock()
	sess := c.redirectSession
	c.redirectMu.Unlock()
	if sess == nil {
		if err := c.ensureRedirectSession(); err != nil {
			return nil, err
		}
		c.redirectMu.Lock()
		sess = c.redirectSession
		c.redirectMu.Unlock()
		if sess == nil {
			return nil, driver.ErrBadConn
		}
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, c.connector.GrpcTimeout())
	defer cancel()

	res, streamingLockHeld, err := sess.sendStreamQuery(ctxTimeout, &sqlv1.QueryRequest{
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
		Sql:           query,
		Params:        params,
		ReplicationId: c.connector.ReplicationID(),
		ChunkSize:     defaultGrpcQueryChunkSize,
	})
	if err != nil {
		c.invalidateSession(sess)
		if c.activeTransaction {
			return nil, ErrTimedOut
		}
		return nil, driver.ErrBadConn
	}
	if res.Error != "" {
		return nil, errors.New(res.Error)
	}
	if res.Txseq > 0 {
		c.txseq = res.Txseq
	}
	var columns []string
	if res.ResultSet != nil {
		columns = res.ResultSet.GetColumns()
	}
	gr := &grpcRows{
		columns: columns,
		data:    res.ResultSet,
		timeout: c.connector.GrpcTimeout(),
	}
	if streamingLockHeld {
		gr.conn = c
		gr.session = sess
		gr.hasMore = true
	}
	return gr, nil
}

type txGRPC struct {
	*Conn
}

func (tx *txGRPC) Commit() (retErr error) {
	ctx, finish := tx.Conn.telemetry.startOperation(tx.Conn.Context(), "transaction.commit")
	setOperationRoute(ctx, "leader_grpc")
	defer func() { finish(retErr) }()
	res, err := tx.Conn.sendRedirectRequest(ctx, &sqlv1.QueryRequest{
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "COMMIT",
		ReplicationId: tx.connector.ReplicationID(),
	})
	if err != nil {
		return ErrTimedOut
	}
	if res.Error != "" {
		return errors.New(res.Error)
	}
	if res.Txseq > 0 {
		tx.Conn.txseq = res.Txseq
	}
	tx.Conn.activeTransaction = false
	return nil
}

func (tx *txGRPC) Rollback() (retErr error) {
	ctx, finish := tx.Conn.telemetry.startOperation(tx.Conn.Context(), "transaction.rollback")
	setOperationRoute(ctx, "leader_grpc")
	defer func() { finish(retErr) }()
	res, err := tx.Conn.sendRedirectRequest(ctx, &sqlv1.QueryRequest{
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "ROLLBACK",
		ReplicationId: tx.connector.ReplicationID(),
	})
	if err != nil {
		return ErrTimedOut
	}
	if res.Error != "" {
		return errors.New(res.Error)
	}
	tx.Conn.activeTransaction = false
	return nil
}

type txLocal struct {
	driver.Tx
	c   *Conn
	ctx context.Context
}

func (tx *txLocal) Commit() (retErr error) {
	ctx := tx.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	var telemetry *sqliteTelemetry
	if tx.c != nil {
		telemetry = tx.c.telemetry
	}
	ctx, finish := telemetry.startOperation(ctx, "transaction.commit")
	defer func() { finish(retErr) }()
	if tx.c != nil {
		tx.c.context = ctx
		tx.c.activeTransaction = false
	}
	if tx.c == nil || LocalDB(ctx) {
		if err := tx.Tx.Commit(); err != nil {
			_ = tx.Tx.Rollback()
			if tx.c != nil {
				tx.c.clearChangeSet()
			}
			return err
		}
		if tx.c != nil {
			tx.c.clearChangeSet()
		}
		return nil
	}
	preparer, ok := tx.c.connector.Publisher().(TwoPhaseCommitPreparer)
	if !ok {
		if err := tx.Tx.Commit(); err != nil {
			_ = tx.Tx.Rollback()
			tx.c.clearChangeSet()
			return err
		}
		tx.c.clearChangeSet()
		return nil
	}
	cs := tx.c.snapshotChangeSet()
	if cs == nil || len(cs.Changes) == 0 {
		if err := tx.Tx.Commit(); err != nil {
			_ = tx.Tx.Rollback()
			tx.c.clearChangeSet()
			return err
		}
		tx.c.clearChangeSet()
		return nil
	}
	setOperationRoute(ctx, "two_phase_commit")
	prepareCtx, finishPrepare := tx.c.telemetry.startOperation(ctx, "transaction.2pc.prepare")
	setOperationRoute(prepareCtx, "two_phase_commit")
	prepared, err := preparer.PrepareTwoPhaseCommit(prepareCtx, cs)
	finishPrepare(err)
	if err != nil {
		rbErr := tx.Tx.Rollback()
		tx.c.clearChangeSet()
		return errors.Join(err, rbErr)
	}
	decisionCtx, finishDecision := tx.c.telemetry.startOperation(ctx, "transaction.2pc.record_decision")
	setOperationRoute(decisionCtx, "two_phase_commit")
	err = prepared.RecordCommitDecision(decisionCtx, func(writeCtx context.Context, query string, args ...any) error {
		if writeCtx == nil {
			writeCtx = ctx
		}
		named := make([]driver.NamedValue, len(args))
		for i, arg := range args {
			named[i] = driver.NamedValue{Ordinal: i + 1, Value: arg}
		}
		_, errExec := tx.c.baseExecContext(writeCtx, query, named)
		return errExec
	})
	finishDecision(err)
	if err != nil {
		abortCtx, finishAbort := tx.c.telemetry.startOperation(ctx, "transaction.2pc.abort")
		setOperationRoute(abortCtx, "two_phase_commit")
		abortErr := prepared.Abort()
		finishAbort(abortErr)
		rbErr := tx.Tx.Rollback()
		tx.c.clearChangeSet()
		return errors.Join(err, abortErr, rbErr)
	}
	if err := tx.Tx.Commit(); err != nil {
		_ = tx.Tx.Rollback()
		resolveCtx, finishResolve := tx.c.telemetry.startOperation(ctx, "transaction.2pc.resolve")
		setOperationRoute(resolveCtx, "two_phase_commit")
		committed, resolveErr := prepared.ResolveCommit(resolveCtx)
		finishResolve(resolveErr)
		tx.c.clearChangeSet()
		if committed {
			notifyLocalChangeSet(tx.c.connector.interceptor, cs)
			publishChangeSetCDC(tx.c.connector, cs)
			if resolveErr != nil {
				return fmt.Errorf("%w: %w", ErrTwoPhaseCommitPending, resolveErr)
			}
			return nil
		}
		return errors.Join(err, resolveErr)
	}

	tx.c.clearChangeSet()
	notifyLocalChangeSet(tx.c.connector.interceptor, cs)
	commitCtx, finishCommit := tx.c.telemetry.startOperation(ctx, "transaction.2pc.commit")
	setOperationRoute(commitCtx, "two_phase_commit")
	commitErr := prepared.Commit(commitCtx)
	finishCommit(commitErr)
	publishChangeSetCDC(tx.c.connector, cs)
	if commitErr != nil {
		return fmt.Errorf("%w: %w", ErrTwoPhaseCommitPending, commitErr)
	}
	return nil
}

func (tx *txLocal) Rollback() (retErr error) {
	ctx := tx.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	var telemetry *sqliteTelemetry
	if tx.c != nil {
		telemetry = tx.c.telemetry
	}
	_, finish := telemetry.startOperation(ctx, "transaction.rollback")
	defer func() { finish(retErr) }()
	if tx.c != nil {
		tx.c.activeTransaction = false
		tx.c.clearChangeSet()
	}
	return tx.Tx.Rollback()
}

type twoPhaseRows struct {
	driver.Rows
	tx       *txLocal
	finished bool
}

func (r *twoPhaseRows) Next(dest []driver.Value) error {
	err := r.Rows.Next(dest)
	if errors.Is(err, io.EOF) {
		if rows, ok := r.Rows.(driver.RowsNextResultSet); ok && rows.HasNextResultSet() {
			return io.EOF
		}
		return r.finish(true)
	}
	if err != nil {
		return errors.Join(err, r.finish(false))
	}
	return nil
}

func (r *twoPhaseRows) Close() error {
	if r.finished {
		return nil
	}
	dest := make([]driver.Value, len(r.Rows.Columns()))
	for {
		for {
			err := r.Rows.Next(dest)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return errors.Join(err, r.finish(false))
			}
		}
		rows, ok := r.Rows.(driver.RowsNextResultSet)
		if !ok || !rows.HasNextResultSet() {
			err := r.finish(true)
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if err := rows.NextResultSet(); err != nil {
			return errors.Join(err, r.finish(false))
		}
	}
}

func (r *twoPhaseRows) finish(commit bool) error {
	if r.finished {
		return nil
	}
	r.finished = true
	closeErr := r.Rows.Close()
	if !commit || closeErr != nil {
		return errors.Join(closeErr, r.tx.Rollback())
	}
	if err := r.tx.Commit(); err != nil {
		return err
	}
	return io.EOF
}

func (r *twoPhaseRows) HasNextResultSet() bool {
	rows, ok := r.Rows.(driver.RowsNextResultSet)
	return ok && rows.HasNextResultSet()
}

func (r *twoPhaseRows) NextResultSet() error {
	rows, ok := r.Rows.(driver.RowsNextResultSet)
	if !ok {
		return io.EOF
	}
	if err := rows.NextResultSet(); err != nil {
		if errors.Is(err, io.EOF) {
			return r.finish(true)
		}
		return errors.Join(err, r.finish(false))
	}
	return nil
}

func (r *twoPhaseRows) ColumnTypeDatabaseTypeName(index int) string {
	rows, ok := r.Rows.(driver.RowsColumnTypeDatabaseTypeName)
	if !ok {
		return ""
	}
	return rows.ColumnTypeDatabaseTypeName(index)
}

func (r *twoPhaseRows) ColumnTypeLength(index int) (int64, bool) {
	rows, ok := r.Rows.(driver.RowsColumnTypeLength)
	if !ok {
		return 0, false
	}
	return rows.ColumnTypeLength(index)
}

func (r *twoPhaseRows) ColumnTypeNullable(index int) (bool, bool) {
	rows, ok := r.Rows.(driver.RowsColumnTypeNullable)
	if !ok {
		return false, false
	}
	return rows.ColumnTypeNullable(index)
}

func (r *twoPhaseRows) ColumnTypePrecisionScale(index int) (int64, int64, bool) {
	rows, ok := r.Rows.(driver.RowsColumnTypePrecisionScale)
	if !ok {
		return 0, 0, false
	}
	return rows.ColumnTypePrecisionScale(index)
}

func (r *twoPhaseRows) ColumnTypeScanType(index int) reflect.Type {
	rows, ok := r.Rows.(driver.RowsColumnTypeScanType)
	if !ok {
		return reflect.TypeOf(new(any)).Elem()
	}
	return rows.ColumnTypeScanType(index)
}

type txProxied struct {
	*sql.Tx
	c *Conn
}

func (tx *txProxied) Commit() (retErr error) {
	ctx, finish := tx.c.telemetry.startOperation(tx.c.Context(), "transaction.commit")
	setOperationRoute(ctx, "proxied_db")
	defer func() { finish(retErr) }()
	tx.c.activeTransaction = false
	tx.c.proxiedTxExecer = nil
	return tx.Tx.Commit()
}

func (tx *txProxied) Rollback() (retErr error) {
	ctx, finish := tx.c.telemetry.startOperation(tx.c.Context(), "transaction.rollback")
	setOperationRoute(ctx, "proxied_db")
	defer func() { finish(retErr) }()
	tx.c.activeTransaction = false
	tx.c.proxiedTxExecer = nil
	tx.c.currentWritePosition = tx.c.latestTransactionPosition
	return tx.Tx.Rollback()
}

func (c *Conn) ResetSession(ctx context.Context) error {
	if c.invalid.Load() {
		return driver.ErrBadConn
	}
	c.context = nil
	c.activeTransaction = false
	c.clearChangeSet()
	c.currentWritePosition = 0
	c.latestTransactionPosition = 0
	c.proxiedTxExecer = nil
	if c.enableRedirect {
		return c.ensureRedirectSession()
	}
	return nil
}

func (c *Conn) Close() error {
	c.context = nil
	var err error
	c.redirectMu.Lock()
	sess := c.redirectSession
	c.redirectSession = nil
	c.currentRedirectTarget = ""
	c.redirectMu.Unlock()
	if sess != nil {
		err = sess.close()
	}
	return errors.Join(err, c.SQLiteConn.Close())
}

func (c *Conn) Mutex() *sync.Mutex {
	return c.connector.Mutex()
}

func (c *Conn) redirectToGrpc(modifies bool) bool {
	if !(modifies || c.activeTransaction) || !c.enableRedirect {
		return false
	}
	lp := c.connector.LeaderProvider()
	if lp == nil || lp.IsLeader() {
		return false
	}
	c.redirectMu.Lock()
	target := c.currentRedirectTarget
	c.redirectMu.Unlock()
	return target != ""
}

func (c *Conn) invalidateSession(failed *grpcRedirectSession) {
	c.redirectMu.Lock()
	if c.redirectSession == failed {
		c.redirectSession = nil
		c.currentRedirectTarget = ""
		c.invalid.Store(true)
	}
	c.redirectMu.Unlock()
	if failed != nil {
		_ = failed.close()
	}
}

func (c *Conn) start() error {
	return c.ensureRedirectSession()
}

func (c *Conn) ensureRedirectSession() error {
	if !c.enableRedirect {
		return nil
	}
	lp := c.connector.LeaderProvider()
	if lp == nil || lp.IsLeader() {
		c.redirectMu.Lock()
		old := c.redirectSession
		c.redirectSession = nil
		c.currentRedirectTarget = ""
		c.redirectMu.Unlock()
		if old != nil {
			_ = old.close()
		}
		return nil
	}

	target := lp.RedirectTarget()
	lower := strings.ToLower(target)
	// http(s) protocols are used for the HTTP leader proxy middleware
	if target == "" || strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		c.redirectMu.Lock()
		old := c.redirectSession
		c.redirectSession = nil
		c.currentRedirectTarget = ""
		c.redirectMu.Unlock()
		if old != nil {
			_ = old.close()
		}
		return nil
	}

	c.redirectMu.Lock()
	if c.redirectSession != nil && !c.redirectSession.broken.Load() && c.currentRedirectTarget == target {
		c.redirectMu.Unlock()
		return nil
	}
	old := c.redirectSession
	c.redirectSession = nil
	c.currentRedirectTarget = ""
	c.redirectMu.Unlock()
	if old != nil {
		_ = old.close()
	}

	sess, err := newGrpcRedirectSession(target, c.connector.GrpcInsecure(), c.connector.GrpcToken())
	if err != nil {
		return err
	}

	c.redirectMu.Lock()
	c.redirectSession = sess
	c.currentRedirectTarget = target
	c.invalid.Store(false)
	c.redirectMu.Unlock()
	return nil
}

type sqliteResult struct {
	lastInsertId int64
	rowsAffected int64
}

func (r sqliteResult) LastInsertId() (int64, error) {
	return r.lastInsertId, nil
}

func (r sqliteResult) RowsAffected() (int64, error) {
	return r.rowsAffected, nil
}

type grpcRows struct {
	columns     []string
	data        *sqlv1.Data
	index       int
	conn        *Conn
	session     *grpcRedirectSession
	timeout     time.Duration
	hasMore     bool
	releaseOnce sync.Once
}

func (r *grpcRows) releaseStreamLock() {
	r.releaseOnce.Do(func() {
		if r.session != nil {
			r.session.sendMu.Unlock()
		}
	})
}

func (r *grpcRows) Columns() []string {
	if len(r.columns) > 0 {
		return r.columns
	}
	if r.data == nil {
		return []string{}
	}
	return r.data.GetColumns()
}

func (r *grpcRows) Close() error {
	var drainErr error
	for r.hasMore && r.session != nil {
		res, err := r.session.nextChunk(r.timeout)
		if err != nil {
			drainErr = err
			r.hasMore = false
			if r.conn != nil {
				r.conn.invalidateSession(r.session)
			}
			break
		}
		r.hasMore = res.HasMore && res.Error == ""
	}
	r.data = nil
	r.releaseStreamLock()
	return drainErr
}

func (r *grpcRows) Next(dest []driver.Value) error {
	for r.data == nil || r.index >= len(r.data.GetRows()) {
		if !r.hasMore || r.session == nil {
			r.releaseStreamLock()
			return io.EOF
		}
		res, err := r.session.nextChunk(r.timeout)
		if err != nil {
			r.hasMore = false
			if r.conn != nil {
				r.conn.invalidateSession(r.session)
			}
			r.releaseStreamLock()
			return err
		}
		if res.Error != "" {
			r.hasMore = false
			r.releaseStreamLock()
			return errors.New(res.Error)
		}
		r.data = res.ResultSet
		r.index = 0
		r.hasMore = res.HasMore
		if !r.hasMore {
			r.releaseStreamLock()
		}
	}
	row := r.data.Rows[r.index]

	for i, tv := range row.GetValues() {
		dest[i] = haconnect.FromTypedValue(tv)
	}

	r.index++
	return nil
}

type rawer interface {
	Raw() driver.Conn
}

type sqliteConnUnwrapper interface {
	UnwrapSQLiteConn() driver.Conn
}

func HAConn(conn *sql.Conn) (*Conn, error) {
	var haSqliteConn *Conn
	err := conn.Raw(func(driverConn any) error {
		switch c := driverConn.(type) {
		case *Conn:
			haSqliteConn = c
			return nil
		case rawer:
			switch c2 := c.Raw().(type) {
			case *Conn:
				haSqliteConn = c2
				return nil
			default:
				return fmt.Errorf("not a ha-sqlite connection: %T", c2)
			}
		default:
			return fmt.Errorf("not a ha-sqlite connection: %T", conn)
		}
	})
	return haSqliteConn, err
}

func RawSQLiteConn(conn *sql.Conn) (SQLiteConn, error) {
	return ExtractRawConn[SQLiteConn](conn)
}

func ExtractRawConn[T any](conn *sql.Conn) (T, error) {
	var result T
	err := conn.Raw(func(driverConn any) error {
		cur := driverConn
		if r, ok := cur.(rawer); ok {
			cur = r.Raw()
		}
		if haConn, ok := cur.(*Conn); ok {
			cur = haConn.SQLiteConn
		}
		if typed, ok := cur.(T); ok {
			result = typed
			return nil
		}
		if u, ok := cur.(sqliteConnUnwrapper); ok {
			if typed, ok := u.UnwrapSQLiteConn().(T); ok {
				result = typed
				return nil
			}
		}
		return fmt.Errorf("not a sqlite connection: %T", cur)
	})
	return result, err
}

type sqliteConnWithQuerier struct {
	SQLiteConn
}

func (s *sqliteConnWithQuerier) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if q, ok := s.SQLiteConn.(driver.QueryerContext); ok {
		rows, err := q.QueryContext(ctx, query, args)
		if !errors.Is(err, driver.ErrSkip) {
			return rows, err
		}
	}
	stmt, err := s.SQLiteConn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	rows, err := stmt.(driver.StmtQueryContext).QueryContext(ctx, args)
	if err != nil {
		_ = stmt.Close()
		return nil, err
	}
	return &stmtRows{Rows: rows, stmt: stmt}, nil
}

func sqliteConnQuerierContext(conn *sql.Conn) (driver.QueryerContext, error) {
	base, err := RawSQLiteConn(conn)
	if err != nil {
		return nil, err
	}
	return &sqliteConnWithQuerier{SQLiteConn: base}, nil
}

func toNamedValues(vals []driver.Value) (r []driver.NamedValue) {
	r = make([]driver.NamedValue, len(vals))
	for i, val := range vals {
		r[i] = driver.NamedValue{Value: val, Ordinal: i + 1}
	}
	return r
}

func toSqlValues(vals []driver.NamedValue) (r []any) {
	if len(vals) == 0 {
		return nil
	}
	if vals[0].Name != "" {
		r = make([]any, len(vals))
		for i, val := range vals {
			r[i] = sql.Named(val.Name, val.Value)
		}
		return r
	}
	r = make([]any, len(vals))
	for _, val := range vals {
		r[val.Ordinal-1] = val.Value
	}
	return r
}
