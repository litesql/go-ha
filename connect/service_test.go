package grpc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	sqlv1 "github.com/litesql/go-ha/api/sql/v1"
	"github.com/litesql/go-ha/api/sql/v1/sqlv1connect"
)

func TestTypedValueRoundTrip(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Nanosecond)
	var nilAny *any
	var innerNil any = nil
	var boxedInt any = int64(99)

	for _, tc := range []struct {
		in   any
		want any
	}{
		{nil, nil},
		{nilAny, nil},
		{&innerNil, nil},
		{&boxedInt, int64(99)},
		{"hello-sqlite", "hello-sqlite"},
		{[]byte{0x00, 0xff, 0x10}, []byte{0x00, 0xff, 0x10}},
		{true, true},
		{int8(-7), int64(-7)},
		{int16(300), int64(300)},
		{int32(1000), int64(1000)},
		{int64(-123456789), int64(-123456789)},
		{uint8(250), uint64(250)},
		{uint16(60000), uint64(60000)},
		{uint64(987654321), uint64(987654321)},
		{float64(3.14159), float64(3.14159)},
		{now, now},
	} {
		tv, err := ToTypedValue(tc.in)
		if err != nil {
			t.Fatalf("ToTypedValue(%T) error: %v", tc.in, err)
		}
		got := FromTypedValue(tv)
		if ts, ok := tc.want.(time.Time); ok {
			if !got.(time.Time).Equal(ts) {
				t.Fatalf("timestamp mismatch: got %v, want %v", got, ts)
			}
			continue
		}
		if b, ok := tc.want.([]byte); ok {
			if string(got.([]byte)) != string(b) {
				t.Fatalf("bytes mismatch: got %x, want %x", got, b)
			}
			continue
		}
		if got != tc.want {
			t.Fatalf("FromTypedValue(%T) = %v (%T), want %v (%T)", tc.in, got, got, tc.want, tc.want)
		}
	}
}

type svcTestDB struct {
	mu          sync.Mutex
	db          *sql.DB
	multiwriter bool
	execQueries []string
	undoCalls   int
}

func (s *svcTestDB) PubSeq() uint64      { return 1 }
func (s *svcTestDB) DB() *sql.DB         { return s.db }
func (s *svcTestDB) IsMultiwriter() bool { return s.multiwriter }
func (s *svcTestDB) LatestSnapshot(context.Context) (uint64, io.ReadCloser, error) {
	return 0, nil, nil
}
func (s *svcTestDB) Backup(context.Context, io.Writer) error                     { return nil }
func (s *svcTestDB) HistoryBySeq(context.Context, uint64) ([]HistoryItem, error) { return nil, nil }
func (s *svcTestDB) HistoryByTime(context.Context, time.Duration) ([]HistoryItem, error) {
	return nil, nil
}
func (s *svcTestDB) UndoBySeq(context.Context, uint64, UndoFilter, map[string][]int64) error {
	s.mu.Lock()
	s.undoCalls++
	s.mu.Unlock()
	return nil
}
func (s *svcTestDB) UndoByTime(context.Context, time.Duration, UndoFilter, map[string][]int64) error {
	s.mu.Lock()
	s.undoCalls++
	s.mu.Unlock()
	return nil
}
func (s *svcTestDB) Mutex() *sync.Mutex           { return &s.mu }
func (s *svcTestDB) DisableHooks(*sql.Conn) error { return nil }
func (s *svcTestDB) EnableHooks(*sql.Conn) error  { return nil }

type svcMockDriver struct {
	state *svcMockState
}

type svcMockState struct {
	mu        sync.Mutex
	queries   []string
	txState   map[string]string
	txUpdated map[string]int64
}

func (d svcMockDriver) Open(string) (driver.Conn, error) {
	return &svcMockConn{state: d.state}, nil
}

type svcMockConn struct {
	state *svcMockState
}

func (c *svcMockConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("use context methods")
}
func (c *svcMockConn) Close() error              { return nil }
func (c *svcMockConn) Begin() (driver.Tx, error) { return svcMockTx{}, nil }
func (c *svcMockConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return svcMockTx{}, nil
}

func (c *svcMockConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, q)
	if strings.Contains(q, TwoPhaseCommitTransactionTable) && !LocalDB(ctx) {
		return nil, errors.New("expected LocalDB(ctx) == true for 2PC transaction table exec: " + q)
	}
	if strings.HasPrefix(q, "CREATE TABLE IF NOT EXISTS "+TwoPhaseCommitTransactionTable) {
		if c.state.txState == nil {
			c.state.txState = make(map[string]string)
			c.state.txUpdated = make(map[string]int64)
		}
		return svcMockResult{}, nil
	}
	if strings.HasPrefix(q, "UPDATE "+TwoPhaseCommitTransactionTable) && len(args) >= 1 {
		if c.state.txState == nil {
			return nil, errors.New("no such table: " + TwoPhaseCommitTransactionTable)
		}
		txID := args[len(args)-1].Value.(string)
		c.state.txState[txID] = "COMMITTED"
		if len(args) == 2 {
			c.state.txUpdated[txID] = args[0].Value.(int64)
		}
		return svcMockResult{}, nil
	}
	if strings.HasPrefix(q, "DELETE FROM "+TwoPhaseCommitTransactionTable) && len(args) == 1 {
		cutoff := args[0].Value.(int64)
		var deleted int64
		for id, st := range c.state.txState {
			if st == "COMMITTED" && c.state.txUpdated[id] > 0 && c.state.txUpdated[id] < cutoff {
				delete(c.state.txState, id)
				delete(c.state.txUpdated, id)
				deleted++
			}
		}
		return svcMockResult{affected: deleted}, nil
	}
	return svcMockResult{affected: 1}, nil
}

func (c *svcMockConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, q)
	if strings.Contains(q, TwoPhaseCommitTransactionTable) {
		if !LocalDB(ctx) {
			return nil, errors.New("expected LocalDB(ctx) == true for 2PC transaction table query: " + q)
		}
		if c.state.txState == nil {
			return nil, errors.New("no such table: " + TwoPhaseCommitTransactionTable)
		}
		st, ok := c.state.txState[args[0].Value.(string)]
		if !ok {
			return &svcMockRows{cols: []string{"state"}}, nil
		}
		return &svcMockRows{cols: []string{"state"}, rows: [][]driver.Value{{st}}}, nil
	}
	if q == "SELECT MANY" {
		many := make([][]driver.Value, 7)
		for i := range many {
			many[i] = []driver.Value{int64(i + 1), "row"}
		}
		return &svcMockRows{cols: []string{"id", "label"}, rows: many}, nil
	}
	return &svcMockRows{
		cols: []string{"ok"},
		rows: [][]driver.Value{{int64(1)}},
	}, nil
}

type svcMockTx struct{}

func (svcMockTx) Commit() error   { return nil }
func (svcMockTx) Rollback() error { return nil }

type svcMockResult struct {
	affected int64
}

func (svcMockResult) LastInsertId() (int64, error)   { return 1, nil }
func (r svcMockResult) RowsAffected() (int64, error) { return r.affected, nil }

type svcMockRows struct {
	cols []string
	rows [][]driver.Value
	pos  int
}

func (r *svcMockRows) Columns() []string { return r.cols }
func (r *svcMockRows) Close() error      { return nil }
func (r *svcMockRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.pos])
	r.pos++
	return nil
}

type svcConnector struct {
	drv driver.Driver
}

func (c svcConnector) Connect(context.Context) (driver.Conn, error) { return c.drv.Open("") }
func (c svcConnector) Driver() driver.Driver                        { return c.drv }

type noop2PCWorker struct {
	state *svcMockState
	txID  string
}

func (w *noop2PCWorker) Prepare(ctx context.Context, db *sql.DB) (*ConnHooksEnabler, *sql.Tx, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	w.state.mu.Lock()
	if w.state.txState == nil {
		w.state.mu.Unlock()
		_ = tx.Rollback()
		_ = conn.Close()
		return nil, nil, errors.New("no such table: " + TwoPhaseCommitTransactionTable)
	}
	w.state.txState[w.txID] = "PREPARED"
	w.state.mu.Unlock()
	return &ConnHooksEnabler{
		SqlConn:         conn,
		ConnHooksEnable: func(*sql.Conn) error { return nil },
	}, tx, nil
}

func (w *noop2PCWorker) AfterCommit(*sql.Conn, error) error { return nil }
func (w *noop2PCWorker) UndoLocal(*sql.DB) error            { return nil }

func TestQueryStreamSingleResponseOnInvalidUndoAndInvalidOrdinalAndStreamingAuth(t *testing.T) {
	mockState := &svcMockState{}
	db := sql.OpenDB(svcConnector{drv: svcMockDriver{state: mockState}})
	defer db.Close()

	hadb := &svcTestDB{db: db}
	svc := &Service{
		DBProvider: func(id string) (HADB, bool) {
			return hadb, id == "test"
		},
		ReplicationIDList: func() []string { return []string{"test"} },
		DSNList:           func() []string { return []string{"test.db"} },
		SQLExpectResultSet: func(_ context.Context, q string) (bool, error) {
			return strings.HasPrefix(strings.ToUpper(q), "SELECT"), nil
		},
		TwoPhaseCommitWorkerConverter: func(req *sqlv1.ChangeSetRequest) (TwoPhaseCommitWorker, error) {
			return &noop2PCWorker{state: mockState, txID: req.TransactionId}, nil
		},
	}

	const secret = "super-secret-token"
	connectSrv := connect.NewServer(NewAuthInterceptor(secret))
	sqlv1connect.RegisterDatabaseServiceHandler(connectSrv, svc)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, connectSrv, connecthttp.WithReadMaxBytes(0))

	p := new(http.Protocols)
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	srv := httptest.NewUnstartedServer(mux)
	srv.Config.Protocols = p
	srv.Start()
	defer srv.Close()

	h2cProtocols := new(http.Protocols)
	h2cProtocols.SetUnencryptedHTTP2(true)
	httpClient := &http.Client{
		Transport: &http.Transport{
			Protocols: h2cProtocols,
		},
	}

	// Client uses NewClientAuthInterceptor -> verifies Bearer token matches NewAuthInterceptor on server!
	client := sqlv1connect.NewDatabaseServiceClient(connect.NewClient(
		connecthttp.NewTransport(httpClient, srv.URL, connecthttp.WithReadMaxBytes(0)),
		NewClientAuthInterceptor(secret),
	))
	stream, err := client.Query(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	// 1. Send UNDO with an invalid row ID in WHERE clause: must return ONE error response and NOT run UndoBySeq!
	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Sql:           "UNDO 1 WHERE users(1,bad,3)",
	}); err != nil {
		t.Fatal(err)
	}
	resp, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(resp.Error, `invalid row id "bad"`) {
		t.Fatalf("unexpected UNDO error response: %q", resp.Error)
	}
	if hadb.undoCalls != 0 {
		t.Fatalf("UndoBySeq was executed despite invalid WHERE row id! calls=%d", hadb.undoCalls)
	}

	// 2. Send query with out-of-range param ordinal: must return ONE error response and NOT execute SQL!
	val, _ := ToTypedValue(int64(42))
	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "INSERT INTO t VALUES (?)",
		Params:        []*sqlv1.NamedValue{{Ordinal: 5, Value: val}},
	}); err != nil {
		t.Fatal(err)
	}
	resp, err = stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(resp.Error, "Invalid param") {
		t.Fatalf("unexpected param error response: %q", resp.Error)
	}

	// 3. Subsequent valid SELECT on the SAME stream must receive its exact result set (proves 1:1 framing preserved!)
	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
		Sql:           "SELECT 1",
	}); err != nil {
		t.Fatal(err)
	}
	resp, err = stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if resp.Error != "" || resp.ResultSet == nil || len(resp.ResultSet.Rows) != 1 {
		t.Fatalf("stream framing desynchronized! got resp=%+v", resp)
	}

	// 3b. Verify multi-chunk streaming pagination with TypedValues (7 rows with chunk_size=3 -> chunks of 3, 3, 1)
	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
		Sql:           "SELECT MANY",
		ChunkSize:     3,
	}); err != nil {
		t.Fatal(err)
	}
	var chunkSizes []int
	for {
		chunkResp, cErr := stream.Receive()
		if cErr != nil {
			t.Fatal(cErr)
		}
		if chunkResp.Error != "" {
			t.Fatalf("unexpected chunk error: %s", chunkResp.Error)
		}
		rows := chunkResp.GetResultSet().GetRows()
		chunkSizes = append(chunkSizes, len(rows))
		for _, r := range rows {
			if len(r.GetValues()) != 2 {
				t.Fatalf("expected Values len 2, got %d", len(r.GetValues()))
			}
		}
		if !chunkResp.HasMore {
			break
		}
	}
	if len(chunkSizes) != 3 || chunkSizes[0] != 3 || chunkSizes[1] != 3 || chunkSizes[2] != 1 {
		t.Fatalf("chunkSizes = %v, want [3 3 1]", chunkSizes)
	}
	_ = stream.CloseSend()

	// 4. Verify ChangeSet 2PC auto-creates ha_2pc_transactions on worker-only nodes and releases mutex after commit!
	csStream1, err := client.ChangeSet(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := csStream1.Send(&sqlv1.ChangeSetRequest{
		Type:          sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_STATUS,
		ReplicationId: "test",
		TransactionId: "tx-1",
	}); err != nil {
		t.Fatal(err)
	}
	csResp, err := csStream1.Receive()
	if err != nil || csResp.Error != "" || csResp.State != sqlv1.TransactionState_TRANSACTION_STATE_UNSPECIFIED {
		t.Fatalf("unexpected initial STATUS resp: err=%v resp=%+v", err, csResp)
	}

	if err := csStream1.Send(&sqlv1.ChangeSetRequest{
		Type:          sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_PREPARE,
		ReplicationId: "test",
		TransactionId: "tx-1",
	}); err != nil {
		t.Fatal(err)
	}
	csResp, err = csStream1.Receive()
	if err != nil || csResp.State != sqlv1.TransactionState_TRANSACTION_STATE_PREPARED {
		t.Fatalf("PREPARE failed on worker-only node: err=%v resp=%+v", err, csResp)
	}

	if err := csStream1.Send(&sqlv1.ChangeSetRequest{
		Type:          sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_COMMIT,
		ReplicationId: "test",
		TransactionId: "tx-1",
	}); err != nil {
		t.Fatal(err)
	}
	csResp, err = csStream1.Receive()
	if err != nil || csResp.State != sqlv1.TransactionState_TRANSACTION_STATE_COMMITTED {
		t.Fatalf("COMMIT failed: err=%v resp=%+v", err, csResp)
	}

	// While csStream1 stays open, a second stream csStream2 must NOT deadlock on hadb.Mutex()!
	csStream2, err := client.ChangeSet(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	doneCh := make(chan error, 1)
	go func() {
		if err := csStream2.Send(&sqlv1.ChangeSetRequest{
			Type:          sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_PREPARE,
			ReplicationId: "test",
			TransactionId: "tx-2",
		}); err != nil {
			doneCh <- err
			return
		}
		r, err := csStream2.Receive()
		if err != nil {
			doneCh <- err
			return
		}
		if r.State != sqlv1.TransactionState_TRANSACTION_STATE_PREPARED {
			doneCh <- errors.New(r.Error)
			return
		}
		doneCh <- nil
	}()

	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("second ChangeSet stream failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second ChangeSet stream deadlocked waiting on hadb.Mutex() held by idle first stream")
	}

	_ = csStream2.CloseSend()
	_ = csStream1.CloseSend()

	// 5. PruneTwoPhaseTransactions removes COMMITTED tx-1 while preserving PREPARED tx-2!
	deleted, err := PruneTwoPhaseTransactions(context.Background(), db, time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("PruneTwoPhaseTransactions: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("PruneTwoPhaseTransactions deleted %d rows, want 1 (only COMMITTED tx-1)", deleted)
	}
	mockState.mu.Lock()
	_, tx1Exists := mockState.txState["tx-1"]
	tx2State := mockState.txState["tx-2"]
	mockState.mu.Unlock()
	if tx1Exists || tx2State != "PREPARED" {
		t.Fatalf("after prune: tx1Exists=%v tx2State=%q, want false and PREPARED", tx1Exists, tx2State)
	}
}

type svcBusyErr struct {
	code int
	msg  string
}

func (e svcBusyErr) Error() string { return e.msg }
func (e svcBusyErr) Code() int     { return e.code }

type mvccTestStore struct {
	mu                     sync.Mutex
	accounts               map[int64]int64
	logs                   map[int64]string
	nextLogID              int64
	version                uint64
	conflictOnConcurrentTx bool

	alwaysBusy         bool
	failBeginBusy      int
	failExecBusy       int
	failQueryBusy      int
	failFirstRowBusy   int
	failEOFCommitBusy  int
	failTxCommitBusy   int
	onBeforeTxCommitFn func()

	beginCount    int
	commitCount   int
	rollbackCount int
	execCount     int
}

func newMVCCTestStore() *mvccTestStore {
	return &mvccTestStore{
		accounts:  make(map[int64]int64),
		logs:      make(map[int64]string),
		nextLogID: 1,
	}
}

type mvccTestDriver struct {
	store *mvccTestStore
}

func (d mvccTestDriver) Open(string) (driver.Conn, error) {
	return &mvccTestConn{store: d.store}, nil
}

type mvccTestConn struct {
	store      *mvccTestStore
	inTx       bool
	snapVer    uint64
	txAccounts map[int64]int64
	txLogs     map[int64]string
	txDirty    bool
	lastID     int64
}

func (c *mvccTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("use context methods")
}

func (c *mvccTestConn) Close() error { return nil }

func (c *mvccTestConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *mvccTestConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.beginCount++
	if c.store.alwaysBusy {
		return nil, svcBusyErr{code: 5, msg: "database is locked"}
	}
	if c.store.failBeginBusy > 0 {
		c.store.failBeginBusy--
		return nil, svcBusyErr{code: 5, msg: "SQLITE_BUSY: database is locked"}
	}
	if c.inTx {
		return nil, errors.New("cannot start a transaction within a transaction")
	}
	c.inTx = true
	c.snapVer = c.store.version
	c.txDirty = false
	c.txAccounts = maps.Clone(c.store.accounts)
	c.txLogs = maps.Clone(c.store.logs)
	return &mvccTestTx{conn: c}, nil
}

type mvccTestTx struct {
	conn *mvccTestConn
}

func (tx *mvccTestTx) Commit() error {
	c := tx.conn
	c.store.mu.Lock()
	hook := c.store.onBeforeTxCommitFn
	c.store.onBeforeTxCommitFn = nil
	c.store.mu.Unlock()
	if hook != nil {
		hook()
	}

	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	if !c.inTx {
		return sql.ErrTxDone
	}
	c.store.commitCount++
	if c.store.alwaysBusy {
		c.abortLocked()
		return svcBusyErr{code: 517, msg: "SQLITE_BUSY_SNAPSHOT: database is locked"}
	}
	if c.store.failTxCommitBusy > 0 {
		c.store.failTxCommitBusy--
		c.abortLocked()
		return svcBusyErr{code: 517, msg: "SQLITE_BUSY_SNAPSHOT: database is locked"}
	}
	if c.store.conflictOnConcurrentTx && c.txDirty && c.snapVer != c.store.version {
		c.abortLocked()
		return svcBusyErr{code: 517, msg: "SQLITE_BUSY_SNAPSHOT: database is locked"}
	}
	if c.txDirty {
		c.store.version++
	}
	c.store.accounts = c.txAccounts
	c.store.logs = c.txLogs
	c.inTx = false
	c.txAccounts = nil
	c.txLogs = nil
	c.txDirty = false
	return nil
}

func (tx *mvccTestTx) Rollback() error {
	c := tx.conn
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	if !c.inTx {
		return sql.ErrTxDone
	}
	c.abortLocked()
	return nil
}

func (c *mvccTestConn) abortLocked() {
	if c.inTx {
		c.store.rollbackCount++
	}
	c.inTx = false
	c.txAccounts = nil
	c.txLogs = nil
	c.txDirty = false
}

func (c *mvccTestConn) activeAccounts() map[int64]int64 {
	if c.inTx {
		return c.txAccounts
	}
	return c.store.accounts
}

func (c *mvccTestConn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	upper := strings.ToUpper(strings.TrimSpace(q))
	c.store.mu.Lock()
	defer c.store.mu.Unlock()

	c.store.execCount++
	if c.store.alwaysBusy {
		return nil, svcBusyErr{code: 5, msg: "database is locked"}
	}
	if c.store.failExecBusy > 0 {
		c.store.failExecBusy--
		return nil, svcBusyErr{code: 5, msg: "database is locked"}
	}

	accounts := c.activeAccounts()
	switch {
	case strings.HasPrefix(upper, "SAVEPOINT"), strings.HasPrefix(upper, "RELEASE"):
		return svcResult{lastID: c.lastID, affected: 0}, nil

	case strings.HasPrefix(upper, "INSERT INTO ACCOUNTS"):
		id := args[0].Value.(int64)
		bal := args[1].Value.(int64)
		if _, exists := accounts[id]; exists {
			return nil, errors.New("UNIQUE constraint failed: accounts.id")
		}
		accounts[id] = bal
		c.lastID = id
		c.txDirty = true
		if !c.inTx {
			c.store.version++
		}
		return svcResult{lastID: id, affected: 1}, nil

	case strings.HasPrefix(upper, "UPDATE ACCOUNTS SET BALANCE = BALANCE +"):
		delta := args[0].Value.(int64)
		id := args[1].Value.(int64)
		cur, ok := accounts[id]
		if !ok {
			return svcResult{lastID: c.lastID, affected: 0}, nil
		}
		accounts[id] = cur + delta
		c.txDirty = true
		if !c.inTx {
			c.store.version++
		}
		return svcResult{lastID: c.lastID, affected: 1}, nil

	case strings.HasPrefix(upper, "UPDATE ACCOUNTS SET BALANCE =") && strings.Contains(upper, "AND BALANCE ="):
		newBal := args[0].Value.(int64)
		id := args[1].Value.(int64)
		expectBal := args[2].Value.(int64)
		cur, ok := accounts[id]
		if !ok || cur != expectBal {
			return svcResult{lastID: c.lastID, affected: 0}, nil
		}
		accounts[id] = newBal
		c.txDirty = true
		if !c.inTx {
			c.store.version++
		}
		return svcResult{lastID: c.lastID, affected: 1}, nil

	case strings.HasPrefix(upper, "UPDATE ACCOUNTS SET BALANCE ="):
		newBal := args[0].Value.(int64)
		id := args[1].Value.(int64)
		if _, ok := accounts[id]; !ok {
			return svcResult{lastID: c.lastID, affected: 0}, nil
		}
		accounts[id] = newBal
		c.txDirty = true
		if !c.inTx {
			c.store.version++
		}
		return svcResult{lastID: c.lastID, affected: 1}, nil

	case strings.HasPrefix(upper, "INSERT INTO LOGS"):
		msg := args[0].Value.(string)
		id := c.store.nextLogID
		c.store.nextLogID++
		if c.inTx {
			c.txLogs[id] = msg
		} else {
			c.store.logs[id] = msg
			c.store.version++
		}
		c.lastID = id
		c.txDirty = true
		return svcResult{lastID: id, affected: 1}, nil

	default:
		return nil, fmt.Errorf("unsupported query in mvccTestConn.ExecContext: %q", q)
	}
}

func (c *mvccTestConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	upper := strings.ToUpper(strings.TrimSpace(q))
	c.store.mu.Lock()
	defer c.store.mu.Unlock()

	if c.store.alwaysBusy {
		return nil, svcBusyErr{code: 5, msg: "database is locked"}
	}
	if c.store.failQueryBusy > 0 {
		c.store.failQueryBusy--
		return nil, svcBusyErr{code: 5, msg: "database is locked"}
	}

	accounts := c.activeAccounts()

	// Multi-row INSERT ... RETURNING (args are pairs of id, balance)
	if strings.HasPrefix(upper, "INSERT INTO ACCOUNTS") && strings.Contains(upper, "RETURNING") {
		pending := make(map[int64]int64, len(args)/2)
		var retRows [][]driver.Value
		for i := 0; i+1 < len(args); i += 2 {
			id := args[i].Value.(int64)
			bal := args[i+1].Value.(int64)
			if _, exists := accounts[id]; exists {
				return nil, errors.New("UNIQUE constraint failed: accounts.id")
			}
			pending[id] = bal
			retRows = append(retRows, []driver.Value{id, bal})
		}
		commitOnEOF := !c.inTx
		if c.inTx {
			maps.Copy(c.txAccounts, pending)
			c.txDirty = true
		}
		snapVer := c.store.version
		return &mvccReturningRows{
			store:       c.store,
			cols:        []string{"id", "balance"},
			rows:        retRows,
			commitOnEOF: commitOnEOF,
			snapVer:     snapVer,
			pending:     pending,
		}, nil
	}

	if strings.HasPrefix(upper, "SELECT BALANCE FROM ACCOUNTS WHERE ID =") {
		id := args[0].Value.(int64)
		bal, ok := accounts[id]
		if !ok {
			return &mvccReturningRows{store: c.store, cols: []string{"balance"}}, nil
		}
		return &mvccReturningRows{
			store: c.store,
			cols:  []string{"balance"},
			rows:  [][]driver.Value{{bal}},
		}, nil
	}

	if strings.HasPrefix(upper, "SELECT ID, BALANCE FROM ACCOUNTS") {
		ids := make([]int, 0, len(accounts))
		for id := range accounts {
			ids = append(ids, int(id))
		}
		sort.Ints(ids)
		rows := make([][]driver.Value, len(ids))
		for i, id := range ids {
			rows[i] = []driver.Value{int64(id), accounts[int64(id)]}
		}
		failFirst := false
		if c.store.failFirstRowBusy > 0 {
			c.store.failFirstRowBusy--
			failFirst = true
		}
		return &mvccReturningRows{
			store:        c.store,
			cols:         []string{"id", "balance"},
			rows:         rows,
			failFirstRow: failFirst,
		}, nil
	}

	return nil, fmt.Errorf("unsupported query in mvccTestConn.QueryContext: %q", q)
}

type svcResult struct {
	lastID   int64
	affected int64
}

func (r svcResult) LastInsertId() (int64, error) { return r.lastID, nil }
func (r svcResult) RowsAffected() (int64, error) { return r.affected, nil }

type mvccReturningRows struct {
	store        *mvccTestStore
	cols         []string
	rows         [][]driver.Value
	pos          int
	failFirstRow bool
	commitOnEOF  bool
	committed    bool
	aborted      bool
	snapVer      uint64
	pending      map[int64]int64
}

func (r *mvccReturningRows) Columns() []string { return r.cols }

func (r *mvccReturningRows) Next(dest []driver.Value) error {
	if r.failFirstRow && r.pos == 0 {
		r.aborted = true
		return svcBusyErr{code: 5, msg: "database is locked"}
	}
	if r.pos < len(r.rows) {
		copy(dest, r.rows[r.pos])
		r.pos++
		return nil
	}
	if err := r.finalizeAutocommit(); err != nil {
		return err
	}
	return io.EOF
}

func (r *mvccReturningRows) finalizeAutocommit() error {
	if !r.commitOnEOF || r.committed || r.aborted {
		return nil
	}
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	if r.store.failEOFCommitBusy > 0 {
		r.store.failEOFCommitBusy--
		r.aborted = true
		return svcBusyErr{code: 517, msg: "SQLITE_BUSY_SNAPSHOT: database is locked"}
	}
	if r.store.conflictOnConcurrentTx && r.snapVer != r.store.version {
		r.aborted = true
		return svcBusyErr{code: 517, msg: "SQLITE_BUSY_SNAPSHOT: database is locked"}
	}
	for id := range r.pending {
		if _, exists := r.store.accounts[id]; exists {
			r.aborted = true
			return errors.New("UNIQUE constraint failed: accounts.id")
		}
	}
	maps.Copy(r.store.accounts, r.pending)
	r.store.version++
	r.committed = true
	return nil
}

func (r *mvccReturningRows) Close() error {
	if r.commitOnEOF && !r.committed && !r.aborted && r.pos >= len(r.rows) {
		return r.finalizeAutocommit()
	}
	r.aborted = true
	return nil
}

func startMVCCConnectTestServer(t *testing.T, store *mvccTestStore, multiwriter bool, maxOpenConns int) (sqlv1connect.DatabaseServiceClient, *sql.DB) {
	t.Helper()
	db := sql.OpenDB(svcConnector{drv: mvccTestDriver{store: store}})
	if maxOpenConns > 0 {
		db.SetMaxOpenConns(maxOpenConns)
	}
	t.Cleanup(func() { _ = db.Close() })

	hadb := &svcTestDB{db: db, multiwriter: multiwriter}
	svc := &Service{
		DBProvider: func(id string) (HADB, bool) {
			return hadb, id == "test"
		},
		ReplicationIDList: func() []string { return []string{"test"} },
		DSNList:           func() []string { return []string{"test.db"} },
		SQLExpectResultSet: func(_ context.Context, q string) (bool, error) {
			cls := classifySQL(q)
			return cls.readsData || cls.hasReturning, nil
		},
	}

	connectSrv := connect.NewServer()
	sqlv1connect.RegisterDatabaseServiceHandler(connectSrv, svc)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, connectSrv, connecthttp.WithReadMaxBytes(0))

	p := new(http.Protocols)
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	srv := httptest.NewUnstartedServer(mux)
	srv.Config.Protocols = p
	srv.Start()
	t.Cleanup(srv.Close)

	h2cProtocols := new(http.Protocols)
	h2cProtocols.SetUnencryptedHTTP2(true)
	httpClient := &http.Client{
		Transport: &http.Transport{
			Protocols: h2cProtocols,
		},
	}
	client := sqlv1connect.NewDatabaseServiceClient(connect.NewClient(
		connecthttp.NewTransport(httpClient, srv.URL, connecthttp.WithReadMaxBytes(0)),
	))
	return client, db
}

func makePositionalParams(vals ...any) []*sqlv1.NamedValue {
	out := make([]*sqlv1.NamedValue, len(vals))
	for i, v := range vals {
		tv, err := ToTypedValue(v)
		if err != nil {
			panic(err)
		}
		out[i] = &sqlv1.NamedValue{
			Ordinal: int64(i + 1),
			Value:   tv,
		}
	}
	return out
}

func TestServiceQueryAutocommitBusyRetriesAndReturningChunking(t *testing.T) {
	store := newMVCCTestStore()
	client, _ := startMVCCConnectTestServer(t, store, true, 0)

	stream, err := client.Query(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer stream.CloseSend()

	// 1. Autocommit QUERY_TYPE_EXEC_UPDATE encountering simulated "database is locked"
	store.mu.Lock()
	store.failExecBusy = 3
	store.mu.Unlock()

	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "INSERT INTO accounts (id, balance) VALUES (?, ?)",
		Params:        makePositionalParams(int64(1), int64(100)),
	}); err != nil {
		t.Fatal(err)
	}
	resp, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if resp.Error != "" || resp.RowsAffected != 1 || resp.LastInsertId != 1 {
		t.Fatalf("unexpected EXEC_UPDATE response after busy retries: %+v", resp)
	}

	// 2. Autocommit INSERT ... RETURNING WITHOUT chunkSize (chunkSize=0) failing on QueryContext and EOF commit
	store.mu.Lock()
	store.failQueryBusy = 1
	store.failEOFCommitBusy = 2
	store.mu.Unlock()

	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
		Sql:           "INSERT INTO accounts (id, balance) VALUES (?, ?) RETURNING id, balance",
		Params:        makePositionalParams(int64(2), int64(200)),
		ChunkSize:     0,
	}); err != nil {
		t.Fatal(err)
	}
	resp, err = stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if resp.Error != "" || len(resp.GetResultSet().GetRows()) != 1 {
		t.Fatalf("unexpected unchunked RETURNING response: %+v", resp)
	}

	// 3. Autocommit INSERT ... RETURNING WITH chunkSize=2 (5 rows -> chunks [2, 2, 1]),
	//    failing twice with SQLITE_BUSY_SNAPSHOT at EOF commit AFTER all 5 rows were produced!
	//    Client MUST NOT receive orphan/duplicate chunks from aborted attempts!
	store.mu.Lock()
	store.failEOFCommitBusy = 2
	store.mu.Unlock()

	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
		Sql:           "INSERT INTO accounts (id, balance) VALUES (?, ?), (?, ?), (?, ?), (?, ?), (?, ?) RETURNING id, balance",
		Params: makePositionalParams(
			int64(10), int64(10),
			int64(11), int64(11),
			int64(12), int64(12),
			int64(13), int64(13),
			int64(14), int64(14),
		),
		ChunkSize: 2,
	}); err != nil {
		t.Fatal(err)
	}
	var chunkLengths []int
	var receivedIDs []int64
	for {
		chunkResp, cErr := stream.Receive()
		if cErr != nil {
			t.Fatal(cErr)
		}
		if chunkResp.Error != "" {
			t.Fatalf("unexpected chunked RETURNING error: %s", chunkResp.Error)
		}
		rows := chunkResp.GetResultSet().GetRows()
		chunkLengths = append(chunkLengths, len(rows))
		for _, r := range rows {
			receivedIDs = append(receivedIDs, FromTypedValue(r.Values[0]).(int64))
		}
		if !chunkResp.HasMore {
			break
		}
	}
	if fmt.Sprint(chunkLengths) != "[2 2 1]" {
		t.Fatalf("chunkLengths = %v, want [2 2 1] (no leaked partial chunks!)", chunkLengths)
	}
	if fmt.Sprint(receivedIDs) != "[10 11 12 13 14]" {
		t.Fatalf("receivedIDs = %v, want [10 11 12 13 14]", receivedIDs)
	}

	// 4. Read-only SELECT with chunkSize=3 failing before firstChunk is sent -> retries cleanly!
	store.mu.Lock()
	store.failQueryBusy = 1
	store.failFirstRowBusy = 1
	store.mu.Unlock()

	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
		Sql:           "SELECT id, balance FROM accounts",
		ChunkSize:     3,
	}); err != nil {
		t.Fatal(err)
	}
	var selectChunks []int
	for {
		chunkResp, cErr := stream.Receive()
		if cErr != nil {
			t.Fatal(cErr)
		}
		if chunkResp.Error != "" {
			t.Fatalf("unexpected SELECT chunk error: %s", chunkResp.Error)
		}
		selectChunks = append(selectChunks, len(chunkResp.GetResultSet().GetRows()))
		if !chunkResp.HasMore {
			break
		}
	}
	// Total 7 rows (ids 1, 2, 10..14) -> chunks of [3, 3, 1]
	if fmt.Sprint(selectChunks) != "[3 3 1]" {
		t.Fatalf("selectChunks = %v, want [3 3 1]", selectChunks)
	}

	// 5. Concurrent clients executing autocommit RETURNING inserts & updates under optimistic snapshot conflicts
	store.mu.Lock()
	store.conflictOnConcurrentTx = true
	store.mu.Unlock()

	const workers = 12
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := range workers {
		wg.Go(func() {
			st, sErr := client.Query(context.Background())
			if sErr != nil {
				errCh <- sErr
				return
			}
			defer st.CloseSend()
			id := int64(1000 + i)
			if sErr := st.Send(&sqlv1.QueryRequest{
				ReplicationId: "test",
				Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
				Sql:           "INSERT INTO accounts (id, balance) VALUES (?, ?) RETURNING id, balance",
				Params:        makePositionalParams(id, int64(50)),
				ChunkSize:     1,
			}); sErr != nil {
				errCh <- sErr
				return
			}
			r, rErr := st.Receive()
			if rErr != nil {
				errCh <- rErr
				return
			}
			if r.Error != "" || r.HasMore || len(r.GetResultSet().GetRows()) != 1 {
				errCh <- fmt.Errorf("worker %d bad returning resp: %+v", i, r)
				return
			}
			if sErr := st.Send(&sqlv1.QueryRequest{
				ReplicationId: "test",
				Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
				Sql:           "UPDATE accounts SET balance = balance + ? WHERE id = ?",
				Params:        makePositionalParams(int64(25), id),
			}); sErr != nil {
				errCh <- sErr
				return
			}
			r, rErr = st.Receive()
			if rErr != nil {
				errCh <- rErr
				return
			}
			if r.Error != "" || r.RowsAffected != 1 {
				errCh <- fmt.Errorf("worker %d bad update resp: %+v", i, r)
			}
		})
	}
	wg.Wait()
	close(errCh)
	for wErr := range errCh {
		t.Fatalf("concurrent gRPC autocommit client error: %v", wErr)
	}
}

func sendAndExpectOK(t *testing.T, stream sqlv1connect.DatabaseServiceQueryClientStream, req *sqlv1.QueryRequest) *sqlv1.QueryResponse {
	t.Helper()
	if err := stream.Send(req); err != nil {
		t.Fatalf("Send(%q): %v", req.Sql, err)
	}
	resp, err := stream.Receive()
	if err != nil {
		t.Fatalf("Receive(%q): %v", req.Sql, err)
	}
	if resp.Error != "" {
		t.Fatalf("Query(%q) unexpected error: %s", req.Sql, resp.Error)
	}
	return resp
}

func TestServiceQueryExplicitTxWriteOnlyReplay(t *testing.T) {
	store := newMVCCTestStore()
	client, _ := startMVCCConnectTestServer(t, store, true, 0)

	stream, err := client.Query(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer stream.CloseSend()

	// 1. BEGIN (with transient SQLITE_BUSY on BeginTx) -> INSERT (explicit PK) -> UPDATE -> COMMIT (failing twice with SQLITE_BUSY_SNAPSHOT)
	store.mu.Lock()
	store.failBeginBusy = 2
	store.failTxCommitBusy = 2
	store.mu.Unlock()

	sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "BEGIN",
	})
	insResp := sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "INSERT INTO accounts (id, balance) VALUES (?, ?)",
		Params:        makePositionalParams(int64(42), int64(100)),
	})
	if insResp.LastInsertId != 42 || insResp.RowsAffected != 1 {
		t.Fatalf("unexpected INSERT resp: %+v", insResp)
	}
	updResp := sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "UPDATE accounts SET balance = ? WHERE id = ?",
		Params:        makePositionalParams(int64(350), int64(42)),
	})
	if updResp.RowsAffected != 1 {
		t.Fatalf("unexpected UPDATE resp: %+v", updResp)
	}

	// COMMIT hits SQLITE_BUSY_SNAPSHOT twice, rolls back, replays both statements, and commits cleanly!
	sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "COMMIT",
	})

	store.mu.Lock()
	gotBal := store.accounts[42]
	rollbacks := store.rollbackCount
	store.mu.Unlock()
	if gotBal != 350 {
		t.Fatalf("account 42 balance after replayed COMMIT = %d, want 350", gotBal)
	}
	if rollbacks != 2 {
		t.Fatalf("expected 2 rollbacks from the 2 failed commit attempts, got %d", rollbacks)
	}

	// 2. Verify replay aborts safely if RowsAffected diverges on replay (e.g. CAS predicate invalidated by concurrent write!)
	sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "BEGIN",
	})
	casResp := sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "UPDATE accounts SET balance = ? WHERE id = ? AND balance = ?",
		Params:        makePositionalParams(int64(900), int64(42), int64(350)),
	})
	if casResp.RowsAffected != 1 {
		t.Fatalf("expected CAS update to match 1 row initially, got %d", casResp.RowsAffected)
	}

	// Simulate concurrent writer changing balance to 500 right as COMMIT happens (causing snapshot conflict + replay divergence)
	store.mu.Lock()
	store.conflictOnConcurrentTx = true
	store.onBeforeTxCommitFn = func() {
		store.mu.Lock()
		store.accounts[42] = 500
		store.version++
		store.mu.Unlock()
	}
	store.mu.Unlock()

	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "COMMIT",
	}); err != nil {
		t.Fatal(err)
	}
	divResp, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if divResp.Error == "" || !IsSQLiteBusyError(errors.New(divResp.Error)) {
		t.Fatalf("expected conflict error when replay RowsAffected diverged, got %q", divResp.Error)
	}
	store.mu.Lock()
	balAfterDiv := store.accounts[42]
	store.mu.Unlock()
	if balAfterDiv != 500 {
		t.Fatalf("balance after aborted divergent replay = %d, want 500", balAfterDiv)
	}
}

func TestServiceQueryExplicitTxNoReplayOnRMWOrMissingPK(t *testing.T) {
	store := newMVCCTestStore()
	store.accounts[1] = 100
	client, _ := startMVCCConnectTestServer(t, store, true, 0)

	stream, err := client.Query(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer stream.CloseSend()

	// 1. Read-Modify-Write (BEGIN -> SELECT -> UPDATE -> COMMIT) encountering SQLITE_BUSY_SNAPSHOT on COMMIT:
	//    MUST NOT replay silently; MUST return error to client and roll back cleanly!
	sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "BEGIN",
	})
	selResp := sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
		Sql:           "SELECT balance FROM accounts WHERE id = ?",
		Params:        makePositionalParams(int64(1)),
	})
	if len(selResp.GetResultSet().GetRows()) != 1 {
		t.Fatalf("expected 1 row from SELECT, got %+v", selResp)
	}
	sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "UPDATE accounts SET balance = ? WHERE id = ?",
		Params:        makePositionalParams(int64(999), int64(1)),
	})

	store.mu.Lock()
	store.failTxCommitBusy = 1
	execBeforeCommit := store.execCount
	store.mu.Unlock()

	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "COMMIT",
	}); err != nil {
		t.Fatal(err)
	}
	rmwCommitResp, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if rmwCommitResp.Error == "" || !strings.Contains(strings.ToLower(rmwCommitResp.Error), "database is locked") {
		t.Fatalf("expected SQLITE_BUSY_SNAPSHOT error returned to RMW client without replay, got %+v", rmwCommitResp)
	}

	store.mu.Lock()
	execAfterCommit := store.execCount
	balAfterRMW := store.accounts[1]
	rollbacksAfterRMW := store.rollbackCount
	store.mu.Unlock()
	if execAfterCommit != execBeforeCommit {
		t.Fatalf("RMW transaction executed %d extra statements on commit failure, want 0 (no replay!)", execAfterCommit-execBeforeCommit)
	}
	if balAfterRMW != 100 {
		t.Fatalf("RMW transaction leaked uncommitted balance %d, want 100", balAfterRMW)
	}
	if rollbacksAfterRMW < 1 {
		t.Fatalf("expected failed RMW transaction to roll back cleanly, rollbacks=%d", rollbacksAfterRMW)
	}

	// 2. Explicit transaction with auto-generated LastInsertId (no explicit PK) MUST disqualify replay!
	sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "BEGIN",
	})
	logResp := sendAndExpectOK(t, stream, &sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "INSERT INTO logs (msg) VALUES (?)",
		Params:        makePositionalParams("auto-id-entry"),
	})
	if logResp.LastInsertId == 0 {
		t.Fatal("expected non-zero LastInsertId for auto-generated PK")
	}
	store.mu.Lock()
	store.failTxCommitBusy = 1
	store.mu.Unlock()

	if err := stream.Send(&sqlv1.QueryRequest{
		ReplicationId: "test",
		Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
		Sql:           "COMMIT",
	}); err != nil {
		t.Fatal(err)
	}
	autoIDCommitResp, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if autoIDCommitResp.Error == "" {
		t.Fatal("expected COMMIT error without replay when INSERT returned LastInsertId != 0 without explicit PK")
	}
	store.mu.Lock()
	logCount := len(store.logs)
	store.mu.Unlock()
	if logCount != 0 {
		t.Fatalf("expected rolled-back logs table to be empty, got %d rows", logCount)
	}
}

func TestServiceQueryContextCancelDuringBackoffAndConnPoolRelease(t *testing.T) {
	// Part A: Context cancellation aborts busy retry backoff promptly
	t.Run("context-cancel-during-backoff", func(t *testing.T) {
		store := newMVCCTestStore()
		store.alwaysBusy = true
		client, _ := startMVCCConnectTestServer(t, store, true, 0)

		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel()

		start := time.Now()
		stream, err := client.Query(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_ = stream.Send(&sqlv1.QueryRequest{
			ReplicationId: "test",
			Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
			Sql:           "INSERT INTO accounts (id, balance) VALUES (?, ?)",
			Params:        makePositionalParams(int64(1), int64(10)),
		})
		resp, recvErr := stream.Receive()
		elapsed := time.Since(start)
		if elapsed > 500*time.Millisecond {
			t.Fatalf("busy retry did not abort promptly on context timeout: took %v", elapsed)
		}
		if recvErr == nil && (resp == nil || resp.Error == "") {
			t.Fatalf("expected error on context timeout during busy backoff, got resp=%+v", resp)
		}
		_ = stream.CloseSend()
	})

	// Part B: On-demand *sql.Conn allocation & immediate release back to pool (MaxOpenConns=1)
	t.Run("on-demand-conn-pool-release", func(t *testing.T) {
		store := newMVCCTestStore()
		store.accounts[1] = 50
		client, _ := startMVCCConnectTestServer(t, store, true, 1) // MaxOpenConns(1)!

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		s1, err := client.Query(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer s1.CloseSend()

		s2, err := client.Query(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.CloseSend()

		// 1. Stream 1 runs autocommit query & update while staying open -> must NOT hold the single pool conn!
		sendAndExpectOK(t, s1, &sqlv1.QueryRequest{
			ReplicationId: "test",
			Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
			Sql:           "SELECT balance FROM accounts WHERE id = ?",
			Params:        makePositionalParams(int64(1)),
		})
		sendAndExpectOK(t, s1, &sqlv1.QueryRequest{
			ReplicationId: "test",
			Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
			Sql:           "UPDATE accounts SET balance = ? WHERE id = ?",
			Params:        makePositionalParams(int64(60), int64(1)),
		})

		// 2. Stream 2 opens explicit tx, commits, and stays open -> releases *sql.Conn back to pool on COMMIT!
		sendAndExpectOK(t, s2, &sqlv1.QueryRequest{ReplicationId: "test", Sql: "BEGIN"})
		sendAndExpectOK(t, s2, &sqlv1.QueryRequest{
			ReplicationId: "test",
			Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
			Sql:           "INSERT INTO accounts (id, balance) VALUES (?, ?)",
			Params:        makePositionalParams(int64(2), int64(200)),
		})
		sendAndExpectOK(t, s2, &sqlv1.QueryRequest{ReplicationId: "test", Sql: "COMMIT"})

		// 3. Stream 1 opens explicit tx, rolls back, and stays open -> releases *sql.Conn back to pool on ROLLBACK!
		sendAndExpectOK(t, s1, &sqlv1.QueryRequest{ReplicationId: "test", Sql: "BEGIN"})
		sendAndExpectOK(t, s1, &sqlv1.QueryRequest{
			ReplicationId: "test",
			Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
			Sql:           "INSERT INTO accounts (id, balance) VALUES (?, ?)",
			Params:        makePositionalParams(int64(3), int64(300)),
		})
		sendAndExpectOK(t, s1, &sqlv1.QueryRequest{ReplicationId: "test", Sql: "ROLLBACK"})

		// 4. Stream 2 runs failing RMW COMMIT (SQLITE_BUSY_SNAPSHOT) -> must ALSO release *sql.Conn on failed COMMIT!
		sendAndExpectOK(t, s2, &sqlv1.QueryRequest{ReplicationId: "test", Sql: "BEGIN"})
		sendAndExpectOK(t, s2, &sqlv1.QueryRequest{
			ReplicationId: "test",
			Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
			Sql:           "SELECT balance FROM accounts WHERE id = ?",
			Params:        makePositionalParams(int64(1)),
		})
		sendAndExpectOK(t, s2, &sqlv1.QueryRequest{
			ReplicationId: "test",
			Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_UPDATE,
			Sql:           "UPDATE accounts SET balance = ? WHERE id = ?",
			Params:        makePositionalParams(int64(70), int64(1)),
		})
		store.mu.Lock()
		store.failTxCommitBusy = 1
		store.mu.Unlock()
		if err := s2.Send(&sqlv1.QueryRequest{ReplicationId: "test", Sql: "COMMIT"}); err != nil {
			t.Fatal(err)
		}
		failResp, err := s2.Receive()
		if err != nil || failResp.Error == "" {
			t.Fatalf("expected failed RMW commit on s2, err=%v resp=%+v", err, failResp)
		}

		// 5. Stream 1 can STILL acquire the single *sql.Conn in MaxOpenConns(1) for a new transaction!
		sendAndExpectOK(t, s1, &sqlv1.QueryRequest{ReplicationId: "test", Sql: "BEGIN"})
		checkResp := sendAndExpectOK(t, s1, &sqlv1.QueryRequest{
			ReplicationId: "test",
			Type:          sqlv1.QueryType_QUERY_TYPE_EXEC_QUERY,
			Sql:           "SELECT balance FROM accounts WHERE id = ?",
			Params:        makePositionalParams(int64(1)),
		})
		sendAndExpectOK(t, s1, &sqlv1.QueryRequest{ReplicationId: "test", Sql: "COMMIT"})
		if got := FromTypedValue(checkResp.ResultSet.Rows[0].Values[0]).(int64); got != 60 {
			t.Fatalf("balance = %d, want 60", got)
		}
	})
}

func TestReplayClassificationAndBufferLimits(t *testing.T) {
	for _, tc := range []struct {
		sql           string
		wantCandidate bool
		wantModifies  bool
		wantReturning bool
	}{
		{"INSERT INTO accounts (id, balance) VALUES (?, ?)", true, true, false},
		{"UPDATE accounts SET balance = 10 WHERE id = 1", true, true, false},
		{"DELETE FROM accounts WHERE id = 1", true, true, false},
		{"SELECT * FROM accounts", false, false, false},
		{"PRAGMA journal_mode", false, false, false},
		{"EXPLAIN QUERY PLAN SELECT * FROM accounts", false, false, false},
		{"WITH cte AS (SELECT 1) SELECT * FROM cte", false, false, false},
		{"WITH cte AS (SELECT 1 AS id) UPDATE accounts SET balance = 0 WHERE id IN (SELECT id FROM cte)", false, true, false},
		{"VALUES (1, 2)", false, false, false},
		{"INSERT INTO accounts (id, balance) VALUES (1, 2) RETURNING id", false, true, true},
		{"UPDATE accounts SET balance = 2 WHERE id = 1 RETURNING balance", false, true, true},
		{"DELETE FROM accounts WHERE id = 1 RETURNING id", false, true, true},
		{"SAVEPOINT sp1", false, false, false},
		{"RELEASE sp1", false, false, false},
		{"INSERT INTO accounts (id, balance) VALUES (1, RANDOM())", false, true, false},
	} {
		cls := classifySQL(tc.sql)
		if cls.isWriteOnlyReplayCandidate() != tc.wantCandidate {
			t.Fatalf("classifySQL(%q).isWriteOnlyReplayCandidate() = %v, want %v", tc.sql, cls.isWriteOnlyReplayCandidate(), tc.wantCandidate)
		}
		if cls.modifies != tc.wantModifies {
			t.Fatalf("classifySQL(%q).modifies = %v, want %v", tc.sql, cls.modifies, tc.wantModifies)
		}
		if cls.hasReturning != tc.wantReturning {
			t.Fatalf("classifySQL(%q).hasReturning = %v, want %v", tc.sql, cls.hasReturning, tc.wantReturning)
		}
	}

	// Verify named parameter explicit PK detection and buffer 64-statement cap
	namedCls := classifySQL("INSERT INTO accounts (id, balance) VALUES (:id, :bal)")
	if !insertHasExplicitPK(namedCls.insertStmt, []any{sql.Named("id", int64(99)), sql.Named("bal", int64(10))}, 99) {
		t.Fatal("expected explicit PK with sql.Named(:id) to be recognized")
	}
	if insertHasExplicitPK(namedCls.insertStmt, []any{sql.Named("id", nil), sql.Named("bal", int64(10))}, 99) {
		t.Fatal("expected NULL :id to be rejected as explicit PK")
	}

	var buf txReplayBuffer
	buf.reset(true)
	for i := range maxTxReplayStatements {
		buf.record("UPDATE accounts SET balance = ? WHERE id = ?", []any{int64(i), int64(1)}, 1, 0, false)
		if !buf.eligible {
			t.Fatalf("buffer disqualified prematurely at statement %d", i+1)
		}
	}
	buf.record("UPDATE accounts SET balance = ? WHERE id = ?", []any{int64(999), int64(1)}, 1, 0, false)
	if buf.eligible || len(buf.entries) != 0 {
		t.Fatalf("expected buffer to disqualify and clear entries above %d statements, eligible=%v len=%d", maxTxReplayStatements, buf.eligible, len(buf.entries))
	}
}
