package grpc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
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
	execQueries []string
	undoCalls   int
}

func (s *svcTestDB) PubSeq() uint64 { return 1 }
func (s *svcTestDB) DB() *sql.DB    { return s.db }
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
