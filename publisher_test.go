package ha

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type relayTestRecord struct {
	id        int64
	subject   string
	timestamp int64
	changeset []byte
}

type relayTestDB struct {
	mu          sync.Mutex
	records     []relayTestRecord
	queryCount  int
	deleteCount int
}

type relayTestConnector struct {
	db *relayTestDB
}

func (c relayTestConnector) Connect(context.Context) (driver.Conn, error) {
	return relayTestConn{db: c.db}, nil
}

func (relayTestConnector) Driver() driver.Driver {
	return relayTestDriver{}
}

type relayTestDriver struct{}

func (relayTestDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("relay test driver must be opened through its connector")
}

type relayTestConn struct {
	db *relayTestDB
}

func (relayTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepared statements are not supported")
}

func (relayTestConn) Close() error { return nil }

func (relayTestConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions are not supported")
}

func (c relayTestConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if !strings.HasPrefix(query, "SELECT rowid, changeset FROM `"+OutboxTable+"`") ||
		!strings.HasSuffix(query, fmt.Sprintf("LIMIT %d", outboxDefaultRelayBatchSize)) {
		return nil, fmt.Errorf("unexpected relay query %q", query)
	}
	if len(args) != 1 {
		return nil, fmt.Errorf("unexpected relay query argument count: %d", len(args))
	}
	subject, ok := args[0].Value.(string)
	if !ok {
		return nil, errors.New("invalid subject argument")
	}

	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.queryCount++

	records := make([]relayTestRecord, 0)
	for _, record := range c.db.records {
		if record.subject == subject {
			records = append(records, record)
		}
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].timestamp == records[j].timestamp {
			return records[i].id < records[j].id
		}
		return records[i].timestamp < records[j].timestamp
	})
	if len(records) > outboxDefaultRelayBatchSize {
		records = records[:outboxDefaultRelayBatchSize]
	}

	rows := make([][]driver.Value, len(records))
	for i, record := range records {
		rows[i] = []driver.Value{record.id, record.changeset}
	}
	return &relayTestRows{rows: rows}, nil
}

func (c relayTestConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if !strings.HasPrefix(query, "DELETE FROM "+OutboxTable+" WHERE rowid IN (") {
		return nil, errors.New("unexpected relay delete")
	}

	ids := make(map[int64]struct{}, len(args))
	for _, arg := range args {
		id, ok := arg.Value.(int64)
		if !ok {
			return nil, errors.New("invalid rowid argument")
		}
		ids[id] = struct{}{}
	}

	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.deleteCount++
	remaining := c.db.records[:0]
	var deleted int64
	for _, record := range c.db.records {
		if _, ok := ids[record.id]; ok {
			deleted++
			continue
		}
		remaining = append(remaining, record)
	}
	c.db.records = remaining
	return relayTestResult(deleted), nil
}

type relayTestRows struct {
	rows [][]driver.Value
	next int
}

func (*relayTestRows) Columns() []string { return []string{"rowid", "changeset"} }

func (r *relayTestRows) Close() error { return nil }

func (r *relayTestRows) Next(dest []driver.Value) error {
	if r.next >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.next])
	r.next++
	return nil
}

type relayTestResult int64

func (r relayTestResult) LastInsertId() (int64, error) { return 0, nil }

func (r relayTestResult) RowsAffected() (int64, error) { return int64(r), nil }

type relayTestPublisher struct {
	nodes []string
}

func (p *relayTestPublisher) Publish(_ context.Context, cs *ChangeSet) error {
	p.nodes = append(p.nodes, cs.Node)
	return nil
}

func (*relayTestPublisher) Sequence() uint64 { return 0 }

func relayTestChangeSet(t *testing.T, node string) []byte {
	t.Helper()
	data, err := json.Marshal(&ChangeSet{Node: node})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestOutboxRelayPublishesBatchInOrder(t *testing.T) {
	state := &relayTestDB{records: []relayTestRecord{
		{id: 3, subject: "replication", timestamp: 3, changeset: relayTestChangeSet(t, "third")},
		{id: 1, subject: "replication", timestamp: 1, changeset: relayTestChangeSet(t, "first")},
		{id: 2, subject: "replication", timestamp: 2, changeset: relayTestChangeSet(t, "second")},
		{id: 4, subject: "other", timestamp: 4, changeset: relayTestChangeSet(t, "other")},
	}}
	db := sql.OpenDB(relayTestConnector{db: state})
	defer db.Close()

	publisher := &relayTestPublisher{}
	outbox := &OutboxPublisher{publisher: publisher, subject: "replication", localDB: db, batchSize: outboxDefaultRelayBatchSize}
	outbox.relay()

	if want := []string{"first", "second", "third"}; !reflect.DeepEqual(publisher.nodes, want) {
		t.Fatalf("published nodes = %v, want %v", publisher.nodes, want)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.queryCount != 1 || state.deleteCount != 1 {
		t.Fatalf("database operations = query:%d delete:%d, want one of each", state.queryCount, state.deleteCount)
	}
	if len(state.records) != 1 || state.records[0].subject != "other" {
		t.Fatalf("remaining outbox records = %+v, want only the other subject", state.records)
	}
}

func TestOutboxRelayLimitsBatchSize(t *testing.T) {
	state := &relayTestDB{}
	for i := 1; i <= outboxDefaultRelayBatchSize+1; i++ {
		state.records = append(state.records, relayTestRecord{
			id:        int64(i),
			subject:   "replication",
			timestamp: int64(i),
			changeset: relayTestChangeSet(t, fmt.Sprintf("node-%d", i)),
		})
	}
	db := sql.OpenDB(relayTestConnector{db: state})
	defer db.Close()

	publisher := &relayTestPublisher{}
	outbox := &OutboxPublisher{publisher: publisher, subject: "replication", localDB: db, batchSize: outboxDefaultRelayBatchSize}
	outbox.relay()

	if got := len(publisher.nodes); got != outboxDefaultRelayBatchSize {
		t.Fatalf("published %d records, want batch size %d", got, outboxDefaultRelayBatchSize)
	}
	state.mu.Lock()
	if len(state.records) != 1 || state.records[0].id != int64(outboxDefaultRelayBatchSize+1) {
		state.mu.Unlock()
		t.Fatalf("remaining records = %+v, want the record after the first batch", state.records)
	}
	state.mu.Unlock()

	outbox.relay()
	if got := len(publisher.nodes); got != outboxDefaultRelayBatchSize+1 {
		t.Fatalf("published %d records after second relay, want %d", got, outboxDefaultRelayBatchSize+1)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if len(state.records) != 0 || state.queryCount != 2 || state.deleteCount != 2 {
		t.Fatalf("records = %d, queries = %d, deletes = %d; want all records drained in two batches", len(state.records), state.queryCount, state.deleteCount)
	}
}

func TestOutboxRelayDeletesOnlyPublishedPrefix(t *testing.T) {
	state := &relayTestDB{records: []relayTestRecord{
		{id: 1, subject: "replication", timestamp: 1, changeset: relayTestChangeSet(t, "first")},
		{id: 2, subject: "replication", timestamp: 2, changeset: []byte("{")},
		{id: 3, subject: "replication", timestamp: 3, changeset: relayTestChangeSet(t, "third")},
	}}
	db := sql.OpenDB(relayTestConnector{db: state})
	defer db.Close()

	publisher := &relayTestPublisher{}
	outbox := &OutboxPublisher{publisher: publisher, subject: "replication", localDB: db, batchSize: outboxDefaultRelayBatchSize}
	outbox.relay()

	if want := []string{"first"}; !reflect.DeepEqual(publisher.nodes, want) {
		t.Fatalf("published nodes = %v, want %v", publisher.nodes, want)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.deleteCount != 1 || len(state.records) != 2 || state.records[0].id != 2 || state.records[1].id != 3 {
		t.Fatalf("remaining records = %+v after %d deletes, want failed record and later records intact", state.records, state.deleteCount)
	}
}

type codedBusyErr struct {
	code int
	msg  string
}

func (e codedBusyErr) Error() string { return e.msg }
func (e codedBusyErr) Code() int     { return e.code }

type extCodedBusyErr struct {
	ext int
	msg string
}

func (e extCodedBusyErr) Error() string     { return e.msg }
func (e extCodedBusyErr) ExtendedCode() int { return e.ext }

type sqlite3StructErr struct {
	Code         int
	ExtendedCode int
	msg          string
}

func (e sqlite3StructErr) Error() string { return e.msg }

func TestIsSQLiteBusyErrorAndBackoffCancel(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"code-busy", codedBusyErr{code: 5, msg: "busy"}, true},
		{"code-busy-snapshot", codedBusyErr{code: 517, msg: "snapshot conflict"}, true},
		{"ext-code-busy-snapshot", extCodedBusyErr{ext: 517, msg: "snapshot"}, true},
		{"struct-fields-busy-snapshot", sqlite3StructErr{Code: 5, ExtendedCode: 517, msg: "conflict"}, true},
		{"wrapped-join", errors.Join(errors.New("outer"), codedBusyErr{code: 517, msg: "inner"}), true},
		{"text-database-is-locked", errors.New("sqlite3: database is locked"), true},
		{"text-sqlite-busy", errors.New("error [SQLITE_BUSY_SNAPSHOT]"), true},
		{"non-busy-code", codedBusyErr{code: 19, msg: "UNIQUE constraint failed"}, false},
		{"context-canceled", fmt.Errorf("database is locked: %w", context.Canceled), false},
		{"context-deadline", fmt.Errorf("SQLITE_BUSY: %w", context.DeadlineExceeded), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSQLiteBusyError(tc.err); got != tc.want {
				t.Fatalf("isSQLiteBusyError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}

	canceledCtx, cancelImmediate := context.WithCancel(context.Background())
	cancelImmediate()
	if err := sleepBusyBackoff(canceledCtx, 5); !errors.Is(err, context.Canceled) {
		t.Fatalf("sleepBusyBackoff with canceled ctx = %v, want context.Canceled", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(5 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	var loopErr error
	for attempt := range 500 {
		if err := sleepBusyBackoff(ctx, attempt); err != nil {
			loopErr = err
			break
		}
	}
	if !errors.Is(loopErr, context.Canceled) {
		t.Fatalf("backoff loop error = %v, want context.Canceled", loopErr)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("backoff loop took %v after context cancel", elapsed)
	}
}

type pragmaProbeDriver struct {
	ndbfile string
	hasUnev bool
	unevVal int64
	probes  *atomic.Int32
}

func (d pragmaProbeDriver) Open(string) (driver.Conn, error) {
	return &pragmaProbeConn{drv: d}, nil
}

type pragmaProbeConn struct {
	drv pragmaProbeDriver
}

func (c *pragmaProbeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unsupported")
}
func (c *pragmaProbeConn) Close() error              { return nil }
func (c *pragmaProbeConn) Begin() (driver.Tx, error) { return nil, errors.New("unsupported") }

func (c *pragmaProbeConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	c.drv.probes.Add(1)
	switch {
	case strings.Contains(q, "hct_ndbfile"):
		if c.drv.ndbfile == "" {
			return &relayTestRows{rows: nil}, nil
		}
		return &relayTestRows{rows: [][]driver.Value{{c.drv.ndbfile, ""}}}, nil
	case strings.Contains(q, "hct_try_before_unevict"):
		if !c.drv.hasUnev {
			return &relayTestRows{rows: nil}, nil
		}
		return &relayTestRows{rows: [][]driver.Value{{c.drv.unevVal, ""}}}, nil
	default:
		return &relayTestRows{rows: nil}, nil
	}
}

func TestIsMultiwriterDetectionAndCaching(t *testing.T) {
	t.Run("dsn-flags", func(t *testing.T) {
		for _, dsn := range []string{
			"file:test1.db?vfs=multiwriter&_journal=WAL",
			"file:test2.db?hctree=1",
			"file:test3.db?HCTREE=true",
		} {
			var probes atomic.Int32
			c := &Connector{dsn: dsn, driver: pragmaProbeDriver{probes: &probes}}
			if !c.IsMultiwriter() {
				t.Fatalf("IsMultiwriter(%q) = false, want true", dsn)
			}
			if probes.Load() != 0 {
				t.Fatalf("expected DSN fast-path without PRAGMA probe, got %d probes", probes.Load())
			}
		}
	})

	t.Run("existing-hctree-ndbfile", func(t *testing.T) {
		var probes atomic.Int32
		c := &Connector{
			dsn:    "file:existing_hct.db",
			driver: pragmaProbeDriver{ndbfile: "1", probes: &probes},
		}
		if !c.IsMultiwriter() || !c.IsMultiwriter() {
			t.Fatal("expected existing HC-Tree DB via hct_ndbfile to report IsMultiwriter=true")
		}
		if probes.Load() != 1 {
			t.Fatalf("expected cached detection after 1 probe, got %d", probes.Load())
		}
	})

	t.Run("existing-hctree-try-before-unevict", func(t *testing.T) {
		var probes atomic.Int32
		c := &Connector{
			dsn:    "file:existing_hct2.db",
			driver: pragmaProbeDriver{hasUnev: true, unevVal: 0, probes: &probes},
		}
		if !c.IsMultiwriter() || !c.IsMultiwriter() {
			t.Fatal("expected existing HC-Tree DB via hct_try_before_unevict to report IsMultiwriter=true")
		}
		if probes.Load() != 2 {
			t.Fatalf("expected cached detection after initial 2 pragma probes, got %d", probes.Load())
		}
	})

	t.Run("standard-sqlite", func(t *testing.T) {
		var probes atomic.Int32
		c := &Connector{
			dsn:    "file:regular.db?_journal=WAL",
			driver: pragmaProbeDriver{probes: &probes},
		}
		if c.IsMultiwriter() || c.IsMultiwriter() {
			t.Fatal("expected regular SQLite DB to report IsMultiwriter=false")
		}
		if probes.Load() != 2 {
			t.Fatalf("expected cached false after initial 2 pragma probes, got %d", probes.Load())
		}
	})
}

type outboxSimRow struct {
	id        int64
	subject   string
	changeset string
	timestamp int64
}

type outboxSimUser struct {
	id   int64
	name string
}

type outboxSimStore struct {
	mu               sync.Mutex
	tables           map[string]bool
	users            map[int64]outboxSimUser
	outbox           map[int64]outboxSimRow
	failBeginBusy    int
	failExecBusy     int
	failOutboxBusy   int
	failCommitBusy   int
	beginCalls       int
	execCalls        int
	commitCalls      int
	rollbackCalls    int
	conflictOnShared bool
	version          uint64
}

func newOutboxSimStore() *outboxSimStore {
	return &outboxSimStore{
		tables: make(map[string]bool),
		users:  make(map[int64]outboxSimUser),
		outbox: make(map[int64]outboxSimRow),
	}
}

type outboxSimDriver struct {
	store *outboxSimStore
}

func (d outboxSimDriver) Open(string) (driver.Conn, error) {
	return &outboxSimConn{store: d.store}, nil
}

type outboxSimConnector struct {
	store *outboxSimStore
}

func (c outboxSimConnector) Connect(context.Context) (driver.Conn, error) {
	return &outboxSimConn{store: c.store}, nil
}

func (c outboxSimConnector) Driver() driver.Driver {
	return outboxSimDriver{store: c.store}
}

type outboxSimHooksAdapter struct {
	store *outboxSimStore
}

func (a outboxSimHooksAdapter) WrapConn(c driver.Conn, _ *Connector) (SQLiteConn, error) {
	return c.(*outboxSimConn), nil
}

func (a outboxSimHooksAdapter) EnableHooks(conn SQLiteConn, cb HookCallbacks) {
	sc := conn.(*outboxSimConn)
	sc.hooksEnabled = true
	sc.cb = cb
}

func (a outboxSimHooksAdapter) DisableHooks(conn SQLiteConn) {
	sc := conn.(*outboxSimConn)
	sc.hooksEnabled = false
}

func (a outboxSimHooksAdapter) NoHooksConnector(string) (driver.Connector, error) {
	return outboxSimConnector{store: a.store}, nil
}

type outboxSimConn struct {
	store        *outboxSimStore
	hooksEnabled bool
	cb           HookCallbacks
	inTx         bool
	snapVer      uint64
	txTables     map[string]bool
	txUsers      map[int64]outboxSimUser
	txOutbox     map[int64]outboxSimRow
	txDirty      bool
}

func (c *outboxSimConn) Prepare(query string) (driver.Stmt, error) {
	return nil, errors.New("use context methods")
}

func (c *outboxSimConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	return nil, errors.New("use context methods")
}

func (c *outboxSimConn) Close() error { return nil }

func (c *outboxSimConn) Deserialize([]byte, string) error { return nil }

func (c *outboxSimConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *outboxSimConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.beginCalls++
	if c.store.failBeginBusy > 0 {
		c.store.failBeginBusy--
		return nil, codedBusyErr{code: 5, msg: "SQLITE_BUSY: database is locked"}
	}
	if c.inTx {
		return nil, errors.New("cannot start a transaction within a transaction")
	}
	c.inTx = true
	c.snapVer = c.store.version
	c.txDirty = false
	c.txTables = make(map[string]bool)
	c.txUsers = make(map[int64]outboxSimUser)
	c.txOutbox = make(map[int64]outboxSimRow)
	return &outboxSimTx{conn: c}, nil
}

type outboxSimTx struct {
	conn *outboxSimConn
}

func (t *outboxSimTx) Commit() error {
	c := t.conn
	c.store.mu.Lock()
	if !c.inTx {
		c.store.mu.Unlock()
		return sql.ErrTxDone
	}
	c.store.commitCalls++
	if c.store.failCommitBusy > 0 {
		c.store.failCommitBusy--
		c.store.mu.Unlock()
		return codedBusyErr{code: 517, msg: "SQLITE_BUSY_SNAPSHOT: database is locked"}
	}
	if c.store.conflictOnShared && c.txDirty && c.snapVer != c.store.version {
		c.store.mu.Unlock()
		return codedBusyErr{code: 517, msg: "SQLITE_BUSY_SNAPSHOT: database is locked"}
	}
	c.store.mu.Unlock()

	if c.hooksEnabled && c.cb.OnCommit != nil {
		if err := c.cb.OnCommit(); err != nil {
			_ = t.Rollback()
			return err
		}
	}

	c.store.mu.Lock()
	if c.txDirty {
		c.store.version++
	}
	for k, v := range c.txTables {
		c.store.tables[k] = v
	}
	for k, v := range c.txUsers {
		c.store.users[k] = v
	}
	for k, v := range c.txOutbox {
		c.store.outbox[k] = v
	}
	c.inTx = false
	c.txTables = nil
	c.txUsers = nil
	c.txOutbox = nil
	c.store.mu.Unlock()
	return nil
}

func (t *outboxSimTx) Rollback() error {
	c := t.conn
	c.store.mu.Lock()
	wasInTx := c.inTx
	if wasInTx {
		c.store.rollbackCalls++
	}
	c.inTx = false
	c.txTables = nil
	c.txUsers = nil
	c.txOutbox = nil
	c.txDirty = false
	c.store.mu.Unlock()
	if wasInTx && c.hooksEnabled && c.cb.OnRollback != nil {
		c.cb.OnRollback()
	}
	return nil
}

func (c *outboxSimConn) activeState() (map[string]bool, map[int64]outboxSimUser, map[int64]outboxSimRow) {
	if c.inTx {
		return c.txTables, c.txUsers, c.txOutbox
	}
	return c.store.tables, c.store.users, c.store.outbox
}

func (c *outboxSimConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	trimmed := strings.TrimSpace(query)
	upper := strings.ToUpper(trimmed)

	c.store.mu.Lock()
	tables, users, outbox := c.activeState()

	if strings.Contains(upper, strings.ToUpper(OutboxTable)) {
		if strings.HasPrefix(upper, "CREATE TABLE") {
			tables[OutboxTable] = true
			c.txDirty = true
			c.store.mu.Unlock()
			return relayTestResult(0), nil
		}
		if strings.HasPrefix(upper, "INSERT INTO "+strings.ToUpper(OutboxTable)) {
			if c.store.failOutboxBusy > 0 {
				c.store.failOutboxBusy--
				c.store.mu.Unlock()
				return nil, errors.New("database is locked")
			}
			if !tables[OutboxTable] && !c.store.tables[OutboxTable] {
				c.store.mu.Unlock()
				return nil, errors.New("no such table: " + OutboxTable)
			}
			row := outboxSimRow{
				id:        args[0].Value.(int64),
				subject:   args[1].Value.(string),
				changeset: args[2].Value.(string),
				timestamp: args[3].Value.(int64),
			}
			outbox[row.id] = row
			c.txDirty = true
			c.store.mu.Unlock()
			return relayTestResult(1), nil
		}
		if strings.HasPrefix(upper, "DELETE FROM "+strings.ToUpper(OutboxTable)) {
			var deleted int64
			for _, arg := range args {
				id := arg.Value.(int64)
				if _, ok := outbox[id]; ok {
					delete(outbox, id)
					deleted++
				}
			}
			c.store.mu.Unlock()
			return relayTestResult(deleted), nil
		}
	}

	c.store.execCalls++
	if c.store.failExecBusy > 0 {
		c.store.failExecBusy--
		c.store.mu.Unlock()
		return nil, errors.New("database is locked")
	}

	switch {
	case strings.HasPrefix(upper, "CREATE TABLE"):
		// Extract table name after CREATE TABLE [IF NOT EXISTS] <name>
		rest := upper
		rest = strings.TrimPrefix(rest, "CREATE TABLE")
		rest = strings.TrimSpace(rest)
		rest = strings.TrimPrefix(rest, "IF NOT EXISTS")
		rest = strings.TrimSpace(rest)
		nameEnd := strings.IndexAny(rest, " (")
		tblName := strings.ToLower(rest)
		if nameEnd > 0 {
			tblName = strings.ToLower(rest[:nameEnd])
		}
		tables[tblName] = true
		c.txDirty = true
		if !c.inTx {
			c.store.version++
		}
		c.store.mu.Unlock()
		return relayTestResult(0), nil

	case strings.HasPrefix(upper, "INSERT INTO USERS"):
		id := args[0].Value.(int64)
		name := args[1].Value.(string)
		users[id] = outboxSimUser{id: id, name: name}
		c.txDirty = true
		if !c.inTx {
			c.store.version++
		}
		c.store.mu.Unlock()
		if c.hooksEnabled && c.cb.OnPreUpdate != nil {
			c.cb.OnPreUpdate(Change{
				Database:  "main",
				Table:     "users",
				Operation: "INSERT",
				NewRowID:  id,
				NewValues: []any{id, name},
			})
		}
		return sqliteResult{lastInsertId: id, rowsAffected: 1}, nil

	default:
		c.store.mu.Unlock()
		return nil, fmt.Errorf("unexpected exec query: %q", query)
	}
}

func (c *outboxSimConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	trimmed := strings.TrimSpace(query)
	upper := strings.ToUpper(trimmed)

	if strings.Contains(upper, "PRAGMA_TABLE_INFO") {
		return &outboxSimRows{
			cols: []string{"name", "type", "pk"},
			rows: [][]driver.Value{
				{"id", "INTEGER", int64(1)},
				{"name", "TEXT", int64(0)},
			},
		}, nil
	}

	if strings.HasPrefix(query, "SELECT rowid, changeset FROM `"+OutboxTable+"`") {
		subject := args[0].Value.(string)
		c.store.mu.Lock()
		var recs []outboxSimRow
		for _, r := range c.store.outbox {
			if r.subject == subject {
				recs = append(recs, r)
			}
		}
		c.store.mu.Unlock()
		sort.Slice(recs, func(i, j int) bool {
			if recs[i].timestamp == recs[j].timestamp {
				return recs[i].id < recs[j].id
			}
			return recs[i].timestamp < recs[j].timestamp
		})
		rows := make([][]driver.Value, len(recs))
		for i, r := range recs {
			rows[i] = []driver.Value{r.id, []byte(r.changeset)}
		}
		return &outboxSimRows{cols: []string{"rowid", "changeset"}, rows: rows}, nil
	}

	if strings.HasPrefix(upper, "INSERT INTO USERS") && strings.Contains(upper, "RETURNING") {
		c.store.mu.Lock()
		c.store.execCalls++
		if c.store.failExecBusy > 0 {
			c.store.failExecBusy--
			c.store.mu.Unlock()
			return nil, codedBusyErr{code: 5, msg: "database is locked"}
		}
		_, users, _ := c.activeState()
		id := args[0].Value.(int64)
		name := args[1].Value.(string)
		users[id] = outboxSimUser{id: id, name: name}
		c.txDirty = true
		c.store.mu.Unlock()
		if c.hooksEnabled && c.cb.OnPreUpdate != nil {
			c.cb.OnPreUpdate(Change{
				Database:  "main",
				Table:     "users",
				Operation: "INSERT",
				NewRowID:  id,
				NewValues: []any{id, name},
			})
		}
		return &outboxSimRows{
			cols: []string{"id", "name"},
			rows: [][]driver.Value{{id, name}},
		}, nil
	}

	return &outboxSimRows{}, nil
}

type outboxSimRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *outboxSimRows) Columns() []string { return r.cols }
func (r *outboxSimRows) Close() error      { return nil }
func (r *outboxSimRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

type recordingChangeSetPublisher struct {
	mu         sync.Mutex
	changesets []*ChangeSet
	seq        uint64
}

func (p *recordingChangeSetPublisher) Publish(_ context.Context, cs *ChangeSet) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := *cs
	cp.Changes = append([]Change(nil), cs.Changes...)
	p.changesets = append(p.changesets, &cp)
	p.seq++
	return nil
}

func (p *recordingChangeSetPublisher) Sequence() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.seq
}

func (p *recordingChangeSetPublisher) snapshot() []*ChangeSet {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*ChangeSet, len(p.changesets))
	copy(out, p.changesets)
	return out
}

func waitForPublishedCount(t *testing.T, pub *recordingChangeSetPublisher, want int) []*ChangeSet {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got := pub.snapshot()
		if len(got) >= want {
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d published changesets, got %d", want, len(pub.snapshot()))
	return nil
}

func TestAutocommitOutboxPublisherBusyRetriesExecCommitDDLAndReturning(t *testing.T) {
	store := newOutboxSimStore()
	recPub := &recordingChangeSetPublisher{}
	dsn := fmt.Sprintf("file:outbox_retry_%d.db?hctree=1", time.Now().UnixNano())

	conn, err := NewConnector(
		dsn,
		outboxSimDriver{store: store},
		func() ConnHooksProvider {
			return NewSQLiteHooksProvider(outboxSimHooksAdapter{store: store})
		},
		nil,
		WithName("node-mw"),
		WithReplicationID("outbox-retry-repl"),
		WithReplicationPublisher(recPub),
		WithAsyncPublisher(),
	)
	if err != nil {
		t.Fatalf("NewConnector: %v", err)
	}
	defer conn.Close()

	if !conn.IsMultiwriter() {
		t.Fatal("expected IsMultiwriter() == true for hctree=1 DSN")
	}

	db := conn.DB()

	// 1. DDL statement experiencing busy errors on BeginTx, ExecContext, and Commit:
	//    must succeed after retries and publish the DDL ChangeSet ONCE (never lost, never duplicated).
	store.mu.Lock()
	store.failBeginBusy = 1
	store.failExecBusy = 1
	store.failCommitBusy = 2
	store.mu.Unlock()

	if _, err := db.ExecContext(context.Background(), "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE after busy retries failed: %v", err)
	}
	published := waitForPublishedCount(t, recPub, 1)
	if len(published) != 1 {
		t.Fatalf("published changesets after DDL = %d, want 1", len(published))
	}
	gotDDL := strings.ReplaceAll(published[0].Changes[0].Command, `"`, "")
	if len(published[0].Changes) != 1 || published[0].Changes[0].Operation != "SQL" ||
		!strings.Contains(gotDDL, "CREATE TABLE IF NOT EXISTS users") {
		t.Fatalf("unexpected DDL changeset after retries: %+v", published[0].Changes)
	}

	// 2. Autocommit INSERT experiencing SQLITE_BUSY on ExecContext, outbox INSERT, and SQLITE_BUSY_SNAPSHOT on Commit:
	//    must succeed and publish exactly ONE changeset with ONE INSERT change.
	store.mu.Lock()
	store.failExecBusy = 2
	store.failOutboxBusy = 1
	store.failCommitBusy = 3
	store.mu.Unlock()

	if _, err := db.ExecContext(context.Background(), "INSERT INTO users (id, name) VALUES (?, ?)", int64(1), "Alice"); err != nil {
		t.Fatalf("INSERT after busy retries failed: %v", err)
	}
	published = waitForPublishedCount(t, recPub, 2)
	time.Sleep(30 * time.Millisecond) // verify no extra duplicate outbox records arrive
	published = recPub.snapshot()
	if len(published) != 2 {
		t.Fatalf("published changesets after INSERT = %d, want 2 (1 DDL + 1 INSERT)", len(published))
	}
	if len(published[1].Changes) != 1 || published[1].Changes[0].Operation != "INSERT" {
		t.Fatalf("expected single INSERT change without duplicates from rolled-back attempts, got %+v", published[1].Changes)
	}

	// 3. Autocommit INSERT ... RETURNING experiencing SQLITE_BUSY_SNAPSHOT on Commit:
	//    must materialize & retry atomically, returning exact committed row and publishing once.
	store.mu.Lock()
	store.failExecBusy = 1
	store.failCommitBusy = 2
	store.mu.Unlock()

	var retID int64
	var retName string
	if err := db.QueryRowContext(context.Background(), "INSERT INTO users (id, name) VALUES (?, ?) RETURNING id, name", int64(2), "Bob").Scan(&retID, &retName); err != nil {
		t.Fatalf("INSERT ... RETURNING after busy retries failed: %v", err)
	}
	if retID != 2 || retName != "Bob" {
		t.Fatalf("RETURNING got (%d, %q), want (2, \"Bob\")", retID, retName)
	}
	published = waitForPublishedCount(t, recPub, 3)
	time.Sleep(30 * time.Millisecond)
	published = recPub.snapshot()
	if len(published) != 3 || len(published[2].Changes) != 1 {
		t.Fatalf("expected 3 total published changesets with 1 change on RETURNING insert, got %d (%+v)", len(published), published)
	}

	// 4. True concurrent writers with optimistic snapshot conflicts (conflictOnShared = true):
	store.mu.Lock()
	store.conflictOnShared = true
	store.mu.Unlock()

	const workers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := range workers {
		wg.Go(func() {
			id := int64(100 + i)
			_, wErr := db.ExecContext(context.Background(), "INSERT INTO users (id, name) VALUES (?, ?)", id, fmt.Sprintf("user-%d", i))
			if wErr != nil {
				errCh <- wErr
			}
		})
	}
	wg.Wait()
	close(errCh)
	for wErr := range errCh {
		t.Fatalf("concurrent writer failed: %v", wErr)
	}

	published = waitForPublishedCount(t, recPub, 3+workers)
	time.Sleep(30 * time.Millisecond)
	published = recPub.snapshot()
	if len(published) != 3+workers {
		t.Fatalf("published changesets after %d concurrent writers = %d, want %d", workers, len(published), 3+workers)
	}
	store.mu.Lock()
	userCount := len(store.users)
	remainingOutbox := len(store.outbox)
	store.mu.Unlock()
	if userCount != 2+workers || remainingOutbox != 0 {
		t.Fatalf("users=%d remainingOutbox=%d, want %d and 0", userCount, remainingOutbox, 2+workers)
	}
}

type mockDistributed2PCPublisher struct {
	mu       sync.Mutex
	prepares int
}

func (p *mockDistributed2PCPublisher) Publish(context.Context, *ChangeSet) error { return nil }
func (p *mockDistributed2PCPublisher) Sequence() uint64                          { return 0 }
func (p *mockDistributed2PCPublisher) PrepareTwoPhaseCommit(context.Context, *ChangeSet) (PreparedTwoPhaseCommit, error) {
	p.mu.Lock()
	p.prepares++
	p.mu.Unlock()
	return &mockDistributed2PCPrepared{}, nil
}

type mockDistributed2PCPrepared struct{}

func (*mockDistributed2PCPrepared) RecordCommitDecision(context.Context, TwoPhaseCommitDecisionWriter) error {
	return nil
}
func (*mockDistributed2PCPrepared) Commit(context.Context) error                { return nil }
func (*mockDistributed2PCPrepared) Abort() error                                { return nil }
func (*mockDistributed2PCPrepared) ResolveCommit(context.Context) (bool, error) { return false, nil }
func (*mockDistributed2PCPrepared) Close()                                      {}

func TestDistributedTwoPhaseCommitDoesNotRePrepareOnLocalCommitBusy(t *testing.T) {
	store := newOutboxSimStore()
	store.tables["users"] = true
	store.failCommitBusy = 2

	distPub := &mockDistributed2PCPublisher{}
	dsn := fmt.Sprintf("file:dist_2pc_%d.db?vfs=multiwriter", time.Now().UnixNano())
	conn, err := NewConnector(
		dsn,
		outboxSimDriver{store: store},
		func() ConnHooksProvider {
			return NewSQLiteHooksProvider(outboxSimHooksAdapter{store: store})
		},
		nil,
		WithName("node-dist"),
		WithReplicationID("dist-2pc-repl"),
		WithReplicationPublisher(distPub),
	)
	if err != nil {
		t.Fatalf("NewConnector: %v", err)
	}
	defer conn.Close()

	_, err = conn.DB().ExecContext(context.Background(), "INSERT INTO users (id, name) VALUES (?, ?)", int64(1), "Dist")
	if !isSQLiteBusyError(err) {
		t.Fatalf("expected busy commit error without re-running remote Prepare, got %v", err)
	}
	distPub.mu.Lock()
	prepares := distPub.prepares
	distPub.mu.Unlock()
	if prepares != 1 {
		t.Fatalf("remote PrepareTwoPhaseCommit ran %d times, want 1 (must not re-prepare remote participants)", prepares)
	}
}
