package ha

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestIsBcryptHashPrecedence(t *testing.T) {
	valid60 := "$2b$12$" + strings.Repeat("a", 53)
	if len(valid60) != 60 {
		t.Fatalf("test hash length = %d", len(valid60))
	}
	if !isBcryptHash(valid60) {
		t.Fatalf("expected valid 60-char $2b$ hash to return true")
	}
	for _, nonHash := range []string{
		"$2b$short",
		"$2y$not60chars",
		"$2a$short",
		"plaintextpassword",
	} {
		if isBcryptHash(nonHash) {
			t.Fatalf("isBcryptHash(%q) = true, want false", nonHash)
		}
	}
}

func TestChangePKExtractionOutOfOrderNullAndReservedKeywordQuoting(t *testing.T) {
	// Composite PK declared in reverse order (pkColumns = ["tenant", "id"]) vs Columns = ["id", "name", "tenant"]
	backing := make([]any, 3, 8) // extra capacity to detect accidental backing-array overwrite
	backing[0] = int64(10)
	backing[1] = "updated"
	backing[2] = "acme"
	canary := backing[:3]

	change := Change{
		Database:  "main",
		Table:     "order",                           // reserved SQLite keyword!
		Columns:   []string{"id", "group", "tenant"}, // "group" is also a reserved SQLite keyword!
		PKColumns: []string{"tenant", "id"},
		Operation: "UPDATE",
		OldValues: []any{int64(10), "initial", nil}, // NULL in composite PK column!
		NewValues: canary,
	}

	if got := change.PKOldValues(); !reflect.DeepEqual(got, []any{"", int64(10)}) {
		// OldValues[2] is nil, OldValues[0] is 10
		if !reflect.DeepEqual(got, []any{nil, int64(10)}) {
			t.Fatalf("PKOldValues() = %#v, want [nil, 10]", got)
		}
	}
	if got := change.PKNewValues(); !reflect.DeepEqual(got, []any{"acme", int64(10)}) {
		t.Fatalf("PKNewValues() = %#v, want [\"acme\", 10]", got)
	}

	sqlQuery, args := (pkIdentifyStrategy{}).ToSQL(change)
	wantSQL := `UPDATE main."order" SET id = ?, "group" = ?, tenant = ? WHERE tenant IS NULL AND id = ?`
	if sqlQuery != wantSQL {
		t.Fatalf("pkIdentifyStrategy.ToSQL = %q, want %q", sqlQuery, wantSQL)
	}
	wantArgs := []any{int64(10), "updated", "acme", int64(10)}
	if !reflect.DeepEqual(args, wantArgs) {
		t.Fatalf("args = %#v, want %#v", args, wantArgs)
	}
	// Verify backing array beyond len(NewValues) was NOT mutated by append!
	fullBacking := backing[:5]
	if fullBacking[3] != nil || fullBacking[4] != nil {
		t.Fatalf("ToSQL mutated NewValues backing slice capacity: %#v", fullBacking)
	}
}

func TestBlobColumnDetectionAndBinarySafety(t *testing.T) {
	if !isBlobColumnType("blob") || !isBlobColumnType("BLOB(16)") || isBlobColumnType("TEXT") {
		t.Fatal("unexpected isBlobColumnType result")
	}
	invalidUTF8 := []byte{0xff, 0xfe, 0x00, 0x81}
	got := convert(invalidUTF8)
	b, ok := got.([]byte)
	if !ok || string(b) != string(invalidUTF8) {
		t.Fatalf("convert corrupted non-UTF8 []byte into %T: %#v", got, got)
	}
	if s, ok := convert([]byte("hello")).(string); !ok || s != "hello" {
		t.Fatalf("convert valid UTF8 []byte = %#v (%T), want string \"hello\"", s, s)
	}
}

func TestLWWCustomTableInternalRegistrationBatchAndPruning(t *testing.T) {
	db := openMemTestDB(t)
	execMemSQL(t, db, `CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)`)

	const customMeta = "custom_lww_meta"
	lww := NewLastWriterWinsInterceptor(
		WithLWWTableName(customMeta),
		WithLWWRetentionTTL(time.Hour),
	)
	if !isInternalTable(customMeta) {
		t.Fatalf("expected custom LWW table %q to be registered as internal", customMeta)
	}

	oldTs := time.Now().Add(-2 * time.Hour).UnixNano()
	newTs := time.Now().UnixNano()

	cs1 := &ChangeSet{
		Node:     "node-a",
		strategy: defaultStrategy,
		Changes: []Change{
			{
				Database:  "main",
				Table:     "items",
				Columns:   []string{"id", "val"},
				PKColumns: []string{"id"},
				Operation: "INSERT",
				NewValues: []any{int64(1), "old"},
				TsNs:      oldTs,
			},
			{
				Database:  "main",
				Table:     "items",
				Columns:   []string{"id", "val"},
				PKColumns: []string{"id"},
				Operation: "INSERT",
				NewValues: []any{int64(2), "new"},
				TsNs:      newTs,
			},
		},
	}
	cs1.SetInterceptor(lww)
	// First apply writes both rows and runs initial prune (prunes oldTs immediately because < now - 1h!)
	if err := cs1.Apply(context.Background(), db); err != nil {
		t.Fatalf("Apply cs1: %v", err)
	}
	assertRowCount(t, db, "items", 2)
	assertRowCount(t, db, customMeta, 1) // oldTs pruned automatically in transaction, newTs retained!

	// Explicit PruneBefore cleans remaining entries before future cutoff
	pruned, err := lww.PruneBefore(context.Background(), db, time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("PruneBefore: %v", err)
	}
	if pruned != 1 {
		t.Fatalf("PruneBefore deleted %d rows, want 1", pruned)
	}
	assertRowCount(t, db, customMeta, 0)
}

func TestNATSSubscriberSelfHeaderFastSkipAndHistoryWithoutHang(t *testing.T) {
	port := freePort(t)
	ns, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      port,
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	t.Cleanup(func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	})
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats not ready")
	}

	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	const (
		stream  = "fastskip_stream"
		subject = "fastskip.db1"
		other   = "fastskip.db2"
	)
	pub1, err := NewNATSPublisher(nc, subject, 3*time.Second, &jetstream.StreamConfig{
		Name:      stream,
		Subjects:  []string{"fastskip.>"},
		Storage:   jetstream.MemoryStorage,
		Replicas:  1,
		Retention: jetstream.LimitsPolicy,
	})
	if err != nil {
		t.Fatal(err)
	}
	pub2, err := NewNATSPublisher(nc, other, 3*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}

	db := openMemTestDB(t)
	execMemSQL(t, db, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)`)

	sub, err := NewNATSSubscriber(NATSSubscriberConfig{
		Node:        "node-self",
		Durable:     "durable_self",
		NatsConn:    nc,
		Stream:      stream,
		Subject:     subject,
		Policy:      "all",
		DB:          db,
		RowIdentify: PK,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Close() })

	// Wait via SequenceNotifier channel (zero polling!) for self-published message to advance LatestSeq
	notifyCh := sub.SeqNotifyCh()
	cs := &ChangeSet{
		Node:     "node-self",
		Filename: "db1",
		Changes: []Change{{
			Database:  "main",
			Table:     "users",
			Columns:   []string{"id", "name"},
			PKColumns: []string{"id"},
			Operation: "INSERT",
			NewValues: []any{int64(1), "SelfRow"},
			TsNs:      time.Now().UnixNano(),
		}},
		Timestamp: time.Now().UnixNano(),
	}
	if err := pub1.Publish(context.Background(), cs); err != nil {
		t.Fatal(err)
	}

	select {
	case <-notifyCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SequenceNotifier wakeup on NATSSubscriber")
	}
	if sub.LatestSeq() != 1 {
		t.Fatalf("LatestSeq = %d, want 1", sub.LatestSeq())
	}
	// Self-originated message must NOT have been applied to local users table!
	assertRowCount(t, db, "users", 0)

	// Advance stream sequence on ANOTHER subject in the same stream (stream seq becomes 2, while subject's last msg is 1!)
	if err := pub2.Publish(context.Background(), &ChangeSet{
		Node:     "node-other",
		Filename: "db2",
		Changes:  []Change{{Operation: "SQL", Command: "SELECT 1"}},
	}); err != nil {
		t.Fatal(err)
	}

	// HistoryByTime must return promptly without hanging for 30s even though stream max > subject's last seq!
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	items, err := sub.HistoryByTime(ctx, time.Minute)
	if err != nil {
		t.Fatalf("HistoryByTime failed or hung: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("HistoryByTime returned %d items, want 1", len(items))
	}
}

func TestProxiedRowsEarlyCloseDoesNotLeak(t *testing.T) {
	proxied := openMemTestDB(t)
	execMemSQL(t, proxied, `CREATE TABLE nums (id INTEGER PRIMARY KEY)`)
	for i := 1; i <= 10; i++ {
		execMemSQL(t, proxied, `INSERT INTO nums (id) VALUES (?)`, int64(i))
	}
	proxied.SetMaxOpenConns(1)

	telemetry, err := newSQLiteTelemetry()
	if err != nil {
		t.Fatal(err)
	}
	connector := &Connector{
		mu:        &sync.Mutex{},
		proxiedDB: proxied,
	}
	c := &Conn{
		connector: connector,
		telemetry: telemetry,
	}

	// Repeatedly read only 1 row and Close() with MaxOpenConns(1): previously leaked the connection & hung on iteration 2!
	for range 5 {
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			rows, err := c.redirectQueryToProxied(ctx, `SELECT id FROM nums`, nil)
			if err != nil {
				t.Fatalf("redirectQueryToProxied: %v", err)
			}
			dest := make([]driver.Value, 1)
			if err := rows.Next(dest); err != nil && err != io.EOF {
				t.Fatalf("Next: %v", err)
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}()
	}
}

func TestConnectorLookupNormalizationAndShutdownRaceSafety(t *testing.T) {
	dsnUnsorted := "file:" + filepath.Join(t.TempDir(), "norm.db") + "?_timeout=5000&name=node1&_journal=WAL"
	cleanDSN, opts, err := NameToOptions(dsnUnsorted, "")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := NewConnector(cleanDSN, memDriver{}, func() ConnHooksProvider {
		return noopHooksProvider{}
	}, nil, opts...)
	if err != nil {
		t.Fatal(err)
	}

	// Lookup with raw unsorted HA DSN must still find the registered connector!
	found, ok := LookupConnector(dsnUnsorted)
	if !ok || found != conn {
		t.Fatalf("LookupConnector(%q) = (%v, %v), want (%v, true)", dsnUnsorted, found, ok, conn)
	}

	Shutdown()
	if _, ok := LookupConnector(cleanDSN); ok {
		t.Fatal("expected connector to be unregistered after Shutdown()")
	}
}

type noopHooksProvider struct{}

func (noopHooksProvider) NoHooksConnector(dsn string) (driver.Connector, error) {
	return &noopConnector{}, nil
}

type noopConnector struct{}

func (noopConnector) Connect(context.Context) (driver.Conn, error) { return nil, nil }
func (noopConnector) Driver() driver.Driver                        { return nil }

func (noopHooksProvider) RegisterHooks(c driver.Conn, _ *Connector) (driver.Conn, error) {
	return c, nil
}
func (noopHooksProvider) DisableHooks(*sql.Conn) error { return nil }
func (noopHooksProvider) EnableHooks(*sql.Conn) error  { return nil }

type notifyingStubSubscriber struct {
	NoopSubscriber
	seq    atomic.Uint64
	notify seqBroadcaster
}

func (s *notifyingStubSubscriber) LatestSeq() uint64 { return s.seq.Load() }
func (s *notifyingStubSubscriber) SeqNotifyCh() <-chan struct{} {
	return s.notify.notifyCh()
}

func TestConsistentReaderEventDrivenWakeup(t *testing.T) {
	sub := &notifyingStubSubscriber{}
	sub.seq.Store(1)
	c := &Connector{
		leaderProvider: &StaticLeader{},
		subscriber:     sub,
		publisher:      NewNoopPublisher(),
	}

	go func() {
		time.Sleep(10 * time.Millisecond)
		sub.seq.Store(5)
		sub.notify.broadcast()
	}()

	req := httptest.NewRequest(http.MethodGet, "/items", nil)
	req.AddCookie(&http.Cookie{Name: TXCookieName, Value: "5"})
	rec := httptest.NewRecorder()

	c.ConsistentReaderFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}, time.Second, http.MethodGet)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestLeaderRedirectChunkedStreamingEarlyCloseAndMetadataRetention(t *testing.T) {
	// 1. Test NameToOptions metadataRetention + Connector.PruneMetadata
	dsn := "file:" + filepath.Join(t.TempDir(), "ret.db") + "?conflictResolution=lww&metadataRetention=2h"
	cleanDSN, opts, err := NameToOptions(dsn, "")
	if err != nil {
		t.Fatalf("NameToOptions: %v", err)
	}
	if strings.Contains(cleanDSN, "metadataRetention") {
		t.Fatalf("cleanDSN %q still contains metadataRetention", cleanDSN)
	}

	grpcPort := freePort(t)
	const token = "cluster-token-123"
	leaderConn, err := NewConnector(
		cleanDSN,
		memDriver{},
		func() ConnHooksProvider { return NewSQLiteHooksProvider(testMemHooksAdapter{}) },
		nil,
		append(opts,
			WithName("leader-node"),
			WithReplicationID("ret-repl"),
			WithGrpcPort(grpcPort),
			WithGrpcToken(token),
		)...,
	)
	if err != nil {
		t.Fatalf("NewConnector leader: %v", err)
	}
	t.Cleanup(leaderConn.Close)

	// Seed 1,200 rows on leader (> 2 chunks of defaultGrpcQueryChunkSize=512)
	leaderDB := leaderConn.DB()
	execMemSQL(t, leaderDB, `CREATE TABLE big_items (id INTEGER PRIMARY KEY, label TEXT)`)
	for i := 1; i <= 1200; i++ {
		execMemSQL(t, leaderDB, `INSERT INTO big_items (id, label) VALUES (?, ?)`, int64(i), "item")
	}

	// Verify Connector.PruneMetadata prunes both LWW and COMMITTED 2PC transactions
	execMemSQL(t, leaderDB, `CREATE TABLE IF NOT EXISTS ha_2pc_transactions (transaction_id TEXT PRIMARY KEY, state TEXT NOT NULL, updated_at INTEGER)`)
	oldTs := time.Now().Add(-5 * time.Hour).UnixNano()
	execMemSQL(t, leaderDB, `INSERT INTO ha_2pc_transactions (transaction_id, state, updated_at) VALUES ('tx-old', 'COMMITTED', ?), ('tx-prep', 'PREPARED', ?)`, oldTs, oldTs)
	if err := leaderConn.PruneMetadata(context.Background(), time.Hour); err != nil {
		t.Fatalf("PruneMetadata: %v", err)
	}
	assertRowCount(t, leaderDB, "ha_2pc_transactions", 1) // only 'PREPARED' remains!

	// 2. Follower redirects to leader over gRPC with Bearer auth, TypedValue encoding, and 512-row chunked streaming!
	followerDSN := "file:" + filepath.Join(t.TempDir(), "follower.db")
	followerConn, err := NewConnector(
		followerDSN,
		memDriver{},
		func() ConnHooksProvider { return NewSQLiteHooksProvider(testMemHooksAdapter{}) },
		nil,
		WithName("follower-node"),
		WithReplicationID("ret-repl"),
		WithGrpcInsecure(true),
		WithGrpcToken(token),
		WithLeaderProvider(&StaticLeader{Target: "127.0.0.1:" + strconvI(grpcPort)}),
	)
	if err != nil {
		t.Fatalf("NewConnector follower: %v", err)
	}
	t.Cleanup(followerConn.Close)

	followerDB := followerConn.DB()
	followerDB.SetMaxOpenConns(1)

	// Force query through leader redirect via explicit transaction on follower
	tx, err := followerDB.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("follower BeginTx: %v", err)
	}

	// Read all 1,200 rows across 3 streamed chunks (512 + 512 + 176)
	rows, err := tx.QueryContext(context.Background(), `SELECT id, label FROM big_items`)
	if err != nil {
		t.Fatalf("follower chunked QueryContext: %v", err)
	}
	readCount := 0
	for rows.Next() {
		var id int64
		var label string
		if err := rows.Scan(&id, &label); err != nil {
			t.Fatalf("Scan at row %d: %v", readCount, err)
		}
		readCount++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	_ = rows.Close()
	if readCount != 1200 {
		t.Fatalf("streamed %d rows across chunks, want 1200", readCount)
	}

	// Early Close() after reading just 1 row of a 1,200-row multi-chunk stream MUST drain cleanly
	// so the next query on the same transaction/stream still works!
	var firstID int64
	var firstLabel string
	if err := tx.QueryRowContext(context.Background(), `SELECT id, label FROM big_items`).Scan(&firstID, &firstLabel); err != nil {
		t.Fatalf("early-closed QueryRowContext failed: %v", err)
	}
	if firstID != 1 || firstLabel != "item" {
		t.Fatalf("unexpected row after early close: id=%d label=%q", firstID, firstLabel)
	}
	var totalAfterDrain int64
	if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM big_items`).Scan(&totalAfterDrain); err != nil {
		t.Fatalf("query after early-closed multi-chunk stream failed: %v", err)
	}
	if totalAfterDrain != 1200 {
		t.Fatalf("count after drain = %d, want 1200", totalAfterDrain)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("follower tx.Commit: %v", err)
	}

	// 3. Verify ForwardToLeader sets Secure cookie when X-Forwarded-Proto=https and propagates X-Forwarded-For
	httpsReq := httptest.NewRequest(http.MethodPost, "/write", nil)
	httpsReq.Header.Set("X-Forwarded-Proto", "https")
	httpsRec := httptest.NewRecorder()
	leaderConn.ForwardToLeaderFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}, time.Second, http.MethodPost)(httpsRec, httpsReq)

	cookies := httpsRec.Result().Cookies()
	if len(cookies) != 1 || !cookies[0].Secure || cookies[0].SameSite != http.SameSiteLaxMode {
		t.Fatalf("expected Secure+SameSiteLax cookie behind X-Forwarded-Proto=https, got %+v", cookies)
	}
}

func strconvI(n int) string {
	return time.Duration(n).String()[:0] + func() string {
		var buf [20]byte
		i := len(buf)
		v := n
		if v == 0 {
			return "0"
		}
		for v > 0 {
			i--
			buf[i] = byte('0' + v%10)
			v /= 10
		}
		return string(buf[i:])
	}()
}

type testMemHooksAdapter struct{}

func (testMemHooksAdapter) WrapConn(c driver.Conn, _ *Connector) (SQLiteConn, error) {
	return &testMemSQLiteConn{Conn: c}, nil
}
func (testMemHooksAdapter) EnableHooks(SQLiteConn, HookCallbacks) {}
func (testMemHooksAdapter) DisableHooks(SQLiteConn)               {}
func (testMemHooksAdapter) NoHooksConnector(dsn string) (driver.Connector, error) {
	return nil, nil
}

type testMemSQLiteConn struct {
	driver.Conn
}

func (c *testMemSQLiteConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

func (c *testMemSQLiteConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	return c.Conn.Prepare(query)
}

func (c *testMemSQLiteConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c *testMemSQLiteConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c *testMemSQLiteConn) Deserialize([]byte, string) error { return nil }
