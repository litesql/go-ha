package ha

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type shardFakeRow struct {
	dept   string
	salary int64
	tag    string
	blob   []byte
}

type shardFakeDB struct {
	rows       []shardFakeRow
	activeConn atomic.Int32
	violation  atomic.Bool
}

type shardFakeDriver struct {
	mu  sync.Mutex
	dbs map[string]*shardFakeDB
}

func (d *shardFakeDriver) Open(name string) (driver.Conn, error) {
	d.mu.Lock()
	store := d.dbs[name]
	d.mu.Unlock()
	if store == nil {
		return nil, fmt.Errorf("unknown shard %q", name)
	}
	return &shardFakeConn{store: store}, nil
}

type shardFakeConn struct {
	store  *shardFakeDB
	inUse  atomic.Bool
	closed atomic.Bool
}

func (c *shardFakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("use QueryContext")
}

func (c *shardFakeConn) Close() error {
	c.closed.Store(true)
	return nil
}

func (c *shardFakeConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not supported")
}

func (c *shardFakeConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if !c.inUse.CompareAndSwap(false, true) {
		c.store.violation.Store(true)
		return nil, errors.New("concurrent use of single driver.Conn")
	}
	c.store.activeConn.Add(1)
	upper := strings.ReplaceAll(strings.ToUpper(query), `"`, "")

	var cols []string
	var data [][]driver.Value

	switch {
	case strings.Contains(upper, "COUNT(") && strings.Contains(upper, "SUM(") && !strings.Contains(upper, "GROUP BY"):
		// Either SELECT COUNT(*), SUM(salary) or rewritten AVG(salary) -> AVG, COUNT, SUM
		var sum int64
		for _, r := range c.store.rows {
			sum += r.salary
		}
		cnt := int64(len(c.store.rows))
		if strings.Contains(upper, "AVG(") {
			var avg any
			if cnt > 0 {
				avg = float64(sum) / float64(cnt)
			}
			cols = []string{"AVG(salary)", "count", "sum"}
			data = [][]driver.Value{{avg, cnt, sum}}
		} else {
			cols = []string{"COUNT(*)", "SUM(salary)"}
			data = [][]driver.Value{{cnt, sum}}
		}

	case strings.Contains(upper, "GROUP_CONCAT(DISTINCT"):
		cols = []string{"dept", "tags"}
		byDept := make(map[string][]string)
		order := make([]string, 0)
		for _, r := range c.store.rows {
			if _, ok := byDept[r.dept]; !ok {
				order = append(order, r.dept)
			}
			if !slices.Contains(byDept[r.dept], r.tag) {
				byDept[r.dept] = append(byDept[r.dept], r.tag)
			}
		}
		for _, dept := range order {
			data = append(data, []driver.Value{dept, strings.Join(byDept[dept], "|")})
		}

	case strings.Contains(upper, "SELECT DISTINCT DEPT, BLOB"):
		cols = []string{"dept", "blob"}
		for _, r := range c.store.rows {
			data = append(data, []driver.Value{r.dept, slices.Clone(r.blob)})
		}

	default:
		cols = []string{"dept", "salary"}
		for _, r := range c.store.rows {
			data = append(data, []driver.Value{r.dept, r.salary})
		}
	}

	return &shardFakeRows{
		conn: c,
		cols: cols,
		rows: data,
	}, nil
}

type shardFakeRows struct {
	conn   *shardFakeConn
	cols   []string
	rows   [][]driver.Value
	pos    int
	closed atomic.Bool
}

func (r *shardFakeRows) Columns() []string { return r.cols }

func (r *shardFakeRows) Next(dest []driver.Value) error {
	if r.closed.Load() || r.conn.closed.Load() {
		r.conn.store.violation.Store(true)
		return errors.New("rows read after close")
	}
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.pos])
	r.pos++
	return nil
}

func (r *shardFakeRows) Close() error {
	if r.closed.CompareAndSwap(false, true) {
		r.conn.inUse.Store(false)
		r.conn.store.activeConn.Add(-1)
	}
	return nil
}

func setupTestShards(t *testing.T, prefix string, shardData [][]shardFakeRow) (*shardFakeDriver, []*shardFakeDB) {
	t.Helper()
	drv := &shardFakeDriver{dbs: make(map[string]*shardFakeDB)}
	stores := make([]*shardFakeDB, len(shardData))

	for i, rows := range shardData {
		dsn := fmt.Sprintf("%s-shard-%d", prefix, i)
		store := &shardFakeDB{rows: rows}
		drv.dbs[dsn] = store
		stores[i] = store

		db := sql.OpenDB(&noHooksConnector{driver: drv, dsn: dsn})
		db.SetMaxOpenConns(1) // Force reuse of the single connection if returned prematurely!
		c := &Connector{
			dsn:          dsn,
			connectorKey: dsn,
			driver:       drv,
			db:           db,
		}
		muConnectors.Lock()
		connectors[dsn] = c
		muConnectors.Unlock()

		t.Cleanup(func() {
			muConnectors.Lock()
			delete(connectors, dsn)
			muConnectors.Unlock()
			_ = db.Close()
		})
	}
	return drv, stores
}

type noHooksConnector struct {
	driver driver.Driver
	dsn    string
}

func (c *noHooksConnector) Driver() driver.Driver {
	return c.driver
}

func (c *noHooksConnector) Connect(ctx context.Context) (driver.Conn, error) {
	return c.driver.Open(c.dsn)
}

func rawShardQueryer(conn *sql.Conn) (driver.QueryerContext, error) {
	var q driver.QueryerContext
	err := conn.Raw(func(dc any) error {
		typed, ok := dc.(driver.QueryerContext)
		if !ok {
			return fmt.Errorf("unexpected conn %T", dc)
		}
		q = typed
		return nil
	})
	return q, err
}

func TestCrossShardAggregationsOrderByDistinctAndLifecycle(t *testing.T) {
	_, stores := setupTestShards(t, "aggtest", [][]shardFakeRow{
		{
			{dept: "eng", salary: 100, tag: "go", blob: []byte{0x01, 0x02}},
			{dept: "sales", salary: 300, tag: "go", blob: []byte{0x03}},
		},
		{
			{dept: "eng", salary: 200, tag: "sql", blob: []byte{0x01, 0x02}},
			{dept: "eng", salary: 300, tag: "go", blob: []byte{0x04}},
		},
	})
	router := regexp.MustCompile(`^aggtest-shard-`)

	t.Run("CountAndSumWithoutGroupByMergesIntoSingleRow", func(t *testing.T) {
		stmt, err := ParseStatement(context.Background(), "SELECT COUNT(*), SUM(salary) FROM employees")
		if err != nil {
			t.Fatal(err)
		}
		rows, err := CrossShardQuery(context.Background(), stmt, nil, router, rawShardQueryer)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()

		dest := make([]driver.Value, 2)
		if err := rows.Next(dest); err != nil {
			t.Fatalf("expected 1 aggregated row, got %v", err)
		}
		if dest[0] != int64(4) || dest[1] != int64(900) {
			t.Fatalf("got count=%v sum=%v, want 4 and 900", dest[0], dest[1])
		}
		if err := rows.Next(dest); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF after single merged aggregate row, got %v (%v)", err, dest)
		}
	})

	t.Run("UppercaseAVGRewritesAndComputesWeightedAverage", func(t *testing.T) {
		stmt, err := ParseStatement(context.Background(), "SELECT AVG(salary) FROM employees")
		if err != nil {
			t.Fatal(err)
		}
		rows, err := CrossShardQuery(context.Background(), stmt, nil, router, rawShardQueryer)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()

		dest := make([]driver.Value, 1)
		if err := rows.Next(dest); err != nil {
			t.Fatal(err)
		}
		if dest[0] != float64(225) {
			t.Fatalf("AVG(salary) = %v (%T), want 225.0", dest[0], dest[0])
		}
	})

	t.Run("OrderByPositionalColumnIndex2", func(t *testing.T) {
		stmt, err := ParseStatement(context.Background(), "SELECT dept, salary FROM employees ORDER BY 2 DESC LIMIT 2")
		if err != nil {
			t.Fatal(err)
		}
		rows, err := CrossShardQuery(context.Background(), stmt, nil, router, rawShardQueryer)
		if err != nil {
			t.Fatalf("CrossShardQuery ORDER BY 2 failed: %v", err)
		}
		defer rows.Close()

		var salaries []int64
		dest := make([]driver.Value, 2)
		for {
			err := rows.Next(dest)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			salaries = append(salaries, dest[1].(int64))
		}
		if !slices.Equal(salaries, []int64{300, 300}) {
			t.Fatalf("salaries = %v, want [300 300]", salaries)
		}
	})

	t.Run("DistinctWithByteSliceDoesNotPanic", func(t *testing.T) {
		stmt, err := ParseStatement(context.Background(), "SELECT DISTINCT dept, blob FROM employees")
		if err != nil {
			t.Fatal(err)
		}
		rows, err := CrossShardQuery(context.Background(), stmt, nil, router, rawShardQueryer)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()

		count := 0
		dest := make([]driver.Value, 2)
		for {
			err := rows.Next(dest)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(dest[1].([]byte), dest[1].([]byte)) {
				t.Fatal("invalid blob")
			}
			count++
		}
		// (eng, 0x0102) appears on both shards -> deduplicated to 3 distinct rows total
		if count != 3 {
			t.Fatalf("distinct count = %d, want 3", count)
		}
	})

	t.Run("GroupConcatDistinctPerGroupIsolationAndUnquotedSeparator", func(t *testing.T) {
		stmt, err := ParseStatement(context.Background(), "SELECT dept, GROUP_CONCAT(DISTINCT tag, '|') FROM employees GROUP BY dept ORDER BY dept")
		if err != nil {
			t.Fatal(err)
		}
		rows, err := CrossShardQuery(context.Background(), stmt, nil, router, rawShardQueryer)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()

		got := make(map[string]string)
		dest := make([]driver.Value, 2)
		for {
			err := rows.Next(dest)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			got[dest[0].(string)] = dest[1].(string)
		}
		if got["eng"] != "go|sql" {
			t.Fatalf("eng tags = %q, want %q", got["eng"], "go|sql")
		}
		// "go" seen in "eng" group MUST NOT suppress "go" in "sales" group!
		if got["sales"] != "go" {
			t.Fatalf("sales tags = %q, want %q", got["sales"], "go")
		}
	})

	t.Run("StreamingEarlyCloseReleasesShardConnectionsWithoutViolation", func(t *testing.T) {
		stmt, err := ParseStatement(context.Background(), "SELECT dept, salary FROM employees")
		if err != nil {
			t.Fatal(err)
		}
		for range 10 {
			rows, err := CrossShardQuery(context.Background(), stmt, nil, router, rawShardQueryer)
			if err != nil {
				t.Fatal(err)
			}
			dest := make([]driver.Value, 2)
			if err := rows.Next(dest); err != nil {
				t.Fatal(err)
			}
			// Early close after reading just 1 row (like sql.DB.QueryRow)
			if err := rows.Close(); err != nil {
				t.Fatal(err)
			}
		}
		for i, st := range stores {
			if st.violation.Load() {
				t.Fatalf("shard %d detected concurrent or post-close connection misuse", i)
			}
		}
	})

	t.Run("EmptyResultAcrossAllShardsReturnsEmptyRowsInsteadOfErrNoRows", func(t *testing.T) {
		setupTestShards(t, "emptyshard", [][]shardFakeRow{{}, {}})
		emptyRouter := regexp.MustCompile(`^emptyshard-shard-`)
		stmt, err := ParseStatement(context.Background(), "SELECT dept, salary FROM employees")
		if err != nil {
			t.Fatal(err)
		}
		rows, err := CrossShardQuery(context.Background(), stmt, nil, emptyRouter, rawShardQueryer)
		if err != nil {
			t.Fatalf("expected nil error for empty cross-shard SELECT, got %v", err)
		}
		defer rows.Close()
		if !slices.Equal(rows.Columns(), []string{"dept", "salary"}) {
			t.Fatalf("columns = %v, want [dept salary]", rows.Columns())
		}
		dest := make([]driver.Value, 2)
		if err := rows.Next(dest); !errors.Is(err, io.EOF) {
			t.Fatalf("expected io.EOF on empty rows, got %v", err)
		}
	})
}
