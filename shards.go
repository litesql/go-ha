package ha

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	sqlparser "github.com/rqlite/sql"
)

type driverConnFunc func(*sql.Conn) (driver.QueryerContext, error)

func CrossShardQuery(ctx context.Context, stmt *Statement, args []driver.NamedValue, queryRouter *regexp.Regexp, driverConn driverConnFunc) (driver.Rows, error) {
	slog.Debug("Executing cross-shard query", "query", stmt.Source(), "queryRouter", queryRouter.String())
	dbs := make([]*sql.DB, 0)
	selectedDSNs := make([]string, 0)
	for _, dsn := range ListDSN() {
		if !queryRouter.MatchString(dsn) {
			continue
		}
		connector, _ := LookupConnector(dsn)
		if connector == nil || connector.DB() == nil {
			continue
		}
		selectedDSNs = append(selectedDSNs, dsn)
		dbs = append(dbs, connector.DB())
	}

	if len(dbs) == 0 {
		return nil, fmt.Errorf("no databases available to execute query based on queryRouter=%s", queryRouter.String())
	}

	slog.Debug("Executing cross-shard query", "query", stmt.Source(), "queryRouter", queryRouter.String(), "selectedDSNs", selectedDSNs)
	rewrittenQuery, aggregateFunctions, newTempDerivedColumns, err := stmt.RewriteQueryToAggregate()
	if err != nil {
		return nil, fmt.Errorf("failed to rewrite query: %w", err)
	}

	if (!stmt.HasDistinct() && len(stmt.OrderBy()) == 0 && len(aggregateFunctions) == 0) || len(dbs) < 2 {
		chErr := make(chan error, len(dbs))
		chRows := make(chan driver.Rows, len(dbs))
		var errs error
		go func() {
			var wg sync.WaitGroup
			for _, db := range dbs {
				wg.Go(func() {
					rows, err := queryDB(ctx, db, rewrittenQuery, args, driverConn)
					if err != nil {
						chErr <- err
						return
					}
					chRows <- rows
				})
			}
			wg.Wait()
			close(chErr)
			close(chRows)
		}()

		var wg sync.WaitGroup
		wg.Go(func() {
			for err := range chErr {
				if !errors.Is(err, sql.ErrNoRows) {
					errs = errors.Join(errs, err)
				}
			}
		})

		chValues := make(chan []driver.Value)
		done := make(chan struct{})
		result := newStreamResults(chValues, done)
		var (
			nextErrsMu sync.Mutex
			nextErrs   error
		)
		chFirstResponse := make(chan struct{})
		var firstOnce sync.Once
		signalFirst := func() {
			firstOnce.Do(func() {
				close(chFirstResponse)
			})
		}

		go func() {
			defer close(chValues)
			defer signalFirst()
			for rows := range chRows {
				select {
				case <-done:
					_ = rows.Close()
					continue
				default:
				}
				cols := rows.Columns()
				result.ensureColumns(cols)
				size := len(cols)
				aborted := false
				for {
					values := make([]driver.Value, size)
					err := rows.Next(values)
					if err != nil {
						if !errors.Is(err, io.EOF) {
							nextErrsMu.Lock()
							nextErrs = errors.Join(nextErrs, err)
							nextErrsMu.Unlock()
						}
						break
					}
					signalFirst()
					select {
					case chValues <- values:
					case <-done:
						aborted = true
					case <-ctx.Done():
						nextErrsMu.Lock()
						nextErrs = errors.Join(nextErrs, ctx.Err())
						nextErrsMu.Unlock()
						aborted = true
					}
					if aborted {
						break
					}
				}
				_ = rows.Close()
			}
		}()
		<-chFirstResponse
		if len(result.Columns()) == 0 {
			wg.Wait()
			nextErrsMu.Lock()
			combinedErr := errors.Join(errs, nextErrs)
			nextErrsMu.Unlock()
			if combinedErr != nil {
				_ = result.Close()
				return nil, combinedErr
			}
		}
		return result, nil
	}

	// Execute buffered cross-shard queries in parallel while merging in deterministic DSN order.
	shardRows := make([]driver.Rows, len(dbs))
	shardErrs := make([]error, len(dbs))
	var wg sync.WaitGroup
	for idx, db := range dbs {
		wg.Go(func() {
			rows, qErr := queryDB(ctx, db, rewrittenQuery, args, driverConn)
			if qErr != nil {
				if !errors.Is(qErr, sql.ErrNoRows) {
					shardErrs[idx] = qErr
				}
				return
			}
			shardRows[idx] = rows
		})
	}
	wg.Wait()

	var errs error
	for _, sErr := range shardErrs {
		if sErr != nil {
			errs = errors.Join(errs, sErr)
		}
	}

	result := newBufferedResults(stmt.HasDistinct(), newTempDerivedColumns)
	var nextErrs error
	var shardsCount int
	for _, rows := range shardRows {
		if rows == nil {
			continue
		}
		shardsCount++
		result.setColumns(rows.Columns())
		size := len(rows.Columns())
		for {
			row := make([]driver.Value, size)
			err := rows.Next(row)
			if err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				nextErrs = errors.Join(nextErrs, err)
				break
			}
			result.append(row)
		}
		_ = rows.Close()
	}
	errs = errors.Join(errs, nextErrs)
	if result.empty() && errs != nil {
		return nil, errs
	}

	if err := result.mergeAndSort(shardsCount, aggregateFunctions, stmt.OrderBy(), stmt.Limit()); err != nil {
		return nil, err
	}

	return result, nil
}

type connRows struct {
	driver.Rows
	conn      *sql.Conn
	closeOnce sync.Once
	closeErr  error
}

func (r *connRows) Close() error {
	r.closeOnce.Do(func() {
		r.closeErr = errors.Join(r.Rows.Close(), r.conn.Close())
	})
	return r.closeErr
}

func queryDB(ctx context.Context, db *sql.DB, query string, args []driver.NamedValue, driverConn driverConnFunc) (driver.Rows, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}

	sqlConn, err := driverConn(conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	rows, err := sqlConn.QueryContext(ctx, query, args)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &connRows{Rows: rows, conn: conn}, nil
}

func newStreamResults(results chan []driver.Value, done chan struct{}) *streamResults {
	return &streamResults{
		results: results,
		done:    done,
	}
}

type streamResults struct {
	mu        sync.RWMutex
	columns   []string
	results   chan []driver.Value
	done      chan struct{}
	closeOnce sync.Once
}

func (r *streamResults) ensureColumns(columns []string) {
	if len(columns) == 0 {
		return
	}
	r.mu.Lock()
	if len(r.columns) == 0 {
		r.columns = slices.Clone(columns)
	}
	r.mu.Unlock()
}

func (r *streamResults) Columns() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.columns
}

func (r *streamResults) Close() error {
	r.closeOnce.Do(func() {
		if r.done != nil {
			close(r.done)
		}
	})
	return nil
}

func (r *streamResults) Next(dest []driver.Value) error {
	src, ok := <-r.results
	if !ok {
		return io.EOF
	}
	copy(dest, src)
	return nil
}

type bufferedResults struct {
	distinct    bool
	seen        map[string]struct{}
	columns     []string
	values      [][]driver.Value
	index       int
	tempColumns map[int]int
}

func newBufferedResults(distinct bool, tempColumns map[int]int) *bufferedResults {
	var seen map[string]struct{}
	if distinct {
		seen = make(map[string]struct{})
	}
	return &bufferedResults{
		distinct:    distinct,
		seen:        seen,
		tempColumns: tempColumns,
	}
}

func (r *bufferedResults) setColumns(columns []string) {
	if len(r.columns) == 0 && len(columns) > 0 {
		r.columns = slices.Clone(columns)
	}
}

func (r *bufferedResults) Columns() []string {
	return r.columns
}

func (r *bufferedResults) Close() error {
	r.values = nil
	r.seen = nil
	return nil
}

func (r *bufferedResults) Next(dest []driver.Value) error {
	if r.values == nil || r.index >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.index])
	r.index++
	return nil
}

func (r *bufferedResults) append(row []driver.Value) {
	if !r.distinct {
		r.values = append(r.values, row)
		return
	}
	key := distinctRowKey(row)
	if _, exists := r.seen[key]; !exists {
		r.seen[key] = struct{}{}
		r.values = append(r.values, row)
	}
}

func distinctRowKey(row []driver.Value) string {
	var b strings.Builder
	for i, val := range row {
		if i > 0 {
			b.WriteByte('|')
		}
		b.WriteString(canonicalScalar(val))
	}
	return b.String()
}

func (r *bufferedResults) empty() bool {
	return len(r.values) == 0
}

func (r *bufferedResults) mergeAndSort(shards int, funcs map[int]*sqlparser.Call, orderBy []string, limit int) error {
	if len(r.tempColumns) > 0 && len(r.columns) >= 2*len(r.tempColumns) {
		r.columns = r.columns[0 : len(r.columns)-2*len(r.tempColumns)]
	}

	if shards < 2 && len(r.tempColumns) == 0 {
		return nil
	}

	if len(funcs) > 0 && len(r.values) > 0 {
		r.values = r.merge(funcs)
	}

	if len(orderBy) > 0 && len(r.values) > 1 {
		if err := r.validOrderByClause(orderBy); err != nil {
			return err
		}

		slices.SortFunc(r.values, r.sortFunc(orderBy))
	}

	if limit >= 0 && len(r.values) > limit {
		r.values = r.values[0:limit]
	}

	return nil
}

func (r *bufferedResults) merge(funcs map[int]*sqlparser.Call) [][]driver.Value {
	if len(funcs) == 0 || len(r.values) == 0 {
		return r.values
	}

	groupByColumns := make([]int, 0, len(r.columns))
	for i := range len(r.columns) {
		if _, isAgg := funcs[i]; isAgg {
			continue
		}
		groupByColumns = append(groupByColumns, i)
	}

	type groupEntry struct {
		row        []driver.Value
		strategies map[int]aggregateStrategy
	}
	groupOrder := make([]string, 0)
	groupByValues := make(map[string]*groupEntry)

	for _, newRow := range r.values {
		key := rowKey(newRow, groupByColumns)
		if entry, ok := groupByValues[key]; ok {
			for i, strategy := range entry.strategies {
				entry.row[i] = strategy.apply(entry.row[i], newRow[i])
			}
		} else {
			strategies := make(map[int]aggregateStrategy, len(funcs))
			cloned := slices.Clone(newRow)
			for i, typ := range funcs {
				s := agregateStrategyFactory(typ)
				strategies[i] = s
				// Seed stateful strategies (such as DISTINCT string_agg) on first row
				if seedable, ok := s.(*distinctStringAggStrategy); ok {
					cloned[i] = seedable.seed(cloned[i])
				}
			}
			groupOrder = append(groupOrder, key)
			groupByValues[key] = &groupEntry{
				row:        cloned,
				strategies: strategies,
			}
		}
	}

	if len(r.tempColumns) > 0 {
		// Calculate AVG values across shards using total SUM / total COUNT
		for _, key := range groupOrder {
			row := groupByValues[key].row
			for i, countCol := range r.tempColumns {
				count, _ := asFloat64(row[countCol])
				sum, hasSum := asFloat64(row[countCol+1])
				if count == 0 || !hasSum {
					if count == 0 && row[countCol+1] == nil {
						row[i] = nil
					} else {
						row[i] = float64(0)
					}
				} else {
					row[i] = sum / count
				}
			}
		}
	}

	values := make([][]driver.Value, len(groupOrder))
	for idx, key := range groupOrder {
		row := groupByValues[key].row
		if l := len(r.tempColumns); l > 0 {
			values[idx] = row[0 : len(row)-2*l]
		} else {
			values[idx] = row
		}
	}

	return values
}

type aggregateStrategy interface {
	apply(agg driver.Value, new driver.Value) driver.Value
}

type sumStrategy struct {
	forceFloat bool
}

func (s *sumStrategy) apply(agg driver.Value, new driver.Value) driver.Value {
	if agg == nil {
		if s.forceFloat && new != nil {
			if f, ok := asFloat64(new); ok {
				return f
			}
		}
		return new
	}
	if new == nil {
		if s.forceFloat {
			if f, ok := asFloat64(agg); ok {
				return f
			}
		}
		return agg
	}
	if !s.forceFloat {
		if aInt, okA := agg.(int64); okA {
			if bInt, okB := new.(int64); okB {
				return aInt + bInt
			}
		}
	}
	aFloat, okA := asFloat64(agg)
	bFloat, okB := asFloat64(new)
	if okA && okB {
		return aFloat + bFloat
	}
	panic("invalid COUNT/SUM/TOTAL aggregation type:" + fmt.Sprintf("%T/%T", agg, new))
}

type minStrategy struct{}

func (s *minStrategy) apply(agg driver.Value, new driver.Value) driver.Value {
	if agg == nil {
		return new
	}
	if new == nil {
		return agg
	}
	if compareShardValues(new, agg) < 0 {
		return new
	}
	return agg
}

type maxStrategy struct{}

func (s *maxStrategy) apply(agg driver.Value, new driver.Value) driver.Value {
	if agg == nil {
		return new
	}
	if new == nil {
		return agg
	}
	if compareShardValues(new, agg) > 0 {
		return new
	}
	return agg
}

type avgStrategy struct{}

func (s *avgStrategy) apply(agg driver.Value, new driver.Value) driver.Value {
	return nil // will be calculated at the end
}

type stringAggStrategy struct {
	sep string
}

func (s *stringAggStrategy) apply(agg driver.Value, new driver.Value) driver.Value {
	if agg == nil {
		return new
	}
	if new == nil {
		return agg
	}
	switch total := agg.(type) {
	case string:
		newValue := scalarToString(new)
		return total + s.sep + newValue
	case []byte:
		newValue := scalarToString(new)
		return string(total) + s.sep + newValue
	default:
		panic("invalid STRING_AGG/GROUP_CONCAT aggregation type:" + fmt.Sprintf("%T", agg))
	}
}

type distinctStringAggStrategy struct {
	sep  string
	seen map[string]struct{}
}

func (s *distinctStringAggStrategy) seed(initial driver.Value) driver.Value {
	if s.seen == nil {
		s.seen = make(map[string]struct{})
	}
	if initial == nil {
		return nil
	}
	parts := strings.Split(scalarToString(initial), s.sep)
	deduped := make([]string, 0, len(parts))
	for _, p := range parts {
		if _, ok := s.seen[p]; ok {
			continue
		}
		s.seen[p] = struct{}{}
		deduped = append(deduped, p)
	}
	return strings.Join(deduped, s.sep)
}

func (s *distinctStringAggStrategy) apply(agg driver.Value, new driver.Value) driver.Value {
	if agg == nil {
		return s.seed(new)
	}
	if s.seen == nil {
		_ = s.seed(agg)
	}
	if new == nil {
		return agg
	}
	result := scalarToString(agg)
	for _, part := range strings.Split(scalarToString(new), s.sep) {
		if _, exists := s.seen[part]; exists {
			continue
		}
		s.seen[part] = struct{}{}
		result += s.sep + part
	}
	return result
}

func extractSeparatorArg(expr sqlparser.Expr) string {
	switch lit := expr.(type) {
	case *sqlparser.StringLit:
		return lit.Value
	default:
		raw := expr.String()
		if len(raw) >= 2 && raw[0] == '\'' && raw[len(raw)-1] == '\'' {
			return strings.ReplaceAll(raw[1:len(raw)-1], "''", "'")
		}
		return raw
	}
}

func agregateStrategyFactory(call *sqlparser.Call) aggregateStrategy {
	switch strings.ToUpper(call.Name.Name) {
	case "COUNT", "SUM":
		return &sumStrategy{}
	case "TOTAL":
		return &sumStrategy{forceFloat: true}
	case "MIN":
		return &minStrategy{}
	case "MAX":
		return &maxStrategy{}
	case "AVG":
		return &avgStrategy{}
	case "STRING_AGG", "GROUP_CONCAT":
		sep := ","
		if len(call.Args) > 1 {
			sep = extractSeparatorArg(call.Args[1])
		}
		if call.Distinct.IsValid() {
			return &distinctStringAggStrategy{
				sep:  sep,
				seen: make(map[string]struct{}),
			}
		}
		return &stringAggStrategy{
			sep: sep,
		}
	}
	panic("usupported aggregate function: " + call.Name.Name)
}

func rowKey(row []driver.Value, keyColumns []int) string {
	var b strings.Builder
	for i, rowIndex := range keyColumns {
		if i > 0 {
			b.WriteString("-_-")
		}
		b.WriteString(canonicalScalar(row[rowIndex]))
	}
	return b.String()
}

func (r *bufferedResults) sliceIndexByNameOrOrder(column string) int {
	for i, col := range r.columns {
		if strings.EqualFold(column, col) {
			return i
		}
	}

	if i, err := strconv.Atoi(column); err == nil {
		return i - 1
	}
	return -1
}

func (r *bufferedResults) validOrderByClause(orderBy []string) error {
	for _, column := range orderBy {
		var exists bool
		column := strings.TrimSuffix(column, " DESC")
		for _, col := range r.columns {
			if strings.EqualFold(column, col) {
				exists = true
				break
			}
		}
		if !exists {
			if i, err := strconv.Atoi(column); err == nil && i >= 1 && len(r.columns) >= i {
				exists = true
			}
		}
		if !exists {
			return fmt.Errorf("invalid orderBy clause: %s", column)
		}
	}
	return nil
}

type orderClause struct {
	order int
	desc  bool
}

func compareShardValues(aValue, bValue driver.Value) int {
	if aValue == nil && bValue == nil {
		return 0
	}
	if aValue == nil {
		return -1
	}
	if bValue == nil {
		return 1
	}
	switch x := aValue.(type) {
	case int64:
		if y, ok := bValue.(int64); ok {
			return cmp.Compare(x, y)
		}
		if y, ok := asFloat64(bValue); ok {
			return cmp.Compare(float64(x), y)
		}
	case float64:
		if y, ok := asFloat64(bValue); ok {
			return cmp.Compare(x, y)
		}
	case string:
		if y, ok := bValue.(string); ok {
			return cmp.Compare(x, y)
		}
	case time.Time:
		if y, ok := bValue.(time.Time); ok {
			return x.Compare(y)
		}
	case []byte:
		if y, ok := bValue.([]byte); ok {
			return bytes.Compare(x, y)
		}
	}
	return compareVersionValues(aValue, bValue)
}

func (r *bufferedResults) sortFunc(orderBy []string) func(a []driver.Value, b []driver.Value) int {
	clauses := make([]orderClause, 0, len(orderBy))
	for _, ob := range orderBy {
		column, desc := strings.CutSuffix(ob, " DESC")
		clauses = append(clauses, orderClause{
			order: r.sliceIndexByNameOrOrder(column),
			desc:  desc,
		})
	}
	return func(a, b []driver.Value) int {
		for _, term := range clauses {
			if term.order < 0 || term.order >= len(a) || term.order >= len(b) {
				continue
			}
			result := compareShardValues(a[term.order], b[term.order])
			if result != 0 {
				if term.desc {
					return -result
				}
				return result
			}
		}
		return 0
	}
}
