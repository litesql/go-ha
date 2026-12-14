package grpc

import (
	"bytes"
	"database/sql"
	"strconv"
	"strings"
	"unicode"

	lru "github.com/hashicorp/golang-lru/v2"
	rqlitesql "github.com/rqlite/sql"
)

const (
	maxTxReplayStatements = 64
	maxTxReplayBytes      = 1 << 20 // 1 MiB
)

type sqlClassification struct {
	parsed           bool
	singleStmt       bool
	modifies         bool
	hasReturning     bool
	readsData        bool
	hasSpecialOrDDL  bool
	nonDeterministic bool
	isInsert         bool
	insertStmt       *rqlitesql.InsertStatement
}

func (c sqlClassification) isWriteOnlyReplayCandidate() bool {
	return c.parsed &&
		c.singleStmt &&
		c.modifies &&
		!c.readsData &&
		!c.hasReturning &&
		!c.hasSpecialOrDDL &&
		!c.nonDeterministic
}

var sqlClassifyCache, _ = lru.New[string, sqlClassification](1024)

func classifySQL(sqlQuery string) sqlClassification {
	if cached, ok := sqlClassifyCache.Get(sqlQuery); ok {
		return cached
	}
	cls := parseAndClassifySQL(sqlQuery)
	sqlClassifyCache.Add(sqlQuery, cls)
	return cls
}

type sqlClassifyVisitor struct {
	cls *sqlClassification
}

func (v sqlClassifyVisitor) Visit(n rqlitesql.Node) (rqlitesql.Visitor, rqlitesql.Node, error) {
	switch node := n.(type) {
	case *rqlitesql.SelectStatement:
		v.cls.readsData = true
	case *rqlitesql.PragmaStatement, *rqlitesql.ExplainStatement:
		v.cls.readsData = true
	case *rqlitesql.InsertStatement:
		v.cls.modifies = true
		if node.ReturningClause != nil {
			v.cls.hasReturning = true
			v.cls.readsData = true
		}
	case *rqlitesql.UpdateStatement:
		v.cls.modifies = true
		if node.ReturningClause != nil {
			v.cls.hasReturning = true
			v.cls.readsData = true
		}
	case *rqlitesql.DeleteStatement:
		v.cls.modifies = true
		if node.ReturningClause != nil {
			v.cls.hasReturning = true
			v.cls.readsData = true
		}
	case *rqlitesql.Call:
		if node.Name != nil {
			switch strings.ToUpper(node.Name.Name) {
			case "RANDOM", "RANDOMBLOB", "LAST_INSERT_ROWID", "CHANGES", "TOTAL_CHANGES":
				v.cls.nonDeterministic = true
			}
		}
	}
	return v, n, nil
}

func (v sqlClassifyVisitor) VisitEnd(n rqlitesql.Node) (rqlitesql.Node, error) {
	return n, nil
}

func parseAndClassifySQL(sqlQuery string) sqlClassification {
	parsed, err := rqlitesql.NewParser(strings.NewReader(sqlQuery)).ParseStatements()
	if err != nil || len(parsed) == 0 {
		return fallbackClassifySQL(sqlQuery)
	}
	cls := sqlClassification{
		parsed:     true,
		singleStmt: len(parsed) == 1,
	}
	visitor := sqlClassifyVisitor{cls: &cls}
	for _, stmt := range parsed {
		switch s := stmt.(type) {
		case *rqlitesql.InsertStatement:
			cls.isInsert = true
			if len(parsed) == 1 {
				cls.insertStmt = s
			}
		case *rqlitesql.UpdateStatement, *rqlitesql.DeleteStatement:
		default:
			cls.hasSpecialOrDDL = true
		}
		_, _ = rqlitesql.Walk(visitor, stmt)
	}
	return cls
}

func fallbackClassifySQL(sqlQuery string) sqlClassification {
	trimmed := stripLeadingSQLComments(sqlQuery)
	upper := strings.ToUpper(trimmed)
	var cls sqlClassification
	switch {
	case hasSQLKeywordPrefix(upper, "INSERT"),
		hasSQLKeywordPrefix(upper, "REPLACE"),
		hasSQLKeywordPrefix(upper, "UPDATE"),
		hasSQLKeywordPrefix(upper, "DELETE"):
		cls.modifies = true
		cls.hasReturning = containsSQLKeyword(upper, "RETURNING")
		cls.readsData = cls.hasReturning || containsSQLKeyword(upper, "SELECT")
	case hasSQLKeywordPrefix(upper, "WITH"):
		if containsSQLKeyword(upper, "INSERT") ||
			containsSQLKeyword(upper, "REPLACE") ||
			containsSQLKeyword(upper, "UPDATE") ||
			containsSQLKeyword(upper, "DELETE") {
			cls.modifies = true
			cls.hasReturning = containsSQLKeyword(upper, "RETURNING")
		}
		cls.readsData = true
	case hasSQLKeywordPrefix(upper, "SELECT"),
		hasSQLKeywordPrefix(upper, "PRAGMA"),
		hasSQLKeywordPrefix(upper, "EXPLAIN"),
		hasSQLKeywordPrefix(upper, "VALUES"):
		cls.readsData = true
	default:
		cls.hasSpecialOrDDL = true
	}
	return cls
}

func stripLeadingSQLComments(s string) string {
	for {
		s = strings.TrimSpace(s)
		if strings.HasPrefix(s, "--") {
			if nl := strings.IndexByte(s, '\n'); nl >= 0 {
				s = s[nl+1:]
				continue
			}
			return ""
		}
		if strings.HasPrefix(s, "/*") {
			if end := strings.Index(s[2:], "*/"); end >= 0 {
				s = s[end+4:]
				continue
			}
			return ""
		}
		return s
	}
}

func hasSQLKeywordPrefix(upper, kw string) bool {
	if !strings.HasPrefix(upper, kw) {
		return false
	}
	if len(upper) == len(kw) {
		return true
	}
	r := rune(upper[len(kw)])
	return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_'
}

func containsSQLKeyword(upper, kw string) bool {
	idx := 0
	for idx < len(upper) {
		pos := strings.Index(upper[idx:], kw)
		if pos < 0 {
			return false
		}
		start := idx + pos
		end := start + len(kw)
		beforeOK := start == 0 || (!isSQLIdentByte(upper[start-1]))
		afterOK := end == len(upper) || (!isSQLIdentByte(upper[end]))
		if beforeOK && afterOK {
			return true
		}
		idx = start + 1
	}
	return false
}

func isSQLIdentByte(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
}

func isRollbackToSavepoint(upperSQL string) bool {
	cleaned := strings.TrimSuffix(strings.TrimSpace(upperSQL), ";")
	fields := strings.Fields(cleaned)
	if len(fields) >= 2 && fields[0] == "ROLLBACK" && fields[1] == "TO" {
		return true
	}
	if len(fields) >= 3 && fields[0] == "ROLLBACK" && fields[1] == "TRANSACTION" && fields[2] == "TO" {
		return true
	}
	return false
}

type evalArgResult struct {
	val    any
	known  bool
	isNull bool
}

func evalInsertExpr(expr rqlitesql.Expr, args []any, posIdx *int) evalArgResult {
	switch e := expr.(type) {
	case *rqlitesql.NullLit:
		return evalArgResult{val: nil, known: true, isNull: true}
	case *rqlitesql.NumberLit:
		if n, err := strconv.ParseInt(e.Value, 10, 64); err == nil {
			return evalArgResult{val: n, known: true}
		}
		if f, err := strconv.ParseFloat(e.Value, 64); err == nil {
			return evalArgResult{val: f, known: true}
		}
		return evalArgResult{}
	case *rqlitesql.UnaryExpr:
		if e.Op == rqlitesql.MINUS {
			if num, ok := e.X.(*rqlitesql.NumberLit); ok {
				if n, err := strconv.ParseInt("-"+num.Value, 10, 64); err == nil {
					return evalArgResult{val: n, known: true}
				}
			}
		}
		return evalArgResult{}
	case *rqlitesql.StringLit:
		return evalArgResult{val: e.Value, known: true}
	case *rqlitesql.BoolLit:
		return evalArgResult{val: e.Value, known: true}
	case *rqlitesql.BindExpr:
		return resolveBoundArg(e.Name, args, posIdx)
	default:
		// Advance positional bind counters inside nested expressions if any exist.
		advanceBindPositions(expr, posIdx)
		return evalArgResult{}
	}
}

type bindCounterVisitor struct {
	posIdx *int
}

func (b bindCounterVisitor) Visit(n rqlitesql.Node) (rqlitesql.Visitor, rqlitesql.Node, error) {
	if be, ok := n.(*rqlitesql.BindExpr); ok && be.Name == "?" {
		*b.posIdx++
	}
	return b, n, nil
}

func (b bindCounterVisitor) VisitEnd(n rqlitesql.Node) (rqlitesql.Node, error) {
	return n, nil
}

func advanceBindPositions(expr rqlitesql.Expr, posIdx *int) {
	if expr == nil {
		return
	}
	_, _ = rqlitesql.Walk(bindCounterVisitor{posIdx: posIdx}, expr)
}

func resolveBoundArg(bindName string, args []any, posIdx *int) evalArgResult {
	var raw any
	var found bool
	switch {
	case bindName == "?":
		idx := *posIdx
		*posIdx++
		if idx >= 0 && idx < len(args) {
			raw = args[idx]
			found = true
		}
	case (strings.HasPrefix(bindName, "?") || strings.HasPrefix(bindName, "$")) && len(bindName) > 1:
		if ord, err := strconv.Atoi(bindName[1:]); err == nil {
			if ord >= 1 && ord <= len(args) {
				raw = args[ord-1]
				found = true
			}
			break
		}
		raw, found = lookupNamedArg(bindName, args)
	default:
		raw, found = lookupNamedArg(bindName, args)
	}
	if !found {
		return evalArgResult{}
	}
	if na, ok := raw.(sql.NamedArg); ok {
		raw = na.Value
	}
	if raw == nil {
		return evalArgResult{val: nil, known: true, isNull: true}
	}
	return evalArgResult{val: raw, known: true, isNull: false}
}

func lookupNamedArg(bindName string, args []any) (any, bool) {
	trimmed := strings.TrimLeft(bindName, ":@$")
	for _, arg := range args {
		na, ok := arg.(sql.NamedArg)
		if !ok {
			continue
		}
		if na.Name == bindName || strings.TrimLeft(na.Name, ":@$") == trimmed {
			return na.Value, true
		}
	}
	return nil, false
}

func isLikelyPKColumnName(col string) bool {
	lower := strings.ToLower(strings.Trim(col, "\"`[]"))
	switch lower {
	case "id", "rowid", "_rowid_", "oid", "pk", "key", "uuid":
		return true
	}
	return strings.HasSuffix(lower, "_id") ||
		strings.HasSuffix(lower, "_pk") ||
		strings.HasSuffix(lower, "_key")
}

func matchesLastInsertID(res evalArgResult, lastInsertID int64) bool {
	if !res.known || res.isNull {
		return false
	}
	switch v := res.val.(type) {
	case int64:
		return v == lastInsertID
	case int:
		return int64(v) == lastInsertID
	case int32:
		return int64(v) == lastInsertID
	case uint64:
		return int64(v) == lastInsertID
	default:
		return false
	}
}

// insertHasExplicitPK reports whether ins explicitly assigns a non-NULL primary key / rowid
// so replaying the INSERT in a new transaction will not silently allocate a different rowid.
func insertHasExplicitPK(ins *rqlitesql.InsertStatement, args []any, lastInsertID int64) bool {
	if ins == nil || ins.DefaultValues.IsValid() || ins.Select != nil || len(ins.ValueLists) == 0 {
		return false
	}
	posIdx := 0
	evaluatedTuples := make([][]evalArgResult, len(ins.ValueLists))
	for tIdx, tuple := range ins.ValueLists {
		if len(tuple.Exprs) == 0 {
			return false
		}
		rowVals := make([]evalArgResult, len(tuple.Exprs))
		for eIdx, expr := range tuple.Exprs {
			rowVals[eIdx] = evalInsertExpr(expr, args, &posIdx)
		}
		evaluatedTuples[tIdx] = rowVals
	}

	if len(ins.Columns) > 0 {
		var pkIndices []int
		for i, col := range ins.Columns {
			if isLikelyPKColumnName(col.Name) {
				pkIndices = append(pkIndices, i)
			}
		}
		if len(pkIndices) > 0 {
			for _, rowVals := range evaluatedTuples {
				for _, idx := range pkIndices {
					if idx >= len(rowVals) || !rowVals[idx].known || rowVals[idx].isNull {
						return false
					}
				}
			}
			return true
		}
		// Fallback for custom-named integer PK in multi-column INSERT (e.g., INSERT INTO kv (k, v) VALUES (7, 'x'))
		if len(ins.Columns) >= 2 {
			for _, rowVals := range evaluatedTuples {
				if !rowVals[0].known || rowVals[0].isNull {
					return false
				}
			}
			lastRow := evaluatedTuples[len(evaluatedTuples)-1]
			return matchesLastInsertID(lastRow[0], lastInsertID)
		}
		return false
	}

	// Column-less INSERT INTO tbl VALUES (...)
	for _, rowVals := range evaluatedTuples {
		if !rowVals[0].known || rowVals[0].isNull {
			return false
		}
	}
	lastRow := evaluatedTuples[len(evaluatedTuples)-1]
	if matchesLastInsertID(lastRow[0], lastInsertID) {
		return true
	}
	switch lastRow[0].val.(type) {
	case string, []byte:
		return len(lastRow) >= 2
	default:
		return false
	}
}

type txReplayEntry struct {
	sql               string
	args              []any
	rowsAffected      int64
	lastInsertID      int64
	checkLastInsertID bool
}

type txReplayBuffer struct {
	eligible    bool
	entries     []txReplayEntry
	approxBytes int
}

func (b *txReplayBuffer) reset(eligible bool) {
	b.eligible = eligible
	b.entries = nil
	b.approxBytes = 0
}

func (b *txReplayBuffer) disqualify() {
	b.eligible = false
	b.entries = nil
	b.approxBytes = 0
}

func (b *txReplayBuffer) record(sqlQuery string, args []any, rowsAffected, lastInsertID int64, checkLastInsertID bool) {
	if !b.eligible {
		return
	}
	if len(b.entries) >= maxTxReplayStatements {
		b.disqualify()
		return
	}
	clonedArgs, argBytes := cloneReplayArgs(args)
	entryBytes := len(sqlQuery) + argBytes + 64
	if b.approxBytes+entryBytes > maxTxReplayBytes {
		b.disqualify()
		return
	}
	b.approxBytes += entryBytes
	b.entries = append(b.entries, txReplayEntry{
		sql:               sqlQuery,
		args:              clonedArgs,
		rowsAffected:      rowsAffected,
		lastInsertID:      lastInsertID,
		checkLastInsertID: checkLastInsertID,
	})
}

func cloneReplayArgs(args []any) ([]any, int) {
	if len(args) == 0 {
		return nil, 0
	}
	out := make([]any, len(args))
	totalBytes := 0
	for i, a := range args {
		switch v := a.(type) {
		case []byte:
			out[i] = bytes.Clone(v)
			totalBytes += len(v)
		case string:
			out[i] = v
			totalBytes += len(v)
		case sql.NamedArg:
			cp := v
			if b, ok := v.Value.([]byte); ok {
				cp.Value = bytes.Clone(b)
				totalBytes += len(b)
			} else if s, ok := v.Value.(string); ok {
				totalBytes += len(s)
			} else {
				totalBytes += 16
			}
			out[i] = cp
			totalBytes += len(v.Name)
		default:
			out[i] = a
			totalBytes += 16
		}
	}
	return out, totalBytes
}
