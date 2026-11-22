package ha

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	sqlv1 "github.com/litesql/go-ha/api/sql/v1"
	haconnect "github.com/litesql/go-ha/connect"
)

const controlTableName = "ha_stats"

type ChangeSet struct {
	interceptor   ChangeSetInterceptor
	connProvider  ConnHooksProvider
	strategy      sqlStrategy
	Node          string            `json:"node"`
	ProcessID     int64             `json:"process_id"`
	Filename      string            `json:"filename"`
	Changes       []Change          `json:"changes"`
	TraceContext  map[string]string `json:"trace_context,omitempty"`
	Timestamp     int64             `json:"timestamp_ns"`
	TransactionID string            `json:"transaction_id,omitempty"`
	Subject       string            `json:"-"`
	StreamSeq     uint64            `json:"-"`
}

type sqlStrategy interface {
	fmt.Stringer
	ToSQL(Change) (string, []any)
}

var defaultStrategy = pkIdentifyStrategy{}

func NewChangeSet(node string, replicationID string) *ChangeSet {
	return &ChangeSet{
		Node:     node,
		Filename: replicationID,
		strategy: defaultStrategy,
	}
}

func (cs *ChangeSet) SetStrategy(t sqlStrategy) {
	cs.strategy = t
}

func (cs *ChangeSet) SetInterceptor(interceptor ChangeSetInterceptor) {
	cs.interceptor = interceptor
}

func (cs *ChangeSet) SetConnProvider(connProvider ConnHooksProvider) {
	cs.connProvider = connProvider
}

func (cs *ChangeSet) AddChange(change Change) {
	change.TsNs = time.Now().UnixNano()
	cs.Changes = append(cs.Changes, change)
}

func (cs *ChangeSet) Clear() {
	cs.Changes = nil
}

func (cs *ChangeSet) Send(ctx context.Context, pub Publisher) error {
	if len(cs.Changes) == 0 || pub == nil {
		return nil
	}
	defer cs.Clear()

	slog.Debug("Sending changeset", "changes", len(cs.Changes))
	cs.Timestamp = time.Now().UnixNano()
	if err := pub.Publish(ctx, cs); err != nil {
		return err
	}
	notifyLocalChangeSet(cs.interceptor, cs)
	return nil
}

func (cs *ChangeSet) Prepare(ctx context.Context, db *sql.DB) (conn *haconnect.ConnHooksEnabler, tx *sql.Tx, err error) {
	ctx = ContextLocalDB(ctx, true)
	var sqlConn *sql.Conn
	sqlConn, err = db.Conn(ctx)
	if err != nil {
		return
	}
	enableHooks := func(*sql.Conn) error { return nil }
	if cs.connProvider != nil {
		enableHooks = cs.connProvider.EnableHooks
	}
	conn = &haconnect.ConnHooksEnabler{
		SqlConn:         sqlConn,
		ConnHooksEnable: enableHooks,
	}

	if cs.connProvider != nil {
		err = cs.connProvider.DisableHooks(sqlConn)
		if err != nil {
			err = errors.Join(err, conn.Close())
			conn = nil
			return
		}
	}
	var skip bool
	if cs.interceptor != nil {
		skip, err = cs.interceptor.BeforeApply(cs, sqlConn)
		if err != nil {
			return
		}
	}
	if (skip || len(cs.Changes) == 0) && cs.TransactionID == "" && cs.Subject == "" {
		return
	}

	tx, err = sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		return
	}
	if cs.TransactionID != "" {
		_, err = tx.ExecContext(ctx, `INSERT INTO `+haconnect.TwoPhaseCommitTransactionTable+`(transaction_id, state, updated_at) VALUES (?, 'PREPARED', ?)`, cs.TransactionID, time.Now().UnixNano())
		if err != nil && strings.Contains(strings.ToLower(err.Error()), "no such column") {
			_, err = tx.ExecContext(ctx, `INSERT INTO `+haconnect.TwoPhaseCommitTransactionTable+`(transaction_id, state) VALUES (?, 'PREPARED')`, cs.TransactionID)
		}
		if err != nil {
			err = errors.Join(err, tx.Rollback())
			tx = nil
			return
		}
	}
	if !skip {
		for _, change := range cs.Changes {
			if isInternalTable(change.Table) {
				continue
			}
			sqlQuery, args := cs.strategy.ToSQL(change)
			if sqlQuery == "" {
				continue
			}
			slog.Debug("applying change", "sql", sqlQuery, "args", args)
			var res sql.Result
			res, err = tx.ExecContext(ctx, sqlQuery, args...)
			if err != nil {
				slog.Error("failed to apply change", "error", err, "stream_seq", cs.StreamSeq, "sql", sqlQuery)
				err = errors.Join(err, tx.Rollback())
				tx = nil
				return
			}
			if change.Operation == "UPDATE" {
				var affected int64
				affected, err = res.RowsAffected()
				if err != nil || affected > 0 {
					continue
				}
				change.Operation = "INSERT"
				sqlQuery, args := cs.strategy.ToSQL(change)
				if sqlQuery == "" {
					continue
				}
				slog.Debug("applying change", "sql", sqlQuery, "args", args)
				_, err = tx.ExecContext(ctx, sqlQuery, args...)
				if err != nil {
					slog.Error("failed to apply change", "error", err, "stream_seq", cs.StreamSeq, "sql", sqlQuery)
					err = errors.Join(err, tx.Rollback())
					tx = nil
					return
				}
			}
		}
	}

	if txHook, ok := cs.interceptor.(inTxAfterApply); ok {
		if err = txHook.afterApplyInTx(ctx, cs, tx); err != nil {
			err = errors.Join(err, tx.Rollback())
			tx = nil
			return
		}
	}

	if cs.Subject != "" {
		_, errStats := tx.ExecContext(ctx, "REPLACE INTO "+controlTableName+"(subject, received_seq, updated_at) VALUES(?, ?, ?)",
			cs.Subject, cs.StreamSeq, time.Now().Format(time.RFC3339Nano))
		if errStats != nil {
			slog.Error("failed to update "+controlTableName+" table when applying changeset", "subject", cs.Subject, "seq", cs.StreamSeq, "error", errStats)
		}
	}
	return
}

func (cs *ChangeSet) AfterCommit(conn *sql.Conn, err error) error {
	if cs.interceptor == nil {
		return nil
	}
	return cs.interceptor.AfterApply(cs, conn, err)
}

func (cs *ChangeSet) Apply(ctx context.Context, db *sql.DB) (err error) {
	conn, tx, err := cs.Prepare(ctx, db)
	if err != nil {
		if tx != nil {
			err = errors.Join(err, tx.Rollback())
		}
		if conn != nil {
			err = errors.Join(err, cs.AfterCommit(conn.SqlConn, err))
			err = errors.Join(err, conn.Close())
		}
		return err
	}
	if tx != nil {
		err = tx.Commit()
	}
	if conn != nil {
		err = errors.Join(err, cs.AfterCommit(conn.SqlConn, err))
		err = errors.Join(err, conn.Close())
	}
	return err
}

func (cs *ChangeSet) UndoLocal(db *sql.DB) error {
	cs.Changes = reverseChanges(cs.Changes)
	slices.Reverse(cs.Changes)
	ctx := ContextLocalDB(context.Background(), true)
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if cs.connProvider != nil {
		if err := cs.connProvider.DisableHooks(conn); err != nil {
			return err
		}
		defer cs.connProvider.EnableHooks(conn)
	}
	return cs.propagate(ctx, conn)
}

func (cs *ChangeSet) toItem() haconnect.HistoryItem {
	sqlList := make([]string, 0, len(cs.Changes))
	for _, change := range cs.Changes {
		if isInternalTable(change.Table) {
			continue
		}
		sql, args := cs.strategy.ToSQL(change)
		if sql == "" {
			continue
		}
		if len(args) > 0 {
			sql = fmt.Sprintf("%s -- args: %v", sql, args)
		}
		sqlList = append(sqlList, sql)
	}
	return haconnect.HistoryItem{
		Seq:       cs.StreamSeq,
		SQL:       sqlList,
		Timestamp: cs.Timestamp,
	}
}

func (cs *ChangeSet) propagate(ctx context.Context, conn *sql.Conn) (err error) {
	if cs.interceptor != nil {
		defer func() {
			err = errors.Join(err, cs.interceptor.AfterApply(cs, conn, err))
		}()
		skip, err := cs.interceptor.BeforeApply(cs, conn)
		if err != nil {
			return err
		}
		if skip {
			return nil
		}
	}
	if len(cs.Changes) == 0 {
		return nil
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		return
	}
	defer tx.Rollback()
	for _, change := range cs.Changes {
		if isInternalTable(change.Table) {
			continue
		}
		sql, args := cs.strategy.ToSQL(change)
		if sql == "" {
			continue
		}
		slog.Debug("propagating change", "sql", sql, "args", args)
		_, err = tx.ExecContext(ctx, sql, args...)
		if err != nil {
			slog.Error("failed to propagate change", "error", err, "stream_seq", cs.StreamSeq, "sql", sql)
			err = errors.Join(err, tx.Rollback())
			return err
		}
	}

	err = tx.Commit()
	return
}

func (cs *ChangeSet) DebeziumData() []DebeziumData {
	var list []DebeziumData
	if cs.TransactionID == "" {
		cs.TransactionID = uuid.New().String()
	}
	for _, change := range cs.Changes {
		var data DebeziumData
		switch change.Operation {
		case "INSERT":
			data.Payload.Op = "c"
			data.Payload.After = change.after()
		case "UPDATE":
			data.Payload.Op = "u"
			data.Payload.Before = change.before()
			data.Payload.After = change.after()
		case "DELETE":
			data.Payload.Op = "d"
			data.Payload.Before = change.before()
		default:
			continue
		}
		data.Payload.Source.Version = "0.15.0"
		data.Payload.Source.Connector = "go-ha-connector"
		data.Payload.Source.Name = cs.Filename
		data.Payload.Source.DB = change.Database
		data.Payload.Source.Table = change.Table
		data.Payload.Source.TsNs = cs.Timestamp
		data.Payload.TsNs = change.TsNs
		data.Transaction.ID = cs.TransactionID
		list = append(list, data)
	}
	return list
}

type fullIdentifyStrategy struct{}

func (fullIdentifyStrategy) String() string {
	return "full"
}

func (fullIdentifyStrategy) ToSQL(change Change) (string, []any) {
	var sql string
	var args []any
	target := formatSQLiteQualifiedTable(change.Database, change.Table)
	switch change.Operation {
	case "INSERT":
		sql = fmt.Sprintf("REPLACE INTO %s (%s) VALUES (%s)", target, formatSQLiteColumnList(change.Columns), placeholders(len(change.NewValues)))
		args = slices.Clone(change.NewValues)
	case "UPDATE":
		setClause := make([]string, len(change.Columns))
		whereClause := make([]string, len(change.Columns))
		args = make([]any, 0, len(change.NewValues)+len(change.OldValues))
		args = append(args, change.NewValues...)
		for i, col := range change.Columns {
			qCol := formatSQLiteIdent(col)
			setClause[i] = fmt.Sprintf("%s = ?", qCol)
			if i < len(change.OldValues) && change.OldValues[i] != nil {
				whereClause[i] = fmt.Sprintf("%s = ?", qCol)
				args = append(args, change.OldValues[i])
			} else {
				whereClause[i] = fmt.Sprintf("%s IS NULL", qCol)
			}
		}
		sql = fmt.Sprintf("UPDATE %s SET %s WHERE %s", target, strings.Join(setClause, ", "), strings.Join(whereClause, " AND "))
	case "DELETE":
		whereClause := make([]string, len(change.Columns))
		args = make([]any, 0, len(change.OldValues))
		for i, col := range change.Columns {
			qCol := formatSQLiteIdent(col)
			if i < len(change.OldValues) && change.OldValues[i] != nil {
				whereClause[i] = fmt.Sprintf("%s = ?", qCol)
				args = append(args, change.OldValues[i])
			} else {
				whereClause[i] = fmt.Sprintf("%s IS NULL", qCol)
			}
		}
		sql = fmt.Sprintf("DELETE FROM %s WHERE %s", target, strings.Join(whereClause, " AND "))
	case "SQL":
		sql = change.Command
		args = slices.Clone(change.Args)
	}
	return sql, args
}

type pkIdentifyStrategy struct{}

func (pkIdentifyStrategy) String() string {
	return "pk"
}

func (pkIdentifyStrategy) ToSQL(change Change) (string, []any) {
	var sql string
	var args []any
	target := formatSQLiteQualifiedTable(change.Database, change.Table)
	switch change.Operation {
	case "INSERT":
		sql = fmt.Sprintf("REPLACE INTO %s (%s) VALUES (%s)", target, formatSQLiteColumnList(change.Columns), placeholders(len(change.NewValues)))
		args = slices.Clone(change.NewValues)
	case "UPDATE":
		setClause := make([]string, len(change.Columns))
		for i, col := range change.Columns {
			setClause[i] = fmt.Sprintf("%s = ?", formatSQLiteIdent(col))
		}
		pkColumns := change.PKColumnsNames()
		pkOldVals := change.PKOldValues()
		whereClause := make([]string, len(pkColumns))
		args = make([]any, 0, len(change.NewValues)+len(pkOldVals))
		args = append(args, change.NewValues...)
		for i, col := range pkColumns {
			qCol := formatSQLiteIdent(col)
			if i < len(pkOldVals) && pkOldVals[i] == nil {
				whereClause[i] = fmt.Sprintf("%s IS NULL", qCol)
			} else {
				whereClause[i] = fmt.Sprintf("%s = ?", qCol)
				if i < len(pkOldVals) {
					args = append(args, pkOldVals[i])
				} else {
					args = append(args, nil)
				}
			}
		}
		sql = fmt.Sprintf("UPDATE %s SET %s WHERE %s", target, strings.Join(setClause, ", "), strings.Join(whereClause, " AND "))
	case "DELETE":
		pkColumns := change.PKColumnsNames()
		pkOldVals := change.PKOldValues()
		whereClause := make([]string, len(pkColumns))
		args = make([]any, 0, len(pkOldVals))
		for i, col := range pkColumns {
			qCol := formatSQLiteIdent(col)
			if i < len(pkOldVals) && pkOldVals[i] == nil {
				whereClause[i] = fmt.Sprintf("%s IS NULL", qCol)
			} else {
				whereClause[i] = fmt.Sprintf("%s = ?", qCol)
				if i < len(pkOldVals) {
					args = append(args, pkOldVals[i])
				} else {
					args = append(args, nil)
				}
			}
		}
		sql = fmt.Sprintf("DELETE FROM %s WHERE %s", target, strings.Join(whereClause, " AND "))
	case "SQL":
		sql = change.Command
		args = slices.Clone(change.Args)
	}
	return sql, args
}

type rowidIdentifyStrategy struct{}

func (rowidIdentifyStrategy) String() string {
	return "rowid"
}

func (rowidIdentifyStrategy) ToSQL(change Change) (string, []any) {
	var sql string
	var args []any
	target := formatSQLiteQualifiedTable(change.Database, change.Table)
	switch change.Operation {
	case "INSERT":
		setClause := make([]string, len(change.Columns))
		for i, col := range change.Columns {
			setClause[i] = fmt.Sprintf("%s = ?%d", formatSQLiteIdent(col), i+1)
		}
		rowidParam := len(change.NewValues) + 1
		sql = fmt.Sprintf("INSERT INTO %s (%s, `rowid`) VALUES (%s) ON CONFLICT DO UPDATE SET %s, `rowid` = ?%d",
			target,
			formatSQLiteColumnList(change.Columns),
			placeholders(rowidParam),
			strings.Join(setClause, ", "),
			rowidParam,
		)
		args = make([]any, 0, len(change.NewValues)+1)
		args = append(args, change.NewValues...)
		args = append(args, change.NewRowID)
	case "UPDATE":
		setClause := make([]string, len(change.Columns))
		for i, col := range change.Columns {
			setClause[i] = fmt.Sprintf("%s = ?", formatSQLiteIdent(col))
		}
		sql = fmt.Sprintf("UPDATE %s SET %s WHERE `rowid` = ?", target, strings.Join(setClause, ", "))
		args = make([]any, 0, len(change.NewValues)+1)
		args = append(args, change.NewValues...)
		args = append(args, change.OldRowID)
	case "DELETE":
		sql = fmt.Sprintf("DELETE FROM %s WHERE `rowid` = ?", target)
		args = []any{change.OldRowID}
	case "SQL":
		sql = change.Command
		args = slices.Clone(change.Args)
	}
	return sql, args
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "?%d,", i+1)
	}
	return strings.TrimRight(b.String(), ",")
}

func changeSetFromProto(req *sqlv1.ChangeSetRequest) *ChangeSet {
	cs := NewChangeSet(req.Node, req.ReplicationId)
	switch req.Strategy {
	case "pk":
		cs.SetStrategy(pkIdentifyStrategy{})
	case "rowid":
		cs.SetStrategy(rowidIdentifyStrategy{})
	case "full":
		cs.SetStrategy(fullIdentifyStrategy{})
	}
	cs.Timestamp = req.TimestampNs
	cs.TransactionID = req.TransactionId
	cs.Changes = make([]Change, len(req.Changes))
	for i, item := range req.Changes {
		var oldVals, newVals, args []any
		oldVals = haconnect.FromTypedValueList(item.OldValues)
		newVals = haconnect.FromTypedValueList(item.NewValues)
		args = haconnect.FromTypedValueList(item.Args)
		cs.Changes[i] = Change{
			Database:  item.Database,
			Table:     item.Table,
			Columns:   item.Columns,
			PKColumns: item.PkColumns,
			Operation: item.Operation,
			OldRowID:  item.OldRowid,
			NewRowID:  item.NewRowid,
			OldValues: oldVals,
			NewValues: newVals,
			Command:   item.Command,
			Args:      args,
			TsNs:      item.TsNs,
		}
	}
	return cs
}

func changeSetToProto(cs *ChangeSet) (*sqlv1.ChangeSetRequest, error) {
	req := sqlv1.ChangeSetRequest{
		Node:          cs.Node,
		ReplicationId: cs.Filename,
		TimestampNs:   cs.Timestamp,
		Strategy:      cs.strategy.String(),
		TransactionId: cs.TransactionID,
	}
	req.Changes = make([]*sqlv1.Change, len(cs.Changes))
	for i, item := range cs.Changes {
		change := sqlv1.Change{
			Database:  item.Database,
			Table:     item.Table,
			Columns:   item.Columns,
			PkColumns: item.PKColumns,
			Operation: item.Operation,
			OldRowid:  item.OldRowID,
			NewRowid:  item.NewRowID,
			Command:   item.Command,
			TsNs:      item.TsNs,
		}
		var err error
		change.OldValues, err = haconnect.ToTypedValueList(item.OldValues)
		if err != nil {
			return nil, err
		}
		change.NewValues, err = haconnect.ToTypedValueList(item.NewValues)
		if err != nil {
			return nil, err
		}
		change.Args, err = haconnect.ToTypedValueList(item.Args)
		if err != nil {
			return nil, err
		}
		req.Changes[i] = &change
	}

	return &req, nil
}

type Change struct {
	Database  string   `json:"database,omitempty"`
	Table     string   `json:"table,omitempty"`
	Columns   []string `json:"columns,omitempty"`
	PKColumns []string `json:"pk_columns,omitempty"`
	Operation string   `json:"operation"` // "INSERT", "UPDATE", "DELETE", "SQL", "CUSTOM"
	OldRowID  int64    `json:"old_rowid,omitempty"`
	NewRowID  int64    `json:"new_rowid,omitempty"`
	OldValues []any    `json:"old_values,omitempty"`
	NewValues []any    `json:"new_values,omitempty"`
	Command   string   `json:"command,omitempty"`
	Args      []any    `json:"args,omitempty"`
	TsNs      int64    `json:"ts_ns,omitempty"`
}

func (c Change) PKColumnsNames() []string {
	if len(c.PKColumns) == 0 {
		return []string{"rowid"}
	}
	return c.PKColumns
}

func (c Change) PKOldValues() []any {
	if len(c.PKColumns) == 0 {
		return []any{c.OldRowID}
	}
	pkValues := make([]any, len(c.PKColumns))
	if len(c.OldValues) >= len(c.Columns) && len(c.Columns) > 0 {
		for pkIdx, pkCol := range c.PKColumns {
			if colIdx := findColumnIndex(c.Columns, pkCol); colIdx >= 0 && colIdx < len(c.OldValues) {
				pkValues[pkIdx] = c.OldValues[colIdx]
			}
		}
	}
	return pkValues
}

func (c Change) PKNewValues() []any {
	if len(c.PKColumns) == 0 {
		return []any{c.NewRowID}
	}
	pkValues := make([]any, len(c.PKColumns))
	if len(c.NewValues) >= len(c.Columns) && len(c.Columns) > 0 {
		for pkIdx, pkCol := range c.PKColumns {
			if colIdx := findColumnIndex(c.Columns, pkCol); colIdx >= 0 && colIdx < len(c.NewValues) {
				pkValues[pkIdx] = c.NewValues[colIdx]
			}
		}
	}
	return pkValues
}

func (c Change) Reverse() Change {
	return Change{
		Database:  c.Database,
		Table:     c.Table,
		Columns:   c.Columns,
		PKColumns: c.PKColumns,
		Operation: reverseOperation(c.Operation),
		OldRowID:  c.NewRowID,
		NewRowID:  c.OldRowID,
		OldValues: c.NewValues,
		NewValues: c.OldValues,
		Command:   c.Command,
		Args:      c.Args,
		TsNs:      time.Now().UnixNano(),
	}
}

func reverseOperation(op string) string {
	switch op {
	case "INSERT":
		return "DELETE"
	case "DELETE":
		return "INSERT"
	default:
		return op
	}
}

func (c Change) before() map[string]any {
	before := make(map[string]any)
	for i, col := range c.Columns {
		if i < len(c.OldValues) {
			before[col] = c.OldValues[i]
		} else {
			before[col] = nil
		}
	}
	return before
}

func (c Change) after() map[string]any {
	after := make(map[string]any)
	for i, col := range c.Columns {
		if i < len(c.NewValues) {
			after[col] = c.NewValues[i]
		} else {
			after[col] = nil
		}
	}
	return after
}

type DebeziumData struct {
	Schema      any                 `json:"schema"`
	Payload     DebeziumPayload     `json:"payload"`
	Transaction DebeziumTransaction `json:"transaction"`
}

type DebeziumPayload struct {
	Before map[string]any `json:"before"`
	After  map[string]any `json:"after"`
	Source DebeziumSource `json:"source"`
	Op     string         `json:"op"`
	TsNs   int64          `json:"ts_ns"`
}

type DebeziumSource struct {
	Version   string `json:"version"`
	Connector string `json:"connector"`
	Name      string `json:"name"`
	ServerID  int64  `json:"server_id"`
	TsNs      int64  `json:"ts_ns"`
	DB        string `json:"db"`
	Table     string `json:"table"`
}

type DebeziumTransaction struct {
	ID string `json:"id"`
}

// SequenceNotifier is an optional interface implemented by Publishers and Subscribers
// that broadcast a channel close whenever their sequence advances, avoiding busy polling.
type SequenceNotifier interface {
	SeqNotifyCh() <-chan struct{}
}

type seqBroadcaster struct {
	mu sync.Mutex
	ch chan struct{}
}

func (b *seqBroadcaster) notifyCh() <-chan struct{} {
	b.mu.Lock()
	if b.ch == nil {
		b.ch = make(chan struct{})
	}
	ch := b.ch
	b.mu.Unlock()
	return ch
}

func (b *seqBroadcaster) broadcast() {
	b.mu.Lock()
	if b.ch != nil {
		close(b.ch)
		b.ch = make(chan struct{})
	}
	b.mu.Unlock()
}

var sqliteReservedKeywords = map[string]struct{}{
	"abort": {}, "action": {}, "add": {}, "after": {}, "all": {}, "alter": {}, "always": {},
	"analyze": {}, "and": {}, "as": {}, "asc": {}, "attach": {}, "autoincrement": {},
	"before": {}, "begin": {}, "between": {}, "by": {}, "cascade": {}, "case": {}, "cast": {},
	"check": {}, "collate": {}, "column": {}, "commit": {}, "conflict": {}, "constraint": {},
	"create": {}, "cross": {}, "current": {}, "current_date": {}, "current_time": {},
	"current_timestamp": {}, "database": {}, "default": {}, "deferrable": {}, "deferred": {},
	"delete": {}, "desc": {}, "detach": {}, "distinct": {}, "do": {}, "drop": {}, "each": {},
	"else": {}, "end": {}, "escape": {}, "except": {}, "exclude": {}, "exclusive": {},
	"exists": {}, "explain": {}, "fail": {}, "filter": {}, "first": {}, "following": {},
	"for": {}, "foreign": {}, "from": {}, "full": {}, "generated": {}, "glob": {}, "group": {},
	"groups": {}, "having": {}, "if": {}, "ignore": {}, "immediate": {}, "in": {}, "index": {},
	"indexed": {}, "initially": {}, "inner": {}, "insert": {}, "instead": {}, "intersect": {},
	"into": {}, "is": {}, "isnull": {}, "join": {}, "key": {}, "last": {}, "left": {},
	"like": {}, "limit": {}, "match": {}, "materialized": {}, "natural": {}, "no": {},
	"not": {}, "nothing": {}, "notnull": {}, "null": {}, "nulls": {}, "of": {}, "offset": {},
	"on": {}, "or": {}, "order": {}, "others": {}, "outer": {}, "over": {}, "partition": {},
	"plan": {}, "pragma": {}, "preceding": {}, "primary": {}, "query": {}, "raise": {},
	"range": {}, "recursive": {}, "references": {}, "regexp": {}, "reindex": {}, "release": {},
	"rename": {}, "replace": {}, "restrict": {}, "returning": {}, "right": {}, "rollback": {},
	"row": {}, "rows": {}, "savepoint": {}, "select": {}, "set": {}, "table": {}, "temp": {},
	"temporary": {}, "then": {}, "ties": {}, "to": {}, "transaction": {}, "trigger": {},
	"unbounded": {}, "union": {}, "unique": {}, "update": {}, "using": {}, "vacuum": {},
	"values": {}, "view": {}, "virtual": {}, "when": {}, "where": {}, "window": {}, "with": {},
	"without": {},
}

func isSimpleSQLiteIdent(ident string) bool {
	if ident == "" {
		return false
	}
	if _, reserved := sqliteReservedKeywords[strings.ToLower(ident)]; reserved {
		return false
	}
	for i := 0; i < len(ident); i++ {
		ch := ident[i]
		isAlpha := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 0 && !isAlpha {
			return false
		}
		if !isAlpha && !isDigit {
			return false
		}
	}
	return true
}

func formatSQLiteIdent(ident string) string {
	if isSimpleSQLiteIdent(ident) {
		return ident
	}
	return quoteSQLiteIdent(ident)
}

func formatSQLiteColumnList(cols []string) string {
	formatted := make([]string, len(cols))
	for i, c := range cols {
		formatted[i] = formatSQLiteIdent(c)
	}
	return strings.Join(formatted, ", ")
}

func formatSQLiteQualifiedTable(database, table string) string {
	if strings.TrimSpace(database) == "" {
		return formatSQLiteIdent(table)
	}
	return formatSQLiteIdent(database) + "." + formatSQLiteIdent(table)
}
