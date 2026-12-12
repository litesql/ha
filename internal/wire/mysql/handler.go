package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/litesql/go-ha"
	haconnect "github.com/litesql/go-ha/connect"

	"github.com/litesql/ha/internal/sqlite"
)

type Handler struct {
	connector             *ha.Connector
	db                    *sql.DB
	tx                    *sql.Tx
	dbProvider            DBProvider
	connectorProvider     ConnectorProvider
	createDatabaseOptions sqlite.LoadConfig
	stmtsMu               sync.Mutex
	stmts                 map[*sql.Stmt]struct{}
}

type DBProvider func(dbName string) (*sql.DB, bool)

type ConnectorProvider func(dbName string) (*ha.Connector, bool)

func (h *Handler) UseDB(dbName string) error {
	slog.Debug("Received: UseDB", "dbname", dbName)
	dbName = strings.TrimSpace(dbName)
	dbName = strings.TrimRight(dbName, "; \t\r\n")
	dbName = strings.Trim(dbName, "`'\"")
	if dbName == "" {
		return mysql.NewDefaultError(mysql.ER_NO_DB_ERROR)
	}

	if h.dbProvider != nil {
		db, ok := h.dbProvider(dbName)
		if !ok && !strings.HasSuffix(dbName, ".db") {
			db, ok = h.dbProvider(dbName + ".db")
			if ok {
				dbName = dbName + ".db"
			}
		}
		if !ok {
			return mysql.NewDefaultError(mysql.ER_BAD_DB_ERROR, dbName)
		}
		if h.tx != nil {
			_ = h.tx.Rollback()
			h.tx = nil
		}
		h.db = db
	}

	if h.connectorProvider != nil {
		connector, ok := h.connectorProvider(dbName)
		if ok {
			h.connector = connector
		} else {
			h.connector = nil
		}
	}

	return nil
}

func (h *Handler) Close() error {
	h.stmtsMu.Lock()
	for st := range h.stmts {
		_ = st.Close()
		delete(h.stmts, st)
	}
	h.stmtsMu.Unlock()

	if h.tx != nil {
		err := h.tx.Rollback()
		h.tx = nil
		return err
	}
	return nil
}

var (
	reUndo        = regexp.MustCompile(`(?i)^UNDO(\s|E|T)\s*([^;\s]+)`)
	reUse         = regexp.MustCompile(`(?i)^USE(?:\s+([^;\s]+.*?))?(?:\s*;)*$`)
	reSetDatabase = regexp.MustCompile(`(?i)^SET\s+DATABASE\s*(?:=|TO)\s*([^;\s]+)`)
)

// stripLeadingSQLComments removes only leading whitespace and SQL comments (-- or /* ... */)
// without altering optimizer hints (/*+ ... */) or comment-like tokens inside string literals.
func stripLeadingSQLComments(s string) string {
	for {
		s = strings.TrimLeft(s, " \t\r\n")
		if strings.HasPrefix(s, "--") {
			if idx := strings.IndexByte(s, '\n'); idx != -1 {
				s = s[idx+1:]
				continue
			}
			return ""
		}
		if strings.HasPrefix(s, "/*") && !strings.HasPrefix(s, "/*+") {
			if idx := strings.Index(s, "*/"); idx != -1 {
				s = s[idx+2:]
				continue
			}
			return ""
		}
		return s
	}
}

func (h *Handler) HandleQuery(query string) (*mysql.Result, error) {
	slog.Debug("Received: Query", "query", query)
	keepCaseQuery := strings.TrimSpace(stripLeadingSQLComments(query))
	cleanQuery := strings.ToUpper(keepCaseQuery)
	cleanNoSemi := strings.TrimSpace(strings.TrimRight(cleanQuery, "; \t\r\n"))
	if match := reSetDatabase.FindStringSubmatch(keepCaseQuery); len(match) == 2 {
		return mysql.NewResultReserveResultset(0), h.UseDB(match[1])
	}
	// These queries are implemented for minimal support for MySQL Shell
	if len(cleanQuery) > 4 && strings.HasPrefix(cleanQuery, "SET ") {
		return mysql.NewResultReserveResultset(0), nil
	}
	if cleanNoSemi == `SELECT CONCAT(@@VERSION, ' ', @@VERSION_COMMENT)` {
		r, err := mysql.BuildSimpleResultset([]string{"concat(@@version, ' ', @@version_comment)"}, [][]any{
			{"8.4.7"},
		}, false)
		if err != nil {
			return nil, err
		}
		return mysql.NewResult(r), nil
	}

	if match := reUse.FindStringSubmatch(keepCaseQuery); len(match) > 0 {
		var dbName string
		if len(match) > 1 {
			dbName = strings.TrimSpace(match[1])
			dbName = strings.TrimRight(dbName, "; \t\r\n")
			dbName = strings.Trim(dbName, "`'\"")
		}
		if dbName == "" {
			return nil, mysql.NewDefaultError(mysql.ER_NO_DB_ERROR)
		}
		return nil, h.UseDB(dbName)
	}

	if cleanNoSemi == "UNSET DATABASE" {
		if h.tx != nil {
			_ = h.tx.Rollback()
			h.tx = nil
		}
		if h.dbProvider != nil {
			db, ok := h.dbProvider("")
			if ok {
				h.db = db
			} else {
				h.db = nil
			}
		}
		if h.connectorProvider != nil {
			connector, ok := h.connectorProvider("")
			if ok {
				h.connector = connector
			} else {
				h.connector = nil
			}
		}
		return mysql.NewResultReserveResultset(0), nil
	}

	if cleanNoSemi == "SHOW DATABASES" {
		dbs := sqlite.Databases()
		vals := make([][]any, 0, len(dbs))
		for _, db := range dbs {
			vals = append(vals, []any{db})
		}
		resultSet, err := mysql.BuildSimpleResultset([]string{"Database"}, vals, false)
		if err != nil {
			slog.Debug("BuildSimpleResultset error", "error", err)
			return nil, err
		}
		return mysql.NewResult(resultSet), nil
	}

	if cleanNoSemi == "SHOW TABLES" {
		rows, err := h.query("SELECT name as tables FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
		if err != nil {
			slog.Debug("Query error", "error", err)
			return nil, err
		}
		resultSet, err := rowsToResultset(rows, false)
		if err != nil {
			slog.Debug("rowsToResultset error", "error", err)
			return nil, err
		}
		return mysql.NewResult(resultSet), nil
	}

	if strings.HasPrefix(cleanQuery, "CREATE DATABASE ") {
		rawDSN := strings.TrimSpace(keepCaseQuery[16:])
		err := sqlite.Create(context.Background(), rawDSN, h.createDatabaseOptions)
		if err != nil {
			return nil, err
		}
		return mysql.NewResult(nil), nil
	}
	if strings.HasPrefix(cleanQuery, "DROP DATABASE ") {
		id := strings.TrimSpace(keepCaseQuery[14:])
		id = strings.TrimRight(id, "; \t\r\n")
		id = strings.Trim(id, "`'\"")

		dbfile, err := sqlite.Drop(context.Background(), id)
		if err != nil {
			return nil, err
		}
		if dbfile != "" {
			if err := sqlite.RemoveDatabaseFiles(dbfile); err != nil {
				return nil, fmt.Errorf("failed to remove database file: %v", err)
			}
		}
		return mysql.NewResult(nil), nil
	}

	if strings.HasPrefix(cleanQuery, "UNDO") {
		if h.connector == nil {
			return nil, fmt.Errorf("no database selected")
		}
		reUndoMatch := reUndo.FindStringSubmatch(keepCaseQuery)
		if len(reUndoMatch) != 3 {
			return nil, fmt.Errorf("invalid undo syntax")
		}
		var undoType haconnect.UndoFilter
		switch strings.TrimSpace(reUndoMatch[1]) {
		case "E", "e":
			undoType = haconnect.UndoFilterEntity
		case "T", "t":
			undoType = haconnect.UndoFilterTransaction
		default:
			undoType = haconnect.UndoFilterNone
		}

		undoParam := strings.TrimSpace(reUndoMatch[2])
		undoParam = strings.TrimRight(undoParam, "; \t\r\n")
		undoParam = strings.Trim(undoParam, "`'\"")
		seq, err := strconv.Atoi(undoParam)
		if err != nil {
			duration, err := time.ParseDuration(undoParam)
			if err != nil {
				return nil, fmt.Errorf("invalid undo argument: %v", err)
			}
			if duration <= 0 {
				return nil, fmt.Errorf("duration must be greater than 0")
			}
			err = h.connector.UndoByTime(context.Background(), duration, undoType, nil)
			if err != nil {
				return nil, fmt.Errorf("undo failed: %v", err)
			}
			return mysql.NewResult(nil), nil
		}
		if seq < 0 {
			return nil, fmt.Errorf("sequence must be a non-negative integer")
		}
		err = h.connector.UndoBySeq(context.Background(), uint64(seq), undoType, nil)
		if err != nil {
			return nil, err
		}
		return mysql.NewResult(nil), nil
	}

	if strings.HasPrefix(cleanQuery, "HISTORY ") {
		if h.connector == nil {
			return nil, fmt.Errorf("no database selected")
		}
		historyParam := strings.TrimSpace(keepCaseQuery[8:])
		historyParam = strings.TrimRight(historyParam, "; \t\r\n")
		historyParam = strings.Trim(historyParam, "`'\"")
		var items []haconnect.HistoryItem
		seq, err := strconv.Atoi(historyParam)
		if err != nil {
			duration, err := time.ParseDuration(historyParam)
			if err != nil {
				return nil, fmt.Errorf("invalid history argument: %v", err)
			}
			if duration <= 0 {
				return nil, fmt.Errorf("duration must be greater than 0")
			}
			items, err = h.connector.HistoryByTime(context.Background(), duration)
			if err != nil {
				return nil, fmt.Errorf("history retrieval failed: %v", err)
			}
		} else {
			if seq < 0 {
				return nil, fmt.Errorf("sequence must be a non-negative integer")
			}
			items, err = h.connector.HistoryBySeq(context.Background(), uint64(seq))
			if err != nil {
				return nil, fmt.Errorf("history retrieval failed: %v", err)
			}
		}
		vals := make([][]any, 0, len(items))
		for _, item := range items {
			sqls := strings.Join(item.SQL, ";\n")
			vals = append(vals, []any{item.Seq, sqls, time.Unix(0, item.Timestamp).Format(time.RFC3339Nano)})
		}
		resultSet, err := mysql.BuildSimpleResultset([]string{"Sequence", "SQL", "Timestamp"}, vals, false)
		if err != nil {
			return nil, err
		}
		return mysql.NewResult(resultSet), nil
	}

	if isSelect(keepCaseQuery) {
		rows, err := h.query(query)
		if err != nil {
			slog.Debug("Query error", "error", err)
			return nil, err
		}
		resultSet, err := rowsToResultset(rows, false)
		if err != nil {
			slog.Debug("rowsToResultset error", "error", err)
			return nil, err
		}
		return mysql.NewResult(resultSet), nil
	}

	res, err := h.exec(query)
	if err != nil {
		slog.Debug("Exec error", "error", err)
		return nil, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		slog.Debug("RowsAffected error", "error", err)
		return nil, err
	}
	lastInsertID, err := res.LastInsertId()
	if err != nil {
		slog.Debug("LastInsertId error", "error", err)
		return nil, err
	}
	result := mysql.NewResultReserveResultset(0)
	result.AffectedRows = uint64(affected)
	result.InsertId = uint64(lastInsertID)
	return result, nil
}

// HandleFieldList is called for COM_FIELD_LIST packets
// Note that COM_FIELD_LIST has been deprecated since MySQL 5.7.11
// https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_field_list.html
func (h *Handler) HandleFieldList(table string, fieldWildcard string) ([]*mysql.Field, error) {
	slog.Debug("Received: FieldList", "table", table, "fieldWildcard", fieldWildcard)
	return nil, fmt.Errorf("not supported now")
}

func (h *Handler) HandleStmtPrepare(query string) (int, int, any, error) {
	slog.Debug("Received: StmtPrepare", "query", query)
	if h.db == nil {
		return 0, 0, nil, fmt.Errorf("no database selected")
	}
	stmt, err := h.db.Prepare(query)
	if err != nil {
		return 0, 0, nil, err
	}
	h.stmtsMu.Lock()
	if h.stmts == nil {
		h.stmts = make(map[*sql.Stmt]struct{})
	}
	h.stmts[stmt] = struct{}{}
	h.stmtsMu.Unlock()

	params := strings.Count(query, "?")
	if parsed, err := ha.ParseStatement(context.Background(), query); err == nil {
		params = len(parsed.Parameters())
	}
	columns := 0
	return params, columns, stmt, nil
}

func (h *Handler) HandleStmtExecute(context any, query string, args []any) (*mysql.Result, error) {
	slog.Debug("Received: StmtExecute", "query", query, "args", args, "context", context)
	switch stmt := context.(type) {
	case *sql.Stmt:
		execStmt := stmt
		if h.tx != nil {
			execStmt = h.tx.Stmt(stmt)
			defer execStmt.Close()
		}
		if isSelect(query) {
			rows, err := execStmt.Query(args...)
			if err != nil {
				return nil, err
			}
			resultSet, err := rowsToResultset(rows, true)
			if err != nil {
				return nil, err
			}
			return mysql.NewResult(resultSet), nil
		}
		res, err := execStmt.Exec(args...)
		if err != nil {
			return nil, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		lastInsertID, err := res.LastInsertId()
		if err != nil {
			return nil, err
		}
		result := mysql.NewResultReserveResultset(0)
		result.AffectedRows = uint64(affected)
		result.InsertId = uint64(lastInsertID)
		return result, nil
	default:
		return nil, fmt.Errorf("unknown statement context type")
	}
}

func (h *Handler) HandleStmtClose(context any) error {
	slog.Debug("Received: StmtClose", "context", context)
	switch stmt := context.(type) {
	case *sql.Stmt:
		h.stmtsMu.Lock()
		delete(h.stmts, stmt)
		h.stmtsMu.Unlock()
		return stmt.Close()
	default:
		return fmt.Errorf("unknown statement context type")
	}
}

func (h *Handler) HandleOtherCommand(cmd byte, data []byte) error {
	slog.Warn("Received: OtherCommand", "cmd", cmd, "data", data)
	return mysql.NewError(
		mysql.ER_UNKNOWN_ERROR,
		fmt.Sprintf("command %d is not supported now", cmd),
	)
}

type sqlResult struct {
	affectedRows uint64
	insertId     uint64
}

func (r *sqlResult) LastInsertId() (int64, error) {
	return int64(r.insertId), nil
}

func (r *sqlResult) RowsAffected() (int64, error) {
	return int64(r.affectedRows), nil
}

func (h *Handler) exec(query string) (sql.Result, error) {
	upper := strings.TrimSpace(strings.ToUpper(query))
	if strings.HasPrefix(upper, "BEGIN") || strings.HasPrefix(upper, "START TRANSACTION") {
		if h.tx != nil {
			return nil, fmt.Errorf("transaction already started")
		}
		if h.db == nil {
			return nil, fmt.Errorf("no database selected")
		}
		tx, err := h.db.Begin()
		if err != nil {
			return nil, err
		}
		h.tx = tx
		return &sqlResult{}, nil
	}
	if strings.HasPrefix(upper, "COMMIT") {
		if h.tx == nil {
			return nil, fmt.Errorf("no transaction started")
		}
		err := h.tx.Commit()
		if err != nil {
			return nil, err
		}
		h.tx = nil
		return &sqlResult{}, nil
	}
	if strings.HasPrefix(upper, "ROLLBACK") {
		if h.tx == nil {
			return nil, fmt.Errorf("no transaction started")
		}
		err := h.tx.Rollback()
		if err != nil {
			return nil, err
		}
		h.tx = nil
		return &sqlResult{}, nil
	}

	if h.tx != nil {
		return h.tx.Exec(query)
	}
	if h.db == nil {
		return nil, fmt.Errorf("no database selected")
	}
	resp, err := sqlite.Exec(context.Background(), h.db, query, nil)
	if err != nil {
		return nil, err
	}
	return &sqlResult{
		affectedRows: uint64(resp.RowsAffected),
		insertId:     uint64(resp.LastInsertID),
	}, nil
}

func (h *Handler) query(query string) (*sql.Rows, error) {
	if h.tx != nil {
		return h.tx.Query(query)
	}
	if h.db == nil {
		return nil, fmt.Errorf("no database selected")
	}
	return h.db.Query(query)
}

func rowsToResultset(rows *sql.Rows, binary bool) (*mysql.Resultset, error) {
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	columns := make([]any, len(cols))
	columnPointers := make([]any, len(cols))
	for i := range columns {
		columnPointers[i] = &columns[i]
	}
	vals := make([][]any, 0)
	for rows.Next() {
		if err := rows.Scan(columnPointers...); err != nil {
			return nil, err
		}
		row := make([]any, len(cols))
		for i, c := range columnPointers {
			if c == nil {
				row[i] = nil
				continue
			}
			row[i] = *c.(*any)
		}
		vals = append(vals, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return mysql.BuildSimpleResultset(cols, vals, binary)
}

func isSelect(query string) bool {
	return sqlite.IsQuery(context.Background(), query)
}
