package postgresql

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	wire "github.com/jeroenrinzema/psql-wire"
	"github.com/jeroenrinzema/psql-wire/codes"
	psqlerr "github.com/jeroenrinzema/psql-wire/errors"
	"github.com/litesql/go-ha"
	haconnect "github.com/litesql/go-ha/connect"

	"github.com/litesql/ha/internal/sqlite"
)

const (
	transactionAttribute = "tx"
	databaseIDAttribute  = "dbID"
)

type Config struct {
	User       string
	Pass       string
	TLSCert    string
	TLSKey     string
	CreateOpts sqlite.LoadConfig
}

const columnWidth = 256

type Server struct {
	*wire.Server
}

func NewServer(cfg Config) (*Server, error) {
	var server Server
	opts := []wire.OptionFn{
		wire.Version("17.0"),
		wire.SessionMiddleware(server.session),
		wire.TerminateConn(server.terminateConn),
		wire.Logger(slog.Default()),
		wire.SessionAuthStrategy(
			wire.ClearTextPassword(func(ctx context.Context, database, username, password string) (context.Context, bool, error) {
				userMatch := subtle.ConstantTimeCompare([]byte(username), []byte(cfg.User)) == 1
				passMatch := subtle.ConstantTimeCompare([]byte(password), []byte(cfg.Pass)) == 1
				if userMatch && passMatch {
					slog.InfoContext(ctx, "pg-wire: authenticated", "database", database, "user", username, "remote", wire.RemoteAddress(ctx))
					return ctx, true, nil
				}
				return ctx, false, nil
			})),
	}

	if cfg.TLSCert != "" && cfg.TLSKey != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
		if err != nil {
			return nil, err
		}
		config := &tls.Config{Certificates: []tls.Certificate{cert}}
		opts = append(opts, wire.TLSConfig(config))
	}

	wireServer, err := wire.NewServer(parseFn(cfg.CreateOpts), opts...)
	if err != nil {
		return nil, err
	}

	server.Server = wireServer
	return &server, nil
}

func (s *Server) ListenAndServe(port int) error {
	return s.Server.ListenAndServe(fmt.Sprintf(":%d", port))
}

func (s *Server) Serve(l net.Listener) error {
	return s.Server.Serve(l)
}

func (s *Server) Close() error {
	return s.Server.Close()
}

func (s *Server) session(ctx context.Context) (context.Context, error) {
	slog.InfoContext(ctx, "pg-wire: new session established", "remote", wire.RemoteAddress(ctx))
	return ctx, nil
}

func (s *Server) terminateConn(ctx context.Context) error {
	rollback(ctx)
	slog.InfoContext(ctx, "pg-wire: session terminated", "remote", wire.RemoteAddress(ctx))
	return nil
}

var reSetDatabase = regexp.MustCompile(`(?i)^SET\s+DATABASE\s*(=|TO)\s*([^;\s]+)`)
var reUndo = regexp.MustCompile(`(?i)^UNDO(\s|E|T)\s*([^;\s]+)`)

func parseFn(createDatabaseOptions sqlite.LoadConfig) wire.ParseFn {
	return func(ctx context.Context, sql wire.Query) (wire.PreparedStatements, error) {
		slog.DebugContext(ctx, "pg-wire: query received", "remote", wire.RemoteAddress(ctx), "sql", sql)
		trimmedQuery := strings.TrimSpace(sql.Query)
		upper := strings.ToUpper(trimmedQuery)
		if strings.HasPrefix(upper, "-- PING") {
			return wire.Prepared(wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				return writer.Complete("pong")
			})), nil
		}

		var dbID string
		if id, ok := wire.GetAttribute(ctx, databaseIDAttribute); ok {
			dbID = id.(string)
		} else if params := wire.ClientParameters(ctx); params != nil {
			if resolvedID, ok := sqlite.ResolveDatabaseID(string(params["database"])); ok {
				dbID = resolvedID
				wire.SetAttribute(ctx, databaseIDAttribute, dbID)
			}
		}

		cleanUpper := strings.TrimSpace(strings.ReplaceAll(upper, ";", ""))
		if cleanUpper == "SHOW DATABASES" {
			handle := func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				var count int
				for _, id := range sqlite.Databases() {
					count++
					status := "0"
					if id == dbID {
						status = "1"
					}
					writer.Row([]any{id, status})
				}
				return writer.Complete(fmt.Sprintf("SELECT %d", count))
			}

			return wire.Prepared(wire.NewStatement(handle,
				wire.WithColumns(wire.Columns{
					wire.Column{
						Table: 0,
						Name:  "database",
						Oid:   pgtype.TextOID,
						Width: columnWidth,
					},
					wire.Column{
						Table: 0,
						Name:  "active",
						Oid:   pgtype.TextOID,
						Width: columnWidth,
					},
				}))), nil
		}

		if cleanUpper == "UNSET DATABASE" {
			rollback(ctx)
			wire.SetAttribute(ctx, databaseIDAttribute, "")
			return wire.Prepared(wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				return writer.Complete("OK")
			})), nil
		}

		if strings.HasPrefix(upper, "SET ") {
			if match := reSetDatabase.FindStringSubmatch(trimmedQuery); len(match) == 3 {
				targetDB := match[2]
				if resolvedID, ok := sqlite.ResolveDatabaseID(targetDB); ok {
					rollback(ctx)
					wire.SetAttribute(ctx, databaseIDAttribute, resolvedID)
					return wire.Prepared(wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
						return writer.Complete("OK, " + resolvedID)
					})), nil
				}
				return nil, fmt.Errorf("database %q not found", targetDB)
			}
			return wire.Prepared(wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				return writer.Complete("ignored")
			})), nil
		}

		if strings.HasPrefix(upper, "CREATE DATABASE ") {
			rawDSN := strings.TrimSpace(trimmedQuery[16:])
			if err := sqlite.Create(ctx, rawDSN, createDatabaseOptions); err != nil {
				return nil, err
			}
			return wire.Prepared(wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				return writer.Complete("DATABASE CREATED")
			})), nil
		} else if strings.HasPrefix(upper, "DROP DATABASE ") {
			id := strings.TrimSpace(trimmedQuery[14:])
			id = strings.TrimRight(id, "; \t\r\n")
			id = strings.Trim(id, "`'\"")

			dbfile, err := sqlite.Drop(ctx, id)
			if err != nil {
				return nil, err
			}
			if dbfile != "" {
				if err := sqlite.RemoveDatabaseFiles(dbfile); err != nil {
					return nil, fmt.Errorf("failed to remove database file: %v", err)
				}
			}
			return wire.Prepared(wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				return writer.Complete("OK")
			})), nil
		}

		if strings.HasPrefix(upper, "UNDO") {
			c, err := sqlite.Connector(dbID)
			if err != nil {
				return nil, fmt.Errorf("database %q not found", dbID)
			}

			reUndoMatch := reUndo.FindStringSubmatch(trimmedQuery)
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
				err = c.UndoByTime(ctx, duration, undoType, nil)
				if err != nil {
					return nil, fmt.Errorf("undo failed: %v", err)
				}
				return wire.Prepared(wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
					return writer.Complete(fmt.Sprintf("undone transactions in the last %s", duration))
				})), nil
			}
			if seq < 0 {
				return nil, fmt.Errorf("sequence must be a non-negative integer")
			}

			err = c.UndoBySeq(ctx, uint64(seq), undoType, nil)
			if err != nil {
				return nil, fmt.Errorf("undo failed: %v", err)
			}
			return wire.Prepared(wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				if seq == 0 {
					return writer.Complete("undone the last transaction")
				}
				return writer.Complete(fmt.Sprintf("undone transactions until sequence %d", seq))
			})), nil
		}

		if strings.HasPrefix(upper, "HISTORY ") {
			c, err := sqlite.Connector(dbID)
			if err != nil {
				return nil, fmt.Errorf("database %q not found", dbID)
			}
			param := strings.TrimSpace(trimmedQuery[8:])
			param = strings.TrimRight(param, "; \t\r\n")
			param = strings.Trim(param, "`'\"")
			seq, err := strconv.Atoi(param)
			var items []haconnect.HistoryItem
			if err != nil {
				duration, err := time.ParseDuration(param)
				if err != nil {
					return nil, fmt.Errorf("invalid history argument: %v", err)
				}
				if duration <= 0 {
					return nil, fmt.Errorf("duration must be greater than 0")
				}
				items, err = c.HistoryByTime(ctx, duration)
				if err != nil {
					return nil, fmt.Errorf("history retrieval failed: %v", err)
				}
			} else {
				if seq < 0 {
					return nil, fmt.Errorf("sequence must be a non-negative integer")
				}

				items, err = c.HistoryBySeq(ctx, uint64(seq))
				if err != nil {
					return nil, fmt.Errorf("history retrieval failed: %v", err)
				}
			}
			columns := []wire.Column{
				{
					Table: 0,
					Name:  "seq",
					Oid:   pgtype.Int8OID,
					Width: columnWidth,
				},
				{
					Table: 0,
					Name:  "sql",
					Oid:   pgtype.TextOID,
					Width: columnWidth,
				},
				{
					Table: 0,
					Name:  "timestamp",
					Oid:   pgtype.TimestamptzOID,
					Width: columnWidth,
				},
			}
			handle := func(_ context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				for _, row := range items {
					sqls := strings.Join(row.SQL, ";\n")
					timestamp := time.Unix(0, row.Timestamp).Format(time.RFC3339Nano)
					err := writer.Row([]any{row.Seq, sqls, timestamp})
					if err != nil {
						slog.ErrorContext(ctx, "pg-wire: write row", "error", err)
						return err
					}
				}
				err := writer.Complete(fmt.Sprintf("SELECT %d", len(items)))
				if err != nil {
					slog.ErrorContext(ctx, "pg-wire: write history data", "error", err)
					return err
				}
				return nil
			}
			return wire.Prepared(wire.NewStatement(handle, wire.WithColumns(columns))), nil
		}

		db, err := sqlite.DB(dbID)
		if err != nil {
			return nil, err
		}

		stmt, err := ha.ParseStatement(ctx, sql.Query)
		if err != nil {
			return nil, psqlerr.WithCode(err, codes.SyntaxErrorOrAccessRuleViolation)
		}

		switch {
		case stmt.Begin():
			return wire.Prepared(wire.NewStatement(func(ctxHandler context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				if err := begin(ctxHandler, db); err != nil {
					return err
				}
				return writer.Complete("BEGIN")
			})), nil
		case stmt.Commit():
			return wire.Prepared(wire.NewStatement(func(ctxHandler context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				if err := commit(ctxHandler); err != nil {
					return err
				}
				return writer.Complete("COMMIT")
			})), nil
		case stmt.Rollback():
			return wire.Prepared(wire.NewStatement(func(ctxHandler context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				if err := rollback(ctxHandler); err != nil {
					return err
				}
				return writer.Complete("ROLLBACK")
			})), nil
		}
		return handler(ctx, stmt, db)
	}
}

type execerQuerier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func resolveExecerQuerier(ctxHandle, ctxParse context.Context, db *sql.DB) execerQuerier {
	if tx, ok := wire.GetAttribute(ctxHandle, transactionAttribute); ok && tx != nil {
		return tx.(*sql.Tx)
	}
	if tx, ok := wire.GetAttribute(ctxParse, transactionAttribute); ok && tx != nil {
		return tx.(*sql.Tx)
	}
	return db
}

func completeNoReturning(writer wire.DataWriter, stmt *ha.Statement, rowsAffected int64) error {
	switch {
	case stmt.IsInsert():
		return writer.Complete(fmt.Sprintf("INSERT 0 %d", rowsAffected))
	case stmt.IsDelete():
		return writer.Complete(fmt.Sprintf("DELETE %d", rowsAffected))
	case stmt.IsUpdate():
		return writer.Complete(fmt.Sprintf("UPDATE %d", rowsAffected))
	case stmt.Type() != ha.TypeOther:
		return writer.Complete(stmt.Type())
	default:
		return writer.Empty()
	}
}

func containsWildcardColumn(cols []string) bool {
	for _, col := range cols {
		if strings.Contains(col, "*") {
			return true
		}
	}
	return false
}

func handler(ctx context.Context, stmt *ha.Statement, db *sql.DB) (wire.PreparedStatements, error) {
	if len(stmt.Parameters()) > 0 {
		return handlerPrepared(ctx, stmt, db)
	}

	// Non-returning DML and DDL statements have no result columns; execute them
	// during the Execute phase rather than prematurely during Parse.
	if !sqlite.IsQuery(ctx, stmt.Source()) {
		handle := func(ctxHandle context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
			eq := resolveExecerQuerier(ctxHandle, ctx, db)
			resp, err := sqlite.Exec(ctxHandle, eq, stmt.Source(), nil)
			if err != nil {
				return err
			}
			return completeNoReturning(writer, stmt, resp.RowsAffected)
		}
		return wire.Prepared(wire.NewStatement(handle)), nil
	}

	// SELECT queries with explicit column list can also defer execution to Execute.
	if !stmt.HasReturning() {
		if cols := stmt.Columns(); len(cols) > 0 && !containsWildcardColumn(cols) {
			columns := make([]wire.Column, len(cols))
			for i, col := range cols {
				columns[i] = wire.Column{
					Table: 0,
					Name:  col,
					Oid:   pgtype.TextOID,
					Width: columnWidth,
				}
			}
			handle := func(ctxHandle context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				eq := resolveExecerQuerier(ctxHandle, ctx, db)
				resp, err := sqlite.Exec(ctxHandle, eq, stmt.Source(), nil)
				if err != nil {
					return err
				}
				if resp.NoReturning {
					return completeNoReturning(writer, stmt, resp.RowsAffected)
				}
				for _, row := range resp.Rows {
					if err := writeRow(writer, row); err != nil {
						slog.ErrorContext(ctxHandle, "pg-wire: write row", "error", err)
						return err
					}
				}
				if err := writer.Complete(fmt.Sprintf("SELECT %d", len(resp.Rows))); err != nil {
					slog.ErrorContext(ctxHandle, "pg-wire: write data", "error", err, "query", stmt.Source())
					return err
				}
				return nil
			}
			return wire.Prepared(wire.NewStatement(handle, wire.WithColumns(columns))), nil
		}
	}

	eq := resolveExecerQuerier(ctx, ctx, db)
	if eq == nil {
		return nil, errors.New("database connection is nil")
	}

	// For non-mutating queries with dynamic columns (e.g. SELECT *, SELECT count(*), PRAGMA),
	// inspect column names at Parse time and execute fresh on every Execute call.
	if !stmt.HasReturning() {
		rows, err := eq.QueryContext(ctx, stmt.Source())
		if err != nil {
			return nil, err
		}
		colNames, colErr := rows.Columns()
		_ = rows.Close()
		if colErr != nil {
			return nil, colErr
		}
		if len(colNames) == 0 {
			handle := func(ctxHandle context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
				execTarget := resolveExecerQuerier(ctxHandle, ctx, db)
				resp, err := sqlite.Exec(ctxHandle, execTarget, stmt.Source(), nil)
				if err != nil {
					return err
				}
				return completeNoReturning(writer, stmt, resp.RowsAffected)
			}
			return wire.Prepared(wire.NewStatement(handle)), nil
		}
		columns := make([]wire.Column, len(colNames))
		for i, col := range colNames {
			columns[i] = wire.Column{
				Table: 0,
				Name:  col,
				Oid:   pgtype.TextOID,
				Width: columnWidth,
			}
		}
		handle := func(ctxHandle context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
			execTarget := resolveExecerQuerier(ctxHandle, ctx, db)
			resp, err := sqlite.Exec(ctxHandle, execTarget, stmt.Source(), nil)
			if err != nil {
				return err
			}
			for _, row := range resp.Rows {
				if err := writeRow(writer, row); err != nil {
					slog.ErrorContext(ctxHandle, "pg-wire: write row", "error", err)
					return err
				}
			}
			if err := writer.Complete(fmt.Sprintf("SELECT %d", len(resp.Rows))); err != nil {
				slog.ErrorContext(ctxHandle, "pg-wire: write data", "error", err, "query", stmt.Source())
				return err
			}
			return nil
		}
		return wire.Prepared(wire.NewStatement(handle, wire.WithColumns(columns))), nil
	}

	resp, err := sqlite.Exec(ctx, eq, stmt.Source(), nil)
	if err != nil {
		return nil, err
	}

	if resp.NoReturning {
		return wire.Prepared(wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
			return completeNoReturning(writer, stmt, resp.RowsAffected)
		})), nil
	}

	columns := make([]wire.Column, len(resp.Columns))
	for i, col := range resp.Columns {
		columns[i] = wire.Column{
			Table: 0,
			Name:  col,
			Oid:   pgtype.TextOID,
			Width: columnWidth,
		}
	}

	var usedInitial atomic.Bool
	handle := func(ctxHandle context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
		curResp := resp
		if usedInitial.Swap(true) {
			execTarget := resolveExecerQuerier(ctxHandle, ctx, db)
			var execErr error
			curResp, execErr = sqlite.Exec(ctxHandle, execTarget, stmt.Source(), nil)
			if execErr != nil {
				return execErr
			}
		}
		for _, row := range curResp.Rows {
			err := writeRow(writer, row)
			if err != nil {
				slog.ErrorContext(ctxHandle, "pg-wire: write row", "error", err)
				return err
			}
		}
		err := writer.Complete(fmt.Sprintf("SELECT %d", len(curResp.Rows)))
		if err != nil {
			slog.ErrorContext(ctxHandle, "pg-wire: write data", "error", err, "query", stmt.Source())
			return err
		}
		return nil
	}
	return wire.Prepared(wire.NewStatement(handle, wire.WithColumns(columns))), nil
}

func handlerPrepared(ctx context.Context, stmt *ha.Statement, db *sql.DB) (wire.PreparedStatements, error) {
	bindParameters := stmt.Parameters()
	parameters := make([]uint32, len(bindParameters))
	for i := range parameters {
		parameters[i] = 0
	}
	options := []wire.PreparedOptionFn{wire.WithParameters(parameters)}

	cols := stmt.Columns()
	if len(cols) > 0 {
		columns := make([]wire.Column, len(cols))
		for i, col := range cols {
			if strings.Contains(col, "*") {
				return nil, psqlerr.WithCode(errors.New("cannot use '*' in prepared statements, please specify column names"), codes.SyntaxErrorOrAccessRuleViolation)
			}
			columns[i] = wire.Column{
				Table: 0,
				Name:  col,
				Oid:   pgtype.TextOID,
				Width: columnWidth,
			}
		}
		options = append(options, wire.WithColumns(columns))
	}
	handle := func(ctxHandle context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
		eq := resolveExecerQuerier(ctxHandle, ctx, db)
		params := make(map[string]any, len(parameters))
		for i, p := range parameters {
			if i >= len(bindParameters) {
				break
			}
			if p.Value() == nil {
				params[bindParameters[i]] = nil
				continue
			}
			if p.Format() == wire.TextFormat {
				value, err := p.Scan(pgtype.TextOID)
				if err != nil {
					slog.ErrorContext(ctxHandle, "pg-wire: parameter scan", "error", err)
					return err
				}
				params[bindParameters[i]] = value
			} else {
				params[bindParameters[i]] = p.Value()
			}
		}
		resp, err := sqlite.Exec(ctxHandle, eq, stmt.Source(), params)
		if err != nil {
			slog.ErrorContext(ctxHandle, "pg-wire: local exec", "error", err, "query", stmt.Source())
			return err
		}

		if resp.NoReturning {
			return completeNoReturning(writer, stmt, resp.RowsAffected)
		}

		for _, row := range resp.Rows {
			err := writeRow(writer, row)
			if err != nil {
				slog.ErrorContext(ctx, "pg-wire: write row", "error", err)
				return err
			}
		}
		err = writer.Complete(fmt.Sprintf("SELECT %d", len(resp.Rows)))
		if err != nil {
			slog.ErrorContext(ctx, "pg-wire: write data", "error", err)
			return err
		}
		return nil
	}

	return wire.Prepared(wire.NewStatement(handle, options...)), nil
}

func begin(ctx context.Context, db *sql.DB) error {
	existsTx, ok := wire.GetAttribute(ctx, transactionAttribute)
	if ok && existsTx != nil {
		return nil
	}
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
		ReadOnly:  false,
	})
	if err != nil {
		return err
	}
	wire.SetAttribute(ctx, transactionAttribute, tx)
	return nil
}

func commit(ctx context.Context) error {
	txContext, ok := wire.GetAttribute(ctx, transactionAttribute)
	if ok && txContext != nil {
		tx := txContext.(*sql.Tx)
		wire.SetAttribute(ctx, transactionAttribute, nil)
		err := tx.Commit()
		if err != nil {
			return err
		}
	}
	return nil
}

func rollback(ctx context.Context) error {
	txContext, ok := wire.GetAttribute(ctx, transactionAttribute)
	if ok && txContext != nil {
		tx := txContext.(*sql.Tx)
		wire.SetAttribute(ctx, transactionAttribute, nil)
		err := tx.Rollback()
		if err != nil {
			return err
		}
	}
	return nil
}

func writeRow(writer wire.DataWriter, row []any) error {
	strs := make([]any, len(row))
	for i, v := range row {
		if v == nil {
			strs[i] = nil
			continue
		}
		if ptr, ok := v.(*any); ok {
			if ptr == nil || *ptr == nil {
				strs[i] = nil
				continue
			}
			v = *ptr
		}
		switch val := v.(type) {
		case []byte:
			strs[i] = string(val)
		default:
			strs[i] = fmt.Sprintf("%v", val)
		}
	}
	return writer.Row(strs)
}
