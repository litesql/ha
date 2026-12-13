package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/litesql/go-ha"
)

type transactionRetryDriver struct {
	mu        sync.Mutex
	begins    int
	execs     int
	commits   int
	rollbacks int
	failOnce  bool
}

type transactionRetryConnector struct {
	state *transactionRetryDriver
}

type transactionRetryConn struct {
	state *transactionRetryDriver
}

type transactionRetryTx struct {
	state *transactionRetryDriver
}

func registerTransactionRetryDB(t *testing.T, db *sql.DB, multiwriter bool) {
	t.Helper()
	const id = "transaction-retry-test.db"

	muDBs.Lock()
	if _, exists := dbs[id]; exists {
		muDBs.Unlock()
		t.Fatal("transaction retry test database is already registered")
	}
	dbs[id] = &connectorDB{db: db, multiwriter: multiwriter}
	muDBs.Unlock()

	t.Cleanup(func() {
		muDBs.Lock()
		delete(dbs, id)
		muDBs.Unlock()
	})
}

func (d transactionRetryConnector) Connect(context.Context) (driver.Conn, error) {
	return transactionRetryConn{state: d.state}, nil
}

func (c transactionRetryConnector) Driver() driver.Driver {
	return c.state
}

func (d *transactionRetryDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("unexpected Open call")
}

func (c transactionRetryConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected Prepare call")
}

func (transactionRetryConn) Close() error {
	return nil
}

func (c transactionRetryConn) Begin() (driver.Tx, error) {
	return c.begin()
}

func (c transactionRetryConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return c.begin()
}

func (c transactionRetryConn) begin() (driver.Tx, error) {
	c.state.mu.Lock()
	c.state.begins++
	c.state.mu.Unlock()
	return transactionRetryTx{state: c.state}, nil
}

func (c transactionRetryConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.execs++
	if c.state.failOnce {
		c.state.failOnce = false
		return nil, errors.New("database is locked")
	}
	return driver.RowsAffected(1), nil
}

func (tx transactionRetryTx) Commit() error {
	tx.state.mu.Lock()
	defer tx.state.mu.Unlock()
	tx.state.commits++
	return nil
}

func (tx transactionRetryTx) Rollback() error {
	tx.state.mu.Lock()
	defer tx.state.mu.Unlock()
	tx.state.rollbacks++
	return nil
}

func TestTransactionRetriesBusyForMultiwriter(t *testing.T) {
	state := &transactionRetryDriver{failOnce: true}
	db := sql.OpenDB(transactionRetryConnector{state: state})
	defer db.Close()
	registerTransactionRetryDB(t, db, true)

	responses, err := Transaction(context.Background(), db, []Request{
		{Sql: "INSERT INTO items (id) VALUES (1)"},
	})
	if err != nil {
		t.Fatalf("transaction should succeed after retry: %v", err)
	}
	if len(responses) != 1 {
		t.Fatalf("expected one response, got %d", len(responses))
	}
	if state.begins != 2 || state.execs != 2 || state.commits != 1 || state.rollbacks != 1 {
		t.Fatalf("unexpected transaction attempts: begins=%d execs=%d commits=%d rollbacks=%d",
			state.begins, state.execs, state.commits, state.rollbacks)
	}
}

func TestTransactionDoesNotRetryBusyWithoutMultiwriter(t *testing.T) {
	state := &transactionRetryDriver{failOnce: true}
	db := sql.OpenDB(transactionRetryConnector{state: state})
	defer db.Close()
	registerTransactionRetryDB(t, db, false)

	_, err := Transaction(context.Background(), db, []Request{
		{Sql: "INSERT INTO items (id) VALUES (1)"},
	})
	if err == nil || err.Error() != "database is locked" {
		t.Fatalf("expected the original busy error, got %v", err)
	}
	if state.begins != 1 || state.execs != 1 || state.commits != 0 || state.rollbacks != 1 {
		t.Fatalf("unexpected transaction attempts: begins=%d execs=%d commits=%d rollbacks=%d",
			state.begins, state.execs, state.commits, state.rollbacks)
	}
}

func TestSQLiteBusyDetectionAndMultiwriterDSN(t *testing.T) {
	for _, err := range []error{
		errors.New("SQLITE_BUSY"),
		errors.New("database is locked"),
		fmt.Errorf("wrapped error: %w", errors.New("database is locked")),
	} {
		if !isSQLiteBusyError(err) {
			t.Errorf("expected busy error %q to be detected", err)
		}
	}
	if isSQLiteBusyError(errors.New("constraint failed")) {
		t.Fatal("constraint error should not be retried")
	}

	for _, dsn := range []string{
		"file:/tmp/db.sqlite?vfs=multiwriter",
		"file:/tmp/db.sqlite?mode=rwc&vfs=multiwriter",
	} {
		if !isMultiwriterDSN(dsn) {
			t.Errorf("expected multiwriter DSN %q to be detected", dsn)
		}
	}
	if isMultiwriterDSN("file:/tmp/db.sqlite?vfs=wal") {
		t.Fatal("non-multiwriter DSN should not be detected")
	}
}

func TestBuildCreateDSN(t *testing.T) {
	cfg := LoadConfig{
		Dir:              "/data/dbs",
		DefaultDSNParams: "_journal=WAL",
	}

	t.Run("valid simple name", func(t *testing.T) {
		got, err := BuildCreateDSN("app", cfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := "file:/data/dbs/app.db?_journal=WAL"
		if got != want {
			t.Fatalf("want %q, got %q", want, got)
		}
	})

	t.Run("custom query params preserved", func(t *testing.T) {
		got, err := BuildCreateDSN("app.db?_timeout=5000", cfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := "file:/data/dbs/app.db?_timeout=5000"
		if got != want {
			t.Fatalf("want %q, got %q", want, got)
		}
	})

	t.Run("rejects path traversal", func(t *testing.T) {
		badInputs := []string{
			"../evil.db",
			"../../etc/passwd",
			"foo/../../bar.db",
			"..",
			".",
			"/",
			"",
			"   ",
		}
		for _, in := range badInputs {
			if got, err := BuildCreateDSN(in, cfg); err == nil {
				t.Fatalf("expected error for input %q, got DSN %q", in, got)
			}
		}
	})

	t.Run("requires create-db-dir when not memdb", func(t *testing.T) {
		if _, err := BuildCreateDSN("app.db", LoadConfig{}); err == nil {
			t.Fatal("expected error when Dir is empty and MemDB is false")
		}
	})

	t.Run("memdb enforces leading slash and vfs=memdb", func(t *testing.T) {
		got, err := BuildCreateDSN("app", LoadConfig{MemDB: true})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := "file:/app.db?vfs=memdb"
		if got != want {
			t.Fatalf("want %q, got %q", want, got)
		}

		gotWithParams, err := BuildCreateDSN("app.db?_timeout=5000", LoadConfig{MemDB: true})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantWithParams := "file:/app.db?_timeout=5000&vfs=memdb"
		if gotWithParams != wantWithParams {
			t.Fatalf("want %q, got %q", wantWithParams, gotWithParams)
		}
	})
}

func TestApplyProxiedChangeEscapesIdentifiers(t *testing.T) {
	ctx := context.Background()
	err := Load(ctx, "file:/proxied_escape_test.db?vfs=memdb", LoadConfig{
		MemDB:    true,
		MaxConns: 5,
	})
	if err != nil {
		t.Fatalf("failed to load memdb: %v", err)
	}
	defer Drop(ctx, "proxied_escape_test.db")

	db, err := DB("proxied_escape_test.db")
	if err != nil {
		t.Fatalf("failed to get db: %v", err)
	}

	// Table and column names using SQL reserved keywords ("order", "group", "check")
	_, err = db.ExecContext(ctx, "CREATE TABLE `order` (`id` INT PRIMARY KEY, `group` TEXT, `check` TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %v", err)
	}

	runTx := func(change proxiedChange) {
		t.Helper()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		defer tx.Rollback()
		if err := applyProxiedChange(ctx, tx, change); err != nil {
			t.Fatalf("applyProxiedChange(%s) failed: %v", change.Kind, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit tx: %v", err)
		}
	}

	// INSERT with reserved column names
	runTx(proxiedChange{
		Kind:         "INSERT",
		Table:        "order",
		ColumnNames:  []string{"id", "group", "check"},
		ColumnValues: []any{1, "admin", "ok"},
	})

	// UPDATE with reserved column and key names
	runTx(proxiedChange{
		Kind:         "UPDATE",
		Table:        "order",
		ColumnNames:  []string{"id", "group", "check"},
		ColumnValues: []any{1, "superadmin", "verified"},
		OldKeyNames:  []string{"id", "check"},
		OldKeyValues: []any{1, "ok"},
	})

	var grp string
	if err := db.QueryRowContext(ctx, "SELECT `group` FROM `order` WHERE `id` = 1").Scan(&grp); err != nil {
		t.Fatalf("query after update: %v", err)
	}
	if grp != "superadmin" {
		t.Fatalf("want superadmin, got %q", grp)
	}

	// DELETE with reserved column names
	runTx(proxiedChange{
		Kind:         "DELETE",
		Table:        "order",
		ColumnNames:  []string{"id", "group"},
		ColumnValues: []any{1, "superadmin"},
	})

	// Re-insert and TRUNCATE table with reserved name
	runTx(proxiedChange{
		Kind:         "INSERT",
		Table:        "order",
		ColumnNames:  []string{"id", "group", "check"},
		ColumnValues: []any{2, "guest", nil},
	})
	runTx(proxiedChange{
		Kind:  "TRUNCATE",
		Table: "order",
	})

	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM `order`").Scan(&count); err != nil {
		t.Fatalf("count after truncate: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 rows after truncate, got %d", count)
	}
}

func TestIsQueryAndExecReturningCTEPragma(t *testing.T) {
	ctx := context.Background()
	err := Load(ctx, "file:/query_types_test.db?vfs=memdb", LoadConfig{
		MemDB:    true,
		MaxConns: 5,
	})
	if err != nil {
		t.Fatalf("failed to load memdb: %v", err)
	}
	defer Drop(ctx, "query_types_test.db")

	db, err := DB("query_types_test.db")
	if err != nil {
		t.Fatalf("failed to get db: %v", err)
	}

	if _, err := Exec(ctx, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)", nil); err != nil {
		t.Fatalf("create table: %v", err)
	}

	// INSERT ... RETURNING
	res, err := Exec(ctx, db, "INSERT INTO items (name) VALUES ('book') RETURNING id, name", nil)
	if err != nil {
		t.Fatalf("INSERT RETURNING failed: %v", err)
	}
	if res.NoReturning || len(res.Columns) != 2 || len(res.Rows) != 1 {
		t.Fatalf("unexpected RETURNING response: %+v", res)
	}

	// WITH (CTE) SELECT
	res, err = Exec(ctx, db, "WITH cte AS (SELECT id, name FROM items) SELECT name FROM cte", nil)
	if err != nil {
		t.Fatalf("CTE SELECT failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0] != "book" {
		t.Fatalf("unexpected CTE response: %+v", res)
	}

	// PRAGMA returning rows
	res, err = Exec(ctx, db, "PRAGMA table_info(items)", nil)
	if err != nil {
		t.Fatalf("PRAGMA table_info failed: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("expected 2 columns in table_info, got %d", len(res.Rows))
	}
}

func TestDeserializeInMemoryDB(t *testing.T) {
	ctx := context.Background()
	err := Load(ctx, "file:../../testdata/example.db?vfs=memdb", LoadConfig{
		MemDB:    true,
		MaxConns: 5,
	})
	if err != nil {
		t.Fatalf("failed to load example.db into memdb: %v", err)
	}
	defer Drop(ctx, "example.db")

	db, err := DB("example.db")
	if err != nil {
		t.Fatalf("failed to get example.db: %v", err)
	}

	res, err := Exec(ctx, db, "SELECT name FROM sqlite_schema WHERE type = 'table'", nil)
	if err != nil {
		t.Fatalf("failed to query deserialized db: %v", err)
	}
	if len(res.Rows) == 0 {
		t.Fatal("expected tables in deserialized example.db")
	}

	// Verify all pooled connections share the restored in-memory database and can grow dynamically.
	conns := make([]*sql.Conn, 4)
	for i := range conns {
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("conn %d: %v", i, err)
		}
		defer c.Close()
		conns[i] = c
	}
	for i, c := range conns {
		var tblCount int
		if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table'").Scan(&tblCount); err != nil {
			t.Fatalf("conn %d query schema failed: %v", i, err)
		}
		if tblCount == 0 {
			t.Fatalf("conn %d saw 0 tables in shared memdb", i)
		}
	}
	if _, err := conns[0].ExecContext(ctx, "CREATE TABLE mem_growth (id INTEGER PRIMARY KEY, payload TEXT)"); err != nil {
		t.Fatalf("create table in memdb: %v", err)
	}
	bigPayload := strings.Repeat("Z", 8192)
	for i := range 64 {
		if _, err := conns[i%len(conns)].ExecContext(ctx, "INSERT INTO mem_growth (payload) VALUES (?)", bigPayload); err != nil {
			t.Fatalf("insert %d into memdb failed: %v", i, err)
		}
	}
	var growthCount int
	if err := conns[len(conns)-1].QueryRowContext(ctx, "SELECT COUNT(*) FROM mem_growth").Scan(&growthCount); err != nil {
		t.Fatalf("count mem_growth: %v", err)
	}
	if growthCount != 64 {
		t.Fatalf("want 64 rows across pooled connections, got %d", growthCount)
	}
}

func TestGetArgsNamedWithDollarPrefixAndEmptyKey(t *testing.T) {
	ctx := context.Background()
	err := Load(ctx, "file:/args_test.db?vfs=memdb", LoadConfig{
		MemDB:    true,
		MaxConns: 5,
	})
	if err != nil {
		t.Fatalf("failed to load memdb: %v", err)
	}
	defer Drop(ctx, "args_test.db")

	db, err := DB("args_test.db")
	if err != nil {
		t.Fatalf("failed to get db: %v", err)
	}

	if _, err := Exec(ctx, db, "CREATE TABLE t (id INT, name TEXT)", nil); err != nil {
		t.Fatalf("create table: %v", err)
	}

	// Named parameter prefixed with '$' and an empty key "" should not panic or lose "$name"
	_, err = Exec(ctx, db, "INSERT INTO t (id, name) VALUES (1, $name)", map[string]any{
		"$name": "Alice",
		"":      "ignored",
	})
	if err != nil {
		t.Fatalf("insert with $name failed: %v", err)
	}

	// Positional parameters "$1", "$2"
	res, err := Exec(ctx, db, "SELECT name FROM t WHERE id = $1 AND name = $2", map[string]any{
		"$1": 1,
		"$2": "Alice",
	})
	if err != nil {
		t.Fatalf("select with positional $1, $2 failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0] != "Alice" {
		t.Fatalf("unexpected rows: %+v", res.Rows)
	}
}

func TestResolveDatabaseID(t *testing.T) {
	ctx := context.Background()
	if err := Load(ctx, "file:/resolve_test.db?vfs=memdb", LoadConfig{
		MemDB:    true,
		MaxConns: 5,
	}); err != nil {
		t.Fatalf("failed to load memdb: %v", err)
	}
	defer Drop(ctx, "resolve_test.db")

	for _, input := range []string{"resolve_test.db", "resolve_test", "'resolve_test'", "`resolve_test.db`;", " \"resolve_test\" "} {
		got, ok := ResolveDatabaseID(input)
		if !ok || got != "resolve_test.db" {
			t.Fatalf("ResolveDatabaseID(%q) = (%q, %v), want (\"resolve_test.db\", true)", input, got, ok)
		}
	}

	if _, ok := ResolveDatabaseID("nonexistent"); ok {
		t.Fatal("expected false for nonexistent database")
	}
	if _, ok := ResolveDatabaseID(""); ok {
		t.Fatal("expected false for empty database name")
	}
}

func TestDropResolvesIDAndMemDBReturnsEmptyFilename(t *testing.T) {
	ctx := context.Background()
	if err := Load(ctx, "file:/default_drop_test.db?vfs=memdb", LoadConfig{
		MemDB:    true,
		MaxConns: 5,
	}); err != nil {
		t.Fatalf("failed to load default db: %v", err)
	}
	defer Shutdown()

	if err := Create(ctx, "secondary", LoadConfig{
		MemDB:    true,
		MaxConns: 5,
	}); err != nil {
		t.Fatalf("failed to create secondary db: %v", err)
	}

	// Dropping by name without ".db" and with quotes should resolve "secondary.db" and return empty filename for MemDB
	filename, err := Drop(ctx, "`secondary`;")
	if err != nil {
		t.Fatalf("expected Drop to resolve secondary.db, got error: %v", err)
	}
	if filename != "" {
		t.Fatalf("expected empty filename when dropping in-memory db, got %q", filename)
	}
}

func TestMysqlPositionTrackerReplicaPositionErrorHandling(t *testing.T) {
	ctx := context.Background()
	if err := Load(ctx, "file:/mysql_tracker_test.db?vfs=memdb", LoadConfig{
		MemDB:    true,
		MaxConns: 5,
	}); err != nil {
		t.Fatalf("failed to load memdb: %v", err)
	}
	defer Drop(ctx, "mysql_tracker_test.db")

	db, err := DB("mysql_tracker_test.db")
	if err != nil {
		t.Fatalf("failed to get db: %v", err)
	}
	if _, err := db.ExecContext(ctx, positionTrackerCreateStatement); err != nil {
		t.Fatalf("failed to create tracker table: %v", err)
	}
	if _, err := db.ExecContext(ctx, "REPLACE INTO ha_proxied_tracker(`rowid`, position, server_time) VALUES (1, 'invalid-json', '')"); err != nil {
		t.Fatalf("failed to insert invalid json: %v", err)
	}

	tracker := &mysqlPositionTracker{replicaDB: db}
	if _, err := tracker.ReplicaPosition(ctx); err == nil {
		t.Fatal("expected error for invalid JSON in ha_proxied_tracker, got nil")
	}

	if _, err := db.ExecContext(ctx, `REPLACE INTO ha_proxied_tracker(rowid, position, server_time) VALUES (1, '{"Name":"mysql-bin.000001","Pos":42}', '')`); err != nil {
		t.Fatalf("failed to insert valid json: %v", err)
	}
	pos, err := tracker.ReplicaPosition(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pos != 42 {
		t.Fatalf("want pos 42, got %d", pos)
	}
}

func TestExecSingleWriteRetriesBusyForMultiwriter(t *testing.T) {
	state := &transactionRetryDriver{failOnce: true}
	db := sql.OpenDB(transactionRetryConnector{state: state})
	defer db.Close()
	registerTransactionRetryDB(t, db, true)

	resp, err := Exec(context.Background(), db, "UPDATE items SET name = 'ok' WHERE id = 1", nil)
	if err != nil {
		t.Fatalf("single Exec write should succeed after retry on multiwriter/hctree: %v", err)
	}
	if resp.RowsAffected != 1 {
		t.Fatalf("expected 1 row affected, got %d", resp.RowsAffected)
	}
	if state.begins != 2 || state.execs != 2 || state.commits != 1 {
		t.Fatalf("unexpected attempts: begins=%d execs=%d commits=%d", state.begins, state.execs, state.commits)
	}
}

func TestRemoveDatabaseFilesCleansSidecars(t *testing.T) {
	dir := t.TempDir()
	dbFile := filepath.Join(dir, "app.db")
	sidecars := []string{
		dbFile,
		dbFile + "-wal",
		dbFile + "-shm",
		dbFile + "-pagemap",
		dbFile + "-1",
		dbFile + "-2",
		dbFile + "-127",
		dbFile + "-log-0",
		dbFile + "-log-1",
		dbFile + "-mw",
		dbFile + "-mw-seg001",
		filepath.Join(dir, "app_history.db"),
		filepath.Join(dir, "app_history.db-wal"),
	}
	for _, f := range sidecars {
		if err := os.WriteFile(f, []byte("data"), 0o600); err != nil {
			t.Fatalf("create %s: %v", f, err)
		}
	}
	keepFiles := []string{
		filepath.Join(dir, "other.db"),
		dbFile + "-1.db",
	}
	for _, keepFile := range keepFiles {
		if err := os.WriteFile(keepFile, []byte("keep"), 0o600); err != nil {
			t.Fatalf("create keepFile %s: %v", keepFile, err)
		}
	}

	if err := RemoveDatabaseFiles(dbFile); err != nil {
		t.Fatalf("RemoveDatabaseFiles failed: %v", err)
	}
	for _, f := range sidecars {
		if _, err := os.Stat(f); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %s to be removed, stat err=%v", f, err)
		}
	}
	for _, keepFile := range keepFiles {
		if _, err := os.Stat(keepFile); err != nil {
			t.Fatalf("expected unrelated file %s to remain: %v", keepFile, err)
		}
	}
}

func TestRedactDSN(t *testing.T) {
	cases := []struct {
		in       string
		notInOut string
	}{
		{"postgres://admin:s3cr3tPass@db.internal:5432/prod", "s3cr3tPass"},
		{"root:mySqlPass123@tcp(127.0.0.1:3306)/mydb", "mySqlPass123"},
		{"file:/data/app.db?grpcToken=tok_live_999&_journal=WAL", "tok_live_999"},
	}
	for _, tc := range cases {
		got := RedactDSN(tc.in)
		if strings.Contains(got, tc.notInOut) {
			t.Fatalf("RedactDSN(%q) leaked secret in %q", tc.in, got)
		}
	}
}

func TestApplyProxiedChangeRejectsMismatchedSlices(t *testing.T) {
	ctx := context.Background()
	if err := Load(ctx, "file:/mismatch_test.db?vfs=memdb", LoadConfig{MemDB: true, MaxConns: 2}); err != nil {
		t.Fatalf("load memdb: %v", err)
	}
	defer Drop(ctx, "mismatch_test.db")
	db, _ := DB("mismatch_test.db")
	_, _ = db.ExecContext(ctx, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")

	badChanges := []proxiedChange{
		{Kind: "INSERT", Table: "t", ColumnNames: []string{"id", "v"}, ColumnValues: []any{1}},
		{Kind: "UPDATE", Table: "t", ColumnNames: []string{"id", "v"}, ColumnValues: []any{1, "a"}, OldKeyNames: []string{"id", "v"}, OldKeyValues: []any{1}},
		{Kind: "DELETE", Table: "t", ColumnNames: []string{"id", "v"}, ColumnValues: []any{1}},
	}
	for _, ch := range badChanges {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if err := applyProxiedChange(ctx, tx, ch); err == nil {
			t.Fatalf("expected error for mismatched %s slices, got nil", ch.Kind)
		}
		_ = tx.Rollback()
	}
}

func TestPgPositionTrackerEmptyAndValidLSN(t *testing.T) {
	ctx := context.Background()
	if err := Load(ctx, "file:/pg_tracker_test.db?vfs=memdb", LoadConfig{MemDB: true, MaxConns: 2}); err != nil {
		t.Fatalf("load memdb: %v", err)
	}
	defer Drop(ctx, "pg_tracker_test.db")
	db, _ := DB("pg_tracker_test.db")
	if _, err := db.ExecContext(ctx, positionTrackerCreateStatement); err != nil {
		t.Fatalf("create tracker table: %v", err)
	}

	tracker := &pgPositionTracker{replicaDB: db}
	pos, err := tracker.ReplicaPosition(ctx)
	if err != nil || pos != 0 {
		t.Fatalf("expected (0, nil) on empty tracker, got (%d, %v)", pos, err)
	}

	if _, err := db.ExecContext(ctx, "REPLACE INTO ha_proxied_tracker(rowid, position, server_time) VALUES (1, '0/16B3748', '')"); err != nil {
		t.Fatalf("insert lsn: %v", err)
	}
	pos, err = tracker.ReplicaPosition(ctx)
	if err != nil || pos == 0 {
		t.Fatalf("expected parsed non-zero LSN, got (%d, %v)", pos, err)
	}
}

func TestGetArgsQuestionMarkPositional(t *testing.T) {
	args := getArgs(map[string]any{"?2": "second", "?1": "first"})
	if len(args) != 2 || args[0] != "first" || args[1] != "second" {
		t.Fatalf("unexpected ?N positional args: %#v", args)
	}
}

type recordingPublisher struct {
	mu         sync.Mutex
	seq        uint64
	changeSets []*ha.ChangeSet
}

func (p *recordingPublisher) Publish(_ context.Context, cs *ha.ChangeSet) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq++
	clone := *cs
	clone.Changes = append([]ha.Change(nil), cs.Changes...)
	p.changeSets = append(p.changeSets, &clone)
	return nil
}

func (p *recordingPublisher) Sequence() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.seq
}

func (p *recordingPublisher) snapshot() []*ha.ChangeSet {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*ha.ChangeSet, len(p.changeSets))
	copy(out, p.changeSets)
	return out
}

func TestBackupHCTreeDatabase(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("hctree is only supported on POSIX platforms")
	}

	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hct_backup.db")
	pub := &recordingPublisher{}

	// Use MaxConns: 1 first to ensure the pooled connection used by VACUUM INTO
	// does not emit CDC changesets during backup and cleanly re-enables hooks afterwards.
	err := Load(ctx, "file:"+dbPath+"?hctree=1&_txlock=concurrent&_timeout=5000", LoadConfig{
		MaxConns: 1,
		Options: []ha.Option{
			ha.WithReplicationPublisher(pub),
		},
	})
	if err != nil {
		t.Fatalf("failed to load hctree database: %v", err)
	}
	defer Shutdown()

	if _, err := os.Stat(dbPath + "-pagemap"); err != nil {
		t.Fatalf("expected hctree pagemap sidecar file to exist: %v", err)
	}

	db, err := DB("hct_backup.db")
	if err != nil {
		t.Fatalf("failed to get hctree db: %v", err)
	}
	if !isHCTreeDB(ctx, db) {
		t.Fatal("expected isHCTreeDB to return true for hctree=1 database")
	}

	setupSQL := []string{
		"CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, score INT)",
		"CREATE INDEX idx_items_name ON items(name)",
		"CREATE TABLE kv (k TEXT PRIMARY KEY, v BLOB) WITHOUT ROWID",
		"CREATE VIEW high_scores AS SELECT id, name FROM items WHERE score >= 50",
		"PRAGMA user_version = 77",
	}
	for _, stmt := range setupSQL {
		if _, err := Exec(ctx, db, stmt, nil); err != nil {
			t.Fatalf("setup %q failed: %v", stmt, err)
		}
	}
	for i := 1; i <= 25; i++ {
		if _, err := Exec(ctx, db, "INSERT INTO items (id, name, score) VALUES ($1, $2, $3)", map[string]any{
			"$1": i * 10,
			"$2": fmt.Sprintf("item-%02d", i),
			"$3": i * 4,
		}); err != nil {
			t.Fatalf("insert item %d failed: %v", i, err)
		}
		if _, err := Exec(ctx, db, "INSERT INTO kv (k, v) VALUES ($1, $2)", map[string]any{
			"$1": fmt.Sprintf("k-%02d", i),
			"$2": []byte(fmt.Sprintf("val-%02d", i)),
		}); err != nil {
			t.Fatalf("insert kv %d failed: %v", i, err)
		}
	}

	beforeBackupPubs := len(pub.snapshot())

	var buf bytes.Buffer
	if err := Backup(ctx, db, &buf); err != nil {
		t.Fatalf("Backup of hctree database failed: %v", err)
	}
	data := buf.Bytes()
	const sqliteHeader = "SQLite format 3\x00"
	if len(data) < len(sqliteHeader) || string(data[:len(sqliteHeader)]) != sqliteHeader {
		t.Fatalf("expected downloaded database to have standard SQLite header, got %d bytes", len(data))
	}

	// Verify no leftover temp backup files remain in dir.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "ha-") {
			t.Fatalf("unexpected leftover temp backup file: %s", entry.Name())
		}
	}

	// Verify hooks were disabled during VACUUM INTO and re-enabled afterwards on the same connection.
	if got := len(pub.snapshot()); got != beforeBackupPubs {
		t.Fatalf("expected no replication changesets during Backup, before=%d after=%d", beforeBackupPubs, got)
	}
	if _, err := Exec(ctx, db, "INSERT INTO items (id, name, score) VALUES (999, 'after-backup', 100)", nil); err != nil {
		t.Fatalf("insert after backup failed: %v", err)
	}
	afterInsertPubs := pub.snapshot()
	if len(afterInsertPubs) != beforeBackupPubs+1 {
		t.Fatalf("expected exactly 1 changeset after post-backup insert, got %d (was %d)", len(afterInsertPubs), beforeBackupPubs)
	}
	if len(afterInsertPubs[beforeBackupPubs].Changes) != 1 {
		t.Fatalf("expected 1 row change in post-backup changeset, got %d", len(afterInsertPubs[beforeBackupPubs].Changes))
	}

	// Verify the exported SQLite database passes integrity_check and preserves schema, data, views, and user_version.
	exportedPath := filepath.Join(dir, "exported_stock.db")
	if err := os.WriteFile(exportedPath, data, 0o600); err != nil {
		t.Fatalf("write exported db: %v", err)
	}
	if err := Load(ctx, "file:"+exportedPath, LoadConfig{MaxConns: 2}); err != nil {
		t.Fatalf("failed to load exported SQLite database: %v", err)
	}
	exportedDB, err := DB("exported_stock.db")
	if err != nil {
		t.Fatalf("get exported_stock.db: %v", err)
	}
	if isHCTreeDB(ctx, exportedDB) {
		t.Fatal("expected exported backup database to be standard SQLite, not hctree")
	}
	var integrity string
	if err := exportedDB.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&integrity); err != nil {
		t.Fatalf("integrity_check failed: %v", err)
	}
	if integrity != "ok" {
		t.Fatalf("expected integrity_check 'ok', got %q", integrity)
	}
	var itemCount, kvCount, viewCount, userVer int
	if err := exportedDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM items").Scan(&itemCount); err != nil || itemCount != 25 {
		t.Fatalf("expected 25 items in backup, got %d (err=%v)", itemCount, err)
	}
	if err := exportedDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM kv").Scan(&kvCount); err != nil || kvCount != 25 {
		t.Fatalf("expected 25 kv rows in backup, got %d (err=%v)", kvCount, err)
	}
	if err := exportedDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM high_scores").Scan(&viewCount); err != nil || viewCount != 13 {
		t.Fatalf("expected 13 rows in high_scores view, got %d (err=%v)", viewCount, err)
	}
	if err := exportedDB.QueryRowContext(ctx, "PRAGMA user_version").Scan(&userVer); err != nil || userVer != 77 {
		t.Fatalf("expected user_version 77, got %d (err=%v)", userVer, err)
	}

	// Reopen the existing HC-Tree database WITHOUT hctree=1 in the DSN and test concurrent writes + Backup.
	Shutdown()
	if err := Load(ctx, "file:"+dbPath+"?_txlock=concurrent&_timeout=5000", LoadConfig{
		MaxConns: 16,
	}); err != nil {
		t.Fatalf("reopen existing hctree db without hctree=1 param failed: %v", err)
	}
	reopenedDB, err := DB("hct_backup.db")
	if err != nil {
		t.Fatalf("get reopened hct_backup.db: %v", err)
	}
	if !isHCTreeDB(ctx, reopenedDB) {
		t.Fatal("expected reopened existing hctree database to be detected as hctree")
	}

	var stopWriters atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; !stopWriters.Load(); iter++ {
				id := 10_000 + worker*10_000 + iter
				_, wErr := Exec(ctx, reopenedDB, "INSERT INTO items (id, name, score) VALUES ($1, $2, $3)", map[string]any{
					"$1": id,
					"$2": "concurrent",
					"$3": worker,
				})
				if wErr != nil {
					errCh <- wErr
					return
				}
			}
		}(w)
	}

	for range 3 {
		var concurrentBuf bytes.Buffer
		if err := Backup(ctx, reopenedDB, &concurrentBuf); err != nil {
			stopWriters.Store(true)
			wg.Wait()
			t.Fatalf("concurrent Backup on hctree failed: %v", err)
		}
		if !bytes.HasPrefix(concurrentBuf.Bytes(), []byte(sqliteHeader)) {
			stopWriters.Store(true)
			wg.Wait()
			t.Fatal("concurrent Backup output missing SQLite header")
		}
	}
	stopWriters.Store(true)
	wg.Wait()
	close(errCh)
	for wErr := range errCh {
		t.Fatalf("concurrent writer failed during Backup: %v", wErr)
	}
}

func TestConvertStockSQLiteToHCTreeOnLoad(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("hctree is only supported on POSIX platforms")
	}

	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "migrated.db")

	// 1. Create and populate a stock SQLite WAL database.
	if err := Load(ctx, "file:"+dbPath+"?_journal=WAL&_pragma=journal_mode(WAL)", LoadConfig{MaxConns: 2}); err != nil {
		t.Fatalf("load stock db: %v", err)
	}
	stockDB, err := DB("migrated.db")
	if err != nil {
		t.Fatalf("get stock db: %v", err)
	}
	if isHCTreeDB(ctx, stockDB) {
		t.Fatal("expected initial database to be stock SQLite, not HC-Tree")
	}
	for _, stmt := range []string{
		"CREATE TABLE accounts (id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT NOT NULL, balance INT NOT NULL)",
		"CREATE INDEX idx_accounts_owner ON accounts(owner)",
		"CREATE TABLE settings (k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID",
		"CREATE TABLE audit (id INTEGER PRIMARY KEY, msg TEXT)",
		"CREATE VIEW rich_accounts AS SELECT id, owner FROM accounts WHERE balance >= 500",
		"CREATE TRIGGER tr_acc_audit AFTER INSERT ON accounts BEGIN INSERT INTO audit(msg) VALUES (NEW.owner); END",
		"PRAGMA user_version = 88",
		"INSERT INTO accounts (owner, balance) VALUES ('Ada', 900), ('Grace', 400), ('Linus', 750)",
		"INSERT INTO settings (k, v) VALUES ('mode', 'prod')",
	} {
		if _, err := stockDB.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("stock setup %q failed: %v", stmt, err)
		}
	}
	Shutdown()

	// 2. Reopen the existing stock SQLite file with hctree=1 and custom 1024-byte page_size.
	dsn := "file:" + dbPath + "?hctree=1&_page_size=1024&_pragma=page_size(1024)&_timeout=5000"
	if err := Load(ctx, dsn, LoadConfig{MaxConns: 16}); err != nil {
		t.Fatalf("load and convert stock db to hctree: %v", err)
	}
	defer Shutdown()

	if _, err := os.Stat(dbPath + "-pagemap"); err != nil {
		t.Fatalf("expected -pagemap sidecar after conversion: %v", err)
	}
	for _, stale := range []string{dbPath + "-wal", dbPath + "-shm"} {
		if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected stale WAL sidecar %s to be removed, stat err=%v", stale, err)
		}
	}
	hdr, err := readFileHeader(dbPath, 32)
	if err != nil {
		t.Fatalf("read converted header: %v", err)
	}
	if !strings.HasPrefix(string(hdr), "Hctree database version ") {
		t.Fatalf("expected Hctree header, got %q", string(hdr))
	}

	hctDB, err := DB("migrated.db")
	if err != nil {
		t.Fatalf("get converted db: %v", err)
	}
	if !isHCTreeDB(ctx, hctDB) {
		t.Fatal("expected converted database to be detected as HC-Tree")
	}

	var pageSize, accCount, richCount, auditCount, userVer int
	var modeVal string
	if err := hctDB.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil || pageSize != 1024 {
		t.Fatalf("expected page_size 1024, got %d (err=%v)", pageSize, err)
	}
	if err := hctDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM accounts").Scan(&accCount); err != nil || accCount != 3 {
		t.Fatalf("expected 3 accounts, got %d (err=%v)", accCount, err)
	}
	if err := hctDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM rich_accounts").Scan(&richCount); err != nil || richCount != 2 {
		t.Fatalf("expected 2 rich_accounts, got %d (err=%v)", richCount, err)
	}
	if err := hctDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM audit").Scan(&auditCount); err != nil || auditCount != 3 {
		t.Fatalf("expected 3 audit rows, got %d (err=%v)", auditCount, err)
	}
	if err := hctDB.QueryRowContext(ctx, "SELECT v FROM settings WHERE k = 'mode'").Scan(&modeVal); err != nil || modeVal != "prod" {
		t.Fatalf("expected settings mode='prod', got %q (err=%v)", modeVal, err)
	}
	if err := hctDB.QueryRowContext(ctx, "PRAGMA user_version").Scan(&userVer); err != nil || userVer != 88 {
		t.Fatalf("expected user_version 88, got %d (err=%v)", userVer, err)
	}

	// Verify trigger and concurrent writes work on the converted HC-Tree database.
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 5 {
				if _, err := Exec(ctx, hctDB, "INSERT INTO accounts (owner, balance) VALUES ($1, $2)", map[string]any{
					"$1": fmt.Sprintf("w%d-%d", worker, i),
					"$2": 600,
				}); err != nil {
					t.Errorf("concurrent insert failed: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if err := hctDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM audit").Scan(&auditCount); err != nil || auditCount != 23 {
		t.Fatalf("expected 23 audit rows after concurrent inserts, got %d (err=%v)", auditCount, err)
	}
}

func TestPreloadAndEmptyPlaceholderToHCTree(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("hctree is only supported on POSIX platforms")
	}

	ctx := context.Background()
	dir := t.TempDir()
	seedPath := filepath.Join(dir, "seed.db")

	if err := Load(ctx, "file:"+seedPath, LoadConfig{MaxConns: 1}); err != nil {
		t.Fatalf("create seed db: %v", err)
	}
	seedDB, _ := DB("seed.db")
	if _, err := seedDB.ExecContext(ctx, "CREATE TABLE kv (k INT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES (1, 'seed-one'), (2, 'seed-two');"); err != nil {
		t.Fatalf("populate seed db: %v", err)
	}
	Shutdown()

	// Make seed file read-only to verify read-only fallback during VACUUM INTO conversion.
	if err := os.Chmod(seedPath, 0o444); err != nil {
		t.Fatalf("chmod seed: %v", err)
	}

	destPath := filepath.Join(dir, "preloaded_hct.db")
	if err := Load(ctx, "file:"+destPath+"?hctree=1", LoadConfig{
		PreloadFile: seedPath,
		MaxConns:    4,
	}); err != nil {
		t.Fatalf("load preloaded hctree: %v", err)
	}
	destDB, err := DB("preloaded_hct.db")
	if err != nil {
		t.Fatalf("get preloaded_hct.db: %v", err)
	}
	if !isHCTreeDB(ctx, destDB) {
		t.Fatal("expected preloaded database to be HC-Tree")
	}
	var count int
	if err := destDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM kv").Scan(&count); err != nil || count != 2 {
		t.Fatalf("expected 2 rows in preloaded hctree db, got %d (err=%v)", count, err)
	}
	// Original seed file must remain stock SQLite.
	seedHdr, err := readFileHeader(seedPath, 16)
	if err != nil || string(seedHdr) != "SQLite format 3\x00" {
		t.Fatalf("expected seed.db to remain stock SQLite, got %q (err=%v)", string(seedHdr), err)
	}

	// Empty 0-byte file opened with hctree=1 should initialize as HC-Tree.
	emptyPath := filepath.Join(dir, "empty_placeholder.db")
	if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
		t.Fatalf("create empty file: %v", err)
	}
	if err := Load(ctx, "file:"+emptyPath+"?hctree=1", LoadConfig{MaxConns: 2}); err != nil {
		t.Fatalf("load empty placeholder with hctree=1: %v", err)
	}
	defer Shutdown()
	emptyDB, err := DB("empty_placeholder.db")
	if err != nil {
		t.Fatalf("get empty_placeholder.db: %v", err)
	}
	if !isHCTreeDB(ctx, emptyDB) {
		t.Fatal("expected 0-byte placeholder opened with hctree=1 to become HC-Tree")
	}
}
