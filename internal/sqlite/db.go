package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/go-mysql-org/go-mysql/driver"
	_ "github.com/jackc/pgx/v5/stdlib"
	debeziumsink "github.com/litesql/debezium-sink/consumer"
	"github.com/litesql/go-ha"
	mysqlreplication "github.com/litesql/mysql/replication"
	pgreplication "github.com/litesql/postgresql/replication"
	_ "github.com/microsoft/go-mssqldb"
	"github.com/nats-io/nats.go/jetstream"
	_ "github.com/sijms/go-ora/v2"
	"github.com/twmb/franz-go/pkg/kgo"
)

type connectorDB struct {
	db          *sql.DB
	connector   *ha.Connector
	proxiedDB   *sql.DB
	filename    string
	memDB       bool
	multiwriter bool
}

type stoppableSubscription interface {
	Stop()
}

type baseProxiedPositionTracker interface {
	ha.ProxiedPositionProvider
	SetReplicaDB(*sql.DB)
}

var (
	ErrDatabaseNotFound = errors.New("database not found")

	dbs                 = make(map[string]*connectorDB)
	proxiedSubscription = make(map[string]stoppableSubscription)
	proxiedErrors       = make(map[string]error)
	muDBs               sync.RWMutex
)

var (
	reDateTime     = regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}`)
	reSafeDateTime = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}Z`)
	reMySQLAuth    = regexp.MustCompile(`^([^:@/]+):([^@]+)@((?:tcp|unix)\([^)]*\)/.*)`)
)

type LoadConfig struct {
	Dir                string
	MemDB              bool
	PreloadFile        string
	DefaultDSNParams   string
	FromLatestSnapshot bool
	DeliverPolicy      string
	MaxConns           int
	Extensions         []string
	ProxiedDBConfig    ProxiedDBConfig
	Options            []ha.Option
}

type ProxiedDBConfig struct {
	PgDSN             string
	PgPublicationName string
	PgSlotName        string

	MysqlDSN        string
	MysqlInclude    string
	MysqlExclude    string
	MysqlID         string
	MysqlDumpBin    string
	MysqlDumpDB     string
	MysqlDumpTables []string

	DebeziumBroker    string
	DebeziumGroup     string
	DebeziumTopics    []string
	DebeziumSourceDSN string

	LocalDB         string
	UseSchema       bool
	DisableRedirect bool
	ReadYourWrites  bool
}

const positionTrackerCreateStatement = `CREATE TABLE IF NOT EXISTS ha_proxied_tracker(
				position TEXT,
				server_time,
				CHECK (rowid = 1)
			)`

func Load(ctx context.Context, dsn string, cfg LoadConfig) error {
	muDBs.Lock()
	defer muDBs.Unlock()
	defaultDB := false
	if len(dbs) == 0 {
		defaultDB = true
	}
	id := IdFromDSN(dsn)
	if _, exists := dbs[id]; exists {
		return fmt.Errorf("database with id %q already added", id)
	}
	options := slices.Clone(cfg.Options)

	var (
		proxiedPositionProvider baseProxiedPositionTracker
		proxiedDB               *sql.DB
		connector               *ha.Connector
		db                      *sql.DB
		loaded                  bool
	)
	defer func() {
		if !loaded {
			if sub, ok := proxiedSubscription[id]; ok && sub != nil {
				sub.Stop()
				delete(proxiedSubscription, id)
			}
			delete(proxiedErrors, id)
			if connector != nil {
				connector.Close()
			}
			if db != nil {
				_ = db.Close()
			}
			if proxiedDB != nil {
				_ = proxiedDB.Close()
			}
		}
	}()
	if cfg.ProxiedDBConfig.LocalDB == id && !cfg.ProxiedDBConfig.DisableRedirect {
		var err error
		switch {
		case cfg.ProxiedDBConfig.PgDSN != "":
			proxiedDB, err = sql.Open("pgx", cfg.ProxiedDBConfig.PgDSN)
			if err != nil {
				return fmt.Errorf("failed to open proxied db: %w", err)
			}
			options = append(options, ha.WithProxiedDB(proxiedDB))

			proxiedPositionProvider = &pgPositionTracker{
				sourceDB: proxiedDB,
			}
		case cfg.ProxiedDBConfig.MysqlDSN != "":
			proxiedDB, err = sql.Open("mysql", cfg.ProxiedDBConfig.MysqlDSN)
			if err != nil {
				return fmt.Errorf("failed to open proxied db: %w", err)
			}
			options = append(options, ha.WithProxiedDB(proxiedDB))

			proxiedPositionProvider = &mysqlPositionTracker{
				sourceDB: proxiedDB,
			}
		case cfg.ProxiedDBConfig.DebeziumSourceDSN != "":
			var driver string
			switch {
			case strings.HasPrefix(cfg.ProxiedDBConfig.DebeziumSourceDSN, "mysql"), strings.HasPrefix(cfg.ProxiedDBConfig.DebeziumSourceDSN, "mariadb"):
				driver = "mysql"
			case strings.HasPrefix(cfg.ProxiedDBConfig.DebeziumSourceDSN, "oracle"):
				driver = "oracle"
			case strings.HasPrefix(cfg.ProxiedDBConfig.DebeziumSourceDSN, "postgres"):
				driver = "pgx"
			case strings.HasPrefix(cfg.ProxiedDBConfig.DebeziumSourceDSN, "sqlserver"):
				driver = "sqlserver"
			default:
				return fmt.Errorf("unsupported debezium source DSN")
			}

			proxiedDB, err = sql.Open(driver, cfg.ProxiedDBConfig.DebeziumSourceDSN)
			if err != nil {
				return fmt.Errorf("failed to open proxied db: %w", err)
			}
			options = append(options, ha.WithProxiedDB(proxiedDB))
		}
		if cfg.ProxiedDBConfig.ReadYourWrites {
			options = append(options, ha.WithProxiedPositionProvider(proxiedPositionProvider))
		}
	}

	options = append(options, ha.WithAutoStart(false))
	var (
		preloadFilename string
		tempSnapshot    string
	)
	defer func() {
		if tempSnapshot != "" {
			_ = os.Remove(tempSnapshot)
		}
	}()

	rawFilename := filenameFromDSN(dsn)
	openDSN := dsn
	if cfg.MemDB {
		openDSN = normalizeMemDBDSN(dsn, id)
	}

	if cfg.FromLatestSnapshot {
		slog.Info("loading latest snapshot from NATS JetStream Object Store", "dsn", RedactDSN(openDSN))
		sequence, reader, err := ha.LatestSnapshot(ctx, openDSN, cfg.Options...)
		if err != nil && !errors.Is(err, jetstream.ErrObjectNotFound) {
			return fmt.Errorf("failed to load latest snapshot: %w", err)
		}

		if sequence > 0 && cfg.DeliverPolicy == "" {
			policy := fmt.Sprintf("by_start_sequence=%d", sequence)
			options = append(options, ha.WithDeliverPolicy(policy))
		}
		if reader != nil {
			defer reader.Close()
			if cfg.MemDB {
				tmpFile, err := os.CreateTemp("", "ha-snapshot-*.db")
				if err != nil {
					return fmt.Errorf("failed to create temporary snapshot file: %w", err)
				}
				tempSnapshot = tmpFile.Name()
				if _, err := io.Copy(tmpFile, reader); err != nil {
					_ = tmpFile.Close()
					return fmt.Errorf("failed to stream snapshot to temporary file: %w", err)
				}
				if err := tmpFile.Close(); err != nil {
					return fmt.Errorf("failed to close temporary snapshot file: %w", err)
				}
				preloadFilename = tempSnapshot
			} else if isHCTreeEnabledDSN(openDSN) && rawFilename != "" && rawFilename != ":memory:" && !isInMemoryDSN(openDSN) {
				filename := rawFilename
				if err := os.MkdirAll(filepath.Dir(filename), 0o755); err != nil {
					return fmt.Errorf("failed to create snapshot directory for %q: %w", filename, err)
				}
				tmpFile, err := os.CreateTemp(filepath.Dir(filename), ".ha-snapshot-*.db")
				if err != nil {
					return fmt.Errorf("failed to create temporary snapshot file: %w", err)
				}
				tempSnapshot = tmpFile.Name()
				if _, err := io.Copy(tmpFile, reader); err != nil {
					_ = tmpFile.Close()
					return fmt.Errorf("failed to stream snapshot to temporary file: %w", err)
				}
				if err := tmpFile.Close(); err != nil {
					return fmt.Errorf("failed to close temporary snapshot file: %w", err)
				}
				slog.Info("converting snapshot to HC-Tree format", "filename", filename)
				if err := convertStockFileToHCTree(ctx, tempSnapshot, filename, openDSN, cfg.Extensions); err != nil {
					return fmt.Errorf("failed to convert snapshot to HC-Tree %q: %w", filename, err)
				}
			} else {
				filename := rawFilename
				if err := os.MkdirAll(filepath.Dir(filename), 0o755); err != nil {
					return fmt.Errorf("failed to create snapshot directory for %q: %w", filename, err)
				}
				_ = removeDBStorageFiles(filename)
				f, err := os.Create(filename)
				if err != nil {
					return fmt.Errorf("failed to create snapshot file %q: %w", filename, err)
				}
				_, err = io.Copy(f, reader)
				if err != nil {
					f.Close()
					return fmt.Errorf("failed to write snapshot file %q: %w", filename, err)
				}
				if err := f.Close(); err != nil {
					return fmt.Errorf("failed to close snapshot file %q: %w", filename, err)
				}
				slog.Info("loading snapshot", "filename", filename)
			}
		} else if !cfg.MemDB && isHCTreeEnabledDSN(openDSN) {
			if err := prepareDiskFileForHCTree(ctx, rawFilename, openDSN, cfg); err != nil {
				return err
			}
		}
		connector, err = newConnector(openDSN, cfg.Extensions, options...)
		if err != nil {
			return err
		}
	} else {
		if cfg.MemDB {
			slog.Info("using in-memory database", "dsn", RedactDSN(openDSN))
			candidateFile := cfg.PreloadFile
			if candidateFile == "" {
				candidateFile = rawFilename
			}
			options := slices.Clone(options)
			if candidateFile != "" && cfg.DeliverPolicy == "" {
				if startPolicy := inferStartTimePolicy(filepath.Base(candidateFile)); startPolicy != "" {
					options = append(options, ha.WithDeliverPolicy(startPolicy))
				}
			}
			var err error
			connector, err = newConnector(openDSN, cfg.Extensions, options...)
			if err != nil {
				return err
			}

			if candidateFile != "" {
				if fi, err := os.Stat(candidateFile); err == nil && !fi.IsDir() {
					preloadFilename = candidateFile
				}
			}
		} else {
			slog.Info("using data source name", "dsn", RedactDSN(openDSN))
			if isHCTreeEnabledDSN(openDSN) {
				if err := prepareDiskFileForHCTree(ctx, rawFilename, openDSN, cfg); err != nil {
					return err
				}
			}
			var err error
			connector, err = newConnector(openDSN, cfg.Extensions, options...)
			if err != nil {
				return err
			}
		}
	}

	if len(dbs) == 0 {
		slog.Debug("waiting for the leader...")
		<-connector.LeaderProvider().Ready()
	}

	if cfg.MaxConns <= 0 {
		cfg.MaxConns = 1
	}
	db = sql.OpenDB(connector)
	db.SetConnMaxIdleTime(0)
	db.SetConnMaxLifetime(0)
	db.SetMaxOpenConns(cfg.MaxConns)
	db.SetMaxIdleConns(cfg.MaxConns)

	if preloadFilename != "" {
		slog.Info("restoring database into memory", "source", preloadFilename)
		if err := restoreFromFile(ctx, db, preloadFilename); err != nil {
			return fmt.Errorf("failed to restore database %q into memory: %w", preloadFilename, err)
		}
	}

	if proxiedPositionProvider != nil {
		proxiedPositionProvider.SetReplicaDB(db)
	}

	connector.Subscriber().SetDB(db)

	if connector.Snapshotter() != nil {
		connector.Snapshotter().SetDB(db)
	}

	if cfg.ProxiedDBConfig.LocalDB == id {
		switch {
		case cfg.ProxiedDBConfig.PgDSN != "":
			slog.Info("setting up replication proxy", "source_dsn", RedactDSN(cfg.ProxiedDBConfig.PgDSN), "publication", cfg.ProxiedDBConfig.PgPublicationName, "slot", cfg.ProxiedDBConfig.PgSlotName)
			info, err := pgreplication.CreateSlot(cfg.ProxiedDBConfig.PgDSN, cfg.ProxiedDBConfig.PgSlotName)
			if err != nil {
				slog.Warn("failed to create replication slot", "error", err)
			} else {
				slog.Info("replication slot created", "lsn", info.RestartLSN, "snapshot_name", info.SnapshotName, "plugin", info.Plugin)
			}
			subscription, err := pgreplication.Subscribe(pgreplication.Config{
				DSN:             cfg.ProxiedDBConfig.PgDSN,
				PublicationName: cfg.ProxiedDBConfig.PgPublicationName,
				SlotName:        cfg.ProxiedDBConfig.PgSlotName,
				Timeout:         15 * time.Second,
			}, handlePgProxiedChanges(db), cfg.ProxiedDBConfig.UseSchema)
			if err != nil {
				return fmt.Errorf("subscribe to proxied db: %w", err)
			} else {
				proxiedSubscription[id] = subscription
			}
			_, err = db.ExecContext(ha.ContextLocalDB(ctx, true),
				positionTrackerCreateStatement)
			if err != nil {
				return fmt.Errorf("create proxied tracker table: %w", err)
			}
			superviseProxiedSubscription(id, subscription, func() error {
				return subscription.Start(slog.Default(), pgCheckpointLoader(db), true)
			})
		case cfg.ProxiedDBConfig.MysqlDSN != "":
			slog.Info("setting up replication proxy", "source_dsn", RedactDSN(cfg.ProxiedDBConfig.MysqlDSN), "id", cfg.ProxiedDBConfig.MysqlID, "includes", cfg.ProxiedDBConfig.MysqlInclude, "excludes", cfg.ProxiedDBConfig.MysqlExclude, "dump", cfg.ProxiedDBConfig.MysqlDumpBin, "dump_db", cfg.ProxiedDBConfig.MysqlDumpDB, "dump_tables", cfg.ProxiedDBConfig.MysqlDumpTables)
			subscription, err := mysqlreplication.Subscribe(mysqlreplication.Config{
				DSN:                cfg.ProxiedDBConfig.MysqlDSN,
				IncludeTablesRegex: cfg.ProxiedDBConfig.MysqlInclude,
				ExcludeTablesRegex: cfg.ProxiedDBConfig.MysqlExclude,
				Localhost:          cfg.ProxiedDBConfig.MysqlID,
				DumpExecutionPath:  cfg.ProxiedDBConfig.MysqlDumpBin,
				DumpDB:             cfg.ProxiedDBConfig.MysqlDumpDB,
				DumpTables:         cfg.ProxiedDBConfig.MysqlDumpTables,
			}, handleMysqlProxiedChanges(db), cfg.ProxiedDBConfig.UseSchema)
			if err != nil {
				return fmt.Errorf("subscribe to proxied db: %w", err)
			} else {
				proxiedSubscription[id] = subscription
			}
			_, err = db.ExecContext(ha.ContextLocalDB(ctx, true),
				positionTrackerCreateStatement)
			if err != nil {
				return fmt.Errorf("create proxied tracker table: %w", err)
			}
			superviseProxiedSubscription(id, subscription, func() error {
				return subscription.Start(slog.Default(), mysqlCheckpointLoader(db), true)
			})
		case cfg.ProxiedDBConfig.DebeziumBroker != "":
			var opts []kgo.Opt
			opts = append(opts, kgo.SeedBrokers(strings.Split(cfg.ProxiedDBConfig.DebeziumBroker, ",")...))
			opts = append(opts, kgo.ConsumerGroup(cfg.ProxiedDBConfig.DebeziumGroup))
			opts = append(opts, kgo.ConsumeTopics(cfg.ProxiedDBConfig.DebeziumTopics...))
			consumer, err := debeziumsink.New(opts, false)
			if err != nil {
				return fmt.Errorf("subscribe to proxied debezium: %w", err)
			}
			proxiedSubscription[id] = consumer
			_, err = db.ExecContext(ha.ContextLocalDB(ctx, true),
				positionTrackerCreateStatement)
			if err != nil {
				return fmt.Errorf("create proxied tracker table: %w", err)
			}
			superviseProxiedSubscription(id, consumer, func() error {
				consumer.Start(slog.Default(), handleDebeziumProxiedChanges(db))
				return nil
			})
		}
	}
	if err := connector.Start(db); err != nil {
		return fmt.Errorf("failed to start connector: %w", err)
	}

	if err := db.QueryRowContext(ctx, "SELECT 1").Scan(new(int)); err != nil {
		return err
	}

	var dbFilename string
	if !cfg.MemDB {
		dbFilename = rawFilename
	}
	multiwriter := isMultiwriterDSN(openDSN) || isHCTreeDB(ctx, db)
	if multiwriter {
		if pub := connector.Publisher(); pub != nil {
			_, isNoop := pub.(*ha.NoopPublisher)
			_, isTwoPhaseOrAsync := pub.(ha.TwoPhaseCommitPreparer)
			if !isNoop && !isTwoPhaseOrAsync {
				slog.Warn("multiwriter/hctree is enabled with synchronous commit-hook replication; enable --async-replication to avoid premature replication on SQLITE_BUSY_SNAPSHOT conflicts", "db", id)
			}
		}
	}
	connDB := &connectorDB{
		db:          db,
		connector:   connector,
		proxiedDB:   proxiedDB,
		filename:    dbFilename,
		memDB:       cfg.MemDB,
		multiwriter: multiwriter,
	}
	dbs[id] = connDB
	if defaultDB {
		dbs[""] = connDB
	}
	loaded = true
	return nil
}

func superviseProxiedSubscription(id string, sub stoppableSubscription, run func() error) {
	go func() {
		err := run()
		muDBs.Lock()
		stillActive := proxiedSubscription[id] == sub
		if stillActive && err != nil {
			proxiedErrors[id] = err
		}
		muDBs.Unlock()
		if stillActive && err != nil {
			slog.Error("proxied replication stopped with error", "db", id, "error", err)
		}
	}()
}

func CheckReady(ctx context.Context) error {
	muDBs.RLock()
	defaultConn, ok := dbs[""]
	if !ok || defaultConn == nil {
		muDBs.RUnlock()
		return fmt.Errorf("%w: \"\"", ErrDatabaseNotFound)
	}
	var proxyErr error
	for id, conn := range dbs {
		if id != "" && conn == defaultConn {
			proxyErr = proxiedErrors[id]
			break
		}
	}
	db := defaultConn.db
	muDBs.RUnlock()

	if proxyErr != nil {
		return fmt.Errorf("proxied replication unhealthy: %w", proxyErr)
	}
	return db.QueryRowContext(ctx, "SELECT 1").Scan(new(int))
}

type Request struct {
	Sql    string         `json:"sql"`
	Params map[string]any `json:"params"`
}

type Response struct {
	Columns      []string `json:"columns"`
	Rows         [][]any  `json:"rows"`
	RowsAffected int64    `json:"-"`
	LastInsertID int64    `json:"-"`
	NoReturning  bool     `json:"-"`
}

type execerQuerier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func IsQuery(ctx context.Context, sql string) bool {
	if stmt, err := ha.ParseStatement(ctx, sql); err == nil {
		return stmt.IsSelect() || stmt.IsExplain() || stmt.HasReturning() || stmt.Type() == ha.TypePragma
	}
	upper := strings.ToUpper(strings.TrimSpace(sql))
	return strings.HasPrefix(upper, "SELECT") ||
		strings.HasPrefix(upper, "EXPLAIN") ||
		strings.HasPrefix(upper, "PRAGMA") ||
		strings.HasPrefix(upper, "WITH") ||
		strings.HasPrefix(upper, "VALUES") ||
		strings.Contains(upper, " RETURNING ")
}

func isTransactionalWrite(ctx context.Context, sqlStr string) bool {
	if stmt, err := ha.ParseStatement(ctx, sqlStr); err == nil {
		if stmt.Begin() || stmt.Commit() || stmt.Rollback() || stmt.Type() == ha.TypePragma {
			return false
		}
		if stmt.IsInsert() || stmt.IsUpdate() || stmt.IsDelete() {
			return true
		}
	}
	upper := strings.ToUpper(strings.TrimSpace(sqlStr))
	return strings.HasPrefix(upper, "INSERT ") ||
		strings.HasPrefix(upper, "REPLACE ") ||
		strings.HasPrefix(upper, "UPDATE ") ||
		strings.HasPrefix(upper, "DELETE ")
}

func isMultiwriterDB(db *sql.DB) bool {
	if db == nil {
		return false
	}
	muDBs.RLock()
	defer muDBs.RUnlock()
	for _, connDB := range dbs {
		if connDB != nil && connDB.db == db {
			return connDB.multiwriter
		}
	}
	return false
}

func isHCTreeDB(ctx context.Context, db *sql.DB) bool {
	localCtx := ha.ContextLocalDB(ctx, true)
	conn, err := db.Conn(localCtx)
	if err != nil {
		return false
	}
	defer conn.Close()
	var ndbfile string
	err = conn.QueryRowContext(localCtx, "PRAGMA main.hct_ndbfile").Scan(&ndbfile)
	return err == nil && ndbfile != ""
}

func Exec(ctx context.Context, eq execerQuerier, sqlStr string, params map[string]any) (*Response, error) {
	slog.Debug("Executing statement", "sql", sqlStr)
	if db, ok := eq.(*sql.DB); ok && isMultiwriterDB(db) {
		if isTransactionalWrite(ctx, sqlStr) {
			resps, err := runTransactionWithRetry(ctx, db, []Request{{Sql: sqlStr, Params: params}}, true)
			if err != nil {
				return nil, err
			}
			return resps[0], nil
		}
		return execWithBusyRetry(ctx, db, sqlStr, params)
	}
	if IsQuery(ctx, sqlStr) {
		return doQuery(ctx, eq, sqlStr, params)
	}

	return doExec(ctx, eq, sqlStr, params)
}

func execWithBusyRetry(ctx context.Context, eq execerQuerier, sqlStr string, params map[string]any) (*Response, error) {
	const maxBusyRetries = 200
	isQuery := IsQuery(ctx, sqlStr)
	var retries int
	for {
		var (
			res *Response
			err error
		)
		if isQuery {
			res, err = doQuery(ctx, eq, sqlStr, params)
		} else {
			res, err = doExec(ctx, eq, sqlStr, params)
		}
		if err == nil || !isSQLiteBusyError(err) || retries >= maxBusyRetries {
			return res, err
		}
		if err := sleepBusyBackoff(ctx, retries); err != nil {
			return nil, err
		}
		retries++
	}
}

func Databases() []string {
	muDBs.RLock()
	defer muDBs.RUnlock()
	var list []string
	for id := range dbs {
		if id == "" {
			continue
		}
		list = append(list, id)
	}
	return list
}

func resolveDatabaseIDLocked(name string) (string, bool) {
	name = strings.TrimSpace(name)
	name = strings.TrimRight(name, "; \t\r\n")
	name = strings.Trim(name, "`'\"")
	if name == "" {
		return "", false
	}
	if _, ok := dbs[name]; ok {
		return name, true
	}
	if !strings.HasSuffix(name, ".db") {
		withExt := name + ".db"
		if _, ok := dbs[withExt]; ok {
			return withExt, true
		}
	}
	return "", false
}

func ResolveDatabaseID(name string) (string, bool) {
	muDBs.RLock()
	defer muDBs.RUnlock()
	return resolveDatabaseIDLocked(name)
}

func DB(id string) (*sql.DB, error) {
	muDBs.RLock()
	defer muDBs.RUnlock()
	if id != "" {
		if resolved, ok := resolveDatabaseIDLocked(id); ok {
			id = resolved
		}
	}
	dbConnector, ok := dbs[id]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrDatabaseNotFound, id)
	}
	return dbConnector.db, nil
}

func Connector(id string) (*ha.Connector, error) {
	muDBs.RLock()
	defer muDBs.RUnlock()
	if id != "" {
		if resolved, ok := resolveDatabaseIDLocked(id); ok {
			id = resolved
		}
	}
	dbConnector, ok := dbs[id]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrDatabaseNotFound, id)
	}
	return dbConnector.connector, nil
}

func Transaction(ctx context.Context, db *sql.DB, queries []Request) ([]*Response, error) {
	return runTransactionWithRetry(ctx, db, queries, isMultiwriterDB(db))
}

func sleepBusyBackoff(ctx context.Context, retries int) error {
	// Start at 100-300µs with full jitter, doubling up to 10ms max to avoid
	// 10ms latency floors and thundering herds on HC-Tree / Multiwriter commits.
	maxDelay := 200 * time.Microsecond
	for range min(retries, 6) {
		maxDelay *= 2
		if maxDelay > 10*time.Millisecond {
			maxDelay = 10 * time.Millisecond
			break
		}
	}
	half := maxDelay / 2
	delay := half + time.Duration(rand.Int64N(int64(half)+1))
	timer := time.NewTimer(delay)
	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func runTransactionWithRetry(ctx context.Context, db *sql.DB, queries []Request, multiwriter bool) ([]*Response, error) {
	const maxBusyRetries = 300
	var retries int
	for {
		responses, err := runTransaction(ctx, db, queries)
		if err == nil {
			return responses, nil
		}
		if !multiwriter || !isSQLiteBusyError(err) || retries >= maxBusyRetries {
			return nil, err
		}
		if err := sleepBusyBackoff(ctx, retries); err != nil {
			return nil, err
		}
		retries++
	}
}

func runTransaction(ctx context.Context, db *sql.DB, queries []Request) ([]*Response, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
		ReadOnly:  false,
	})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var list []*Response
	for _, query := range queries {
		res, err := Exec(ctx, tx, query.Sql, query.Params)
		if err != nil {
			return nil, err
		}
		list = append(list, res)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return list, nil
}

func dsnQueryValues(dsn string) url.Values {
	idx := strings.IndexByte(dsn, '?')
	if idx < 0 {
		return nil
	}
	rawQuery := dsn[idx+1:]
	if hashIdx := strings.IndexByte(rawQuery, '#'); hashIdx >= 0 {
		rawQuery = rawQuery[:hashIdx]
	}
	vals, err := url.ParseQuery(rawQuery)
	if err != nil {
		return nil
	}
	return vals
}

func isHCTreeEnabledDSN(dsn string) bool {
	q := dsnQueryValues(dsn)
	if q == nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(q.Get("hctree"))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func isInMemoryDSN(dsn string) bool {
	q := dsnQueryValues(dsn)
	if q == nil {
		return false
	}
	return strings.EqualFold(q.Get("mode"), "memory") || q.Get("vfs") == "memdb"
}

func isMultiwriterDSN(dsn string) bool {
	q := dsnQueryValues(dsn)
	return (q != nil && q.Get("vfs") == "multiwriter") || isHCTreeEnabledDSN(dsn)
}

func prepareDiskFileForHCTree(ctx context.Context, rawFilename, openDSN string, cfg LoadConfig) error {
	if rawFilename == "" || rawFilename == ":memory:" || isInMemoryDSN(openDSN) {
		return nil
	}
	fi, err := os.Stat(rawFilename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if cfg.PreloadFile != "" {
				if pfi, pErr := os.Stat(cfg.PreloadFile); pErr == nil && !pfi.IsDir() {
					slog.Info("preloading database into HC-Tree format", "source", cfg.PreloadFile, "filename", rawFilename)
					return convertStockFileToHCTree(ctx, cfg.PreloadFile, rawFilename, openDSN, cfg.Extensions)
				}
			}
			return nil
		}
		return err
	}
	if fi.IsDir() {
		return nil
	}
	if fileExists(rawFilename + "-pagemap") {
		return nil
	}
	if fi.Size() == 0 {
		if fileExists(rawFilename+"-wal") || fileExists(rawFilename+"-journal") {
			slog.Info("converting stock SQLite database to HC-Tree format", "filename", rawFilename)
			return convertStockFileToHCTree(ctx, rawFilename, rawFilename, openDSN, cfg.Extensions)
		}
		_ = os.Remove(rawFilename)
		return nil
	}
	const (
		stockSQLiteHeader = "SQLite format 3\x00"
		hctreeHeader      = "Hctree database version "
	)
	hdr, err := readFileHeader(rawFilename, 32)
	if err != nil {
		return err
	}
	if len(hdr) >= len(hctreeHeader) && string(hdr[:len(hctreeHeader)]) == hctreeHeader {
		return nil
	}
	if len(hdr) >= len(stockSQLiteHeader) && string(hdr[:len(stockSQLiteHeader)]) == stockSQLiteHeader {
		slog.Info("converting stock SQLite database to HC-Tree format", "filename", rawFilename)
		return convertStockFileToHCTree(ctx, rawFilename, rawFilename, openDSN, cfg.Extensions)
	}
	return nil
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func readFileHeader(path string, maxBytes int) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, maxBytes)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, err
	}
	return buf[:n], nil
}

func parseRequestedPageSize(dsn string) int {
	q := dsnQueryValues(dsn)
	if q == nil {
		return 0
	}
	parseValidPageSize := func(raw string) int {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n < 512 || n > 65536 || n&(n-1) != 0 {
			return 0
		}
		return n
	}
	if ps := parseValidPageSize(q.Get("_page_size")); ps > 0 {
		return ps
	}
	for _, pragma := range q["_pragma"] {
		trimmed := strings.TrimSpace(pragma)
		lower := strings.ToLower(trimmed)
		if !strings.HasPrefix(lower, "page_size") {
			continue
		}
		rest := strings.TrimSpace(trimmed[len("page_size"):])
		if strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")") {
			if ps := parseValidPageSize(rest[1 : len(rest)-1]); ps > 0 {
				return ps
			}
		} else if after, ok := strings.CutPrefix(rest, "="); ok {
			if ps := parseValidPageSize(after); ps > 0 {
				return ps
			}
		}
	}
	return 0
}

func convertStockFileToHCTree(ctx context.Context, srcFile, destFile, targetDSN string, extensions []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	absSrc, err := filepath.Abs(srcFile)
	if err != nil {
		return fmt.Errorf("resolve source path %q: %w", srcFile, err)
	}
	absDest, err := filepath.Abs(destFile)
	if err != nil {
		return fmt.Errorf("resolve destination path %q: %w", destFile, err)
	}
	destDir := filepath.Dir(absDest)
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return fmt.Errorf("create destination directory %q: %w", destDir, err)
	}

	stageDir, err := os.MkdirTemp(destDir, ".ha-hct-conv-*")
	if err != nil {
		return fmt.Errorf("create temporary conversion directory: %w", err)
	}
	defer os.RemoveAll(stageDir)

	stagePath := filepath.Join(stageDir, filepath.Base(absDest))
	targetURI := (&url.URL{
		Scheme:   "file",
		OmitHost: true,
		Path:     filepath.ToSlash(stagePath),
		RawQuery: "hctree=1",
	}).String()

	localCtx := ha.ContextLocalDB(ctx, true)
	if err := vacuumStockIntoHCTree(localCtx, absSrc, targetURI, parseRequestedPageSize(targetDSN), extensions); err != nil {
		return fmt.Errorf("convert %q to HC-Tree: %w", srcFile, err)
	}
	if _, err := os.Stat(stagePath + "-pagemap"); err != nil {
		return fmt.Errorf("HC-Tree conversion of %q did not produce pagemap sidecar: %w", srcFile, err)
	}

	if err := removeDBStorageFiles(absDest); err != nil {
		return fmt.Errorf("remove previous database files for %q: %w", destFile, err)
	}
	entries, err := os.ReadDir(stageDir)
	if err != nil {
		return fmt.Errorf("read staged HC-Tree directory: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		srcEntry := filepath.Join(stageDir, entry.Name())
		dstEntry := filepath.Join(destDir, entry.Name())
		if err := os.Rename(srcEntry, dstEntry); err != nil {
			return fmt.Errorf("install converted HC-Tree file %q: %w", dstEntry, err)
		}
	}
	return nil
}

func vacuumStockIntoHCTree(ctx context.Context, absSrc, targetURI string, pageSize int, extensions []string) error {
	openSource := func(rawQuery string) (*ha.Connector, *sql.DB, *sql.Conn, error) {
		srcURI := (&url.URL{
			Scheme:   "file",
			OmitHost: true,
			Path:     filepath.ToSlash(absSrc),
			RawQuery: rawQuery,
		}).String()
		c, err := newConnector(srcURI, extensions, ha.WithAutoStart(false))
		if err != nil {
			return nil, nil, nil, err
		}
		db := sql.OpenDB(c)
		db.SetMaxOpenConns(1)
		conn, err := db.Conn(ctx)
		if err != nil {
			_ = db.Close()
			c.Close()
			return nil, nil, nil, err
		}
		return c, db, conn, nil
	}

	c, db, conn, err := openSource("_timeout=5000")
	if err != nil {
		var roErr error
		c, db, conn, roErr = openSource("mode=ro&_timeout=5000")
		if roErr != nil {
			return err
		}
	}
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
		if db != nil {
			_ = db.Close()
		}
		if c != nil {
			c.Close()
		}
	}()

	if pageSize > 0 {
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("PRAGMA page_size = %d", pageSize)); err != nil {
			return err
		}
	}
	_, err = conn.ExecContext(ctx, "VACUUM main INTO ?", targetURI)
	return err
}

func isSQLiteBusyError(err error) bool {
	if err == nil {
		return false
	}
	if sqliteBusyErrorCode(err) {
		return true
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "sqlite_busy") || strings.Contains(message, "database is locked")
}

func Drop(ctx context.Context, id string) (string, error) {
	muDBs.Lock()
	defer muDBs.Unlock()
	if resolved, ok := resolveDatabaseIDLocked(id); ok {
		id = resolved
	}
	dbConnector, ok := dbs[id]
	if !ok || id == "" {
		return "", fmt.Errorf("%w: %q", ErrDatabaseNotFound, id)
	}
	if dbConnector == dbs[""] {
		return "", fmt.Errorf("cannot drop default database")
	}
	var filename string
	if !dbConnector.memDB {
		var dbFile sql.NullString
		err := dbConnector.db.QueryRowContext(ha.ContextLocalDB(ctx, true), "SELECT file FROM pragma_database_list WHERE name = ?", "main").Scan(&dbFile)
		if err != nil {
			return "", fmt.Errorf("failed to get db filename: %w", err)
		}
		filename = dbFile.String
		if filename == "" {
			filename = dbConnector.filename
		}
	}
	if proxiedSubscription[id] != nil {
		proxiedSubscription[id].Stop()
		delete(proxiedSubscription, id)
	}
	delete(proxiedErrors, id)
	if dbConnector.connector != nil {
		dbConnector.connector.Close()
	}
	if dbConnector.db != nil {
		_ = dbConnector.db.Close()
	}
	if dbConnector.proxiedDB != nil {
		_ = dbConnector.proxiedDB.Close()
	}
	delete(dbs, id)
	return filename, nil
}

func RemoveDatabaseFiles(dbfile string) error {
	if dbfile == "" {
		return nil
	}
	if err := removeDBStorageFiles(dbfile); err != nil {
		return err
	}
	matches, err := filepath.Glob(strings.TrimSuffix(dbfile, ".db") + "_history.db*")
	if err == nil {
		for _, m := range matches {
			_ = os.Remove(m)
		}
	}
	return nil
}

func removeDBStorageFiles(dbfile string) error {
	if dbfile == "" {
		return nil
	}
	if err := os.Remove(dbfile); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, suffix := range []string{"-shm", "-wal", "-pagemap", "-journal"} {
		_ = os.Remove(dbfile + suffix)
	}
	patterns := []string{
		dbfile + "-log-*",
		dbfile + "-mw*",
	}
	for _, pattern := range patterns {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			continue
		}
		for _, m := range matches {
			_ = os.Remove(m)
		}
	}
	entries, err := os.ReadDir(filepath.Dir(dbfile))
	if err == nil {
		base := filepath.Base(dbfile)
		shardPrefix := base + "-"
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if !strings.HasPrefix(name, shardPrefix) {
				continue
			}
			// HC-Tree multi-file shards (PRAGMA hct_ndbfile = N) are named <dbfile>-1 .. <dbfile>-127.
			suffix := name[len(shardPrefix):]
			if isHCTreeShardSuffix(suffix) {
				_ = os.Remove(filepath.Join(filepath.Dir(dbfile), name))
			}
		}
	}
	return nil
}

func isHCTreeShardSuffix(suffix string) bool {
	if len(suffix) == 0 || suffix[0] < '1' || suffix[0] > '9' {
		return false
	}
	for i := 1; i < len(suffix); i++ {
		if suffix[i] < '0' || suffix[i] > '9' {
			return false
		}
	}
	shardNum, err := strconv.Atoi(suffix)
	return err == nil && shardNum >= 1
}

func Shutdown() {
	muDBs.Lock()
	defer muDBs.Unlock()
	for id, sub := range proxiedSubscription {
		if sub != nil {
			sub.Stop()
		}
		delete(proxiedSubscription, id)
	}
	clear(proxiedErrors)
	for id, connDB := range dbs {
		if id != "" && connDB != nil {
			if connDB.connector != nil {
				connDB.connector.Close()
			}
			if connDB.db != nil {
				_ = connDB.db.Close()
			}
			if connDB.proxiedDB != nil {
				_ = connDB.proxiedDB.Close()
			}
		}
		delete(dbs, id)
	}
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func doQuery(ctx context.Context, querier querier, query string, args map[string]any) (*Response, error) {
	rows, err := querier.QueryContext(ctx, query, getArgs(args)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	columnsCount := len(columns)
	if columnsCount == 0 {
		return &Response{
			NoReturning: true,
		}, nil
	}

	dataRows := make([][]any, 0)
	for rows.Next() {
		values := make([]any, columnsCount)
		for i := range values {
			values[i] = &values[i]
		}
		if err := rows.Scan(values...); err != nil {
			return nil, err
		}
		dataRows = append(dataRows, values)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return &Response{
		Columns: columns,
		Rows:    dataRows,
	}, nil
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func doExec(ctx context.Context, execer execer, query string, params map[string]any) (*Response, error) {
	args := getArgs(params)
	res, err := execer.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	rowsAffected, _ := res.RowsAffected()
	lastInsertID, _ := res.LastInsertId()

	return &Response{
		Columns:      []string{"rows_affected", "last_insert_id"},
		Rows:         [][]any{{rowsAffected, lastInsertID}},
		RowsAffected: rowsAffected,
		LastInsertID: lastInsertID,
		NoReturning:  true}, nil
}

func getArgs(params map[string]any) []any {
	if len(params) == 0 {
		return nil
	}
	keys := make([]string, 0, len(params))
	for k := range params {
		if k != "" {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)

	allPositional := true
	for _, k := range keys {
		if !isPositional(k) {
			allPositional = false
			break
		}
	}
	if allPositional {
		if args, ok := getPositionalArgs(params, len(keys)); ok {
			return args
		}
	}
	args := make([]any, 0, len(keys))
	for _, origKey := range keys {
		v := params[origKey]
		k := origKey
		if len(k) > 1 && (strings.HasPrefix(k, "$") || strings.HasPrefix(k, "?") ||
			strings.HasPrefix(k, ":") || strings.HasPrefix(k, "@")) {
			k = k[1:]
		}
		args = append(args, sql.Named(k, v))
	}
	return args
}

func isPositional(k string) bool {
	if len(k) < 2 || (k[0] != '$' && k[0] != '?') {
		return false
	}
	n, err := strconv.Atoi(k[1:])
	return err == nil && n > 0
}

func getPositionalArgs(params map[string]any, total int) ([]any, bool) {
	args := make([]any, total)
	for i := range total {
		val, ok := params[fmt.Sprintf("$%d", i+1)]
		if !ok {
			val, ok = params[fmt.Sprintf("?%d", i+1)]
		}
		if !ok {
			return nil, false
		}
		args[i] = val
	}
	return args, true
}

func inferStartTimePolicy(baseName string) string {
	const safeLayout = "2006-01-02T15-04-05Z"
	if reSafeDateTime.MatchString(baseName) && len(baseName) >= len(safeLayout) {
		raw := baseName[:len(safeLayout)]
		if t, err := time.Parse(safeLayout, raw); err == nil {
			return fmt.Sprintf("by_start_time=%s", t.UTC().Format(time.DateTime))
		}
	}
	if reDateTime.MatchString(baseName) && len(baseName) >= len(time.DateTime) {
		raw := baseName[:len(time.DateTime)]
		if _, err := time.Parse(time.DateTime, raw); err == nil {
			return fmt.Sprintf("by_start_time=%s", raw)
		}
	}
	return ""
}

func normalizeMemDBDSN(dsn, id string) string {
	if id == "" {
		id = "ha.db"
	}
	var rawQuery string
	if idx := strings.Index(dsn, "?"); idx != -1 {
		rawQuery = dsn[idx+1:]
	}
	vals, err := url.ParseQuery(rawQuery)
	if err != nil {
		if rawQuery == "" {
			return fmt.Sprintf("file:/%s?vfs=memdb", id)
		}
		if !strings.Contains(rawQuery, "vfs=memdb") {
			rawQuery += "&vfs=memdb"
		}
		return fmt.Sprintf("file:/%s?%s", id, rawQuery)
	}
	vals.Set("vfs", "memdb")
	return fmt.Sprintf("file:/%s?%s", id, vals.Encode())
}

func RedactDSN(dsn string) string {
	if dsn == "" {
		return ""
	}
	if matches := reMySQLAuth.FindStringSubmatch(dsn); len(matches) == 4 {
		return fmt.Sprintf("%s:xxxxx@%s", matches[1], matches[3])
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return dsn
	}
	if u.User != nil {
		if _, hasPass := u.User.Password(); hasPass {
			u.User = url.UserPassword(u.User.Username(), "xxxxx")
		}
	}
	if u.RawQuery != "" {
		q, qErr := url.ParseQuery(u.RawQuery)
		if qErr == nil {
			redacted := false
			for k := range q {
				lower := strings.ToLower(k)
				if strings.Contains(lower, "pass") || strings.Contains(lower, "pwd") ||
					strings.Contains(lower, "token") || strings.Contains(lower, "secret") ||
					strings.Contains(lower, "key") {
					q.Set(k, "xxxxx")
					redacted = true
				}
			}
			if redacted {
				u.RawQuery = q.Encode()
			}
		}
	}
	return u.String()
}

func filenameFromDSN(dsn string) string {
	var filename string
	u, err := url.Parse(dsn)
	if err == nil {
		filename = u.Path
	}
	if filename == "" {
		filename = strings.TrimPrefix(dsn, "file:")
		if i := strings.Index(filename, "?"); i > 0 {
			filename = filename[0:i]
		}
	}
	return filename
}

func IdFromDSN(dsn string) string {
	var filename string
	u, err := url.Parse(dsn)
	if err == nil {
		filename = u.Path
	}
	if filename == "" {
		filename = strings.TrimPrefix(dsn, "file:")
		if i := strings.Index(filename, "?"); i > 0 {
			filename = filename[0:i]
		}
	}
	if filename != "" {
		base := filepath.Base(filename)
		if base == "." || base == ".." || base == "/" || base == string(filepath.Separator) {
			return ""
		}
		return base
	}
	return ""
}

func BuildCreateDSN(rawDSN string, cfg LoadConfig) (string, error) {
	if !cfg.MemDB && cfg.Dir == "" {
		return "", fmt.Errorf("create database is disabled, inform flag --create-db-dir at startup")
	}
	rawDSN = strings.TrimSpace(rawDSN)
	rawDSN = strings.TrimSuffix(rawDSN, ";")
	rawDSN = strings.Trim(rawDSN, "`'\"")
	if strings.Contains(rawDSN, "..") {
		return "", fmt.Errorf("invalid dsn")
	}
	destPath := IdFromDSN(rawDSN)
	if destPath == "" {
		return "", fmt.Errorf("invalid dsn")
	}
	var params string
	if idx := strings.Index(rawDSN, "?"); idx != -1 {
		params = rawDSN[idx:]
	} else if cfg.DefaultDSNParams != "" {
		params = "?" + cfg.DefaultDSNParams
	}
	if !strings.HasSuffix(destPath, ".db") {
		destPath += ".db"
	}
	destPath = filepath.Join(cfg.Dir, filepath.Base(destPath))
	if cfg.MemDB {
		if !strings.HasPrefix(destPath, "/") {
			destPath = "/" + destPath
		}
		if params == "" {
			params = "?vfs=memdb"
		} else if !strings.Contains(params, "vfs=memdb") {
			params += "&vfs=memdb"
		}
		return fmt.Sprintf("file:%s%s", destPath, params), nil
	}
	return fmt.Sprintf("file:%s%s", destPath, params), nil
}

func Create(ctx context.Context, rawDSN string, cfg LoadConfig) error {
	dsn, err := BuildCreateDSN(rawDSN, cfg)
	if err != nil {
		return err
	}
	return Load(ctx, dsn, cfg)
}

type proxiedChange struct {
	Kind         string
	Table        string
	ColumnNames  []string
	ColumnValues []any
	OldKeyNames  []string
	OldKeyValues []any
	SQL          string
}

func quoteIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

func quoteIdents(idents []string) string {
	quoted := make([]string, len(idents))
	for i, ident := range idents {
		quoted[i] = quoteIdent(ident)
	}
	return strings.Join(quoted, ", ")
}

func applyProxiedChange(ctx context.Context, tx *sql.Tx, change proxiedChange) error {
	var (
		query string
		err   error
	)
	table := quoteIdent(change.Table)
	switch change.Kind {
	case "INSERT":
		if len(change.ColumnNames) == 0 {
			return fmt.Errorf("apply change: INSERT on %s without columns", table)
		}
		if len(change.ColumnNames) != len(change.ColumnValues) {
			return fmt.Errorf("apply change: INSERT on %s column/value count mismatch (%d != %d)", table, len(change.ColumnNames), len(change.ColumnValues))
		}
		query = fmt.Sprintf("REPLACE INTO %s (%s) VALUES (%s)", table, quoteIdents(change.ColumnNames), placeholders(len(change.ColumnValues)))
		_, err = tx.ExecContext(ctx, query, change.ColumnValues...)
	case "UPDATE":
		if len(change.ColumnNames) == 0 {
			return fmt.Errorf("apply change: UPDATE on %s without columns", table)
		}
		if len(change.ColumnNames) != len(change.ColumnValues) {
			return fmt.Errorf("apply change: UPDATE on %s column/value count mismatch (%d != %d)", table, len(change.ColumnNames), len(change.ColumnValues))
		}
		if len(change.OldKeyNames) == 0 {
			query = fmt.Sprintf("REPLACE INTO %s (%s) VALUES (%s)", table, quoteIdents(change.ColumnNames), placeholders(len(change.ColumnValues)))
			_, err = tx.ExecContext(ctx, query, change.ColumnValues...)
			break
		}
		if len(change.OldKeyNames) != len(change.OldKeyValues) {
			return fmt.Errorf("apply change: UPDATE on %s key/value count mismatch (%d != %d)", table, len(change.OldKeyNames), len(change.OldKeyValues))
		}
		setClauses := make([]string, len(change.ColumnNames))
		for i, name := range change.ColumnNames {
			setClauses[i] = fmt.Sprintf("%s = ?", quoteIdent(name))
		}
		var args []any
		args = append(args, change.ColumnValues...)
		whereClause := make([]string, len(change.OldKeyNames))
		for i, col := range change.OldKeyNames {
			if change.OldKeyValues[i] == nil {
				whereClause[i] = fmt.Sprintf("%s IS NULL", quoteIdent(col))
			} else {
				whereClause[i] = fmt.Sprintf("%s = ?", quoteIdent(col))
				args = append(args, change.OldKeyValues[i])
			}
		}
		query = fmt.Sprintf("UPDATE %s SET %s WHERE %s", table, strings.Join(setClauses, ", "), strings.Join(whereClause, " AND "))
		var res sql.Result
		res, err = tx.ExecContext(ctx, query, args...)
		if err == nil {
			affected, _ := res.RowsAffected()
			if affected == 0 {
				query = fmt.Sprintf("REPLACE INTO %s (%s) VALUES (%s)", table, quoteIdents(change.ColumnNames), placeholders(len(change.ColumnValues)))
				_, err = tx.ExecContext(ctx, query, change.ColumnValues...)
			}
		}
	case "DELETE":
		if len(change.ColumnNames) == 0 {
			return fmt.Errorf("apply change: DELETE on %s without key columns", table)
		}
		if len(change.ColumnNames) != len(change.ColumnValues) {
			return fmt.Errorf("apply change: DELETE on %s key/value count mismatch (%d != %d)", table, len(change.ColumnNames), len(change.ColumnValues))
		}
		whereClause := make([]string, len(change.ColumnNames))
		var args []any
		for i, col := range change.ColumnNames {
			if change.ColumnValues[i] == nil {
				whereClause[i] = fmt.Sprintf("%s IS NULL", quoteIdent(col))
			} else {
				whereClause[i] = fmt.Sprintf("%s = ?", quoteIdent(col))
				args = append(args, change.ColumnValues[i])
			}
		}
		query = fmt.Sprintf("DELETE FROM %s WHERE %s", table, strings.Join(whereClause, " AND "))
		_, err = tx.ExecContext(ctx, query, args...)
	case "TRUNCATE":
		query = fmt.Sprintf("DELETE FROM %s", table)
		_, err = tx.ExecContext(ctx, query)
	case "SQL":
		query = change.SQL
		_, err = tx.ExecContext(ctx, query)
	}
	if err != nil {
		return fmt.Errorf("apply change: %s: %w", query, err)
	}
	return nil
}
