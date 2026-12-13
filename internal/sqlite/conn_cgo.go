//go:build cgo

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/litesql/go-ha"
	sqlite3 "github.com/litesql/go-sqlite3-hctree"
	sqlite3ha "github.com/litesql/go-sqlite3-hctree-ha"
)

func Backup(ctx context.Context, db *sql.DB, w io.Writer) error {
	return sqlite3ha.Backup(ha.ContextLocalDB(ctx, true), db, w)
}

func newConnector(dsn string, extensions []string, options ...ha.Option) (*ha.Connector, error) {
	if len(extensions) == 0 {
		return sqlite3ha.NewConnector(dsn, options...)
	}
	cleanDSN, nameOpts, err := ha.NameToOptions(dsn, "sqlite3")
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	allOpts := make([]ha.Option, 0, len(options)+len(nameOpts))
	allOpts = append(allOpts, options...)
	allOpts = append(allOpts, nameOpts...)
	drv := &sqlite3ha.Driver{
		Extensions: extensions,
		Options:    allOpts,
	}
	c, err := drv.OpenConnector(cleanDSN)
	if err != nil {
		return nil, err
	}
	haConn, ok := c.(*ha.Connector)
	if !ok {
		return nil, fmt.Errorf("unexpected connector type %T", c)
	}
	return haConn, nil
}

func restoreFromFile(ctx context.Context, db *sql.DB, srcFile string) error {
	destConn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer destConn.Close()

	sqliteDestConn, err := ha.ExtractRawConn[*sqlite3.SQLiteConn](destConn)
	if err != nil {
		return fmt.Errorf("extract destination sqlite3 connection: %w", err)
	}

	srcDB, err := sql.Open("sqlite3", "file:"+srcFile+"?mode=ro")
	if err != nil {
		return fmt.Errorf("open source sqlite3 file: %w", err)
	}
	defer srcDB.Close()

	srcConn, err := srcDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("connect source sqlite3 file: %w", err)
	}
	defer srcConn.Close()

	sqliteSrcConn, err := ha.ExtractRawConn[*sqlite3.SQLiteConn](srcConn)
	if err != nil {
		return fmt.Errorf("extract source sqlite3 connection: %w", err)
	}

	bkp, err := sqliteDestConn.Backup("main", sqliteSrcConn, "main")
	if err != nil {
		return fmt.Errorf("init sqlite3 backup restore: %w", err)
	}

	for {
		if err := ctx.Err(); err != nil {
			_ = bkp.Finish()
			return err
		}
		isDone, stepErr := bkp.Step(128)
		if stepErr != nil {
			if sqliteBusyErrorCode(stepErr) {
				select {
				case <-ctx.Done():
					_ = bkp.Finish()
					return ctx.Err()
				case <-time.After(5 * time.Millisecond):
					continue
				}
			}
			_ = bkp.Finish()
			return fmt.Errorf("restore step error: %w", stepErr)
		}
		if isDone || bkp.Remaining() == 0 {
			break
		}
	}

	if err := bkp.Finish(); err != nil {
		return fmt.Errorf("restore finish error: %w", err)
	}
	return nil
}

func sqliteBusyErrorCode(err error) bool {
	var sqliteErr sqlite3.Error
	if errors.As(err, &sqliteErr) {
		return int(sqliteErr.Code)&0xff == int(sqlite3.ErrBusy) ||
			int(sqliteErr.ExtendedCode)&0xff == int(sqlite3.ErrBusy)
	}
	var sqliteErrPtr *sqlite3.Error
	if errors.As(err, &sqliteErrPtr) {
		return sqliteErrPtr != nil && (int(sqliteErrPtr.Code)&0xff == int(sqlite3.ErrBusy) ||
			int(sqliteErrPtr.ExtendedCode)&0xff == int(sqlite3.ErrBusy))
	}
	return false
}
