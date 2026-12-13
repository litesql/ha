//go:build !cgo

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"

	"github.com/litesql/go-ha"
	sqliteha "github.com/litesql/go-sqlite-hctree-ha"
	moderncsqlite "github.com/litesql/sqlite"
)

func Backup(ctx context.Context, db *sql.DB, w io.Writer) error {
	return sqliteha.Backup(ha.ContextLocalDB(ctx, true), db, w)
}

func newConnector(dsn string, extensions []string, options ...ha.Option) (*ha.Connector, error) {
	if len(extensions) > 0 {
		return nil, fmt.Errorf("loading SQLite extensions requires a CGO_ENABLED=1 build")
	}
	return sqliteha.NewConnector(dsn, options...)
}

type sqliteRestorer interface {
	NewRestore(srcURI string) (*moderncsqlite.Backup, error)
}

func restoreFromFile(ctx context.Context, db *sql.DB, srcFile string) error {
	destConn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer destConn.Close()

	restorer, err := ha.ExtractRawConn[sqliteRestorer](destConn)
	if err != nil {
		return fmt.Errorf("extract sqlite connection for restore: %w", err)
	}

	bkp, err := restorer.NewRestore(srcFile)
	if err != nil {
		return fmt.Errorf("init sqlite restore from %q: %w", srcFile, err)
	}

	for {
		if err := ctx.Err(); err != nil {
			_ = bkp.Finish()
			return err
		}
		more, stepErr := bkp.Step(128)
		if stepErr != nil {
			_ = bkp.Finish()
			return fmt.Errorf("restore step error: %w", stepErr)
		}
		if !more {
			break
		}
	}

	if err := bkp.Finish(); err != nil {
		return fmt.Errorf("restore finish error: %w", err)
	}
	return nil
}

func sqliteBusyErrorCode(err error) bool {
	var sqliteErr interface{ Code() int }
	if !errors.As(err, &sqliteErr) {
		return false
	}
	return sqliteErr.Code()&0xff == 5
}
