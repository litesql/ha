//go:build cgo

package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"

	"github.com/litesql/go-ha"
	"github.com/litesql/go-sqlite3-hctree"
	sqlite3ha "github.com/litesql/go-sqlite3-hctree-ha"
)

func Backup(ctx context.Context, db *sql.DB, w io.Writer) error {
	return sqlite3ha.Backup(ctx, db, w)
}

func newConnector(dsn string, options ...ha.Option) (*ha.Connector, error) {
	return sqlite3ha.NewConnector(dsn, options...)
}

func deserializerConn(conn driver.Conn) (deserializer, error) {
	switch c := conn.(type) {
	case *sqlite3ha.Conn:
		return c.SQLiteConn, nil
	case deserializer:
		return c, nil
	default:
		return nil, fmt.Errorf("not a sqlite3 connection")
	}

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
