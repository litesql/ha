//go:build !cgo && (linux || windows) && amd64

package sqlite

import (
	_ "github.com/litesql/sqlite-hctree-multiwriter/ccgo"
)
