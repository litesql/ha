//go:build !cgo && (linux || windows || darwin) && (amd64 || arm64)

package sqlite

import (
	_ "github.com/litesql/sqlite-hctree-multiwriter/ccgo"
)
