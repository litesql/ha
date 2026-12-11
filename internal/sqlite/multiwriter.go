//go:build !cgo && linux && amd64

package sqlite

import (
	_ "github.com/litesql/sqlite-hctree-multiwriter/ccgo"
)
