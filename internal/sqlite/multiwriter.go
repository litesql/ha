//go:build !cgo && (linux || windows) && amd64

package sqlite

import (
	_ "github.com/litesql/sqlite-hctree-multiwriter/ccgo"
	"modernc.org/libc"
)

func init() {
	// Workaround for admit_mu vs gate_closing deadlock in sqlite-hctree-multiwriter@v0.7.5
	// when synchronous < FULL and concurrent writers > admit_cap (min(nproc, 16)).
	tls := libc.NewTLS()
	defer tls.Close()

	k, err := libc.CString("MW_ADMIT")
	if err != nil {
		return
	}
	defer libc.Xfree(tls, k)

	v, err := libc.CString("0")
	if err != nil {
		return
	}
	defer libc.Xfree(tls, v)

	libc.Xsetenv(tls, k, v, 0) // overwrite=0 keep MW_ADMIT if already set by user
}
