//go:build cgo

package main

const defaultDBOptions = "_timeout=5000&_journal=WAL&_sync=NORMAL"

func initDynamicFlags() {
	extensions = flagSet.StringLong("extensions", "", "Comma-separated list of SQLite extensions to load")
}
