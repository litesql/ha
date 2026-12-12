package http

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	haconnect "github.com/litesql/go-ha/connect"
	"github.com/litesql/ha/internal/sqlite"
)

func TestHandlersNotFoundAndReady(t *testing.T) {
	ctx := context.Background()
	err := sqlite.Load(ctx, "file:/http_test.db?vfs=memdb", sqlite.LoadConfig{
		MemDB:    true,
		MaxConns: 5,
	})
	if err != nil {
		t.Fatalf("failed to load memdb: %v", err)
	}
	defer sqlite.Shutdown()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", ReadyHandler)
	mux.HandleFunc("POST /databases/{id}", QueryHandler)
	mux.HandleFunc("GET /databases/{id}", DownloadHandler)
	mux.HandleFunc("GET /databases/{id}/history/{param}", HistoryHandler)
	mux.HandleFunc("POST /databases/{id}/undo/{param}", UndoHandler(haconnect.UndoFilterNone))
	mux.HandleFunc("DELETE /databases/{id}", DropDatabaseHandler())

	t.Run("readyz returns 200 OK when default db is loaded", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("missing database returns 404 Not Found", func(t *testing.T) {
		cases := []struct {
			method string
			path   string
			body   string
		}{
			{http.MethodPost, "/databases/unknown.db", `{"sql":"SELECT 1"}`},
			{http.MethodGet, "/databases/unknown.db", ""},
			{http.MethodGet, "/databases/unknown.db/history/1", ""},
			{http.MethodPost, "/databases/unknown.db/undo/1", ""},
			{http.MethodDelete, "/databases/unknown.db", ""},
		}
		for _, tc := range cases {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("%s %s: expected 404 Not Found, got %d (%s)", tc.method, tc.path, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("invalid JSON query payload returns 400 Bad Request", func(t *testing.T) {
		for _, body := range []string{`"just-a-string"`, `123`, `true`} {
			req := httptest.NewRequest(http.MethodPost, "/databases/http_test.db", strings.NewReader(body))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %s: expected 400 Bad Request, got %d (%s)", body, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("download sets safe quoted Content-Disposition filename", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/databases/http_test.db", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
		disp := rec.Header().Get("Content-Disposition")
		if !strings.HasPrefix(disp, `attachment; filename="`) || !strings.HasSuffix(disp, `_ha.db"`) || strings.Contains(disp, ":") {
			t.Fatalf("unexpected Content-Disposition header: %q", disp)
		}
	})
}

func TestDownloadHCTreeDatabase(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("hctree is only supported on POSIX platforms")
	}

	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "http_hct.db")
	if err := sqlite.Load(ctx, "file:"+dbPath+"?hctree=1&_txlock=concurrent&_timeout=5000", sqlite.LoadConfig{
		MaxConns: 4,
	}); err != nil {
		t.Fatalf("failed to load hctree db: %v", err)
	}
	defer sqlite.Shutdown()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /databases/{id}", QueryHandler)
	mux.HandleFunc("GET /databases/{id}", DownloadHandler)
	mux.HandleFunc("GET /download", DownloadHandler)

	for _, body := range []string{
		`{"sql":"CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)"}`,
		`{"sql":"INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Grace')"}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/databases/http_hct.db", strings.NewReader(body))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("setup query %s failed (%d): %s", body, rec.Code, rec.Body.String())
		}
	}

	for _, path := range []string{"/download", "/databases/http_hct.db"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: expected 200 OK, got %d: %s", path, rec.Code, rec.Body.String())
		}
		if !bytes.HasPrefix(rec.Body.Bytes(), []byte("SQLite format 3\x00")) {
			t.Fatalf("GET %s: response is not a valid SQLite database file", path)
		}

		restoredPath := filepath.Join(dir, strings.ReplaceAll(strings.TrimPrefix(path, "/"), "/", "_")+"_restored.db")
		if err := os.WriteFile(restoredPath, rec.Body.Bytes(), 0o600); err != nil {
			t.Fatalf("write restored file: %v", err)
		}
		if err := sqlite.Load(ctx, "file:"+restoredPath, sqlite.LoadConfig{MaxConns: 1}); err != nil {
			t.Fatalf("load restored file from %s: %v", path, err)
		}
		restoredID := filepath.Base(restoredPath)
		restoredDB, err := sqlite.DB(restoredID)
		if err != nil {
			t.Fatalf("get %s: %v", restoredID, err)
		}
		var count int
		if err := restoredDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM users").Scan(&count); err != nil || count != 2 {
			t.Fatalf("GET %s: expected 2 users in downloaded db, got %d (err=%v)", path, count, err)
		}
		if _, err := sqlite.Drop(ctx, restoredID); err != nil {
			t.Fatalf("drop %s: %v", restoredID, err)
		}
	}
}
