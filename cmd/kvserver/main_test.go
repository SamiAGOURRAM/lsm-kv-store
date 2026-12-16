package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	lsm "github.com/SamiAGOURRAM/lsm-kv-store"
)

func TestServer(t *testing.T) {
	db, err := lsm.Open(t.TempDir(), &lsm.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	h := newHandler(db)
	do := func(method, path string, body []byte) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, path, bytes.NewReader(body)))
		return rec
	}

	if rec := do("PUT", "/kv/page", []byte("<script>x</script>")); rec.Code != http.StatusNoContent {
		t.Fatalf("put: %d", rec.Code)
	}
	rec := do("GET", "/kv/page", nil)
	if rec.Code != 200 || rec.Body.String() != "<script>x</script>" {
		t.Fatalf("get: %d %q", rec.Code, rec.Body)
	}
	if rec.Header().Get("Content-Type") != "application/octet-stream" || rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("get headers: %v", rec.Header())
	}
	if rec := do("DELETE", "/kv/page", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec := do("GET", "/kv/page", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("get after delete: %d", rec.Code)
	}
	if rec := do("PUT", "/kv/big", make([]byte, maxValueSize+1)); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized put: %d", rec.Code)
	}

	// Six values of 1 MiB do not fit in one scan answer.
	for i := 0; i < 6; i++ {
		if rec := do("PUT", fmt.Sprintf("/kv/k%d", i), make([]byte, maxValueSize)); rec.Code != http.StatusNoContent {
			t.Fatalf("put k%d: %d", i, rec.Code)
		}
	}
	rec = do("GET", "/scan?limit=100", nil)
	if rec.Code != 200 || rec.Body.Len() > maxScanBytes || rec.Header().Get("X-Scan-Truncated") != "true" {
		t.Fatalf("scan: %d, %d bytes, truncated=%q", rec.Code, rec.Body.Len(), rec.Header().Get("X-Scan-Truncated"))
	}
	if rec := do("GET", "/scan?limit=0", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("scan limit=0: %d", rec.Code)
	}
}
