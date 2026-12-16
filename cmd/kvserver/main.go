// Command kvserver serves an lsm database over HTTP.
//
//	PUT    /kv/{key}   body = value
//	GET    /kv/{key}
//	DELETE /kv/{key}
//	GET    /scan?start=a&end=m&limit=100   one "key=value" per line
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	lsm "github.com/SamiAGOURRAM/lsm-kv-store"
)

const (
	maxValueSize = 1 << 20 // largest value a PUT accepts
	maxScanBytes = 4 << 20 // largest scan answer; a scan stops before it
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	dir := flag.String("dir", "data", "database directory")
	flag.Parse()

	db, err := lsm.Open(*dir, nil)
	if err != nil {
		log.Fatal(err)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           newHandler(db),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()

	log.Printf("listening on %s, data in %s", *addr, *dir)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Print(err)
	}
	if err := db.Close(); err != nil {
		log.Fatal(err)
	}
}

func newHandler(db *lsm.DB) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, err := db.Get([]byte(r.PathValue("key")))
		if errors.Is(err, lsm.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if err != nil {
			serverError(w, err)
			return
		}
		// Values are opaque bytes: never let a browser read them as HTML.
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Write(v)
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueSize))
		if err != nil {
			http.Error(w, "value too large", http.StatusRequestEntityTooLarge)
			return
		}
		if err := db.Put([]byte(r.PathValue("key")), v); err != nil {
			serverError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Delete([]byte(r.PathValue("key"))); err != nil {
			serverError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /scan", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		limit := 100
		if s := q.Get("limit"); s != "" {
			n, err := strconv.Atoi(s)
			if err != nil || n < 1 || n > 10000 {
				http.Error(w, "limit must be 1..10000", http.StatusBadRequest)
				return
			}
			limit = n
		}
		var start, end []byte
		if q.Has("start") {
			start = []byte(q.Get("start"))
		}
		if q.Has("end") {
			end = []byte(q.Get("end"))
		}
		// Scan holds the database read lock: fill a buffer first, then send
		// it, so a slow client cannot block writers.
		var buf bytes.Buffer
		truncated := false
		err := db.Scan(start, end, func(k, v []byte) bool {
			if buf.Len()+len(k)+len(v)+2 > maxScanBytes {
				truncated = true
				return false
			}
			fmt.Fprintf(&buf, "%s=%s\n", k, v)
			limit--
			return limit > 0
		})
		if err != nil {
			serverError(w, err)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if truncated {
			// The answer passed maxScanBytes: continue with start = last key + "\x00".
			w.Header().Set("X-Scan-Truncated", "true")
		}
		w.Write(buf.Bytes())
	})
	return mux
}

func serverError(w http.ResponseWriter, err error) {
	log.Print(err)
	http.Error(w, "internal error", http.StatusInternalServerError)
}
