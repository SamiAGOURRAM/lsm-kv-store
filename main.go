package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
)

func main() {
	lsm := NewLSMTree(100, "wal.log", "sst")

	// Create a WaitGroup for handling graceful shutdown
	var wg sync.WaitGroup
	wg.Add(1)

	// Set up HTTP server with graceful shutdown
	server := &http.Server{
		Addr: ":8080",
	}

	http.HandleFunc("/set", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		value := r.URL.Query().Get("value")

		if key == "" || value == "" {
			http.Error(w, "Both key and value are required", http.StatusBadRequest)
			return
		}

		err := lsm.Set([]byte(key), []byte(value))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusOK)
		fmt.Println("Set endpoint called with key:", key, "and value:", value)
	})

	http.HandleFunc("/del", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")

		if key == "" {
			http.Error(w, "Key is required", http.StatusBadRequest)
			return
		}

		err := lsm.Del([]byte(key))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}

		response := "key deleted succesfully"
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(response))
		fmt.Println("DEL endpoint called with key:")
	})

	http.HandleFunc("/get", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")

		if key == "" {
			http.Error(w, "Key is required", http.StatusBadRequest)
			return
		}

		value, err := lsm.Get([]byte(key))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}

		response, _ := json.Marshal(map[string]string{"key": string(key), "value": string(value)})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(response)
		fmt.Println("Get endpoint called with key:", key, "and value:", string(value))
	})

	// Graceful shutdown handler
	http.HandleFunc("/shutdown", func(w http.ResponseWriter, r *http.Request) {
		// flushing if shutdown
		lsm.flush()
		wg.Done() // Signal the WaitGroup to finish the server gracefully
	})

	fmt.Println("Server running on port 8080")
	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %s\n", err)
		}
	}()

	wg.Wait()

	// Shutdown server gracefully
	fmt.Println("Shutting down the server...")
	fmt.Println("Server gracefully stopped.")
}
