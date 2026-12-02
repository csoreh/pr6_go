package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"runtime"
	"sync/atomic"
	"time"
)

type Snapshot struct {
	Time       string  `json:"time"`
	Goroutines int     `json:"goroutines"`
	AllocMB    float64 `json:"alloc_mb"`
	SysMB      float64 `json:"sys_mb"`
	GCRuns     uint32  `json:"gc_runs"`
	Listeners  int64   `json:"listeners"`
}

var listeners atomic.Int64

func toMB(b uint64) float64 {
	return math.Round(float64(b)/1024/1024*100) / 100
}

func takeSnapshot() Snapshot {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return Snapshot{
		Time:       time.Now().Format(time.RFC3339),
		Goroutines: runtime.NumGoroutine(),
		AllocMB:    toMB(ms.Alloc),
		SysMB:      toMB(ms.Sys),
		GCRuns:     ms.NumGC,
		Listeners:  listeners.Load(),
	}
}

func metricsStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming is not supported", http.StatusInternalServerError)
		return
	}

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("Access-Control-Allow-Origin", "*")

	listeners.Add(1)
	defer listeners.Add(-1)
	log.Printf("SSE: підключився %s", r.RemoteAddr)

	fmt.Fprint(w, "retry: 3000\n\n")
	flusher.Flush()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var seq uint64
	for {
		select {
		case <-r.Context().Done():
			log.Printf("SSE: %s відключився після %d подій", r.RemoteAddr, seq)
			return
		case <-ticker.C:
			seq++
			payload, err := json.Marshal(takeSnapshot())
			if err != nil {
				log.Printf("marshal: %v", err)
				continue
			}
			fmt.Fprintf(w, "id: %d\ndata: %s\n\n", seq, payload)
			flusher.Flush()
		}
	}
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/metrics/stream", metricsStream)

	addr := ":8080"
	log.Printf("SSE-сервер метрик: http://localhost%s/api/v1/metrics/stream", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
