package viz

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/jsndz/bottle/example"
)

// SnapshotFunc returns the current cluster state for /viz/snapshot.
type SnapshotFunc func() any

type handler struct {
	recorder *Recorder
	snapshot SnapshotFunc
}

// RegisterRoutes adds the visualizer to the API server's HTTP router.
func RegisterRoutes(mux *http.ServeMux, rec *Recorder, snapshot SnapshotFunc) {
	if rec == nil {
		return
	}

	h := handler{recorder: rec, snapshot: snapshot}
	registerUIRoutes(mux)
	mux.HandleFunc("GET /viz/example", serveExample)
	mux.HandleFunc("GET /viz/traces", h.serveTraces)
	mux.HandleFunc("GET /viz/snapshot", h.serveSnapshot)
	mux.HandleFunc("GET /viz/stream", h.serveStream)
}

func serveExample(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprint(w, example.Manifest)
}

func (h handler) serveTraces(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, h.recorder.Traces())
}

func (h handler) serveSnapshot(w http.ResponseWriter, _ *http.Request) {
	if h.snapshot == nil {
		writeJSON(w, map[string]any{})
		return
	}
	writeJSON(w, h.snapshot())
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}
