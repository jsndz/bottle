package viz

import (
	"embed"
	"io/fs"
	"net/http"
)

// uiFiles contains the browser assets built into the Bottle binary.
//
//go:embed ui
var uiFiles embed.FS

func registerUIRoutes(mux *http.ServeMux) {
	index := serveUIFile("ui/index.html")
	mux.HandleFunc("GET /viz", index)
	mux.HandleFunc("GET /viz/{$}", index)

	// The embed directive guarantees that the ui directory exists.
	assets, _ := fs.Sub(uiFiles, "ui")
	mux.Handle("GET /viz/assets/", http.StripPrefix("/viz/assets/", http.FileServerFS(assets)))
	mux.HandleFunc("GET /viz/workflows.js", serveUIFile("ui/workflows.js"))
}

func serveUIFile(path string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, uiFiles, path)
	}
}
