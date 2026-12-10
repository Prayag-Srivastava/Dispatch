package api

import (
	"encoding/json"
	"net/http"
)

// writeJSON sends v as JSON with the given status code.
// Headers must be set BEFORE WriteHeader; after it they are ignored.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the client may have gone away; nothing useful to do
}

// writeError sends {"error": msg}. Never put raw database errors in msg: they
// leak table names and internals. Log them and send a generic message.
func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
