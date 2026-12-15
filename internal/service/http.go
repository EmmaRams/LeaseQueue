package service

import (
	"context"
	"encoding/json"
	"io"
	p "leasequeue/internal/protocol"
	"net/http"
	"time"
)

func Handler(call func(context.Context, p.Command) (p.Reply, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", 405)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		var c p.Command
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
		d.DisallowUnknownFields()
		if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid command", 400)
			return
		}
		result, err := call(ctx, c)
		if err != nil || result.Code == "retry" {
			http.Error(w, "retry: outcome unknown", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(result)
	}
}
