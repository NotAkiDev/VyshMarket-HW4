package api

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"

	"vyshmarket/internal/events"
)

type Handler func(http.ResponseWriter, *http.Request, string)

func (h Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ids := r.Header.Values("X-User-ID")
	if len(ids) != 1 || !events.ValidUserID(ids[0]) {
		Error(w, http.StatusBadRequest, "invalid_user_id")
		return
	}
	h(w, r, ids[0])
}

func Decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		Error(w, http.StatusUnsupportedMediaType, "expected_json")
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	dec.DisallowUnknownFields()
	err = dec.Decode(dst)
	if err == nil {
		err = dec.Decode(new(any))
		if errors.Is(err, io.EOF) {
			return true
		}
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		Error(w, http.StatusRequestEntityTooLarge, "body_too_large")
	} else {
		Error(w, http.StatusBadRequest, "invalid_json")
	}
	return false
}

func JSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Error("encode response", "error", err)
	}
}

func Error(w http.ResponseWriter, status int, code string) {
	JSON(w, status, map[string]string{"error": code})
}

func Unavailable(w http.ResponseWriter, err error) {
	slog.Error("database operation", "error", err)
	Error(w, http.StatusServiceUnavailable, "service_unavailable")
}
