package orders

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"vyshmarket/internal/api"
	"vyshmarket/internal/events"
)

func (s Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /api/v1/orders", api.Handler(s.create))
	mux.Handle("GET /api/v1/orders", api.Handler(s.list))
	mux.Handle("GET /api/v1/orders/{id}", api.Handler(s.get))
	return mux
}

func (s Service) create(w http.ResponseWriter, r *http.Request, user string) {
	var body struct {
		Amount      int64  `json:"amount"`
		Description string `json:"description"`
	}
	if !api.Decode(w, r, &body) {
		return
	}
	if body.Amount <= 0 {
		api.Error(w, http.StatusBadRequest, "invalid_amount")
		return
	}
	if utf8.RuneCountInString(body.Description) > 500 || strings.ContainsRune(body.Description, 0) {
		api.Error(w, http.StatusBadRequest, "invalid_description")
		return
	}
	order, err := s.Create(r.Context(), user, body.Amount, body.Description)
	if err != nil {
		api.Unavailable(w, err)
		return
	}
	w.Header().Set("Location", "/api/v1/orders/"+order.ID)
	api.JSON(w, http.StatusAccepted, order)
}

func (s Service) get(w http.ResponseWriter, r *http.Request, user string) {
	id := r.PathValue("id")
	if !events.ValidOrderID(id) {
		api.Error(w, http.StatusBadRequest, "invalid_order_id")
		return
	}
	order, err := s.Get(r.Context(), user, id)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		api.Error(w, http.StatusNotFound, "order_not_found")
	case err != nil:
		api.Unavailable(w, err)
	default:
		api.JSON(w, http.StatusOK, order)
	}
}

func (s Service) list(w http.ResponseWriter, r *http.Request, user string) {
	q := r.URL.Query()
	limit, offset := 50, 0
	var err error
	if q.Has("limit") {
		limit, err = strconv.Atoi(q.Get("limit"))
	}
	if q.Has("offset") && err == nil {
		offset, err = strconv.Atoi(q.Get("offset"))
	}
	if err != nil || offset < 0 || limit < 1 || limit > 100 {
		api.Error(w, http.StatusBadRequest, "invalid_pagination")
		return
	}
	orders, err := s.List(r.Context(), user, limit, offset)
	if err != nil {
		api.Unavailable(w, err)
		return
	}
	api.JSON(w, http.StatusOK, orders)
}
