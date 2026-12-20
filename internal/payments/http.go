package payments

import (
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"vyshmarket/internal/api"
)

func (s Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /api/v1/accounts", api.Handler(s.create))
	mux.Handle("POST /api/v1/accounts/top-up", api.Handler(s.topUp))
	mux.Handle("GET /api/v1/accounts/balance", api.Handler(s.balance))
	return mux
}

func (s Service) create(w http.ResponseWriter, r *http.Request, user string) {
	account, err := s.Create(r.Context(), user)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		api.Error(w, http.StatusConflict, "account_exists")
	case err != nil:
		api.Unavailable(w, err)
	default:
		api.JSON(w, http.StatusCreated, account)
	}
}

func (s Service) topUp(w http.ResponseWriter, r *http.Request, user string) {
	var body struct {
		Amount int64 `json:"amount"`
	}
	if !api.Decode(w, r, &body) {
		return
	}
	if body.Amount <= 0 {
		api.Error(w, http.StatusBadRequest, "invalid_amount")
		return
	}
	account, err := s.TopUp(r.Context(), user, body.Amount)
	respond(w, account, err)
}

func (s Service) balance(w http.ResponseWriter, r *http.Request, user string) {
	account, err := s.Balance(r.Context(), user)
	respond(w, account, err)
}

func respond(w http.ResponseWriter, account Account, err error) {
	var dbErr *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		api.Error(w, http.StatusNotFound, "account_not_found")
	case errors.As(err, &dbErr) && dbErr.Code == "22003":
		api.Error(w, http.StatusConflict, "balance_overflow")
	case err != nil:
		api.Unavailable(w, err)
	default:
		api.JSON(w, http.StatusOK, account)
	}
}
