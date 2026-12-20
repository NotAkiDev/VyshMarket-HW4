package events

import (
	"errors"
	"regexp"
)

const (
	PaymentRequested = "market.payment.requested"
	PaymentCompleted = "market.payment.completed"

	NoAccount         = "ACCOUNT_NOT_FOUND"
	InsufficientFunds = "INSUFFICIENT_FUNDS"
)

var (
	ErrInvalid = errors.New("invalid event")
	userID     = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
	orderID    = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

func ValidUserID(id string) bool  { return userID.MatchString(id) }
func ValidOrderID(id string) bool { return orderID.MatchString(id) }

type Request struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
}

func (r Request) Valid() bool {
	return ValidOrderID(r.OrderID) && ValidUserID(r.UserID) && r.Amount > 0
}

type Result struct {
	OrderID string `json:"order_id"`
	Paid    bool   `json:"paid"`
	Reason  string `json:"reason,omitempty"`
}

func (r Result) Valid() bool {
	if !ValidOrderID(r.OrderID) {
		return false
	}
	if r.Paid {
		return r.Reason == ""
	}
	return r.Reason == NoAccount || r.Reason == InsufficientFunds
}
