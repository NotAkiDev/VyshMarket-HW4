package tests

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"vyshmarket/internal/events"
	"vyshmarket/internal/orders"
	"vyshmarket/internal/payments"
)

type client struct {
	t    *testing.T
	base string
	user string
}

func newClient(t *testing.T) client {
	url := os.Getenv("TEST_BASE_URL")
	if url == "" {
		t.Skip("set TEST_BASE_URL or run docker compose run --rm tests")
	}
	return client{t: t, base: url + "/api/v1", user: "test-" + rand.Text()}
}

func (c client) request(method, path, body string, want int, dst any) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, strings.NewReader(body))
	check(c.t, err)
	req.Header.Set("X-User-ID", c.user)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	check(c.t, err)
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	check(c.t, err)
	if res.StatusCode != want {
		c.t.Fatalf("%s %s: got %d %s, want %d", method, path, res.StatusCode, data, want)
	}
	if dst != nil {
		check(c.t, json.Unmarshal(data, dst))
	}
}

func (c client) checkout(amount int64) orders.Order {
	c.t.Helper()
	var order orders.Order
	body := fmt.Sprintf(`{"amount":%d,"description":"Кружка"}`, amount)
	c.request("POST", "/orders", body, 202, &order)
	if order.Status != "NEW" || order.UserID != c.user || order.Amount != amount || order.Description != "Кружка" || !events.ValidOrderID(order.ID) {
		c.t.Fatalf("unexpected order: %+v", order)
	}
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		var current orders.Order
		c.request("GET", "/orders/"+order.ID, "", 200, &current)
		if current.Status != "NEW" {
			return current
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("order %s is still NEW", order.ID)
	return orders.Order{}
}

func (c client) balance(want int64) {
	c.t.Helper()
	var account payments.Account
	c.request("GET", "/accounts/balance", "", 200, &account)
	if account.UserID != c.user || account.Balance != want {
		c.t.Fatalf("got %+v, want balance %d", account, want)
	}
}

func TestCheckout(t *testing.T) {
	c := newClient(t)
	c.request("GET", "/accounts/balance", "", 404, nil)
	c.request("POST", "/accounts/top-up", `{"amount":1}`, 404, nil)
	missing := c.checkout(1)
	if missing.Status != "CANCELLED" || missing.FailureReason == nil || *missing.FailureReason != events.NoAccount {
		t.Fatalf("expected missing account: %+v", missing)
	}

	c.request("POST", "/accounts", "", 201, nil)
	c.request("POST", "/accounts", "", 409, nil)
	c.balance(0)
	c.request("POST", "/accounts/top-up", `{"amount":50000}`, 200, nil)
	paid := c.checkout(12500)
	if paid.Status != "FINISHED" || paid.FailureReason != nil {
		t.Fatalf("expected successful payment: %+v", paid)
	}
	c.balance(37500)
	declined := c.checkout(37501)
	if declined.Status != "CANCELLED" || declined.FailureReason == nil || *declined.FailureReason != events.InsufficientFunds {
		t.Fatalf("expected insufficient funds: %+v", declined)
	}
	c.balance(37500)

	var list []orders.Order
	c.request("GET", "/orders?limit=1&offset=1", "", 200, &list)
	if len(list) != 1 || list[0].ID != paid.ID {
		t.Fatalf("unexpected page: %+v", list)
	}
	other := newClient(t)
	other.request("GET", "/orders/"+paid.ID, "", 404, nil)
	other.request("GET", "/orders", "", 200, &list)
	if list == nil || len(list) != 0 {
		t.Fatalf("unexpected orders: %+v", list)
	}
}

func TestRedelivery(t *testing.T) {
	c := newClient(t)
	url := os.Getenv("TEST_NATS_URL")
	if url == "" {
		t.Skip("set TEST_NATS_URL or run docker compose run --rm tests")
	}
	nc, err := nats.Connect(url)
	check(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	check(t, err)
	c.request("POST", "/accounts", "", 201, nil)
	c.request("POST", "/accounts/top-up", `{"amount":1000}`, 200, nil)
	order := c.checkout(200)
	if order.Status != "FINISHED" {
		t.Fatal(order.Status)
	}
	data, err := json.Marshal(events.Request{OrderID: order.ID, UserID: c.user, Amount: order.Amount})
	check(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var last uint64
	for range 5 {
		ack, err := js.Publish(ctx, events.PaymentRequested, data, jetstream.WithMsgID(rand.Text()))
		check(t, err)
		if ack.Duplicate {
			t.Fatal("broker filtered test message")
		}
		last = ack.Sequence
	}
	consumer, err := js.Consumer(ctx, "MARKET", "payments")
	check(t, err)
	for {
		info, err := consumer.Info(ctx)
		check(t, err)
		if info.AckFloor.Stream >= last {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if c.checkout(800).Status != "FINISHED" {
		t.Fatal("second order failed after redelivery")
	}
	c.balance(0)
}

func TestBalanceOverflow(t *testing.T) {
	c := newClient(t)
	c.request("POST", "/accounts", "", 201, nil)
	c.request("POST", "/accounts/top-up", `{"amount":9223372036854775807}`, 200, nil)
	c.request("POST", "/accounts/top-up", `{"amount":1}`, 409, nil)
	c.balance(9223372036854775807)
}
