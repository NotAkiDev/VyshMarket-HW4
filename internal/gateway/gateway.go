package gateway

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"

	"vyshmarket/internal/api"
)

func Handler(orders, payments, docs string) (http.Handler, error) {
	mux := http.NewServeMux()
	for prefix, address := range map[string]string{
		"/api/v1/orders":   orders,
		"/api/v1/accounts": payments,
		"/docs":            docs,
	} {
		target, err := url.Parse(address)
		if err != nil || target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") {
			return nil, fmt.Errorf("invalid upstream for %s", prefix)
		}
		proxy := &httputil.ReverseProxy{
			Rewrite: func(req *httputil.ProxyRequest) {
				req.SetURL(target)
			},
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
				slog.Error("upstream unavailable", "upstream", prefix, "error", err)
				api.Error(w, http.StatusBadGateway, "upstream_unavailable")
			},
		}
		if prefix == "/docs" {
			mux.Handle(prefix+"/", http.StripPrefix(prefix, proxy))
			continue
		}
		mux.Handle(prefix, proxy)
		mux.Handle(prefix+"/", proxy)
	}
	mux.Handle("GET /{$}", http.RedirectHandler("/docs/", http.StatusFound))
	return mux, nil
}
