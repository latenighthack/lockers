package main

import (
	"fmt"
	"net"
	"net/http"

	"github.com/latenighthack/lockers/go/lockers"
)

// metricsAddr is --metrics-listen.
var metricsAddr string

// serveMetrics, when addr is set, installs a Prometheus sink as the host's
// Metrics and MetricsHandler and serves it at /metrics on its own listener.
func serveMetrics(addr string, cfg *lockers.Config) (stop func(), err error) {
	if addr == "" {
		return func() {}, nil
	}
	m := lockers.NewPrometheusMetrics()
	cfg.Metrics, cfg.MetricsHandler = m, m
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("metrics listener: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", m)
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	fmt.Printf("METRICS %s\n", ln.Addr())
	return func() { _ = srv.Close() }, nil
}
