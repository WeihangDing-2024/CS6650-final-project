// Package platform is the shared service template. Every service in the
// project (order-api, inventory, worker) builds its HTTP server from here so
// that logging, request IDs, metrics, health checks and shutdown behave the
// same way everywhere.
//
// A new service only needs:
//
//	srv := platform.New("my-service", "8082")   // name, default port
//	srv.Router.POST("/things", handler)
//	srv.Run()
package platform

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// RequestIDHeader carries the request id back to the client. It is not
// forwarded to other services: across services, trace an order by order_id.
const RequestIDHeader = "X-Request-ID"

const requestIDKey = "request_id"

// RED metrics, shared by every service. The "service" label lets one Grafana
// dashboard show all of them; "endpoint" is the route template, not the raw
// path, so label cardinality stays bounded.
var (
	requestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "Total HTTP requests.",
	}, []string{"service", "method", "endpoint", "status"})

	requestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request latency in seconds.",
		Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
	}, []string{"service", "method", "endpoint"})

	inFlight = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "http_requests_in_flight",
		Help: "HTTP requests currently being served.",
	}, []string{"service"})
)

// Server bundles the router with the service's name and logger.
type Server struct {
	Name   string
	Router *gin.Engine
	Log    *slog.Logger
	Port   string
}

// New builds a gin engine with the standard middleware and the /healthz and
// /metrics endpoints already registered. The service listens on the PORT
// environment variable if set, otherwise on defaultPort (project convention:
// order-api 8081, inventory 8082, worker 8083 -- infra/prometheus/prometheus.yml
// scrapes these).
func New(name, defaultPort string) *Server {
	gin.SetMode(gin.ReleaseMode)
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", name)
	slog.SetDefault(log)

	r := gin.New()
	r.Use(gin.Recovery(), requestID(), observe(name, log))
	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok", "service": name}) })
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	return &Server{Name: name, Router: r, Log: log, Port: Env("PORT", defaultPort)}
}

// Run serves until SIGINT/SIGTERM, then drains in-flight requests. ECS sends
// SIGTERM before stopping a task, so a scale-in does not cut off orders.
func (s *Server) Run() {
	httpSrv := &http.Server{
		Addr:              ":" + s.Port,
		Handler:           s.Router,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		s.Log.Info("listening", "port", s.Port)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.Log.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	s.Log.Info("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(ctx)
}

// RequestID returns the request ID attached by the middleware.
func RequestID(c *gin.Context) string { return c.GetString(requestIDKey) }

// Logger returns the default logger with this request's ID already attached,
// so every line a handler writes can be joined with the access log.
func Logger(c *gin.Context) *slog.Logger { return slog.Default().With("request_id", RequestID(c)) }

// requestID reuses the caller's X-Request-ID or mints one, and echoes it back.
func requestID() gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.GetHeader(RequestIDHeader)
		if id == "" {
			id = uuid.NewString()
		}
		c.Set(requestIDKey, id)
		c.Header(RequestIDHeader, id)
		c.Next()
	}
}

// observe records RED metrics and writes one JSON access-log line per request.
func observe(service string, log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.URL.Path == "/metrics" {
			c.Next()
			return
		}
		start := time.Now()
		inFlight.WithLabelValues(service).Inc()
		c.Next()
		inFlight.WithLabelValues(service).Dec()

		endpoint := c.FullPath()
		if endpoint == "" {
			endpoint = "unmatched"
		}
		status := c.Writer.Status()
		elapsed := time.Since(start)
		requestsTotal.WithLabelValues(service, c.Request.Method, endpoint, strconv.Itoa(status)).Inc()
		requestDuration.WithLabelValues(service, c.Request.Method, endpoint).Observe(elapsed.Seconds())

		log.Info("request",
			"request_id", RequestID(c),
			"method", c.Request.Method,
			"endpoint", endpoint,
			"status", status,
			"latency_ms", float64(elapsed.Microseconds())/1000,
		)
	}
}

// Env reads a string setting with a default.
func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// EnvInt reads an integer setting with a default. An unset or empty
// variable gives def; a value that does not parse stops the service (see
// badEnv).
func EnvInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		badEnv(key, v, err)
		return def
	}
	return n
}

// EnvDuration reads a duration setting ("300ms", "2s") with a default. An
// unset or empty variable gives def; a value that does not parse ("2" with no
// unit) stops the service (see badEnv).
func EnvDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		badEnv(key, v, err)
		return def
	}
	return d
}

// badEnv logs a setting that does not parse and exits. Falling back to the
// default would start the service normally and run an experiment with a
// different config than the one written down, which nobody would notice.
func badEnv(key, value string, err error) {
	slog.Error("bad config: "+key+" does not parse", "var", key, "value", value, "err", err)
	exit(1)
}

// exit is os.Exit, replaced in tests.
var exit = os.Exit
