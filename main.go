package main

import (
	"context"
	"encoding/json"
	"log"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Syluxso/byz-platform/config"
	"github.com/Syluxso/byz-platform/httpx"
	"github.com/Syluxso/byz-platform/iam"
	"github.com/Syluxso/byz-platform/obs"
	"github.com/Syluxso/byz-platform/shutdown"
)

const serviceName = "byz-events"

// app holds the Kafka control plane's dependencies. main builds it from the
// environment; tests build it against an in-process broker.
type app struct {
	ka       *KafkaAdmin
	verifier *iam.Verifier
	logBuf   *obs.Buffer
}

func main() {
	logger, logBuf := obs.New(serviceName, obs.Options{})
	cfg := config.Load(serviceName, config.Service{Port: "8088"})
	ctx0 := context.Background()

	ka, err := NewKafkaAdmin(cfg.KafkaBrokers)
	if err != nil {
		log.Fatalf("kafka: %v", err)
	}
	verifier, err := iam.NewVerifier(ctx0, iam.Options{
		JWKSURL:  cfg.JWKSURL,
		Issuers:  cfg.Issuers,
		Audience: cfg.Audience,
		Realm:    serviceName,
		OnReject: obs.AuthRejected(serviceName),
	})
	if err != nil {
		log.Fatalf("jwks: %v", err)
	}

	a := &app{ka: ka, verifier: verifier, logBuf: logBuf}
	handler := httpx.Chain(a.routes(verifier.FromRequest),
		httpx.RequestID,
		httpx.CORS(corsOptions),
		obs.HTTPMetrics(serviceName),
		obs.RequestLogger(logger),
	)
	log.Printf("%s listening on http://%s brokers=%v jwks=%s", serviceName, cfg.Addr(), cfg.KafkaBrokers, cfg.JWKSURL)
	srv := &http.Server{Addr: cfg.Addr(), Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	if err := shutdown.Run(ctx0, srv, func(context.Context) error { ka.Close(); return nil }); err != nil {
		log.Fatalf("shutdown: %v", err)
	}
}

// corsOptions keeps what this service allowed before: any header, the full
// method list. Origin is reflected rather than "*", which browsers treat the
// same for requests without credentials.
var corsOptions = httpx.CORSOptions{
	AllowMethods: []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
	AllowHeaders: []string{"*"},
}

// routes keeps the HTTP contract the Admin UI already uses. auth is the
// bearer middleware; every /api/v1 route requires a valid IAM token and, as
// before, nothing more (Admin operators carry an organisation anyway).
func (a *app) routes(auth httpx.Middleware) *http.ServeMux {
	mux := http.NewServeMux()

	// Admin health catalog hits Spring-style actuator; keep it static.
	mux.HandleFunc("GET /actuator/health", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	// Readiness reaches the broker, which liveness never did.
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := a.ka.Ping(r.Context()); err != nil {
			httpx.WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "DOWN", "detail": "kafka: " + err.Error()})
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	mux.Handle("GET /metrics", obs.Metrics())

	protected := func(h http.HandlerFunc) http.Handler { return auth(h) }

	mux.Handle("GET /api/v1/topics", protected(func(w http.ResponseWriter, r *http.Request) {
		list, err := a.ka.ListTopics(r.Context())
		if err != nil {
			a.warn("topics", err)
			writeErr(w, wrapBadGateway("Failed to list topics", err))
			return
		}
		httpx.WriteJSON(w, http.StatusOK, list)
	}))
	mux.Handle("POST /api/v1/topics", protected(func(w http.ResponseWriter, r *http.Request) {
		var req CreateTopicRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httpx.WriteProblem(w, http.StatusBadRequest, "events.invalid_json", "invalid JSON body")
			return
		}
		detail, err := a.ka.CreateTopic(r.Context(), req)
		if err != nil {
			a.warn("topics", err)
			writeErr(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, detail)
	}))
	mux.Handle("POST /api/v1/topics/bootstrap", protected(func(w http.ResponseWriter, r *http.Request) {
		resp, err := a.ka.BootstrapPlatformTopics(r.Context())
		if err != nil {
			a.warn("bootstrap", err)
			writeErr(w, wrapBadGateway("Failed to bootstrap platform topics", err))
			return
		}
		httpx.WriteJSON(w, http.StatusOK, resp)
	}))
	mux.Handle("GET /api/v1/topics/{name}", protected(func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		if name == "bootstrap" {
			http.NotFound(w, r)
			return
		}
		detail, err := a.ka.GetTopic(r.Context(), name)
		if err != nil {
			a.warn("topics", err)
			writeErr(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, detail)
	}))
	mux.Handle("GET /api/v1/topics/{name}/messages", protected(func(w http.ResponseWriter, r *http.Request) {
		var limitPtr, partPtr *int
		if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil {
			limitPtr = &n
		}
		if n, err := strconv.Atoi(r.URL.Query().Get("partition")); err == nil {
			partPtr = &n
		}
		resp, err := a.ka.PeekRecent(r.Context(), r.PathValue("name"), partPtr, limitPtr)
		if err != nil {
			a.warn("peek", err)
			writeErr(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, resp)
	}))
	mux.Handle("GET /api/v1/consumer-groups", protected(func(w http.ResponseWriter, r *http.Request) {
		groups, err := a.ka.ListConsumerGroups(r.Context())
		if err != nil {
			a.warn("groups", err)
			writeErr(w, wrapBadGateway("Failed to list consumer groups", err))
			return
		}
		httpx.WriteJSON(w, http.StatusOK, groups)
	}))
	mux.Handle("GET /api/v1/consumer-groups/{id}/lag", protected(func(w http.ResponseWriter, r *http.Request) {
		lag, err := a.ka.GetGroupLag(r.Context(), r.PathValue("id"))
		if err != nil {
			a.warn("lag", err)
			writeErr(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, lag)
	}))
	mux.Handle("GET /api/v1/admin/logs", protected(obs.LogsHandler(a.logBuf).ServeHTTP))
	return mux
}

// warn records an operational warning under the sub-logger name the Admin
// log viewer shows, as the old in-memory buffer did, and on stderr.
func (a *app) warn(logger string, err error) {
	slog.Warn(err.Error(), "logger", logger)
}
