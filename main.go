package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/MicahParks/keyfunc/v3"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	port := env("PORT", "8088")
	bind := env("BIND", "0.0.0.0")
	bootstrap := env("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
	jwksURL := env("IAM_JWKS_URL", "https://iam.byzantineapp.dev/.well-known/jwks.json")

	brokers := splitCSV(bootstrap)
	ka, err := NewKafkaAdmin(brokers)
	if err != nil {
		log.Fatalf("kafka: %v", err)
	}
	defer ka.Close()

	logs := NewLogBuffer()
	logs.Add("INFO", "byz-events", "starting byz-events (Go Kafka control plane)", nil)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	jwks, err := keyfunc.NewDefaultCtx(ctx, []string{jwksURL})
	if err != nil {
		log.Fatalf("jwks: %v", err)
	}

	mux := http.NewServeMux()

	// Admin health catalog hits Spring-style actuator.
	mux.HandleFunc("/actuator/health", withCORS(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	}))
	mux.HandleFunc("/healthz", withCORS(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	}))

	auth := func(h http.HandlerFunc) http.HandlerFunc { return withCORS(withJWT(jwks, h)) }

	mux.HandleFunc("/api/v1/topics", auth(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			list, err := ka.ListTopics(r.Context())
			if err != nil {
				logs.Add("WARN", "topics", err.Error(), nil)
				writeErr(w, wrapBadGateway("Failed to list topics", err))
				return
			}
			writeJSON(w, http.StatusOK, list)
		case http.MethodPost:
			var req CreateTopicRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeProblem(w, http.StatusBadRequest, "Bad Request", "invalid JSON body")
				return
			}
			detail, err := ka.CreateTopic(r.Context(), req)
			if err != nil {
				logs.Add("WARN", "topics", err.Error(), nil)
				writeErr(w, err)
				return
			}
			writeJSON(w, http.StatusCreated, detail)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))

	mux.HandleFunc("/api/v1/topics/bootstrap", auth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		resp, err := ka.BootstrapPlatformTopics(r.Context())
		if err != nil {
			logs.Add("WARN", "bootstrap", err.Error(), nil)
			writeErr(w, wrapBadGateway("Failed to bootstrap platform topics", err))
			return
		}
		writeJSON(w, http.StatusOK, resp)
	}))

	mux.HandleFunc("/api/v1/topics/", auth(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/v1/topics/")
		if path == "" || path == "bootstrap" {
			http.NotFound(w, r)
			return
		}

		// /{name}/messages or /{name}
		name := path
		wantMessages := false
		if strings.HasSuffix(path, "/messages") {
			wantMessages = true
			name = strings.TrimSuffix(path, "/messages")
			name = strings.TrimSuffix(name, "/")
		}
		name = strings.Trim(name, "/")
		if name == "" || strings.Contains(name, "/") {
			http.NotFound(w, r)
			return
		}

		if wantMessages {
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			var limitPtr *int
			if v := r.URL.Query().Get("limit"); v != "" {
				n, err := strconv.Atoi(v)
				if err == nil {
					limitPtr = &n
				}
			}
			var partPtr *int
			if v := r.URL.Query().Get("partition"); v != "" {
				n, err := strconv.Atoi(v)
				if err == nil {
					partPtr = &n
				}
			}
			resp, err := ka.PeekRecent(r.Context(), name, partPtr, limitPtr)
			if err != nil {
				logs.Add("WARN", "peek", err.Error(), nil)
				writeErr(w, err)
				return
			}
			writeJSON(w, http.StatusOK, resp)
			return
		}

		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		detail, err := ka.GetTopic(r.Context(), name)
		if err != nil {
			logs.Add("WARN", "topics", err.Error(), nil)
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, detail)
	}))

	mux.HandleFunc("/api/v1/consumer-groups", auth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		groups, err := ka.ListConsumerGroups(r.Context())
		if err != nil {
			logs.Add("WARN", "groups", err.Error(), nil)
			writeErr(w, wrapBadGateway("Failed to list consumer groups", err))
			return
		}
		writeJSON(w, http.StatusOK, groups)
	}))

	mux.HandleFunc("/api/v1/consumer-groups/", auth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, "/api/v1/consumer-groups/")
		if !strings.HasSuffix(rest, "/lag") {
			http.NotFound(w, r)
			return
		}
		groupID := strings.TrimSuffix(rest, "/lag")
		groupID = strings.Trim(groupID, "/")
		if groupID == "" {
			http.NotFound(w, r)
			return
		}
		lag, err := ka.GetGroupLag(r.Context(), groupID)
		if err != nil {
			logs.Add("WARN", "lag", err.Error(), nil)
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, lag)
	}))

	mux.HandleFunc("/api/v1/admin/logs", auth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		lines := 200
		if v := r.URL.Query().Get("lines"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				lines = n
			}
		}
		level := r.URL.Query().Get("level")
		writeJSON(w, http.StatusOK, logs.Tail(lines, level))
	}))

	addr := bind + ":" + port
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		log.Printf("byz-events listening on http://%s brokers=%s jwks=%s", addr, bootstrap, jwksURL)
		logs.Add("INFO", "byz-events", "listening on "+addr, nil)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	<-ctx.Done()
	shutdown, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	_ = srv.Shutdown(shutdown)
	log.Printf("shutdown")
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
