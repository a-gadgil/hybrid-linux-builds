package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

type ingestRequest struct {
	Source  string          `json:"source"`
	Payload json.RawMessage `json:"payload"`
}

type eventRecord struct {
	ID          string          `json:"id"`
	Source      string          `json:"source"`
	Payload     json.RawMessage `json:"payload"`
	Status      string          `json:"status"`
	Result      json.RawMessage `json:"result,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	ProcessedAt *time.Time      `json:"processed_at,omitempty"`
}

func main() {
	listenAddr := envOr("API_LISTEN_ADDR", "127.0.0.1:8080")
	dbURL := envOr("DATABASE_URL", "postgres://lab_api:CHANGE_ME_API@127.0.0.1:5432/labdb?sslmode=disable")
	natsURL := envOr("NATS_URL", nats.DefaultURL)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	nc, err := nats.Connect(natsURL, nats.Name("lab-api"))
	if err != nil {
		log.Fatalf("nats.Connect: %v", err)
	}
	defer nc.Close()

	js, err := nc.JetStream()
	if err != nil {
		log.Fatalf("JetStream: %v", err)
	}

	if _, err := js.StreamInfo("EVENTS"); err != nil {
		_, err = js.AddStream(&nats.StreamConfig{
			Name:     "EVENTS",
			Subjects: []string{"events.>"},
			Storage:  nats.FileStorage,
		})
		if err != nil {
			log.Fatalf("AddStream: %v", err)
		}
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, "db unreachable", http.StatusServiceUnavailable)
			return
		}
		if !nc.IsConnected() {
			http.Error(w, "nats unreachable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	mux.HandleFunc("POST /events", func(w http.ResponseWriter, r *http.Request) {
		var req ingestRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Source == "" || len(req.Payload) == 0 {
			http.Error(w, "invalid JSON: require source and payload", http.StatusBadRequest)
			return
		}

		id := uuid.New().String()
		_, err := pool.Exec(
			r.Context(),
			`INSERT INTO events (id, source, payload, status) VALUES ($1, $2, $3, 'pending')`,
			id, req.Source, req.Payload,
		)
		if err != nil {
			log.Printf("db insert failed: %v", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		if _, err := js.Publish("events.new", []byte(id)); err != nil {
			log.Printf("nats publish failed for %s: %v", id, err)
			http.Error(w, "broker error", http.StatusBadGateway)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"id": id, "status": "pending"})
	})

	mux.HandleFunc("GET /events/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		var ev eventRecord
		err := pool.QueryRow(
			r.Context(),
			`SELECT id, source, payload, status, result, created_at, processed_at FROM events WHERE id = $1`,
			id,
		).Scan(&ev.ID, &ev.Source, &ev.Payload, &ev.Status, &ev.Result, &ev.CreatedAt, &ev.ProcessedAt)

		if errors.Is(err, pgx.ErrNoRows) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if err != nil {
			log.Printf("db query failed: %v", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ev)
	})

	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("lab-api listening on %s", listenAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("ListenAndServe: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
