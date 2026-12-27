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
	"github.com/redis/go-redis/v9"
)

const streamKey = "jobs:stream"

type App struct {
	db  *pgxpool.Pool
	rdb *redis.Client
}

type CreateJobRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

type Job struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	Status     string          `json:"status"`
	ResultPath *string         `json:"result_path,omitempty"`
	ErrorMsg   *string         `json:"error_msg,omitempty"`
	WorkerID   *string         `json:"worker_id,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	UpdatedAt  time.Time       `json:"updated_at"`
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (a *App) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	if err := a.db.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "db_down", "error": err.Error()})
		return
	}
	if err := a.rdb.Ping(ctx).Err(); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "redis_down", "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *App) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var req CreateJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if req.Type == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "type is required"})
		return
	}
	if len(req.Payload) == 0 {
		req.Payload = json.RawMessage(`{}`)
	}

	jobID := uuid.NewString()
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	// 1. Insert job row as queued
	_, err := a.db.Exec(ctx,
		`INSERT INTO jobs (id, type, payload, status) VALUES ($1, $2, $3, 'queued')`,
		jobID, req.Type, req.Payload,
	)
	if err != nil {
		log.Printf("db insert error: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to create job"})
		return
	}

	// 2. Push event to Redis Stream
	if err := a.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey,
		Values: map[string]any{
			"job_id":  jobID,
			"type":    req.Type,
			"payload": string(req.Payload),
		},
	}).Err(); err != nil {
		log.Printf("redis xadd error for job %s: %v", jobID, err)
		_, _ = a.db.Exec(ctx,
			`UPDATE jobs SET status='failed', error_msg=$2, updated_at=NOW() WHERE id=$1`,
			jobID, "enqueue failed: "+err.Error(),
		)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "failed to enqueue job"})
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{
		"id":     jobID,
		"status": "queued",
	})
}

func (a *App) handleGetJob(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	if _, err := uuid.Parse(jobID); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid job id"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	var j Job
	err := a.db.QueryRow(ctx, `
		SELECT id, type, payload, status, result_path, error_msg, worker_id, created_at, updated_at
		FROM jobs WHERE id = $1`, jobID,
	).Scan(&j.ID, &j.Type, &j.Payload, &j.Status, &j.ResultPath, &j.ErrorMsg, &j.WorkerID, &j.CreatedAt, &j.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
			return
		}
		log.Printf("db query error: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to fetch job"})
		return
	}

	writeJSON(w, http.StatusOK, j)
}

func main() {
	bindAddr := envOr("BIND_ADDR", "127.0.0.1")
	port := envOr("PORT", "8080")
	redisAddr := envOr("REDIS_ADDR", "127.0.0.1:6379")
	dbURL := envOr("DATABASE_URL", "postgres://postgres:postgres@127.0.0.1:5432/jobs?sslmode=disable")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	dbPool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("pgxpool init failed: %v", err)
	}
	defer dbPool.Close()

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer func() { _ = rdb.Close() }()

	app := &App{db: dbPool, rdb: rdb}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", app.handleHealth)
	mux.HandleFunc("POST /jobs", app.handleCreateJob)
	mux.HandleFunc("GET /jobs/{id}", app.handleGetJob)

	addr := bindAddr + ":" + port
	srv := &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("job-api listening on %s (redis=%s)", addr, redisAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutdown signal received, draining...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Println("job-api stopped cleanly")
}