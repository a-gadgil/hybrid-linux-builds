package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/lib/pq"
)

type Server struct {
	db      *sql.DB
	blobDir string
}

type ObjectMeta struct {
	Key       string    `json:"key"`
	SHA256    string    `json:"sha256"`
	SizeBytes int64     `json:"size_bytes"`
	CreatedAt time.Time `json:"created_at"`
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func (s *Server) safePath(key string) (string, bool) {
	clean := filepath.Clean("/" + key)
	if clean == "/" || strings.Contains(clean, "..") {
		return "", false
	}
	return filepath.Join(s.blobDir, strings.TrimPrefix(clean, "/")), true
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if err := s.db.PingContext(r.Context()); err != nil {
		http.Error(w, "db unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	target, ok := s.safePath(key)
	if !ok {
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
		http.Error(w, "mkdir failed", http.StatusInternalServerError)
		return
	}

	tmp, err := os.CreateTemp(filepath.Dir(target), ".upload-*")
	if err != nil {
		http.Error(w, "temp file failed", http.StatusInternalServerError)
		return
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}()

	hasher := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, hasher), r.Body)
	if err != nil {
		http.Error(w, "write failed", http.StatusInternalServerError)
		return
	}
	if err := tmp.Sync(); err != nil {
		http.Error(w, "fsync failed", http.StatusInternalServerError)
		return
	}
	if err := tmp.Close(); err != nil {
		http.Error(w, "close failed", http.StatusInternalServerError)
		return
	}
	if err := os.Chmod(tmpPath, 0o640); err != nil {
		http.Error(w, "chmod failed", http.StatusInternalServerError)
		return
	}
	if err := os.Rename(tmpPath, target); err != nil {
		http.Error(w, "rename failed", http.StatusInternalServerError)
		return
	}

	sum := hex.EncodeToString(hasher.Sum(nil))
	_, err = s.db.ExecContext(r.Context(), `
		INSERT INTO objects (key, sha256, size_bytes, created_at)
		VALUES ($1, $2, $3, NOW())
		ON CONFLICT (key) DO UPDATE
		SET sha256 = EXCLUDED.sha256, size_bytes = EXCLUDED.size_bytes, created_at = NOW()
	`, key, sum, n)
	if err != nil {
		http.Error(w, "metadata write failed", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(ObjectMeta{Key: key, SHA256: sum, SizeBytes: n, CreatedAt: time.Now().UTC()})
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, key string) {
	target, ok := s.safePath(key)
	if !ok {
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}
	var sum string
	if err := s.db.QueryRowContext(r.Context(), `SELECT sha256 FROM objects WHERE key = $1`, key).Scan(&sum); err == sql.ErrNoRows {
		http.Error(w, "not found", http.StatusNotFound)
		return
	} else if err != nil {
		http.Error(w, "db error", http.StatusInternalServerError)
		return
	}

	f, err := os.Open(target)
	if err != nil {
		http.Error(w, "blob missing", http.StatusNotFound)
		return
	}
	defer f.Close()

	w.Header().Set("ETag", `"`+sum+`"`)
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = io.Copy(w, f)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request, key string) {
	target, ok := s.safePath(key)
	if !ok {
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}
	_, _ = s.db.ExecContext(r.Context(), `DELETE FROM objects WHERE key = $1`, key)
	_ = os.Remove(target)
	w.WriteHeader(http.StatusNoContent)
}

func main() {
	addr := envOr("LISTEN_ADDR", "127.0.0.1:8080")
	dsn := envOr("DATABASE_URL", "postgres://objstore@localhost/objstore?sslmode=disable")
	blobDir := envOr("BLOB_DIR", "/var/lib/objstore/blobs")

	if err := os.MkdirAll(blobDir, 0o750); err != nil {
		log.Fatalf("mkdir %s: %v", blobDir, err)
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		log.Fatalf("sql.Open: %v", err)
	}
	if err := db.Ping(); err != nil {
		log.Fatalf("db.Ping: %v", err)
	}

	s := &Server{db: db, blobDir: blobDir}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/objects/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/objects/")
		if key == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodPut:
			s.handlePut(w, r, key)
		case http.MethodGet:
			s.handleGet(w, r, key)
		case http.MethodDelete:
			s.handleDelete(w, r, key)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	log.Printf("objstore listening on %s (blobs=%s)", addr, blobDir)
	log.Fatal(http.ListenAndServe(addr, mux))
}