package api

import (
	"encoding/json"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

// HTTPServer provides an HTTP API for rate limiting.
type HTTPServer struct {
	limiter limiter.RateLimiter
	metrics *Metrics
	router  *chi.Mux
}

// NewHTTPServer creates a new HTTP server.
func NewHTTPServer(l limiter.RateLimiter, m *Metrics) *HTTPServer {
	s := &HTTPServer{
		limiter: l,
		metrics: m,
		router:  chi.NewRouter(),
	}

	s.setupRoutes()
	return s
}

func (s *HTTPServer) setupRoutes() {
	s.router.Use(middleware.Logger)
	s.router.Use(middleware.Recoverer)
	s.router.Use(middleware.RequestID)
	s.router.Use(middleware.RealIP)

	// Health endpoints
	s.router.Get("/health", s.handleHealth)
	s.router.Get("/ready", s.handleReady)

	// Metrics endpoint
	if s.metrics != nil {
		s.router.Handle("/metrics", s.metrics.Handler())
	}

	// Rate limit endpoints
	s.router.Route("/v1", func(r chi.Router) {
		r.Post("/allow", s.handleAllow)
		r.Post("/allow/{key}", s.handleAllowKey)
		r.Delete("/reset/{key}", s.handleReset)
		r.Get("/status/{key}", s.handleStatus)
	})
}

// Handler returns the HTTP handler.
func (s *HTTPServer) Handler() http.Handler {
	return s.router
}

// AllowRequest is the request body for the allow endpoint.
type AllowRequest struct {
	Key   string `json:"key"`
	Count int64  `json:"count,omitempty"`
}

// AllowResponse is the response body for the allow endpoint.
type AllowResponse struct {
	Allowed      bool  `json:"allowed"`
	Remaining    int64 `json:"remaining"`
	Limit        int64 `json:"limit"`
	ResetAt      int64 `json:"reset_at"`
	RetryAfterMs int64 `json:"retry_after_ms,omitempty"`
}

// ErrorResponse is the response body for errors.
type ErrorResponse struct {
	Error string `json:"error"`
}

func (s *HTTPServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "healthy",
		"version": "1.0.0",
	})
}

func (s *HTTPServer) handleReady(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "ready",
	})
}

func (s *HTTPServer) handleAllow(w http.ResponseWriter, r *http.Request) {
	var req AllowRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if req.Key == "" {
		s.writeError(w, http.StatusBadRequest, "key is required")
		return
	}

	if req.Count <= 0 {
		req.Count = 1
	}

	s.checkRateLimit(w, r, req.Key, req.Count)
}

func (s *HTTPServer) handleAllowKey(w http.ResponseWriter, r *http.Request) {
	key := chi.URLParam(r, "key")
	if key == "" {
		s.writeError(w, http.StatusBadRequest, "key is required")
		return
	}

	count := int64(1)
	if countStr := r.URL.Query().Get("count"); countStr != "" {
		var err error
		count, err = strconv.ParseInt(countStr, 10, 64)
		if err != nil || count <= 0 {
			s.writeError(w, http.StatusBadRequest, "invalid count")
			return
		}
	}

	s.checkRateLimit(w, r, key, count)
}

func (s *HTTPServer) checkRateLimit(w http.ResponseWriter, r *http.Request, key string, count int64) {
	start := time.Now()
	result, err := s.limiter.AllowN(r.Context(), key, count)
	duration := time.Since(start)

	if s.metrics != nil {
		s.metrics.RecordRequest(ruleName(s.limiter, key), result != nil && result.Allowed, duration)
	}

	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "rate limit check failed")
		return
	}

	resp := AllowResponse{
		Allowed:      result.Allowed,
		Remaining:    result.Remaining,
		Limit:        result.Limit,
		ResetAt:      result.ResetAt.UnixMilli(),
		RetryAfterMs: result.RetryAfter.Milliseconds(),
	}

	// Headers must be set before WriteHeader
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-RateLimit-Limit", strconv.FormatInt(result.Limit, 10))
	w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(result.Remaining, 10))
	w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(result.ResetAt.Unix(), 10))

	if !result.Allowed {
		// Round up: a truncated "0" would tell clients to retry immediately.
		w.Header().Set("Retry-After", strconv.FormatInt(int64(math.Ceil(result.RetryAfter.Seconds())), 10))
		w.WriteHeader(http.StatusTooManyRequests)
	}

	json.NewEncoder(w).Encode(resp)
}

func (s *HTTPServer) handleReset(w http.ResponseWriter, r *http.Request) {
	key := chi.URLParam(r, "key")
	if key == "" {
		s.writeError(w, http.StatusBadRequest, "key is required")
		return
	}

	err := s.limiter.Reset(r.Context(), key)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "reset failed")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"success": true})
}

func (s *HTTPServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	key := chi.URLParam(r, "key")
	if key == "" {
		s.writeError(w, http.StatusBadRequest, "key is required")
		return
	}

	// Check with 0 tokens to get current status without consuming
	result, err := s.limiter.AllowN(r.Context(), key, 0)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "status check failed")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"remaining": result.Remaining,
		"limit":     result.Limit,
		"reset_at":  result.ResetAt.UnixMilli(),
	})
}

func (s *HTTPServer) writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(ErrorResponse{Error: message})
}
