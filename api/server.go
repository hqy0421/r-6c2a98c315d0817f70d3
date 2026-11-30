package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"metricferry/aggregate"
	"metricferry/identity"
	"metricferry/sampler"
	"metricferry/service"
)

type Server struct {
	Service *service.Service
	Logger  *slog.Logger
	Mux     *http.ServeMux
	MaxBody int64
}

func NewServer(svc *service.Service, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{Service: svc, Logger: logger, Mux: http.NewServeMux(), MaxBody: 8 << 20}
	s.routes()
	return s
}

func (s *Server) routes() {
	s.Mux.HandleFunc("GET /healthz", s.health)
	s.Mux.HandleFunc("POST /v1/clock-anchors", s.clock)
	s.Mux.HandleFunc("POST /v1/instances", s.instance)
	s.Mux.HandleFunc("POST /v1/samples:ingest", s.ingest)
	s.Mux.HandleFunc("GET /v1/metrics/{kind}/{uid}", s.metric)
	s.Mux.HandleFunc("POST /v1/checkpoints", s.checkpoint)
	s.Mux.HandleFunc("GET /v1/diagnostics", s.diagnostics)
	s.Mux.HandleFunc("GET /v1/generations", s.generations)
	s.Mux.HandleFunc("GET /v1/log", s.logFrames)
	// Faults are a validation boundary, not an implicit production switch.
	// The executable only exposes this route when explicitly enabled.
}

func (s *Server) Handler() http.Handler {
	return requestLog(s.Logger, recoverer(s.Mux))
}

func (s *Server) FaultHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		point := strings.TrimSpace(r.PathValue("point"))
		if point == "" {
			writeError(w, http.StatusBadRequest, "fault point is required")
			return
		}
		after, _ := strconv.Atoi(r.URL.Query().Get("after"))
		s.Service.Faults.Arm(point, after)
		writeJSON(w, http.StatusOK, map[string]any{"point": point, "after": after, "armed": true})
	}
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "summary": s.Service.Summary()})
}

func (s *Server) clock(w http.ResponseWriter, r *http.Request) {
	var anchor sampler.ClockAnchor
	if err := s.decode(r, &anchor); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.Service.AddClock(anchor); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, anchor)
}

func (s *Server) instance(w http.ResponseWriter, r *http.Request) {
	var instance identity.Instance
	if err := s.decode(r, &instance); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	registered, err := s.Service.RegisterInstance(instance)
	if err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, registered)
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	var batch sampler.Batch
	if err := s.decode(r, &batch); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	report, err := s.Service.Ingest(batch)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, service.ErrInjected) {
			status = http.StatusServiceUnavailable
		}
		writeError(w, status, err.Error())
		return
	}
	status := http.StatusAccepted
	if len(report.Batch.Rejected) == 0 {
		status = http.StatusCreated
	}
	writeJSON(w, status, report)
}

func (s *Server) metric(w http.ResponseWriter, r *http.Request) {
	kind := aggregate.QueryKind(r.PathValue("kind"))
	uid := r.PathValue("uid")
	start, err := time.Parse(time.RFC3339Nano, r.URL.Query().Get("start"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "start must be RFC3339Nano")
		return
	}
	end, err := time.Parse(time.RFC3339Nano, r.URL.Query().Get("end"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "end must be RFC3339Nano")
		return
	}
	coverage := 0.8
	if raw := r.URL.Query().Get("min_coverage"); raw != "" {
		coverage, err = strconv.ParseFloat(raw, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "min_coverage must be numeric")
			return
		}
	}
	result, err := s.Service.Query(aggregate.Query{Kind: kind, UID: uid, Start: start, End: end, MinCoverage: coverage})
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	status := http.StatusOK
	if result.Status == aggregate.StatusInsufficient {
		status = http.StatusUnprocessableEntity
	}
	if result.Status == aggregate.StatusNoMembers {
		status = http.StatusNotFound
	}
	writeJSON(w, status, result)
}

func (s *Server) checkpoint(w http.ResponseWriter, _ *http.Request) {
	manifest, err := s.Service.Checkpoint()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, manifest)
}

func (s *Server) diagnostics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Service.Diagnostics())
}

func (s *Server) generations(w http.ResponseWriter, r *http.Request) {
	node := strings.TrimSpace(r.URL.Query().Get("node"))
	if node == "" {
		writeError(w, http.StatusBadRequest, "node query parameter is required")
		return
	}
	cgroupID, err := strconv.ParseUint(r.URL.Query().Get("cgroup_id"), 10, 64)
	if r.URL.Query().Has("cgroup_id") && err != nil {
		writeError(w, http.StatusBadRequest, "cgroup_id must be numeric")
		return
	}
	if r.URL.Query().Has("cgroup_id") {
		chain, ok := s.Service.Registry.GenerationChain(node, cgroupID)
		if !ok {
			writeError(w, http.StatusNotFound, "no registered generation for node and cgroup id")
			return
		}
		writeJSON(w, http.StatusOK, chain)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": node, "chains": s.Service.Registry.GenerationChains(node, true)})
}

func (s *Server) logFrames(w http.ResponseWriter, _ *http.Request) {
	frames, err := s.Service.InspectLog()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, frames)
}

func (s *Server) decode(r *http.Request, value any) error {
	defer r.Body.Close()
	decoder := json.NewDecoder(io.LimitReader(r.Body, s.MaxBody))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return errors.New("request body must contain one JSON value")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]any{"error": http.StatusText(status), "detail": message, "status": status})
}

func recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				writeError(w, http.StatusInternalServerError, fmt.Sprint(recovered))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func requestLog(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		wrapped := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(wrapped, r)
		logger.Info("http request", "method", r.Method, "path", r.URL.Path, "status", wrapped.status, "duration", time.Since(started))
	})
}
