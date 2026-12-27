// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 kept contributors

// Command transcode is a self-hostable replacement for Amazon Elastic
// Transcoder. It exposes an Elastic Transcoder-shaped subset of the
// 2012-09-25 API (presets, pipelines, jobs) and runs ffmpeg to do the work.
package main

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	serviceName = "transcode"
	version     = "0.1.0"
	apiPrefix   = "/2012-09-25"
)

type config struct {
	APIKey  string
	Port    string
	DataDir string
	FFmpeg  string
	Workers int
}

func configFromEnv() config {
	c := config{
		APIKey:  os.Getenv("KEPT_API_KEY"),
		Port:    envOr("PORT", "8081"),
		DataDir: envOr("KEPT_DATA", "./data"),
		FFmpeg:  envOr("KEPT_FFMPEG", "ffmpeg"),
		Workers: 1,
	}
	if n, err := strconv.Atoi(os.Getenv("KEPT_WORKERS")); err == nil && n > 0 {
		c.Workers = n
	}
	return c
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	cfg := configFromEnv()
	srv, err := newServer(cfg)
	if err != nil {
		log.Fatalf("transcode: %v", err)
	}
	srv.start()
	addr := ":" + cfg.Port
	log.Printf("transcode %s listening on %s (data %s, %d worker(s))", version, addr, cfg.DataDir, cfg.Workers)
	hs := &http.Server{Addr: addr, Handler: srv.handler(), ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(hs.ListenAndServe())
}

type server struct {
	cfg   config
	store *store
	queue chan string

	closeOnce sync.Once
	workers   sync.WaitGroup
}

func newServer(cfg config) (*server, error) {
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	st, err := openStore(filepath.Join(cfg.DataDir, "transcode.json"))
	if err != nil {
		return nil, err
	}
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	return &server{cfg: cfg, store: st, queue: make(chan string, 1024)}, nil
}

func (s *server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "service": serviceName, "version": version})
	})

	mux.HandleFunc("GET "+apiPrefix+"/presets", s.listPresets)
	mux.HandleFunc("POST "+apiPrefix+"/presets", s.createPreset)
	mux.HandleFunc("GET "+apiPrefix+"/presets/{id}", s.getPreset)
	mux.HandleFunc("PUT "+apiPrefix+"/presets/{id}", s.updatePreset)
	mux.HandleFunc("DELETE "+apiPrefix+"/presets/{id}", s.deletePreset)

	mux.HandleFunc("GET "+apiPrefix+"/pipelines", s.listPipelines)
	mux.HandleFunc("POST "+apiPrefix+"/pipelines", s.createPipeline)
	mux.HandleFunc("GET "+apiPrefix+"/pipelines/{id}", s.getPipeline)
	mux.HandleFunc("PUT "+apiPrefix+"/pipelines/{id}", s.updatePipeline)
	mux.HandleFunc("DELETE "+apiPrefix+"/pipelines/{id}", s.deletePipeline)

	mux.HandleFunc("GET "+apiPrefix+"/jobs", s.listJobs)
	mux.HandleFunc("POST "+apiPrefix+"/jobs", s.createJob)
	mux.HandleFunc("GET "+apiPrefix+"/jobs/{id}", s.getJob)
	mux.HandleFunc("DELETE "+apiPrefix+"/jobs/{id}", s.cancelJob)
	mux.HandleFunc("GET "+apiPrefix+"/jobsByPipeline/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"Jobs": s.store.listJobs(r.PathValue("id"), "")})
	})
	mux.HandleFunc("GET "+apiPrefix+"/jobsByStatus/{status}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"Jobs": s.store.listJobs("", r.PathValue("status"))})
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not found")
	})
	return s.auth(mux)
}

// auth enforces KEPT_API_KEY on every route except /healthz.
func (s *server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.APIKey != "" && r.URL.Path != "/healthz" {
			got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok || subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.APIKey)) != 1 {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeError(w, http.StatusUnauthorized, "missing or invalid API key")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// ---- presets ----

func (s *server) listPresets(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"Presets": s.store.listPresets()})
}

func (s *server) getPreset(w http.ResponseWriter, r *http.Request) {
	p, ok := s.store.getPreset(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, "preset not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"Preset": p})
}

func (s *server) createPreset(w http.ResponseWriter, r *http.Request) {
	var p Preset
	if !readJSON(w, r, &p) {
		return
	}
	if err := p.validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	p.Id = newID()
	p.Type = "Custom"
	if err := s.store.putPreset(&p); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"Preset": &p})
}

func (s *server) updatePreset(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	old, ok := s.store.getPreset(id)
	if !ok {
		writeError(w, http.StatusNotFound, "preset not found")
		return
	}
	if old.Type == "System" {
		writeError(w, http.StatusConflict, "system presets cannot be changed")
		return
	}
	var p Preset
	if !readJSON(w, r, &p) {
		return
	}
	if err := p.validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	p.Id, p.Type = id, "Custom"
	if err := s.store.putPreset(&p); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"Preset": &p})
}

func (s *server) deletePreset(w http.ResponseWriter, r *http.Request) {
	switch err := s.store.deletePreset(r.PathValue("id")); {
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, "preset not found")
	case errors.Is(err, errConflict):
		writeError(w, http.StatusConflict, "system presets cannot be deleted")
	case err != nil:
		writeError(w, http.StatusInternalServerError, err.Error())
	default:
		writeJSON(w, http.StatusAccepted, map[string]any{})
	}
}

// ---- pipelines ----

func (s *server) listPipelines(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"Pipelines": s.store.listPipelines()})
}

func (s *server) getPipeline(w http.ResponseWriter, r *http.Request) {
	p, ok := s.store.getPipeline(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, "pipeline not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"Pipeline": p})
}

func (s *server) preparePipeline(p *Pipeline) error {
	p.Name = strings.TrimSpace(p.Name)
	if p.Name == "" {
		return errors.New("Name is required")
	}
	if p.InputBucket == "" || p.OutputBucket == "" {
		return errors.New("InputBucket and OutputBucket are required")
	}
	for _, dir := range []string{p.InputBucket, p.OutputBucket} {
		if err := os.MkdirAll(s.resolveDir(dir), 0o755); err != nil {
			return errors.New("cannot use directory " + dir + ": " + err.Error())
		}
	}
	if p.Status == "" {
		p.Status = "Active"
	}
	if p.Status != "Active" && p.Status != "Paused" {
		return errors.New("Status must be Active or Paused")
	}
	return nil
}

func (s *server) createPipeline(w http.ResponseWriter, r *http.Request) {
	var p Pipeline
	if !readJSON(w, r, &p) {
		return
	}
	if err := s.preparePipeline(&p); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	p.Id = newID()
	if err := s.store.putPipeline(&p); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"Pipeline": &p})
}

func (s *server) updatePipeline(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, ok := s.store.getPipeline(id); !ok {
		writeError(w, http.StatusNotFound, "pipeline not found")
		return
	}
	var p Pipeline
	if !readJSON(w, r, &p) {
		return
	}
	if err := s.preparePipeline(&p); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	p.Id = id
	if err := s.store.putPipeline(&p); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"Pipeline": &p})
}

func (s *server) deletePipeline(w http.ResponseWriter, r *http.Request) {
	switch err := s.store.deletePipeline(r.PathValue("id")); {
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, "pipeline not found")
	case errors.Is(err, errConflict):
		writeError(w, http.StatusConflict, "pipeline has jobs that are still Submitted or Progressing")
	case err != nil:
		writeError(w, http.StatusInternalServerError, err.Error())
	default:
		writeJSON(w, http.StatusAccepted, map[string]any{})
	}
}

// ---- jobs ----

type createJobRequest struct {
	PipelineId      string
	Input           JobInput
	Output          *JobOutput
	Outputs         []*JobOutput
	OutputKeyPrefix string
}

func (s *server) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	writeJSON(w, http.StatusOK, map[string]any{"Jobs": s.store.listJobs(q.Get("pipeline"), q.Get("status"))})
}

func (s *server) getJob(w http.ResponseWriter, r *http.Request) {
	j, ok := s.store.getJob(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"Job": j})
}

func (s *server) createJob(w http.ResponseWriter, r *http.Request) {
	var req createJobRequest
	if !readJSON(w, r, &req) {
		return
	}
	job, status, err := s.buildJob(req)
	if err != nil {
		writeError(w, status, err.Error())
		return
	}
	if err := s.store.putJob(job); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	select {
	case s.queue <- job.Id:
	default:
		s.store.finishJob(job.Id, StatusError, "job queue is full")
		writeError(w, http.StatusServiceUnavailable, "job queue is full, try again later")
		return
	}
	j, _ := s.store.getJob(job.Id)
	writeJSON(w, http.StatusCreated, map[string]any{"Job": j})
}

func (s *server) buildJob(req createJobRequest) (*Job, int, error) {
	pl, ok := s.store.getPipeline(req.PipelineId)
	if !ok {
		return nil, http.StatusBadRequest, errors.New("PipelineId does not name a pipeline")
	}
	if pl.Status == "Paused" {
		return nil, http.StatusConflict, errors.New("pipeline is paused")
	}
	if !filepath.IsLocal(req.Input.Key) {
		return nil, http.StatusBadRequest, errors.New("Input.Key must be a relative path inside the pipeline's InputBucket")
	}
	if fi, err := os.Stat(filepath.Join(s.resolveDir(pl.InputBucket), req.Input.Key)); err != nil || fi.IsDir() {
		return nil, http.StatusBadRequest, errors.New("input file not found: " + req.Input.Key)
	}
	outs := req.Outputs
	if req.Output != nil {
		outs = append([]*JobOutput{req.Output}, outs...)
	}
	if len(outs) == 0 {
		return nil, http.StatusBadRequest, errors.New("at least one output is required")
	}
	if len(outs) > 30 {
		return nil, http.StatusBadRequest, errors.New("at most 30 outputs per job")
	}
	seen := map[string]bool{}
	outDir := s.resolveDir(pl.OutputBucket)
	for i, o := range outs {
		if o == nil {
			return nil, http.StatusBadRequest, errors.New("output must not be null")
		}
		full := req.OutputKeyPrefix + o.Key
		if o.Key == "" || !filepath.IsLocal(full) {
			return nil, http.StatusBadRequest, errors.New("output Key must be a relative path inside the pipeline's OutputBucket")
		}
		if _, ok := s.store.getPreset(o.PresetId); !ok {
			return nil, http.StatusBadRequest, errors.New("PresetId not found: " + o.PresetId)
		}
		if seen[full] {
			return nil, http.StatusBadRequest, errors.New("duplicate output key: " + full)
		}
		seen[full] = true
		if _, err := os.Stat(filepath.Join(outDir, full)); err == nil {
			return nil, http.StatusBadRequest, errors.New("output already exists: " + full)
		}
		o.Id = strconv.Itoa(i + 1)
		o.Status, o.StatusDetail = StatusSubmitted, ""
	}
	return &Job{
		Id:              newID(),
		PipelineId:      pl.Id,
		Input:           req.Input,
		Outputs:         outs,
		OutputKeyPrefix: req.OutputKeyPrefix,
		Status:          StatusSubmitted,
		Timing:          Timing{SubmitTimeMillis: time.Now().UnixMilli()},
	}, 0, nil
}

func (s *server) cancelJob(w http.ResponseWriter, r *http.Request) {
	switch err := s.store.cancelJob(r.PathValue("id")); {
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, "job not found")
	case errors.Is(err, errConflict):
		writeError(w, http.StatusConflict, "job has already finished")
	case err != nil:
		writeError(w, http.StatusInternalServerError, err.Error())
	default:
		writeJSON(w, http.StatusAccepted, map[string]any{})
	}
}

// resolveDir maps a pipeline bucket to a directory: absolute paths are used
// as is, relative ones live under KEPT_DATA.
func (s *server) resolveDir(bucket string) string {
	if filepath.IsAbs(bucket) {
		return filepath.Clean(bucket)
	}
	return filepath.Join(s.cfg.DataDir, bucket)
}

// ---- helpers ----

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
