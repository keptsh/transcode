// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 kept contributors

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Job and output statuses, as in Elastic Transcoder.
const (
	StatusSubmitted   = "Submitted"
	StatusProgressing = "Progressing"
	StatusComplete    = "Complete"
	StatusCanceled    = "Canceled"
	StatusError       = "Error"
)

var (
	errNotFound = errors.New("not found")
	errConflict = errors.New("conflict")
)

type Pipeline struct {
	Id           string
	Name         string
	InputBucket  string
	OutputBucket string
	Status       string
}

type JobInput struct {
	Key string
}

type JobOutput struct {
	Id           string
	Key          string
	PresetId     string
	Status       string
	StatusDetail string `json:",omitempty"`
}

type Timing struct {
	SubmitTimeMillis int64
	StartTimeMillis  int64 `json:",omitempty"`
	FinishTimeMillis int64 `json:",omitempty"`
}

type Job struct {
	Id              string
	PipelineId      string
	Input           JobInput
	Outputs         []*JobOutput
	OutputKeyPrefix string `json:",omitempty"`
	Status          string
	StatusDetail    string `json:",omitempty"`
	Timing          Timing
}

func (j *Job) finished() bool {
	return j.Status == StatusComplete || j.Status == StatusError || j.Status == StatusCanceled
}

// clone returns a deep copy so callers never share memory with the store.
func (j *Job) clone() *Job {
	c := *j
	c.Outputs = make([]*JobOutput, len(j.Outputs))
	for i, o := range j.Outputs {
		oc := *o
		c.Outputs[i] = &oc
	}
	return &c
}

type stateFile struct {
	Presets   []*Preset   `json:"presets"`
	Pipelines []*Pipeline `json:"pipelines"`
	Jobs      []*Job      `json:"jobs"`
}

// store keeps everything in memory and writes it to one JSON file on change.
type store struct {
	mu        sync.Mutex
	path      string
	presets   map[string]*Preset
	pipelines map[string]*Pipeline
	jobs      map[string]*Job
	running   map[string]*runCtl
}

// runCtl lets a cancel request stop a running job and wait for its cleanup.
type runCtl struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func openStore(path string) (*store, error) {
	s := &store{
		path:      path,
		presets:   map[string]*Preset{},
		pipelines: map[string]*Pipeline{},
		jobs:      map[string]*Job{},
		running:   map[string]*runCtl{},
	}
	for _, p := range systemPresets() {
		s.presets[p.Id] = p
	}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	var st stateFile
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, errors.New("reading " + path + ": " + err.Error())
	}
	for _, p := range st.Presets {
		if p.Type != "System" {
			s.presets[p.Id] = p
		}
	}
	for _, p := range st.Pipelines {
		s.pipelines[p.Id] = p
	}
	for _, j := range st.Jobs {
		s.jobs[j.Id] = j
	}
	return s, nil
}

// recover marks jobs that were running when the process stopped as Error and
// returns the ids of jobs still waiting, oldest first, so they can be queued.
func (s *store) recover() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var pending []*Job
	for _, j := range s.jobs {
		switch j.Status {
		case StatusProgressing:
			j.Status, j.StatusDetail = StatusError, "interrupted: service restarted while the job was running"
			j.Timing.FinishTimeMillis = time.Now().UnixMilli()
			for _, o := range j.Outputs {
				if o.Status == StatusProgressing || o.Status == StatusSubmitted {
					o.Status, o.StatusDetail = StatusError, "interrupted"
				}
			}
		case StatusSubmitted:
			pending = append(pending, j)
		}
	}
	sort.Slice(pending, func(a, b int) bool { return pending[a].Timing.SubmitTimeMillis < pending[b].Timing.SubmitTimeMillis })
	ids := make([]string, len(pending))
	for i, j := range pending {
		ids[i] = j.Id
	}
	_ = s.saveLocked()
	return ids
}

func (s *store) saveLocked() error {
	st := stateFile{Presets: []*Preset{}, Pipelines: []*Pipeline{}, Jobs: []*Job{}}
	for _, p := range s.presets {
		if p.Type != "System" {
			st.Presets = append(st.Presets, p)
		}
	}
	for _, p := range s.pipelines {
		st.Pipelines = append(st.Pipelines, p)
	}
	for _, j := range s.jobs {
		st.Jobs = append(st.Jobs, j)
	}
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

// ---- presets ----

func (s *store) listPresets() []*Preset {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Preset, 0, len(s.presets))
	for _, p := range s.presets {
		c := *p
		out = append(out, &c)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Id < out[b].Id })
	return out
}

func (s *store) getPreset(id string) (*Preset, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.presets[id]
	if !ok {
		return nil, false
	}
	c := *p
	return &c, true
}

func (s *store) putPreset(p *Preset) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := *p
	s.presets[p.Id] = &c
	return s.saveLocked()
}

func (s *store) deletePreset(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.presets[id]
	if !ok {
		return errNotFound
	}
	if p.Type == "System" {
		return errConflict
	}
	delete(s.presets, id)
	return s.saveLocked()
}

// ---- pipelines ----

func (s *store) listPipelines() []*Pipeline {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Pipeline, 0, len(s.pipelines))
	for _, p := range s.pipelines {
		c := *p
		out = append(out, &c)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Id < out[b].Id })
	return out
}

func (s *store) getPipeline(id string) (*Pipeline, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.pipelines[id]
	if !ok {
		return nil, false
	}
	c := *p
	return &c, true
}

func (s *store) putPipeline(p *Pipeline) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := *p
	s.pipelines[p.Id] = &c
	return s.saveLocked()
}

func (s *store) deletePipeline(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.pipelines[id]; !ok {
		return errNotFound
	}
	for _, j := range s.jobs {
		if j.PipelineId == id && !j.finished() {
			return errConflict
		}
	}
	delete(s.pipelines, id)
	return s.saveLocked()
}

// ---- jobs ----

func (s *store) listJobs(pipelineID, status string) []*Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []*Job{}
	for _, j := range s.jobs {
		if (pipelineID == "" || j.PipelineId == pipelineID) && (status == "" || j.Status == status) {
			out = append(out, j.clone())
		}
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].Timing.SubmitTimeMillis != out[b].Timing.SubmitTimeMillis {
			return out[a].Timing.SubmitTimeMillis > out[b].Timing.SubmitTimeMillis
		}
		return out[a].Id > out[b].Id
	})
	return out
}

func (s *store) getJob(id string) (*Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return nil, false
	}
	return j.clone(), true
}

func (s *store) putJob(j *Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[j.Id] = j.clone()
	return s.saveLocked()
}

// startJob moves a Submitted job to Progressing and registers its cancel
// function. It returns a copy of the job, or false if it should not run.
func (s *store) startJob(id string, cancel context.CancelFunc) (*Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok || j.Status != StatusSubmitted {
		return nil, false
	}
	j.Status = StatusProgressing
	j.Timing.StartTimeMillis = time.Now().UnixMilli()
	s.running[id] = &runCtl{cancel: cancel, done: make(chan struct{})}
	_ = s.saveLocked()
	return j.clone(), true
}

func (s *store) setOutput(jobID string, idx int, status, detail string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j, ok := s.jobs[jobID]; ok && idx < len(j.Outputs) {
		j.Outputs[idx].Status, j.Outputs[idx].StatusDetail = status, detail
		_ = s.saveLocked()
	}
}

// finishJob sets a job's final status. A job already Canceled stays Canceled.
func (s *store) finishJob(id, status, detail string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rc, ok := s.running[id]; ok {
		close(rc.done)
		delete(s.running, id)
	}
	j, ok := s.jobs[id]
	if !ok {
		return
	}
	if j.Status == StatusCanceled {
		status, detail = StatusCanceled, j.StatusDetail
	}
	j.Status, j.StatusDetail = status, detail
	j.Timing.FinishTimeMillis = time.Now().UnixMilli()
	for _, o := range j.Outputs {
		if o.Status == StatusSubmitted || o.Status == StatusProgressing {
			o.Status = status
			if status == StatusError {
				o.StatusDetail = "not run: an earlier output failed"
			}
		}
	}
	_ = s.saveLocked()
}

// cancelAllRunning kills every running ffmpeg; used on shutdown.
func (s *store) cancelAllRunning() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rc := range s.running {
		rc.cancel()
	}
}

// cancelJob cancels a job that has not finished. A running ffmpeg is killed,
// and cancelJob waits (up to 10s) for the worker to clean up its output.
func (s *store) cancelJob(id string) error {
	s.mu.Lock()
	j, ok := s.jobs[id]
	if !ok {
		s.mu.Unlock()
		return errNotFound
	}
	if j.finished() {
		s.mu.Unlock()
		return errConflict
	}
	j.Status, j.StatusDetail = StatusCanceled, "canceled by request"
	rc, running := s.running[id]
	if running {
		rc.cancel()
	} else {
		j.Timing.FinishTimeMillis = time.Now().UnixMilli()
		for _, o := range j.Outputs {
			o.Status = StatusCanceled
		}
	}
	err := s.saveLocked()
	s.mu.Unlock()
	if running {
		select {
		case <-rc.done:
		case <-time.After(10 * time.Second):
		}
	}
	return err
}

// newID returns an id shaped like Elastic Transcoder's: millis-random.
func newID() string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return strconv.FormatInt(time.Now().UnixMilli(), 10) + "-" + hex.EncodeToString(b)
}
