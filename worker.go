// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 kept contributors

package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// start re-queues jobs left waiting by a previous run and starts the workers.
func (s *server) start() {
	s.removeParts()
	for _, id := range s.store.recover() {
		select {
		case s.queue <- id:
		default:
			s.store.finishJob(id, StatusError, "job queue is full")
		}
	}
	for i := 0; i < s.cfg.Workers; i++ {
		s.workers.Add(1)
		go func() {
			defer s.workers.Done()
			for id := range s.queue {
				s.runJob(id)
			}
		}()
	}
}

// close stops accepting work, kills running ffmpeg processes and waits for
// the workers to exit. Jobs still Submitted stay Submitted and are picked up
// again on the next start.
func (s *server) close() {
	s.closeOnce.Do(func() {
		s.store.cancelAllRunning()
		close(s.queue)
		s.workers.Wait()
	})
}

func (s *server) runJob(id string) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	job, ok := s.store.startJob(id, cancel)
	if !ok {
		return // canceled or removed before it started
	}
	pl, ok := s.store.getPipeline(job.PipelineId)
	if !ok {
		s.store.finishJob(id, StatusError, "pipeline no longer exists")
		return
	}
	in := filepath.Join(s.resolveDir(pl.InputBucket), job.Input.Key)
	outDir := s.resolveDir(pl.OutputBucket)

	for i, o := range job.Outputs {
		preset, ok := s.store.getPreset(o.PresetId)
		if !ok {
			s.store.setOutput(id, i, StatusError, "preset no longer exists")
			s.store.finishJob(id, StatusError, "output "+o.Id+": preset no longer exists")
			return
		}
		out := filepath.Join(outDir, job.OutputKeyPrefix+o.Key)
		s.store.setOutput(id, i, StatusProgressing, "")
		if err := s.transcode(ctx, id, preset, in, out); err != nil {
			if ctx.Err() != nil {
				s.store.setOutput(id, i, StatusCanceled, "")
				s.store.finishJob(id, StatusCanceled, "canceled by request")
				return
			}
			s.store.setOutput(id, i, StatusError, err.Error())
			s.store.finishJob(id, StatusError, "output "+o.Id+" failed: "+err.Error())
			log.Printf("job %s output %s failed: %v", id, o.Id, err)
			return
		}
		s.store.setOutput(id, i, StatusComplete, "")
	}
	s.store.finishJob(id, StatusComplete, "")
}

// partPath is where a job writes an output until it is complete.
func partPath(out, jobID string) string {
	return filepath.Join(filepath.Dir(out), "."+filepath.Base(out)+"."+jobID+".part")
}

// removeParts clears unfinished files left by jobs a crash interrupted.
func (s *server) removeParts() {
	for _, j := range s.store.listJobs("", StatusProgressing) {
		pl, ok := s.store.getPipeline(j.PipelineId)
		if !ok {
			continue
		}
		for _, o := range j.Outputs {
			_ = os.Remove(partPath(filepath.Join(s.resolveDir(pl.OutputBucket), j.OutputKeyPrefix+o.Key), j.Id))
		}
	}
}

func (s *server) transcode(ctx context.Context, jobID string, p *Preset, in, out string) error {
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return err
	}
	if _, err := os.Stat(out); err == nil {
		return errors.New("output already exists: " + filepath.Base(out))
	}
	// Write under a temporary name, so an unfinished file is never mistaken for
	// an output, not even after a crash.
	part := partPath(out, jobID)
	cmd := exec.CommandContext(ctx, s.cfg.FFmpeg, ffmpegArgs(p, in, part)...)
	var stderr tailBuffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		_ = os.Remove(part)
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return errors.New(msg)
	}
	// Link fails if another job finished the same output first; Rename would replace it.
	if err := os.Link(part, out); err != nil && errors.Is(err, os.ErrExist) {
		_ = os.Remove(part)
		return errors.New("output already exists: " + filepath.Base(out))
	} else if err != nil { // no hard links on this filesystem
		return os.Rename(part, out)
	}
	return os.Remove(part)
}

// tailBuffer keeps the last 2 KiB written to it, enough for an ffmpeg error.
type tailBuffer struct{ b []byte }

func (t *tailBuffer) Write(p []byte) (int, error) {
	const max = 2048
	t.b = append(t.b, p...)
	if len(t.b) > max {
		t.b = t.b[len(t.b)-max:]
	}
	return len(p), nil
}

func (t *tailBuffer) String() string { return string(t.b) }
