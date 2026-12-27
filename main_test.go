// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 kept contributors

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// fakeFFmpeg writes a shell script standing in for ffmpeg. The last argument
// is the output path, like the real command line ffmpegArgs builds.
func fakeFFmpeg(t *testing.T, body string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake ffmpeg needs a POSIX shell")
	}
	p := filepath.Join(t.TempDir(), "ffmpeg")
	script := "#!/bin/sh\nfor last; do :; done\n" + body + "\n"
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

type testEnv struct {
	t   *testing.T
	srv *server
	ts  *httptest.Server
	key string
}

func newTestEnv(t *testing.T, cfg config) *testEnv {
	t.Helper()
	if cfg.DataDir == "" {
		cfg.DataDir = t.TempDir()
	}
	s, err := newServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.start()
	t.Cleanup(s.close)
	ts := httptest.NewServer(s.handler())
	t.Cleanup(ts.Close)
	return &testEnv{t: t, srv: s, ts: ts, key: cfg.APIKey}
}

func (e *testEnv) do(method, path string, body any, wantStatus int) map[string]any {
	e.t.Helper()
	var rd *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	req, _ := http.NewRequest(method, e.ts.URL+path, rd)
	if e.key != "" {
		req.Header.Set("Authorization", "Bearer "+e.key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if resp.StatusCode != wantStatus {
		e.t.Fatalf("%s %s: status %d, want %d (body %v)", method, path, resp.StatusCode, wantStatus, out)
	}
	return out
}

func (e *testEnv) pipeline() (id, inDir, outDir string) {
	e.t.Helper()
	res := e.do("POST", "/2012-09-25/pipelines", map[string]any{"Name": "p", "InputBucket": "in", "OutputBucket": "out"}, 201)
	id = res["Pipeline"].(map[string]any)["Id"].(string)
	return id, filepath.Join(e.srv.cfg.DataDir, "in"), filepath.Join(e.srv.cfg.DataDir, "out")
}

func (e *testEnv) waitJob(id string) map[string]any {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		j := e.do("GET", "/2012-09-25/jobs/"+id, nil, 200)["Job"].(map[string]any)
		switch j["Status"] {
		case StatusComplete, StatusError, StatusCanceled:
			return j
		}
		time.Sleep(20 * time.Millisecond)
	}
	e.t.Fatalf("job %s did not finish", id)
	return nil
}

func TestHealthzIsOpenAndOtherRoutesNeedKey(t *testing.T) {
	e := newTestEnv(t, config{APIKey: "s3cret", FFmpeg: "true", Workers: 1})

	resp, err := http.Get(e.ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	var h map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&h)
	resp.Body.Close()
	if resp.StatusCode != 200 || h["ok"] != true || h["service"] != "transcode" || h["version"] != "0.1.0" {
		t.Fatalf("healthz = %d %v", resp.StatusCode, h)
	}

	for _, auth := range []string{"", "Bearer wrong", "s3cret"} {
		req, _ := http.NewRequest("GET", e.ts.URL+"/2012-09-25/presets", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if resp.StatusCode != 401 || body["error"] == nil {
			t.Fatalf("auth %q: status %d body %v, want 401 with error", auth, resp.StatusCode, body)
		}
	}
	e.do("GET", "/2012-09-25/presets", nil, 200)
}

func TestPresetCRUD(t *testing.T) {
	e := newTestEnv(t, config{FFmpeg: "true", Workers: 1})

	list := e.do("GET", "/2012-09-25/presets", nil, 200)["Presets"].([]any)
	if len(list) != 4 {
		t.Fatalf("want 4 system presets, got %d", len(list))
	}
	e.do("GET", "/2012-09-25/presets/1351620000001-000010", nil, 200)
	e.do("DELETE", "/2012-09-25/presets/1351620000001-000010", nil, 409)

	e.do("POST", "/2012-09-25/presets", map[string]any{"Name": "bad", "Container": "avi"}, 400)
	e.do("POST", "/2012-09-25/presets", map[string]any{"Name": "bad", "Container": "mp4",
		"Video": map[string]any{"Codec": "H.264", "BitRate": "-vf evil"}}, 400)
	e.do("POST", "/2012-09-25/presets", map[string]any{"Name": "bad", "Container": "mp3",
		"Audio": map[string]any{"Codec": "AAC"}}, 400)

	created := e.do("POST", "/2012-09-25/presets", map[string]any{
		"Name": "small", "Container": "mp4",
		"Video": map[string]any{"Codec": "H.264", "BitRate": "500", "MaxWidth": "320", "MaxHeight": "240"},
		"Audio": map[string]any{"Codec": "aac", "BitRate": "64"},
	}, 201)["Preset"].(map[string]any)
	id := created["Id"].(string)
	if created["Type"] != "Custom" || created["Audio"].(map[string]any)["Codec"] != "AAC" {
		t.Fatalf("created preset = %v", created)
	}

	upd := e.do("PUT", "/2012-09-25/presets/"+id, map[string]any{"Name": "smaller", "Container": "mp3",
		"Audio": map[string]any{"Codec": "mp3", "BitRate": "96"}}, 200)["Preset"].(map[string]any)
	if upd["Name"] != "smaller" || upd["Id"] != id {
		t.Fatalf("updated preset = %v", upd)
	}
	e.do("DELETE", "/2012-09-25/presets/"+id, nil, 202)
	e.do("GET", "/2012-09-25/presets/"+id, nil, 404)
}

func TestPipelineCRUDAndPersistence(t *testing.T) {
	dir := t.TempDir()
	e := newTestEnv(t, config{DataDir: dir, FFmpeg: "true", Workers: 1})
	e.do("POST", "/2012-09-25/pipelines", map[string]any{"Name": "x"}, 400)
	id, inDir, _ := e.pipeline()
	if fi, err := os.Stat(inDir); err != nil || !fi.IsDir() {
		t.Fatalf("input dir not created: %v", err)
	}
	e.do("PUT", "/2012-09-25/pipelines/"+id, map[string]any{"Name": "renamed", "InputBucket": "in", "OutputBucket": "out2"}, 200)

	// A second server on the same data dir sees the pipeline.
	e2 := newTestEnv(t, config{DataDir: dir, FFmpeg: "true", Workers: 1})
	got := e2.do("GET", "/2012-09-25/pipelines/"+id, nil, 200)["Pipeline"].(map[string]any)
	if got["Name"] != "renamed" || got["OutputBucket"] != "out2" {
		t.Fatalf("persisted pipeline = %v", got)
	}
	if n := len(e2.do("GET", "/2012-09-25/pipelines", nil, 200)["Pipelines"].([]any)); n != 1 {
		t.Fatalf("want 1 pipeline, got %d", n)
	}
	e2.do("DELETE", "/2012-09-25/pipelines/"+id, nil, 202)
	e2.do("GET", "/2012-09-25/pipelines/"+id, nil, 404)
}

func TestJobValidation(t *testing.T) {
	e := newTestEnv(t, config{FFmpeg: "true", Workers: 1})
	pid, inDir, outDir := e.pipeline()
	_ = os.WriteFile(filepath.Join(inDir, "a.mov"), []byte("x"), 0o644)
	_ = os.MkdirAll(outDir, 0o755)
	_ = os.WriteFile(filepath.Join(outDir, "exists.mp4"), []byte("x"), 0o644)

	cases := []map[string]any{
		{"PipelineId": "nope", "Input": map[string]any{"Key": "a.mov"}, "Outputs": []any{map[string]any{"Key": "o.mp4", "PresetId": "1351620000001-000010"}}},
		{"PipelineId": pid, "Input": map[string]any{"Key": "../etc/passwd"}, "Outputs": []any{map[string]any{"Key": "o.mp4", "PresetId": "1351620000001-000010"}}},
		{"PipelineId": pid, "Input": map[string]any{"Key": "missing.mov"}, "Outputs": []any{map[string]any{"Key": "o.mp4", "PresetId": "1351620000001-000010"}}},
		{"PipelineId": pid, "Input": map[string]any{"Key": "a.mov"}},
		{"PipelineId": pid, "Input": map[string]any{"Key": "a.mov"}, "Outputs": []any{map[string]any{"Key": "o.mp4", "PresetId": "nope"}}},
		{"PipelineId": pid, "Input": map[string]any{"Key": "a.mov"}, "Outputs": []any{map[string]any{"Key": "/abs.mp4", "PresetId": "1351620000001-000010"}}},
		{"PipelineId": pid, "Input": map[string]any{"Key": "a.mov"}, "OutputKeyPrefix": "../", "Outputs": []any{map[string]any{"Key": "o.mp4", "PresetId": "1351620000001-000010"}}},
		{"PipelineId": pid, "Input": map[string]any{"Key": "a.mov"}, "Outputs": []any{map[string]any{"Key": "exists.mp4", "PresetId": "1351620000001-000010"}}},
		{"PipelineId": pid, "Input": map[string]any{"Key": "a.mov"}, "Outputs": []any{
			map[string]any{"Key": "d.mp4", "PresetId": "1351620000001-000010"}, map[string]any{"Key": "d.mp4", "PresetId": "1351620000001-000020"}}},
	}
	for i, c := range cases {
		res := e.do("POST", "/2012-09-25/jobs", c, 400)
		if res["error"] == nil {
			t.Fatalf("case %d: no error message", i)
		}
	}
	e.do("GET", "/2012-09-25/jobs/nope", nil, 404)
	e.do("DELETE", "/2012-09-25/jobs/nope", nil, 404)
}

func TestJobRunsFFmpegAndCompletes(t *testing.T) {
	ff := fakeFFmpeg(t, `echo "$@" > "$last"`)
	e := newTestEnv(t, config{FFmpeg: ff, Workers: 2})
	pid, inDir, outDir := e.pipeline()
	_ = os.WriteFile(filepath.Join(inDir, "clip.mov"), []byte("x"), 0o644)

	job := e.do("POST", "/2012-09-25/jobs", map[string]any{
		"PipelineId":      pid,
		"Input":           map[string]any{"Key": "clip.mov"},
		"OutputKeyPrefix": "clip/",
		"Outputs": []any{
			map[string]any{"Key": "720.mp4", "PresetId": "1351620000001-000010"},
			map[string]any{"Key": "audio.mp3", "PresetId": "1351620000001-300040"},
		},
	}, 201)["Job"].(map[string]any)
	if job["Status"] != StatusSubmitted && job["Status"] != StatusProgressing {
		t.Fatalf("new job status = %v", job["Status"])
	}
	done := e.waitJob(job["Id"].(string))
	if done["Status"] != StatusComplete {
		t.Fatalf("job = %v", done)
	}
	for _, o := range done["Outputs"].([]any) {
		if o.(map[string]any)["Status"] != StatusComplete {
			t.Fatalf("output = %v", o)
		}
	}
	args, err := os.ReadFile(filepath.Join(outDir, "clip", "720.mp4"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"-c:v libx264", "-b:v 2400k", "min(iw,1280)", "-c:a aac", "-f mp4"} {
		if !strings.Contains(string(args), want) {
			t.Errorf("ffmpeg args %q missing %q", args, want)
		}
	}
	mp3Args, _ := os.ReadFile(filepath.Join(outDir, "clip", "audio.mp3"))
	if !strings.Contains(string(mp3Args), "-vn") || !strings.Contains(string(mp3Args), "libmp3lame") {
		t.Errorf("mp3 args = %q", mp3Args)
	}

	if n := len(e.do("GET", "/2012-09-25/jobs?status=Complete", nil, 200)["Jobs"].([]any)); n != 1 {
		t.Fatalf("want 1 complete job, got %d", n)
	}
	if n := len(e.do("GET", "/2012-09-25/jobsByPipeline/"+pid, nil, 200)["Jobs"].([]any)); n != 1 {
		t.Fatalf("want 1 job in pipeline, got %d", n)
	}
	e.do("DELETE", "/2012-09-25/jobs/"+job["Id"].(string), nil, 409)
}

func TestJobErrorReportsFFmpegOutput(t *testing.T) {
	ff := fakeFFmpeg(t, `echo "Invalid data found when processing input" >&2; exit 1`)
	e := newTestEnv(t, config{FFmpeg: ff, Workers: 1})
	pid, inDir, outDir := e.pipeline()
	_ = os.WriteFile(filepath.Join(inDir, "bad.mov"), []byte("x"), 0o644)

	job := e.do("POST", "/2012-09-25/jobs", map[string]any{
		"PipelineId": pid, "Input": map[string]any{"Key": "bad.mov"},
		"Outputs": []any{
			map[string]any{"Key": "a.mp4", "PresetId": "1351620000001-000020"},
			map[string]any{"Key": "b.mp3", "PresetId": "1351620000001-300040"},
		},
	}, 201)["Job"].(map[string]any)
	done := e.waitJob(job["Id"].(string))
	if done["Status"] != StatusError || !strings.Contains(done["StatusDetail"].(string), "Invalid data") {
		t.Fatalf("job = %v", done)
	}
	outs := done["Outputs"].([]any)
	if outs[0].(map[string]any)["Status"] != StatusError || outs[1].(map[string]any)["Status"] != StatusError {
		t.Fatalf("outputs = %v", outs)
	}
	if _, err := os.Stat(filepath.Join(outDir, "a.mp4")); err == nil {
		t.Fatal("partial output was left behind")
	}
}

func TestCancelRunningJob(t *testing.T) {
	ff := fakeFFmpeg(t, `echo partial > "$last"; exec sleep 30`)
	e := newTestEnv(t, config{FFmpeg: ff, Workers: 1})
	pid, inDir, outDir := e.pipeline()
	_ = os.WriteFile(filepath.Join(inDir, "long.mov"), []byte("x"), 0o644)

	mk := func(key string) string {
		return e.do("POST", "/2012-09-25/jobs", map[string]any{
			"PipelineId": pid, "Input": map[string]any{"Key": "long.mov"},
			"Output": map[string]any{"Key": key, "PresetId": "1351620000001-000010"},
		}, 201)["Job"].(map[string]any)["Id"].(string)
	}
	running, queued := mk("one.mp4"), mk("two.mp4")

	// Wait until the first job is running, then cancel both.
	deadline := time.Now().Add(10 * time.Second)
	for e.do("GET", "/2012-09-25/jobs/"+running, nil, 200)["Job"].(map[string]any)["Status"] != StatusProgressing {
		if time.Now().After(deadline) {
			t.Fatal("job never started")
		}
		time.Sleep(10 * time.Millisecond)
	}
	e.do("DELETE", "/2012-09-25/jobs/"+queued, nil, 202)
	if s := e.do("GET", "/2012-09-25/jobs/"+queued, nil, 200)["Job"].(map[string]any)["Status"]; s != StatusCanceled {
		t.Fatalf("queued job status = %v", s)
	}
	start := time.Now()
	e.do("DELETE", "/2012-09-25/jobs/"+running, nil, 202)
	done := e.waitJob(running)
	if done["Status"] != StatusCanceled {
		t.Fatalf("running job = %v", done)
	}
	if time.Since(start) > 10*time.Second {
		t.Fatal("cancel did not stop ffmpeg promptly")
	}
	if _, err := os.Stat(filepath.Join(outDir, "one.mp4")); err == nil {
		t.Fatal("partial output of canceled job was left behind")
	}
	e.do("DELETE", "/2012-09-25/pipelines/"+pid, nil, 202)
}

func TestPipelineWithActiveJobCannotBeDeleted(t *testing.T) {
	ff := fakeFFmpeg(t, `exec sleep 30`)
	e := newTestEnv(t, config{FFmpeg: ff, Workers: 1})
	pid, inDir, _ := e.pipeline()
	_ = os.WriteFile(filepath.Join(inDir, "a.mov"), []byte("x"), 0o644)
	id := e.do("POST", "/2012-09-25/jobs", map[string]any{
		"PipelineId": pid, "Input": map[string]any{"Key": "a.mov"},
		"Outputs": []any{map[string]any{"Key": "a.mp4", "PresetId": "1351620000001-000010"}},
	}, 201)["Job"].(map[string]any)["Id"].(string)
	e.do("DELETE", "/2012-09-25/pipelines/"+pid, nil, 409)
	e.do("DELETE", "/2012-09-25/jobs/"+id, nil, 202)
	e.waitJob(id)
}

func TestRecoverAfterRestart(t *testing.T) {
	dir := t.TempDir()
	st, err := openStore(filepath.Join(dir, "transcode.json"))
	if err != nil {
		t.Fatal(err)
	}
	_ = st.putJob(&Job{Id: "1-run", Status: StatusProgressing, Outputs: []*JobOutput{{Id: "1", Status: StatusProgressing}}})
	_ = st.putJob(&Job{Id: "2-wait", Status: StatusSubmitted, Timing: Timing{SubmitTimeMillis: 5}})

	st2, err := openStore(filepath.Join(dir, "transcode.json"))
	if err != nil {
		t.Fatal(err)
	}
	ids := st2.recover()
	if len(ids) != 1 || ids[0] != "2-wait" {
		t.Fatalf("pending = %v", ids)
	}
	if j, _ := st2.getJob("1-run"); j.Status != StatusError || j.Outputs[0].Status != StatusError {
		t.Fatalf("interrupted job = %+v", j)
	}
}

// TestRealFFmpeg runs the built-in presets through a real ffmpeg when one is
// installed, so the generated command lines are checked against ffmpeg itself.
func TestRealFFmpeg(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not installed")
	}
	e := newTestEnv(t, config{FFmpeg: ffmpeg, Workers: 1})
	pid, inDir, outDir := e.pipeline()
	src := filepath.Join(inDir, "src.mp4")
	gen := exec.Command(ffmpeg, "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=duration=1:size=640x360:rate=25",
		"-f", "lavfi", "-i", "sine=frequency=440:duration=1", "-shortest", "-c:v", "libx264", "-c:a", "aac", src)
	if out, err := gen.CombinedOutput(); err != nil {
		t.Skipf("cannot generate test clip (ffmpeg lacks libx264/aac?): %v %s", err, out)
	}
	outputs := []any{}
	for _, p := range systemPresets() {
		ext := ".mp4"
		if p.Container == "mp3" {
			ext = ".mp3"
		}
		outputs = append(outputs, map[string]any{"Key": p.Id + ext, "PresetId": p.Id})
	}
	job := e.do("POST", "/2012-09-25/jobs", map[string]any{"PipelineId": pid, "Input": map[string]any{"Key": "src.mp4"}, "Outputs": outputs}, 201)
	done := e.waitJob(job["Job"].(map[string]any)["Id"].(string))
	if done["Status"] != StatusComplete {
		t.Fatalf("job = %v", done)
	}
	for _, o := range outputs {
		fi, err := os.Stat(filepath.Join(outDir, o.(map[string]any)["Key"].(string)))
		if err != nil || fi.Size() == 0 {
			t.Fatalf("output %v missing or empty: %v", o, err)
		}
	}
}

// Killing the service mid-job used to leave half a file under the final name,
// which then blocked every retry with "output already exists".
func TestUnfinishedOutputNeverHasTheFinalName(t *testing.T) {
	ff := fakeFFmpeg(t, `echo partial > "$last"; sleep 5`)
	e := newTestEnv(t, config{FFmpeg: ff, Workers: 1})
	id, in, out := e.pipeline()
	if err := os.WriteFile(filepath.Join(in, "a.mov"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	job := e.do("POST", "/2012-09-25/jobs", map[string]any{"PipelineId": id, "Input": map[string]any{"Key": "a.mov"},
		"Outputs": []any{map[string]any{"Key": "a.mp4", "PresetId": "1351620000001-000010"}}}, 201)["Job"].(map[string]any)
	deadline := time.Now().Add(5 * time.Second)
	for {
		entries, _ := os.ReadDir(out)
		if len(entries) > 0 {
			if entries[0].Name() == "a.mp4" {
				t.Fatal("unfinished output is visible under its final name")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ffmpeg never wrote")
		}
		time.Sleep(10 * time.Millisecond)
	}
	e.do("DELETE", "/2012-09-25/jobs/"+job["Id"].(string), nil, 202)
	if entries, _ := os.ReadDir(out); len(entries) != 0 {
		t.Fatalf("cancel left files behind: %v", entries)
	}
}

func TestPausedPipelineTakesNoJobs(t *testing.T) {
	e := newTestEnv(t, config{FFmpeg: "true", Workers: 1})
	id, in, _ := e.pipeline()
	if err := os.WriteFile(filepath.Join(in, "a.mov"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	e.do("PUT", "/2012-09-25/pipelines/"+id, map[string]any{"Name": "p", "InputBucket": "in", "OutputBucket": "out", "Status": "Paused"}, 200)
	e.do("POST", "/2012-09-25/jobs", map[string]any{"PipelineId": id, "Input": map[string]any{"Key": "a.mov"},
		"Outputs": []any{map[string]any{"Key": "a.mp4", "PresetId": "1351620000001-000010"}}}, 409)
}

func TestRestartClearsUnfinishedOutputs(t *testing.T) {
	dir := t.TempDir()
	st, err := openStore(filepath.Join(dir, "transcode.json"))
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "out")
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = st.putPipeline(&Pipeline{Id: "p", Name: "p", InputBucket: "in", OutputBucket: "out"})
	_ = st.putJob(&Job{Id: "1-run", PipelineId: "p", Status: StatusProgressing, Outputs: []*JobOutput{{Id: "1", Key: "a.mp4", Status: StatusProgressing}}})
	part := partPath(filepath.Join(out, "a.mp4"), "1-run")
	if err := os.WriteFile(part, []byte("half"), 0o644); err != nil {
		t.Fatal(err)
	}
	newTestEnv(t, config{DataDir: dir, FFmpeg: "true", Workers: 1})
	if _, err := os.Stat(part); !os.IsNotExist(err) {
		t.Fatalf("unfinished output survived the restart: %v", err)
	}
}
