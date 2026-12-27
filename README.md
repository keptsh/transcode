# kept/transcode

Self-hosted video and audio transcoding with an Elastic Transcoder-shaped API, powered by ffmpeg.

**Replaces:** Amazon Elastic Transcoder (retired November 13, 2025)

Part of [kept](https://github.com/keptsh): open source that doesn't get shut down.

## Quick start

Docker (the image includes ffmpeg):

```sh
docker build -t kept/transcode .
docker run -p 8081:8081 -v "$PWD/data:/data" kept/transcode
```

Go (needs `ffmpeg` on your `PATH`):

```sh
go run .
```

Then:

```sh
# a pipeline reads from data/in and writes to data/out
curl -X POST localhost:8081/2012-09-25/pipelines \
  -d '{"Name":"videos","InputBucket":"in","OutputBucket":"out"}'

cp movie.mov data/in/

# transcode to 720p mp4 and an mp3 with the built-in presets
curl -X POST localhost:8081/2012-09-25/jobs -d '{
  "PipelineId": "<pipeline Id>",
  "Input": {"Key": "movie.mov"},
  "OutputKeyPrefix": "movie/",
  "Outputs": [
    {"Key": "720p.mp4", "PresetId": "1351620000001-000010"},
    {"Key": "audio.mp3", "PresetId": "1351620000001-300040"}
  ]}'

curl localhost:8081/2012-09-25/jobs/<job Id>
```

## How it maps to Elastic Transcoder

- **Buckets are directories.** A pipeline's `InputBucket` and `OutputBucket` are directories. Relative names live under `KEPT_DATA`; absolute paths are used as they are (mount your media into the container). Keys must stay inside their directory.
- **Built-in presets** keep their AWS ids: `1351620000001-000001` Generic 1080p, `1351620000001-000010` Generic 720p, `1351620000001-000020` Generic 480p 16:9 (all H.264/AAC mp4), and `1351620000001-300040` Audio MP3 128k.
- **Custom presets** support containers `mp4`, `mp3` and `m4a`, video codec `H.264`, audio codecs `AAC` and `mp3`, with `BitRate` (kbps), `MaxWidth`, `MaxHeight`, `FrameRate`, `SampleRate` and `Channels`. Video is scaled down to fit, never up.
- **Jobs** move through `Submitted` → `Progressing` → `Complete` or `Error`, or `Canceled`. Outputs are produced one after another; the first failure stops the job and its ffmpeg error is in `StatusDetail`. An output that already exists is never overwritten. Cancelling a running job kills ffmpeg and removes the partial file. Outputs appear under their final name only once they are complete.
- State (presets, pipelines, jobs) is kept in `KEPT_DATA/transcode.json`. Jobs still waiting when the service stops run when it starts again; jobs that were mid-transcode are marked `Error`.

Not included in v0.1: notifications (SNS), thumbnails, watermarks, captions, HLS/DASH playlists, encryption, and S3.

## API

All paths except `/healthz` need `Authorization: Bearer <KEPT_API_KEY>` when a key is set. Bodies are JSON; errors are `{"error":"message"}`.

| Method | Path | What it does |
|---|---|---|
| GET | `/healthz` | `{"ok":true,"service":"transcode","version":"0.1.0"}` |
| GET | `/2012-09-25/presets` | List presets (system and custom) |
| POST | `/2012-09-25/presets` | Create a preset → `201 {"Preset":{...}}` |
| GET | `/2012-09-25/presets/{Id}` | Get a preset |
| PUT | `/2012-09-25/presets/{Id}` | Replace a custom preset |
| DELETE | `/2012-09-25/presets/{Id}` | Delete a custom preset (system presets: `409`) |
| GET | `/2012-09-25/pipelines` | List pipelines |
| POST | `/2012-09-25/pipelines` | Create a pipeline (`Name`, `InputBucket`, `OutputBucket`) |
| GET | `/2012-09-25/pipelines/{Id}` | Get a pipeline |
| PUT | `/2012-09-25/pipelines/{Id}` | Replace a pipeline |
| DELETE | `/2012-09-25/pipelines/{Id}` | Delete a pipeline (`409` while it has unfinished jobs) |
| POST | `/2012-09-25/jobs` | Create a job (`PipelineId`, `Input.Key`, `Outputs[]` or `Output`, optional `OutputKeyPrefix`) |
| GET | `/2012-09-25/jobs` | List jobs, newest first; filter with `?pipeline=` and `?status=` |
| GET | `/2012-09-25/jobs/{Id}` | Get a job and its outputs' status |
| DELETE | `/2012-09-25/jobs/{Id}` | Cancel a job that has not finished (`409` once it has) |
| GET | `/2012-09-25/jobsByPipeline/{PipelineId}` | List a pipeline's jobs |
| GET | `/2012-09-25/jobsByStatus/{Status}` | List jobs with a status |

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `PORT` | `8081` | Port to listen on |
| `KEPT_API_KEY` | (unset) | If set, required as a Bearer token on every route except `/healthz` |
| `KEPT_DATA` | `./data` | State file and relative pipeline directories |
| `KEPT_FFMPEG` | `ffmpeg` | ffmpeg binary to run |
| `KEPT_WORKERS` | `1` | Jobs transcoded at the same time |

## Development

```sh
go vet ./...
go test ./...
```

The tests use a stand-in ffmpeg script for the job lifecycle, and also run every built-in preset through the real ffmpeg when it is installed.

## Licence

AGPL-3.0-or-later. See [LICENSE](LICENSE).
