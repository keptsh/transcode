// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 kept contributors

package main

import (
	"errors"
	"regexp"
	"strings"
)

// Preset is an Elastic Transcoder-shaped preset. Numbers are strings, as in
// the AWS API. BitRate is in kbps.
type Preset struct {
	Id          string
	Name        string
	Description string `json:",omitempty"`
	Container   string
	Type        string
	Video       *VideoParams `json:",omitempty"`
	Audio       *AudioParams `json:",omitempty"`
}

type VideoParams struct {
	Codec     string
	BitRate   string `json:",omitempty"`
	MaxWidth  string `json:",omitempty"`
	MaxHeight string `json:",omitempty"`
	FrameRate string `json:",omitempty"`
}

type AudioParams struct {
	Codec      string
	BitRate    string `json:",omitempty"`
	SampleRate string `json:",omitempty"`
	Channels   string `json:",omitempty"`
}

// systemPresets uses the ids AWS gave the matching Elastic Transcoder system
// presets, so existing job definitions keep working.
func systemPresets() []*Preset {
	aac := func() *AudioParams {
		return &AudioParams{Codec: "AAC", BitRate: "160", SampleRate: "44100", Channels: "2"}
	}
	return []*Preset{
		{Id: "1351620000001-000001", Name: "System preset: Generic 1080p", Container: "mp4", Type: "System",
			Video: &VideoParams{Codec: "H.264", BitRate: "5400", MaxWidth: "1920", MaxHeight: "1080", FrameRate: "auto"}, Audio: aac()},
		{Id: "1351620000001-000010", Name: "System preset: Generic 720p", Container: "mp4", Type: "System",
			Video: &VideoParams{Codec: "H.264", BitRate: "2400", MaxWidth: "1280", MaxHeight: "720", FrameRate: "auto"}, Audio: aac()},
		{Id: "1351620000001-000020", Name: "System preset: Generic 480p 16:9", Container: "mp4", Type: "System",
			Video: &VideoParams{Codec: "H.264", BitRate: "1200", MaxWidth: "854", MaxHeight: "480", FrameRate: "auto"},
			Audio: &AudioParams{Codec: "AAC", BitRate: "128", SampleRate: "44100", Channels: "2"}},
		{Id: "1351620000001-300040", Name: "System preset: Audio MP3 - 128k", Container: "mp3", Type: "System",
			Audio: &AudioParams{Codec: "mp3", BitRate: "128", SampleRate: "44100", Channels: "2"}},
	}
}

var (
	reInt  = regexp.MustCompile(`^[1-9][0-9]{0,5}$`)
	reRate = regexp.MustCompile(`^[0-9]{1,3}(\.[0-9]{1,3})?$`)
)

// autoOr reports whether v is empty, "auto", or matches re.
func autoOr(v string, re *regexp.Regexp) bool {
	return v == "" || strings.EqualFold(v, "auto") || re.MatchString(v)
}

func isAuto(v string) bool { return v == "" || strings.EqualFold(v, "auto") }

func (p *Preset) validate() error {
	p.Name = strings.TrimSpace(p.Name)
	if p.Name == "" {
		return errors.New("Name is required")
	}
	p.Container = strings.ToLower(p.Container)
	switch p.Container {
	case "mp4":
		if p.Video == nil && p.Audio == nil {
			return errors.New("mp4 presets need Video, Audio, or both")
		}
	case "mp3":
		if p.Video != nil {
			return errors.New("mp3 presets cannot have Video")
		}
		if p.Audio == nil || !strings.EqualFold(p.Audio.Codec, "mp3") {
			return errors.New("mp3 presets need Audio with Codec mp3")
		}
	case "m4a":
		if p.Video != nil {
			return errors.New("m4a presets cannot have Video")
		}
		if p.Audio == nil || !strings.EqualFold(p.Audio.Codec, "AAC") {
			return errors.New("m4a presets need Audio with Codec AAC")
		}
	default:
		return errors.New("Container must be mp4, mp3 or m4a")
	}
	if v := p.Video; v != nil {
		if !strings.EqualFold(v.Codec, "H.264") {
			return errors.New("Video.Codec must be H.264")
		}
		v.Codec = "H.264"
		if !autoOr(v.BitRate, reInt) || !autoOr(v.MaxWidth, reInt) || !autoOr(v.MaxHeight, reInt) {
			return errors.New("Video.BitRate, MaxWidth and MaxHeight must be positive integers or auto")
		}
		if !autoOr(v.FrameRate, reRate) {
			return errors.New("Video.FrameRate must be a number or auto")
		}
	}
	if a := p.Audio; a != nil {
		switch strings.ToLower(a.Codec) {
		case "aac":
			a.Codec = "AAC"
		case "mp3":
			a.Codec = "mp3"
		default:
			return errors.New("Audio.Codec must be AAC or mp3")
		}
		if !autoOr(a.BitRate, reInt) || !autoOr(a.SampleRate, reInt) {
			return errors.New("Audio.BitRate and SampleRate must be positive integers or auto")
		}
		if !isAuto(a.Channels) && a.Channels != "1" && a.Channels != "2" {
			return errors.New("Audio.Channels must be 1, 2 or auto")
		}
	}
	return nil
}

// ffmpegArgs builds the ffmpeg command line for one output. Every value has
// been validated, and arguments are passed to exec directly (no shell).
func ffmpegArgs(p *Preset, in, out string) []string {
	args := []string{"-hide_banner", "-nostdin", "-loglevel", "error", "-y", "-i", in}
	if v := p.Video; v != nil {
		args = append(args, "-c:v", "libx264", "-pix_fmt", "yuv420p")
		if !isAuto(v.BitRate) {
			args = append(args, "-b:v", v.BitRate+"k")
		}
		if !isAuto(v.MaxWidth) || !isAuto(v.MaxHeight) {
			w, h := "iw", "ih"
			if !isAuto(v.MaxWidth) {
				w = "'min(iw," + v.MaxWidth + ")'"
			}
			if !isAuto(v.MaxHeight) {
				h = "'min(ih," + v.MaxHeight + ")'"
			}
			args = append(args, "-vf", "scale=w="+w+":h="+h+":force_original_aspect_ratio=decrease:force_divisible_by=2")
		} else {
			args = append(args, "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2")
		}
		if !isAuto(v.FrameRate) {
			args = append(args, "-r", v.FrameRate)
		}
	} else {
		args = append(args, "-vn")
	}
	if a := p.Audio; a != nil {
		codec := "aac"
		if a.Codec == "mp3" {
			codec = "libmp3lame"
		}
		args = append(args, "-c:a", codec)
		if !isAuto(a.BitRate) {
			args = append(args, "-b:a", a.BitRate+"k")
		}
		if !isAuto(a.SampleRate) {
			args = append(args, "-ar", a.SampleRate)
		}
		if !isAuto(a.Channels) {
			args = append(args, "-ac", a.Channels)
		}
	} else {
		args = append(args, "-an")
	}
	switch p.Container {
	case "mp4", "m4a":
		args = append(args, "-f", "mp4", "-movflags", "+faststart")
	case "mp3":
		args = append(args, "-f", "mp3")
	}
	return append(args, out)
}
