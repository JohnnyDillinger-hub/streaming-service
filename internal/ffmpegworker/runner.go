package ffmpegworker

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"local-streaming/internal/common"
	"local-streaming/internal/workerapi"
)

type Runner struct {
	Engine common.Engine
	Logger *log.Logger

	mu   sync.Mutex
	jobs map[string]*job
}

type job struct {
	req common.JobStartRequest

	ctx    context.Context
	cancel context.CancelFunc

	status common.JobInfo

	cmdHLS     *exec.Cmd
	cmdRecord  *exec.Cmd
	cmdRTMPOut []*exec.Cmd
	exitCode   *int
	lastErr    error
	stoppedAt  *time.Time
}

func New(logger *log.Logger) *Runner {
	if logger == nil {
		logger = log.New(os.Stdout, "[ffmpeg-worker] ", log.LstdFlags|log.Lmicroseconds)
	}
	return &Runner{
		Engine: common.EngineFFmpeg,
		Logger: logger,
		jobs:   make(map[string]*job),
	}
}

func (r *Runner) Start(req common.JobStartRequest) (common.JobInfo, error) {
	r.mu.Lock()
	if _, ok := r.jobs[req.JobID]; ok {
		r.mu.Unlock()
		return common.JobInfo{}, workerapi.ErrAlreadyRunning
	}
	ctx, cancel := context.WithCancel(context.Background())
	j := &job{
		req:    req,
		ctx:    ctx,
		cancel: cancel,
		status: common.JobInfo{
			JobID:     req.JobID,
			Engine:    r.Engine,
			Status:    common.JobStatusStarting,
			InputURL:  req.InputURL,
			OutputDir: req.OutputDir,
			StartedAt: time.Now().UTC(),
			Meta:      map[string]string{},
		},
	}
	r.jobs[req.JobID] = j
	r.mu.Unlock()

	if err := os.MkdirAll(req.OutputDir, 0o755); err != nil {
		r.failJob(req.JobID, fmt.Errorf("mkdir output dir: %w", err))
		return r.Get(req.JobID)
	}

	// Start HLS pipeline (processed), optional RTMP publish (for WebRTC), and recording pipeline.
	hlsErr := r.startHLS(j)
	rtmpErr := r.startRTMPOut(j)
	recErr := r.startRecord(j)

	if hlsErr != nil || rtmpErr != nil || recErr != nil {
		var sb strings.Builder
		if hlsErr != nil {
			sb.WriteString("hls: " + hlsErr.Error())
		}
		if rtmpErr != nil {
			if sb.Len() > 0 {
				sb.WriteString("; ")
			}
			sb.WriteString("rtmp_out: " + rtmpErr.Error())
		}
		if recErr != nil {
			if sb.Len() > 0 {
				sb.WriteString("; ")
			}
			sb.WriteString("record: " + recErr.Error())
		}
		r.failJob(req.JobID, errors.New(sb.String()))
		return r.Get(req.JobID)
	}

	r.setRunning(req.JobID)
	return r.Get(req.JobID)
}

func (r *Runner) Stop(jobID string) (common.JobInfo, error) {
	r.mu.Lock()
	j, ok := r.jobs[jobID]
	if !ok {
		r.mu.Unlock()
		return common.JobInfo{}, fmt.Errorf("job %q not found", jobID)
	}
	if j.cancel != nil {
		j.cancel()
	}
	r.mu.Unlock()

	// Best effort: terminate processes.
	if j.cmdHLS != nil && j.cmdHLS.Process != nil {
		_ = j.cmdHLS.Process.Signal(os.Interrupt)
	}
	for _, c := range j.cmdRTMPOut {
		if c != nil && c.Process != nil {
			_ = c.Process.Signal(os.Interrupt)
		}
	}
	if j.cmdRecord != nil && j.cmdRecord.Process != nil {
		_ = j.cmdRecord.Process.Signal(os.Interrupt)
	}

	// Give them a moment then kill.
	time.Sleep(800 * time.Millisecond)
	if j.cmdHLS != nil && j.cmdHLS.Process != nil {
		_ = j.cmdHLS.Process.Kill()
	}
	for _, c := range j.cmdRTMPOut {
		if c != nil && c.Process != nil {
			_ = c.Process.Kill()
		}
	}
	if j.cmdRecord != nil && j.cmdRecord.Process != nil {
		_ = j.cmdRecord.Process.Kill()
	}

	r.mu.Lock()
	now := time.Now().UTC()
	j.status.Status = common.JobStatusStopped
	j.stoppedAt = &now
	j.status.StoppedAt = &now
	r.mu.Unlock()

	return r.Get(jobID)
}

func (r *Runner) Get(jobID string) (common.JobInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	j, ok := r.jobs[jobID]
	if !ok {
		return common.JobInfo{}, fmt.Errorf("job %q not found", jobID)
	}
	info := j.status
	if j.exitCode != nil {
		info.ExitCode = j.exitCode
	}
	if j.stoppedAt != nil {
		info.StoppedAt = j.stoppedAt
	}
	if j.lastErr != nil {
		info.Error = j.lastErr.Error()
	}
	return info, nil
}

func (r *Runner) List() ([]common.JobInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]common.JobInfo, 0, len(r.jobs))
	for _, j := range r.jobs {
		info := j.status
		if j.exitCode != nil {
			info.ExitCode = j.exitCode
		}
		if j.stoppedAt != nil {
			info.StoppedAt = j.stoppedAt
		}
		if j.lastErr != nil {
			info.Error = j.lastErr.Error()
		}
		out = append(out, info)
	}
	return out, nil
}

func (r *Runner) startHLS(j *job) error {
	if !j.req.HLS.Enabled {
		j.status.Meta["hls"] = "disabled"
		return nil
	}
	playlist := j.req.HLS.PlaylistName
	if playlist == "" {
		playlist = "index.m3u8"
	}
	segName := j.req.HLS.SegmentName
	if segName == "" {
		segName = "seg_%06d.ts"
	}
	segTime := j.req.HLS.SegmentTimeS
	if segTime <= 0 {
		segTime = 2
	}
	listSize := j.req.HLS.ListSize
	if listSize <= 0 {
		listSize = 6
	}

	hlsDir := filepath.Join(j.req.OutputDir, "hls")
	if err := os.MkdirAll(hlsDir, 0o755); err != nil {
		return err
	}

	ffmpegBin := os.Getenv("FFMPEG_BIN")
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}

	vf := buildVideoFilter(j.req.Effects)
	videoCodec := pickVideoCodec(j.req)
	audioCodec := pickAudioCodec(j.req)

	playlistPath := filepath.Join(hlsDir, playlist)
	segPath := filepath.Join(hlsDir, segName)

	args := []string{
		"-hide_banner",
		"-y",
		"-i", j.req.InputURL,
		"-fflags", "nobuffer",
		"-flags", "low_delay",
	}
	if vf != "" {
		args = append(args, "-vf", vf)
	}
	args = append(args,
		"-c:v", videoCodec,
		"-c:a", audioCodec,
		"-b:a", "128k",
		"-g", "60",
		"-keyint_min", "60",
		"-sc_threshold", "0",
		"-f", "hls",
		"-hls_time", strconv.Itoa(segTime),
		"-hls_list_size", strconv.Itoa(listSize),
		"-hls_segment_filename", segPath,
	)
	flags := []string{"program_date_time"}
	if j.req.HLS.DeleteOld {
		flags = append(flags, "delete_segments")
	}
	args = append(args, "-hls_flags", strings.Join(flags, "+"))
	args = append(args, playlistPath)

	cmd := exec.CommandContext(j.ctx, ffmpegBin, args...)
	cmd.Env = append(os.Environ(), flattenEnv(j.req.Env)...)
	cmd.Stdout, cmd.Stderr = logWriters(hlsDir, "ffmpeg_hls", r.Logger)

	r.Logger.Printf("starting ffmpeg HLS job=%s: %s %s", j.req.JobID, ffmpegBin, strings.Join(args, " "))
	if err := cmd.Start(); err != nil {
		return err
	}
	j.cmdHLS = cmd
	j.status.Meta["hls_dir"] = hlsDir
	j.status.Meta["hls_playlist"] = playlistPath

	go r.waitAndUpdate(j.req.JobID, "hls", cmd)
	return nil
}

func (r *Runner) startRTMPOut(j *job) error {
	outs := append([]common.RTMPOutConfig{}, j.req.RTMPOuts...)
	if len(outs) == 0 && j.req.RTMPOut.Enabled {
		outs = append(outs, j.req.RTMPOut)
	}
	// Filter disabled entries.
	enabled := make([]common.RTMPOutConfig, 0, len(outs))
	for _, o := range outs {
		if o.Enabled {
			enabled = append(enabled, o)
		}
	}
	if len(enabled) == 0 {
		j.status.Meta["rtmp_out"] = "disabled"
		return nil
	}

	outDir := filepath.Join(j.req.OutputDir, "rtmp_out")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	ffmpegBin := os.Getenv("FFMPEG_BIN")
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}

	vf := buildVideoFilter(j.req.Effects)
	videoCodec := pickVideoCodec(j.req)
	audioCodec := pickAudioCodec(j.req)

	for idx, outCfg := range enabled {
		pubURL := outCfg.PublishURL()
		if pubURL == "" {
			return fmt.Errorf("invalid rtmp_out[%d] config (base_url/app/stream)", idx)
		}
		args := []string{
			"-hide_banner",
			"-y",
			"-i", j.req.InputURL,
			"-fflags", "nobuffer",
			"-flags", "low_delay",
		}
		if vf != "" {
			args = append(args, "-vf", vf)
		}
		args = append(args,
			"-c:v", videoCodec,
			"-c:a", audioCodec,
			"-b:a", "128k",
			"-g", "60",
			"-keyint_min", "60",
			"-sc_threshold", "0",
			"-f", "flv",
			pubURL,
		)

		cmd := exec.CommandContext(j.ctx, ffmpegBin, args...)
		cmd.Env = append(os.Environ(), flattenEnv(j.req.Env)...)
		cmd.Stdout, cmd.Stderr = logWriters(outDir, fmt.Sprintf("ffmpeg_rtmp_%d", idx), r.Logger)

		r.Logger.Printf("starting ffmpeg RTMP_OUT[%d] job=%s: %s %s", idx, j.req.JobID, ffmpegBin, strings.Join(args, " "))
		if err := cmd.Start(); err != nil {
			return err
		}
		j.cmdRTMPOut = append(j.cmdRTMPOut, cmd)
		j.status.Meta[fmt.Sprintf("rtmp_out_url_%d", idx)] = pubURL
		go r.waitAndUpdate(j.req.JobID, fmt.Sprintf("rtmp_out_%d", idx), cmd)
	}
	j.status.Meta["rtmp_out"] = "enabled"
	return nil
}

func (r *Runner) startRecord(j *job) error {
	if !j.req.Record.Enabled {
		j.status.Meta["record"] = "disabled"
		return nil
	}
	recPath := j.req.Record.Path
	if recPath == "" {
		recPath = filepath.Join(j.req.OutputDir, "record.mp4")
	}
	if err := os.MkdirAll(filepath.Dir(recPath), 0o755); err != nil {
		return err
	}

	ffmpegBin := os.Getenv("FFMPEG_BIN")
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}

	mode := strings.ToLower(strings.TrimSpace(j.req.Record.Mode))
	if mode == "" {
		mode = "copy"
	}

	args := []string{
		"-hide_banner",
		"-y",
		"-i", j.req.InputURL,
		"-fflags", "nobuffer",
		"-flags", "low_delay",
	}
	if mode == "copy" {
		args = append(args, "-c", "copy")
	} else {
		vf := buildVideoFilter(j.req.Effects)
		if vf != "" {
			args = append(args, "-vf", vf)
		}
		args = append(args,
			"-c:v", pickVideoCodec(j.req),
			"-c:a", pickAudioCodec(j.req),
			"-b:a", "128k",
			"-g", "60",
			"-keyint_min", "60",
			"-sc_threshold", "0",
		)
	}
	// Fragmented MP4 so it's playable even before the job stops.
	args = append(args, "-movflags", "+frag_keyframe+empty_moov+default_base_moof", recPath)

	cmd := exec.CommandContext(j.ctx, ffmpegBin, args...)
	cmd.Env = append(os.Environ(), flattenEnv(j.req.Env)...)
	cmd.Stdout, cmd.Stderr = logWriters(j.req.OutputDir, "ffmpeg_record", r.Logger)

	r.Logger.Printf("starting ffmpeg RECORD job=%s: %s %s", j.req.JobID, ffmpegBin, strings.Join(args, " "))
	if err := cmd.Start(); err != nil {
		return err
	}
	j.cmdRecord = cmd
	j.status.Meta["record_path"] = recPath
	j.status.Meta["record_mode"] = mode

	go r.waitAndUpdate(j.req.JobID, "record", cmd)
	return nil
}

func (r *Runner) setRunning(jobID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if j, ok := r.jobs[jobID]; ok {
		j.status.Status = common.JobStatusRunning
	}
}

func (r *Runner) failJob(jobID string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if j, ok := r.jobs[jobID]; ok {
		j.status.Status = common.JobStatusFailed
		j.lastErr = err
		now := time.Now().UTC()
		j.stoppedAt = &now
		j.status.StoppedAt = &now
	}
}

func (r *Runner) waitAndUpdate(jobID, sub string, cmd *exec.Cmd) {
	err := cmd.Wait()

	exitCode := 0
	if err != nil {
		exitCode = exitCodeFromErr(err)
	}
	r.mu.Lock()
	j, ok := r.jobs[jobID]
	if ok {
		j.exitCode = &exitCode
		if err != nil && !errors.Is(err, context.Canceled) {
			j.lastErr = fmt.Errorf("%s process exited: %w", sub, err)
			j.status.Status = common.JobStatusFailed
		}
	}
	r.mu.Unlock()

	if err != nil && !errors.Is(err, context.Canceled) {
		r.Logger.Printf("job=%s %s exited err=%v", jobID, sub, err)
	} else {
		r.Logger.Printf("job=%s %s exited code=%d", jobID, sub, exitCode)
	}
}

func buildVideoFilter(e common.EffectsConfig) string {
	if strings.TrimSpace(e.OverlayText) == "" {
		return ""
	}
	x := e.TextX
	y := e.TextY
	fs := e.FontSize
	if fs <= 0 {
		fs = 24
	}
	// Note: drawtext needs fonts installed. In Docker we install DejaVu.
	// Escape ':' and ''' safely for ffmpeg expression.
	text := strings.ReplaceAll(e.OverlayText, ":", "\\:")
	text = strings.ReplaceAll(text, "'", "\\'")
	return fmt.Sprintf("drawtext=text='%s':x=%d:y=%d:fontsize=%d:fontcolor=white:box=1:boxcolor=black@0.5:boxborderw=8",
		text, x, y, fs)
}

func pickVideoCodec(req common.JobStartRequest) string {
	if strings.TrimSpace(req.VideoCodec) != "" {
		return req.VideoCodec
	}
	if req.PreferGPU && hasNVENC() {
		return "h264_nvenc"
	}
	return "libx264"
}

func pickAudioCodec(req common.JobStartRequest) string {
	if strings.TrimSpace(req.AudioCodec) != "" {
		return req.AudioCodec
	}
	return "aac"
}

func hasNVENC() bool {
	// Simple heuristic: if nvidia-smi exists and we are not on darwin.
	if runtime.GOOS == "darwin" {
		return false
	}
	_, err := exec.LookPath("nvidia-smi")
	return err == nil
}

func flattenEnv(m map[string]string) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k, v := range m {
		out = append(out, k+"="+v)
	}
	return out
}

func logWriters(dir, prefix string, logger *log.Logger) (io.Writer, io.Writer) {
	_ = os.MkdirAll(dir, 0o755)
	outPath := filepath.Join(dir, prefix+".stdout.log")
	errPath := filepath.Join(dir, prefix+".stderr.log")
	outF, _ := os.Create(outPath)
	errF, _ := os.Create(errPath)

	// Also mirror stderr to our logger line-by-line.
	pr, pw := io.Pipe()
	go func() {
		scanner := bufio.NewScanner(pr)
		for scanner.Scan() {
			logger.Printf("%s: %s", prefix, scanner.Text())
		}
		_ = pr.Close()
	}()
	stderr := io.MultiWriter(errF, pw)
	stdout := io.MultiWriter(outF)
	return stdout, stderr
}

func exitCodeFromErr(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		if ee.ProcessState != nil {
			return ee.ProcessState.ExitCode()
		}
		return 1
	}
	return 0
}
