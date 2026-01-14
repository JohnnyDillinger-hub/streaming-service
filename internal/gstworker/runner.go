package gstworker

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
	cmdRTMPOut []*exec.Cmd
	cmdRecord  *exec.Cmd

	exitCode  *int
	lastErr   error
	stoppedAt *time.Time
}

func New(logger *log.Logger) *Runner {
	if logger == nil {
		logger = log.New(os.Stdout, "[gstreamer-worker] ", log.LstdFlags|log.Lmicroseconds)
	}
	return &Runner{
		Engine: common.EngineGStreamer,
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

	// Best effort.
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
	playlistPath := filepath.Join(hlsDir, playlist)
	segPath := filepath.Join(hlsDir, segName)

	gstBin := os.Getenv("GST_LAUNCH_BIN")
	if gstBin == "" {
		gstBin = "gst-launch-1.0"
	}

	pipeline := buildHlsPipeline(j.req.InputURL, playlistPath, segPath, segTime, listSize, j.req.Effects, j.req.PreferGPU)
	args := []string{"-e"}
	args = append(args, strings.Fields(pipeline)...)

	cmd := exec.CommandContext(j.ctx, gstBin, args...)
	cmd.Env = append(os.Environ(), flattenEnv(j.req.Env)...)
	cmd.Stdout, cmd.Stderr = logWriters(hlsDir, "gst_hls", r.Logger)

	r.Logger.Printf("starting gstreamer HLS job=%s: %s %s", j.req.JobID, gstBin, strings.Join(args, " "))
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

	gstBin := os.Getenv("GST_LAUNCH_BIN")
	if gstBin == "" {
		gstBin = "gst-launch-1.0"
	}

	for idx, outCfg := range enabled {
		pubURL := outCfg.PublishURL()
		if pubURL == "" {
			return fmt.Errorf("invalid rtmp_out[%d] config (base_url/app/stream)", idx)
		}
		pipeline := buildRtmpOutPipeline(j.req.InputURL, pubURL, j.req.Effects, j.req.PreferGPU)
		args := []string{"-e"}
		args = append(args, strings.Fields(pipeline)...)

		cmd := exec.CommandContext(j.ctx, gstBin, args...)
		cmd.Env = append(os.Environ(), flattenEnv(j.req.Env)...)
		cmd.Stdout, cmd.Stderr = logWriters(outDir, fmt.Sprintf("gst_rtmp_%d", idx), r.Logger)

		r.Logger.Printf("starting gstreamer RTMP_OUT[%d] job=%s: %s %s", idx, j.req.JobID, gstBin, strings.Join(args, " "))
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

	gstBin := os.Getenv("GST_LAUNCH_BIN")
	if gstBin == "" {
		gstBin = "gst-launch-1.0"
	}

	mode := strings.ToLower(strings.TrimSpace(j.req.Record.Mode))
	if mode == "" {
		mode = "copy"
	}
	// In GStreamer we implement only "copy" (remux) by default for simplicity.
	pipeline := buildMp4RemuxPipeline(j.req.InputURL, recPath)

	args := []string{"-e"}
	args = append(args, strings.Fields(pipeline)...)

	cmd := exec.CommandContext(j.ctx, gstBin, args...)
	cmd.Env = append(os.Environ(), flattenEnv(j.req.Env)...)
	cmd.Stdout, cmd.Stderr = logWriters(j.req.OutputDir, "gst_record", r.Logger)

	r.Logger.Printf("starting gstreamer RECORD job=%s: %s %s", j.req.JobID, gstBin, strings.Join(args, " "))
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

func buildHlsPipeline(inputURL, playlistPath, segPath string, segTime, listSize int, eff common.EffectsConfig, preferGPU bool) string {
	// This pipeline assumes:
	// - input is RTMP FLV (H.264/AAC typical from OBS)
	// - we decode video to raw, apply textoverlay, re-encode to H.264, mux to MPEG-TS and then hlssink2.
	//
	// NOTE: rtmpsrc and hlssink2 require gst-plugins-bad. textoverlay requires base/good + pango.
	text := strings.TrimSpace(eff.OverlayText)
	textOverlay := ""
	if text != "" {
		x := eff.TextX
		y := eff.TextY
		fs := eff.FontSize
		if fs <= 0 {
			fs = 24
		}
		// textoverlay positions are alignment-based; we keep it simple.
		textOverlay = fmt.Sprintf(" ! textoverlay text=\"%s\" valignment=top halignment=left font-desc=\"Sans, %d\" ", escapeGstString(text), fs)
		_ = x
		_ = y // (can be added later via "xpad"/"ypad" properties)
	}

	enc := "x264enc tune=zerolatency speed-preset=superfast bitrate=2500 key-int-max=60"
	if preferGPU {
		// Use nvcodec plugin if available (see docker-compose.gpu.yml for NVIDIA container runtime settings).
		// Note: in some builds 'bitrate' is not supported; 'max-bitrate' is.
		if hasGstElementCached("nvh264enc") {
			enc = "nvh264enc max-bitrate=2500"
		}
	}

	return fmt.Sprintf(
		"rtmpsrc location=\"%s\" ! flvdemux name=d "+
			" d.video ! queue ! h264parse ! avdec_h264 ! videoconvert %s ! %s ! h264parse ! queue ! mux. "+
			" d.audio ! queue ! aacparse ! avdec_aac ! audioconvert ! voaacenc bitrate=128000 ! aacparse ! queue ! mux. "+
			" mpegtsmux name=mux ! hlssink2 location=\"%s\" playlist-location=\"%s\" target-duration=%d max-files=%d",
		inputURL, textOverlay, enc, segPath, playlistPath, segTime, listSize,
	)
}

func buildRtmpOutPipeline(inputURL, publishURL string, eff common.EffectsConfig, preferGPU bool) string {
	// Decode, apply overlay, re-encode to H.264/AAC and publish as RTMP (FLV).
	text := strings.TrimSpace(eff.OverlayText)
	textOverlay := ""
	if text != "" {
		fs := eff.FontSize
		if fs <= 0 {
			fs = 24
		}
		textOverlay = fmt.Sprintf(" ! textoverlay text=\"%s\" valignment=top halignment=left font-desc=\"Sans, %d\" ", escapeGstString(text), fs)
	}

	enc := "x264enc tune=zerolatency speed-preset=superfast bitrate=2500 key-int-max=60"
	if preferGPU {
		// Use nvcodec plugin if available. Note: in some builds 'bitrate' is not supported; 'max-bitrate' is.
		if hasGstElementCached("nvh264enc") {
			enc = "nvh264enc max-bitrate=2500"
		}
	}

	return fmt.Sprintf(
		"rtmpsrc location=\"%s\" ! flvdemux name=d "+
			" d.video ! queue ! h264parse ! avdec_h264 ! videoconvert %s ! %s ! h264parse ! queue ! mux. "+
			" d.audio ! queue ! aacparse ! avdec_aac ! audioconvert ! voaacenc bitrate=128000 ! aacparse ! queue ! mux. "+
			" flvmux name=mux streamable=true ! rtmpsink location=\"%s\"",
		inputURL, textOverlay, enc, publishURL,
	)
}

func buildMp4RemuxPipeline(inputURL, mp4Path string) string {
	// Remux H.264/AAC from FLV into fragmented MP4 without decode.
	// mp4mux (qtmux) supports fragmentation; for long recordings this is useful.
	return fmt.Sprintf(
		"rtmpsrc location=\"%s\" ! flvdemux name=d "+
			" d.video ! queue ! h264parse ! mux. "+
			" d.audio ! queue ! aacparse ! mux. "+
			" mp4mux name=mux fragment-duration=1000 ! filesink location=\"%s\"",
		inputURL, mp4Path,
	)
}

var (
	inspectOnce sync.Once
	inspectBin  string
	inspectErr  error

	gstElementCache sync.Map // map[string]bool
)

func hasGstElementCached(element string) bool {
	if element = strings.TrimSpace(element); element == "" {
		return false
	}
	if v, ok := gstElementCache.Load(element); ok {
		b, _ := v.(bool)
		return b
	}

	inspectOnce.Do(func() {
		bin := os.Getenv("GST_INSPECT_BIN")
		if bin == "" {
			bin = "gst-inspect-1.0"
		}
		// We don't hard-fail here; if gst-inspect isn't available, just report false.
		if _, err := exec.LookPath(bin); err != nil {
			inspectErr = err
			return
		}
		inspectBin = bin
	})

	if inspectErr != nil || inspectBin == "" {
		gstElementCache.Store(element, false)
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, inspectBin, element)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	ok := cmd.Run() == nil
	gstElementCache.Store(element, ok)
	return ok
}

func escapeGstString(s string) string {
	// Basic escaping for quotes/backslashes in gst-launch args.
	s = strings.ReplaceAll(s, "\\", "\\\\")
	s = strings.ReplaceAll(s, "\"", "\\\"")
	return s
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

func strconvI(i int) string { return strconv.Itoa(i) }
