package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	// "unicode/utf8"

	"github.com/gorilla/websocket"
	"github.com/yourorg/boundless-bastion/cmd/internal/core"
)

const (
	envSmallBid       = "BID_SMALL_AMOUNT"
	envLargeBid       = "BID_LARGE_AMOUNT"
	envMaxConcurrency = "BIDDER_MAX_CONCURRENT_PROOFS"
)

type daemonConfig struct {
	allowedPaths    []string
	allowedCommands []string
}

// ConfigPayload matches the JSON payload used for watcher updates.
type ConfigPayload struct {
	SmallBid       *float64 `json:"small_bid"`
	LargeBid       *float64 `json:"large_bid"`
	MaxConcurrency *int     `json:"max_concurrency"`
}

type LastSeen struct {
	SmallBid          float64
	HasSmallBid       bool
	LargeBid          float64
	HasLargeBid       bool
	MaxConcurrency    int
	HasMaxConcurrency bool
	Initialized       bool
}

type LogEntry struct {
	Timestamp time.Time
	Message   string
}

type LogBuffer struct {
	mu       sync.Mutex
	entries  []LogEntry
	maxItems int
}

func NewLogBuffer(maxItems int) *LogBuffer {
	return &LogBuffer{maxItems: maxItems}
}

func (lb *LogBuffer) Write(p []byte) (int, error) {
	msg := strings.TrimRight(string(p), "\n")
	if msg == "" {
		return len(p), nil
	}
	lb.mu.Lock()
	defer lb.mu.Unlock()
	lb.entries = append(lb.entries, LogEntry{
		Timestamp: time.Now().UTC(),
		Message:   msg,
	})
	if lb.maxItems > 0 && len(lb.entries) > lb.maxItems {
		overflow := len(lb.entries) - lb.maxItems
		lb.entries = lb.entries[overflow:]
	}
	return len(p), nil
}

func (lb *LogBuffer) Snapshot(max int) []LogEntry {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	if len(lb.entries) == 0 {
		return nil
	}
	if max <= 0 || max >= len(lb.entries) {
		cp := make([]LogEntry, len(lb.entries))
		copy(cp, lb.entries)
		return cp
	}
	cp := make([]LogEntry, max)
	copy(cp, lb.entries[:max])
	return cp
}

func (lb *LogBuffer) Drop(n int) {
	if n <= 0 {
		return
	}
	lb.mu.Lock()
	defer lb.mu.Unlock()
	if n >= len(lb.entries) {
		lb.entries = nil
		return
	}
	lb.entries = lb.entries[n:]
}

type LogForwarder struct {
	client   *http.Client
	endpoint string
	buffer   *LogBuffer
	maxBatch int
	source   string
	mu       sync.Mutex
	backoff  time.Duration
	nextSend time.Time
}

func NewLogForwarder(endpoint string, client *http.Client, buffer *LogBuffer) *LogForwarder {
	return &LogForwarder{
		client:   client,
		endpoint: endpoint,
		buffer:   buffer,
		maxBatch: 100,
		source:   "succinct_prover",
	}
}

func (lf *LogForwarder) Flush() {
	if lf == nil || lf.endpoint == "" || lf.buffer == nil {
		return
	}

	lf.mu.Lock()
	if !lf.nextSend.IsZero() && time.Now().Before(lf.nextSend) {
		lf.mu.Unlock()
		return
	}
	lf.mu.Unlock()

	batch := lf.buffer.Snapshot(lf.maxBatch)
	if len(batch) == 0 {
		return
	}

	payload := struct {
		Logs []struct {
			Source    string `json:"source"`
			Timestamp string `json:"timestamp,omitempty"`
			Message   string `json:"message"`
		} `json:"logs"`
	}{Logs: make([]struct {
		Source    string `json:"source"`
		Timestamp string `json:"timestamp,omitempty"`
		Message   string `json:"message"`
	}, len(batch))}

	for i, entry := range batch {
		payload.Logs[i].Source = lf.source
		payload.Logs[i].Message = entry.Message
		payload.Logs[i].Timestamp = entry.Timestamp.UTC().Format(time.RFC3339)
	}

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		log.Printf("failed to marshal log payload: %v", err)
		return
	}

	req, err := http.NewRequest(http.MethodPost, lf.endpoint, bytes.NewReader(payloadBytes))
	if err != nil {
		log.Printf("failed to build log POST request: %v", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := lf.client.Do(req)
	if err != nil {
		lf.backoffFailure(err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		lf.backoffFailure(errors.New(string(body)))
		return
	}

	lf.buffer.Drop(len(batch))
	lf.resetBackoff()
	log.Printf("Forwarded %d log entries to backend", len(batch))
}

func (lf *LogForwarder) backoffFailure(err error) {
	log.Printf("failed to forward logs: %v", err)
	lf.mu.Lock()
	defer lf.mu.Unlock()
	if lf.backoff == 0 {
		lf.backoff = 5 * time.Second
	} else {
		lf.backoff *= 2
		if lf.backoff > time.Minute {
			lf.backoff = time.Minute
		}
	}
	lf.nextSend = time.Now().Add(lf.backoff)
}

func (lf *LogForwarder) resetBackoff() {
	lf.mu.Lock()
	defer lf.mu.Unlock()
	lf.backoff = 0
	lf.nextSend = time.Time{}
}

type Watcher struct {
	envPath string
	dryRun  bool
	last    *LastSeen
	mu      sync.Mutex
}

func NewWatcher(envPath string, dryRun bool) *Watcher {
	return &Watcher{
		envPath: envPath,
		dryRun:  dryRun,
		last:    &LastSeen{},
	}
}

func (w *Watcher) Apply(payload *ConfigPayload, source string) (bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return applyPayload(payload, source, w.envPath, w.last, w.dryRun)
}

func (w *Watcher) Snapshot() ConfigPayload {
	w.mu.Lock()
	defer w.mu.Unlock()

	var out ConfigPayload
	if w.last.HasSmallBid {
		val := w.last.SmallBid
		out.SmallBid = &val
	}
	if w.last.HasLargeBid {
		val := w.last.LargeBid
		out.LargeBid = &val
	}
	if w.last.HasMaxConcurrency {
		val := w.last.MaxConcurrency
		out.MaxConcurrency = &val
	}
	return out
}

var cfg daemonConfig
var upgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

func main() {
	cfg = loadConfig()

	envPath := strings.TrimSpace(os.Getenv("DAEMON_ENV_PATH"))
	dryRun := strings.EqualFold(strings.TrimSpace(os.Getenv("DAEMON_DRY_RUN")), "true")
	watcher := NewWatcher(envPath, dryRun)
	client := &http.Client{Timeout: 10 * time.Second}

	backendEndpoint := strings.TrimSpace(os.Getenv("DAEMON_BACKEND_ENDPOINT"))
	if backendEndpoint == "" {
		backendEndpoint = "http://localhost:8080/api/integrations/daemon"
	}
	rawLogUnit := strings.TrimSpace(os.Getenv("DAEMON_LOG_UNIT"))
	logUnit := rawLogUnit
	switch strings.ToLower(rawLogUnit) {
	case "", "none", "off", "disabled", "disable":
		logUnit = ""
	}
	if logUnit == "" && rawLogUnit == "" {
		logUnit = "bidder"
		log.Printf("DAEMON_LOG_UNIT not set; defaulting to %s", logUnit)
	} else if logUnit == "" {
		log.Printf("DAEMON_LOG_UNIT=%q disables journal streaming", rawLogUnit)
	}

	var (
		logBuf       *LogBuffer
		logForwarder *LogForwarder
		logCtx       context.Context
		cancelLogs   context.CancelFunc
	)
	if logUnit != "" {
		logBuf = NewLogBuffer(2000)
		logForwarder = NewLogForwarder(backendEndpoint, client, logBuf)
		logCtx, cancelLogs = context.WithCancel(context.Background())
		defer cancelLogs()
		go tailJournalLogs(logCtx, logUnit, logBuf)
		go func() {
			t := time.NewTicker(5 * time.Second)
			defer t.Stop()
			for {
				select {
				case <-t.C:
					logForwarder.Flush()
				case <-logCtx.Done():
					return
				}
			}
		}()
		log.Printf("Streaming journalctl logs from unit %s", logUnit)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("/api/v1/exec", handleExec)
	mux.HandleFunc("/api/v1/files", handleListFiles)
	mux.HandleFunc("/api/v1/file", handleReadFile)
	mux.HandleFunc("/set", func(w http.ResponseWriter, r *http.Request) {
		handleSet(w, r, watcher)
	})
	mux.HandleFunc("/config", func(w http.ResponseWriter, r *http.Request) {
		handleConfig(w, r, watcher)
	})

	port := envOr("DAEMON_PORT", "9081")
	log.Printf("Daemon listening on :%s", port)
	if err := http.ListenAndServe("127.0.0.1:"+port, mux); err != nil {
		log.Fatalf("daemon error: %v", err)
	}
}

func handleExec(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) {
		handleExecWS(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req core.ExecRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}
	if !isCommandAllowed(req.Script) {
		http.Error(w, "command not permitted", http.StatusForbidden)
		return
	}
	timeout := req.TimeoutSeconds
	if timeout <= 0 {
		timeout = 300
	}

	ctx := r.Context()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(timeout)*time.Second)
		defer cancel()
	}

	start := time.Now()
	stdout, stderr, exitCode, err := runScript(ctx, req.Script, req.WorkingDir)
	duration := time.Since(start)

	resp := core.ExecResponse{
		Stdout:     stdout,
		Stderr:     stderr,
		ExitCode:   exitCode,
		DurationMs: duration.Milliseconds(),
	}

	if err != nil {
		log.Printf("exec error: %v", err)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func handleExecWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("websocket upgrade failed: %v", err)
		return
	}
	defer conn.Close()

	for {
		var req core.ExecRequest
		if err := conn.ReadJSON(&req); err != nil {
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) || errors.Is(err, io.EOF) {
				return
			}
			log.Printf("read exec request: %v", err)
			return
		}
		if !isCommandAllowed(req.Script) {
			conn.WriteJSON(core.ExecResponse{
				Stdout:   "",
				Stderr:   "command not permitted",
				ExitCode: 1,
			})
			continue
		}
		timeout := req.TimeoutSeconds
		if timeout <= 0 {
			timeout = 300
		}

		ctx := r.Context()
		var cancel context.CancelFunc
		if timeout > 0 {
			ctx, cancel = context.WithTimeout(ctx, time.Duration(timeout)*time.Second)
		}

		start := time.Now()
		stdout, stderr, exitCode, err := runScript(ctx, req.Script, req.WorkingDir)
		duration := time.Since(start)
		if cancel != nil {
			cancel()
		}

		resp := core.ExecResponse{
			Stdout:     stdout,
			Stderr:     stderr,
			ExitCode:   exitCode,
			DurationMs: duration.Milliseconds(),
		}

		if err != nil {
			log.Printf("exec error: %v", err)
			if resp.Stderr == "" {
				resp.Stderr = err.Error()
			}
		}

		if err := conn.WriteJSON(resp); err != nil {
			log.Printf("write exec response: %v", err)
			return
		}
	}
}

func runScript(ctx context.Context, script string, workdir string) (string, string, int, error) {
	if strings.TrimSpace(script) == "" {
		return "", "empty script", 1, errors.New("empty script")
	}
	shell, args := resolveShell(script)
	if shell == "" {
		return "", "no shell available", 1, errors.New("no shell available to run command")
	}
	cmd := exec.CommandContext(ctx, shell, args...)
	if workdir != "" {
		cmd.Dir = workdir
	}

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	exitCode := 0
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = 1
		}
		if stderr.Len() == 0 {
			// Surface process start failures (e.g., missing shell) to the caller.
			stderr.WriteString(err.Error())
		}
	}
	return stdout.String(), stderr.String(), exitCode, err
}

func resolveShell(script string) (string, []string) {
	trimmed := strings.TrimSpace(script)
	if trimmed == "" {
		return "", nil
	}
	if runtime.GOOS == "windows" {
		return "powershell", []string{"-NoProfile", "-NonInteractive", "-Command", script}
	}
	return "bash", []string{"-lc", script}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func loadConfig() daemonConfig {
	paths := parseList(envOr("DAEMON_ALLOWED_PATHS", ""))
	cleaned := make([]string, 0, len(paths))
	for _, p := range paths {
		if p == "" {
			continue
		}
		if abs, err := filepath.Abs(p); err == nil {
			cleaned = append(cleaned, abs)
		} else {
			cleaned = append(cleaned, filepath.Clean(p))
		}
	}
	return daemonConfig{
		allowedPaths:    cleaned,
		allowedCommands: parseList(envOr("DAEMON_ALLOWED_COMMANDS", "")),
	}
}

func parseList(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func isPathAllowed(path string) bool {
	if len(cfg.allowedPaths) == 0 {
		return true
	}
	targetAbs, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	for _, base := range cfg.allowedPaths {
		rel, err := filepath.Rel(base, targetAbs)
		if err != nil {
			continue
		}
		if rel == "." || rel == ".." {
			if rel == "." {
				return true
			}
			continue
		}
		if !strings.HasPrefix(rel, "..") {
			return true
		}
	}
	return false
}

func isCommandAllowed(script string) bool {
	trimmed := strings.TrimSpace(script)
	if trimmed == "" {
		return false
	}
	if len(cfg.allowedCommands) == 0 {
		return true
	}
	parts := strings.Fields(trimmed)
	if len(parts) == 0 {
		return false
	}
	cmd := filepath.Base(parts[0])
	for _, allowed := range cfg.allowedCommands {
		if cmd == allowed {
			return true
		}
	}
	return false
}

func handleListFiles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	target := strings.TrimSpace(r.URL.Query().Get("path"))
	if target == "" {
		target = "."
	}
	path := filepath.Clean(target)

	if !isPathAllowed(path) {
		http.Error(w, "path not permitted", http.StatusForbidden)
		return
	}

	info, err := os.Stat(path)
	if err != nil {
		http.Error(w, "path not found", http.StatusNotFound)
		return
	}
	if !info.IsDir() {
		http.Error(w, "path is not a directory", http.StatusBadRequest)
		return
	}

	entries, err := os.ReadDir(path)
	if err != nil {
		http.Error(w, "failed to read directory", http.StatusInternalServerError)
		return
	}

	resp := core.FileList{Path: path, Entries: make([]core.FileEntry, 0, len(entries))}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			continue
		}
		full := filepath.Join(path, entry.Name())
		resp.Entries = append(resp.Entries, core.FileEntry{
			Path:    full,
			Name:    entry.Name(),
			IsDir:   entry.IsDir(),
			Size:    info.Size(),
			ModTime: info.ModTime().Unix(),
		})
	}

	sort.Slice(resp.Entries, func(i, j int) bool {
		if resp.Entries[i].IsDir == resp.Entries[j].IsDir {
			return resp.Entries[i].Name < resp.Entries[j].Name
		}
		return resp.Entries[i].IsDir && !resp.Entries[j].IsDir
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func handleReadFile(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	target := strings.TrimSpace(r.URL.Query().Get("path"))
	if target == "" {
		http.Error(w, "path is required", http.StatusBadRequest)
		return
	}
	path := filepath.Clean(target)

	if !isPathAllowed(path) {
		http.Error(w, "path not permitted", http.StatusForbidden)
		return
	}

	info, err := os.Stat(path)
	if err != nil {
		http.Error(w, "path not found", http.StatusNotFound)
		return
	}
	if info.IsDir() {
		http.Error(w, "path is a directory", http.StatusBadRequest)
		return
	}

	const maxPreviewBytes = 512 * 1024
	f, err := os.Open(path)
	if err != nil {
		http.Error(w, "cannot open file", http.StatusInternalServerError)
		return
	}
	defer f.Close()

	buf := &bytes.Buffer{}
	if _, err := io.CopyN(buf, f, maxPreviewBytes+1); err != nil && err != io.EOF {
		http.Error(w, "failed to read file", http.StatusInternalServerError)
		return
	}
	if int64(buf.Len()) > maxPreviewBytes {
		buf.Truncate(maxPreviewBytes)
	}

	resp := core.FileContent{
		Path:    path,
		Content: buf.String(),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func handleSet(w http.ResponseWriter, r *http.Request, watcher *Watcher) {
	if watcher == nil || strings.TrimSpace(watcher.envPath) == "" {
		http.Error(w, "env watcher disabled", http.StatusBadRequest)
		return
	}
	payload, err := payloadFromRequest(r)
	if err != nil {
		http.Error(w, fmt.Sprintf("invalid payload: %v", err), http.StatusBadRequest)
		return
	}
	updated, err := watcher.Apply(payload, fmt.Sprintf("HTTP %s %s", r.Method, r.URL.Path))
	if err != nil {
		http.Error(w, fmt.Sprintf("apply failed: %v", err), http.StatusInternalServerError)
		return
	}

	status := "no_change"
	if updated {
		status = "applied"
	}
	resp := map[string]any{
		"status":  status,
		"current": watcher.Snapshot(),
	}
	writeJSON(w, resp)
}

func handleConfig(w http.ResponseWriter, _ *http.Request, watcher *Watcher) {
	if watcher == nil || strings.TrimSpace(watcher.envPath) == "" {
		http.Error(w, "env watcher disabled", http.StatusBadRequest)
		return
	}
	writeJSON(w, watcher.Snapshot())
}

func payloadFromRequest(r *http.Request) (*ConfigPayload, error) {
	switch r.Method {
	case http.MethodPost, http.MethodPut:
		var payload ConfigPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return nil, fmt.Errorf("decode JSON: %w", err)
		}
		return &payload, nil
	default:
		return payloadFromQuery(r.URL.Query())
	}
}

func payloadFromQuery(q url.Values) (*ConfigPayload, error) {
	var payload ConfigPayload
	var has bool

	if s := q.Get("small_bid"); s != "" {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, fmt.Errorf("parse small_bid: %w", err)
		}
		payload.SmallBid = &v
		has = true
	}
	if s := q.Get("large_bid"); s != "" {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, fmt.Errorf("parse large_bid: %w", err)
		}
		payload.LargeBid = &v
		has = true
	}
	if s := q.Get("max_concurrency"); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil {
			return nil, fmt.Errorf("parse max_concurrency: %w", err)
		}
		payload.MaxConcurrency = &v
		has = true
	}
	if !has {
		return nil, fmt.Errorf("no supported parameters provided")
	}
	return &payload, nil
}

func applyPayload(payload *ConfigPayload, source, envPath string, last *LastSeen, dryRun bool) (bool, error) {
	updates := make(map[string]string)

	if payload.SmallBid != nil {
		if !last.Initialized || !last.HasSmallBid || last.SmallBid != *payload.SmallBid {
			updates[envSmallBid] = formatFloat(*payload.SmallBid)
		}
	}
	if payload.LargeBid != nil {
		if !last.Initialized || !last.HasLargeBid || last.LargeBid != *payload.LargeBid {
			updates[envLargeBid] = formatFloat(*payload.LargeBid)
		}
	}
	if payload.MaxConcurrency != nil {
		if !last.Initialized || !last.HasMaxConcurrency || last.MaxConcurrency != *payload.MaxConcurrency {
			updates[envMaxConcurrency] = fmt.Sprintf("%d", *payload.MaxConcurrency)
		}
	}

	if len(updates) == 0 {
		if source == "" {
			log.Printf("No changes detected")
		} else {
			log.Printf("No changes detected from %s", source)
		}
		return false, nil
	}

	if source == "" {
		log.Printf("Detected changes: %+v", updates)
	} else {
		log.Printf("Detected changes from %s: %+v", source, updates)
	}

	if err := updateEnvFile(envPath, updates); err != nil {
		return false, fmt.Errorf("update .env: %w", err)
	}
	if err := confirmEnvValues(envPath, updates); err != nil {
		return false, fmt.Errorf("confirm .env: %w", err)
	}

	if payload.SmallBid != nil {
		last.SmallBid = *payload.SmallBid
		last.HasSmallBid = true
	}
	if payload.LargeBid != nil {
		last.LargeBid = *payload.LargeBid
		last.HasLargeBid = true
	}
	if payload.MaxConcurrency != nil {
		last.MaxConcurrency = *payload.MaxConcurrency
		last.HasMaxConcurrency = true
	}
	last.Initialized = true

	if err := reloadAndRestart(dryRun); err != nil {
		log.Printf("WARNING: failed to reload/restart bidder: %v", err)
	}

	return true, nil
}

func updateEnvFile(path string, updates map[string]string) error {
	var content string

	originalInfo, statErr := os.Stat(path)
	if statErr == nil {
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read .env: %w", err)
		}
		content = string(data)
	} else if !os.IsNotExist(statErr) {
		return fmt.Errorf("stat .env: %w", statErr)
	}

	changed := make(map[string]bool, len(updates))
	for key, val := range updates {
		re := regexp.MustCompile(fmt.Sprintf(`(?m)^(export\s+)?%s=.*$`, regexp.QuoteMeta(key)))
		replaced := false
		content = re.ReplaceAllStringFunc(content, func(line string) string {
			matches := re.FindStringSubmatch(line)
			exportPrefix := matches[1]
			replaced = true
			return fmt.Sprintf("%s%s=%s", exportPrefix, key, val)
		})
		changed[key] = replaced
	}

	var builder strings.Builder
	builder.Grow(len(content) + 64)
	builder.WriteString(content)
	hasTrailingNewline := strings.HasSuffix(content, "\n")

	for key, val := range updates {
		if changed[key] {
			continue
		}
		if builder.Len() > 0 && !hasTrailingNewline {
			builder.WriteByte('\n')
			hasTrailingNewline = true
		}
		builder.WriteString(fmt.Sprintf("%s=%s\n", key, val))
		hasTrailingNewline = true
	}

	content = builder.String()
	if !strings.HasSuffix(content, "\n") {
		content += "\n"
	}

	dir := filepath.Dir(path)
	base := filepath.Base(path)

	tmpFile, err := os.CreateTemp(dir, base+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp .env: %w", err)
	}
	tmpName := tmpFile.Name()
	defer func() {
		tmpFile.Close()
		os.Remove(tmpName)
	}()

	if statErr == nil {
		if err := os.Chmod(tmpName, originalInfo.Mode().Perm()); err != nil {
			return fmt.Errorf("chmod temp: %w", err)
		}
	}

	if _, err := tmpFile.WriteString(content); err != nil {
		return fmt.Errorf("write temp .env: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("sync temp .env: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close temp .env: %w", err)
	}

	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("rename temp -> .env: %w", err)
	}

	log.Printf("Updated .env at %s", path)
	return nil
}

func confirmEnvValues(path string, expected map[string]string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("confirm read: %w", err)
	}

	found := parseEnvToMap(data)
	for k, expectedVal := range expected {
		actual, ok := found[k]
		if !ok {
			return fmt.Errorf("confirm: key %s not found in .env", k)
		}
		if actual != expectedVal {
			return fmt.Errorf("confirm: key %s value mismatch (got %q, expected %q)", k, actual, expectedVal)
		}
	}
	return nil
}

func parseEnvToMap(data []byte) map[string]string {
	result := make(map[string]string)
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if strings.HasPrefix(trimmed, "export ") {
			trimmed = strings.TrimSpace(trimmed[len("export "):])
		}
		idx := strings.Index(trimmed, "=")
		if idx <= 0 {
			continue
		}
		key := strings.TrimSpace(trimmed[:idx])
		val := trimmed[idx+1:]
		result[key] = val
	}
	return result
}

func reloadAndRestart(dryRun bool) error {
	if dryRun {
		log.Printf("[dry-run] Would run: sudo systemctl daemon-reload")
		log.Printf("[dry-run] Would run: sudo systemctl restart bidder")
		return nil
	}

	commands := [][]string{
		{"sudo", "systemctl", "daemon-reload"},
		{"sudo", "systemctl", "restart", "bidder"},
	}

	for _, args := range commands {
		cmd := exec.Command(args[0], args[1:]...)
		out, err := cmd.CombinedOutput()
		log.Printf("Ran %v, output:\n%s", args, string(out))
		if err != nil {
			return fmt.Errorf("command %v failed: %w", args, err)
		}
	}

	return nil
}

func formatFloat(f float64) string {
	return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.6f", f), "0"), ".")
}

func tailJournalLogs(ctx context.Context, unit string, buffer *LogBuffer) {
	if buffer == nil || unit == "" {
		return
	}
	args := []string{"journalctl", "-u", unit, "-f", "-n", "0", "--no-pager"}
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		log.Printf("journalctl stdout pipe error: %v", err)
		return
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		log.Printf("journalctl stderr pipe error: %v", err)
		return
	}

	if err := cmd.Start(); err != nil {
		log.Printf("journalctl start error: %v", err)
		return
	}

	go streamLogPipe(stdout, buffer)
	go streamLogPipe(stderr, buffer)

	go func() {
		<-ctx.Done()
		if cmd.Process != nil {
			cmd.Process.Kill()
		}
	}()

	go func() {
		if err := cmd.Wait(); err != nil && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
			log.Printf("journalctl exited: %v", err)
		}
	}()
}

func streamLogPipe(r io.Reader, buffer *LogBuffer) {
	scanner := bufio.NewScanner(r)
	const maxCapacity = 1024 * 1024
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, maxCapacity)
	for scanner.Scan() {
		line := scanner.Text()
		buffer.Write([]byte(line + "\n"))
	}
	if err := scanner.Err(); err != nil {
		log.Printf("log stream error: %v", err)
	}
}

func writeJSON(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("failed to write HTTP response: %v", err)
	}
}
