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
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yourorg/boundless-bastion/cmd/internal/core"
	yamlloader "github.com/yourorg/boundless-bastion/cmd/internal/yaml"
)

type bastionServer struct {
	svc *core.BastionService
}

type logEntry struct {
	Source    string `json:"source"`
	Timestamp string `json:"timestamp,omitempty"`
	Message   string `json:"message"`
}

type logStore struct {
	mu    sync.Mutex
	logs  []logEntry
	limit int
}

func newLogStore(limit int) *logStore {
	return &logStore{limit: limit}
}

func (s *logStore) add(entries []logEntry) {
	if s == nil || len(entries) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logs = append(s.logs, entries...)
	if s.limit > 0 && len(s.logs) > s.limit {
		s.logs = s.logs[len(s.logs)-s.limit:]
	}
}

func (s *logStore) snapshot() []logEntry {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]logEntry, len(s.logs))
	copy(cp, s.logs)
	return cp
}

type daemonConfigEntry struct {
	SmallBid       *float64  `json:"small_bid,omitempty"`
	LargeBid       *float64  `json:"large_bid,omitempty"`
	MaxConcurrency *int      `json:"max_concurrency,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	Source         string    `json:"source,omitempty"`
}

type daemonConfigStore struct {
	mu      sync.Mutex
	history []daemonConfigEntry
	limit   int
}

func newDaemonConfigStore(limit int) *daemonConfigStore {
	return &daemonConfigStore{limit: limit}
}

func (s *daemonConfigStore) add(entry daemonConfigEntry) daemonConfigEntry {
	entry.CreatedAt = time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.history = append([]daemonConfigEntry{entry}, s.history...)
	if s.limit > 0 && len(s.history) > s.limit {
		s.history = s.history[:s.limit]
	}
	return entry
}

func (s *daemonConfigStore) list(limit int) (daemonConfigEntry, []daemonConfigEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 || limit > len(s.history) {
		limit = len(s.history)
	}
	var latest daemonConfigEntry
	if len(s.history) > 0 {
		latest = s.history[0]
	}
	cp := make([]daemonConfigEntry, limit)
	copy(cp, s.history[:limit])
	return latest, cp
}

func main() {
	loadEnvFile(".env")

	var (
		commandRepo core.CommandRepository
		nodeRepo    core.NodeRepository
		execRepo    core.ExecutionRepository
	)

	if dsn := os.Getenv("BASTION_DB_DSN"); dsn != "" {
		cmdRepo, nRepo, eRepo, closeFn, err := core.NewPostgresRepos(dsn)
		if err != nil {
			log.Fatalf("failed to init postgres: %v", err)
		}
		log.Printf("Using PostgreSQL for persistence")
		defer closeFn()
		commandRepo = cmdRepo
		nodeRepo = nRepo
		execRepo = eRepo
	} else {
		commandRepo = core.NewInMemoryCommandRepo()
		nodeRepo = core.NewInMemoryNodeRepo()
		execRepo = core.NewInMemoryExecutionRepo()
	}
	svc := core.NewBastionService(commandRepo, nodeRepo, execRepo)

	daemonURL := envOr("DAEMON_URL", "http://localhost:9081")
	nodeID := envOr("BASTION_NODE_ID", "node-remote")
	nodeName := envOr("BASTION_NODE_NAME", "Remote Daemon (shah@154.57.209.191)")
	nodeAddress := envOr("BASTION_NODE_ADDRESS", daemonURL)
	nodeRepo.Save(core.Node{ID: nodeID, Name: nodeName, Address: nodeAddress})

	if yamlPath := os.Getenv("COMMANDS_FILE"); yamlPath != "" {
		if cmds, err := yamlloader.LoadCommandsFromFile(yamlPath); err != nil {
			log.Printf("failed to load commands from %s: %v", yamlPath, err)
		} else {
			for _, c := range cmds {
				if _, err := svc.CreateCommand(c); err != nil {
					log.Printf("skip command %s: %v", c.Name, err)
				}
			}
		}
	}

	if len(commandRepo.List()) == 0 {
		svc.CreateCommand(core.Command{
			Name:           "Check GPU",
			Description:    "Print GPU info with nvidia-smi",
			Script:         "nvidia-smi || echo 'nvidia-smi not available'",
			TimeoutSeconds: 60,
		})
		svc.CreateCommand(core.Command{
			Name:           "Docker ps",
			Description:    "List running containers",
			Script:         "docker ps",
			TimeoutSeconds: 60,
		})
	}

	srv := &bastionServer{svc: svc}
	logStore := newLogStore(2000)
	configStore := newDaemonConfigStore(50)
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK); w.Write([]byte("ok")) })
	mux.HandleFunc("/api/v1/commands", srv.handleCommands)
	mux.HandleFunc("/api/v1/nodes", srv.handleNodes)
	mux.HandleFunc("/api/v1/execute", srv.handleExecute)
	mux.HandleFunc("/api/v1/executions", srv.handleExecutions)
	mux.HandleFunc("/api/v1/gpu", srv.handleGPU)
	mux.HandleFunc("/api/v1/files", srv.handleFiles)
	mux.HandleFunc("/api/v1/file", srv.handleFileContent)
	mux.HandleFunc("/api/logs", handleLogs(logStore))
	mux.HandleFunc("/api/integrations/daemon", handleIntegration(logStore, configStore))
	mux.HandleFunc("/api/daemon/configs", handleDaemonConfigs(configStore))
	mux.HandleFunc("/api/daemon/commands", handleDaemonCommands(svc))
	mux.HandleFunc("/api/daemon/exec", handleDaemonExec)
	mux.HandleFunc("/api/fs/roots", handleFSRoots)
	mux.HandleFunc("/api/fs/list", handleFSList)
	mux.HandleFunc("/api/fs/file", handleFSFile)

	handler := withCORS(mux)

	port := envOr("BASTION_PORT", "8090")
	log.Printf("Bastion listening on :%s", port)
	if err := http.ListenAndServe(":"+port, handler); err != nil {
		log.Fatalf("server error: %v", err)
	}
}

func (s *bastionServer) handleCommands(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		if id := r.URL.Query().Get("id"); id != "" {
			if cmd, ok := s.svc.GetCommand(id); ok {
				writeJSON(w, http.StatusOK, cmd)
				return
			}
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		writeJSON(w, http.StatusOK, s.svc.ListCommands())
	case http.MethodPost:
		var payload struct {
			Name           string `json:"name"`
			Description    string `json:"description"`
			Script         string `json:"script"`
			TimeoutSeconds int    `json:"timeout_seconds"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "invalid payload", http.StatusBadRequest)
			return
		}
		cmd, err := s.svc.CreateCommand(core.Command{
			Name:           payload.Name,
			Description:    payload.Description,
			Script:         payload.Script,
			TimeoutSeconds: payload.TimeoutSeconds,
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusCreated, cmd)
	case http.MethodPut:
		var payload struct {
			ID             string `json:"id"`
			Name           string `json:"name"`
			Description    string `json:"description"`
			Script         string `json:"script"`
			TimeoutSeconds int    `json:"timeout_seconds"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "invalid payload", http.StatusBadRequest)
			return
		}
		cmd, err := s.svc.UpdateCommand(payload.ID, core.Command{
			Name:           payload.Name,
			Description:    payload.Description,
			Script:         payload.Script,
			TimeoutSeconds: payload.TimeoutSeconds,
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusOK, cmd)
	case http.MethodDelete:
		id := r.URL.Query().Get("id")
		if id == "" {
			http.Error(w, "id is required", http.StatusBadRequest)
			return
		}
		if err := s.svc.DeleteCommand(id); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *bastionServer) handleNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, s.svc.ListNodes())
}

func (s *bastionServer) handleExecute(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var payload struct {
		CommandID string `json:"command_id"`
		NodeID    string `json:"node_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Minute)
	defer cancel()
	execRecord, err := s.svc.ExecuteCommand(ctx, payload.CommandID, payload.NodeID)
	if err != nil {
		log.Printf("execution error: %v", err)
	}
	writeJSON(w, http.StatusOK, execRecord)
}

func (s *bastionServer) handleExecutions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, s.svc.ListExecutions())
}

func (s *bastionServer) handleGPU(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	nodes := s.svc.ListNodes()
	now := time.Now().UTC()
	samples := make([]core.GPUSample, 0, len(nodes))
	for _, n := range nodes {
		sample := core.GPUSample{NodeID: n.ID, Timestamp: now.Unix()}
		fetched, err := fetchGPUSample(n, now.Unix())
		if err != nil {
			log.Printf("gpu fetch error for node %s: %v", n.ID, err)
		} else {
			sample = fetched
		}
		samples = append(samples, sample)
	}
	writeJSON(w, http.StatusOK, samples)
}

func (s *bastionServer) handleFiles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	nodeID := r.URL.Query().Get("node_id")
	path := r.URL.Query().Get("path")
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	list, err := s.svc.ListFiles(ctx, nodeID, path)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *bastionServer) handleFileContent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	nodeID := r.URL.Query().Get("node_id")
	path := r.URL.Query().Get("path")
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	content, err := s.svc.ReadFile(ctx, nodeID, path)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, content)
}

func fetchGPUSample(node core.Node, timestamp int64) (core.GPUSample, error) {
	req := map[string]interface{}{
		"script":          "nvidia-smi --query-gpu=name,utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits",
		"timeout_seconds": 10,
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return core.GPUSample{}, fmt.Errorf("marshal exec request: %w", err)
	}

	url := strings.TrimRight(node.Address, "/") + "/api/v1/exec"
	resp, err := http.Post(url, "application/json", bytes.NewReader(payload))
	if err != nil {
		return core.GPUSample{}, fmt.Errorf("post exec: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return core.GPUSample{}, fmt.Errorf("exec status %d: %s", resp.StatusCode, string(body))
	}

	var execResp struct {
		Stdout string `json:"stdout"`
		Stderr string `json:"stderr"`
	}
	if err := json.Unmarshal(body, &execResp); err != nil {
		return core.GPUSample{}, fmt.Errorf("decode exec response: %w", err)
	}

	util, memMB, parseErr := parseNvidiaSmi(execResp.Stdout)
	if parseErr != nil {
		return core.GPUSample{
			NodeID:      node.ID,
			Timestamp:   timestamp,
			Utilization: 0,
			MemoryMB:    0,
		}, fmt.Errorf("parse nvidia-smi output: %w (stderr: %s)", parseErr, execResp.Stderr)
	}

	return core.GPUSample{
		NodeID:      node.ID,
		Timestamp:   timestamp,
		Utilization: util,
		MemoryMB:    memMB,
	}, nil
}

func parseNvidiaSmi(out string) (float64, int, error) {
	scanner := bufio.NewScanner(strings.NewReader(out))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.Split(line, ",")
		if len(parts) < 4 {
			continue
		}
		utilStr := strings.TrimSpace(parts[1])
		memUsedStr := strings.TrimSpace(parts[2])

		util, err := strconv.ParseFloat(utilStr, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("utilization parse: %w", err)
		}
		memUsed, err := strconv.Atoi(memUsedStr)
		if err != nil {
			return 0, 0, fmt.Errorf("memory parse: %w", err)
		}
		return util, memUsed, nil
	}
	return 0, 0, errors.New("no GPU lines found")
}

// handleLogs exposes a lightweight buffer compatible with the frontend /api/logs consumer.
func handleLogs(store *logStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			writeJSON(w, http.StatusOK, map[string]any{"logs": store.snapshot()})
		case http.MethodPost:
			var payload struct {
				Logs []logEntry `json:"logs"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, "invalid payload", http.StatusBadRequest)
				return
			}
			if len(payload.Logs) == 0 {
				http.Error(w, "payload must include logs", http.StatusBadRequest)
				return
			}
			store.add(payload.Logs)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}
}

// handleIntegration mirrors the backend /api/integrations/daemon endpoint.
func handleIntegration(logs *logStore, configs *daemonConfigStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			latest, history := configs.list(1)
			writeJSON(w, http.StatusOK, map[string]any{
				"latest_config": latest,
				"history":       history,
			})
		case http.MethodPost:
			var payload struct {
				Logs []logEntry `json:"logs"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, "invalid payload", http.StatusBadRequest)
				return
			}
			if len(payload.Logs) == 0 {
				http.Error(w, "payload must include logs", http.StatusBadRequest)
				return
			}
			logs.add(payload.Logs)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}
}

// handleDaemonConfigs provides a minimal in-memory config history for the frontend's Bid Manager.
func handleDaemonConfigs(store *daemonConfigStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			limit := 0
			if raw := r.URL.Query().Get("limit"); raw != "" {
				if n, err := strconv.Atoi(raw); err == nil && n > 0 {
					limit = n
				}
			}
			latest, history := store.list(limit)
			writeJSON(w, http.StatusOK, map[string]any{
				"latest":  latest,
				"history": history,
			})
		case http.MethodPost:
			var payload struct {
				SmallBid       *float64 `json:"small_bid"`
				LargeBid       *float64 `json:"large_bid"`
				MaxConcurrency *int     `json:"max_concurrency"`
				Source         string   `json:"source"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, "invalid payload", http.StatusBadRequest)
				return
			}
			entry := store.add(daemonConfigEntry{
				SmallBid:       payload.SmallBid,
				LargeBid:       payload.LargeBid,
				MaxConcurrency: payload.MaxConcurrency,
				Source:         strings.TrimSpace(payload.Source),
			})
			writeJSON(w, http.StatusOK, map[string]any{"status": "saved", "latest": entry})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}
}

// handleDaemonCommands exposes a simplified command library compatible with the frontend hooks.
func handleDaemonCommands(svc *core.BastionService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			cmds := svc.ListCommands()
			type resp struct {
				ID         string `json:"id"`
				Name       string `json:"name"`
				Label      string `json:"label"`
				Script     string `json:"script"`
				TimeoutSec int    `json:"timeoutSec"`
			}
			out := make([]resp, 0, len(cmds))
			for _, c := range cmds {
				out = append(out, resp{
					ID:         c.ID,
					Name:       c.Name,
					Label:      c.Name,
					Script:     c.Script,
					TimeoutSec: c.TimeoutSeconds,
				})
			}
			writeJSON(w, http.StatusOK, map[string]any{"commands": out})
		case http.MethodPost:
			var payload struct {
				Label      string `json:"label"`
				Name       string `json:"name"`
				Script     string `json:"script"`
				WorkDir    string `json:"workDir"`
				TimeoutSec int    `json:"timeoutSec"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, "invalid payload", http.StatusBadRequest)
				return
			}
			cmdName := strings.TrimSpace(payload.Label)
			if cmdName == "" {
				cmdName = strings.TrimSpace(payload.Name)
			}
			if cmdName == "" {
				http.Error(w, "name is required", http.StatusBadRequest)
				return
			}
			timeout := payload.TimeoutSec
			if timeout <= 0 {
				timeout = 300
			}
			cmd, err := svc.CreateCommand(core.Command{
				Name:           cmdName,
				Description:    "frontend-saved command",
				Script:         payload.Script,
				TimeoutSeconds: timeout,
			})
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"status": "saved", "command": cmd})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}
}

// handleDaemonExec forwards execution requests to the configured daemon endpoint.
func handleDaemonExec(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var payload struct {
		Script     string `json:"script"`
		WorkDir    string `json:"workDir"`
		TimeoutSec int    `json:"timeoutSec"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}

	target := strings.TrimSpace(os.Getenv("DAEMON_URL"))
	if target == "" {
		target = "http://localhost:9081"
	}
	u, err := url.Parse(target)
	if err != nil {
		http.Error(w, "invalid DAEMON_URL", http.StatusInternalServerError)
		return
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/api/v1/exec"

	forward := map[string]any{
		"script":          payload.Script,
		"working_dir":     payload.WorkDir,
		"timeout_seconds": payload.TimeoutSec,
	}

	body, _ := json.Marshal(forward)
	req, err := http.NewRequest(http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, "failed to build request", http.StatusInternalServerError)
		return
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 70 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		http.Error(w, fmt.Sprintf("daemon exec failed: %v", err), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(w, resp.Body); err != nil {
		log.Printf("copy exec response: %v", err)
	}
}

type fsEntry struct {
	Name  string `json:"name"`
	Path  string `json:"path"`
	Type  string `json:"type"` // "file" or "dir"
	Size  *int64 `json:"size,omitempty"`
	Mtime *int64 `json:"mtime,omitempty"`
}

func handleFSRoots(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	roots := detectRoots()
	writeJSON(w, http.StatusOK, map[string]any{"roots": roots})
}

func handleFSList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	target := strings.TrimSpace(r.URL.Query().Get("path"))
	if target == "" {
		target = detectDefaultRoot()
	}
	path := filepath.Clean(target)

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

	resp := make([]fsEntry, 0, len(entries))
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			continue
		}
		full := filepath.Join(path, entry.Name())
		mod := info.ModTime().Unix()
		size := info.Size()
		resp = append(resp, fsEntry{
			Name:  entry.Name(),
			Path:  full,
			Type:  map[bool]string{true: "dir", false: "file"}[entry.IsDir()],
			Size:  &size,
			Mtime: &mod,
		})
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"path":    path,
		"entries": resp,
	})
}

func handleFSFile(w http.ResponseWriter, r *http.Request) {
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

	info, err := os.Stat(path)
	if err != nil {
		http.Error(w, "path not found", http.StatusNotFound)
		return
	}
	if info.IsDir() {
		http.Error(w, "path is a directory", http.StatusBadRequest)
		return
	}

	const maxBytes = 512 * 1024
	f, err := os.Open(path)
	if err != nil {
		http.Error(w, "cannot open file", http.StatusInternalServerError)
		return
	}
	defer f.Close()

	buf := &bytes.Buffer{}
	if _, err := io.CopyN(buf, f, maxBytes+1); err != nil && !errors.Is(err, io.EOF) {
		http.Error(w, "failed to read file", http.StatusInternalServerError)
		return
	}
	if int64(buf.Len()) > maxBytes {
		buf.Truncate(maxBytes)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"path":    path,
		"content": buf.String(),
	})
}

func detectRoots() []string {
	roots := []string{}
	// Windows drives
	for l := 'A'; l <= 'Z'; l++ {
		drive := fmt.Sprintf("%c:\\", l)
		if _, err := os.Stat(drive); err == nil {
			roots = append(roots, drive)
		}
	}
	if len(roots) == 0 {
		roots = append(roots, "/")
	}
	return roots
}

func detectDefaultRoot() string {
	roots := detectRoots()
	if len(roots) == 0 {
		return "/"
	}
	return roots[0]
}

func writeJSON(w http.ResponseWriter, status int, payload interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(payload)
}

func loadEnvFile(path string) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		log.Printf("cannot open %s: %v", path, err)
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	loaded := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		if key == "" {
			continue
		}
		if _, exists := os.LookupEnv(key); exists {
			// Keep explicit environment variables as-is.
			continue
		}
		value := strings.TrimSpace(parts[1])
		value = strings.Trim(value, `"'`)
		if err := os.Setenv(key, value); err == nil {
			loaded++
		}
	}
	if err := scanner.Err(); err != nil {
		log.Printf("error reading %s: %v", path, err)
		return
	}
	if loaded > 0 {
		log.Printf("Loaded %d env vars from %s", loaded, path)
	}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,PUT,DELETE,OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
