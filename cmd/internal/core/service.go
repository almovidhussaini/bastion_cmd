package core

import (
    "context"
    "crypto/rand"
    "encoding/hex"
    "encoding/json"
    "errors"
    "fmt"
    "net/http"
    "net/url"
    "sort"
    "strings"
    "time"

    "github.com/gorilla/websocket"
)

type BastionService struct {
    commands   CommandRepository
    nodes      NodeRepository
    executions ExecutionRepository
    client     *http.Client
}

func NewBastionService(commands CommandRepository, nodes NodeRepository, executions ExecutionRepository) *BastionService {
    return &BastionService{
        commands:   commands,
        nodes:      nodes,
        executions: executions,
        client: &http.Client{
            Timeout: 60 * time.Second,
        },
    }
}

func (s *BastionService) ListCommands() []Command {
    return s.commands.List()
}

func (s *BastionService) GetCommand(id string) (Command, bool) {
    return s.commands.Get(id)
}

func (s *BastionService) ListNodes() []Node {
    return s.nodes.List()
}

func (s *BastionService) ListExecutions() []Execution {
    list := s.executions.List()
    sort.Slice(list, func(i, j int) bool {
        return list[i].StartedAt.After(list[j].StartedAt)
    })
    return list
}

func (s *BastionService) CreateCommand(input Command) (Command, error) {
    if strings.TrimSpace(input.Name) == "" {
        return Command{}, errors.New("name is required")
    }
    if strings.TrimSpace(input.Script) == "" {
        return Command{}, errors.New("script is required")
    }
    if input.TimeoutSeconds <= 0 {
        input.TimeoutSeconds = 300
    }
    input.ID = randomID("cmd")
    input.CreatedAt = time.Now().UTC()
    return s.commands.Save(input), nil
}

func (s *BastionService) DeleteCommand(id string) error {
    if strings.TrimSpace(id) == "" {
        return errors.New("id is required")
    }
    if _, ok := s.commands.Get(id); !ok {
        return fmt.Errorf("unknown command %s", id)
    }
    s.commands.Delete(id)
    return nil
}

func (s *BastionService) UpdateCommand(id string, input Command) (Command, error) {
    if strings.TrimSpace(id) == "" {
        return Command{}, errors.New("id is required")
    }
    existing, ok := s.commands.Get(id)
    if !ok {
        return Command{}, fmt.Errorf("unknown command %s", id)
    }
    if strings.TrimSpace(input.Name) == "" {
        return Command{}, errors.New("name is required")
    }
    if strings.TrimSpace(input.Script) == "" {
        return Command{}, errors.New("script is required")
    }
    if input.TimeoutSeconds <= 0 {
        input.TimeoutSeconds = existing.TimeoutSeconds
    }
    updated := Command{
        ID:             existing.ID,
        Name:           input.Name,
        Description:    input.Description,
        Script:         input.Script,
        TimeoutSeconds: input.TimeoutSeconds,
        CreatedAt:      existing.CreatedAt,
    }
    return s.commands.Save(updated), nil
}

func (s *BastionService) RegisterNode(node Node) Node {
    if node.ID == "" {
        node.ID = randomID("node")
    }
    return s.nodes.Save(node)
}

func (s *BastionService) ExecuteCommand(ctx context.Context, commandID, nodeID string) (Execution, error) {
    cmd, ok := s.commands.Get(commandID)
    if !ok {
        return Execution{}, fmt.Errorf("unknown command %s", commandID)
    }
    node, ok := s.nodes.Get(nodeID)
    if !ok {
        return Execution{}, fmt.Errorf("unknown node %s", nodeID)
    }

    now := time.Now().UTC()
    execRecord := Execution{
        ID:        randomID("exec"),
        CommandID: cmd.ID,
        NodeID:    node.ID,
        Status:    ExecutionRunning,
        StartedAt: now,
    }
    s.executions.Save(execRecord)

    req := ExecRequest{
        Script:         cmd.Script,
        TimeoutSeconds: cmd.TimeoutSeconds,
    }

    execResp, err := s.executeViaWebsocket(ctx, node.Address, req)
    if err != nil {
        return s.failExecution(execRecord, err.Error()), err
    }

    finished := time.Now().UTC()
    execRecord.Stdout = execResp.Stdout
    execRecord.Stderr = execResp.Stderr
    execRecord.ExitCode = execResp.ExitCode
    execRecord.DurationMs = execResp.DurationMs
    execRecord.CompletedAt = &finished
    if execResp.ExitCode == 0 {
        execRecord.Status = ExecutionSucceeded
    } else {
        execRecord.Status = ExecutionFailed
    }
    s.executions.Save(execRecord)
    return execRecord, nil
}

func (s *BastionService) failExecution(execRecord Execution, message string) Execution {
    now := time.Now().UTC()
    execRecord.CompletedAt = &now
    execRecord.Status = ExecutionFailed
    execRecord.Stderr = message
    execRecord.ExitCode = 1
    s.executions.Save(execRecord)
    return execRecord
}

func (s *BastionService) executeViaWebsocket(ctx context.Context, address string, req ExecRequest) (ExecResponse, error) {
    wsURL, err := buildWSURL(address)
    if err != nil {
        return ExecResponse{}, fmt.Errorf("build ws url: %w", err)
    }

    dialer := websocket.Dialer{
        HandshakeTimeout: s.client.Timeout,
    }
    conn, _, err := dialer.DialContext(ctx, wsURL, nil)
    if err != nil {
        return ExecResponse{}, fmt.Errorf("dial daemon websocket: %w", err)
    }
    defer conn.Close()

    if req.TimeoutSeconds > 0 {
        conn.SetReadDeadline(time.Now().Add(time.Duration(req.TimeoutSeconds+5) * time.Second))
        conn.SetWriteDeadline(time.Now().Add(15 * time.Second))
    }

    if err := conn.WriteJSON(req); err != nil {
        return ExecResponse{}, fmt.Errorf("send exec request: %w", err)
    }

    _, msg, err := conn.ReadMessage()
    if err != nil {
        return ExecResponse{}, fmt.Errorf("read exec response: %w", err)
    }

    var resp ExecResponse
    if err := json.Unmarshal(msg, &resp); err != nil {
        return ExecResponse{}, fmt.Errorf("decode exec response: %w", err)
    }
    return resp, nil
}

func buildWSURL(address string) (string, error) {
    addr := strings.TrimSpace(address)
    if addr == "" {
        return "", errors.New("empty address")
    }
    u, err := url.Parse(addr)
    if err != nil || u.Scheme == "" {
        u, err = url.Parse("http://" + strings.TrimLeft(addr, "/"))
        if err != nil {
            return "", err
        }
    }
    switch u.Scheme {
    case "http":
        u.Scheme = "ws"
    case "https":
        u.Scheme = "wss"
    case "ws", "wss":
    default:
        u.Scheme = "ws"
    }
    u.Path = strings.TrimRight(u.Path, "/") + "/api/v1/exec"
    return u.String(), nil
}

func (s *BastionService) ListFiles(ctx context.Context, nodeID, path string) (FileList, error) {
    node, ok := s.nodes.Get(nodeID)
    if !ok {
        return FileList{}, fmt.Errorf("unknown node %s", nodeID)
    }
    targetPath := strings.TrimSpace(path)
    if targetPath == "" {
        targetPath = "/"
    }

    encoded := url.QueryEscape(targetPath)
    urlStr := fmt.Sprintf("%s/api/v1/files?path=%s", strings.TrimRight(node.Address, "/"), encoded)
    req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
    if err != nil {
        return FileList{}, fmt.Errorf("build request: %w", err)
    }

    resp, err := s.client.Do(req)
    if err != nil {
        return FileList{}, fmt.Errorf("list files: %w", err)
    }
    defer resp.Body.Close()
    if resp.StatusCode != http.StatusOK {
        return FileList{}, fmt.Errorf("list files: status %d", resp.StatusCode)
    }

    var list FileList
    if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
        return FileList{}, fmt.Errorf("decode list: %w", err)
    }
    return list, nil
}

func (s *BastionService) ReadFile(ctx context.Context, nodeID, path string) (FileContent, error) {
    node, ok := s.nodes.Get(nodeID)
    if !ok {
        return FileContent{}, fmt.Errorf("unknown node %s", nodeID)
    }
    targetPath := strings.TrimSpace(path)
    if targetPath == "" {
        return FileContent{}, errors.New("path is required")
    }

    encoded := url.QueryEscape(targetPath)
    urlStr := fmt.Sprintf("%s/api/v1/file?path=%s", strings.TrimRight(node.Address, "/"), encoded)
    req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
    if err != nil {
        return FileContent{}, fmt.Errorf("build request: %w", err)
    }

    resp, err := s.client.Do(req)
    if err != nil {
        return FileContent{}, fmt.Errorf("read file: %w", err)
    }
    defer resp.Body.Close()
    if resp.StatusCode != http.StatusOK {
        return FileContent{}, fmt.Errorf("read file: status %d", resp.StatusCode)
    }

    var content FileContent
    if err := json.NewDecoder(resp.Body).Decode(&content); err != nil {
        return FileContent{}, fmt.Errorf("decode file: %w", err)
    }
    return content, nil
}

func randomID(prefix string) string {
    b := make([]byte, 6)
    if _, err := rand.Read(b); err != nil {
        return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
    }
    return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b))
}
