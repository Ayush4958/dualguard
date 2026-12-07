package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
)

const maxCapturedLogBytes = 256 * 1024

// BuildBinary compiles pkgPath inside moduleDir to outputPath, appending .exe on Windows.
func BuildBinary(ctx context.Context, moduleDir, pkgPath, outputPath string) (string, error) {
	if strings.TrimSpace(moduleDir) == "" || strings.TrimSpace(pkgPath) == "" || strings.TrimSpace(outputPath) == "" {
		return "", fmt.Errorf("harness: moduleDir, pkgPath, and outputPath are required")
	}
	if runtime.GOOS == "windows" && !strings.HasSuffix(strings.ToLower(outputPath), ".exe") {
		outputPath += ".exe"
	}
	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		return "", fmt.Errorf("harness: create output directory: %w", err)
	}

	cmd := exec.CommandContext(ctx, "go", "build", "-o", outputPath, pkgPath)
	cmd.Dir = moduleDir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("harness: build %s: %w\n%s", pkgPath, err, string(out))
	}
	return outputPath, nil
}

// ProcessSpec describes an OS subprocess controlled during chaos tests.
type ProcessSpec struct {
	Name       string
	BinaryPath string
	Args       []string
	Env        []string
	WorkDir    string
}

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf.Len() > maxCapturedLogBytes {
		trimmed := b.buf.Bytes()[b.buf.Len()-maxCapturedLogBytes/2:]
		b.buf.Reset()
		b.buf.Write(trimmed)
	}
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// ManagedProcess wraps a compiled OS binary for deterministic start, SIGKILL,
// graceful shutdown, restart, and log inspection.
type ManagedProcess struct {
	spec ProcessSpec
	logs lockedLogBuffer

	mu      sync.Mutex
	cmd     *exec.Cmd
	running bool
	doneCh  chan struct{}
	exitErr error
}

// Start launches the configured binary. Returns an error if already running.
func (p *ManagedProcess) Start() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.running {
		return fmt.Errorf("harness: process %q is already running", p.spec.Name)
	}
	if strings.TrimSpace(p.spec.BinaryPath) == "" {
		return fmt.Errorf("harness: binary path for %q is empty", p.spec.Name)
	}

	cmd := exec.Command(p.spec.BinaryPath, p.spec.Args...)
	if p.spec.WorkDir != "" {
		cmd.Dir = p.spec.WorkDir
	}
	if len(p.spec.Env) > 0 {
		cmd.Env = append(os.Environ(), p.spec.Env...)
	}
	cmd.Stdout = &p.logs
	cmd.Stderr = &p.logs

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("harness: start process %q: %w", p.spec.Name, err)
	}

	doneCh := make(chan struct{})
	p.cmd = cmd
	p.running = true
	p.doneCh = doneCh
	p.exitErr = nil

	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		p.exitErr = err
		p.running = false
		p.mu.Unlock()
		close(doneCh)
	}()

	return nil
}

// Kill immediately terminates the process (SIGKILL on POSIX, TerminateProcess on Windows).
func (p *ManagedProcess) Kill() error {
	p.mu.Lock()
	if !p.running || p.cmd == nil || p.cmd.Process == nil {
		doneCh := p.doneCh
		p.mu.Unlock()
		if doneCh != nil {
			<-doneCh
		}
		return nil
	}
	proc := p.cmd.Process
	doneCh := p.doneCh
	p.mu.Unlock()

	if err := proc.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("harness: kill process %q: %w", p.spec.Name, err)
	}

	select {
	case <-doneCh:
		return nil
	case <-time.After(5 * time.Second):
		return fmt.Errorf("harness: timed out waiting for %q to exit after kill", p.spec.Name)
	}
}

// Stop attempts graceful shutdown on POSIX before falling back to abrupt Kill.
func (p *ManagedProcess) Stop(graceTimeout time.Duration) error {
	p.mu.Lock()
	if !p.running || p.cmd == nil || p.cmd.Process == nil {
		doneCh := p.doneCh
		p.mu.Unlock()
		if doneCh != nil {
			<-doneCh
		}
		return nil
	}
	proc := p.cmd.Process
	doneCh := p.doneCh
	p.mu.Unlock()

	if runtime.GOOS == "windows" {
		return p.Kill()
	}

	_ = proc.Signal(syscall.SIGTERM)
	if graceTimeout <= 0 {
		graceTimeout = 3 * time.Second
	}
	select {
	case <-doneCh:
		return nil
	case <-time.After(graceTimeout):
		return p.Kill()
	}
}

// Restart stops any active instance and starts a fresh process with the same spec.
func (p *ManagedProcess) Restart() error {
	_ = p.Stop(3 * time.Second)
	return p.Start()
}

// IsRunning reports whether the child process has not yet exited.
func (p *ManagedProcess) IsRunning() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.running
}

// PID returns the OS process ID of the active process, or 0 if not running.
func (p *ManagedProcess) PID() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.running || p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

// ExitError returns the Wait() error after the process exits.
func (p *ManagedProcess) ExitError() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exitErr
}

// WaitExit blocks until the active process exits or ctx cancels.
func (p *ManagedProcess) WaitExit(ctx context.Context) error {
	p.mu.Lock()
	doneCh := p.doneCh
	p.mu.Unlock()
	if doneCh == nil {
		return nil
	}
	select {
	case <-doneCh:
		return p.ExitError()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitHealthy polls healthURL until HTTP 200 OK or exit/timeout.
func (p *ManagedProcess) WaitHealthy(ctx context.Context, healthURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: time.Second}

	for {
		if !p.IsRunning() {
			return fmt.Errorf("harness: process %q exited before becoming healthy (%v):\n%s", p.spec.Name, p.ExitError(), p.Logs())
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, healthURL, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("harness: timed out waiting for %q at %s:\n%s", p.spec.Name, healthURL, p.Logs())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Logs returns captured stdout/stderr output from all invocations of this process.
func (p *ManagedProcess) Logs() string {
	return p.logs.String()
}

// ProcessController tracks spawned subprocesses and tears them down cleanly.
type ProcessController struct {
	mu    sync.Mutex
	procs []*ManagedProcess
}

// NewProcessController creates a ProcessController.
func NewProcessController() *ProcessController {
	return &ProcessController{}
}

// NewManaged creates and registers a ManagedProcess without starting it yet.
func (pc *ProcessController) NewManaged(spec ProcessSpec) *ManagedProcess {
	p := &ManagedProcess{spec: spec}
	pc.mu.Lock()
	pc.procs = append(pc.procs, p)
	pc.mu.Unlock()
	return p
}

// StartProcess registers and starts a ManagedProcess.
func (pc *ProcessController) StartProcess(spec ProcessSpec) (*ManagedProcess, error) {
	p := pc.NewManaged(spec)
	if err := p.Start(); err != nil {
		return nil, err
	}
	return p, nil
}

// KillAll abruptly kills all tracked processes and waits for exit.
func (pc *ProcessController) KillAll() {
	pc.mu.Lock()
	procs := append([]*ManagedProcess(nil), pc.procs...)
	pc.mu.Unlock()

	for _, p := range procs {
		_ = p.Kill()
	}
}

// StopAll gracefully stops (then kills) all tracked processes cleanly.
func (pc *ProcessController) StopAll(graceTimeout time.Duration) {
	pc.mu.Lock()
	procs := append([]*ManagedProcess(nil), pc.procs...)
	pc.mu.Unlock()

	for _, p := range procs {
		_ = p.Stop(graceTimeout)
	}
}
