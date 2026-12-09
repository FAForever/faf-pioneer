//go:build integration

package it

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// Stack is the signalling stack of compose.yaml: faf-icebreaker (dev profile) and eturnal.
//
// Environment:
//   - PIONEER_IT_API_ROOT: use an icebreaker that is already running instead of starting the stack.
//   - PIONEER_IT_CONTAINER_CLI: "docker" (default) or "podman"; both need a compose provider.
//   - PIONEER_IT_PULL: compose's pull policy, "missing" (default), "never" or "always".
//   - PIONEER_IT_KEEP_STACK=1: leave a stack the tests started running afterwards, so the next run skips the
//     ~30 s start. A stack that was already running before the tests is always left running.
type Stack struct {
	APIRoot string
	started bool
}

const defaultAPIRoot = "http://127.0.0.1:18080"

func StartStack() (*Stack, error) {
	if root := os.Getenv("PIONEER_IT_API_ROOT"); root != "" {
		if err := waitHealthy(root, 10*time.Second); err != nil {
			return nil, fmt.Errorf("PIONEER_IT_API_ROOT=%s is not healthy: %w", root, err)
		}
		return &Stack{APIRoot: root}, nil
	}

	if waitHealthy(defaultAPIRoot, time.Second) == nil {
		// Started by an earlier run (PIONEER_IT_KEEP_STACK) or by hand. Register the TURN server anyway, in case
		// the database was reset since.
		if out, err := compose("run", "--rm", "turn-server-entry"); err != nil {
			return nil, fmt.Errorf("registering the TURN server failed: %w\n%s", err, out)
		}
		return &Stack{APIRoot: defaultAPIRoot}, nil
	}

	pull := os.Getenv("PIONEER_IT_PULL")
	if pull == "" {
		pull = "missing"
	}
	// The one-shot turn-server-entry is left out of --wait: compose counts its exit as a failure.
	if out, err := compose("up", "-d", "--wait", "--pull", pull,
		"mariadb", "rabbitmq", "faf-icebreaker", "eturnal"); err != nil {
		return nil, fmt.Errorf("starting the stack failed: %w\n%s", err, out)
	}
	if out, err := compose("run", "--rm", "turn-server-entry"); err != nil {
		return nil, fmt.Errorf("registering the TURN server failed: %w\n%s", err, out)
	}
	if err := waitHealthy(defaultAPIRoot, 60*time.Second); err != nil {
		return nil, err
	}
	return &Stack{APIRoot: defaultAPIRoot, started: true}, nil
}

func (s *Stack) Stop() {
	if !s.started || os.Getenv("PIONEER_IT_KEEP_STACK") == "1" {
		return
	}
	_, _ = compose("down", "-v")
}

// RestartIcebreaker restarts the icebreaker container only (database and broker keep running).
func (s *Stack) RestartIcebreaker() error {
	if os.Getenv("PIONEER_IT_API_ROOT") != "" {
		return fmt.Errorf("cannot restart an icebreaker given by PIONEER_IT_API_ROOT")
	}
	if out, err := compose("restart", "faf-icebreaker"); err != nil {
		return fmt.Errorf("%w\n%s", err, out)
	}
	return waitHealthy(s.APIRoot, 60*time.Second)
}

func compose(args ...string) (string, error) {
	cli := os.Getenv("PIONEER_IT_CONTAINER_CLI")
	if cli == "" {
		cli = "docker"
	}
	all := append([]string{"compose", "-f", composeFile()}, args...)
	cmd := exec.Command(cli, all...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	return out.String(), err
}

func composeFile() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "compose.yaml")
}

func waitHealthy(apiRoot string, timeout time.Duration) error {
	client := http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		resp, err := client.Get(strings.TrimSuffix(apiRoot, "/") + "/q/health")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			err = fmt.Errorf("health check returned %s", resp.Status)
		}
		lastErr = err
		if time.Now().After(deadline) {
			return lastErr
		}
		time.Sleep(500 * time.Millisecond)
	}
}
