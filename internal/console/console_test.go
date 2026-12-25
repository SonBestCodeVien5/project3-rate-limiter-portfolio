package console

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func request(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Host = "127.0.0.1:8090"
	if method == "POST" {
		r.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestResearchRunnerLoadgenSharesConsoleProcessGroup(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "scripts", "research-pilot.sh"))
	if err != nil {
		t.Fatal(err)
	}
	var launch string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "timeout ") && strings.Contains(line, `"$LAB_OUTPUT/loadgen" "${args[@]}"`) {
			launch = line
			break
		}
	}
	if !strings.HasPrefix(launch, "timeout --foreground ") {
		t.Fatalf("research-pilot loadgen must remain in the Console process group, got %q", launch)
	}

	root := t.TempDir()
	caseDir := filepath.Join(root, "case")
	if err := os.Mkdir(caseDir, 0700); err != nil {
		t.Fatal(err)
	}
	loadgen := filepath.Join(root, "loadgen")
	pidFile := filepath.Join(root, "loadgen.pid")
	if err := os.WriteFile(loadgen, []byte("#!/bin/bash\necho $BASHPID > \"$LOADGEN_PID_FILE\"\nexec sleep 30\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAB_OUTPUT", root)
	t.Setenv("LOADGEN_PID_FILE", pidFile)
	cmd := exec.Command("bash", "-c", "DURATION=30; case_dir=\"$LAB_OUTPUT/case\"; args=(); "+launch)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var loadgenPID int
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pidData, err := os.ReadFile(pidFile); err == nil {
			loadgenPID, _ = strconv.Atoi(strings.TrimSpace(string(pidData)))
			if loadgenPID > 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if loadgenPID == 0 {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
		t.Fatal("loadgen fixture did not start")
	}
	loadgenPGID, err := syscall.Getpgid(loadgenPID)
	if err != nil {
		_ = syscall.Kill(loadgenPID, syscall.SIGKILL)
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
		t.Fatal(err)
	}
	if loadgenPGID != cmd.Process.Pid {
		_ = syscall.Kill(-loadgenPGID, syscall.SIGKILL)
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
		t.Fatalf("loadgen PGID=%d, want Console runner PGID=%d", loadgenPGID, cmd.Process.Pid)
	}
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		t.Fatal("runner group did not exit promptly after SIGTERM")
	}
	deadline = time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(loadgenPID, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("loadgen child %d survived Console process-group SIGTERM", loadgenPID)
}

func TestRunLifecycleAndArtifacts(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "scripts"), 0700); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(root, "scripts", "research-pilot.sh")
	if err := os.WriteFile(script, []byte("#!/bin/bash\nwhile (($#)); do if [[ $1 == --output ]]; then mkdir -p \"$2\"; fi; shift; done\nsleep 30\n"), 0700); err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	c, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	h := c.Handler()
	bad := request(t, h, "POST", "/api/runs", `{"case":"mixed-redis","repetitions":1,"mixed_rps":20}`)
	if bad.Code != 400 {
		t.Fatalf("invalid config: %d %s", bad.Code, bad.Body.String())
	}
	w := request(t, h, "POST", "/api/runs", `{"case":"mixed-redis","repetitions":1,"mixed_rps":120}`)
	if w.Code != 201 {
		t.Fatalf("start: %d %s", w.Code, w.Body.String())
	}
	var run Run
	if err := json.NewDecoder(bytes.NewReader(w.Body.Bytes())).Decode(&run); err != nil {
		t.Fatal(err)
	}
	if got := request(t, h, "POST", "/api/runs", `{"case":"mixed-none","repetitions":1,"mixed_rps":120}`); got.Code != 409 {
		t.Fatalf("concurrent run: %d", got.Code)
	}
	if got := request(t, h, "GET", "/api/runs/"+run.ID+"/artifacts/../request.json", ""); got.Code == 200 {
		t.Fatalf("path escape: %d", got.Code)
	}
	if got := request(t, h, "GET", "/api/runs/"+run.ID+"/artifacts/request.json", ""); got.Code != 200 {
		t.Fatalf("artifact: %d", got.Code)
	}
	for _, name := range []string{"images.json", "image-inspect.json", "base-image-digests.txt", "topology/nginx.conf", "monitoring.json"} {
		path := filepath.Join(c.runDir(run.ID), "result", "mixed-redis-repeat-1", name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("evidence"), 0600); err != nil {
			t.Fatal(err)
		}
		if got := request(t, h, "GET", "/api/runs/"+run.ID+"/artifacts/mixed-redis-repeat-1/"+name, ""); got.Code != 200 || got.Body.String() != "evidence" {
			t.Fatalf("comparison artifact %s: %d", name, got.Code)
		}
	}
	if got := request(t, h, "POST", "/api/runs/"+run.ID+"/cancel", `{}`); got.Code != 202 {
		t.Fatalf("cancel: %d %s", got.Code, got.Body.String())
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		state := c.runs[run.ID].State
		c.mu.Unlock()
		if state == "canceled" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.mu.Lock()
	state := c.runs[run.ID].State
	c.mu.Unlock()
	if state != "canceled" {
		t.Fatalf("state=%s", state)
	}
	loaded, err := New(root)
	if err != nil || loaded.runs[run.ID].State != "canceled" {
		t.Fatalf("persisted state: %v %+v", err, loaded)
	}
}

func TestMonitoringOptInIsPassedToExistingRunner(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "scripts"), 0700); err != nil {
		t.Fatal(err)
	}
	capture := filepath.Join(root, "args.txt")
	script := filepath.Join(root, "scripts", "research-pilot.sh")
	if err := os.WriteFile(script, []byte("#!/bin/bash\nprintf '%s\\n' \"$@\" >\"$CAPTURE\"\nmkdir -p \"$2\"\nsleep 30\n"), 0700); err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	t.Setenv("CAPTURE", capture)
	c, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	w := request(t, c.Handler(), "POST", "/api/runs", `{"case":"mixed-redis","repetitions":1,"mixed_rps":120,"monitoring":true}`)
	if w.Code != 201 {
		t.Fatalf("start: %d %s", w.Code, w.Body.String())
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(capture); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	args, err := os.ReadFile(capture)
	if err != nil || !strings.Contains(string(args), "--monitoring") {
		t.Fatalf("runner args %q, error %v", args, err)
	}
	var run Run
	if err := json.NewDecoder(bytes.NewReader(w.Body.Bytes())).Decode(&run); err != nil {
		t.Fatal(err)
	}
	if got := request(t, c.Handler(), "POST", "/api/runs/"+run.ID+"/cancel", `{}`); got.Code != 202 {
		t.Fatalf("cancel: %d %s", got.Code, got.Body.String())
	}
}

func TestPostRequiresJSON(t *testing.T) {
	c, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/api/runs", strings.NewReader(`{"case":"mixed-redis","repetitions":1,"mixed_rps":120}`))
	r.Host = "127.0.0.1:8090"
	r.Header.Set("Content-Type", "text/plain")
	w := httptest.NewRecorder()
	c.Handler().ServeHTTP(w, r)
	if w.Code != 415 {
		t.Fatalf("status=%d", w.Code)
	}
	r = httptest.NewRequest("POST", "/api/runs", strings.NewReader(`{"case":"mixed-redis","repetitions":1,"mixed_rps":120}`))
	r.Host = "127.0.0.1:8090"
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "http://attacker.example")
	w = httptest.NewRecorder()
	c.Handler().ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatalf("cross-origin status=%d", w.Code)
	}
}

func TestHandlerRestrictsHostBeforeRoutes(t *testing.T) {
	c, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := c.Handler()
	for _, host := range []string{"localhost", "LOCALHOST", "localhost:8090", "127.0.0.1:8090", "[::1]", "[::1]:8090"} {
		r := httptest.NewRequest("GET", "/api/presets", nil)
		r.Host = host
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Errorf("trusted host %q status=%d", host, w.Code)
		}
	}

	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "scripts"), 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(root, "started")
	if err := os.WriteFile(filepath.Join(root, "scripts", "research-pilot.sh"), []byte("#!/bin/sh\ntouch \"$MARKER\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MARKER", marker)
	controller, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"attacker.example", "attacker.example:8090", "user@localhost", "localhost:", "localhost:0", "localhost:+80", "localhost:99999", "localhost:65536", "[::1]evil", "::1", "[localhost]", "[localhost]:8090", "[127.0.0.1]", "[127.0.0.1]:8090", "localhost/path", "localhost,attacker.example", ""} {
		r := httptest.NewRequest("POST", "/api/runs", strings.NewReader(`{"case":"mixed-redis","repetitions":1,"mixed_rps":120}`))
		r.Host = host
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Origin", "http://"+host)
		w := httptest.NewRecorder()
		controller.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusForbidden {
			t.Errorf("untrusted host %q status=%d", host, w.Code)
		}
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("runner action occurred for rejected Host: stat err=%v", err)
	}
	if len(controller.runs) != 0 || controller.active != "" {
		t.Fatalf("rejected Host mutated controller: runs=%d active=%q", len(controller.runs), controller.active)
	}
}

func TestCustomConfigValidationAndEnvironment(t *testing.T) {
	c := CustomConfig{Mode: "redis", Algorithm: "token-bucket", Profile: "burst", FailPolicy: "open", Instances: 4, RPS: 60, LegitimateRPS: 10, DurationSeconds: 6, Limit: 20, WindowMS: 1000, Capacity: 15, RefillRate: 12, BackendCapacity: 4, BackendServiceMS: 30, BurstStartSeconds: 2, BurstDurationSeconds: 2, BurstRPS: 100, ConcurrentAtSeconds: 2, ConcurrentCount: 100}
	r := Request{Case: "custom", Repetitions: 1, Custom: &c}
	if err := r.validate(); err != nil {
		t.Fatal(err)
	}
	env := strings.Join(c.env(), "\n")
	for _, want := range []string{"CUSTOM_MODE=redis", "CUSTOM_ALGORITHM=token-bucket", "CUSTOM_INSTANCES=4", "CUSTOM_CAPACITY=15", "CUSTOM_RATE=12", "CUSTOM_BACKEND_CAPACITY=4", "CUSTOM_BURST_RPS=100", "CUSTOM_REDIS_OUTAGE=false"} {
		if !strings.Contains(env, want) {
			t.Fatalf("missing %s in %s", want, env)
		}
	}
	bad := c
	bad.BurstDurationSeconds = 5
	if err := (Request{Case: "custom", Repetitions: 1, Custom: &bad}).validate(); err == nil {
		t.Fatal("accepted burst beyond duration")
	}
	bad = c
	bad.Mode = "local"
	if err := (Request{Case: "custom", Repetitions: 1, Custom: &bad}).validate(); err == nil {
		t.Fatal("accepted fail-open without Redis")
	}
	outage := CustomConfig{Mode: "redis", Algorithm: "fixed-window", Profile: "normal", FailPolicy: "open", Instances: 2, RPS: 20, LegitimateRPS: 20, DurationSeconds: 30, Limit: 20, WindowMS: 1000, Capacity: 20, RefillRate: 20, BackendCapacity: 4, BackendServiceMS: 50, BurstStartSeconds: 1, BurstDurationSeconds: 1, BurstRPS: 2, ConcurrentCount: 1, RedisOutage: true}
	if err := (Request{Case: "custom", Repetitions: 1, Monitoring: true, Custom: &outage}).validate(); err != nil {
		t.Fatalf("valid bounded outage config: %v", err)
	}
	if err := (Request{Case: "custom", Repetitions: 2, Monitoring: true, Custom: &outage}).validate(); err == nil {
		t.Fatal("accepted outage with multiple repetitions")
	}
	outage.DurationSeconds = 12
	if err := (Request{Case: "custom", Repetitions: 1, Custom: &outage}).validate(); err == nil {
		t.Fatal("accepted outage with insufficient duration")
	}
	outage.DurationSeconds, outage.Profile = 30, "mixed"
	if err := (Request{Case: "custom", Repetitions: 1, Custom: &outage}).validate(); err == nil {
		t.Fatal("accepted outage outside normal profile")
	}
	if err := (Request{Case: "mixed-redis", Repetitions: 1, MixedRPS: 120, Custom: &c}).validate(); err == nil {
		t.Fatal("accepted custom settings for baseline preset")
	}
}

func TestRestartMarksUnfinishedRun(t *testing.T) {
	root := t.TempDir()
	c, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	r := &Run{ID: "20261011T120000-aabbccddeeff", State: "running", Request: Request{Case: "mixed-redis", Repetitions: 1, MixedRPS: 120}, Started: time.Now().UTC()}
	if err := os.MkdirAll(c.runDir(r.ID), 0700); err != nil {
		t.Fatal(err)
	}
	if err := c.save(r); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	got := restarted.runs[r.ID]
	if got == nil || got.State != "interrupted" || got.Finished == nil {
		t.Fatalf("restart state: %+v", got)
	}
}

func TestResultsKeepRepetitionsSeparate(t *testing.T) {
	c, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := &Run{ID: "20261011T120000-aabbccddeeff", State: "completed", Request: Request{Case: "mixed-redis", Repetitions: 3}}
	c.runs[r.ID] = r
	for name, body := range map[string]string{
		"mixed-redis-repeat-1/load/summary.json": `{"sent":11}`,
		"mixed-redis-repeat-2/load/summary.json": `{"sent":22}`,
		"mixed-redis-repeat-1/analysis.json":     `{"oracle":{"status":"inconclusive"}}`,
		"mixed-redis-repeat-2/analysis.json":     `{"oracle":{"status":"observed_violations"}}`,
		"mixed-redis-repeat-3/analysis.json":     `broken json`,
	} {
		path := filepath.Join(c.runDir(r.ID), "result", name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	w := request(t, c.Handler(), "GET", "/api/runs/"+r.ID, "")
	var got struct {
		Summaries map[string]struct{ Sent int }
		Analyses  map[string]struct{ Oracle struct{ Status string } }
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || len(got.Summaries) != 2 || got.Summaries["1"].Sent != 11 || got.Summaries["2"].Sent != 22 || len(got.Analyses) != 2 || got.Analyses["1"].Oracle.Status != "inconclusive" || got.Analyses["2"].Oracle.Status != "observed_violations" {
		t.Fatalf("results: %s", w.Body.String())
	}
}
