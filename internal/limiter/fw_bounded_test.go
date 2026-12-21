package limiter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// fwCapture is deliberately self-contained so a later study can be checked
// without relying on logs, goroutine arrival order, or client wall-clock time.
type fwCapture struct {
	ID        string `json:"id"`
	Phase     string `json:"phase"`
	Key       string `json:"key"`
	AtMS      int64  `json:"at_ms"`
	Allowed   bool   `json:"allowed"`
	Remaining int    `json:"remaining"`
	RetryMS   int64  `json:"retry_after_ms"`
	Error     string `json:"error,omitempty"`
	Want      *bool  `json:"expected_allowed,omitempty"`
}

type fwStudy struct {
	Schema    string      `json:"schema"`
	Policy    Policy      `json:"policy"`
	Backend   string      `json:"backend"`
	Namespace string      `json:"namespace"`
	Outcome   string      `json:"outcome"`
	Finding   string      `json:"finding,omitempty"`
	Captures  []fwCapture `json:"captures"`
}

type fwVerdict string

const (
	fwPass         fwVerdict = "PASS"
	fwInconclusive fwVerdict = "INCONCLUSIVE"
	fwFail         fwVerdict = "FAIL"
)

func fwPolicy() Policy {
	return Policy{Algorithm: FixedWindow, Limit: 20, Window: time.Second, Capacity: 20, Rate: 20}
}

func fwRecord(ctx context.Context, l Limiter, id, phase, key string, want *bool) fwCapture {
	d, err := l.Allow(ctx, key)
	c := fwCapture{ID: id, Phase: phase, Key: key, Allowed: d.Allowed, Remaining: d.Remaining, RetryMS: d.RetryAfter.Milliseconds(), Want: want}
	if !d.At.IsZero() {
		c.AtMS = d.At.UnixMilli()
	}
	if err != nil {
		c.Error = err.Error()
	}
	return c
}

func fwOracle(s fwStudy) (fwVerdict, error) {
	if s.Schema != "fw-bounded-v1" || s.Policy.Algorithm != FixedWindow || s.Policy.Limit != 20 || s.Policy.Window != time.Second {
		return fwFail, errors.New("invalid study schema or policy")
	}
	if len(s.Captures) != 66 {
		return fwInconclusive, fmt.Errorf("capture count=%d want 66", len(s.Captures))
	}
	phaseCounts := map[string]int{}
	ids := make(map[string]bool, len(s.Captures))
	for _, c := range s.Captures {
		if c.ID == "" || ids[c.ID] {
			return fwInconclusive, fmt.Errorf("missing or duplicate request ID %q", c.ID)
		}
		ids[c.ID] = true
		if c.Error != "" || c.AtMS <= 0 {
			return fwInconclusive, fmt.Errorf("%s: missing authoritative decision or error: %s", c.ID, c.Error)
		}
		phaseCounts[c.Phase]++
	}
	if phaseCounts["sequence-fill"] != 20 || phaseCounts["sequence-reject"] != 1 || phaseCounts["before-boundary"] != 1 || phaseCounts["reset"] != 1 || phaseCounts["concurrent-preconsume"] != 19 || phaseCounts["concurrent"] != 24 {
		return fwInconclusive, errors.New("missing or extra phase captures")
	}
	get := func(id string) (fwCapture, bool) {
		for _, c := range s.Captures {
			if c.ID == id {
				return c, true
			}
		}
		return fwCapture{}, false
	}
	for i := 0; i < 21; i++ {
		c, ok := get(fmt.Sprintf("%s-seq-%02d", s.Backend, i))
		if !ok {
			return fwInconclusive, errors.New("missing sequence ID")
		}
		phase := "sequence-fill"
		if i == 20 {
			phase = "sequence-reject"
		}
		if c.Phase != phase || c.Key != "sequence" {
			return fwInconclusive, fmt.Errorf("%s phase/key mismatch", c.ID)
		}
	}
	for _, x := range []struct{ id, phase, key string }{{s.Backend + "-before-boundary", "before-boundary", "sequence"}, {s.Backend + "-reset", "reset", "sequence"}} {
		c, ok := get(x.id)
		if !ok || c.Phase != x.phase || c.Key != x.key {
			return fwInconclusive, fmt.Errorf("missing or malformed %s", x.id)
		}
	}
	for i := 0; i < 19; i++ {
		c, ok := get(fmt.Sprintf("%s-con-pre-%02d", s.Backend, i))
		if !ok || c.Phase != "concurrent-preconsume" || c.Key != "concurrent" {
			return fwInconclusive, errors.New("missing or malformed preconsume")
		}
	}
	for i := 0; i < 24; i++ {
		c, ok := get(fmt.Sprintf("%s-con-%02d-c%d", s.Backend, i, i%2))
		if !ok || c.Phase != "concurrent" || c.Key != "concurrent" {
			return fwInconclusive, errors.New("missing or malformed concurrent request")
		}
	}
	seq := make([]fwCapture, 0, 21)
	for i := 0; i < 21; i++ {
		id := fmt.Sprintf("%s-seq-%02d", s.Backend, i)
		c, ok := get(id)
		if !ok {
			return fwInconclusive, fmt.Errorf("missing %s", id)
		}
		seq = append(seq, c)
	}
	for i := 1; i < len(seq); i++ {
		if seq[i].AtMS < seq[i-1].AtMS {
			return fwInconclusive, errors.New("nonmonotonic sequential authoritative time")
		}
		if seq[i].AtMS/1000 != seq[0].AtMS/1000 {
			return fwInconclusive, errors.New("sequential exhaustion crossed window")
		}
	}
	pre, ok := get(s.Backend + "-before-boundary")
	if !ok {
		return fwInconclusive, errors.New("missing boundary probe")
	}
	reset, ok := get(s.Backend + "-reset")
	if !ok {
		return fwInconclusive, errors.New("missing reset probe")
	}
	if pre.Key != "sequence" || pre.AtMS/1000 != seq[0].AtMS/1000 || reset.Key != "sequence" || reset.AtMS/1000 != pre.AtMS/1000+1 {
		return fwInconclusive, errors.New("boundary probes did not cover adjacent exhausted/reset windows")
	}
	if pre.AtMS < seq[20].AtMS {
		return fwInconclusive, errors.New("before-boundary probe precedes sequential exhaustion")
	}
	boundary := (pre.AtMS/1000 + 1) * 1000
	if boundary-pre.AtMS > 20 || reset.AtMS-boundary > 20 {
		return fwInconclusive, errors.New("boundary probes outside 20ms tolerance")
	}
	for _, c := range s.Captures {
		if c.Remaining < 0 || c.Remaining > 20 || c.RetryMS < 0 {
			return fwFail, fmt.Errorf("%s: decision fields out of range", c.ID)
		}
	}
	preconsume := make([]fwCapture, 0, 19)
	for i := 0; i < 19; i++ {
		c, ok := get(fmt.Sprintf("%s-con-pre-%02d", s.Backend, i))
		if !ok {
			return fwInconclusive, errors.New("missing concurrent preconsume")
		}
		preconsume = append(preconsume, c)
	}
	var concurrent []fwCapture
	for i := 0; i < 24; i++ {
		c, ok := get(fmt.Sprintf("%s-con-%02d-c%d", s.Backend, i, i%2))
		if !ok {
			return fwInconclusive, fmt.Errorf("missing concurrent request %d", i)
		}
		concurrent = append(concurrent, c)
	}
	if err := checkFWConcurrent(preconsume, concurrent); err != nil {
		return fwInconclusive, err
	}
	end := (seq[20].AtMS/1000 + 1) * 1000
	if seq[20].RetryMS != end-seq[20].AtMS {
		return fwFail, errors.New("sequential rejection retry drift")
	}
	for i, c := range seq {
		want := i < 20
		if c.Allowed != want {
			return fwFail, fmt.Errorf("%s: allowed drift", c.ID)
		}
		if c.Remaining != 20-min(i+1, 20) {
			return fwFail, fmt.Errorf("%s: remaining drift", c.ID)
		}
		if c.Allowed && c.RetryMS != 0 {
			return fwFail, fmt.Errorf("%s: allowed request has retry", c.ID)
		}
	}
	if pre.Allowed || pre.Remaining != 0 || pre.RetryMS != (pre.AtMS/1000+1)*1000-pre.AtMS {
		return fwFail, errors.New("before-boundary rejection drift")
	}
	if !reset.Allowed || reset.Remaining != 19 || reset.RetryMS != 0 {
		return fwFail, errors.New("window reset decision drift")
	}
	for i, c := range preconsume {
		if !c.Allowed || c.Remaining != 19-i || c.RetryMS != 0 {
			return fwFail, fmt.Errorf("%s: preconsume drift", c.ID)
		}
	}
	allowedConcurrent := 0
	for _, c := range concurrent {
		if c.Allowed {
			allowedConcurrent++
		}
	}
	if allowedConcurrent != 1 {
		return fwFail, fmt.Errorf("concurrent approvals=%d want 1", allowedConcurrent)
	}
	for _, c := range concurrent {
		if c.Remaining != 0 {
			return fwFail, fmt.Errorf("%s: concurrent remaining drift", c.ID)
		}
		wantRetry := (c.AtMS/1000+1)*1000 - c.AtMS
		if !c.Allowed && c.RetryMS != wantRetry {
			return fwFail, fmt.Errorf("%s: concurrent retry drift", c.ID)
		}
		if c.Allowed && c.RetryMS != 0 {
			return fwFail, fmt.Errorf("%s: allowed retry drift", c.ID)
		}
	}
	return fwPass, nil
}

func fwRun(t *testing.T, backend, namespace string, clients []Limiter, serverNow func() (int64, error), move func(int64)) fwStudy {
	t.Helper()
	s := fwStudy{Schema: "fw-bounded-v1", Policy: fwPolicy(), Backend: backend, Namespace: namespace}
	l := clients[0]
	key := "sequence"
	for i := 0; i < 21; i++ {
		want := i < 20
		phase := "sequence-fill"
		if i == 20 {
			phase = "sequence-reject"
		}
		c := fwRecord(context.Background(), l, fmt.Sprintf("%s-seq-%02d", backend, i), phase, key, &want)
		s.Captures = append(s.Captures, c)
	}
	// Probe both sides of the next boundary using authoritative returned time.
	last := s.Captures[len(s.Captures)-1]
	boundary := (last.AtMS/1000 + 1) * 1000
	if backend == "local" {
		move(boundary - 1)
	} else {
		if err := fwWaitRedis(serverNow, boundary-5); err != nil {
			s.Finding = err.Error()
			return s
		}
	}
	pre := fwRecord(context.Background(), l, backend+"-before-boundary", "before-boundary", key, nil)
	s.Captures = append(s.Captures, pre)
	if backend == "redis" {
		if err := fwWaitRedis(serverNow, boundary+2); err != nil {
			s.Finding = err.Error()
			return s
		}
	} else {
		move(boundary)
	}
	want := true
	reset := fwRecord(context.Background(), l, backend+"-reset", "reset", key, &want)
	s.Captures = append(s.Captures, reset)
	// Refill one dedicated key to 19, then release 24 calls on two clients.
	ckey := "concurrent"
	if backend == "redis" {
		now, err := serverNow()
		if err != nil {
			s.Finding = err.Error()
			return s
		}
		start := (now/1000+1)*1000 + 50
		if err := fwWaitRedis(serverNow, start); err != nil {
			s.Finding = err.Error()
			return s
		}
	}
	for i := 0; i < 19; i++ {
		c := fwRecord(context.Background(), l, fmt.Sprintf("%s-con-pre-%02d", backend, i), "concurrent-preconsume", ckey, nil)
		s.Captures = append(s.Captures, c)
	}
	start := make(chan struct{})
	out := make(chan fwCapture, 24)
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		i := i
		client := i % 2
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			out <- fwRecord(context.Background(), clients[client], fmt.Sprintf("%s-con-%02d-c%d", backend, i, client), "concurrent", ckey, nil)
		}()
	}
	close(start)
	wg.Wait()
	close(out)
	for c := range out {
		s.Captures = append(s.Captures, c)
	}
	return s
}

func fwWaitRedis(now func() (int64, error), target int64) error {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ms, err := now()
		if err != nil {
			return fmt.Errorf("Redis TIME failed: %w", err)
		}
		if ms >= target {
			return nil
		}
		time.Sleep(time.Millisecond)
	}
	return errors.New("Redis TIME wait exceeded 3s")
}

func fwWriteCapture(t *testing.T, s fwStudy) {
	t.Helper()
	path := os.Getenv("FW_CAPTURE_PATH")
	if path == "" {
		t.Log("FW_CAPTURE_PATH unset; capture retained in test memory only")
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write(b); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFWBoundedOracleRejectsInvalidCaptures(t *testing.T) {
	ms := (time.Now().UnixMilli()/1000)*1000 + 100
	l, _ := NewLocal(fwPolicy())
	l.now = func() time.Time { return time.UnixMilli(ms) }
	base := fwRun(t, "local", "unit", []Limiter{l, l}, func() (int64, error) { return ms, nil }, func(v int64) { ms = v })
	if verdict, err := fwOracle(base); verdict != fwPass || err != nil {
		t.Fatalf("fixture: %s %v", verdict, err)
	}
	mutations := map[string]struct {
		want   fwVerdict
		change func(*fwStudy)
	}{
		"drop":              {fwInconclusive, func(s *fwStudy) { s.Captures = s.Captures[:len(s.Captures)-1] }},
		"missing timestamp": {fwInconclusive, func(s *fwStudy) { s.Captures[0].AtMS = 0 }},
		"capture error":     {fwInconclusive, func(s *fwStudy) { s.Captures[0].Error = "redis down" }},
		"decision drift":    {fwFail, func(s *fwStudy) { s.Captures[0].Allowed = false }},
		"allowed retry":     {fwFail, func(s *fwStudy) { s.Captures[0].RetryMS = 1 }},
		"duplicate id":      {fwInconclusive, func(s *fwStudy) { s.Captures = append(s.Captures, s.Captures[0]) }},
		"zero approvals": {fwFail, func(s *fwStudy) {
			for i := range s.Captures {
				if s.Captures[i].Phase == "concurrent" {
					s.Captures[i].Allowed = false
				}
			}
		}},
		"two approvals": {fwFail, func(s *fwStudy) {
			for i := range s.Captures {
				if s.Captures[i].Phase == "concurrent" && !s.Captures[i].Allowed {
					s.Captures[i].Allowed = true
					break
				}
			}
		}},
		"preconsume window miss": {fwInconclusive, func(s *fwStudy) {
			for i := range s.Captures {
				if s.Captures[i].Phase == "concurrent-preconsume" {
					s.Captures[i].AtMS += 1000
					break
				}
			}
		}},
		"phase inversion": {fwInconclusive, func(s *fwStudy) {
			for i := range s.Captures {
				if s.Captures[i].Phase == "concurrent-preconsume" {
					s.Captures[i].AtMS += 1
				}
			}
		}},
		"window miss": {fwInconclusive, func(s *fwStudy) {
			// A subset of the concurrent batch lands in the adjacent window.
			for i := range s.Captures {
				if s.Captures[i].Phase == "concurrent" {
					s.Captures[i].AtMS += 1000
					break
				}
			}
		}},
	}
	for name, mutation := range mutations {
		t.Run(name, func(t *testing.T) {
			s := base
			s.Captures = append([]fwCapture(nil), base.Captures...)
			mutation.change(&s)
			if verdict, err := fwOracle(s); err == nil || verdict != mutation.want {
				t.Fatalf("got %s, err=%v; want %s", verdict, err, mutation.want)
			}
		})
	}
}

func TestFWBoundedLocalStudy(t *testing.T) {
	base := (time.Now().UnixMilli()/1000)*1000 + 100
	now := base
	l, err := NewLocal(fwPolicy())
	if err != nil {
		t.Fatal(err)
	}
	l.now = func() time.Time { return time.UnixMilli(now) }
	s := fwRun(t, "local", "local-fresh", []Limiter{l, l}, func() (int64, error) { return now, nil }, func(ms int64) { now = ms })
	verdict, err := fwOracle(s)
	s.Outcome = string(verdict)
	if s.Finding != "" && verdict != fwFail {
		verdict = fwInconclusive
		s.Outcome = string(verdict)
		if err == nil {
			err = errors.New(s.Finding)
		}
	}
	if err != nil {
		s.Finding = err.Error()
	}
	fwWriteCapture(t, s)
	if err != nil {
		t.Fatalf("oracle: %v", err)
	}
}

func checkFWConcurrent(pre, cs []fwCapture) error {
	if len(pre) != 19 {
		return fmt.Errorf("preconsume capture count=%d", len(pre))
	}
	if len(cs) != 24 {
		return fmt.Errorf("concurrent capture count=%d", len(cs))
	}
	windows := map[int64]int{}
	var lastPre int64
	for _, c := range pre {
		windows[c.AtMS/1000]++
		if lastPre > c.AtMS {
			return errors.New("nonmonotonic preconsume authoritative time")
		}
		lastPre = c.AtMS
	}
	for _, c := range cs {
		windows[c.AtMS/1000]++
		if c.AtMS < lastPre {
			return errors.New("concurrent decision precedes preconsume completion")
		}
	}
	if len(windows) != 1 {
		return fmt.Errorf("concurrent calls crossed window: %v", windows)
	}
	return nil
}

func TestFWBoundedRedisStudy(t *testing.T) {
	addr := os.Getenv("FW_STUDY_REDIS_ADDR")
	if addr == "" {
		t.Skip("set FW_STUDY_REDIS_ADDR to explicitly authorize the isolated real-Redis study")
	}
	newClient := func() *redis.Client {
		return redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1, DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second})
	}
	c := newClient()
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		study := fwStudy{Schema: "fw-bounded-v1", Policy: fwPolicy(), Backend: "redis", Outcome: string(fwInconclusive), Finding: "Redis unavailable: " + err.Error()}
		fwWriteCapture(t, study)
		t.Fatalf("Redis unavailable: %v", err)
	}
	ns := fmt.Sprintf("fw-study-%d", time.Now().UnixNano())
	policy := fwPolicy()
	clients := make([]Limiter, 2)
	for i := range clients {
		connection := c
		if i == 1 {
			connection = newClient()
			defer connection.Close()
		}
		var err error
		clients[i], err = NewRedis(connection, policy, ns)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Two separate go-redis clients target the same Redis server.
	// Begin sequential exhaustion early in a fresh authoritative window.
	redisNow := func() (int64, error) {
		tm, err := c.Time(ctx).Result()
		if err != nil {
			return 0, err
		}
		return tm.UnixMilli(), nil
	}
	now, err := redisNow()
	if err != nil {
		study := fwStudy{Schema: "fw-bounded-v1", Policy: policy, Backend: "redis", Namespace: ns, Outcome: string(fwInconclusive), Finding: err.Error()}
		fwWriteCapture(t, study)
		t.Fatalf("Redis TIME: %v", err)
	}
	start := (now/1000+1)*1000 + 50
	if err := fwWaitRedis(redisNow, start); err != nil {
		study := fwStudy{Schema: "fw-bounded-v1", Policy: policy, Backend: "redis", Namespace: ns, Outcome: string(fwInconclusive), Finding: err.Error()}
		fwWriteCapture(t, study)
		t.Fatalf("%v", err)
	}
	s := fwRun(t, "redis", ns, clients, redisNow, func(int64) {})
	verdict, err := fwOracle(s)
	s.Outcome = string(verdict)
	if s.Finding != "" && verdict != fwFail {
		verdict = fwInconclusive
		s.Outcome = string(verdict)
		if err == nil {
			err = errors.New(s.Finding)
		}
	}
	if err != nil {
		s.Finding = err.Error()
	}
	fwWriteCapture(t, s)
	if err != nil {
		t.Fatalf("oracle: %v", err)
	}
}
