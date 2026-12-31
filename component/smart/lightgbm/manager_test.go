package lightgbm

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

func resetModelManagerForTest(t *testing.T) {
	t.Helper()
	oldPath := modelPathFunc
	oldDownload := modelDownloadFunc
	oldLoad := modelLoadFunc
	oldUrl := LgbmUrl()
	oldModel := defaultModelManager.model
	oldLoading := defaultModelManager.loading
	oldErr := defaultModelManager.lastErr
	t.Cleanup(func() {
		modelPathFunc = oldPath
		modelDownloadFunc = oldDownload
		modelLoadFunc = oldLoad
		SetLgbmUrl(oldUrl)
		defaultModelManager.mu.Lock()
		defaultModelManager.model = oldModel
		defaultModelManager.loading = oldLoading
		defaultModelManager.lastErr = oldErr
		defaultModelManager.mu.Unlock()
	})
	defaultModelManager.mu.Lock()
	defaultModelManager.model = nil
	defaultModelManager.loading = false
	defaultModelManager.lastErr = nil
	defaultModelManager.mu.Unlock()
}

func waitForCondition(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

func TestEnsureModelAsyncDoesNotBlockAndRecovers(t *testing.T) {
	resetModelManagerForTest(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "Model.bin")
	modelPathFunc = func() string { return path }

	release := make(chan struct{})
	var calls int
	var mu sync.Mutex
	modelDownloadFunc = func(p string) error {
		mu.Lock()
		calls++
		mu.Unlock()
		<-release
		return os.WriteFile(p, []byte("valid"), 0o644)
	}
	modelLoadFunc = func(m *WeightModel, p string) error {
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if string(data) != "valid" {
			return errors.New("invalid model")
		}
		return nil
	}

	start := time.Now()
	EnsureModelAsync()
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("EnsureModelAsync blocked the caller")
	}
	loaded, loading, _ := ModelStatus()
	if loaded || !loading {
		t.Fatalf("expected loading state, loaded=%v loading=%v", loaded, loading)
	}
	close(release)
	waitForCondition(t, 2*time.Second, func() bool { return CurrentModel() != nil })

	// Simulate failure, then recovery through ReloadModel without restarting.
	defaultModelManager.mu.Lock()
	defaultModelManager.model = nil
	defaultModelManager.lastErr = nil
	defaultModelManager.mu.Unlock()
	_ = os.Remove(path)
	mu.Lock()
	calls = 0
	mu.Unlock()
	modelDownloadFunc = func(p string) error { return errors.New("network down") }
	EnsureModelAsync()
	waitForCondition(t, 2*time.Second, func() bool {
		_, loading, lastErr := ModelStatus()
		return !loading && lastErr != nil
	})
	if CurrentModel() != nil {
		t.Fatal("expected no model after failed download")
	}

	modelDownloadFunc = func(p string) error { return os.WriteFile(p, []byte("valid"), 0o644) }
	ReloadModel()
	waitForCondition(t, 2*time.Second, func() bool { return CurrentModel() != nil })
}

func TestDownloadModelAtomicFailureKeepsOldFile(t *testing.T) {
	resetModelManagerForTest(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "Model.bin")
	if err := os.WriteFile(path, []byte("old-model"), 0o644); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("invalid"))
	}))
	defer srv.Close()
	SetLgbmUrl(srv.URL)

	if err := downloadModel(path); err == nil {
		t.Fatal("expected download failure on HTTP 500")
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "old-model" {
		t.Fatalf("old model was modified: %q %v", string(data), err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("temporary files were left behind: %v", entries)
	}
}

func TestDownloadModelRejectsInvalidBodyAndLeavesNoTemp(t *testing.T) {
	resetModelManagerForTest(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "Model.bin")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not a valid lightgbm model"))
	}))
	defer srv.Close()
	SetLgbmUrl(srv.URL)

	if err := downloadModel(path); err == nil {
		t.Fatal("expected invalid model to be rejected")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("invalid model must not replace target file: %v", err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Fatalf("temporary files were left behind: %v", entries)
	}
}

func TestCollectorAsyncWritesAndCloses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.csv")
	collector := newDataCollector(path, 10*1024*1024)
	for i := 0; i < 200; i++ {
		meta := &C.Metadata{Host: "example.com", DstPort: 443, DstGeoIP: []string{"US"}}
		meta.SetDstIPASN("64512 Example")
		input := &smart.ModelInput{Success: 10, Failure: 1, GroupName: "G", NodeName: "node"}
		collector.AddSample(input, meta, 0.8, "Traditional")
	}
	if err := collector.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	content := string(data)
	if !strings.Contains(content, "group_name,node_name") {
		t.Fatal("collector header missing")
	}
	if !strings.Contains(content, "64512 Example") {
		t.Fatal("sample row missing ASN snapshot")
	}
	if strings.Count(content, "\n") < 10 {
		t.Fatalf("expected async writer to persist samples, got %d lines", strings.Count(content, "\n"))
	}

	// Closed collector must not accept samples or panic.
	collector.AddSample(&smart.ModelInput{Success: 10}, &C.Metadata{Host: "x"}, 0.5, "Traditional")
}

func TestCollectorQueueFullCountsDropped(t *testing.T) {
	collector := &DataCollector{
		dataPath:   filepath.Join(t.TempDir(), "data.csv"),
		queue:      make(chan []string, 1),
		done:       make(chan struct{}),
		writerDone: make(chan struct{}),
	}
	collector.queue <- make([]string, expectedColumns)
	meta := &C.Metadata{Host: "example.com", DstPort: 443}
	input := &smart.ModelInput{Success: 10, Failure: 1, GroupName: "G", NodeName: "node"}
	for i := 0; i < 3; i++ {
		collector.AddSample(input, meta, 0.5, "Traditional")
	}
	if collector.Dropped() != 3 {
		t.Fatalf("expected 3 dropped samples, got %d", collector.Dropped())
	}
}
