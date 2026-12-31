package lightgbm

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	mihomoHttp "github.com/metacubex/mihomo/component/http"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/vernesong/leaves"
)

const (
	modelDownloadTimeout = 90 * time.Second
	maxModelFileBytes    = 512 << 20
)

// ModelManager owns the current LightGBM model state. Model loading and
// downloading never block the caller; failures remain retryable.
type ModelManager struct {
	mu          sync.RWMutex
	model       *WeightModel
	loading     bool
	lastErr     error
	lastAttempt time.Time
}

var (
	defaultModelManager = &ModelManager{}

	modelManagerMu sync.Mutex

	// injectable for tests
	modelPathFunc     = func() string { return C.Path.SmartModel() }
	modelDownloadFunc = downloadModel
	modelLoadFunc     = func(m *WeightModel, path string) error { return m.loadModel(path) }

	downloadWarnMu   sync.Mutex
	downloadWarnLast time.Time
)

func warnDownloadFailure(err error) {
	now := time.Now()
	downloadWarnMu.Lock()
	if downloadWarnLast.IsZero() || now.Sub(downloadWarnLast) >= 5*time.Minute {
		downloadWarnLast = now
		downloadWarnMu.Unlock()
		log.Warnln("[Smart] LightGBM model unavailable, falling back to traditional weight algorithm: %v", err)
		return
	}
	downloadWarnMu.Unlock()
}

// CurrentModel returns the currently loaded model without blocking.
func CurrentModel() *WeightModel {
	mm := defaultModelManager
	mm.mu.RLock()
	m := mm.model
	mm.mu.RUnlock()
	return m
}

// GetModel is kept for compatibility. It triggers an asynchronous load and
// returns the currently available model (possibly nil).
func GetModel() *WeightModel {
	EnsureModelAsync()
	return CurrentModel()
}

// EnsureModelAsync starts a background load/download when no model is loaded.
// It is idempotent while a load is in progress and retries after failures.
func EnsureModelAsync() {
	mm := defaultModelManager
	mm.mu.Lock()
	if mm.model != nil || mm.loading {
		mm.mu.Unlock()
		return
	}
	mm.loading = true
	mm.lastAttempt = time.Now()
	mm.mu.Unlock()

	go func() {
		m, err := ensureModelSync()
		mm.mu.Lock()
		mm.loading = false
		mm.lastAttempt = time.Now()
		if err != nil {
			mm.lastErr = err
		} else {
			mm.model = m
			mm.lastErr = nil
		}
		mm.mu.Unlock()
		if err != nil {
			warnDownloadFailure(err)
			log.Debugln("[Smart] LightGBM model load failed: %v", err)
		} else {
			log.Infoln("[Smart] LightGBM model loaded successfully")
		}
	}()
}

// ensureModelSync loads the model from disk, downloading it atomically when
// missing or invalid.
func ensureModelSync() (*WeightModel, error) {
	path := modelPathFunc()
	if _, err := os.Stat(path); err == nil {
		m := &WeightModel{}
		if err := modelLoadFunc(m, path); err == nil {
			return m, nil
		} else {
			log.Warnln("[Smart] Model.bin invalid, trying to re-download: %v", err)
		}
	}
	if err := modelDownloadFunc(path); err != nil {
		return nil, err
	}
	m := &WeightModel{}
	if err := modelLoadFunc(m, path); err != nil {
		return nil, fmt.Errorf("failed to load downloaded model: %w", err)
	}
	return m, nil
}

// ReloadModel hot-reloads the model. A local model file is loaded
// synchronously; when missing/invalid an asynchronous download is triggered so
// the call never blocks on the network.
func ReloadModel() {
	modelManagerMu.Lock()
	defer modelManagerMu.Unlock()

	path := modelPathFunc()
	if _, err := os.Stat(path); err == nil {
		m := &WeightModel{}
		if err := modelLoadFunc(m, path); err == nil {
			mm := defaultModelManager
			mm.mu.Lock()
			mm.model = m
			mm.lastErr = nil
			mm.mu.Unlock()
			log.Debugln("[Smart] Model reload completed successfully")
			return
		} else {
			log.Warnln("[Smart] Model reload failed: %v", err)
		}
	}
	EnsureModelAsync()
}

func SetLgbmUrl(newUrl string) {
	modelManagerMu.Lock()
	lgbmUrl = newUrl
	modelManagerMu.Unlock()
}

func LgbmUrl() string {
	modelManagerMu.Lock()
	v := lgbmUrl
	modelManagerMu.Unlock()
	return v
}

func downloadModel(path string) error {
	modelUrl := LgbmUrl()
	if modelUrl == "" {
		modelUrl = GetModelDownloadURL()
	}

	ctx, cancel := context.WithTimeout(context.Background(), modelDownloadTimeout)
	defer cancel()

	resp, err := mihomoHttp.HttpRequest(ctx, modelUrl, http.MethodGet, nil, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected HTTP status: %d", resp.StatusCode)
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".Model.bin.tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := io.Copy(tmp, io.LimitReader(resp.Body, maxModelFileBytes)); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}

	if _, err := leaves.LGEnsembleFromFile(tmpPath, false); err != nil {
		return fmt.Errorf("invalid LightGBM model file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// ModelStatus is a test/observability hook returning the last load error.
func ModelStatus() (loaded bool, loading bool, lastErr error) {
	mm := defaultModelManager
	mm.mu.RLock()
	defer mm.mu.RUnlock()
	return mm.model != nil, mm.loading, mm.lastErr
}
