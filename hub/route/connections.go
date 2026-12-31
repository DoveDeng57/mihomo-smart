package route

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/metacubex/chi"
	"github.com/metacubex/chi/render"
	"github.com/metacubex/http"
)

func connectionRouter() http.Handler {
	r := chi.NewRouter()
	r.Get("/", getConnections)
	r.Delete("/", closeAllConnections)
	r.Delete("/{id}", closeConnection)
	r.Delete("/smart/{id}", setSmartBlock)
	return r
}

const (
	defaultConnectionsIntervalMS int64 = 1000
	maxConnectionsIntervalMS           = math.MaxInt64 / int64(time.Millisecond)
)

// parseConnectionsInterval parses the optional interval query parameter (in
// milliseconds). An empty value defaults to 1000. Non-positive values,
// non-integers and values that would overflow time.Duration are rejected.
func parseConnectionsInterval(raw string) (int64, error) {
	if raw == "" {
		return defaultConnectionsIntervalMS, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, err
	}
	if v <= 0 || v > maxConnectionsIntervalMS {
		return 0, fmt.Errorf("invalid interval: %q", raw)
	}
	return v, nil
}

func getConnections(w http.ResponseWriter, r *http.Request) {
	if !(r.Header.Get("Upgrade") == "websocket") {
		snapshot := statistic.DefaultManager.Snapshot()
		render.JSON(w, r, snapshot)
		return
	}

	interval, err := parseConnectionsInterval(r.URL.Query().Get("interval"))
	if err != nil {
		render.Status(r, http.StatusBadRequest)
		render.JSON(w, r, ErrBadRequest)
		return
	}

	conn, _, err := wsUpgrade(r, w)
	if err != nil {
		return
	}

	buf := &bytes.Buffer{}
	sendSnapshot := func() error {
		buf.Reset()
		snapshot := statistic.DefaultManager.Snapshot()
		if err := json.NewEncoder(buf).Encode(snapshot); err != nil {
			return err
		}

		return wsWriteServerText(conn, buf.Bytes())
	}

	if err := sendSnapshot(); err != nil {
		return
	}

	tick := time.NewTicker(time.Duration(interval) * time.Millisecond)
	defer tick.Stop()
	for range tick.C {
		if err := sendSnapshot(); err != nil {
			break
		}
	}
}

func closeConnection(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if c := statistic.DefaultManager.Get(id); c != nil {
		_ = c.Close()
	}
	render.NoContent(w, r)
}

func closeAllConnections(w http.ResponseWriter, r *http.Request) {
	statistic.DefaultManager.Range(func(c statistic.Tracker) bool {
		_ = c.Close()
		return true
	})
	render.NoContent(w, r)
}

func setSmartBlock(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if c := statistic.DefaultManager.Get(id); c != nil {
		c.Info().Metadata.SetSmartBlock("blocked")
		_ = c.Close()
	}
	render.NoContent(w, r)
}
