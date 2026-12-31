package smart

import (
	"strconv"
	"strings"
)

// parseMemInfo parses Linux/Android /proc/meminfo content and returns the
// memory usage ratio (0..1).
func parseMemInfo(content string) (float64, bool) {
	var total, available, free, buffers, cached, sReclaimable float64
	hasAvailable := false
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			total = value
		case "MemAvailable:":
			available = value
			hasAvailable = true
		case "MemFree:":
			free = value
		case "Buffers:":
			buffers = value
		case "Cached:":
			cached = value
		case "SReclaimable:":
			sReclaimable = value
		}
	}
	if total <= 0 {
		return 0, false
	}
	if !hasAvailable {
		available = free + buffers + cached + sReclaimable
	}
	if available < 0 {
		available = 0
	}
	usage := 1.0 - available/total
	if usage < 0 {
		usage = 0
	}
	if usage > 1 {
		usage = 1
	}
	if usage != usage { // NaN
		return 0, false
	}
	return usage, true
}
