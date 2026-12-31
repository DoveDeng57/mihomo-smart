//go:build linux || android

package smart

import "os"

func getSystemMemoryUsage() (float64, bool) {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, false
	}
	return parseMemInfo(string(data))
}
