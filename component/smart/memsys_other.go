//go:build !linux && !android && !windows && !darwin && !freebsd

package smart

func getSystemMemoryUsage() (float64, bool) {
	return 0, false
}
