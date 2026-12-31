//go:build freebsd

package smart

// FreeBSD system memory usage is not implemented with a reliable low-cost API
// in this version; callers fall back to the documented safe default 0.5.
func getSystemMemoryUsage() (float64, bool) {
	return 0, false
}
