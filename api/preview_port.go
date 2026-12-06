package api

// ValidPreviewPort limits previews to unprivileged ports and excludes the
// display, browser debugging and guest control listeners.
func ValidPreviewPort(port int) bool {
	switch port {
	case 5900, 5901, 6000, 6001, 9222, 17381, 17382:
		return false
	}
	return port >= 1024 && port <= 65535
}
