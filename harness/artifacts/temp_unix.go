//go:build !windows

package artifacts

import "os"

func privateMediaFile() (*os.File, error) {
	f, err := os.CreateTemp("", "lamp-media-*")
	if err != nil {
		return nil, err
	}
	// Open file descriptors keep bytes accessible until close, including
	// kernel cleanup after a killed worker.
	if err := os.Remove(f.Name()); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
