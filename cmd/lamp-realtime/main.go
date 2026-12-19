// Command lamp-realtime serves authenticated voice and video connections.
package main

import (
	"os"

	"github.com/lamp-agent/lampos/internal/host/realtime"
)

func main() {
	os.Exit(realtime.Run(os.Args[1:]))
}
