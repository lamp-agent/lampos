// Command lamp-realtime serves authenticated voice and video connections.
package main

import (
	"os"

	"github.com/lamp-agent/lampos/gateway"
)

func main() {
	os.Exit(gateway.RealtimeMain(os.Args[1:]))
}
