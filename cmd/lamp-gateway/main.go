// Command lamp-gateway serves the public Agent API.
package main

import (
	"os"

	"github.com/lamp-agent/lampos/internal/host/gateway"
)

func main() {
	os.Exit(gateway.Run(os.Args[1:]))
}
