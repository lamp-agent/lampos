// Command lamp-gateway serves the public Agent API.
package main

import (
	"os"

	"github.com/lamp-agent/lampos/gateway"
)

func main() {
	os.Exit(gateway.GatewayMain(os.Args[1:]))
}
