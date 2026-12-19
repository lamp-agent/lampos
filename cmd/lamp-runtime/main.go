// Command lamp-runtime runs the independently scalable lamp turn driver.
package main

import (
	"os"

	"github.com/lamp-agent/lampos/gateway"
)

func main() {
	os.Exit(gateway.RuntimeMain(os.Args[1:]))
}
