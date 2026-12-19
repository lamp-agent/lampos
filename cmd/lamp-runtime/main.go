// Command lamp-runtime runs the independently scalable lamp turn driver.
package main

import (
	"os"

	"github.com/lamp-agent/lampos/internal/host/runtime"
)

func main() {
	os.Exit(runtime.Run(os.Args[1:]))
}
