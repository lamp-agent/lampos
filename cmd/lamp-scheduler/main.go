// Command lamp-scheduler hosts durable time, event and webhook dispatch.
package main

import (
	"github.com/lamp-agent/lampos/scheduler"
	"os"
)

func main() { os.Exit(scheduler.Main(os.Args[1:])) }
