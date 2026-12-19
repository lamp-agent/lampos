// Package realtime hosts the voice and video process.
package realtime

import "github.com/lamp-agent/lampos/gateway"

func Run(args []string) int {
	return gateway.RealtimeMain(args)
}
