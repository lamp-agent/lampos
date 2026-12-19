// Package gateway hosts the public Agent API process.
package gateway

import "github.com/lamp-agent/lampos/gateway"

func Run(args []string) int {
	return gateway.GatewayMain(args)
}
