// Package runtime hosts the internal turn driver process.
package runtime

import "github.com/lamp-agent/lampos/gateway"

func Run(args []string) int {
	return gateway.RuntimeMain(args)
}
