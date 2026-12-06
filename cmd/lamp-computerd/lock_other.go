//go:build !linux

package main

import "errors"

func lockHost(string) (func(), error) {
	return nil, errors.New("the Docker Hands controller requires a Linux host; use the explicit mock for local development")
}
