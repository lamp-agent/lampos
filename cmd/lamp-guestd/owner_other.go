//go:build !linux

package main

import "io/fs"

func rootOwned(fs.FileInfo) bool { return false }
