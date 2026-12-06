package api

import "regexp"

const DefaultDataRegion = "default"

var dataRegionPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)

func ValidDataRegion(s string) bool { return dataRegionPattern.MatchString(s) }
