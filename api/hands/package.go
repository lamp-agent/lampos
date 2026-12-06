package hands

import "regexp"

var packageName=regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*(==[A-Za-z0-9_.+-]+)?$`)

// ValidPackageSpec accepts a package name with an optional exact version.
func ValidPackageSpec(spec string) bool {
	return len(spec)<=128 && packageName.MatchString(spec)
}
