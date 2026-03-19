package shortcode

import "regexp"

// 1005C93D07A2460B
var shortCodePattern = regexp.MustCompile(`^[0-9A-Fa-f]{16}$`)

func IsValidPattern(shortCode string) bool {
	return shortCodePattern.MatchString(shortCode)
}
