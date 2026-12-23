package tags

import (
	"regexp"
	"strings"
)

var reBlockComment = regexp.MustCompile(`/\*([\s\S]*?)\*/`)

// DetectFormat returns the tag format used by rawSQL, or (0, false) if none.
// Order: header → sqlcommenter → marginalia → bare-comment.
func DetectFormat(rawSQL string) (Format, bool) {
	f, _ := extractFormat(rawSQL)
	return f, f != 0
}

func edgeBlockComments(s string) []string {
	var out []string
	trimmed := strings.TrimLeft(s, " \t\r\n")
	if m := reBlockComment.FindStringSubmatch(trimmed); m != nil && strings.HasPrefix(trimmed, "/*") {
		out = append(out, m[1])
	}
	trimmedR := strings.TrimRight(s, " \t\r\n;")
	if strings.HasSuffix(trimmedR, "*/") {
		if idx := strings.LastIndex(trimmedR, "/*"); idx >= 0 {
			out = append(out, trimmedR[idx+2:len(trimmedR)-2])
		}
	}
	return out
}
