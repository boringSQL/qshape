package tags

import (
	"regexp"
	"strings"
)

var reBlockComment = regexp.MustCompile(`/\*([\s\S]*?)\*/`)

type (
	formatParser struct {
		format Format
		parse  func(string) []Tag
	}

	edgeComment struct {
		body     string
		trailing bool
	}
)

var formatParsers = [...]formatParser{
	{FormatHeader, parseHeader},
	{FormatSqlcommenter, parseSqlcommenter},
	{FormatMarginalia, parseMarginalia},
	{FormatBareComment, parseBareComment},
}

// DetectFormat returns the highest-precedence tag format used by rawSQL, or
// (0, false) if none. Order: header → sqlcommenter → marginalia → bare-comment.
func DetectFormat(rawSQL string) (Format, bool) {
	for _, p := range formatParsers {
		if tags := p.parse(rawSQL); len(tags) > 0 {
			return p.format, true
		}
	}
	return 0, false
}

func trailingBlock(s string) (string, bool) {
	if !strings.HasSuffix(s, "*/") {
		return "", false
	}
	idx := strings.LastIndex(s, "/*")
	if idx < 0 {
		return "", false
	}
	return s[idx+2 : len(s)-2], true
}

func isHint(body string) bool {
	return strings.HasPrefix(strings.TrimSpace(body), "+")
}

func edgeBlockComments(s string) []edgeComment {
	var out []edgeComment
	trimmed := strings.TrimLeft(s, " \t\r\n")
	if m := reBlockComment.FindStringSubmatch(trimmed); m != nil && strings.HasPrefix(trimmed, "/*") && !isHint(m[1]) {
		out = append(out, edgeComment{body: m[1]})
	}
	trimmedR := strings.TrimRight(s, " \t\r\n;")
	if body, ok := trailingBlock(trimmedR); ok && !isHint(body) {
		out = append(out, edgeComment{body: body, trailing: true})
	}
	return out
}
