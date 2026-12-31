package beads

import (
	"strings"
	"testing"
)

func TestBdCanSendID(t *testing.T) {
	for name, tc := range map[string]struct {
		id   string
		want bool
	}{
		"plain":              {"bd-1", true},
		"dotted child":       {"bd-abc.1", true},
		"external":           {"external:project:capability", true},
		"leading dash":       {"-bd-x", true},
		"inner space":        {"bd a", true},
		"inner star":         {"bd*a", true},
		"longest":            {strings.Repeat("a", 255), true},
		"empty":              {"", false},
		"too long":           {strings.Repeat("a", 256), false},
		"comma":              {"bd-a,b", false},
		"leading space":      {" bd-1", false},
		"trailing space":     {"bd-1 ", false},
		"only a space":       {" ", false},
		"tab":                {"bd\t1", false},
		"newline":            {"bd-1\n", false},
		"delete character":   {"bd\x7f1", false},
		"double quote":       {`bd"1`, false},
		"backslash":          {`bd\1`, false},
		"trailing star":      {"bd-*", false},
		"non-ASCII":          {"bd-é", false},
		"invalid UTF-8 byte": {"bd-\xff", false},
	} {
		t.Run(name, func(t *testing.T) {
			if got := bdCanSendID(tc.id); got != tc.want {
				t.Fatalf("bdCanSendID(%q) = %v, want %v", tc.id, got, tc.want)
			}
		})
	}
}
