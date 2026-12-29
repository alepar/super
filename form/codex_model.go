package form

import (
	"strconv"
	"strings"
)

// CodexModel identifies a versioned GPT tier-family model such as gpt-6.2-sol.
type CodexModel struct {
	Family  string
	Version []uint64
}

func ParseCodexModel(id string) (CodexModel, bool) {
	rest, ok := strings.CutPrefix(id, "gpt-")
	if !ok {
		return CodexModel{}, false
	}
	version, family, _ := strings.Cut(rest, "-")
	switch family {
	case "luna", "terra", "sol", "astra":
	default:
		return CodexModel{}, false
	}
	m := CodexModel{Family: family}
	for part := range strings.SplitSeq(version, ".") {
		n, err := strconv.ParseUint(part, 10, 64)
		if err != nil || strconv.FormatUint(n, 10) != part {
			return CodexModel{}, false
		}
		m.Version = append(m.Version, n)
	}
	for len(m.Version) > 1 && m.Version[len(m.Version)-1] == 0 {
		m.Version = m.Version[:len(m.Version)-1]
	}
	return m, true
}
