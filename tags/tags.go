// Package tags extracts and classifies structured comments embedded in SQL.
package tags

import "sort"

type (
	Format int

	Tag struct {
		Key    string
		Value  string
		Format Format
	}

	DynamicKeyObservation struct {
		Key                  string `json:"key"`
		ValueCardinalitySeen int    `json:"value_cardinality_seen"`
	}

	ClassifiedTags struct {
		Owners       map[string]string       `json:"owners,omitempty"`
		RegresqlMeta map[string]string       `json:"regresql_meta,omitempty"`
		DynamicKeys  []DynamicKeyObservation `json:"dynamic_tag_keys,omitempty"`
		TagConflicts []string                `json:"tag_conflicts,omitempty"`
	}

	ClassificationPolicy struct {
		Stable                      map[string]struct{}
		Deny                        map[string]struct{}
		VendorMap                   map[string]string
		Reserved                    map[string]struct{}
		CardinalityPromoteThreshold int
	}
)

const (
	FormatHeader Format = iota + 1
	FormatSqlcommenter
	FormatMarginalia
	FormatBareComment
)

func Extract(rawSQL string) []Tag {
	return selectByFormat(extractAll(rawSQL))
}

func extractAll(rawSQL string) []Tag {
	var out []Tag
	for _, p := range formatParsers {
		if p.format == FormatBareComment && len(out) > 0 {
			break
		}
		out = append(out, p.parse(rawSQL)...)
	}
	return out
}

func formatRank(f Format) int {
	switch f {
	case FormatHeader:
		return 0
	case FormatSqlcommenter:
		return 1
	case FormatMarginalia:
		return 2
	case FormatBareComment:
		return 3
	default:
		return 4
	}
}

// selectByFormat keeps every distinct key from all formats, choosing only the
// highest-precedence format for a given key. Multiple distinct values from that
// format are preserved so Classify can report the conflict.
func selectByFormat(tags []Tag) []Tag {
	type keyChoice struct {
		rank   int
		values map[string]struct{}
		tags   []Tag
	}

	byKey := make(map[string]*keyChoice)
	var order []string
	for _, t := range tags {
		rank := formatRank(t.Format)
		c, ok := byKey[t.Key]
		if !ok {
			order = append(order, t.Key)
			c = &keyChoice{rank: rank, values: make(map[string]struct{})}
			byKey[t.Key] = c
		} else if rank < c.rank {
			c.rank = rank
			c.values = make(map[string]struct{})
			c.tags = nil
		} else if rank > c.rank {
			continue
		}
		if _, seen := c.values[t.Value]; seen {
			continue
		}
		c.values[t.Value] = struct{}{}
		c.tags = append(c.tags, t)
	}

	if len(order) == 0 {
		return nil
	}
	out := make([]Tag, 0, len(order))
	for _, key := range order {
		out = append(out, byKey[key].tags...)
	}
	return out
}

func conflictKeyList(conflicts map[string]struct{}) []string {
	if len(conflicts) == 0 {
		return nil
	}
	out := make([]string, 0, len(conflicts))
	for key := range conflicts {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}
