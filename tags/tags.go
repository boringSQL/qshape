// Package tags extracts and classifies structured comments embedded in SQL.
package tags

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
	}

	Policy struct {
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
	_, t := extractFormat(rawSQL)
	return t
}

func extractFormat(rawSQL string) (Format, []Tag) {
	if t := parseHeader(rawSQL); len(t) > 0 {
		return FormatHeader, t
	}
	if t := parseSqlcommenter(rawSQL); len(t) > 0 {
		return FormatSqlcommenter, t
	}
	if t := parseMarginalia(rawSQL); len(t) > 0 {
		return FormatMarginalia, t
	}
	if t := parseBareComment(rawSQL); len(t) > 0 {
		return FormatBareComment, t
	}
	return 0, nil
}
