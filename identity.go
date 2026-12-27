package qshape

import (
	"sort"
	"strings"

	"github.com/boringsql/qshape/internal/pgparse"
)

const (
	schemaUnresolved = "schema_unresolved"
)

func namespaceKey(tree *pgparse.ParseResult) string {
	if tree == nil {
		return schemaUnresolved
	}
	var ranges []*pgparse.RangeVar
	ctes := map[string]bool{}
	pgparse.WalkMessages(tree, func(m any) {
		switch v := m.(type) {
		case *pgparse.RangeVar:
			if v.Relname != "" {
				ranges = append(ranges, v)
			}
		case *pgparse.CommonTableExpr:
			if v.Ctename != "" {
				ctes[v.Ctename] = true
			}
		}
	})
	seen := map[string]bool{}
	var schemas []string
	for _, rv := range ranges {
		if rv.Schemaname == "" {
			if ctes[rv.Relname] {
				continue
			}
			return schemaUnresolved
		}
		if !seen[rv.Schemaname] {
			seen[rv.Schemaname] = true
			schemas = append(schemas, rv.Schemaname)
		}
	}
	sort.Strings(schemas)
	return "schemas:" + strings.Join(schemas, ",")
}
