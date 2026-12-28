package qshape

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"sort"
	"strconv"
	"strings"

	"github.com/boringsql/qshape/internal/ir"
	"github.com/boringsql/qshape/internal/pgparse"
)

const (
	schemaUnresolved = "schema_unresolved"
	shapeDomain      = "qshape.shape.v1"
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

func identityKey(tree *pgparse.ParseResult, policy Policy) (string, []int, error) {
	if err := policy.Validate(); err != nil {
		return "", nil, err
	}
	denseTree, layout := denseParams(tree)
	dense, err := ir.Describe(denseTree)
	if err != nil {
		return "", nil, err
	}
	ns := namespaceKey(tree)
	return "qs3:" + keyHash(shapeDomain, policy, ns, dense), layout, nil
}

// ShapeID returns the canonical shape key and bind layout (layout[k-1] is the
// original $N for canonical parameter k).
func ShapeID(sql string) (string, []int, error) {
	tree, err := pgparse.Parse(sql)
	if err != nil {
		return "", nil, err
	}
	return identityKey(tree, PolicyWorkload)
}

func keyHash(domain string, policy Policy, namespace string, descriptor []byte) string {
	h := sha256.New()
	write := func(b []byte) {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(b)))
		h.Write(n[:])
		h.Write(b)
	}
	write([]byte(domain))
	write([]byte(policy.PreimageFormat))
	write([]byte(policy.Name))
	write([]byte(strconv.Itoa(policy.Version)))
	write([]byte(namespace))
	write(descriptor)
	return hex.EncodeToString(h.Sum(nil))
}
