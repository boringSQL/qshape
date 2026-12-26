package scope

import (
	"strings"

	"github.com/boringsql/qshape/internal/pgparse"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// NodeKey returns a deterministic, location-free encoding of an AST node.
// It is an internal comparison/sort key, not an identity hash.
func NodeKey(n *pgparse.Node) string {
	if n == nil {
		return ""
	}
	c := proto.Clone(n)
	stripLocations(c.ProtoReflect())
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(c)
	if err != nil {
		return ""
	}
	return string(b)
}

// TreesEqual reports whether two parse trees are structurally equal after
// ignoring source locations.
func TreesEqual(a, b *pgparse.ParseResult) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ca := proto.Clone(a)
	cb := proto.Clone(b)
	stripLocations(ca.ProtoReflect())
	stripLocations(cb.ProtoReflect())
	return proto.Equal(ca, cb)
}

func isLocationField(name protoreflect.Name) bool {
	n := string(name)
	return strings.HasSuffix(n, "location") || n == "stmt_len"
}

func stripLocations(m protoreflect.Message) {
	fields := m.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		switch {
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind {
				m.Get(fd).Map().Range(func(_ protoreflect.MapKey, v protoreflect.Value) bool {
					stripLocations(v.Message())
					return true
				})
			}
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
				l := m.Get(fd).List()
				for j := 0; j < l.Len(); j++ {
					stripLocations(l.Get(j).Message())
				}
			}
		case fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind:
			if m.Has(fd) {
				stripLocations(m.Get(fd).Message())
			}
		case isLocationField(fd.Name()):
			m.Clear(fd)
		}
	}
}
