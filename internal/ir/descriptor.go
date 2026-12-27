// Package ir defines qshape's deterministic AST descriptor for identity.
package ir

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/boringsql/qshape/internal/pgparse"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type (
	literalKind string

	literalMode uint8
)

const (
	litNull     literalKind = "null"
	litBool     literalKind = "bool"
	litNumeric  literalKind = "numeric"
	litString   literalKind = "string"
	litInterval literalKind = "interval"
	litOther    literalKind = "other"
)

const (
	modeRedact literalMode = iota
	modeNumeric
	modeInterval
	modeExtractField
)

// Describe returns a deterministic, location-free descriptor of a canonical
// parsed tree. Parameter numbers are preserved and literal values are replaced
// by typed slots, except structural numeric literals (LIMIT/OFFSET, typmods,
// ORDER BY/GROUP BY ordinals) and exact SQL-syntax EXTRACT fields.
func Describe(tree *pgparse.ParseResult) ([]byte, error) {
	if tree == nil {
		return nil, errors.New("ir: nil parse tree")
	}
	var buf bytes.Buffer
	if err := encodeMessage(&buf, tree.ProtoReflect(), modeRedact); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeMessage(buf *bytes.Buffer, m protoreflect.Message, mode literalMode) error {
	if !m.IsValid() {
		return errors.New("ir: invalid message")
	}
	msg := m.Interface()
	fullName := m.Descriptor().FullName()
	writeString(buf, string(fullName))
	if fullName == "pg_query.A_Const" {
		c, ok := msg.(*pgparse.A_Const)
		if !ok {
			return errors.New("ir: unexpected A_Const message")
		}
		encodeConst(buf, c, mode)
		return nil
	}

	fields := m.Descriptor().Fields()
	count := 0
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if !skipField(fullName, fd) && present(m, fd) {
			count++
		}
	}
	writeUint(buf, uint64(count))

	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if skipField(fullName, fd) || !present(m, fd) {
			continue
		}
		writeString(buf, string(fd.Name()))
		child := modeRedact
		switch v := msg.(type) {
		case *pgparse.Node:
			child = mode
		case *pgparse.TypeCast:
			if fd.Name() == "arg" {
				child = mode
				if isIntervalCast(v) {
					child = modeInterval
				}
			}
		case *pgparse.TypeName:
			if fd.Name() == "typmods" {
				child = modeNumeric
			}
		case *pgparse.SelectStmt:
			switch fd.Name() {
			case "limit_count", "limit_offset", "sort_clause", "group_clause":
				child = modeNumeric
			}
		case *pgparse.FuncCall:
			if fd.Name() == "args" && isExtractCall(v) {
				child = modeExtractField
			}
		default:
			if fullName == "pg_query.SortBy" && fd.Name() == "node" {
				child = mode
			}
		}
		if err := encodeValue(buf, fd, m.Get(fd), child); err != nil {
			return err
		}
	}
	return nil
}

func present(m protoreflect.Message, fd protoreflect.FieldDescriptor) bool {
	if fd.IsList() {
		return m.Get(fd).List().Len() > 0
	}
	return m.Has(fd)
}

func skipField(msg protoreflect.FullName, fd protoreflect.FieldDescriptor) bool {
	name := fd.Name()
	if strings.HasSuffix(string(name), "location") || name == "stmt_len" {
		return true
	}
	return msg == "pg_query.ParseResult" && name == "version"
}

func nodeString(n *pgparse.Node) string {
	if n == nil {
		return ""
	}
	if s, ok := n.Node.(*pgparse.Node_String_); ok && s.String_ != nil {
		return s.String_.Sval
	}
	return ""
}

func isIntervalCast(v any) bool {
	tc, ok := v.(*pgparse.TypeCast)
	if !ok || tc == nil || tc.TypeName == nil || len(tc.TypeName.Names) == 0 {
		return false
	}
	return nodeString(tc.TypeName.Names[len(tc.TypeName.Names)-1]) == "interval"
}

func isExtractCall(v any) bool {
	fc, ok := v.(*pgparse.FuncCall)
	return ok && fc != nil && len(fc.Funcname) == 2 &&
		fc.Funcformat == pgparse.CoercionForm_COERCE_SQL_SYNTAX &&
		nodeString(fc.Funcname[0]) == "pg_catalog" &&
		nodeString(fc.Funcname[1]) == "extract"
}

func encodeConst(buf *bytes.Buffer, c *pgparse.A_Const, mode literalMode) {
	kind, value := classifyConst(c)
	keep := false
	switch mode {
	case modeInterval:
		if kind != litNull {
			kind = litInterval
		}
	case modeNumeric:
		keep = kind == litNumeric
	case modeExtractField:
		keep = kind == litString
	}
	writeString(buf, string(kind))
	if keep {
		buf.WriteByte(1)
		writeString(buf, value)
		return
	}
	buf.WriteByte(0)
}

func classifyConst(c *pgparse.A_Const) (literalKind, string) {
	if c == nil {
		return litOther, ""
	}
	if c.Isnull {
		return litNull, ""
	}
	switch v := c.Val.(type) {
	case *pgparse.A_Const_Ival:
		if v.Ival == nil {
			return litNumeric, ""
		}
		return litNumeric, strconv.FormatInt(int64(v.Ival.Ival), 10)
	case *pgparse.A_Const_Fval:
		if v.Fval == nil {
			return litNumeric, ""
		}
		return litNumeric, v.Fval.Fval
	case *pgparse.A_Const_Boolval:
		if v.Boolval == nil {
			return litBool, ""
		}
		return litBool, strconv.FormatBool(v.Boolval.Boolval)
	case *pgparse.A_Const_Sval:
		if v.Sval == nil {
			return litString, ""
		}
		return litString, v.Sval.Sval
	case *pgparse.A_Const_Bsval:
		if v.Bsval == nil {
			return litOther, ""
		}
		return litOther, v.Bsval.Bsval
	default:
		return litOther, ""
	}
}

func encodeValue(buf *bytes.Buffer, fd protoreflect.FieldDescriptor, val protoreflect.Value, mode literalMode) error {
	if !fd.IsList() {
		return encodeSingle(buf, fd, val, mode)
	}
	list := val.List()
	writeUint(buf, uint64(list.Len()))
	for i := 0; i < list.Len(); i++ {
		itemMode := mode
		if mode == modeExtractField && i > 0 {
			itemMode = modeRedact
		}
		if err := encodeSingle(buf, fd, list.Get(i), itemMode); err != nil {
			return err
		}
	}
	return nil
}

func encodeSingle(buf *bytes.Buffer, fd protoreflect.FieldDescriptor, val protoreflect.Value, mode literalMode) error {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		buf.WriteByte('M')
		return encodeMessage(buf, val.Message(), mode)
	case protoreflect.EnumKind:
		buf.WriteByte('E')
		name := ""
		if ed := fd.Enum(); ed != nil {
			if ev := ed.Values().ByNumber(val.Enum()); ev != nil {
				name = string(ev.Name())
			}
		}
		if name == "" {
			name = "#" + strconv.FormatInt(int64(val.Enum()), 10)
		}
		writeString(buf, name)
	case protoreflect.StringKind:
		buf.WriteByte('s')
		writeString(buf, val.String())
	case protoreflect.BoolKind:
		buf.WriteByte('B')
		if val.Bool() {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		buf.WriteByte('i')
		writeString(buf, strconv.FormatInt(val.Int(), 10))
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind,
		protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		buf.WriteByte('u')
		writeString(buf, strconv.FormatUint(val.Uint(), 10))
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		buf.WriteByte('f')
		writeString(buf, strconv.FormatFloat(val.Float(), 'g', -1, 64))
	default:
		return fmt.Errorf("ir: unsupported field kind %s", fd.Kind())
	}
	return nil
}

func writeString(buf *bytes.Buffer, s string) {
	writeUint(buf, uint64(len(s)))
	buf.WriteString(s)
}

func writeUint(buf *bytes.Buffer, n uint64) {
	var tmp [binary.MaxVarintLen64]byte
	written := binary.PutUvarint(tmp[:], n)
	buf.Write(tmp[:written])
}
