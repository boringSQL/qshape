package tags

import (
	"crypto/sha256"
	"regexp"
	"sort"
	"strings"
)

const maxValueLen = 256

var (
	reEmail   = regexp.MustCompile(`^[^@\s]+@[^@\s]+\.[^@\s]+$`)
	reJWT     = regexp.MustCompile(`^[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}$`)
	reLongB64 = regexp.MustCompile(`^[A-Za-z0-9+/_=-]{64,}$`)
)

// Policy is a deprecated alias for ClassificationPolicy.
//
// Deprecated: use ClassificationPolicy.
type Policy = ClassificationPolicy

type (
	classificationState struct {
		policy    *ClassificationPolicy
		limit     int
		owners    map[string]string
		meta      map[string]string
		dynamic   map[string]map[[32]byte]struct{}
		conflicts map[string]struct{}
	}
)

func DefaultClassificationPolicy() *ClassificationPolicy {
	return &ClassificationPolicy{
		Stable: stringSet(
			"application", "controller", "action", "route",
			"framework", "job", "db_driver", "release", "environment",
		),
		Deny: stringSet(
			"traceparent", "tracestate", "trace_id", "span_id",
			"request_id", "tenant_id", "user_id", "session_id",
		),
		VendorMap: map[string]string{
			"dd.service":                  "application",
			"nr.application":              "application",
			"otel.service.name":           "application",
			"dd.env":                      "environment",
			"otel.deployment.environment": "environment",
			"dd.version":                  "release",
			"otel.service.version":        "release",
			"dd.trace_id":                 "trace_id",
			"nr.trace_id":                 "trace_id",
			"otel.trace_id":               "trace_id",
		},
		Reserved: stringSet(
			"name", "description", "max-cost", "required-nodes", "timeout", "cardinality",
		),
		CardinalityPromoteThreshold: 100,
	}
}

// DefaultPolicy is a deprecated alias for DefaultClassificationPolicy.
//
// Deprecated: use DefaultClassificationPolicy.
func DefaultPolicy() *ClassificationPolicy {
	return DefaultClassificationPolicy()
}

func Classify(tags []Tag, p *ClassificationPolicy) ClassifiedTags {
	state := newClassificationState(p)
	state.add(tags)
	return state.finish()
}

// ClassifyMany extracts and classifies tags across many statements as one
// deterministic set: a single distinct value wins, conflicts are omitted and
// listed in tag_conflicts, and dynamic cardinality counts distinct values.
func ClassifyMany(rawSQLs []string, p *ClassificationPolicy) ClassifiedTags {
	state := newClassificationState(p)
	for _, raw := range rawSQLs {
		state.add(extractAll(raw))
	}
	return state.finish()
}

func newClassificationState(p *ClassificationPolicy) *classificationState {
	if p == nil {
		p = DefaultClassificationPolicy()
	}
	return &classificationState{
		policy:    p,
		limit:     max(p.CardinalityPromoteThreshold, 100) + 1,
		owners:    make(map[string]string),
		meta:      make(map[string]string),
		dynamic:   make(map[string]map[[32]byte]struct{}),
		conflicts: make(map[string]struct{}),
	}
}

func (s *classificationState) finish() ClassifiedTags {
	out := ClassifiedTags{TagConflicts: conflictKeyList(s.conflicts)}
	if len(s.owners) > 0 {
		out.Owners = s.owners
	}
	if len(s.meta) > 0 {
		out.RegresqlMeta = s.meta
	}
	if len(s.dynamic) > 0 {
		keys := make([]string, 0, len(s.dynamic))
		for k := range s.dynamic {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out.DynamicKeys = make([]DynamicKeyObservation, 0, len(keys))
		for _, k := range keys {
			out.DynamicKeys = append(out.DynamicKeys, DynamicKeyObservation{
				Key:                  k,
				ValueCardinalitySeen: len(s.dynamic[k]),
			})
		}
	}
	return out
}

func (s *classificationState) add(tags []Tag) {
	filtered := make([]Tag, 0, len(tags))
	for _, t := range tags {
		t.Key = s.canonicalKey(t.Key)
		if containsControl(t.Key) || (t.Key == "name" && t.Format != FormatHeader) {
			continue
		}
		filtered = append(filtered, t)
	}

	selected := selectByFormat(filtered)
	for i := 0; i < len(selected); {
		key := selected[i].Key
		j := i + 1
		for j < len(selected) && selected[j].Key == key {
			j++
		}
		s.applyGroup(key, selected[i:j])
		i = j
	}
}

func (s *classificationState) applyGroup(key string, group []Tag) {
	_, denied := s.policy.Deny[key]
	_, reserved := s.policy.Reserved[key]
	_, stable := s.policy.Stable[key]
	for _, t := range group {
		if containsControl(t.Value) {
			s.track(key, t.Value)
			continue
		}
		switch {
		case denied:
			s.track(key, t.Value)
		case reserved:
			s.addUnanimous(s.meta, key, t.Value)
		case stable:
			if isUnsafeValue(t.Value) {
				s.track(key, t.Value)
				continue
			}
			s.addUnanimous(s.owners, key, t.Value)
		default:
			s.track(key, t.Value)
		}
	}
}

func (s *classificationState) canonicalKey(key string) string {
	if mapped, ok := s.policy.VendorMap[key]; ok {
		return mapped
	}
	return key
}

func (s *classificationState) addUnanimous(m map[string]string, key, value string) {
	if _, conflict := s.conflicts[key]; conflict {
		return
	}
	if prev, ok := m[key]; ok {
		if prev == value {
			return
		}
		s.markConflict(key)
		return
	}
	m[key] = value
}

func (s *classificationState) markConflict(key string) {
	delete(s.owners, key)
	delete(s.meta, key)
	s.conflicts[key] = struct{}{}
}

func (s *classificationState) track(key, value string) {
	hashes, ok := s.dynamic[key]
	if !ok {
		hashes = make(map[[32]byte]struct{})
		s.dynamic[key] = hashes
	}
	if len(hashes) >= s.limit {
		return
	}
	hashes[sha256.Sum256([]byte(value))] = struct{}{}
}

func containsControl(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b < 0x20 || b == 0x7f {
			return true
		}
	}
	return false
}

func isUnsafeValue(v string) bool {
	if len(v) > maxValueLen {
		return true
	}
	if reEmail.MatchString(v) {
		return true
	}
	if reJWT.MatchString(v) {
		return true
	}
	if strings.Count(v, ".") == 0 && reLongB64.MatchString(v) {
		return true
	}
	return false
}

func stringSet(keys ...string) map[string]struct{} {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		m[k] = struct{}{}
	}
	return m
}
