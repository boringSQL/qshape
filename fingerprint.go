package qshape

import pg_query "github.com/boringsql/qshape/internal/pgparse"

func Fingerprint(sql string) (string, error) {
	fp, _, err := fingerprintNormalized(sql)
	return fp, err
}

// fingerprintNormalized returns the fingerprint together with the text it was computed
// from, so setCanonical does not re-derive it with a second Parse+Deparse.
func fingerprintNormalized(sql string) (fingerprint, canonical string, err error) {
	parsed, err := Parse(sql)
	if err != nil {
		return "", "", err
	}
	canonical, err = parsed.Normalize()
	if err != nil {
		return "", "", err
	}
	fp, err := pg_query.Fingerprint(canonical)
	if err != nil {
		return "", "", canonicalError(CanonicalCodeParseError, err)
	}
	return "sha1:" + fp, canonical, nil
}
