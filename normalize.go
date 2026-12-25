package qshape

func Normalize(sql string) (string, error) {
	parsed, err := Parse(sql)
	if err != nil {
		return "", err
	}
	return parsed.Normalize()
}
