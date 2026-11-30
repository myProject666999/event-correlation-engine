package correlator

// Normalize replaces every run of ASCII digits in msg with a single '#'.
// Object names are never normalized, so "api-0" and "api-1" stay distinct
// objects while "probe failed with statuscode: 503" and
// "probe failed with statuscode: 500" share one compression key.
func Normalize(msg string) string {
	b := make([]byte, 0, len(msg))
	inDigits := false
	for i := 0; i < len(msg); i++ {
		c := msg[i]
		if c >= '0' && c <= '9' {
			if !inDigits {
				b = append(b, '#')
				inDigits = true
			}
			continue
		}
		inDigits = false
		b = append(b, c)
	}
	return string(b)
}
