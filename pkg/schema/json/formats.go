package json

import "strings"

// FormatValidator is a function that validates a string format
type FormatValidator func(value string) bool

// The formats are checked by hand, not with regular expressions: a validator runs them for every value
// of every item. The expression each one stands for is in its comment, and the tests compare the two.

// validateEmail validates email format (RFC 5322 basic validation):
// ^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$
func validateEmail(email string) bool {
	local, domain, ok := strings.Cut(email, "@")
	if !ok || local == "" {
		return false
	}
	for i := 0; i < len(local); i++ {
		if c := local[i]; !isLetter(c) && !isDigit(c) && strings.IndexByte("._%+-", c) < 0 {
			return false
		}
	}
	for i := 0; i < len(domain); i++ {
		if c := domain[i]; !isLetter(c) && !isDigit(c) && c != '.' && c != '-' {
			return false
		}
	}
	dot := strings.LastIndexByte(domain, '.')
	if dot < 1 || len(domain)-dot-1 < 2 {
		return false
	}
	for i := dot + 1; i < len(domain); i++ {
		if !isLetter(domain[i]) {
			return false
		}
	}
	return true
}

// validateURI validates URI format (basic HTTP/HTTPS/FTP check)
func validateURI(uri string) bool {
	if uri == "" {
		return false
	}
	return strings.HasPrefix(uri, "http://") ||
		strings.HasPrefix(uri, "https://") ||
		strings.HasPrefix(uri, "ftp://") ||
		strings.HasPrefix(uri, "ws://") ||
		strings.HasPrefix(uri, "wss://")
}

func isLetter(c byte) bool { return c|0x20 >= 'a' && c|0x20 <= 'z' }
func isDigit(c byte) bool  { return c >= '0' && c <= '9' }

// validateUUID validates UUID format (accepts v1-v5, in either case):
// ^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$
func validateUUID(uuid string) bool {
	if len(uuid) != 36 {
		return false
	}
	for i := 0; i < len(uuid); i++ {
		c := uuid[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
			continue
		case 14:
			// Accept any UUID version (v1-v5), not just v4
			if c < '1' || c > '5' {
				return false
			}
		case 19:
			if c != '8' && c != '9' && c|0x20 != 'a' && c|0x20 != 'b' {
				return false
			}
		}
		if !isDigit(c) && (c|0x20 < 'a' || c|0x20 > 'f') {
			return false
		}
	}
	return true
}

// ValidateUUIDWithPrefixPostfix validates a value that may have an optional prefix and postfix around a UUID segment.
// Example: value "urn:uuid:550e8400-e29b-41d4-a716-446655440000" with prefix "urn:uuid:" and postfix "".
func ValidateUUIDWithPrefixPostfix(value, prefix, postfix string) bool {
	if value == "" {
		return false
	}
	if prefix != "" && !strings.HasPrefix(value, prefix) {
		return false
	}
	if postfix != "" && !strings.HasSuffix(value, postfix) {
		return false
	}
	segment := value
	if prefix != "" {
		segment = segment[len(prefix):]
	}
	if postfix != "" {
		if len(segment) < len(postfix) {
			return false
		}
		segment = segment[:len(segment)-len(postfix)]
	}
	if segment == "" {
		return false
	}
	return validateUUID(segment)
}

// digitsLike reports whether s has the shape of layout, in which each '0' stands for a digit and
// anything else for itself.
func digitsLike(s, layout string) bool {
	if len(s) != len(layout) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if layout[i] == '0' {
			if !isDigit(s[i]) {
				return false
			}
		} else if s[i] != layout[i] {
			return false
		}
	}
	return true
}

// validateDate validates ISO 8601 date format (YYYY-MM-DD): ^\d{4}-\d{2}-\d{2}$
func validateDate(date string) bool {
	return digitsLike(date, "0000-00-00")
}

// validateDateTime validates ISO 8601 datetime format:
// ^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$
func validateDateTime(datetime string) bool {
	// Matches: 2025-01-09T10:30:00Z or 2025-01-09T10:30:00+00:00
	const layout = "0000-00-00T00:00:00"
	if len(datetime) <= len(layout) || !digitsLike(datetime[:len(layout)], layout) {
		return false
	}
	zone := datetime[len(layout):]
	return zone == "Z" || digitsLike(zone, "+00:00") || digitsLike(zone, "-00:00")
}

// GetFormatValidator returns a format validator by name
func GetFormatValidator(format string) (FormatValidator, bool) {
	validators := map[string]FormatValidator{
		"email":    validateEmail,
		"uri":      validateURI,
		"uuid":     validateUUID,
		"date":     validateDate,
		"datetime": validateDateTime,
	}

	validator, exists := validators[format]
	return validator, exists
}
