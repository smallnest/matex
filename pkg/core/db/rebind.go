package db

import (
	"strconv"
	"strings"
)

// rebind translates portable `?` placeholders into PostgreSQL `$1, $2, ...`.
// It leaves `?` inside string literals, Postgres E'...' strings, dollar-quoted
// blocks ($tag$...$tag$), quoted identifiers, SQL comments, and JSONB operators
// (??, ?|, ?&) untouched.
func rebind(d Driver, query string) string {
	if d != Postgres || !strings.ContainsRune(query, '?') {
		return query
	}
	return dollar(query)
}

func dollar(q string) string {
	var b strings.Builder
	b.Grow(len(q) + 16)
	last := 0
	n := 0

	for i := 0; i < len(q); {
		ch := q[i]
		switch {
		case (ch == 'E' || ch == 'e') && i+1 < len(q) && q[i+1] == '\'':
			i = skipPostgresEString(q, i+2)

		case ch == '\'':
			i = skipQuoted(q, i+1, '\'')

		case ch == '"':
			i = skipQuoted(q, i+1, '"')

		case ch == '$':
			if end, ok := skipDollarQuoted(q, i); ok {
				i = end
			} else {
				i++
			}

		case ch == '-' && i+1 < len(q) && q[i+1] == '-':
			if nl := strings.IndexByte(q[i+2:], '\n'); nl >= 0 {
				i = i + 2 + nl + 1
			} else {
				i = len(q)
			}

		case ch == '/' && i+1 < len(q) && q[i+1] == '*':
			i = skipBlockComment(q, i+2)

		case ch == '?':
			if i+1 < len(q) {
				next := q[i+1]
				if next == '?' {
					b.WriteString(q[last : i+1])
					i += 2
					last = i
					continue
				}
				if next == '|' || next == '&' {
					i += 2
					continue
				}
			}
			b.WriteString(q[last:i])
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			i++
			last = i

		default:
			i++
		}
	}
	if last < len(q) {
		b.WriteString(q[last:])
	}
	return b.String()
}

func skipQuoted(q string, i int, quote byte) int {
	for i < len(q) {
		if q[i] == quote {
			if i+1 < len(q) && q[i+1] == quote {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return i
}

func skipPostgresEString(q string, i int) int {
	for i < len(q) {
		if q[i] == '\\' && i+1 < len(q) {
			i += 2
			continue
		}
		if q[i] == '\'' {
			if i+1 < len(q) && q[i+1] == '\'' {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return i
}

func skipBlockComment(q string, i int) int {
	depth := 1
	for i < len(q) && depth > 0 {
		if i+1 < len(q) && q[i] == '/' && q[i+1] == '*' {
			depth++
			i += 2
			continue
		}
		if i+1 < len(q) && q[i] == '*' && q[i+1] == '/' {
			depth--
			i += 2
			continue
		}
		i++
	}
	return i
}

func dollarTag(q string, start int) (string, bool) {
	if start >= len(q) || q[start] != '$' {
		return "", false
	}
	for i := start + 1; i < len(q); i++ {
		c := q[i]
		if c == '$' {
			return q[start : i+1], true
		}
		isWord := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || (i > start+1 && c >= '0' && c <= '9')
		if !isWord {
			return "", false
		}
	}
	return "", false
}

func skipDollarQuoted(q string, start int) (int, bool) {
	tag, ok := dollarTag(q, start)
	if !ok {
		return 0, false
	}
	rest := q[start+len(tag):]
	if end := strings.Index(rest, tag); end >= 0 {
		return start + len(tag) + end + len(tag), true
	}
	return len(q), true
}
