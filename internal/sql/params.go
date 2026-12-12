package sql

import (
	"fmt"
	"strconv"
	"strings"
)

// ParamRef is one $n placeholder in a query text.
type ParamRef struct {
	Start, End int // byte span of "$n"
	N          int // 1-based parameter number
}

// ScanParams finds the $n placeholders in a query, skipping string
// literals, quoted identifiers, dollar-quoted strings and comments.
func ScanParams(q string) []ParamRef {
	var refs []ParamRef
	identChar := func(c byte) bool {
		return c == '_' || c == '$' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= 0x80
	}
	for i := 0; i < len(q); {
		c := q[i]
		switch {
		case c == '\'':
			escapes := i > 0 && (q[i-1] == 'e' || q[i-1] == 'E') && (i < 2 || !identChar(q[i-2]))
			i++
			for i < len(q) {
				if escapes && q[i] == '\\' {
					i += 2
					continue
				}
				if q[i] == '\'' {
					if i+1 < len(q) && q[i+1] == '\'' {
						i += 2
						continue
					}
					break
				}
				i++
			}
			i++
		case c == '"':
			i++
			for i < len(q) && q[i] != '"' {
				i++
			}
			i++
		case c == '-' && i+1 < len(q) && q[i+1] == '-':
			for i < len(q) && q[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < len(q) && q[i+1] == '*':
			depth := 0
			for i < len(q) {
				if q[i] == '/' && i+1 < len(q) && q[i+1] == '*' {
					depth++
					i += 2
				} else if q[i] == '*' && i+1 < len(q) && q[i+1] == '/' {
					depth--
					i += 2
					if depth == 0 {
						break
					}
				} else {
					i++
				}
			}
		case c == '$' && (i == 0 || !identChar(q[i-1])):
			j := i + 1
			for j < len(q) && q[j] >= '0' && q[j] <= '9' {
				j++
			}
			if j > i+1 {
				n, _ := strconv.Atoi(q[i+1 : j])
				refs = append(refs, ParamRef{Start: i, End: j, N: n})
				i = j
				continue
			}
			// dollar-quoted string: $tag$ ... $tag$
			k := i + 1
			for k < len(q) && q[k] != '$' && identChar(q[k]) {
				k++
			}
			if k < len(q) && q[k] == '$' {
				tag := q[i : k+1]
				if e := strings.Index(q[k+1:], tag); e >= 0 {
					i = k + 1 + e + len(tag)
					continue
				}
				i = len(q)
				continue
			}
			i++
		case identChar(c):
			for i < len(q) && identChar(q[i]) {
				i++
			}
		default:
			i++
		}
	}
	return refs
}

// SubstituteParams replaces each $n with the SQL text lits[n-1].
func SubstituteParams(q string, refs []ParamRef, lits []string) (string, error) {
	var sb strings.Builder
	last := 0
	for _, r := range refs {
		if r.N < 1 || r.N > len(lits) {
			return "", fmt.Errorf("there is no parameter $%d", r.N)
		}
		sb.WriteString(q[last:r.Start])
		sb.WriteString(lits[r.N-1])
		last = r.End
	}
	sb.WriteString(q[last:])
	return sb.String(), nil
}

// DefaultName is the output column name PostgreSQL gives an unaliased
// select-list expression: the column or function name, the cast's
// operand (or type), "case", "exists", or "?column?".
func DefaultName(n *Node) string {
	switch n.Kind {
	case NCol:
		return n.Name
	case NFunc:
		if n.Name != "" && !strings.HasPrefix(n.Name, "rsf_") {
			return n.Name
		}
	case NCast:
		if len(n.Args) == 1 {
			if s := DefaultName(n.Args[0]); s != "?column?" {
				return s
			}
		}
		if n.TypeName != "" {
			return strings.ToLower(n.TypeName)
		}
	case NCase:
		return "case"
	case NExists:
		return "exists"
	case NSubquery:
		if n.Sub != nil && len(n.Sub.Items) > 0 && !n.Sub.Items[0].Star {
			if a := n.Sub.Items[0].Alias; a != "" {
				return a
			}
			return DefaultName(n.Sub.Items[0].Expr)
		}
	}
	return "?column?"
}
