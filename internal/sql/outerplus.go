package sql

import (
	"fmt"
	"strings"
)

// Oracle-style outer joins: WHERE a.x = b.y(+) makes b the optional side
// of a LEFT JOIN. The prelexer marks b.y(+) as __rsf_outer(b.y); here the
// WHERE conjuncts with a marker move into the ON clause of the optional
// table, which becomes a LEFT JOIN placed after the tables it refers to.

const outerMarker = "__rsf_outer"

func hasOuterMarker(n *Node) bool {
	found := false
	n.Walk(func(x *Node) {
		if x.Kind == NFunc && x.Name == outerMarker {
			found = true
		}
	})
	return found
}

func stripOuter(n *Node) *Node {
	if n == nil {
		return nil
	}
	if n.Kind == NFunc && n.Name == outerMarker && len(n.Args) == 1 {
		return n.Args[0]
	}
	if len(n.Args) == 0 {
		return n
	}
	c := *n
	c.Args = make([]*Node, len(n.Args))
	for i, a := range n.Args {
		c.Args[i] = stripOuter(a)
	}
	return &c
}

func conjuncts(n *Node) []*Node {
	if n == nil {
		return nil
	}
	if n.Kind == NBin && n.Op == "AND" {
		return append(conjuncts(n.Args[0]), conjuncts(n.Args[1])...)
	}
	return []*Node{n}
}

func andAll(ns []*Node) *Node {
	var out *Node
	for _, n := range ns {
		if out == nil {
			out = n
		} else {
			out = &Node{Kind: NBin, Op: "AND", Args: []*Node{out, n}}
		}
	}
	return out
}

func fromName(f FromItem) string {
	if f.Alias != "" {
		return strings.ToLower(f.Alias)
	}
	n := strings.ToLower(f.Table)
	if i := strings.LastIndex(n, "."); i >= 0 {
		n = n[i+1:]
	}
	return n
}

func outerPlus(sel *Select) error {
	if sel.Where == nil || !hasOuterMarker(sel.Where) {
		return nil
	}
	index := map[string]int{}
	for i, f := range sel.From {
		if i > 0 && f.Join != "" {
			return fmt.Errorf("(+) outer joins cannot be combined with JOIN syntax")
		}
		index[fromName(f)] = i
	}
	var keep []*Node
	on := map[int][]*Node{}
	deps := map[int]map[int]bool{}
	for _, c := range conjuncts(sel.Where) {
		if !hasOuterMarker(c) {
			keep = append(keep, c)
			continue
		}
		opt, others := -1, map[int]bool{}
		var err error
		c.Walk(func(x *Node) {
			if x.Kind == NFunc && x.Name == outerMarker && len(x.Args) == 1 && x.Args[0].Kind == NCol {
				i, ok := index[strings.ToLower(x.Args[0].Table)]
				if !ok {
					err = fmt.Errorf("(+) needs a column qualified by its table")
				} else if opt >= 0 && opt != i {
					err = fmt.Errorf("(+) refers to more than one table in one condition")
				}
				opt = i
			}
		})
		if err != nil {
			return err
		}
		s := stripOuter(c)
		s.Walk(func(x *Node) {
			if x.Kind == NCol && x.Table != "" {
				if i, ok := index[strings.ToLower(x.Table)]; ok && i != opt {
					others[i] = true
				}
			}
		})
		if opt < 0 {
			return fmt.Errorf("(+) must follow a column")
		}
		on[opt] = append(on[opt], s)
		if deps[opt] == nil {
			deps[opt] = map[int]bool{}
		}
		for o := range others {
			deps[opt][o] = true
		}
	}
	// Order: plain tables first (in their order), then each optional table
	// after the tables its conditions refer to.
	var order []int
	placed := map[int]bool{}
	for i := range sel.From {
		if on[i] == nil {
			order, placed[i] = append(order, i), true
		}
	}
	for len(order) < len(sel.From) {
		progress := false
		for i := range sel.From {
			if placed[i] {
				continue
			}
			ready := true
			for d := range deps[i] {
				ready = ready && placed[d]
			}
			if ready {
				order, placed[i], progress = append(order, i), true, true
			}
		}
		if !progress {
			return fmt.Errorf("(+) outer joins form a cycle")
		}
	}
	from := make([]FromItem, 0, len(sel.From))
	for k, i := range order {
		f := sel.From[i]
		switch {
		case on[i] != nil:
			f.Join, f.On = "left", andAll(on[i])
			if k == 0 {
				return fmt.Errorf("(+) marks every table as optional")
			}
		default:
			f.Join, f.On = "", nil // comma join
		}
		from = append(from, f)
	}
	sel.From, sel.Where = from, andAll(keep)
	return nil
}
