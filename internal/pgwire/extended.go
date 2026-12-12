package pgwire

import (
	"fmt"

	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// prepared is a statement created by Parse.
type prepared struct {
	text string
	refs []sql.ParamRef
	oids []uint32 // one per parameter; 0 = unspecified
	// tmpl is the statement with every parameter replaced by NULL (nil for
	// an empty query); it serves Describe before any Bind.
	tmpl sql.Stmt
	// cols is the result shape of a SELECT, found when it is parsed.
	cols []types.Column
}

// portal is a bound statement created by Bind.
type portal struct {
	stmt    sql.Stmt // nil for an empty query
	formats []int16
	ran     bool
	res     *types.Result
	pos     int
}

func (c *conn) parse(body []byte) error {
	m := buf{b: body}
	name := m.string()
	text := m.string()
	n := int(m.int16())
	oids := make([]uint32, 0, max(n, 0))
	for i := 0; i < n; i++ {
		oids = append(oids, uint32(m.int32()))
	}
	if m.err != nil {
		return c.protocolError("malformed Parse message")
	}
	if _, ok := c.stmts[name]; ok && name != "" {
		c.extendedError(&pgError{Code: "42P05", Msg: fmt.Sprintf("prepared statement %q already exists", name)})
		return nil
	}
	p := &prepared{text: text, refs: sql.ScanParams(text), oids: oids}
	for _, r := range p.refs {
		for r.N > len(p.oids) {
			p.oids = append(p.oids, oidUnknown)
		}
	}
	nulls := make([]string, len(p.oids))
	for i, o := range p.oids {
		nulls[i] = nullLiteral(o)
	}
	q, err := sql.SubstituteParams(text, p.refs, nulls)
	if err != nil {
		c.extendedError(err)
		return nil
	}
	stmts, err := sql.ParseMulti(q)
	if err != nil {
		c.extendedError(err)
		return nil
	}
	if len(stmts) > 1 {
		c.extendedError(&pgError{Code: "42601", Msg: "cannot insert multiple commands into a prepared statement"})
		return nil
	}
	if len(stmts) == 1 {
		p.tmpl = stmts[0]
	}
	if sel, ok := p.tmpl.(*sql.Select); ok {
		// Like PostgreSQL, report unknown tables and columns at Parse.
		if p.cols, err = c.sess.DescribeSelect(c.ctx(), sel); err != nil {
			c.extendedError(err)
			return nil
		}
	}
	c.stmts[name] = p
	c.w.simple('1')
	return nil
}

func (c *conn) bind(body []byte) error {
	m := buf{b: body}
	pname := m.string()
	sname := m.string()
	nf := int(m.int16())
	pformats := make([]int16, 0, max(nf, 0))
	for i := 0; i < nf; i++ {
		pformats = append(pformats, m.int16())
	}
	np := int(m.int16())
	vals := make([][]byte, 0, max(np, 0))
	for i := 0; i < np; i++ {
		l := m.int32()
		if l < 0 {
			vals = append(vals, nil)
			continue
		}
		b := m.bytes(int(l))
		if b == nil {
			b = []byte{}
		}
		vals = append(vals, b)
	}
	nr := int(m.int16())
	rformats := make([]int16, 0, max(nr, 0))
	for i := 0; i < nr; i++ {
		rformats = append(rformats, m.int16())
	}
	if m.err != nil {
		return c.protocolError("malformed Bind message")
	}
	p, ok := c.stmts[sname]
	if !ok {
		c.extendedError(&pgError{Code: "26000", Msg: fmt.Sprintf("prepared statement %q does not exist", sname)})
		return nil
	}
	if _, ok := c.portals[pname]; ok && pname != "" {
		c.extendedError(&pgError{Code: "42P03", Msg: fmt.Sprintf("portal %q already exists", pname)})
		return nil
	}
	if np != len(p.oids) {
		c.extendedError(&pgError{Code: errProtocol, Msg: fmt.Sprintf("bind message supplies %d parameters, but prepared statement %q requires %d", np, sname, len(p.oids))})
		return nil
	}
	if nf > 1 && nf != np {
		c.extendedError(&pgError{Code: errProtocol, Msg: fmt.Sprintf("bind message has %d parameter formats but %d parameters", nf, np)})
		return nil
	}
	lits := make([]string, np)
	for i, v := range vals {
		lit, err := paramLiteral(p.oids[i], formatFor(pformats, i), v)
		if err != nil {
			c.extendedError(err)
			return nil
		}
		lits[i] = lit
	}
	pt := &portal{formats: rformats}
	if p.tmpl != nil {
		q, err := sql.SubstituteParams(p.text, p.refs, lits)
		if err != nil {
			c.extendedError(err)
			return nil
		}
		stmts, err := sql.ParseMulti(q)
		if err != nil {
			c.extendedError(err)
			return nil
		}
		if len(stmts) == 1 {
			pt.stmt = stmts[0]
		}
	}
	c.portals[pname] = pt
	c.w.simple('2')
	return nil
}

func (c *conn) describe(body []byte) error {
	m := buf{b: body}
	kind := m.byte()
	name := m.string()
	if m.err != nil {
		return c.protocolError("malformed Describe message")
	}
	switch kind {
	case 'S':
		p, ok := c.stmts[name]
		if !ok {
			c.extendedError(&pgError{Code: "26000", Msg: fmt.Sprintf("prepared statement %q does not exist", name)})
			return nil
		}
		c.w.start('t')
		c.w.int16(int16(len(p.oids)))
		for _, o := range p.oids {
			c.w.int32(int32(o))
		}
		c.w.end()
		var cols []types.Column
		switch st := p.tmpl.(type) {
		case *sql.Select:
			cols = p.cols
		case *sql.Show, *sql.Explain:
			r, err := c.run(st)
			if err != nil {
				c.extendedError(err)
				return nil
			}
			cols = r.Columns
		default:
			c.w.simple('n')
			return nil
		}
		c.rowDescription(cols, nil)
	case 'P':
		pt, ok := c.portals[name]
		if !ok {
			c.extendedError(&pgError{Code: "34000", Msg: fmt.Sprintf("portal %q does not exist", name)})
			return nil
		}
		if pt.stmt == nil || !engine.ReturnsRows(pt.stmt) {
			c.w.simple('n')
			return nil
		}
		if !c.runPortal(pt) {
			return nil
		}
		if pt.res.Columns == nil && pt.res.Message != "" {
			c.w.simple('n')
			return nil
		}
		c.rowDescription(pt.res.Columns, pt.formats)
	default:
		return c.protocolError(fmt.Sprintf("invalid Describe kind %q", kind))
	}
	return nil
}

// runPortal executes a portal's statement once; it reports false after
// sending an error.
func (c *conn) runPortal(pt *portal) bool {
	if pt.ran {
		return true
	}
	pt.ran = true
	r, err := c.run(pt.stmt)
	if err != nil {
		c.extendedError(err)
		return false
	}
	if r == nil {
		r = &types.Result{}
	}
	pt.res = r
	return true
}

func (c *conn) execute(body []byte) error {
	m := buf{b: body}
	name := m.string()
	maxRows := int(m.int32())
	if m.err != nil {
		return c.protocolError("malformed Execute message")
	}
	pt, ok := c.portals[name]
	if !ok {
		c.extendedError(&pgError{Code: "34000", Msg: fmt.Sprintf("portal %q does not exist", name)})
		return nil
	}
	if pt.stmt == nil {
		c.w.simple('I')
		return nil
	}
	if !pt.ran && !c.runPortal(pt) {
		return nil
	}
	if pt.res == nil {
		// an earlier run of this portal failed
		c.extendedError(&pgError{Code: "34000", Msg: fmt.Sprintf("portal %q cannot be run", name)})
		return nil
	}
	r := pt.res
	if r.Columns != nil || (engine.ReturnsRows(pt.stmt) && r.Message == "") {
		end := len(r.Rows)
		if maxRows > 0 && pt.pos+maxRows < end {
			end = pt.pos + maxRows
		}
		for _, row := range r.Rows[pt.pos:end] {
			c.dataRow(r.Columns, row, pt.formats)
		}
		sent := end - pt.pos
		pt.pos = end
		if end < len(r.Rows) {
			c.w.simple('s')
			return nil
		}
		c.commandComplete(pt.stmt, r, sent)
	} else {
		c.commandComplete(pt.stmt, r, 0)
	}
	c.reportChanges()
	return nil
}

func (c *conn) closeMsg(body []byte) error {
	m := buf{b: body}
	kind := m.byte()
	name := m.string()
	if m.err != nil {
		return c.protocolError("malformed Close message")
	}
	switch kind {
	case 'S':
		delete(c.stmts, name)
	case 'P':
		delete(c.portals, name)
	default:
		return c.protocolError(fmt.Sprintf("invalid Close kind %q", kind))
	}
	c.w.simple('3')
	return nil
}
