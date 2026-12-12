package plan

import (
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// SessionFuncs is implemented by resolvers that bind session-dependent
// functions (CURRENT_USER, CURRENT_SETTING, HAS_TABLE_PRIVILEGE, ...).
// handled is false for other functions.
type SessionFuncs interface {
	SessionFunc(name string, args []*expr.Expr) (e *expr.Expr, handled bool, err error)
}

// SliceCol is the scan column position of the SLICE_NUM() pseudo-column:
// the slice (bucket) that stores the row.
const SliceCol = 1 << 30

// sliceNum binds SLICE_NUM() to the slice pseudo-column of the first
// stored table in scope; without one it is NULL, as on the leader node.
func (b *builder) sliceNum() *expr.Expr {
	for ri, r := range b.rels {
		if r.m == nil || r.m.Virtual || r.domain || r.m.External != nil {
			continue
		}
		id, ok := r.ids[SliceCol]
		if !ok {
			id = b.newID(r.alias+".slice_num()", types.Int64, ri, SliceCol)
			r.ids[SliceCol] = id
		}
		return b.col(id)
	}
	return expr.Const(types.NullValue(types.Int64))
}
