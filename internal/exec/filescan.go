package exec

import (
	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/format"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// ScanFile reads every live row of one data file, RowGroup by RowGroup,
// and calls fn with all columns and Sel = the rows matching pred (all live
// rows when pred is nil). offset is the file row number of the RowGroup's
// first row. Used by DELETE, UPDATE, VACUUM and ANALYZE.
func ScanFile(cat *catalog.Service, objs storage.ObjectStore, m *catalog.Manifest, f catalog.DataFile,
	pred *expr.Expr, fn func(offset int, b *vector.Batch) error) error {
	opts := format.Options{}
	if m.External != nil {
		opts.Header = m.External.Header
	}
	opts.FieldIDs = f.FieldIDs
	r, err := format.Open(objs, f.Key, f.Format, &m.Schema, opts)
	if err != nil {
		return err
	}
	defer r.Close()
	dv, err := cat.LoadDV(f)
	if err != nil {
		return err
	}
	if dv == nil && len(f.LakeDeletes) > 0 {
		total := 0
		for rg := 0; rg < r.NumRowGroups(); rg++ {
			total += r.RowGroupRows(rg)
		}
		dv = catalog.DVFromPositions(total, f.LakeDeletes)
	}
	off := 0
	for rg := 0; rg < r.NumRowGroups(); rg++ {
		n := r.RowGroupRows(rg)
		b := &vector.Batch{N: n, Vecs: make([]*vector.Vector, len(m.Schema.Cols))}
		for c := range m.Schema.Cols {
			if b.Vecs[c], err = r.ReadColumn(rg, c); err != nil {
				return err
			}
		}
		if dv != nil {
			sel := make([]int32, 0, n)
			for i := 0; i < n; i++ {
				if !dv.Deleted(off + i) {
					sel = append(sel, int32(i))
				}
			}
			b.Sel = sel
		}
		if pred != nil {
			expr.Filter(pred, b)
		}
		if b.Count() > 0 {
			if err := fn(off, b); err != nil {
				return err
			}
		}
		off += n
	}
	return nil
}
