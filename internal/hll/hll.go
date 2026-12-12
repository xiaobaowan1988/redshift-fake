// Package hll implements the HyperLogLog sketches behind Redshift's
// HLLSKETCH type: HLL_CREATE_SKETCH, HLL_COMBINE, HLL_CARDINALITY and the
// HLL aggregate.
//
// A sketch has 2^15 registers. Its text form follows Redshift's sparse
// JSON representation, {"logm":15,"sparse":{"indices":[...],"values":[...]}},
// listing the non-zero registers. Dense sketches written by Redshift
// ({"logm":15,"dense":"base64"}) are read too.
package hll

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"sort"
)

// LogM is the number of index bits (Redshift's default precision).
const LogM = 15

// Sketch is a set of HyperLogLog registers.
type Sketch struct {
	LogM int
	Reg  map[uint32]uint8
}

// New returns an empty sketch.
func New() *Sketch { return &Sketch{LogM: LogM, Reg: map[uint32]uint8{}} }

// hash64 is FNV-1a followed by a MurmurHash3 finalizer.
func hash64(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

// Add adds an item, given by its text form.
func (s *Sketch) Add(item string) {
	h := hash64(item)
	idx := uint32(h >> (64 - s.LogM))
	w := h<<s.LogM | 1<<(s.LogM-1) // keep a sentinel bit so rho is bounded
	rho := uint8(bits.LeadingZeros64(w) + 1)
	if rho > s.Reg[idx] {
		s.Reg[idx] = rho
	}
}

// Merge adds the registers of o (of the same precision) to s.
func (s *Sketch) Merge(o *Sketch) error {
	if o == nil {
		return nil
	}
	if o.LogM != s.LogM {
		if len(s.Reg) == 0 {
			s.LogM = o.LogM
		} else {
			return fmt.Errorf("cannot combine HLL sketches of different precision")
		}
	}
	for i, v := range o.Reg {
		if v > s.Reg[i] {
			s.Reg[i] = v
		}
	}
	return nil
}

// Cardinality is the HyperLogLog estimate of the number of distinct items,
// with linear counting for small cardinalities.
func (s *Sketch) Cardinality() int64 {
	m := float64(uint64(1) << s.LogM)
	sum := m - float64(len(s.Reg)) // zero registers contribute 2^0
	for _, v := range s.Reg {
		sum += math.Ldexp(1, -int(v))
	}
	alpha := 0.7213 / (1 + 1.079/m)
	est := alpha * m * m / sum
	if zeros := m - float64(len(s.Reg)); est <= 2.5*m && zeros > 0 {
		est = m * math.Log(m/zeros)
	}
	return int64(math.Round(est))
}

type sparseJSON struct {
	Indices []uint32 `json:"indices"`
	Values  []uint8  `json:"values"`
}

type sketchJSON struct {
	LogM   int         `json:"logm"`
	Sparse *sparseJSON `json:"sparse,omitempty"`
	Dense  string      `json:"dense,omitempty"`
}

// String is the sketch's sparse JSON form.
func (s *Sketch) String() string {
	sp := &sparseJSON{Indices: []uint32{}, Values: []uint8{}}
	for i := range s.Reg {
		sp.Indices = append(sp.Indices, i)
	}
	sort.Slice(sp.Indices, func(a, b int) bool { return sp.Indices[a] < sp.Indices[b] })
	for _, i := range sp.Indices {
		sp.Values = append(sp.Values, s.Reg[i])
	}
	b, _ := json.Marshal(sketchJSON{LogM: s.LogM, Sparse: sp})
	return string(b)
}

// Parse reads a sketch's JSON form (sparse or dense).
func Parse(text string) (*Sketch, error) {
	var j sketchJSON
	if err := json.Unmarshal([]byte(text), &j); err != nil || j.LogM <= 0 || j.LogM > 26 {
		return nil, fmt.Errorf("invalid HLLSKETCH value")
	}
	s := &Sketch{LogM: j.LogM, Reg: map[uint32]uint8{}}
	switch {
	case j.Sparse != nil:
		if len(j.Sparse.Indices) != len(j.Sparse.Values) {
			return nil, fmt.Errorf("invalid HLLSKETCH value")
		}
		for k, i := range j.Sparse.Indices {
			if v := j.Sparse.Values[k]; v > 0 {
				s.Reg[i] = v
			}
		}
	case j.Dense != "":
		b, err := base64.StdEncoding.DecodeString(j.Dense)
		if err != nil {
			return nil, fmt.Errorf("invalid HLLSKETCH value")
		}
		for i, v := range b {
			if v > 0 {
				s.Reg[uint32(i)] = v
			}
		}
	}
	return s, nil
}
