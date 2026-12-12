package types

import (
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// DECIMAL / NUMERIC(p,s) values are exact: the unscaled integer (the value
// times 10^s) is a signed 128-bit number, as in Redshift. A decimal type
// carries its precision and scale (Decimal(p, s)); its values are stored
// like strings, as the 32 hexadecimal digits of the 128-bit two's
// complement with the sign bit flipped. That text is fixed-width and sorts
// bytewise in numeric order, so the string kernels (compare, sort, hash,
// min/max, storage) work on decimals of one type unchanged; operands of
// different scales are cast to a common type first.

// MaxDecimalPrecision is Redshift's largest NUMERIC precision.
const MaxDecimalPrecision = 38

const decimalTag Type = 0x1000

// Decimal returns the type NUMERIC(p, s).
func Decimal(p, s int) Type {
	p = min(max(p, 1), MaxDecimalPrecision)
	s = min(max(s, 0), p)
	return decimalTag | Type(p)<<6 | Type(s)
}

// IsDecimal reports whether t is a NUMERIC(p, s) type.
func (t Type) IsDecimal() bool { return t&0xf000 == decimalTag }

// Prec is a decimal type's precision.
func (t Type) Prec() int { return int(t>>6) & 0x3f }

// Scale is a decimal type's scale.
func (t Type) Scale() int { return int(t) & 0x3f }

var (
	pow10   [MaxDecimalPrecision + 2]*big.Int
	minI128 = new(big.Int).Lsh(big.NewInt(-1), 127)
	maxI128 = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1))
	two128  = new(big.Int).Lsh(big.NewInt(1), 128)
)

func init() {
	pow10[0] = big.NewInt(1)
	for i := 1; i < len(pow10); i++ {
		pow10[i] = new(big.Int).Mul(pow10[i-1], big.NewInt(10))
	}
}

// Pow10 returns 10^n (n <= 39), shared: do not modify it.
func Pow10(n int) *big.Int { return pow10[n] }

// ErrNumericOverflow is Redshift's error for a value that does not fit
// its NUMERIC precision.
var ErrNumericOverflow = fmt.Errorf("Numeric data overflow (result precision)")

// EncodeDecimal encodes an unscaled 128-bit integer.
func EncodeDecimal(x *big.Int) string {
	u := x
	if x.Sign() < 0 {
		u = new(big.Int).Add(x, two128)
	}
	var b [16]byte
	u.FillBytes(b[:])
	b[0] ^= 0x80
	return hex.EncodeToString(b[:])
}

// EncodeDecimal64 encodes an unscaled integer that fits in 64 bits.
func EncodeDecimal64(i int64) string {
	var b [16]byte
	if i < 0 {
		for k := 0; k < 8; k++ {
			b[k] = 0xff
		}
	}
	u := uint64(i)
	for k := 15; k >= 8; k-- {
		b[k] = byte(u)
		u >>= 8
	}
	b[0] ^= 0x80
	return hex.EncodeToString(b[:])
}

// DecodeDecimal returns the unscaled integer of an encoded decimal.
func DecodeDecimal(s string) *big.Int {
	if i, ok := DecodeDecimal64(s); ok {
		return big.NewInt(i)
	}
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 16 {
		return new(big.Int)
	}
	neg := b[0]&0x80 == 0
	b[0] ^= 0x80
	x := new(big.Int).SetBytes(b)
	if neg {
		x.Sub(x, two128)
	}
	return x
}

// DecodeDecimal64 decodes an unscaled integer that fits in 64 bits.
func DecodeDecimal64(s string) (int64, bool) {
	if len(s) != 32 {
		return 0, false
	}
	hi := s[:16]
	var neg bool
	switch hi {
	case "8000000000000000":
	case "7fffffffffffffff":
		neg = true
	default:
		return 0, false
	}
	u, err := strconv.ParseUint(s[16:], 16, 64)
	if err != nil {
		return 0, false
	}
	i := int64(u)
	if (i < 0) != neg {
		return 0, false
	}
	return i, true
}

// DecimalValue makes a value of decimal type t from its unscaled integer,
// checking the precision.
func DecimalValue(t Type, x *big.Int) (Value, error) {
	if x.CmpAbs(pow10[t.Prec()]) >= 0 {
		return Value{}, ErrNumericOverflow
	}
	return Value{Type: t, S: EncodeDecimal(x)}, nil
}

// DecimalValue64 makes a value of decimal type t from an unscaled int64.
func DecimalValue64(t Type, i int64) (Value, error) {
	if p := t.Prec(); p < 19 {
		if lim := pow10[p].Int64(); i >= lim || i <= -lim {
			return Value{}, ErrNumericOverflow
		}
	}
	return Value{Type: t, S: EncodeDecimal64(i)}, nil
}

// RuntimeError is a query error raised while evaluating an expression.
// Evaluation panics with it; the executor turns the panic into an error.
type RuntimeError string

func (e RuntimeError) Error() string { return string(e) }

// MustDecimal is DecimalValue that panics on overflow (with the error, for
// the executors' runtime-error recovery).
func MustDecimal(t Type, x *big.Int) Value {
	v, err := DecimalValue(t, x)
	if err != nil {
		panic(RuntimeError(err.Error()))
	}
	return v
}

// Unscaled returns a decimal value's unscaled integer.
func (v Value) Unscaled() *big.Int { return DecodeDecimal(v.S) }

// Rescale changes the scale of an unscaled integer, rounding half away
// from zero.
func Rescale(x *big.Int, from, to int) *big.Int {
	switch {
	case to == from:
		return x
	case to > from:
		return new(big.Int).Mul(x, pow10[to-from])
	}
	return DivRound(x, pow10[from-to])
}

// DivRound divides, rounding half away from zero.
func DivRound(x, y *big.Int) *big.Int {
	q, r := new(big.Int).QuoRem(x, y, new(big.Int))
	if r.Sign() == 0 {
		return q
	}
	r2 := new(big.Int).Abs(r)
	r2.Lsh(r2, 1)
	if r2.CmpAbs(y) >= 0 {
		if (x.Sign() < 0) != (y.Sign() < 0) {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	return q
}

// FormatDecimal renders an unscaled integer with scale digits.
func FormatDecimal(x *big.Int, scale int) string {
	s := x.String()
	if scale == 0 {
		return s
	}
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	if len(s) <= scale {
		s = strings.Repeat("0", scale-len(s)+1) + s
	}
	s = s[:len(s)-scale] + "." + s[len(s)-scale:]
	if neg {
		s = "-" + s
	}
	return s
}

// ParseDecimalText parses decimal text (digits, optional sign, point and
// exponent) to its unscaled integer at scale, rounding half away from
// zero.
func ParseDecimalText(s string, scale int) (*big.Int, error) {
	t := strings.TrimSpace(s)
	r, ok := new(big.Rat).SetString(t)
	if !ok || strings.ContainsAny(t, "/") || strings.HasPrefix(strings.ToLower(strings.TrimLeft(t, "+-")), "0x") {
		return nil, fmt.Errorf("invalid input syntax for type numeric: %q", s)
	}
	r.Mul(r, new(big.Rat).SetInt(pow10[min(scale, len(pow10)-1)]))
	return DivRound(r.Num(), r.Denom()), nil
}

// DecimalLiteralType is the type Redshift gives a numeric literal: its
// digit count and digits after the point.
func DecimalLiteralType(s string) Type {
	s = strings.TrimLeft(strings.TrimSpace(s), "+-")
	intPart, frac, _ := strings.Cut(s, ".")
	intPart = strings.TrimLeft(intPart, "0")
	p := len(intPart) + len(frac)
	return Decimal(max(p, 1), len(frac))
}

// DecimalFloat converts a decimal value to float64.
func DecimalFloat(v Value) float64 {
	if i, ok := DecodeDecimal64(v.S); ok {
		return float64(i) / math.Pow10(v.Type.Scale())
	}
	f, _ := new(big.Rat).SetFrac(DecodeDecimal(v.S), pow10[v.Type.Scale()]).Float64()
	return f
}

// castDecimal converts v to decimal type t.
func castDecimal(v Value, t Type) (Value, error) {
	s := t.Scale()
	switch {
	case v.Type.IsDecimal():
		if v.Type.Scale() == s && v.Type.Prec() <= t.Prec() {
			return Value{Type: t, S: v.S}, nil
		}
		return DecimalValue(t, Rescale(DecodeDecimal(v.S), v.Type.Scale(), s))
	case v.Type == Int64 || v.Type == Bool:
		if s == 0 {
			return DecimalValue64(t, v.I)
		}
		return DecimalValue(t, new(big.Int).Mul(big.NewInt(v.I), pow10[s]))
	case v.Type == Float64:
		if math.IsNaN(v.F) || math.IsInf(v.F, 0) {
			return Value{}, fmt.Errorf("cannot convert %v to numeric", v.F)
		}
		x, err := ParseDecimalText(strconv.FormatFloat(v.F, 'g', -1, 64), s)
		if err != nil {
			return Value{}, err
		}
		return DecimalValue(t, x)
	case v.Type == String:
		x, err := ParseDecimalText(v.S, s)
		if err != nil {
			return Value{}, err
		}
		return DecimalValue(t, x)
	}
	return Value{}, fmt.Errorf("cannot cast %v to %v", v.Type, t)
}

// castFromDecimal converts a decimal value to a non-decimal type.
func castFromDecimal(v Value, t Type) (Value, error) {
	switch t {
	case Float64:
		return FloatValue(DecimalFloat(v)), nil
	case Int64:
		x := Rescale(DecodeDecimal(v.S), v.Type.Scale(), 0)
		if !x.IsInt64() {
			return Value{}, fmt.Errorf("bigint out of range")
		}
		return IntValue(x.Int64()), nil
	case Bool:
		return BoolValue(DecodeDecimal(v.S).Sign() != 0), nil
	case String:
		return StringValue(v.String()), nil
	case Super:
		return SuperValue(v.String()), nil
	}
	return Value{}, fmt.Errorf("cannot cast %v to %v", v.Type, t)
}

// CompareDecimal orders two numbers at least one of which is a decimal
// (the other a decimal or an integer; floats compare as floats).
func CompareDecimal(a, b Value) int {
	if a.Type == Float64 || b.Type == Float64 {
		return CmpFloat(a.AsFloat(), b.AsFloat())
	}
	if a.Type == b.Type {
		return strings.Compare(a.S, b.S)
	}
	sa, sb := 0, 0
	if a.Type.IsDecimal() {
		sa = a.Type.Scale()
	}
	if b.Type.IsDecimal() {
		sb = b.Type.Scale()
	}
	x, y := decimalInt(a), decimalInt(b)
	s := max(sa, sb)
	return Rescale(x, sa, s).Cmp(Rescale(y, sb, s))
}

func decimalInt(v Value) *big.Int {
	if v.Type.IsDecimal() {
		return DecodeDecimal(v.S)
	}
	if v.Type.Phys() == String {
		x, err := ParseDecimalText(v.S, 0)
		if err == nil {
			return x
		}
		return new(big.Int)
	}
	return big.NewInt(v.I)
}

// DecimalCommon is the type two numbers combine to for comparison, UNION
// or CASE: enough integer digits and scale for both, at most 38 digits.
func DecimalCommon(a, b Type) Type {
	ip := func(t Type) (int, int) {
		if t.IsDecimal() {
			return t.Prec() - t.Scale(), t.Scale()
		}
		return 19, 0 // bigint
	}
	ai, as := ip(a)
	bi, bs := ip(b)
	s := max(as, bs)
	return Decimal(min(max(ai, bi)+s, MaxDecimalPrecision), s)
}

// DecimalArith is the result type of a decimal arithmetic operator, by
// Redshift's rules (an integer operand counts as NUMERIC(19,0)). Addition
// and subtraction: scale max(s1,s2), precision max(p1-s1,p2-s2)+1+scale.
// Multiplication: scale s1+s2, precision p1+p2+1. Division: scale
// max(4, s1+p2-s2+1), precision p1-s1+s2+scale. Modulo: scale max(s1,s2),
// precision min(p1-s1,p2-s2)+scale. The precision is capped at 38 digits
// (the scale shrinks to keep the integer digits).
func DecimalArith(op byte, a, b Type) Type {
	ps := func(t Type) (int, int) {
		if t.IsDecimal() {
			return t.Prec(), t.Scale()
		}
		return 19, 0
	}
	p1, s1 := ps(a)
	p2, s2 := ps(b)
	var p, s int
	switch op {
	case '+', '-':
		s = max(s1, s2)
		p = max(p1-s1, p2-s2) + 1 + s
	case '*':
		s = s1 + s2
		p = p1 + p2 + 1
	case '/':
		s = max(4, s1+p2-s2+1)
		p = p1 - s1 + s2 + s
	default:
		s = max(s1, s2)
		p = min(p1-s1, p2-s2) + s
	}
	if p > MaxDecimalPrecision {
		ints := p - s
		p = MaxDecimalPrecision
		s = max(min(s, p-ints), 0)
		if op == '/' {
			s = max(s, min(6, s1+s2+4))
		}
	}
	return Decimal(p, s)
}

// DecimalOp evaluates a decimal arithmetic operator; t is its result type
// (from DecimalArith). Division by zero is an error, as in Redshift.
func DecimalOp(op byte, t Type, a, b Value) (Value, error) {
	sa, sb := 0, 0
	if a.Type.IsDecimal() {
		sa = a.Type.Scale()
	}
	if b.Type.IsDecimal() {
		sb = b.Type.Scale()
	}
	s := t.Scale()
	// fast path: both unscaled values fit in 64 bits
	if xa, ok := decimal64(a); ok {
		if xb, ok := decimal64(b); ok {
			if v, ok := decimalOp64(op, t, xa, sa, xb, sb); ok {
				return v, nil
			}
		}
	}
	x, y := decimalInt(a), decimalInt(b)
	var r *big.Int
	switch op {
	case '+', '-':
		m := max(sa, sb)
		x, y = Rescale(x, sa, m), Rescale(y, sb, m)
		if op == '+' {
			r = new(big.Int).Add(x, y)
		} else {
			r = new(big.Int).Sub(x, y)
		}
		r = Rescale(r, m, s)
	case '*':
		r = Rescale(new(big.Int).Mul(x, y), sa+sb, s)
	case '/':
		if y.Sign() == 0 {
			return Value{}, fmt.Errorf("division by zero")
		}
		// x/10^sa / (y/10^sb) * 10^s = x * 10^(s+sb-sa) / y
		num := new(big.Int).Set(x)
		den := new(big.Int).Set(y)
		if e := s + sb - sa; e >= 0 {
			num.Mul(num, bigPow10(e))
		} else {
			den.Mul(den, bigPow10(-e))
		}
		r = DivRound(num, den)
	default: // %
		if y.Sign() == 0 {
			return Value{}, fmt.Errorf("division by zero")
		}
		m := max(sa, sb)
		x, y = Rescale(x, sa, m), Rescale(y, sb, m)
		r = Rescale(new(big.Int).Rem(x, y), m, s)
	}
	return DecimalValue(t, r)
}

func bigPow10(n int) *big.Int {
	if n < len(pow10) {
		return pow10[n]
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

func decimal64(v Value) (int64, bool) {
	if v.Type.IsDecimal() {
		return DecodeDecimal64(v.S)
	}
	if v.Type == Int64 || v.Type == Bool {
		return v.I, true
	}
	return 0, false
}

var p64 = func() (p [19]int64) {
	p[0] = 1
	for i := 1; i < 19; i++ {
		p[i] = p[i-1] * 10
	}
	return
}()

// decimalOp64 handles + - * on 64-bit operands without overflow.
func decimalOp64(op byte, t Type, x int64, sx int, y int64, sy int) (Value, bool) {
	s := t.Scale()
	var r int64
	switch op {
	case '+', '-':
		m := max(sx, sy)
		if m != s {
			return Value{}, false
		}
		var ok bool
		if x, ok = mul64(x, p64[m-sx]); !ok {
			return Value{}, false
		}
		if y, ok = mul64(y, p64[m-sy]); !ok {
			return Value{}, false
		}
		if op == '-' {
			if y == math.MinInt64 {
				return Value{}, false
			}
			y = -y
		}
		r = x + y
		if (x > 0 && y > 0 && r < 0) || (x < 0 && y < 0 && r >= 0) {
			return Value{}, false
		}
	case '*':
		if sx+sy != s {
			return Value{}, false
		}
		var ok bool
		if r, ok = mul64(x, y); !ok {
			return Value{}, false
		}
	default:
		return Value{}, false
	}
	v, err := DecimalValue64(t, r)
	return v, err == nil
}

func mul64(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	c := a * b
	if c/b != a || (a == -1 && b == math.MinInt64) || (b == -1 && a == math.MinInt64) {
		return 0, false
	}
	return c, true
}

// DecimalNeg negates a decimal value.
func DecimalNeg(v Value) Value {
	if i, ok := DecodeDecimal64(v.S); ok && i != math.MinInt64 {
		return Value{Type: v.Type, S: EncodeDecimal64(-i)}
	}
	return Value{Type: v.Type, S: EncodeDecimal(new(big.Int).Neg(DecodeDecimal(v.S)))}
}

// DecimalSign returns -1, 0 or 1.
func DecimalSign(v Value) int {
	if i, ok := DecodeDecimal64(v.S); ok {
		return CmpInt(i, 0)
	}
	return DecodeDecimal(v.S).Sign()
}

// DecimalRound rounds (or truncates) a decimal value to n digits after the
// point (n may be negative), keeping its type.
func DecimalRound(v Value, n int, trunc bool) Value {
	s := v.Type.Scale()
	if n >= s {
		return v
	}
	x := DecodeDecimal(v.S)
	f := bigPow10(s - n)
	var q *big.Int
	if trunc {
		q = new(big.Int).Quo(x, f)
	} else {
		q = DivRound(x, f)
	}
	return MustDecimal(v.Type, q.Mul(q, f))
}

// DecimalFloor returns floor (or ceiling) as an unscaled value of the same
// scale.
func DecimalFloor(v Value, ceil bool) Value {
	s := v.Type.Scale()
	if s == 0 {
		return v
	}
	x := DecodeDecimal(v.S)
	f := pow10[s]
	q, r := new(big.Int).QuoRem(x, f, new(big.Int))
	if r.Sign() < 0 && !ceil {
		q.Sub(q, big.NewInt(1))
	}
	if r.Sign() > 0 && ceil {
		q.Add(q, big.NewInt(1))
	}
	return MustDecimal(v.Type, q.Mul(q, f))
}

// NumberLiteral types a numeric literal as Redshift does: an integer is
// BIGINT, a literal with a decimal point NUMERIC(p,s) of its digits, one
// with an exponent (or over 38 digits) DOUBLE PRECISION.
func NumberLiteral(s string) (Value, error) {
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return IntValue(i), nil
	}
	if !strings.ContainsAny(s, "eE") {
		t := DecimalLiteralType(s)
		digits := strings.TrimLeft(strings.TrimLeft(s, "+-"), "0.")
		if len(strings.ReplaceAll(digits, ".", "")) <= MaxDecimalPrecision && t.Prec() <= MaxDecimalPrecision {
			if v, err := castDecimal(StringValue(s), t); err == nil {
				return v, nil
			}
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil && !strings.Contains(err.Error(), "range") {
		return Value{}, fmt.Errorf("bad number %s", s)
	}
	return FloatValue(f), nil
}
