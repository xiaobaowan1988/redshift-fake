package engine

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/adler32"
	"hash/crc32"
	"io"

	lzo "github.com/rasky/go-lzo"
)

// lzop files (COPY ... LZOP, *.lzo): the lzop container around LZO1X
// compressed blocks.

var lzopMagic = []byte{0x89, 'L', 'Z', 'O', 0x00, '\r', '\n', 0x1a, '\n'}

const (
	lzopAdler32D   = 0x0001
	lzopAdler32C   = 0x0002
	lzopExtraField = 0x0040
	lzopCRC32D     = 0x0100
	lzopCRC32C     = 0x0200
	lzopFilter     = 0x0800
	lzopMaxBlock   = 64 << 20
)

type lzopReader struct {
	r      *bufio.Reader
	flags  uint32
	header bool
	buf    []byte // decompressed data not yet returned
	err    error
}

func newLzopReader(r io.Reader) io.Reader {
	return &lzopReader{r: bufio.NewReader(r)}
}

func (z *lzopReader) Read(p []byte) (int, error) {
	for len(z.buf) == 0 {
		if z.err != nil {
			return 0, z.err
		}
		if !z.header {
			if z.err = z.readHeader(); z.err != nil {
				return 0, z.err
			}
			z.header = true
		}
		z.buf, z.err = z.readBlock()
	}
	n := copy(p, z.buf)
	z.buf = z.buf[n:]
	return n, nil
}

func (z *lzopReader) u8() (byte, error) { return z.r.ReadByte() }

func (z *lzopReader) u16() (uint16, error) {
	var b [2]byte
	_, err := io.ReadFull(z.r, b[:])
	return binary.BigEndian.Uint16(b[:]), err
}

func (z *lzopReader) u32() (uint32, error) {
	var b [4]byte
	_, err := io.ReadFull(z.r, b[:])
	return binary.BigEndian.Uint32(b[:]), err
}

var errLzop = errors.New("lzop: malformed file")

func (z *lzopReader) readHeader() error {
	magic := make([]byte, len(lzopMagic))
	if _, err := io.ReadFull(z.r, magic); err != nil || !bytes.Equal(magic, lzopMagic) {
		return errors.New("lzop: not an lzop file")
	}
	version, err := z.u16()
	if err != nil {
		return errLzop
	}
	if _, err := z.u16(); err != nil { // library version
		return errLzop
	}
	if version >= 0x0940 {
		if _, err := z.u16(); err != nil { // version needed to extract
			return errLzop
		}
	}
	method, err := z.u8()
	if err != nil {
		return errLzop
	}
	if method < 1 || method > 3 {
		return fmt.Errorf("lzop: unsupported compression method %d", method)
	}
	if version >= 0x0940 {
		if _, err := z.u8(); err != nil { // level
			return errLzop
		}
	}
	if z.flags, err = z.u32(); err != nil {
		return errLzop
	}
	if z.flags&lzopFilter != 0 {
		return errors.New("lzop: filters are not supported")
	}
	// mode, mtime (low, and high for newer versions)
	skip := 8
	if version >= 0x0940 {
		skip += 4
	}
	if _, err := z.r.Discard(skip); err != nil {
		return errLzop
	}
	nameLen, err := z.u8()
	if err != nil {
		return errLzop
	}
	if _, err := z.r.Discard(int(nameLen) + 4); err != nil { // name, header checksum
		return errLzop
	}
	if z.flags&lzopExtraField != 0 {
		n, err := z.u32()
		if err != nil {
			return errLzop
		}
		if _, err := z.r.Discard(int(n) + 4); err != nil {
			return errLzop
		}
	}
	return nil
}

// readBlock returns the next decompressed block (io.EOF after the last).
func (z *lzopReader) readBlock() ([]byte, error) {
	dstLen, err := z.u32()
	if err != nil {
		return nil, errLzop
	}
	if dstLen == 0 {
		return nil, io.EOF
	}
	srcLen, err := z.u32()
	if err != nil || dstLen > lzopMaxBlock || srcLen > dstLen {
		return nil, errLzop
	}
	var dSum, cSum uint32
	hasD := z.flags&(lzopAdler32D|lzopCRC32D) != 0
	if hasD {
		if dSum, err = z.u32(); err != nil {
			return nil, errLzop
		}
	}
	hasC := srcLen < dstLen && z.flags&(lzopAdler32C|lzopCRC32C) != 0
	if hasC {
		if cSum, err = z.u32(); err != nil {
			return nil, errLzop
		}
	}
	src := make([]byte, srcLen)
	if _, err := io.ReadFull(z.r, src); err != nil {
		return nil, errLzop
	}
	if hasC && z.checksum(src, lzopAdler32C) != cSum {
		return nil, errors.New("lzop: compressed data checksum mismatch")
	}
	out := src
	if srcLen < dstLen {
		out, err = lzo.Decompress1X(bytes.NewReader(src), int(srcLen), int(dstLen))
		if err != nil {
			return nil, fmt.Errorf("lzop: %w", err)
		}
		if len(out) != int(dstLen) {
			return nil, errLzop
		}
	}
	if hasD && z.checksum(out, lzopAdler32D) != dSum {
		return nil, errors.New("lzop: data checksum mismatch")
	}
	return out, nil
}

// checksum is the block checksum: Adler-32 when the adler flag of the
// kind is set, else CRC-32.
func (z *lzopReader) checksum(b []byte, adlerFlag uint32) uint32 {
	if z.flags&adlerFlag != 0 {
		return adler32.Checksum(b)
	}
	return crc32.ChecksumIEEE(b)
}
