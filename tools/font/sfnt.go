package main

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"math"
	"slices"
	"unicode/utf16"
)

const (
	unitsPerEm = 1000
	ascent     = 950
	descent    = -250
)

// shape is a glyph ready to be written.
type shape struct {
	r        rune
	advance  int
	contours []contour
}

// kern is how much closer than usual two letters go.
type kern struct {
	left, right rune
	by          int
}

// table collects big-endian values. Everything that reaches it comes from the
// drawings of this program, a few thousand units at most.
type table struct{ bytes.Buffer }

func (t *table) u16(vs ...int) {
	for _, v := range vs {
		t.Write(binary.BigEndian.AppendUint16(nil, uint16(v&0xffff))) //nolint:gosec // masked
	}
}

// int64, because an int does not hold every uint32 on a 32-bit system.
func (t *table) u32(vs ...int64) {
	for _, v := range vs {
		t.Write(binary.BigEndian.AppendUint32(nil, uint32(v&0xffffffff))) //nolint:gosec // masked
	}
}

func (t *table) pad() {
	for t.Len()%4 != 0 {
		t.WriteByte(0)
	}
}

func round16(f float64) int { return int(math.Round(f)) }

type box struct{ x0, y0, x1, y1 int }

func (s shape) bounds() box {
	b := box{math.MaxInt16, math.MaxInt16, math.MinInt16, math.MinInt16}
	for _, c := range s.contours {
		for _, p := range c {
			x, y := round16(p.x), round16(p.y)
			b = box{min(b.x0, x), min(b.y0, y), max(b.x1, x), max(b.y1, y)}
		}
	}
	return b
}

// outline writes the entry of a glyph in the glyf table.
func (s shape) outline() []byte {
	if len(s.contours) == 0 {
		return nil
	}
	const onCurve, overlap = 1, 64
	var t table
	b := s.bounds()
	t.u16(len(s.contours), b.x0, b.y0, b.x1, b.y1)
	end := -1
	for _, c := range s.contours {
		end += len(c)
		t.u16(end)
	}
	t.u16(0)
	var xs, ys table
	x, y := 0, 0
	for i, c := range s.contours {
		for j, p := range c {
			var flag byte
			if p.on {
				flag = onCurve
			}
			if i == 0 && j == 0 {
				flag |= overlap
			}
			t.WriteByte(flag)
			nx, ny := round16(p.x), round16(p.y)
			xs.u16(nx - x)
			ys.u16(ny - y)
			x, y = nx, ny
		}
	}
	t.Write(xs.Bytes())
	t.Write(ys.Bytes())
	t.pad()
	return t.Bytes()
}

// cmap maps characters to glyphs, one segment for each run of characters.
func cmap(shapes []shape) []byte {
	type segment struct{ from, to, delta int }
	var segs []segment
	for i, s := range shapes {
		if i == 0 {
			continue // .notdef
		}
		c := int(s.r)
		if n := len(segs); n > 0 && segs[n-1].to == c-1 {
			segs[n-1].to = c
			continue
		}
		segs = append(segs, segment{c, c, i - c})
	}
	segs = append(segs, segment{0xffff, 0xffff, 1})
	n := len(segs)
	pow, log := 1, 0
	for pow*2 <= n {
		pow, log = pow*2, log+1
	}
	var t table
	t.u16(0, 1, 3, 1)
	t.u32(12)
	t.u16(4, 16+8*n, 0, 2*n, 2*pow, log, 2*n-2*pow)
	for _, s := range segs {
		t.u16(s.to)
	}
	t.u16(0)
	for _, s := range segs {
		t.u16(s.from)
	}
	for _, s := range segs {
		t.u16(s.delta)
	}
	for range segs {
		t.u16(0)
	}
	return t.Bytes()
}

func names(family, style, licence string) []byte {
	entries := []struct {
		id   int
		text string
	}{
		{0, licence}, {1, family}, {2, style}, {3, family + " " + style + " 1.0"},
		{4, family + " " + style}, {5, "Version 1.0"}, {6, family + "-" + style}, {13, licence},
	}
	var t, text table
	t.u16(0, len(entries), 6+12*len(entries))
	for _, e := range entries {
		start := text.Len()
		for _, u := range utf16.Encode([]rune(e.text)) {
			text.u16(int(u))
		}
		t.u16(3, 1, 0x409, e.id, text.Len()-start, start)
	}
	t.Write(text.Bytes())
	return t.Bytes()
}

func kerning(shapes []shape, pairs []kern) []byte {
	index := map[rune]int{}
	for i, s := range shapes {
		index[s.r] = i
	}
	type entry struct{ key, by int }
	var es []entry
	for _, k := range pairs {
		l, okL := index[k.left]
		r, okR := index[k.right]
		if okL && okR {
			es = append(es, entry{l<<16 | r, k.by})
		}
	}
	slices.SortFunc(es, func(a, b entry) int { return a.key - b.key })
	es = slices.CompactFunc(es, func(a, b entry) bool { return a.key == b.key })
	n := len(es)
	pow, log := 1, 0
	for pow*2 <= n {
		pow, log = pow*2, log+1
	}
	var t table
	t.u16(0, 1, 0, 14+6*n, 1, n, 6*pow, log, 6*(n-pow))
	for _, e := range es {
		t.u32(int64(e.key))
		t.u16(e.by)
	}
	return t.Bytes()
}

// font returns the tables of a TrueType font. shapes[0] is .notdef and the rest
// are sorted by character.
func font(family, style string, weight int, shapes []shape, pairs []kern, licence string) map[string][]byte {
	var glyf, loca, hmtx, head, hhea, maxp, os2, post table
	all := box{math.MaxInt16, math.MaxInt16, math.MinInt16, math.MinInt16}
	points, contours, widest, total := 0, 0, 0, 0
	for _, s := range shapes {
		loca.u32(int64(glyf.Len()))
		glyf.Write(s.outline())
		n, b := 0, box{}
		if len(s.contours) > 0 {
			b = s.bounds()
			all = box{min(all.x0, b.x0), min(all.y0, b.y0), max(all.x1, b.x1), max(all.y1, b.y1)}
		}
		for _, c := range s.contours {
			n += len(c)
		}
		points, contours = max(points, n), max(contours, len(s.contours))
		widest, total = max(widest, s.advance), total+s.advance
		hmtx.u16(s.advance, b.x0)
	}
	loca.u32(int64(glyf.Len()))

	bold := 0
	if weight >= 700 {
		bold = 1
	}
	head.u32(0x00010000, 0x00010000, 0, 0x5F0F3CF5)
	head.u16(0x000B, unitsPerEm)
	head.u32(0, 0, 0, 0)
	head.u16(all.x0, all.y0, all.x1, all.y1, bold, 8, 2, 1, 0)

	hhea.u32(0x00010000)
	hhea.u16(ascent, descent, 0, widest, all.x0, 0, all.x1, 1, 0, 0, 0, 0, 0, 0, 0, len(shapes))

	maxp.u32(0x00010000)
	maxp.u16(len(shapes), points, contours, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0)

	last := int(shapes[len(shapes)-1].r)
	os2.u16(4, total/len(shapes), weight, 5, 0, 650, 600, 0, 75, 650, 600, 0, 350, 50, 300, 0)
	os2.Write(make([]byte, 10))
	os2.u32(0x3, 0, 0, 0)
	os2.WriteString("OKZG")
	selection := 0x40 // regular
	if bold == 1 {
		selection = 0x20
	}
	os2.u16(selection|0x80, int(shapes[1].r), last, ascent, descent, 0, ascent, -descent)
	os2.u32(1, 0)
	os2.u16(int(xh), int(caps), 0, 0x20, 0)

	post.u32(0x00030000, 0)
	post.u16(-120, 60)
	post.u32(0, 0, 0, 0, 0)

	return map[string][]byte{
		"OS/2": os2.Bytes(), "cmap": cmap(shapes), "glyf": glyf.Bytes(), "head": head.Bytes(),
		"hhea": hhea.Bytes(), "hmtx": hmtx.Bytes(), "kern": kerning(shapes, pairs), "loca": loca.Bytes(),
		"maxp": maxp.Bytes(), "name": names(family, style, licence), "post": post.Bytes(),
	}
}

func checksum(b []byte) int64 {
	var sum uint32
	for i := 0; i < len(b); i += 4 {
		var w [4]byte
		copy(w[:], b[i:])
		sum += binary.BigEndian.Uint32(w[:])
	}
	return int64(sum)
}

// woff packs the tables as a WOFF file, which is what browsers download.
func woff(tables map[string][]byte) ([]byte, error) {
	var tags []string
	size := 12 + 16*len(tables)
	for tag, b := range tables {
		tags = append(tags, tag)
		size += (len(b) + 3) &^ 3
	}
	slices.Sort(tags)

	// The checksum of the whole font goes in head, worked out as if it were not
	// compressed.
	var dir table
	pow, log := 1, 0
	for pow*2 <= len(tags) {
		pow, log = pow*2, log+1
	}
	dir.u32(0x00010000)
	dir.u16(len(tags), 16*pow, log, 16*(len(tags)-pow))
	offset, sum := 12+16*len(tags), int64(0)
	for _, tag := range tags {
		b := tables[tag]
		dir.WriteString(tag)
		dir.u32(checksum(b), int64(offset), int64(len(b)))
		offset += (len(b) + 3) &^ 3
		sum += checksum(b)
	}
	sums := map[string]int64{}
	for _, tag := range tags {
		sums[tag] = checksum(tables[tag])
	}
	var adjust table
	adjust.u32(0xB1B0AFBA - (sum + checksum(dir.Bytes())))
	copy(tables["head"][8:12], adjust.Bytes())

	var out, data table
	start := 44 + 20*len(tags)
	var index table
	for _, tag := range tags {
		b := tables[tag]
		var z bytes.Buffer
		w, err := zlib.NewWriterLevel(&z, zlib.BestCompression)
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(b); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		packed := z.Bytes()
		if len(packed) >= len(b) {
			packed = b
		}
		index.WriteString(tag)
		index.u32(int64(start+data.Len()), int64(len(packed)), int64(len(b)), sums[tag])
		data.Write(packed)
		data.pad()
	}
	out.WriteString("wOFF")
	out.u32(0x00010000, int64(start+data.Len()))
	out.u16(len(tags), 0)
	out.u32(int64(size))
	out.u16(1, 0)
	out.u32(0, 0, 0, 0, 0)
	out.Write(index.Bytes())
	out.Write(data.Bytes())
	return out.Bytes(), nil
}
