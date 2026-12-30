package main

// Heights, in units of a thousand to the em.
const (
	xh   = 516.0 // lower case
	caps = 700.0
	asc  = 736.0 // b, d, f, h, k, l
	desc = -196.0
)

// How close a letter can get to its neighbour depends on the shape of its side.
type side int

const (
	stem side = iota
	round
	diag
	open
	tail // of a j, which goes under the letter before
)

// glyph is a letter: draw returns how wide it is, from zero.
type glyph struct {
	r           rune
	left, right side
	draw        func(p *pen) float64
}

func alphabet() []glyph {
	g := append(lower(), upper()...)
	g = append(g, digits()...)
	return append(g, signs()...)
}

func (p *pen) n(w float64) float64 {
	w += p.grow
	p.rect(0, 0, p.v, xh)
	p.arch(0, 0, w, xh, 190)
	return w
}

func (p *pen) dot(x, y float64) {
	d := p.v * 1.14
	p.rect(x-d/2, y, x+d/2, y+d)
}

// a, e, i, o, u and n without their accents, to put others on them.
func (p *pen) a() float64 {
	w := 430 + p.grow
	p.path(node{x: 34, y: xh - p.h/2}, node{w - p.v/2, xh - p.h/2, 180}, node{x: w - p.v/2, y: 0})
	from := len(p.c)
	p.bowl(0, 0, w, 306, 132)
	p.mirror(from, w)
	return w
}

func (p *pen) e() float64 {
	w := 456 + p.grow
	p.path(node{x: w - 26, y: p.h / 2}, node{p.v / 2, p.h / 2, 196}, node{p.v / 2, xh - p.h/2, 196},
		node{w - p.v/2, xh - p.h/2, 196}, node{x: w - p.v/2, y: 252}, node{x: p.v / 2, y: 252})
	return w
}

func (p *pen) i() float64 { p.rect(0, 0, p.v, xh); return p.v }

func (p *pen) o() float64 {
	w := 474 + p.grow
	p.ring(0, 0, w, xh, 206)
	return w
}

func (p *pen) u() float64 {
	w := p.n(440)
	p.rotate(0, w, xh)
	return w
}

func lower() []glyph {
	return []glyph{
		{'a', round, stem, (*pen).a},
		{'b', stem, round, func(p *pen) float64 {
			w := 462 + p.grow
			p.rect(0, 0, p.v, asc)
			p.bowl(0, 0, w, xh, 200)
			return w
		}},
		{'c', round, open, func(p *pen) float64 {
			w := 424 + p.grow
			p.path(node{x: w, y: p.h / 2}, node{p.v / 2, p.h / 2, 200}, node{p.v / 2, xh - p.h/2, 200}, node{x: w, y: xh - p.h/2})
			return w
		}},
		{'d', round, stem, func(p *pen) float64 {
			w := 462 + p.grow
			p.rect(0, 0, p.v, asc)
			p.bowl(0, 0, w, xh, 200)
			p.mirror(0, w)
			return w
		}},
		{'e', round, round, (*pen).e},
		{'f', open, open, func(p *pen) float64 {
			w := 316 + p.grow/2
			x := 74 + p.v/2
			p.path(node{x: w, y: asc - p.h/2}, node{x, asc - p.h/2, 168}, node{x: x, y: 0})
			p.rect(0, xh-p.h, w-14, xh)
			return w
		}},
		{'g', round, stem, func(p *pen) float64 {
			w := 462 + p.grow
			p.bowl(0, 0, w, xh, 200)
			p.mirror(0, w)
			p.path(node{x: w - p.v/2, y: xh}, node{w - p.v/2, desc + p.h/2, 172}, node{x: 40, y: desc + p.h/2})
			return w
		}},
		{'h', stem, stem, func(p *pen) float64 {
			w := p.n(440)
			p.rect(0, 0, p.v, asc)
			return w
		}},
		{'i', stem, stem, func(p *pen) float64 {
			w := p.i()
			p.dot(p.v/2, xh+106)
			return w
		}},
		{'j', tail, stem, func(p *pen) float64 {
			w := 132 + p.v
			p.path(node{x: w - p.v/2, y: xh}, node{w - p.v/2, desc + p.h/2, 150}, node{x: 0, y: desc + p.h/2})
			p.dot(w-p.v/2, xh+106)
			return w
		}},
		{'k', stem, diag, func(p *pen) float64 {
			w := 440 + p.grow
			p.rect(0, 0, p.v, asc)
			p.arms(w, xh, 150, 1.24)
			return w
		}},
		{'l', stem, open, func(p *pen) float64 {
			w := 176 + p.v/2
			p.path(node{x: p.v / 2, y: asc}, node{p.v / 2, p.h / 2, 156}, node{x: w, y: p.h / 2})
			return w
		}},
		{'m', stem, stem, func(p *pen) float64 {
			w := 706 + p.grow*1.6
			p.rect(0, 0, p.v, xh)
			m := (w + p.v) / 2
			p.arch(0, 0, m, xh, 172)
			p.rect(m-p.v, 0, m, xh)
			p.arch(m-p.v, 0, w, xh, 172)
			return w
		}},
		{'n', stem, stem, func(p *pen) float64 { return p.n(440) }},
		{'o', round, round, (*pen).o},
		{'p', stem, round, func(p *pen) float64 {
			w := 462 + p.grow
			p.rect(0, desc, p.v, xh)
			p.bowl(0, 0, w, xh, 200)
			return w
		}},
		{'q', round, stem, func(p *pen) float64 {
			w := 462 + p.grow
			p.rect(0, desc, p.v, xh)
			p.bowl(0, 0, w, xh, 200)
			p.mirror(0, w)
			return w
		}},
		{'r', stem, open, func(p *pen) float64 {
			w := 292 + p.grow*0.6
			p.rect(0, 0, p.v, xh)
			tx, ty := p.trap()
			p.poly(p.v/2, xh, w, xh, w, xh-p.h, p.v+tx, xh-p.h, p.v, xh-p.h+ty, p.v/2, xh-p.h+ty)
			return w
		}},
		{'s', open, open, func(p *pen) float64 { return p.s(410+p.grow, xh, 134) }},
		{'t', open, open, func(p *pen) float64 {
			w := 312 + p.grow/2
			x := 74 + p.v/2
			p.path(node{x: x, y: 664}, node{x, p.h / 2, 168}, node{x: w, y: p.h / 2})
			p.rect(0, xh-p.h, w-8, xh)
			return w
		}},
		{'u', stem, stem, (*pen).u},
		{'v', diag, diag, func(p *pen) float64 {
			w := 470 + p.grow
			p.vee(0, w, 0, xh, p.v*1.1, p.v*1.12)
			return w
		}},
		{'w', diag, diag, func(p *pen) float64 {
			w := 700 + p.grow*1.6
			d := p.v * 1.04
			p.vee(0, (w+d)/2, 0, xh, d, d*1.04)
			p.vee((w-d)/2, w, 0, xh, d, d*1.04)
			return w
		}},
		{'x', diag, diag, func(p *pen) float64 {
			w := 456 + p.grow
			d := p.v * 1.26
			p.slash(0, 0, w-d, xh, d)
			p.slash(w-d, 0, 0, xh, d)
			return w
		}},
		{'y', diag, diag, func(p *pen) float64 {
			w := 470 + p.grow
			d := p.v * 1.12
			run := (w - d) / 2
			p.slash(0, xh, run, 0, d)
			p.slash(w-d, xh, run+run*desc/xh, desc, d)
			return w
		}},
		{'z', open, open, func(p *pen) float64 { return p.z(410+p.grow, xh) }},
	}
}

func (p *pen) s(w, top, r float64) float64 {
	m := top / 2
	p.path(node{x: 8, y: p.h / 2}, node{w - p.v/2, p.h / 2, r}, node{w - p.v/2, m, r},
		node{p.v / 2, m, r}, node{p.v / 2, top - p.h/2, r}, node{x: w - 14, y: top - p.h/2})
	return w
}

func (p *pen) z(w, top float64) float64 {
	d := p.v * 1.3
	p.rect(0, 0, w, p.h)
	p.rect(0, top-p.h, w, top)
	p.slash(0, p.h/2, w-d, top-p.h/2, d)
	return w
}

// arms draws the two diagonals of a K against the stem.
func (p *pen) arms(w, top, low, thick float64) {
	d := p.v * thick
	m := (top - low) / (w - p.v)
	p.poly(p.v-2, low, w, top, w-d, top, p.v-2, low+m*d)
	cx := p.v + (w-p.v)*0.36
	cy := low + m*(cx-p.v+d/2)
	p.slash(cx-d/2, cy, w-d+6, 0, d)
}

func upper() []glyph {
	c := func(p *pen, w float64) float64 {
		p.path(node{x: w, y: p.h / 2}, node{p.v / 2, p.h / 2, 250}, node{p.v / 2, caps - p.h/2, 250}, node{x: w, y: caps - p.h/2})
		return w
	}
	pp := func(p *pen, w float64) float64 {
		p.rect(0, 0, p.v, caps)
		p.bowl(0, 268, w, caps, 190)
		return w
	}
	return []glyph{
		{'A', diag, diag, func(p *pen) float64 {
			w := 616 + p.grow
			p.vee(0, w, caps, 0, p.v*1.1, p.v*1.2)
			p.rect(128, 158, w-128, 158+p.h)
			return w
		}},
		{'B', stem, round, func(p *pen) float64 {
			w := 528 + p.grow
			p.rect(0, 0, p.v, caps)
			p.bowl(0, 0, w, 358+p.h/2, 176)
			p.bowl(0, 358-p.h/2, w-22, caps, 176)
			return w
		}},
		{'C', round, open, func(p *pen) float64 { return c(p, 540+p.grow) }},
		{'D', stem, round, func(p *pen) float64 {
			w := 576 + p.grow
			p.rect(0, 0, p.v, caps)
			p.bowl(0, 0, w, caps, 256)
			return w
		}},
		{'E', stem, open, func(p *pen) float64 {
			w := 470 + p.grow
			p.rect(0, 0, p.v, caps)
			p.rect(0, 0, w, p.h)
			p.rect(0, caps-p.h, w, caps)
			p.rect(0, 356-p.h/2, w-44, 356+p.h/2)
			return w
		}},
		{'F', stem, open, func(p *pen) float64 {
			w := 452 + p.grow
			p.rect(0, 0, p.v, caps)
			p.rect(0, caps-p.h, w, caps)
			p.rect(0, 334-p.h/2, w-40, 334+p.h/2)
			return w
		}},
		{'G', round, stem, func(p *pen) float64 {
			w := 572 + p.grow
			p.path(node{x: w - 22, y: caps - p.h/2}, node{p.v / 2, caps - p.h/2, 250}, node{p.v / 2, p.h / 2, 250},
				node{x: w - p.v/2, y: p.h / 2}, node{x: w - p.v/2, y: 332}, node{x: 304, y: 332})
			return w
		}},
		{'H', stem, stem, func(p *pen) float64 {
			w := 566 + p.grow
			p.rect(0, 0, p.v, caps)
			p.rect(w-p.v, 0, w, caps)
			p.rect(0, 356-p.h/2, w, 356+p.h/2)
			return w
		}},
		{'I', stem, stem, func(p *pen) float64 { p.rect(0, 0, p.v, caps); return p.v }},
		{'J', open, stem, func(p *pen) float64 {
			w := 410 + p.grow
			p.path(node{x: 0, y: p.h / 2}, node{w - p.v/2, p.h / 2, 210}, node{x: w - p.v/2, y: caps})
			return w
		}},
		{'K', stem, diag, func(p *pen) float64 {
			w := 560 + p.grow
			p.rect(0, 0, p.v, caps)
			p.arms(w, caps, 214, 1.26)
			return w
		}},
		{'L', stem, open, func(p *pen) float64 {
			w := 436 + p.grow
			p.rect(0, 0, p.v, caps)
			p.rect(0, 0, w, p.h)
			return w
		}},
		{'M', stem, stem, func(p *pen) float64 {
			w := 690 + p.grow*1.4
			p.rect(0, 0, p.v, caps)
			p.rect(w-p.v, 0, w, caps)
			p.vee(0, w, 178, caps, p.v*1.24, p.v*1.1)
			return w
		}},
		{'N', stem, stem, func(p *pen) float64 {
			w := 580 + p.grow
			d := p.v * 1.24
			p.rect(0, 0, p.v, caps)
			p.rect(w-p.v, 0, w, caps)
			p.slash(w-d, 0, 0, caps, d)
			return w
		}},
		{'O', round, round, func(p *pen) float64 {
			w := 606 + p.grow
			p.ring(0, 0, w, caps, 262)
			return w
		}},
		{'P', stem, round, func(p *pen) float64 { return pp(p, 512+p.grow) }},
		{'Q', round, round, func(p *pen) float64 {
			w := 606 + p.grow
			p.ring(0, 0, w, caps, 262)
			p.slash(w-p.v*1.2+18, -60, w-p.v*1.2-190, 196, p.v*1.2)
			return w
		}},
		{'R', stem, diag, func(p *pen) float64 {
			w := pp(p, 524+p.grow)
			d := p.v * 1.18
			p.slash(w-d+14, 0, w-d-164, 268+p.h/2, d)
			return w + 14
		}},
		{'S', open, open, func(p *pen) float64 { return p.s(518+p.grow, caps, 182) }},
		{'T', open, open, func(p *pen) float64 {
			w := 530 + p.grow
			p.rect(0, caps-p.h, w, caps)
			p.rect(w/2-p.v/2, 0, w/2+p.v/2, caps)
			return w
		}},
		{'U', stem, stem, func(p *pen) float64 {
			w := 562 + p.grow
			p.path(node{x: p.v / 2, y: caps}, node{p.v / 2, p.h / 2, 246}, node{w - p.v/2, p.h / 2, 246}, node{x: w - p.v/2, y: caps})
			return w
		}},
		{'V', diag, diag, func(p *pen) float64 {
			w := 604 + p.grow
			p.vee(0, w, 0, caps, p.v*1.1, p.v*1.16)
			return w
		}},
		{'W', diag, diag, func(p *pen) float64 {
			w := 880 + p.grow*1.6
			d := p.v * 1.06
			p.vee(0, (w+d)/2, 0, caps, d, d*1.06)
			p.vee((w-d)/2, w, 0, caps, d, d*1.06)
			return w
		}},
		{'X', diag, diag, func(p *pen) float64 {
			w := 570 + p.grow
			d := p.v * 1.24
			p.slash(0, 0, w-d, caps, d)
			p.slash(w-d, 0, 0, caps, d)
			return w
		}},
		{'Y', diag, diag, func(p *pen) float64 {
			w := 570 + p.grow
			d := p.v * 1.2
			p.rect(w/2-p.v/2, 0, w/2+p.v/2, 300)
			p.slash(w/2-d/2, 290, 0, caps, d)
			p.slash(w/2-d/2, 290, w-d, caps, d)
			return w
		}},
		{'Z', open, open, func(p *pen) float64 { return p.z(512+p.grow, caps) }},
	}
}

// Digits are all as wide as each other, so that figures line up in a table and
// a counter does not shake.
const digitWidth = 604.0

func digits() []glyph {
	six := func(p *pen) float64 {
		w := 486 + p.grow*0.7
		p.path(node{x: w - 34, y: caps - p.h/2}, node{p.v / 2, caps - p.h/2, 216}, node{x: p.v / 2, y: 200})
		p.ring(0, 0, w, 428, 186)
		return w
	}
	return []glyph{
		{'0', round, round, func(p *pen) float64 {
			w := 494 + p.grow*0.7
			p.ring(0, 0, w, caps, 218)
			return w
		}},
		{'1', open, open, func(p *pen) float64 {
			w := 250 + p.v/2
			p.rect(w-p.v, 0, w, caps)
			p.poly(w-p.v/2, caps, w-p.v, caps, 0, caps-150, 0, caps-150-p.h*1.2, w-p.v/2, caps-p.h*1.35)
			return w + 40
		}},
		{'2', open, open, func(p *pen) float64 {
			w := 474 + p.grow*0.7
			p.path(node{x: 6, y: caps - p.h/2}, node{w - p.v/2, caps - p.h/2, 182}, node{w - p.v/2, 350, 182},
				node{p.v / 2, 350, 182}, node{x: p.v / 2, y: p.h / 2}, node{x: w, y: p.h / 2})
			return w
		}},
		{'3', open, open, func(p *pen) float64 {
			w := 474 + p.grow*0.7
			p.path(node{x: 6, y: caps - p.h/2}, node{w - p.v/2 - 10, caps - p.h/2, 172}, node{w - p.v/2 - 10, 360, 172}, node{x: 104, y: 360})
			p.path(node{x: 104, y: 360}, node{w - p.v/2, 360, 180}, node{w - p.v/2, p.h / 2, 180}, node{x: 0, y: p.h / 2})
			return w
		}},
		{'4', open, open, func(p *pen) float64 {
			w := 524 + p.grow*0.7
			x := w - 92 - p.v
			p.rect(x, 0, x+p.v, caps)
			p.rect(0, 150, w, 150+p.h)
			p.slash(0, 150+p.h/2, x-22, caps, p.v*1.24)
			return w
		}},
		{'5', open, open, func(p *pen) float64 {
			w := 480 + p.grow*0.7
			p.path(node{x: w - 30, y: caps - p.h/2}, node{x: p.v/2 + 12, y: caps - p.h/2}, node{x: p.v/2 + 12, y: 400},
				node{w - p.v/2, 400, 190}, node{w - p.v/2, p.h / 2, 190}, node{x: 0, y: p.h / 2})
			return w
		}},
		{'6', round, round, six},
		{'7', open, open, func(p *pen) float64 {
			w := 474 + p.grow*0.7
			d := p.v * 1.16
			p.rect(0, caps-p.h, w, caps)
			p.slash(92, 0, w-d, caps-p.h/2, d)
			return w
		}},
		{'8', round, round, func(p *pen) float64 {
			w := 492 + p.grow*0.7
			p.ring(0, 0, w, 360+p.h/2, 174)
			p.ring(18, 360-p.h/2, w-18, caps, 166)
			return w
		}},
		{'9', round, round, func(p *pen) float64 {
			w := six(p)
			p.rotate(0, w, caps)
			return w
		}},
	}
}
