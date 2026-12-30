package main

// arrow draws an arrow that points right, and turns it.
func (p *pen) arrow(turn int) float64 {
	const w, mid = 620.0, 330.0
	d := p.h * 1.42
	p.rect(0, mid-p.h/2, w-40, mid+p.h/2)
	p.poly(w-250, mid+230, w-250+d, mid+230, w, mid, w-d, mid)
	p.poly(w-250, mid-230, w-250+d, mid-230, w, mid, w-d, mid)
	p.each(0, func(x, y float64) (float64, float64) {
		x, y = x-w/2, y-mid
		for range turn {
			x, y = -y, x
		}
		return x + w/2, y + mid
	})
	return w
}

func (p *pen) comma(x, y float64) {
	d := p.v * 1.14
	p.poly(x, y, x, y+d, x+d, y+d, x+d, y, x+d*0.42, y-d*0.95, x-d*0.02, y-d*0.95, x+d*0.38, y)
}

func (p *pen) question() float64 {
	w := 400 + p.grow*0.7
	p.path(node{x: 0, y: caps - p.h/2}, node{w - p.v/2, caps - p.h/2, 176}, node{w - p.v/2, 356, 176},
		node{188, 356, 128}, node{x: 188, y: 200})
	p.dot(188, 0)
	return w
}

func (p *pen) exclamation() float64 {
	d := p.v * 1.14
	p.poly(0, caps, d, caps, d*0.9, 206, d*0.1, 206)
	p.dot(d/2, 0)
	return d
}

func (p *pen) bracket(depth float64) float64 {
	p.path(node{x: depth, y: asc + 24 - p.h/2}, node{x: p.v / 2, y: asc + 24 - p.h/2},
		node{x: p.v / 2, y: desc + 40 + p.h/2}, node{x: depth, y: desc + 40 + p.h/2})
	return depth
}

func (p *pen) parenthesis() float64 {
	const w = 214.0
	p.path(node{x: w, y: asc + 24 - p.h/2}, node{p.v / 2, asc + 24 - p.h/2, 200},
		node{p.v / 2, desc + 40 + p.h/2, 200}, node{x: w, y: desc + 40 + p.h/2})
	return w
}

func (p *pen) brace() float64 {
	const w, mid = 260.0, 300.0
	x := 60 + p.v/2
	p.path(node{x: w, y: asc + 24 - p.h/2}, node{x, asc + 24 - p.h/2, 130}, node{x, desc + 40 + p.h/2, 130},
		node{x: w, y: desc + 40 + p.h/2})
	p.rect(0, mid-p.h/2, x, mid+p.h/2)
	return w
}

// small draws something with a thinner pen.
func (p *pen) small(by float64, draw func(q *pen)) {
	q := &pen{v: p.v * by, h: p.h * by}
	draw(q)
	p.c = append(p.c, q.c...)
}

func (p *pen) angle(x, y, half float64) {
	d := p.v * 1.12
	w := half * 0.82
	p.poly(x+w, y+half, x+w+d, y+half, x+d, y, x, y)
	p.poly(x+w, y-half, x+w+d, y-half, x+d, y, x, y)
}

func mirrored(draw func(p *pen) float64) func(p *pen) float64 {
	return func(p *pen) float64 {
		w := draw(p)
		p.mirror(0, w)
		return w
	}
}

func signs() []glyph {
	bar := func(w, y float64) func(p *pen) float64 {
		return func(p *pen) float64 { p.rect(0, y-p.h/2, w, y+p.h/2); return w }
	}
	guillemet := func(p *pen) float64 {
		p.angle(0, 262, 170)
		p.angle(196+p.grow, 262, 170)
		return 196 + p.grow + 170*0.82 + p.v*1.12
	}
	quote := func(n int, flip bool) func(p *pen) float64 {
		return func(p *pen) float64 {
			d := p.v * 1.14
			for i := range n {
				p.comma(float64(i)*(d+72), caps-d+20)
			}
			w := float64(n-1)*(d+72) + d
			if flip {
				p.rotate(0, w, 2*caps-150)
			}
			return w
		}
	}
	inverted := func(draw func(p *pen) float64) func(p *pen) float64 {
		return func(p *pen) float64 {
			w := draw(p)
			p.rotate(0, w, xh)
			return w
		}
	}
	return []glyph{
		{'.', open, open, func(p *pen) float64 { p.dot(p.v*0.57, 0); return p.v * 1.14 }},
		{',', open, open, func(p *pen) float64 { p.comma(0, 0); return p.v * 1.14 }},
		{':', open, open, func(p *pen) float64 { p.dot(p.v*0.57, 0); p.dot(p.v*0.57, xh-p.v*1.14); return p.v * 1.14 }},
		{';', open, open, func(p *pen) float64 { p.comma(0, 0); p.dot(p.v*0.57, xh-p.v*1.14); return p.v * 1.14 }},
		{'·', open, open, func(p *pen) float64 { p.dot(p.v*0.57, 260); return p.v * 1.14 }},
		{'…', open, open, func(p *pen) float64 {
			for i := range 3 {
				p.dot(p.v*0.57+float64(i)*(p.v*1.14+110), 0)
			}
			return 3*p.v*1.14 + 220
		}},
		{'!', open, open, (*pen).exclamation},
		{'¡', open, open, inverted((*pen).exclamation)},
		{'?', open, open, (*pen).question},
		{'¿', open, open, inverted((*pen).question)},
		{'\'', open, open, func(p *pen) float64 { p.rect(0, 470, p.v, caps+20); return p.v }},
		{'"', open, open, func(p *pen) float64 {
			p.rect(0, 470, p.v, caps+20)
			p.rect(p.v+92, 470, 2*p.v+92, caps+20)
			return 2*p.v + 92
		}},
		{'’', open, open, quote(1, false)},
		{'”', open, open, quote(2, false)},
		{'‘', open, open, quote(1, true)},
		{'“', open, open, quote(2, true)},
		{'«', open, open, guillemet},
		{'»', open, open, mirrored(guillemet)},
		{'(', round, open, (*pen).parenthesis},
		{')', open, round, mirrored((*pen).parenthesis)},
		{'[', stem, open, func(p *pen) float64 { return p.bracket(200) }},
		{']', open, stem, mirrored(func(p *pen) float64 { return p.bracket(200) })},
		{'{', open, open, (*pen).brace},
		{'}', open, open, mirrored((*pen).brace)},
		{'-', open, open, bar(290, 264)},
		{'–', open, open, bar(480, 264)},
		{'—', open, open, bar(820, 264)},
		{'_', diag, diag, bar(500, -70)},
		{'/', diag, diag, func(p *pen) float64 {
			d := p.v * 1.06
			p.slash(0, -70, 380-d, asc+20, d)
			return 380
		}},
		{'|', stem, stem, func(p *pen) float64 { p.rect(0, desc, p.v, asc+40); return p.v }},
		{'+', open, open, func(p *pen) float64 {
			p.rect(0, 330-p.h/2, 460, 330+p.h/2)
			p.rect(230-p.v/2, 100, 230+p.v/2, 560)
			return 460
		}},
		{'=', open, open, func(p *pen) float64 {
			p.rect(0, 420-p.h/2, 460, 420+p.h/2)
			p.rect(0, 230-p.h/2, 460, 230+p.h/2)
			return 460
		}},
		{'±', open, open, func(p *pen) float64 {
			p.rect(0, 380-p.h/2, 460, 380+p.h/2)
			p.rect(230-p.v/2, 180, 230+p.v/2, 580)
			p.rect(0, 0, 460, p.h)
			return 460
		}},
		{'~', open, open, func(p *pen) float64 {
			p.path(node{x: p.v / 2, y: 210}, node{p.v / 2, 380, 120}, node{240, 380, 120}, node{240, 250, 120},
				node{480 - p.v/2, 250, 120}, node{x: 480 - p.v/2, y: 420})
			return 480
		}},
		{'*', open, open, func(p *pen) float64 {
			p.small(0.84, func(q *pen) {
				q.rect(170-q.v/2, 400, 170+q.v/2, caps+20)
				d := q.v * 1.1
				q.slash(0, 470, 340-d, 650, d)
				q.slash(340-d, 470, 0, 650, d)
			})
			return 340
		}},
		{'©', open, open, func(p *pen) float64 {
			p.small(0.72, func(q *pen) {
				q.ring(0, 0, 720, caps, 290)
				q.path(node{x: 510, y: 500}, node{225, 500, 120}, node{225, 200, 120}, node{x: 510, y: 200})
			})
			return 720
		}},
		{'×', open, open, func(p *pen) float64 {
			d := p.v * 1.36
			p.slash(0, 130, 410-d, 530, d)
			p.slash(410-d, 130, 0, 530, d)
			return 410
		}},
		{'÷', open, open, func(p *pen) float64 {
			p.rect(0, 330-p.h/2, 460, 330+p.h/2)
			p.dot(230, 480)
			p.dot(230, 180-p.v*1.14)
			return 460
		}},
		{'<', open, open, func(p *pen) float64 { p.angle(0, 330, 210); return 210*0.82 + p.v*1.12 }},
		{'>', open, open, mirrored(func(p *pen) float64 { p.angle(0, 330, 210); return 210*0.82 + p.v*1.12 })},
		{'%', open, open, func(p *pen) float64 {
			w := 760 + p.grow*2
			p.small(0.86, func(q *pen) {
				q.ring(0, 372, 300+p.grow, caps, 130)
				q.ring(w-300-p.grow, 0, w, 328, 130)
			})
			p.slash(w/2-160-p.v/2, 0, w/2+160-p.v/2, caps, p.v)
			return w
		}},
		{'#', open, open, func(p *pen) float64 {
			const w = 600.0
			p.rect(20, 200-p.h/2, w-20, 200+p.h/2)
			p.rect(40, 480-p.h/2, w, 480+p.h/2)
			p.slash(120, 0, 190, caps, p.v*0.9)
			p.slash(350, 0, 420, caps, p.v*0.9)
			return w
		}},
		{'°', open, open, func(p *pen) float64 {
			p.small(0.8, func(q *pen) { q.ring(0, 440, 270, caps, 120) })
			return 270
		}},
		{'→', open, open, func(p *pen) float64 { return p.arrow(0) }},
		{'↑', open, open, func(p *pen) float64 { return p.arrow(1) }},
		{'←', open, open, func(p *pen) float64 { return p.arrow(2) }},
		{'↓', open, open, func(p *pen) float64 { return p.arrow(3) }},
	}
}

// accents are the letters made of another one and a mark.
func accents() []glyph {
	type mark func(p *pen, x, y float64)
	acute := func(p *pen, x, y float64) {
		d := p.v * 1.2
		p.slash(x-d*0.75, y, x-d*0.75+74, y+138, d)
	}
	grave := func(p *pen, x, y float64) {
		d := p.v * 1.2
		p.slash(x-d*0.25, y, x-d*0.25-74, y+138, d)
	}
	dieresis := func(p *pen, x, y float64) {
		p.dot(x-p.v*0.57-44, y+14)
		p.dot(x+p.v*0.57+44, y+14)
	}
	tilde := func(p *pen, x, y float64) {
		t := 42 + p.h*0.3
		q := &pen{v: t, h: t}
		a, b := x-150, x+150
		lo, hi := y+6+t/2, y+128-t/2+p.grow*0.6
		q.path(node{x: a, y: lo - t/2}, node{a, hi, t}, node{x, hi, t}, node{x, lo, t}, node{b, lo, t}, node{x: b, y: hi + t/2})
		p.c = append(p.c, q.c...)
	}
	cedilla := func(p *pen, x, _ float64) {
		p.small(0.8, func(q *pen) {
			q.path(node{x: x, y: 10}, node{x: x, y: -56}, node{x + 74, -56, 60}, node{x + 74, desc + p.h*0.4, 60}, node{x: x - 60, y: desc + p.h*0.4})
		})
	}
	base := map[rune]glyph{}
	for _, g := range alphabet() {
		base[g.r] = g
	}
	base['i'] = glyph{'i', stem, stem, (*pen).i}
	var out []glyph
	for _, m := range []struct {
		from, to string
		put      mark
	}{
		{"aeiouAEIOU", "áéíóúÁÉÍÓÚ", acute},
		{"aeiouAEIOU", "àèìòùÀÈÌÒÙ", grave},
		{"aeiouAEIOU", "äëïöüÄËÏÖÜ", dieresis},
		{"naoNAO", "ñãõÑÃÕ", tilde},
		{"cC", "çÇ", cedilla},
	} {
		to := []rune(m.to)
		for i, r := range []rune(m.from) {
			b := base[r]
			y := xh + 74
			if r < 'a' {
				y = caps + 56
			}
			out = append(out, glyph{to[i], b.left, b.right, func(p *pen) float64 {
				w := b.draw(p)
				m.put(p, w/2, y)
				return w
			}})
		}
	}
	return out
}
