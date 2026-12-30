package main

import "math"

// point is a point of an outline. An off point is the control point of a
// quadratic curve, as TrueType stores them.
type point struct {
	x, y float64
	on   bool
}

type contour []point

func on(x, y float64) point  { return point{x, y, true} }
func off(x, y float64) point { return point{x, y, false} }

// area is the signed area of the polygon through all the points: negative when
// the contour runs clockwise, which is how TrueType draws what is filled.
func (c contour) area() float64 {
	var a float64
	for i, p := range c {
		q := c[(i+1)%len(c)]
		a += p.x*q.y - q.x*p.y
	}
	return a / 2
}

func (c contour) reversed() contour {
	r := make(contour, len(c))
	for i, p := range c {
		r[len(c)-1-i] = p
	}
	return r
}

// pen draws one glyph. v and h are the thickness of the vertical and of the
// horizontal strokes; horizontals look heavier, so they are thinner.
type pen struct {
	v, h float64
	grow float64 // how much wider the letters of this weight are
	c    []contour
}

func (p *pen) fill(c contour) {
	if c.area() > 0 {
		c = c.reversed()
	}
	p.c = append(p.c, c)
}

func (p *pen) hole(c contour) {
	if c.area() < 0 {
		c = c.reversed()
	}
	p.c = append(p.c, c)
}

func (p *pen) rect(x0, y0, x1, y1 float64) {
	p.fill(contour{on(x0, y0), on(x0, y1), on(x1, y1), on(x1, y0)})
}

// poly fills a polygon given as x, y pairs.
func (p *pen) poly(xy ...float64) {
	c := make(contour, 0, len(xy)/2)
	for i := 0; i+1 < len(xy); i += 2 {
		c = append(c, on(xy[i], xy[i+1]))
	}
	p.fill(c)
}

// corner appends a corner rounded with a single quadratic whose control point is
// the corner itself. It is a parabola, a little squarer than a circle: the curve
// that gives the typeface its shape.
func corner(c contour, x, y, dx1, dy1, dx2, dy2, r1, r2 float64) contour {
	if r1 < 2 || r2 < 2 {
		return append(c, on(x, y))
	}
	return append(c, on(x-dx1*r1, y-dy1*r1), off(x, y), on(x+dx2*r2, y+dy2*r2))
}

func rounded(x0, y0, x1, y1, rx, ry float64) contour {
	var c contour
	c = corner(c, x0, y1, 0, 1, 1, 0, ry, rx)
	c = corner(c, x1, y1, 1, 0, 0, -1, rx, ry)
	c = corner(c, x1, y0, 0, -1, -1, 0, ry, rx)
	c = corner(c, x0, y0, -1, 0, 0, 1, rx, ry)
	return c
}

// ring draws a closed bowl.
func (p *pen) ring(x0, y0, x1, y1, r float64) {
	r = math.Min(r, math.Min((x1-x0)/2, (y1-y0)/2))
	p.fill(rounded(x0, y0, x1, y1, r, r))
	p.hole(rounded(x0+p.v, y0+p.h, x1-p.v, y1-p.h, r-p.v*0.92, r-p.h*0.92))
}

// node is a corner of a path that only turns at right angles. r is the radius
// of the outer edge.
type node struct{ x, y, r float64 }

// path draws a stroke of even thickness through the nodes.
func (p *pen) path(nodes ...node) {
	thick := func(dx float64) float64 {
		if dx == 0 {
			return p.v
		}
		return p.h
	}
	sign := func(f float64) float64 {
		switch {
		case f > 0.5:
			return 1
		case f < -0.5:
			return -1
		}
		return 0
	}
	n := len(nodes)
	dir := func(i int) (float64, float64) {
		return sign(nodes[i+1].x - nodes[i].x), sign(nodes[i+1].y - nodes[i].y)
	}
	side := func(s float64) contour {
		var c contour
		dx, dy := dir(0)
		t := thick(dx) / 2 * s
		c = append(c, on(nodes[0].x-dy*t, nodes[0].y+dx*t))
		for i := 1; i < n-1; i++ {
			dx1, dy1 := dir(i - 1)
			dx2, dy2 := dir(i)
			t1, t2 := thick(dx1)/2*s, thick(dx2)/2*s
			x, y := nodes[i].x-dy1*t1-dy2*t2, nodes[i].y+dx1*t1+dx2*t2
			// On the outside of the turn the radius is the whole one; on the
			// inside, what the stroke leaves of it.
			turn := (dx1*dy2 - dy1*dx2) * s
			r1, r2 := nodes[i].r, nodes[i].r
			if turn > 0 {
				r1 -= math.Abs(t2) * 1.84
				r2 -= math.Abs(t1) * 1.84
			}
			c = corner(c, x, y, dx1, dy1, dx2, dy2, r1, r2)
		}
		dx, dy = dir(n - 2)
		t = thick(dx) / 2 * s
		return append(c, on(nodes[n-1].x-dy*t, nodes[n-1].y+dx*t))
	}
	p.fill(append(side(1), side(-1).reversed()...))
}

// trap is how much a curve thins where it leaves a stem. The wedge of white keeps
// the joint from clogging in small sizes, and is the mark of the typeface in the
// large ones.
func (p *pen) trap() (dx, dy float64) { return p.v * 0.95, p.h * 0.52 }

// bowl draws a bowl that leaves a stem whose left edge is x0 and comes back to it.
func (p *pen) bowl(x0, y0, x1, y1, r float64) {
	r = math.Min(r, (y1-y0)/2)
	tx, ty := p.trap()
	xs := x0 + p.v
	out := contour{on(xs-p.v/2, y1)}
	out = corner(out, x1, y1, 1, 0, 0, -1, r, r)
	out = corner(out, x1, y0, 0, -1, -1, 0, r, r)
	p.fill(append(out, on(xs-p.v/2, y0)))
	rx, ry := r-p.v*0.92, r-p.h*0.92
	in := contour{on(xs, y1-p.h+ty), on(xs+tx, y1-p.h)}
	in = corner(in, x1-p.v, y1-p.h, 1, 0, 0, -1, rx, ry)
	in = corner(in, x1-p.v, y0+p.h, 0, -1, -1, 0, ry, rx)
	p.hole(append(in, on(xs+tx, y0+p.h), on(xs, y0+p.h-ty)))
}

// arch draws the shoulder of an n: from a stem whose left edge is x0 to a stem
// that ends at x1 and comes down to y0.
func (p *pen) arch(x0, y0, x1, y1, r float64) {
	tx, ty := p.trap()
	xs := x0 + p.v
	c := contour{on(xs-p.v/2, y1)}
	c = corner(c, x1, y1, 1, 0, 0, -1, r, r)
	c = append(c, on(x1, y0), on(x1-p.v, y0))
	c = corner(c, x1-p.v, y1-p.h, 0, 1, -1, 0, r-p.h*0.92, r-p.v*0.92)
	p.fill(append(c, on(xs+tx, y1-p.h), on(xs, y1-p.h+ty), on(xs-p.v/2, y1-p.h+ty)))
}

// vee draws a V between x0 and x1. With y0 above y1 it is an inverted one.
func (p *pen) vee(x0, x1, y0, y1, d, foot float64) {
	mid := (x0 + x1) / 2
	run := mid - foot/2 - x0
	t := (mid - x0 - d) / run
	p.poly(x0, y1, x0+d, y1, mid, y1+(y0-y1)*t, x1-d, y1, x1, y1, mid+foot/2, y0, mid-foot/2, y0)
}

// slash draws a diagonal cut by two horizontals: d is its horizontal thickness,
// and xa and xb its left edge at ya and at yb.
func (p *pen) slash(xa, ya, xb, yb, d float64) {
	p.poly(xa, ya, xa+d, ya, xb+d, yb, xb, yb)
}

// each applies f to every point drawn from the contour number from on.
func (p *pen) each(from int, f func(x, y float64) (float64, float64)) {
	for i := from; i < len(p.c); i++ {
		before := p.c[i].area()
		for j := range p.c[i] {
			p.c[i][j].x, p.c[i][j].y = f(p.c[i][j].x, p.c[i][j].y)
		}
		if before*p.c[i].area() < 0 {
			p.c[i] = p.c[i].reversed()
		}
	}
}

func (p *pen) shift(from int, dx, dy float64) {
	p.each(from, func(x, y float64) (float64, float64) { return x + dx, y + dy })
}

func (p *pen) mirror(from int, w float64) {
	p.each(from, func(x, y float64) (float64, float64) { return w - x, y })
}

func (p *pen) rotate(from int, w, h float64) {
	p.each(from, func(x, y float64) (float64, float64) { return w - x, h - y })
}
