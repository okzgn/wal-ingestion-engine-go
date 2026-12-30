// Command font draws Bitácora, the typeface of the website, and writes it as WOFF
// files:
//
//	go run ./tools/font tools/site/assets
//
// The letters are drawn by the code in this folder, not taken from another
// typeface. "Bitácora" is Spanish for logbook, which is what the engine keeps.
package main

import (
	"fmt"
	"os"
	"slices"
)

const licence = "Copyright 2026 OKZGN. MIT License."

type weight struct {
	name  string
	class int
	pen   pen
	// The space on the side of each kind of letter.
	bearing map[side]float64
}

var weights = []weight{
	{"Regular", 400, pen{v: 84, h: 74}, map[side]float64{stem: 74, round: 46, diag: 14, open: 34, tail: -62}},
	{"Bold", 700, pen{v: 134, h: 108, grow: 36}, map[side]float64{stem: 60, round: 36, diag: 6, open: 26, tail: -74}},
}

func (w weight) shapes() []shape {
	out := []shape{{advance: 600}, {r: ' ', advance: 240}, {r: '\u00a0', advance: 240}}
	box := w.pen
	box.rect(60, 0, 540, caps)
	box.hole(contour{on(60+box.v, box.h), on(540-box.v, box.h), on(540-box.v, caps-box.h), on(60+box.v, caps-box.h)})
	out[0].contours = box.c
	for _, g := range append(alphabet(), accents()...) {
		p := w.pen
		width := g.draw(&p)
		left, right := w.bearing[g.left], w.bearing[g.right]
		if g.r >= '0' && g.r <= '9' {
			left = (digitWidth + w.pen.grow*0.7 - width) / 2
			right = left
		}
		p.shift(0, left, 0)
		out = append(out, shape{g.r, round16(left + width + right), p.c})
	}
	slices.SortFunc(out[1:], func(a, b shape) int { return int(a.r - b.r) })
	return out
}

// pairs are the letters that leave a hole between them.
func pairs() []kern {
	var out []kern
	for _, c := range []struct {
		left, right string
		by          int
	}{
		{"AÁ", "VWY", -46}, {"AÁ", "TvwyQOCGU", -26}, {"VWY", "AÁ", -46}, {"T", "AÁ", -40},
		{"TVWY", "aceogqsáéóú", -44}, {"TVWY", "numruvwxyz", -34}, {"TVWYFP", ".,", -86},
		{"L", "TVWY", -62}, {"L", "vwyQOCG", -30}, {"FP", "AÁaeoáéó", -26}, {"rfvwy", ".,", -62},
		{"r", "aceogdqáéó", -18}, {"KX", "OCGQeoc", -26}, {"kx", "ceodgqáéó", -20}, {"vwy", "aceogdqáéó", -12},
		{"ceodgqáéó", "vwyx", -12}, {"R", "TVWY", -18}, {"OQD", "VWYTAX", -20}, {"VWYTAX", "OQCG", -20}, {"t", "o", -8},
	} {
		for _, l := range c.left {
			for _, r := range c.right {
				out = append(out, kern{l, r, c.by})
			}
		}
	}
	return out
}

func run(dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close() //nolint:errcheck // WriteFile already tells what fails
	for _, w := range weights {
		b, err := woff(font("Bitacora", w.name, w.class, w.shapes(), pairs(), licence))
		if err != nil {
			return err
		}
		if err := root.WriteFile(fmt.Sprintf("bitacora-%d.woff", w.class), b, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: font <folder>")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
