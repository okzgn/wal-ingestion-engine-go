package main

import (
	"encoding/json"
	"html"
	"maps"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const testURL = "https://example.org/project/"

func built(t *testing.T) map[string][]byte {
	t.Helper()
	files, err := build(os.DirFS("../.."), testURL)
	if err != nil {
		t.Fatal(err)
	}
	return files
}

var (
	reRef = regexp.MustCompile(`(?:href|src)="([^"]*)"`)
	reID  = regexp.MustCompile(` id="([^"]*)"`)
)

// resolve finds the file and the anchor of a link of a page.
func resolve(from, link string) (file, anchor string) {
	if s, err := url.PathUnescape(link); err == nil {
		link = s
	}
	link, anchor, _ = strings.Cut(link, "#")
	switch {
	case link == "":
		return from, anchor
	case strings.HasPrefix(link, "/project/"): // the 404 page
		file = strings.TrimPrefix(link, "/project/")
	default:
		file = path.Join(path.Dir(from), link)
	}
	if file == "" || file == "." || strings.HasSuffix(link, "/") {
		file = path.Join(file, "index.html")
	}
	return file, anchor
}

func TestLinksLeadSomewhere(t *testing.T) {
	files := built(t)
	ids := map[string][]string{}
	for name, b := range files {
		for _, m := range reID.FindAllStringSubmatch(string(b), -1) {
			if slices.Contains(ids[name], m[1]) {
				t.Errorf("%s: two elements with the id %q", name, m[1])
			}
			ids[name] = append(ids[name], m[1])
		}
	}
	check := func(from, link string) {
		if strings.HasPrefix(link, "http") {
			return
		}
		file, anchor := resolve(from, link)
		if _, ok := files[file]; !ok {
			t.Errorf("%s: %q leads to %s, which does not exist", from, link, file)
		} else if anchor != "" && !slices.Contains(ids[file], anchor) {
			t.Errorf("%s: %q: %s has no such section", from, link, file)
		}
	}
	links := 0
	for name, b := range files {
		if !strings.HasSuffix(name, ".html") {
			continue
		}
		for _, m := range reRef.FindAllStringSubmatch(string(b), -1) {
			check(name, html.UnescapeString(m[1]))
			links++
		}
	}
	for _, lang := range []string{"en", "es"} {
		var found []struct {
			U string
			N []string
		}
		if err := json.Unmarshal(files["search/"+lang+".json"], &found); err != nil {
			t.Fatal(err)
		}
		if len(found) < 100 {
			t.Errorf("only %d sections to search in %s", len(found), lang)
		}
		names := map[string]string{}
		for _, f := range found {
			check("index.html", f.U)
			for _, n := range f.N {
				names[n] = f.U
			}
		}
		if !strings.Contains(names["SINK_URL"], "configuration.html#") {
			t.Errorf("the search does not know where SINK_URL is explained in %s: %q", lang, names["SINK_URL"])
		}
	}
	if links < 500 {
		t.Errorf("only %d links were checked: the test does not see them", links)
	}
}

// The header goes in this order: name, links, theme, search, GitHub, language.
func TestHeader(t *testing.T) {
	for name, b := range built(t) {
		if !strings.HasSuffix(name, ".html") {
			continue
		}
		at := 0
		for _, want := range []string{`<header`, `class="brand"`, `class="links"`, `id="theme"`, `id="find"`, `href="` + repository + `"`, `class="lang"`, `</header>`} {
			i := strings.Index(string(b)[at:], want)
			if i < 0 {
				t.Errorf("%s: the header does not have %s in its place", name, want)
				break
			}
			at += i
		}
	}
}

func TestLanguages(t *testing.T) {
	files := built(t)
	for _, g := range guides {
		en, es := string(files["guides/"+g+".html"]), string(files["es/guides/"+g+".html"])
		if !strings.Contains(en, `<html lang="en"`) || !strings.Contains(en, `href="../es/guides/`+g+`.html"`) {
			t.Errorf("%s: the English page does not lead to the Spanish one", g)
		}
		if !strings.Contains(es, `<html lang="es"`) || !strings.Contains(es, `href="../../guides/`+g+`.html"`) {
			t.Errorf("%s: the Spanish page does not lead to the English one", g)
		}
		for _, page := range []string{en, es} {
			if strings.Count(page, `rel="alternate"`) != 2 {
				t.Errorf("%s does not declare its two languages", g)
			}
			if strings.Contains(page, "README</a>") {
				t.Errorf("%s keeps the navigation of GitHub", g)
			}
		}
	}
	if strings.Contains(string(files["benchmarks.html"]), `rel="alternate"`) {
		t.Error("benchmarks.html declares a translation that does not exist")
	}

	text := map[string]map[string]string{}
	used := ""
	for _, lang := range []string{"en", "es"} {
		b, err := embedded.ReadFile("text/" + lang + ".json")
		if err != nil {
			t.Fatal(err)
		}
		m := map[string]string{}
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		text[lang] = m
	}
	en, es := slices.Sorted(maps.Keys(text["en"])), slices.Sorted(maps.Keys(text["es"]))
	if !slices.Equal(en, es) {
		t.Errorf("the two languages do not have the same texts:\n%q\n%q", en, es)
	}
	for _, name := range []string{"parts", "home", "guide", "404"} {
		b, err := embedded.ReadFile("templates/" + name + ".html")
		if err != nil {
			t.Fatal(err)
		}
		used += string(b)
	}
	for _, key := range en {
		made := strings.HasPrefix(key, "index.") || strings.HasPrefix(key, "project.") || key == "title" || key == "about"
		if !made && !strings.Contains(used, `"`+key+`"`) {
			t.Errorf("the text %q is not used", key)
		}
	}
}

func TestMarkdown(t *testing.T) {
	link := func(s string) (string, error) { return "to:" + s, nil }
	for _, c := range []struct{ name, src, want string }{
		{"text", "a **b** *c* `d_e|<f>` & g", "<p>a <strong>b</strong> <em>c</em> <code>d_e|&lt;f&gt;</code> &amp; g</p>\n"},
		{"link", "see [the `x`](a.md#b).", "<p>see <a href=\"to:a.md#b\">the <code>x</code></a>.</p>\n"},
		{"list", "- a\n  b\n- c\n  - d\n\ne", "<ul>\n<li>a b</li>\n<li>c<ul>\n<li>d</li>\n</ul>\n</li>\n</ul>\n<p>e</p>\n"},
		{"task", "- [ ] a", "<ul>\n<li class=\"task\">a</li>\n</ul>\n"},
		{"code in a list", "1. a\n\n   ```bash\n   b\n   ```\n2. c", "<ol>\n<li><p>a</p>\n<div class=\"code\"><pre tabindex=\"0\"><code>b</code></pre></div>\n</li>\n<li>c</li>\n</ol>\n"},
		{"table", "| A | B |\n|---|--:|\n| `x\\|y` | 1 |", "<div class=\"table\" tabindex=\"0\"><table><thead>\n<tr><th>A</th><th class=\"right\">B</th></tr>\n</thead><tbody>\n<tr><td><code>x|y</code></td><td class=\"right\">1</td></tr>\n</tbody></table></div>\n"},
		{"same heading twice", "## Añade_uno, dos\n## Añade_uno, dos", "<h2 id=\"añade_uno-dos\">Añade_uno, dos<a class=\"anchor\" href=\"#añade_uno-dos\" aria-label=\"#\">#</a></h2>\n<h2 id=\"añade_uno-dos-1\">Añade_uno, dos<a class=\"anchor\" href=\"#añade_uno-dos-1\" aria-label=\"#\">#</a></h2>\n"},
	} {
		d, err := render("# T\n\n"+c.src, link)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
		} else if d.html != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.name, d.html, c.want)
		}
	}
	// It says so when it does not know something, rather than publish it wrong.
	for _, src := range []string{"no title", "# T\n\n<b>x</b>", "# T\n\n> x", "# T\n\n```bash\nx", "# T\n\n`x", "# T\n\n    x", "# T\n\n| a |\n| b |", "# T\n\n# T"} {
		if _, err := render(src, link); err == nil {
			t.Errorf("%q was accepted", src)
		}
	}
}

func TestWriteOnlyReplacesASite(t *testing.T) {
	dir := t.TempDir() + "/out"
	files := map[string][]byte{"sitemap.xml": nil, "a/b/c.html": []byte("x")}
	for range 2 {
		if err := write(dir, files); err != nil {
			t.Fatal(err)
		}
	}
	if b, err := os.ReadFile(dir + "/a/b/c.html"); err != nil || string(b) != "x" {
		t.Errorf("%q, %v", b, err)
	}
	other := t.TempDir()
	if err := os.WriteFile(other+"/mine", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := write(other, files); err == nil {
		t.Error("it replaced a folder that is not a site")
	}
	if _, err := os.Stat(other + "/mine"); err != nil {
		t.Error(err)
	}
}
