package main

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	"io/fs"
	"path"
	"regexp"
	"strings"
)

//go:embed assets templates text
var embedded embed.FS

const repository = "https://github.com/okzgn/wal-ingestion-engine-go"

// guides are in the order in which one needs them.
var guides = []string{
	"webhooks", "backend", "deployment", "operations", "configuration", "how-it-works", "upgrading", "development",
}

// project are the documents that exist only in English.
var project = []struct{ name, src string }{
	{"changelog", "CHANGELOG.md"},
	{"benchmarks", "docs/benchmarks.md"},
	{"regressions", "docs/regressions.md"},
	{"security", "SECURITY.md"},
}

// page is a document that becomes a page of the site.
type page struct {
	name, lang string
	src        string // in the repository
	out        string // in the site
	doc        *document
}

type site struct {
	repo  fs.FS
	url   string
	text  map[string]map[string]string // by language
	pages []*page
	files map[string][]byte
	tmpl  *template.Template
}

// build returns the files of the site.
func build(repo fs.FS, url string) (map[string][]byte, error) {
	s := &site{repo: repo, url: strings.TrimSuffix(url, "/") + "/", files: map[string][]byte{}, text: map[string]map[string]string{}}
	for _, lang := range []string{"en", "es"} {
		b, err := embedded.ReadFile("text/" + lang + ".json")
		if err != nil {
			return nil, err
		}
		m := map[string]string{}
		if err := json.Unmarshal(b, &m); err != nil {
			return nil, fmt.Errorf("text/%s.json: %w", lang, err)
		}
		s.text[lang] = m
	}
	for _, g := range guides {
		s.pages = append(s.pages, &page{name: g, lang: "en", src: "docs/" + g + ".md", out: "guides/" + g + ".html"})
	}
	for _, g := range guides {
		s.pages = append(s.pages, &page{name: g, lang: "es", src: "docs/es/" + g + ".md", out: "es/guides/" + g + ".html"})
	}
	for _, p := range project {
		s.pages = append(s.pages, &page{name: p.name, lang: "en", src: p.src, out: p.name + ".html"})
	}
	for _, step := range []func() error{s.assets, s.render, s.write, s.search, s.sitemap} {
		if err := step(); err != nil {
			return nil, err
		}
	}
	return s.files, nil
}

func (s *site) assets() error {
	return fs.WalkDir(embedded, "assets", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		s.files[name], err = embedded.ReadFile(name)
		return err
	})
}

// relative is the way from one file of the site to another, so that it works
// wherever it is published.
func relative(from, to string) string {
	rel := strings.Repeat("../", strings.Count(from, "/")) + to
	if dir := path.Dir(from) + "/"; strings.HasPrefix(to, dir) {
		rel = strings.TrimPrefix(to, dir)
	}
	if rel = strings.TrimSuffix(rel, "index.html"); rel == "" {
		return "./"
	}
	return rel
}

// link says where a link of a document goes in the site: another page of it, or
// the file in GitHub.
func (s *site) link(p *page, target string) (string, error) {
	if strings.HasPrefix(target, "http") || strings.HasPrefix(target, "#") {
		return target, nil
	}
	file, anchor, found := strings.Cut(target, "#")
	if found {
		anchor = "#" + anchor
	}
	file = path.Join(path.Dir(p.src), file)
	switch file {
	case "README.md":
		return relative(p.out, "index.html"), nil
	case "README.es.md":
		return relative(p.out, "es/index.html"), nil
	}
	for _, q := range s.pages {
		if q.src == file {
			return relative(p.out, q.out) + anchor, nil
		}
	}
	if _, err := fs.Stat(s.repo, file); err != nil {
		return "", fmt.Errorf("%s: a link to %s, which does not exist", p.src, target)
	}
	return repository + "/blob/main/" + file + anchor, nil
}

func (s *site) render() error {
	for _, p := range s.pages {
		b, err := fs.ReadFile(s.repo, p.src)
		if err != nil {
			return err
		}
		p.doc, err = render(string(b), func(t string) (string, error) { return s.link(p, t) })
		if err != nil {
			return fmt.Errorf("%s: %w", p.src, err)
		}
	}
	return nil
}

// view is what a template sees.
type view struct {
	site  *site
	Lang  string
	Page  string // name of the document, or "home"
	Title string
	About string
	out   string
	other string // the same page in the other language
	src   string
	Doc   *document
}

// To is the way to a file of the site. GitHub shows 404.html at any address, so
// that page cannot use relative ones.
func (v *view) To(o string) string {
	if v.Page == "404" {
		_, rest, _ := strings.Cut(v.site.url, "://")
		return rest[strings.Index(rest, "/"):] + strings.TrimSuffix(o, "index.html")
	}
	return relative(v.out, o)
}

func (v *view) Root() string        { return v.To("") }
func (v *view) Home() string        { return v.To(v.dir() + "index.html") }
func (v *view) Other() string       { return v.To(v.other) }
func (v *view) URL() string         { return v.site.url + strings.TrimSuffix(v.out, "index.html") }
func (v *view) Site() string        { return v.site.url }
func (v *view) Repository() string  { return repository }
func (v *view) Source() string      { return repository + "/blob/main/" + v.src }
func (v *view) HTML() template.HTML { return template.HTML(v.Doc.html) } //nolint:gosec // made by render, which escapes

func (v *view) OtherURL() string {
	return v.site.url + strings.TrimSuffix(v.other, "index.html")
}

// Translated tells whether the page exists in both languages.
func (v *view) Translated() bool {
	return v.Page == "home" || strings.HasSuffix(v.other, "/"+v.Page+".html")
}

func (v *view) dir() string {
	if v.Lang == "es" {
		return "es/"
	}
	return ""
}

// T is a text of the interface in the language of the page. Only `code` and links
// written as in Markdown are allowed in it.
func (v *view) T(key string) (template.HTML, error) {
	t, ok := v.site.text[v.Lang][key]
	if !ok {
		return "", fmt.Errorf("text/%s.json has no %q", v.Lang, key)
	}
	r := &renderer{doc: &document{}, link: func(target string) (string, error) {
		if strings.HasPrefix(target, "http") {
			return target, nil
		}
		return v.Home() + target, nil
	}}
	h := r.inline(t)
	return template.HTML(h), r.err //nolint:gosec // made by inline, which escapes
}

// Plain is a text that is not for reading, such as an address.
func (v *view) Plain(key string) (string, error) {
	t, ok := v.site.text[v.Lang][key]
	if !ok {
		return "", fmt.Errorf("text/%s.json has no %q", v.Lang, key)
	}
	return t, nil
}

// Guide links to a guide, and to a section of it if it has one.
func (v *view) Guide(name string) string {
	name, anchor, found := strings.Cut(name, "#")
	if found {
		anchor = "#" + anchor
	}
	return v.To(v.dir()+"guides/"+name+".html") + anchor
}

type entry struct {
	Name, Title, URL string
	Current          bool
}

func (v *view) Guides() []entry {
	var out []entry
	for _, p := range v.site.pages {
		if p.lang == v.Lang && strings.Contains(p.out, "guides/") {
			out = append(out, entry{p.name, p.doc.title, v.To(p.out), p.name == v.Page})
		}
	}
	return out
}

func (v *view) Project() []entry {
	var out []entry
	for _, p := range v.site.pages[2*len(guides):] {
		title := v.site.text[v.Lang]["project."+p.name]
		out = append(out, entry{p.name, title, v.To(p.out), p.name == v.Page})
	}
	return out
}

// Neighbours are the guides before and after this one.
func (v *view) Neighbours() [2]*entry {
	var out [2]*entry
	g := v.Guides()
	for i := range g {
		if !g[i].Current {
			continue
		}
		if i > 0 {
			out[0] = &g[i-1]
		}
		if i+1 < len(g) {
			out[1] = &g[i+1]
		}
	}
	return out
}

type heading struct {
	Title, ID string
	Level     int
}

// Contents are the headings of the page. A long document shows only the first
// level.
func (v *view) Contents() []heading {
	var out []heading
	deepest := 3
	if len(v.Doc.sections) > 24 {
		deepest = 2
	}
	for _, x := range v.Doc.sections {
		if x.level > 1 && x.level <= deepest {
			out = append(out, heading{x.title, x.id, x.level})
		}
	}
	return out
}

var reReadmeCode = regexp.MustCompile("(?s)```([a-z]+)\n(.*?)\n```")

// Code is the example of the README that contains a text. The home page does not
// have examples of its own, so they cannot differ.
func (v *view) Code(contains string) (template.HTML, error) {
	b, err := fs.ReadFile(v.site.repo, "README.md")
	if err != nil {
		return "", err
	}
	for _, m := range reReadmeCode.FindAllStringSubmatch(strings.ReplaceAll(string(b), "\r\n", "\n"), -1) {
		if strings.Contains(m[2], contains) {
			return template.HTML(codeBlock(m[1], m[2])), nil //nolint:gosec // made by codeBlock, which escapes
		}
	}
	return "", fmt.Errorf("README.md has no example with %q", contains)
}

func (s *site) write() error {
	var err error
	if s.tmpl, err = template.ParseFS(embedded, "templates/*.html"); err != nil {
		return err
	}
	for _, lang := range []string{"en", "es"} {
		home, other := "index.html", "es/index.html"
		if lang == "es" {
			home, other = other, home
		}
		v := &view{site: s, Lang: lang, Page: "home", out: home, other: other, src: "README.md"}
		v.Title, v.About = s.text[lang]["title"], s.text[lang]["about"]
		if err := s.page("home.html", v); err != nil {
			return err
		}
	}
	for i, p := range s.pages {
		v := &view{site: s, Lang: p.lang, Page: p.name, Title: p.doc.title, About: p.doc.lead, out: p.out, src: p.src, Doc: p.doc}
		switch n := len(guides); {
		case i < n:
			v.other = s.pages[i+n].out
		case i < 2*n:
			v.other = s.pages[i-n].out
		default:
			v.other = "es/index.html"
		}
		if err := s.page("guide.html", v); err != nil {
			return err
		}
	}
	v := &view{site: s, Lang: "en", Page: "404", Title: "404", out: "404.html", other: "es/index.html"}
	return s.page("404.html", v)
}

func (s *site) page(tmpl string, v *view) error {
	var b bytes.Buffer
	if err := s.tmpl.ExecuteTemplate(&b, tmpl, v); err != nil {
		return err
	}
	s.files[v.out] = b.Bytes()
	return nil
}

// search writes what the search box looks into: a list of sections for each
// language. The documents that exist only in English are in both.
func (s *site) search() error {
	type found struct {
		Page  string   `json:"p"`
		Title string   `json:"t"`
		URL   string   `json:"u"`
		Text  string   `json:"x"`
		Names []string `json:"n,omitempty"`
		Lang  string   `json:"l,omitempty"`
	}
	for _, lang := range []string{"en", "es"} {
		var all []found
		for i, p := range s.pages {
			if p.lang != lang && i < 2*len(guides) {
				continue
			}
			for _, x := range p.doc.sections {
				f := found{Page: p.doc.title, Title: x.title, URL: p.out + "#" + x.id, Text: x.text.String(), Names: x.names}
				if x.level == 1 {
					f.URL = p.out
				}
				if p.lang != lang {
					f.Lang = p.lang
				}
				all = append(all, f)
			}
		}
		b, err := json.Marshal(all)
		if err != nil {
			return err
		}
		s.files["search/"+lang+".json"] = b
	}
	return nil
}

func (s *site) sitemap() error {
	var b strings.Builder
	b.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<urlset xmlns=\"http://www.sitemaps.org/schemas/sitemap/0.9\">\n")
	add := func(out string) {
		fmt.Fprintf(&b, "<url><loc>%s%s</loc></url>\n", s.url, strings.TrimSuffix(out, "index.html"))
	}
	add("index.html")
	add("es/index.html")
	for _, p := range s.pages {
		add(p.out)
	}
	b.WriteString("</urlset>\n")
	s.files["sitemap.xml"] = []byte(b.String())
	return nil
}
