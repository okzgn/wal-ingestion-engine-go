package main

import (
	"fmt"
	"html"
	"regexp"
	"strings"
	"unicode"
)

// This is not a Markdown library: it knows what the documents of this repository
// use, and fails with the line of what it does not know instead of guessing.

// section is what a heading covers. The search looks for sections, not pages.
type section struct {
	level int
	title string // plain text
	id    string
	text  strings.Builder // plain text
	names []string        // settings, metrics and so on that its tables explain
}

type document struct {
	title    string
	lead     string // first paragraph, plain text
	html     string
	sections []*section
}

type renderer struct {
	link func(target string) (string, error) // where a link goes in the site
	doc  *document
	out  strings.Builder
	ids  map[string]int
	err  error
}

var (
	reHeading = regexp.MustCompile(`^(#{1,4}) +(.+)$`)
	reFence   = regexp.MustCompile("^```([a-z]*)$")
	reItem    = regexp.MustCompile(`^([-*]|\d+\.) +(.*)$`)
	reDivider = regexp.MustCompile(`^\|[ :|-]+\|$`)
	reTask    = regexp.MustCompile(`^\[ \] +`)
	reName    = regexp.MustCompile("^`([^` ]+)`$")
	reTag     = regexp.MustCompile(`<[a-zA-Z/!]`)
)

func render(src string, link func(string) (string, error)) (*document, error) {
	r := &renderer{link: link, doc: &document{}, ids: map[string]int{}}
	r.blocks(strings.Split(strings.ReplaceAll(src, "\r\n", "\n"), "\n"), true)
	r.doc.html = r.out.String()
	if r.err == nil && r.doc.title == "" {
		r.err = fmt.Errorf("the document has no title")
	}
	return r.doc, r.err
}

func (r *renderer) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf(format, args...)
	}
}

func indent(l string) int { return len(l) - len(strings.TrimLeft(l, " ")) }

func blank(l string) bool { return strings.TrimSpace(l) == "" }

// opens tells whether a line starts a block, so that it cannot be the rest of a
// paragraph.
func opens(l string) bool {
	return reHeading.MatchString(l) || strings.HasPrefix(l, "```") || strings.HasPrefix(l, "|") || reItem.MatchString(l)
}

func (r *renderer) blocks(lines []string, top bool) {
	for i := 0; i < len(lines) && r.err == nil; {
		l := lines[i]
		switch {
		case blank(l):
			i++
		case reHeading.MatchString(l):
			m := reHeading.FindStringSubmatch(l)
			r.heading(len(m[1]), m[2])
			i++
		case strings.HasPrefix(l, "```"):
			i = r.code(lines, i)
		case strings.HasPrefix(l, "|"):
			i = r.table(lines, i)
		case reItem.MatchString(l):
			i = r.list(lines, i)
		case indent(l) > 0 || strings.HasPrefix(l, ">") || strings.HasPrefix(l, "---"):
			r.fail("not supported: %q", l)
		default:
			start := i
			for i++; i < len(lines) && !blank(lines[i]) && !opens(lines[i]); i++ {
			}
			p := strings.Join(lines[start:i], " ")
			if top && strings.Contains(p, "[Back to the README]") || strings.Contains(p, "[Volver al README]") {
				continue // the header of the site does this
			}
			if top && r.doc.lead == "" {
				r.doc.lead = plain(p)
			}
			r.out.WriteString("<p>" + r.inline(p) + "</p>\n")
			r.text(plain(p))
		}
	}
}

// text adds what a reader could search for to the current section.
func (r *renderer) text(s string) {
	if n := len(r.doc.sections); n > 0 {
		b := &r.doc.sections[n-1].text
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(s)
	}
}

// slug makes the anchor of a heading as GitHub does, so that the links of the
// documents work in both places.
func slug(title string) string {
	var b strings.Builder
	for _, c := range strings.ToLower(title) {
		switch {
		case unicode.IsLetter(c), unicode.IsDigit(c), c == '_', c == '-':
			b.WriteRune(c)
		case c == ' ':
			b.WriteByte('-')
		}
	}
	return b.String()
}

func (r *renderer) heading(level int, src string) {
	title := plain(src)
	id := slug(title)
	n := r.ids[id]
	r.ids[id]++
	if n > 0 {
		id = fmt.Sprintf("%s-%d", id, n)
	}
	r.doc.sections = append(r.doc.sections, &section{level: level, title: title, id: id})
	if level == 1 {
		if r.doc.title != "" {
			r.fail("two titles: %q and %q", r.doc.title, title)
		}
		r.doc.title = title
		return // the template shows it
	}
	fmt.Fprintf(&r.out, "<h%d id=\"%s\">%s<a class=\"anchor\" href=\"#%s\" aria-label=\"#\">#</a></h%d>\n",
		level, id, r.inline(src), id, level)
}

func (r *renderer) code(lines []string, i int) int {
	m := reFence.FindStringSubmatch(lines[i])
	if m == nil {
		r.fail("not supported: %q", lines[i])
		return i
	}
	start := i + 1
	for i = start; i < len(lines) && lines[i] != "```"; i++ {
	}
	if i == len(lines) {
		r.fail("a block of code is not closed")
		return i
	}
	body := strings.Join(lines[start:i], "\n")
	r.out.WriteString(codeBlock(m[1], body))
	r.text(body)
	return i + 1
}

func codeBlock(lang, body string) string {
	class := "code"
	if lang == "" || lang == "text" {
		class += " plain"
	}
	return fmt.Sprintf("<div class=\"%s\"><pre tabindex=\"0\"><code>%s</code></pre></div>\n", class, highlight(lang, body))
}

// cells splits the row of a table. A bar inside code does not separate.
func cells(l string) []string {
	var out []string
	var b strings.Builder
	in := false
	l = strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(l), "|"), "|")
	for i := 0; i < len(l); i++ {
		switch {
		case l[i] == '\\' && i+1 < len(l) && l[i+1] == '|':
			b.WriteByte('|')
			i++
		case l[i] == '|' && !in:
			out = append(out, strings.TrimSpace(b.String()))
			b.Reset()
		default:
			if l[i] == '`' {
				in = !in
			}
			b.WriteByte(l[i])
		}
	}
	return append(out, strings.TrimSpace(b.String()))
}

func (r *renderer) table(lines []string, i int) int {
	if i+1 >= len(lines) || !reDivider.MatchString(lines[i+1]) {
		r.fail("a table without a divider: %q", lines[i])
		return i
	}
	head := cells(lines[i])
	var align []string
	for _, c := range cells(lines[i+1]) {
		a := ""
		switch {
		case strings.HasPrefix(c, ":") && strings.HasSuffix(c, ":"):
			a = ` class="center"`
		case strings.HasSuffix(c, ":"):
			a = ` class="right"`
		}
		align = append(align, a)
	}
	// A cell carries the name of its column where a phone has to show it.
	row := func(tag string, cs []string) {
		if len(cs) != len(align) {
			r.fail("a row with %d cells in a table with %d columns: %q", len(cs), len(align), cs)
			return
		}
		r.out.WriteString("<tr>")
		for j, c := range cs {
			label := ""
			if tag == "td" && j > 0 && (len(cs) > 3 || j < len(cs)-1) {
				label = fmt.Sprintf(" data-label=\"%s\"", html.EscapeString(plain(head[j])))
			}
			fmt.Fprintf(&r.out, "<%s%s%s>%s</%s>", tag, align[j], label, r.inline(c), tag)
			r.text(plain(c))
		}
		r.out.WriteString("</tr>\n")
	}
	r.out.WriteString("<div class=\"table\" tabindex=\"0\"><table><thead>\n")
	row("th", head)
	r.out.WriteString("</thead><tbody>\n")
	for i += 2; i < len(lines) && strings.HasPrefix(lines[i], "|"); i++ {
		cs := cells(lines[i])
		// "| **Disk** | |" is a title inside the table.
		if len(cs) == 2 && cs[1] == "" && strings.HasPrefix(cs[0], "**") {
			fmt.Fprintf(&r.out, "<tr class=\"group\"><th colspan=\"2\">%s</th></tr>\n", html.EscapeString(plain(cs[0])))
			continue
		}
		if m := reName.FindStringSubmatch(cs[0]); m != nil && len(r.doc.sections) > 0 {
			s := r.doc.sections[len(r.doc.sections)-1]
			s.names = append(s.names, m[1])
		}
		row("td", cs)
	}
	r.out.WriteString("</tbody></table></div>\n")
	return i
}

func (r *renderer) list(lines []string, i int) int {
	ordered := lines[i][0] >= '0' && lines[i][0] <= '9'
	tag := "ul"
	if ordered {
		tag = "ol"
	}
	r.out.WriteString("<" + tag + ">\n")
	for i < len(lines) {
		m := reItem.FindStringSubmatch(lines[i])
		if m == nil || (m[1][0] >= '0' && m[1][0] <= '9') != ordered {
			break
		}
		depth := len(m[1]) + 1
		body := []string{m[2]}
		loose := false
		for i++; i < len(lines); i++ {
			l := lines[i]
			if blank(l) {
				// The item goes on after a blank line only if what follows is
				// indented.
				if i+1 < len(lines) && !blank(lines[i+1]) && indent(lines[i+1]) >= depth {
					body = append(body, "")
					loose = true
					continue
				}
				break
			}
			if indent(l) >= depth {
				body = append(body, l[depth:])
				continue
			}
			if indent(l) == 0 && opens(l) {
				break
			}
			body = append(body, strings.TrimLeft(l, " "))
		}
		r.item(body, loose)
		for i < len(lines) && blank(lines[i]) && i+1 < len(lines) && reItem.MatchString(lines[i+1]) {
			i++
		}
	}
	r.out.WriteString("</" + tag + ">\n")
	return i
}

func (r *renderer) item(body []string, loose bool) {
	if reTask.MatchString(body[0]) {
		body[0] = reTask.ReplaceAllString(body[0], "")
		r.out.WriteString("<li class=\"task\">")
	} else {
		r.out.WriteString("<li>")
	}
	if loose {
		r.blocks(body, false)
	} else {
		// The text of the item, and then the lists inside it.
		n := 1
		for n < len(body) && !opens(body[n]) {
			n++
		}
		p := strings.Join(body[:n], " ")
		r.out.WriteString(r.inline(p))
		r.text(plain(p))
		r.blocks(body[n:], false)
	}
	r.out.WriteString("</li>\n")
}

// inline renders the text of a paragraph: code, links, bold and italics.
func (r *renderer) inline(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		rest := s[i:]
		switch {
		case rest[0] == '\\' && len(rest) > 1 && strings.IndexByte("\\`*_[]<>|", rest[1]) >= 0:
			b.WriteString(html.EscapeString(rest[1:2]))
			i += 2
		case rest[0] == '`':
			end := strings.IndexByte(rest[1:], '`')
			if end < 0 {
				r.fail("code that is not closed: %q", s)
				return ""
			}
			b.WriteString("<code>" + breakable(html.EscapeString(rest[1:1+end])) + "</code>")
			i += end + 2
		case strings.HasPrefix(rest, "**"):
			end := strings.Index(rest[2:], "**")
			if end < 0 {
				r.fail("bold that is not closed: %q", s)
				return ""
			}
			b.WriteString("<strong>" + r.inline(rest[2:2+end]) + "</strong>")
			i += end + 4
		case rest[0] == '*' && len(rest) > 1 && rest[1] != ' ':
			end := strings.IndexByte(rest[1:], '*')
			if end < 0 {
				r.fail("italics that are not closed: %q", s)
				return ""
			}
			b.WriteString("<em>" + r.inline(rest[1:1+end]) + "</em>")
			i += end + 2
		case rest[0] == '[':
			text, target, n := parseLink(rest)
			if n == 0 {
				b.WriteByte('[')
				i++
				break
			}
			href, err := r.link(target)
			if err != nil {
				r.fail("%w", err)
				return ""
			}
			fmt.Fprintf(&b, "<a href=\"%s\">%s</a>", html.EscapeString(href), r.inline(text))
			i += n
		default:
			if reTag.MatchString(rest) && reTag.FindStringIndex(rest)[0] == 0 {
				r.fail("HTML is not supported: %q", s)
				return ""
			}
			n := strings.IndexAny(rest[1:], "\\`*[<") + 1
			if n == 0 {
				n = len(rest)
			}
			b.WriteString(html.EscapeString(rest[:n]))
			i += n
		}
	}
	return b.String()
}

// breakable lets long names of settings and paths wrap in a narrow screen.
func breakable(s string) string {
	if len(s) < 20 {
		return s
	}
	return strings.NewReplacer("_", "_<wbr>", "/", "/<wbr>").Replace(s)
}

// parseLink reads "[text](target)" and returns how long it is.
func parseLink(s string) (text, target string, n int) {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '[':
			depth++
		case ']':
			depth--
			if depth > 0 {
				continue
			}
			if i+1 >= len(s) || s[i+1] != '(' {
				return "", "", 0
			}
			end := strings.IndexByte(s[i:], ')')
			if end < 0 {
				return "", "", 0
			}
			return s[1:i], s[i+2 : i+end], i + end + 1
		}
	}
	return "", "", 0
}

// plain is the text without the marks.
func plain(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		switch s[i] {
		case '`':
			if end := strings.IndexByte(s[i+1:], '`'); end >= 0 {
				b.WriteString(s[i+1 : i+1+end])
				i += end + 2
				continue
			}
		case '[':
			if text, _, n := parseLink(s[i:]); n > 0 {
				b.WriteString(plain(text))
				i += n
				continue
			}
		case '*':
			i++
			continue
		case '\\':
			i++
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
}

var languages = map[string]*regexp.Regexp{}

func init() {
	const str = `"(?:\\.|[^"\\])*"|'[^'\n]*'`
	for lang, parts := range map[string][3]string{
		"bash":       {`(?m)(?:^|[ \t])#.*$`, str, `\b[A-Z][A-Z_]{2,}(?:=)|\$[A-Za-z_]+`},
		"powershell": {`(?m)(?:^|[ \t])#.*$`, str, `\B-[A-Z][A-Za-z]+`},
		"yaml":       {`(?m)(?:^|[ \t])#.*$`, str, `[A-Za-z]+:`},
		"json":       {`//.*$`, str, `\b(?:true|false|null)\b`},
		"go":         {`//.*`, str + "|`[^`]*`", `\b(?:type|interface|func|return|error|string|byte|package|import)\b`},
		"python":     {`#.*`, str, `\b(?:from|import|class|def|self|int|print)\b`},
	} {
		languages[lang] = regexp.MustCompile("(" + parts[0] + ")|(" + parts[1] + ")|(" + parts[2] + ")")
	}
}

// highlight marks comments, strings and names. It is enough for the examples.
func highlight(lang, body string) string {
	re := languages[lang]
	if re == nil {
		return html.EscapeString(body)
	}
	var b strings.Builder
	at := 0
	for _, m := range re.FindAllStringSubmatchIndex(body, -1) {
		b.WriteString(html.EscapeString(body[at:m[0]]))
		for g, class := range []string{"c", "s", "k"} {
			if m[2+2*g] >= 0 {
				fmt.Fprintf(&b, "<span class=\"%s\">%s</span>", class, html.EscapeString(body[m[0]:m[1]]))
			}
		}
		at = m[1]
	}
	b.WriteString(html.EscapeString(body[at:]))
	return b.String()
}
