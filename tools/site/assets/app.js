// Theme, search and the small helps of every page. No dependencies.
const root = document.documentElement;
const $ = (selector, from = document) => from.querySelector(selector);
const make = (tag, props = {}, ...children) => {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
};

// ---- Theme: automatic, light and dark, in turns -----------------------------

const themeButton = $('#theme');
const bars = [...document.querySelectorAll('meta[name="theme-color"]')]; // light, dark
const colours = bars.map((b) => b.content);
const showTheme = () => {
  const d = themeButton.dataset;
  bars.forEach((b, i) => { b.content = colours[{ light: 0, dark: 1 }[root.dataset.theme] ?? i]; });
  const label = `${d.label}: ${d[root.dataset.theme]}`;
  themeButton.title = label;
  themeButton.setAttribute('aria-label', label);
};
themeButton.addEventListener('click', () => {
  const next = { auto: 'light', light: 'dark', dark: 'auto' }[root.dataset.theme] ?? 'auto';
  root.dataset.theme = next;
  try { localStorage.setItem('theme', next); } catch { /* it lasts as long as the page */ }
  showTheme();
});
showTheme();

// ---- Search -----------------------------------------------------------------

const dialog = $('#search');
const input = $('input', dialog);
const results = $('#results');
const status = $('.status', dialog);
let sections = null; // the index, once it has been downloaded
let selected = 0;

// fold drops case and accents letter by letter, so that a position in the folded
// text is the same position in the original.
const fold = (s) => Array.from(s, (c) => {
  const f = c.normalize('NFD')[0].toLowerCase();
  return f.length === c.length ? f : c;
}).join('');

async function load() {
  if (sections) return;
  const answer = await fetch(`${root.dataset.root}search/${dialog.dataset.lang}.json`);
  if (!answer.ok) throw new Error(answer.status);
  sections = (await answer.json()).map((s) => ({ ...s, title: fold(s.t), page: fold(s.p), body: fold(s.x), names: (s.n ?? []).map(fold) }));
}

// points says how much a section has to do with a word.
function points(s, w) {
  let n = 0;
  if (s.title === w || s.names.includes(w)) n = 60;
  else if (s.title.startsWith(w)) n = 40;
  else if (s.title.includes(w)) n = 30;
  if (s.body.includes(w)) n += 6 + Math.min(6, s.body.split(w).length - 1);
  if (n && s.page.includes(w)) n += 8;
  return n;
}

// stem drops the end of a word, so that "ignoring" finds "ignore", and "ignorar"
// finds "ignora".
const stem = (w) => (/^[a-z]{5,}$/.test(w) ? w.slice(0, w.endsWith('ing') ? -3 : -1 - (w.length > 6)) : w);

// match says how well a section answers, and with which words: whole or without
// their end. Each word that is missing halves the score.
function match(s, words) {
  let score = 0;
  let missing = 0;
  const used = [];
  for (const w of words) {
    let n = points(s, w);
    if (n) {
      used.push(w);
    } else {
      n = points(s, stem(w)) * 0.7;
      if (n) used.push(stem(w));
      else missing++;
    }
    score += n;
  }
  return { s, used, score: score * 0.5 ** missing * (s.l ? 0.35 : 1) };
}

// marked is a text with the words highlighted.
function marked(text, folded, words) {
  const spans = [];
  for (const w of words) {
    for (let i = folded.indexOf(w); i >= 0; i = folded.indexOf(w, i + w.length)) spans.push([i, i + w.length]);
  }
  spans.sort((a, b) => a[0] - b[0]);
  const out = document.createDocumentFragment();
  let at = 0;
  for (const [from, to] of spans) {
    if (from < at) continue;
    out.append(text.slice(at, from), make('mark', { textContent: text.slice(from, to) }));
    at = to;
  }
  out.append(text.slice(at));
  return out;
}

function excerpt(s, words) {
  const first = Math.min(...words.map((w) => s.body.indexOf(w)).filter((i) => i >= 0), Infinity);
  let from = first === Infinity ? 0 : Math.max(0, first - 60);
  if (from > 0) from = s.x.indexOf(' ', from) + 1;
  const to = from + 220;
  return [(from > 0 ? '…' : '') + s.x.slice(from, to), (from > 0 ? '…' : '') + s.body.slice(from, to)];
}

function choose(i) {
  const all = results.children;
  if (!all.length) return input.removeAttribute('aria-activedescendant');
  all[selected]?.setAttribute('aria-selected', 'false');
  selected = (i + all.length) % all.length;
  all[selected].setAttribute('aria-selected', 'true');
  all[selected].scrollIntoView({ block: 'nearest' });
  input.setAttribute('aria-activedescendant', all[selected].id);
}

function search() {
  const all = fold(input.value).split(/\s+/).filter(Boolean);
  const long = all.filter((w) => w.length > 2);
  const words = long.length ? long : all; // "de" and "to" are everywhere
  results.replaceChildren();
  status.textContent = '';
  if (!words.length) {
    status.textContent = dialog.dataset.start;
    return;
  }
  if (!sections) return;
  const found = sections.map((s) => match(s, words)).filter((m) => m.score > 0)
    .sort((a, b) => b.score - a.score).slice(0, 14);
  if (!found.length) status.textContent = `${dialog.dataset.empty} “${input.value.trim()}”.`;
  results.append(...found.map(({ s, used }, i) => {
    const from = make('span', { className: 'from' }, s.t === s.p ? '' : s.p);
    if (s.l) from.append(make('i', { textContent: dialog.dataset.english }));
    const link = make('a', { href: root.dataset.root + s.u, tabIndex: -1 }, from,
      make('strong', {}, marked(s.t, s.title, used)), make('p', {}, marked(...excerpt(s, used), used)));
    const item = make('li', { id: `result-${i}` }, link);
    item.setAttribute('role', 'option');
    item.setAttribute('aria-selected', 'false');
    item.addEventListener('pointermove', () => { if (selected !== i) choose(i); });
    return item;
  }));
  selected = 0;
  results.scrollTop = 0;
  choose(0);
}

function open() {
  if (dialog.open) return;
  dialog.showModal();
  input.select();
  search();
  load().then(search, () => { status.textContent = dialog.dataset.failed; });
}

$('#find').addEventListener('click', open);
$('.close', dialog).addEventListener('click', () => dialog.close());
input.addEventListener('input', search);
input.addEventListener('keydown', (e) => {
  if (e.isComposing) return;
  if (e.key === 'ArrowDown') choose(selected + 1);
  else if (e.key === 'ArrowUp') choose(selected - 1);
  else if (e.key === 'Enter') $('a', results.children[selected] ?? results)?.click();
  else return;
  e.preventDefault();
});
results.addEventListener('click', () => dialog.close()); // the link may be in this page
dialog.addEventListener('click', (e) => { if (e.target === dialog) dialog.close(); });
document.addEventListener('keydown', (e) => {
  const typing = e.target.closest?.('input, textarea, [contenteditable]');
  if ((e.key.toLowerCase() === 'k' && (e.ctrlKey || e.metaKey)) || (e.key === '/' && !typing)) {
    e.preventDefault();
    open();
  }
});
if (/Mac|iPhone|iPad/.test(navigator.platform)) $('#find kbd').textContent = '⌘ K';

// ---- Copying the examples ---------------------------------------------------

const main = $('main');
for (const block of main.dataset.copy ? main.querySelectorAll('.code:not(.plain)') : []) {
  const button = make('button', { type: 'button', className: 'copy', textContent: main.dataset.copy });
  button.addEventListener('click', async () => {
    try {
      await navigator.clipboard.writeText($('code', block).textContent);
    } catch {
      getSelection().selectAllChildren($('code', block)); // left selected, to copy by hand
      return;
    }
    button.textContent = main.dataset.copied;
    button.classList.add('done');
    setTimeout(() => {
      button.textContent = main.dataset.copy;
      button.classList.remove('done');
    }, 1600);
  });
  block.append(button);
}

// ---- Where the reader is, in the contents of the page -----------------------

const contents = $('.contents');
if (contents) {
  const links = new Map([...contents.querySelectorAll('a')].map((a) => [decodeURIComponent(a.hash.slice(1)), a]));
  const heads = [...links.keys()].map((id) => document.getElementById(id)).filter(Boolean);
  let current = null;
  const update = () => {
    const passed = heads.filter((h) => h.getBoundingClientRect().top < 130);
    const link = links.get(passed.at(-1)?.id);
    if (link === current) return;
    current?.removeAttribute('aria-current');
    link?.setAttribute('aria-current', 'true');
    link?.scrollIntoView({ block: 'nearest' });
    current = link;
  };
  let queued = false;
  addEventListener('scroll', () => {
    if (queued) return;
    queued = true;
    requestAnimationFrame(() => { queued = false; update(); });
  }, { passive: true });
  update();
}
