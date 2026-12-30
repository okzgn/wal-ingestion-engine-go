// A small model of the engine: messages arrive, are written to disk, and leave for
// the backend. It follows the same rules as the real one, so nothing is lost and
// some messages are repeated when it is killed.
(() => {
  const demo = document.getElementById('demo');
  const text = demo.dataset;
  const part = (name) => demo.querySelector(`[data-${name}]`);
  const [sender, tape, backend] = [part('in'), part('tape'), part('out')];
  const button = (name) => demo.querySelector(`[data-do="${name}"]`);
  const TICK = 100;
  const CELLS = 48;
  const AT_ONCE = 5; // deliveries at the same time
  const CHECKPOINT = 4; // deliveries between two notes of the progress

  const cells = Array.from({ length: CELLS }, () => {
    const e = tape.appendChild(document.createElement('i'));
    return { e, state: '', n: 0, left: 0 };
  });
  const count = { ok: 0, delivered: 0, repeated: 0 };
  const pending = new Set(); // answered with 200 and not received yet
  const received = new Set(); // what the backend has seen
  let number = 100;
  let next = 0; // the cell that is written next
  let up = true; // the backend
  let dead = 0; // ticks until the engine is back
  let arrival = 2;
  let running = false;
  let unsaved = []; // delivered, and not noted down yet
  let timer = 0;

  const line = (list, a, b, kind) => {
    const li = document.createElement('li');
    li.className = kind;
    for (const t of [a, b]) li.appendChild(document.createElement('span')).textContent = t;
    list.prepend(li);
    while (list.children.length > 8) list.lastChild.remove();
  };
  const set = (c, state) => {
    c.state = state;
    c.e.className = state;
    c.e.textContent = c.n ? c.n % 1000 : '';
  };
  const waiting = () => cells.filter((c) => c.state === 'saved' || c.state === 'going');

  function arrive() {
    number++;
    if (dead) return line(sender, `#${number}`, text.noanswer, 'no');
    const c = cells[next];
    if (c.state === 'saved' || c.state === 'going') return line(sender, `#${number}`, '503', 'no');
    c.n = number;
    set(c, 'saved');
    c.e.classList.add('fresh');
    next = (next + 1) % CELLS;
    count.ok++;
    pending.add(number);
    line(sender, `#${number}`, '200', 'ok');
  }

  function receive(n) {
    received.add(n);
    pending.delete(n);
    count.delivered++;
    line(backend, `#${n}`, text.received, 'ok');
  }

  function deliver() {
    const going = cells.filter((c) => c.state === 'going');
    for (const c of going) {
      if (--c.left > 0) continue;
      if (!up) { // it failed: it stays on disk and is tried again
        set(c, 'saved');
        continue;
      }
      if (received.has(c.n)) {
        count.repeated++;
        line(backend, `#${c.n}`, text.repeated, '');
      } else {
        receive(c.n);
      }
      set(c, 'done');
      unsaved.push(c);
      if (unsaved.length >= CHECKPOINT) unsaved = [];
    }
    if (!up) return;
    const free = AT_ONCE - cells.filter((c) => c.state === 'going').length;
    const saved = cells.filter((c) => c.state === 'saved').sort((a, b) => a.n - b.n);
    // It lets a few gather, as the engine does until it closes the file.
    if (saved.length < 4 && going.length === 0 && Math.random() > 0.12) return;
    for (const c of saved.slice(0, free)) {
      c.left = 4 + Math.floor(Math.random() * 5);
      set(c, 'going');
    }
  }

  function show() {
    const kept = new Set(waiting().map((c) => c.n));
    const lost = [...pending].filter((n) => !kept.has(n)).length;
    for (const [name, n] of Object.entries({ ...count, waiting: kept.size, lost })) {
      demo.querySelector(`[data-n="${name}"]`).textContent = n;
    }
    cells.forEach((c, i) => c.e.classList.toggle('head', i === next && !c.state.match(/saved|going/)));
  }

  function tick() {
    if (--arrival <= 0) {
      arrive();
      arrival = 3 + Math.floor(Math.random() * 4);
    }
    if (dead) {
      if (--dead === 0) {
        demo.classList.remove('dead');
        button('kill').disabled = false;
        button('kill').textContent = text.kill;
      }
    } else {
      deliver();
    }
    show();
  }

  function kill() {
    dead = 22;
    demo.classList.add('dead');
    button('kill').disabled = true;
    button('kill').textContent = text.killed;
    // What was on its way had reached the backend or not: the engine cannot know,
    // so it will deliver it again. The same goes for what it had not noted down.
    for (const c of cells) {
      if (c.state !== 'going') continue;
      if (up && c.left < 4 && !received.has(c.n)) {
        receive(c.n);
      }
      set(c, 'saved');
    }
    for (const c of unsaved) if (c.state === 'done') set(c, 'saved');
    unsaved = [];
    show();
  }

  function run(on) {
    running = on;
    clearInterval(timer);
    if (on) timer = setInterval(() => { if (!document.hidden && seen) tick(); }, TICK);
    button('play').textContent = on ? text.pause : text.play;
    demo.classList.toggle('paused', !on); // the drawing of the title stops too
  }

  button('backend').addEventListener('click', () => {
    up = !up;
    button('backend').textContent = up ? text.down : text.up;
    part('state').hidden = up;
    if (!running) run(true);
  });
  button('kill').addEventListener('click', () => {
    kill();
    if (!running) run(true);
  });
  button('play').addEventListener('click', () => run(!running));

  let seen = true;
  new IntersectionObserver(([e]) => { seen = e.isIntersecting; }).observe(demo);
  demo.hidden = false;
  for (let i = 0; i < 90; i++) tick(); // it does not start empty
  // Whoever asks for less motion starts it by hand.
  run(!matchMedia('(prefers-reduced-motion: reduce)').matches);
})();
