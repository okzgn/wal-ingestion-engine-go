// Runs before the page is drawn, so that it does not flash in the wrong colours.
(() => {
  let theme = null;
  try { theme = localStorage.getItem('theme'); } catch { /* storage is off */ }
  document.documentElement.dataset.theme = theme === 'light' || theme === 'dark' ? theme : 'auto';
})();
