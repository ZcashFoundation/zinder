(() => {
  const page = document.documentElement;
  const system = matchMedia('(prefers-color-scheme: dark)');
  let selected = 'default_theme';
  try {
    const saved = localStorage.getItem('mdbook-theme');
    if (['light', 'rust'].includes(saved)) selected = 'light';
    if (['navy', 'coal', 'ayu'].includes(saved)) selected = 'navy';
  } catch {
    // Use the system theme if this origin cannot store preferences.
  }

  function applyTheme() {
    const dark = selected === 'default_theme' ? system.matches : selected === 'navy';
    page.dataset.theme = dark ? 'dark' : 'light';
  }

  applyTheme();
  system.addEventListener('change', applyTheme);
  document.addEventListener('DOMContentLoaded', () => {
    const picker = document.getElementById('theme');
    if (!picker) return;
    picker.value = selected;
    picker.parentElement.hidden = false;
    picker.addEventListener('change', () => {
      selected = picker.value;
      picker.parentElement.classList.add('changed');
      applyTheme();
      // Let mdBook update its syntax theme and saved preference together.
      const option = document.getElementById('mdbook-theme-' + selected);
      if (option) {
        option.click();
        return;
      }
      try {
        if (selected === 'default_theme') localStorage.removeItem('mdbook-theme');
        else localStorage.setItem('mdbook-theme', selected);
      } catch {
        // A preference can still apply to this page.
      }
    });
  });
})();
