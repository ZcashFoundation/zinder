(() => {
  const toolbar = document.getElementById('mdbook-menu-bar');
  const heading = document.querySelector('.book-heading');
  const content = document.getElementById('mdbook-content');
  const search = document.getElementById('mdbook-search-toggle');
  const searchbox = document.getElementById('mdbook-searchbar');
  const searchArea = document.getElementById('mdbook-search-wrapper');
  const menu = document.getElementById('book-menu');
  const sidebar = document.getElementById('mdbook-sidebar');
  const label = document.getElementById('mdbook-sidebar-toggle');
  const compact = matchMedia('(max-width: 1079px)');

  document.getElementById('mdbook-body-container').prepend(document.getElementById('book-skip'));
  content.tabIndex = -1;
  toolbar.setAttribute('role', 'banner');
  toolbar.querySelector('.menu-title').replaceWith(heading);
  const searchLabel = document.getElementById('search-label');
  search.replaceChildren(...searchLabel.childNodes);
  searchLabel.replaceWith(search);
  search.setAttribute('aria-label', 'Search docs');
  searchArea.setAttribute('role', 'search');
  searchArea.setAttribute('aria-label', 'Docs');
  searchbox.setAttribute('aria-label', 'Search docs');
  searchbox.setAttribute('aria-describedby', 'mdbook-searchresults-header');
  searchbox.placeholder = 'Search docs';
  heading.hidden = false;

  const links = toolbar.querySelector('.right-buttons');
  links.querySelector('a:not([rel="edit"]):not([href$="print.html"])')?.remove();
  for (const link of links.querySelectorAll('a')) {
    link.textContent = link.getAttribute('aria-label');
  }
  links.className = 'book-links';
  links.setAttribute('role', 'contentinfo');
  content.append(links);

  function syncMenu() {
    const open = label.getAttribute('aria-expanded') === 'true';
    // mdBook's swipe and resize handlers update ARIA without toggling the checkbox.
    label.control.checked = open;
    if (open && sidebar.style.display === 'none') sidebar.style.removeProperty('display');
    menu.setAttribute('aria-expanded', String(open));
    if (compact.matches && !open && sidebar.contains(document.activeElement)) menu.focus();
    sidebar.inert = !open;
    content.inert = compact.matches && open;
  }
  syncMenu();
  new MutationObserver(syncMenu).observe(label, { attributes: true, attributeFilter: ['aria-expanded'] });
  compact.addEventListener('change', syncMenu);
  menu.addEventListener('click', event => {
    menu.classList.add('changed');
    if (compact.matches && search.ariaExpanded === 'true') search.click();
    label.click();
    if (event.detail === 0 && label.getAttribute('aria-expanded') === 'true') {
      syncMenu();
      (sidebar.querySelector('a.active') || sidebar.querySelector('a[href]'))?.focus();
    }
  });
  searchbox.addEventListener('focus', () => {
    if (compact.matches && label.ariaExpanded === 'true') label.click();
    searchbox.scrollIntoView({ block: 'nearest' });
  });
  // mdBook moves the selection with a class, so the browser doesn't scroll it into view.
  const results = document.getElementById('mdbook-searchresults');
  new MutationObserver(() => {
    results.querySelector('li.focus')?.scrollIntoView({ block: 'nearest' });
  }).observe(results, { subtree: true, attributes: true, attributeFilter: ['class'] });
  document.addEventListener('keydown', event => {
    if (event.key === 'Escape' && !sidebar.inert && (compact.matches || sidebar.contains(event.target))) {
      label.click();
      menu.focus();
    } else if (event.key === 'Escape' && searchArea.contains(event.target)) {
      search.focus();
    }
  });
  document.addEventListener('click', event => {
    if (!compact.matches || label.ariaExpanded !== 'true' || menu.contains(event.target) || event.target === label || event.target === label.control) return;
    if (!sidebar.contains(event.target) || event.target.closest('a[href]')) label.click();
  });

  document.addEventListener('DOMContentLoaded', () => {
    sidebar.querySelector('a.active')?.setAttribute('aria-current', 'page');
    const chapters = [...sidebar.querySelectorAll('.chapter-link-wrapper > a[href]')];
    for (const link of content.querySelectorAll('.mobile-nav-chapters')) {
      const chapter = chapters.find(item => item.href === link.href);
      link.textContent = chapter?.textContent.trim() || link.title;
      if (chapter) link.setAttribute('aria-label', link.textContent + ', ' + link.title.toLowerCase());
    }
    for (const fold of sidebar.querySelectorAll('.chapter-fold-toggle')) {
      const item = fold.closest('li');
      fold.setAttribute('role', 'button');
      fold.setAttribute('aria-label', fold.previousElementSibling.textContent.trim() + ' sections');
      fold.firstElementChild.textContent = '';
      fold.tabIndex = 0;
      const syncFold = () => fold.setAttribute('aria-expanded', String(item.classList.contains('expanded')));
      syncFold();
      new MutationObserver(syncFold).observe(item, { attributes: true, attributeFilter: ['class'] });
    }
  });
  sidebar.addEventListener('keydown', event => {
    if (event.target.matches('.chapter-fold-toggle') && (event.key === 'Enter' || event.key === ' ')) {
      event.preventDefault();
      event.target.click();
    }
  });

  // mdBook caches the search script by ID, including an unsuccessful load.
  const failed = document.createElement('p');
  failed.className = 'search-error';
  failed.setAttribute('role', 'alert');
  searchArea.append(failed);
  window.addEventListener('error', event => {
    if (event.target?.id !== 'mdbook-search-index') return;
    event.target.remove();
    searchbox.form.classList.remove('searching');
    const retry = document.createElement('button');
    retry.type = 'button';
    retry.textContent = 'Try again';
    retry.addEventListener('click', () => {
      searchArea.classList.add('hidden');
      search.click();
    });
    failed.replaceChildren('Search couldn’t load. ', retry);
  }, true);
  search.addEventListener('click', () => failed.replaceChildren());
  document.getElementById('mdbook-searchresults-header').setAttribute('role', 'status');
  const hint = document.createElement('p');
  hint.textContent = 'Try a shorter search or browse the table of contents.';
  document.getElementById('mdbook-searchresults-outer').append(hint);

  const settings = document.getElementById('setting-groups');
  if (settings) {
    const filter = document.getElementById('settings-filter').content.cloneNode(true);
    const input = filter.querySelector('input');
    const count = filter.querySelector('output');
    const groups = [...settings.querySelectorAll('h3')].map(title => {
      const table = title.nextElementSibling;
      const rows = [...table.querySelectorAll('tbody tr')].map(row => ({
        row,
        text: [title, ...row.cells].map(item => item.textContent).join(' ').toLowerCase(),
      }));
      return { title, table, rows };
    });
    function updateSettings() {
      const terms = input.value.toLowerCase().trim().split(/\s+/);
      let total = 0;
      for (const { title, table, rows } of groups) {
        const before = total;
        for (const { row, text } of rows) {
          row.hidden = !terms.every(term => text.includes(term));
          if (!row.hidden) total++;
        }
        title.hidden = table.hidden = total === before;
      }
      count.value = total ? total + (total === 1 ? ' setting' : ' settings') : 'No matches. Try a shorter term.';
    }
    input.addEventListener('input', updateSettings);
    function revealGroup(hash) {
      const target = document.getElementById(hash.slice(1));
      if (!input.value || !settings.contains(target)) return;
      input.value = '';
      updateSettings();
      target.scrollIntoView();
    }
    window.addEventListener('hashchange', () => revealGroup(location.hash));
    document.addEventListener('click', event => {
      const link = event.target.closest('a[href^="#"]');
      if (link && link.hash === location.hash) revealGroup(link.hash);
    });
    settings.before(filter);
    updateSettings();
  }

  const scrolling = new ResizeObserver(entries => {
    for (const { target } of entries) {
      if (target.scrollWidth > target.clientWidth) target.tabIndex = 0;
      else target.removeAttribute('tabindex');
    }
  });
  for (const block of document.querySelectorAll('main pre code, main .table-wrapper')) {
    scrolling.observe(block);
    // Keep native scrolling without triggering mdBook's chapter shortcuts.
    block.addEventListener('keydown', event => {
      if (event.target === block && (event.key === 'ArrowLeft' || event.key === 'ArrowRight')) {
        event.stopPropagation();
      }
    });
  }
})();
