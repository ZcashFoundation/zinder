(() => {
  function enableCopy(button, source, status, network) {
    let timer;
    let manual;

    function showAction(action) {
      if (!network) return;
      button.lastElementChild.textContent = action;
      button.setAttribute('aria-label', action + ' ' + network.selectedOptions[0].text + ' address');
    }

    function reset() {
      clearTimeout(timer);
      if (manual) {
        const selection = window.getSelection();
        if (selection.rangeCount && selection.getRangeAt(0) === manual) selection.removeAllRanges();
        manual = null;
      }
      button.classList.remove('done');
      status.textContent = '';
      if (network) {
        source.textContent = network.value;
        showAction('Copy');
      }
    }

    if (network) {
      network.addEventListener('change', reset);
      window.addEventListener('pageshow', reset);
      reset();
      network.parentElement.hidden = false;
      source.parentElement.hidden = false;
    }

    button.addEventListener('click', async () => {
      if (button.hasAttribute('aria-busy')) return;
      reset();
      button.setAttribute('aria-busy', 'true');
      button.setAttribute('aria-disabled', 'true');
      if (network) {
        network.disabled = true;
        showAction('Copying');
      } else {
        status.textContent = 'Copying';
      }
      try {
        await navigator.clipboard.writeText(source.innerText);
        button.classList.add('done');
        showAction('Copied');
        status.textContent = network ? network.selectedOptions[0].text + ' address copied' : 'Copied';
        timer = setTimeout(reset, 2500);
      } catch {
        manual = document.createRange();
        manual.selectNodeContents(source);
        const selection = window.getSelection();
        selection.removeAllRanges();
        selection.addRange(manual);
        showAction('Copy');
        status.textContent = 'Automatic copy failed. Copy the selected text manually.';
      } finally {
        if (network) network.disabled = false;
        button.removeAttribute('aria-busy');
        button.removeAttribute('aria-disabled');
      }
    });
  }

  const network = document.getElementById('network');
  if (network) {
    enableCopy(document.getElementById('copy'), document.getElementById('address'),
      document.getElementById('copy-result'), network);
  }

  const template = document.getElementById('code-copy');
  if (!template) return;
  for (const code of document.querySelectorAll('main pre > code')) {
    const pre = code.parentElement;
    const controls = template.content.cloneNode(true);
    const button = controls.querySelector('button');
    const status = controls.querySelector('.copy-status');
    button.title = pre.dataset.copyLabel || 'Copy code';
    button.setAttribute('aria-label', button.title);
    pre.append(button, status);
    enableCopy(button, code, status);
  }
})();
