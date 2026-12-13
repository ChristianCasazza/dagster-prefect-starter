{
  const labelCells = () => {
    for (const c of document.querySelectorAll('.stack td:not([data-l])')) {
      let i = 0, p = c;
      while ((p = p.previousElementSibling)) i += p.colSpan;
      c.dataset.l = c.closest('table').rows[0].cells[i]?.textContent || '';
    }
  };
  labelCells();

  for (const fig of document.querySelectorAll('figure.code')) {
    const cap = fig.querySelector('figcaption');
    const pre = fig.querySelector('pre');
    if (!cap || !pre) continue;
    const b = document.createElement('button');
    b.type = 'button';
    b.className = 'copy';
    b.textContent = 'Copy';
    b.addEventListener('click', async () => {
      try {
        await navigator.clipboard.writeText(pre.innerText);
        b.textContent = 'Copied';
      } catch {
        b.textContent = 'Select it';
      }
      setTimeout(() => { b.textContent = 'Copy'; }, 1600);
    });
    cap.appendChild(b);
  }

  const links = [...document.querySelectorAll('nav.toc a')];
  const byId = new Map(links.map((a) => [a.getAttribute('href').slice(1), a]));
  if ('IntersectionObserver' in window) {
    const spy = new IntersectionObserver((entries) => {
      for (const e of entries) {
        if (!e.isIntersecting) continue;
        const a = byId.get(e.target.id);
        if (!a) continue;
        for (const l of links) l.classList.toggle('on', l === a);
      }
    }, { rootMargin: '-20% 0px -70% 0px' });
    for (const id of byId.keys()) {
      const el = document.getElementById(id);
      if (el) spy.observe(el);
    }
  }
}
