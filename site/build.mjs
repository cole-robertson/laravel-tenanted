// Static site generator for tenanted.dev
// Reads ../README.md and ../docs/*.md, writes a deployable static site to ./dist
// Usage: npm install && npm run build   (Cloudflare Pages: build command `npm run build`, output dir `dist`)

import { readFileSync, writeFileSync, mkdirSync, rmSync, cpSync, existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Marked } from 'marked';
import { createHighlighter } from 'shiki';

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, '..');
const dist = join(here, 'dist');

const SITE = 'https://tenanted.dev';
const VERSION = '0.6.0';
const LINKS = {
  demo: 'https://demo.tenanted.dev/login',
  github: 'https://github.com/cole-robertson/laravel-tenanted',
  crates: 'https://crates.io/crates/laravel-tenanted',
  docsrs: 'https://docs.rs/laravel-tenanted',
  laravelRust: 'https://github.com/laravel/rust-framework',
};

// Guide order matches docs/README.md
const GUIDES = [
  { slug: 'getting-started', nav: 'Getting Started' },
  { slug: 'configuration', nav: 'Configuration & Recipes' },
  { slug: 'resolution-and-routing', nav: 'Resolution & Routing' },
  { slug: 'models-migrations-and-central', nav: 'Models & Migrations' },
  { slug: 'queues-cache-and-events', nav: 'Queues, Cache & Events' },
  { slug: 'inertia-org-switcher', nav: 'Inertia Org Switcher' },
  { slug: 'deployment', nav: 'Deployment' },
];

// ---------- helpers ----------
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const stripMd = (s) => s.replace(/`([^`]*)`/g, '$1').replace(/\*\*([^*]*)\*\*/g, '$1').replace(/\*([^*]*)\*/g, '$1').replace(/\[([^\]]*)\]\([^)]*\)/g, '$1').replace(/<[^>]+>/g, '').trim();
const slugify = (s) => stripMd(s).toLowerCase().replace(/&[a-z]+;/g, '').replace(/[^a-z0-9\s-]/g, '').trim().replace(/\s+/g, '-').replace(/-+/g, '-');

const highlighter = await createHighlighter({
  themes: ['vitesse-dark'],
  langs: ['rust', 'toml', 'bash', 'dockerfile', 'dotenv', 'tsx'],
});
const LANG_LABEL = { rust: 'Rust', toml: 'TOML', bash: 'Shell', dockerfile: 'Dockerfile', dotenv: '.env', tsx: 'TSX', text: 'Text' };

function codeBlock(code, lang, filename) {
  const l = (lang || '').trim().split(/\s+/)[0] || 'text';
  const known = highlighter.getLoadedLanguages().includes(l);
  const html = highlighter.codeToHtml(code, { lang: known ? l : 'text', theme: 'vitesse-dark' })
    .replace(/ style="[^"]*"/, ''); // drop inline bg; CSS owns the panel
  const label = filename || LANG_LABEL[l] || l;
  return `<figure class="code" data-lang="${esc(l)}"><figcaption><span>${esc(label)}</span><button class="copy" type="button" aria-label="Copy code"><svg viewBox="0 0 16 16" aria-hidden="true"><rect x="5" y="5" width="8.5" height="8.5" rx="1.5"/><path d="M10.5 5V3.5A1.5 1.5 0 0 0 9 2H3.5A1.5 1.5 0 0 0 2 3.5V9a1.5 1.5 0 0 0 1.5 1.5H5"/></svg><span>Copy</span></button></figcaption>${html}</figure>`;
}

function rewriteHref(href) {
  if (!href) return href;
  const m = href.match(/^(?:\.\/)?([a-z0-9-]+)\.md(#.*)?$/);
  if (m) return m[1] === 'README' ? '/docs/' : `/docs/${m[1]}/${m[2] || ''}`;
  if (href.startsWith('../examples/')) return `${LINKS.github}/tree/main/${href.slice(3).replace(/\/$/, '')}`;
  if (href.startsWith('docs/') && href.endsWith('.md')) return rewriteHref(href.slice(5));
  if (href === 'LICENSE') return `${LINKS.github}/blob/main/LICENSE`;
  return href;
}

// ---------- markdown → html ----------
function renderGuide(md) {
  const headings = [];
  const used = new Map();
  const marked = new Marked({ gfm: true });
  marked.use({
    renderer: {
      heading({ tokens, depth, text }) {
        const inner = this.parser.parseInline(tokens);
        if (depth === 1) return ''; // page title is rendered by the layout
        let id = slugify(text) || 'section';
        const n = used.get(id) || 0; used.set(id, n + 1);
        if (n) id = `${id}-${n}`;
        if (depth <= 3) headings.push({ depth, id, text: stripMd(text) });
        return `<h${depth} id="${id}"><a class="anchor" href="#${id}" aria-hidden="true" tabindex="-1">#</a>${inner}</h${depth}>\n`;
      },
      code({ text, lang }) { return codeBlock(text, lang); },
      link({ href, title, tokens }) {
        const h = rewriteHref(href);
        const ext = /^https?:/.test(h);
        return `<a href="${esc(h)}"${title ? ` title="${esc(title)}"` : ''}${ext ? ' rel="noopener"' : ''}>${this.parser.parseInline(tokens)}</a>`;
      },
      table(token) {
        const head = token.header.map((c) => `<th>${this.parser.parseInline(c.tokens)}</th>`).join('');
        const body = token.rows.map((r) => `<tr>${r.map((c) => `<td>${this.parser.parseInline(c.tokens)}</td>`).join('')}</tr>`).join('');
        return `<div class="table-wrap"><table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
      },
      blockquote({ tokens }) {
        let body = this.parser.parse(tokens);
        const m = body.match(/^<p>\[!(NOTE|TIP|WARNING|IMPORTANT|CAUTION)\]\s*/);
        if (m) {
          body = body.replace(m[0], '<p>');
          const kind = m[1].toLowerCase();
          return `<aside class="callout callout-${kind}"><div class="callout-title">${m[1][0] + m[1].slice(1).toLowerCase()}</div>${body}</aside>`;
        }
        return `<blockquote>${body}</blockquote>`;
      },
      hr() { return ''; },
    },
  });
  const titleMatch = md.match(/^#\s+(.+)$/m);
  const title = titleMatch ? titleMatch[1].trim() : 'Untitled';
  // first paragraph after the h1 = lede/description
  const afterTitle = md.slice(md.indexOf(titleMatch[0]) + titleMatch[0].length).trim();
  const lede = afterTitle.split(/\n\s*\n/)[0];
  const body = afterTitle.slice(lede.length);
  const html = marked.parse(body);
  const ledeHtml = marked.parseInline(lede);
  return { title, lede: stripMd(lede), ledeHtml, html, headings };
}

// ---------- shared chrome ----------
const LOGO = `<svg class="logo" viewBox="0 0 24 24" aria-hidden="true"><rect x="2" y="2" width="9" height="9" rx="2.2" fill="currentColor" opacity=".9"/><rect x="13" y="2" width="9" height="9" rx="2.2" fill="currentColor" opacity=".35"/><rect x="2" y="13" width="9" height="9" rx="2.2" fill="currentColor" opacity=".35"/><rect x="13" y="13" width="9" height="9" rx="2.2" fill="var(--accent)"/></svg>`;
const ICON = {
  sun: '<svg viewBox="0 0 20 20" aria-hidden="true"><circle cx="10" cy="10" r="3.5"/><path d="M10 1.5v2M10 16.5v2M1.5 10h2M16.5 10h2M4 4l1.4 1.4M14.6 14.6 16 16M4 16l1.4-1.4M14.6 5.4 16 4"/></svg>',
  moon: '<svg viewBox="0 0 20 20" aria-hidden="true"><path d="M16.5 12.3A7 7 0 0 1 7.7 3.5a7 7 0 1 0 8.8 8.8Z"/></svg>',
  menu: '<svg viewBox="0 0 20 20" aria-hidden="true"><path d="M3 6h14M3 10h14M3 14h14"/></svg>',
  close: '<svg viewBox="0 0 20 20" aria-hidden="true"><path d="M5 5l10 10M15 5 5 15"/></svg>',
  search: '<svg viewBox="0 0 20 20" aria-hidden="true"><circle cx="9" cy="9" r="5.5"/><path d="m13 13 4 4"/></svg>',
  github: '<svg viewBox="0 0 16 16" aria-hidden="true" class="fill"><path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0 0 16 8c0-4.42-3.58-8-8-8Z"/></svg>',
  arrow: '<svg viewBox="0 0 16 16" aria-hidden="true" class="arrow"><path d="M3 8h10M9 4l4 4-4 4"/></svg>',
};

const THEME_BOOT = `<script>(function(){try{var t=localStorage.getItem('theme');if(t!=='light'&&t!=='dark'){t=matchMedia('(prefers-color-scheme: dark)').matches?'dark':'light'}document.documentElement.dataset.theme=t}catch(e){document.documentElement.dataset.theme='light'}})()</script>`;

function head({ title, description, path }) {
  const url = SITE + path;
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
${THEME_BOOT}
<title>${esc(title)}</title>
<meta name="description" content="${esc(description)}">
<link rel="canonical" href="${url}">
<meta property="og:type" content="website">
<meta property="og:site_name" content="tenanted.dev">
<meta property="og:title" content="${esc(title)}">
<meta property="og:description" content="${esc(description)}">
<meta property="og:url" content="${url}">
<meta property="og:image" content="${SITE}/og-image.png">
<meta property="og:image:width" content="1600">
<meta property="og:image:height" content="900">
<meta property="og:image:alt" content="tenanted.dev — Database-per-tenant for Laravel for Rust">
<meta name="twitter:card" content="summary_large_image">
<meta name="twitter:title" content="${esc(title)}">
<meta name="twitter:description" content="${esc(description)}">
<meta name="twitter:image" content="${SITE}/og-image.png">
<meta name="theme-color" content="#fafaf9" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#09090b" media="(prefers-color-scheme: dark)">
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500&display=swap">
<link rel="stylesheet" href="/assets/site.css?v=${BUILD_ID}">
<link rel="alternate" type="text/markdown" href="/llms.txt" title="LLM Documentation Index">
<script src="/assets/site.js?v=${BUILD_ID}" defer></script>
</head>`;
}
const BUILD_ID = Date.now().toString(36);

function topbar({ active, docs = false }) {
  const a = (key, href, label, ext) => `<a href="${href}"${key === active ? ' aria-current="page"' : ''}${ext ? ' rel="noopener"' : ''}>${label}</a>`;
  return `<header class="topbar">
  <div class="topbar-inner">
    <button class="icon-btn menu-btn" type="button" aria-label="Open navigation" data-open-nav>${ICON.menu}</button>
    <a class="wordmark" href="/" aria-label="tenanted.dev home">${LOGO}<span>tenanted<span class="tld">.dev</span></span></a>
    <span class="ver">v${VERSION}</span>
    <nav class="toplinks" aria-label="Primary">
      ${a('docs', '/docs/getting-started/', 'Docs')}
      ${a('demo', LINKS.demo, 'Live Demo', true)}
      ${a('crates', LINKS.crates, 'crates.io', true)}
      ${a('docsrs', LINKS.docsrs, 'docs.rs', true)}
    </nav>
    <div class="topbar-actions">
      <button class="search-trigger" type="button" data-open-search aria-label="Search documentation">${ICON.search}<span>Search</span><kbd>⌘K</kbd></button>
      <a class="icon-btn" href="${LINKS.github}" rel="noopener" aria-label="GitHub repository">${ICON.github}</a>
      <button class="icon-btn" type="button" data-theme-toggle aria-label="Toggle dark mode"><span class="i-sun">${ICON.sun}</span><span class="i-moon">${ICON.moon}</span></button>
    </div>
  </div>
</header>`;
}

function sidebar(activeSlug) {
  const items = GUIDES.map((g, i) => `<li><a href="/docs/${g.slug}/"${g.slug === activeSlug ? ' aria-current="page"' : ''}><span class="num">${String(i + 1).padStart(2, '0')}</span>${esc(g.nav)}</a></li>`).join('');
  return `<aside class="sidebar" id="sidebar" aria-label="Documentation">
  <div class="sidebar-head"><span class="wordmark small">${LOGO}<span>tenanted<span class="tld">.dev</span></span></span><button class="icon-btn" type="button" aria-label="Close navigation" data-close-nav>${ICON.close}</button></div>
  <button class="sidebar-search" type="button" data-open-search>${ICON.search}<span>Quick search</span><kbd>⌘K</kbd></button>
  <div class="side-label">Guides</div>
  <ol class="side-guides">${items}</ol>
  <div class="side-label">Resources</div>
  <ul class="side-links">
    <li><a href="${LINKS.demo}" rel="noopener">Live demo</a></li>
    <li><a href="${LINKS.docsrs}" rel="noopener">API reference (docs.rs)</a></li>
    <li><a href="${LINKS.crates}" rel="noopener">crates.io</a></li>
    <li><a href="${LINKS.github}" rel="noopener">GitHub</a></li>
    <li><a href="${LINKS.github}/tree/main/examples/deployable-saas" rel="noopener">Deployable example app</a></li>
  </ul>
</aside>`;
}

function searchDialog() {
  return `<div class="search-overlay" id="search" hidden>
  <div class="search-box" role="dialog" aria-modal="true" aria-label="Search documentation">
    <div class="search-input">${ICON.search}<input type="search" placeholder="Search guides and headings…" autocomplete="off" spellcheck="false" aria-label="Search"><kbd>Esc</kbd></div>
    <ul class="search-results" role="listbox"></ul>
    <div class="search-foot"><span><kbd>↑</kbd><kbd>↓</kbd> navigate</span><span><kbd>↵</kbd> open</span></div>
  </div>
</div>`;
}

function footer() {
  const guides = GUIDES.map((g) => `<li><a href="/docs/${g.slug}/">${esc(g.nav)}</a></li>`).join('');
  return `<footer class="footer">
  <div class="footer-inner">
    <div class="footer-brand">
      <a class="wordmark" href="/">${LOGO}<span>tenanted<span class="tld">.dev</span></span></a>
      <p>Database-per-tenant multi-tenancy for <a href="${LINKS.laravelRust}" rel="noopener">Laravel for Rust</a>. MIT licensed.</p>
    </div>
    <div class="footer-col"><h4>Guides</h4><ul>${guides}</ul></div>
    <div class="footer-col"><h4>Package</h4><ul>
      <li><a href="${LINKS.crates}" rel="noopener">crates.io</a></li>
      <li><a href="${LINKS.docsrs}" rel="noopener">docs.rs</a></li>
      <li><a href="${LINKS.github}" rel="noopener">GitHub</a></li>
      <li><a href="${LINKS.github}/blob/main/CHANGELOG.md" rel="noopener">Changelog</a></li>
      <li><a href="${LINKS.demo}" rel="noopener">Live demo</a></li>
      <li><a href="/llms.txt">llms.txt</a></li>
      <li><a href="/llms-full.txt">llms-full.txt</a></li>
    </ul></div>
  </div>
  <div class="footer-base"><span>laravel-tenanted v${VERSION}</span><span>Not an official Laravel project.</span></div>
</footer>`;
}

// ---------- docs pages ----------
const guides = GUIDES.map((g) => {
  const md = readFileSync(join(root, 'docs', `${g.slug}.md`), 'utf8');
  return { ...g, ...renderGuide(md) };
});

function docPage(g, i) {
  const prev = guides[i - 1];
  const next = guides[i + 1];
  const toc = g.headings.filter((h) => h.depth === 2 || h.depth === 3)
    .map((h) => `<li class="d${h.depth}"><a href="#${h.id}">${esc(h.text)}</a></li>`).join('');
  const pager = `<nav class="pager" aria-label="Guide pagination">
    ${prev ? `<a class="prev" href="/docs/${prev.slug}/"><span>Previous</span><strong>${esc(prev.title)}</strong></a>` : '<span></span>'}
    ${next ? `<a class="next" href="/docs/${next.slug}/"><span>Next</span><strong>${esc(next.title)}</strong></a>` : '<span></span>'}
  </nav>`;
  return `${head({ title: `${g.title} — laravel-tenanted`, description: g.lede, path: `/docs/${g.slug}/` })}
<body class="docs">
<a class="skip" href="#content">Skip to content</a>
${topbar({ active: 'docs', docs: true })}
<div class="docs-shell">
  ${sidebar(g.slug)}
  <div class="nav-scrim" data-close-nav></div>
  <main class="doc" id="content">
    <div class="doc-eyebrow">Guide ${String(i + 1).padStart(2, '0')} of ${guides.length}</div>
    <h1>${esc(g.title)}</h1>
    <p class="lede">${g.ledeHtml}</p>
    <div class="prose">${g.html}</div>
    <div class="doc-edit"><a href="${LINKS.github}/blob/main/docs/${g.slug}.md" rel="noopener">Edit this page on GitHub</a></div>
    ${pager}
  </main>
  <aside class="toc" aria-label="On this page">
    <div class="toc-inner">
      <div class="side-label">On this page</div>
      <ul>${toc}</ul>
    </div>
  </aside>
</div>
${searchDialog()}
</body>
</html>`;
}

// ---------- landing page ----------
const readme = readFileSync(join(root, 'README.md'), 'utf8');
const rustBlocks = [...readme.matchAll(/```rust\n([\s\S]*?)```/g)].map((m) => m[1].replace(/\n$/, ''));
const dedent = (s) => {
  const lines = s.replace(/\s+$/, '').split('\n');
  const ind = Math.min(...lines.filter((l) => l.trim()).map((l) => l.match(/^ */)[0].length));
  return lines.map((l) => l.slice(ind)).join('\n');
};
const pick = (needle) => {
  const b = rustBlocks.find((x) => x.includes(needle));
  if (!b) throw new Error(`README snippet containing ${needle} not found — landing code must come from README`);
  return dedent(b);
};
const SNIP_MAIN = pick('.with_tenancy_policy(TenantPolicy::access)');
const SNIP_USING = pick('.with_tenancy_using(|t|');
const SNIP_MODEL = pick('async fn show_invoice');
const SNIP_CENTRAL = pick('connection = "central"');

function landing() {
  const desc = 'Structural multi-tenancy by default for Laravel for Rust — every customer gets an isolated database, with vanilla laravel-rust models and fail-closed safety.';
  const tabs = [
    { id: 'one-line', label: '.with_tenancy_policy(…)', file: 'src/main.rs', code: SNIP_MAIN },
    { id: 'using', label: '.with_tenancy_using(…)', file: 'src/main.rs', code: SNIP_USING },
    { id: 'model', label: '#[model]', file: 'src/http/invoices.rs', code: SNIP_MODEL },
  ];
  const tabBtns = tabs.map((t, i) => `<button type="button" role="tab" id="tab-${t.id}" aria-controls="panel-${t.id}" aria-selected="${i === 0}"${i ? ' tabindex="-1"' : ''}>${esc(t.label)}</button>`).join('');
  const panels = tabs.map((t, i) => `<div class="tab-panel" role="tabpanel" id="panel-${t.id}" aria-labelledby="tab-${t.id}"${i ? ' hidden' : ''}>${codeBlock(t.code, 'rust', t.file)}</div>`).join('');

  return `${head({ title: 'tenanted.dev — Database-per-tenant for Laravel for Rust', description: desc, path: '/' })}
<body class="home">
<a class="skip" href="#content">Skip to content</a>
${topbar({ active: 'home' })}
<div class="mobile-menu" id="mobile-menu">
  <div class="sidebar-head"><span class="wordmark small">${LOGO}<span>tenanted<span class="tld">.dev</span></span></span><button class="icon-btn" type="button" aria-label="Close navigation" data-close-nav>${ICON.close}</button></div>
  <ul class="side-links big">
    <li><a href="/docs/getting-started/">Docs</a></li>
    <li><a href="${LINKS.demo}" rel="noopener">Live Demo</a></li>
    <li><a href="${LINKS.crates}" rel="noopener">crates.io</a></li>
    <li><a href="${LINKS.docsrs}" rel="noopener">docs.rs</a></li>
    <li><a href="${LINKS.github}" rel="noopener">GitHub</a></li>
  </ul>
</div>
<div class="nav-scrim" data-close-nav></div>
<main id="content">
  <section class="hero">
    <div class="wrap">
      <a class="eyebrow" href="${LINKS.crates}" rel="noopener"><span class="dot"></span>laravel-tenanted ${VERSION} on crates.io</a>
      <h1>Database-per-tenant<br class="br-lg"> for Laravel for Rust.</h1>
      <p class="sub">Structural multi-tenancy by default — every customer gets an isolated database, with vanilla <code>laravel-rust</code> models and fail-closed safety.</p>
      <div class="cta">
        <a class="btn primary" href="${LINKS.demo}" rel="noopener">Try Live Demo ${ICON.arrow}</a>
        <a class="btn" href="/docs/getting-started/">Read the Docs</a>
        <button class="install" type="button" data-copy="cargo add laravel-tenanted" aria-label="Copy install command"><span class="prompt">$</span><code>cargo add laravel-tenanted</code><span class="copy-label">Copy</span></button>
      </div>
    </div>
  </section>

  <section class="showcase" aria-label="Code examples">
    <div class="wrap showcase-grid">
      <div class="showcase-copy">
        <h2>One line to turn it on.<br>Zero lines in your models.</h2>
        <p><code>.with_tenancy_policy(TenantPolicy::access)</code> defaults to signed session resolution (no wildcard DNS or <code>.env</code> required), wires native <code>#[policy]</code> tenant authorization on <code>web</code> + <code>api</code>, arms the fail-closed database guard, sets up a tenant-prefixed cache store, and registers five <code>tenant:*</code> Artisan commands. Your controllers, models and Route Model Binding stay exactly as <code>laravel-rust</code> wrote them.</p>
        <ul class="checks">
          <li>Signed-session default, plus 1-line <code>path_prefix</code>, <code>subdomain</code>, <code>header</code>, or custom resolution</li>
          <li><code>Tenant</code> and <code>Option&lt;Tenant&gt;</code> extractors</li>
          <li>Route Model Binding returns <code>404</code> across tenants</li>
        </ul>
        <a class="textlink" href="/docs/getting-started/">Getting started ${ICON.arrow}</a>
      </div>
      <div class="tabs" data-tabs>
        <div class="tablist" role="tablist" aria-label="Example">${tabBtns}</div>
        ${panels}
      </div>
    </div>
  </section>

  <section class="section" id="isolation">
    <div class="wrap">
      <div class="section-head">
        <div class="kicker">How isolation works</div>
        <h2>Every customer gets their own database. Nothing else changes.</h2>
      </div>
      <div class="cards">
        <article class="card">
          <div class="card-num">01</div>
          <h3>Physical database per tenant</h3>
          <p>Each tenant gets a named pool (<code>tenant_acme</code>) registered on first touch. <code>DatabaseManager::using_connection</code> routes every <code>#[model]</code>, <code>db::table()</code> and transaction inside the request's async task, with no global mutation, so concurrent tenants never race.</p>
          <a class="textlink" href="/docs/getting-started/#how-it-works-under-the-hood">Under the hood ${ICON.arrow}</a>
        </article>
        <article class="card">
          <div class="card-num">02</div>
          <h3>Fail-closed by default</h3>
          <p><code>require_tenant()</code> points the default connection at an undefined sentinel. A query that escapes a tenant scope errors immediately instead of reading the wrong database. Tenant IDs are sanitized before they touch a URL or a path.</p>
          <a class="textlink" href="/docs/getting-started/#security-tenant-id-validation">Security model ${ICON.arrow}</a>
        </article>
        <article class="card">
          <div class="card-num">03</div>
          <h3>Full-stack scoping</h3>
          <p>Cache keys become <code>tenant:{id}:…</code>, files land under <code>tenants/{id}/…</code>, queued jobs restore their tenant via <code>laravel::context</code>, and every structured log line carries <code>tenant="acme"</code>.</p>
          <a class="textlink" href="/docs/queues-cache-and-events/">Queues, cache &amp; storage ${ICON.arrow}</a>
        </article>
        <article class="card">
          <div class="card-num">04</div>
          <h3>SQLite-first, cloud-ready</h3>
          <p>An idle SQLite tenant costs <strong>0 RAM and 0 connections</strong>, provisions in ~1 ms, and deletes in one file. Run locally on disk, pair with <a href="https://litebucket.dev" rel="noopener">LiteBucket</a> for stateless S3/R2 containers with per-tenant encryption, or use Postgres schemas on one DB.</p>
          <div class="backends"><span>SQLite</span><span>LiteBucket R2/S3</span><span>Postgres schemas</span><span>MySQL</span></div>
          <a class="textlink" href="/docs/getting-started/#why-sqlite-makes-database-per-tenant-practical">Why SQLite? ${ICON.arrow}</a>
        </article>
      </div>
    </div>
  </section>

  <section class="section numbers" id="numbers">
    <div class="wrap">
      <div class="section-head">
        <div class="kicker">Battle-tested</div>
        <h2>Verified end-to-end against real infrastructure. No mocks.</h2>
      </div>
      <dl class="stats">
        <div><dt>SQLite tenants on 16 LRU pools</dt><dd>500</dd></div>
        <div><dt>Random-access throughput, p50 3.4&nbsp;ms</dt><dd>2,653<small> req/s</small></dd></div>
        <div><dt>Live LRU evictions under load</dt><dd>5,840</dd></div>
        <div><dt>Resident memory, 65 open FDs</dt><dd>43.8<small> MiB</small></dd></div>
        <div><dt>Errors and leaks, 500/500 verified</dt><dd>0<small> / 0</small></dd></div>
      </dl>
      <div class="matrix">
        <div class="matrix-item"><strong>SIGKILL mid-load</strong><span>169/169 acked rows survived; <code>integrity_check = ok</code> on all 11 DBs</span></div>
        <div class="matrix-item"><strong>Two processes, one directory</strong><span>640 cross-process ops, 0 <code>SQLITE_BUSY</code></span></div>
        <div class="matrix-item"><strong>Verified live on</strong><span>PostgreSQL 15.1 · MySQL 8.0.31 · Redis/Valkey · S3 (RustFS) · SQLite · LiteBucket</span></div>
      </div>
    </div>
  </section>

  <section class="section demo" id="demo">
    <div class="wrap demo-grid">
      <div>
        <div class="kicker">Live demo</div>
        <h2>Click through it before you <code>cargo add</code> it.</h2>
        <p>A <code>laravel-rust</code> + Inertia + React app running on Laravel Cloud, with an org switcher built from the <a href="/docs/inertia-org-switcher/">Inertia guide</a>. Sign in as any persona in one click and watch each organization's data stay in its own database.</p>
        <a class="btn primary" href="${LINKS.demo}" rel="noopener">Open demo.tenanted.dev ${ICON.arrow}</a>
      </div>
      <ul class="personas" aria-label="Demo personas">
        <li><span class="avatar">SA</span><div><strong>Super Admin</strong><code>admin@example.com</code><span>Switches between every organization</span></div></li>
        <li><span class="avatar">A</span><div><strong>Alice · Acme</strong><code>alice@acme.test</code><span>Sees only Acme's database</span></div></li>
        <li><span class="avatar">B</span><div><strong>Bob · Globex</strong><code>bob@globex.test</code><span>Sees only Globex's database</span></div></li>
      </ul>
    </div>
  </section>

  <section class="section central">
    <div class="wrap central-grid">
      <div>
        <div class="kicker">Central data</div>
        <h2>Shared tables name their connection once.</h2>
        <p>Users, plans and memberships live in a central database. Pin the model and it ignores the tenant override everywhere.</p>
        <a class="textlink" href="/docs/models-migrations-and-central/">Models, migrations &amp; central data ${ICON.arrow}</a>
      </div>
      ${codeBlock(SNIP_CENTRAL, 'rust', 'src/models.rs')}
    </div>
  </section>

  <section class="section thesis" id="thesis">
    <div class="wrap">
      <div class="section-head">
        <div class="kicker">Thesis &amp; inspiration</div>
        <h2>Structural isolation by default.</h2>
      </div>
      <div class="thesis-grid">
        <article class="thesis-col">
          <h3>Separate databases, not <code>WHERE tenant_id = ?</code></h3>
          <p>Shared-table multi-tenancy puts every customer in the same tables and relies on global scopes, composite indexes and code review to prevent leaks. <code>laravel-tenanted</code> takes the opposite stance: isolate customer data structurally so a forgotten filter can never cross tenant boundaries.</p>
          <p class="thesis-note">Want shared-table row-level scoping or Postgres RLS? That is a different model and belongs in a separate package.</p>
        </article>
        <article class="thesis-col">
          <h3>Why SQLite changes the math</h3>
          <p>Database-per-tenant used to mean burning server connection limits and paying for idle clusters. With SQLite, an inactive tenant costs <strong>0 RAM and 0 connections</strong>, provisions in ~1 ms, runs reads in-process with zero noisy neighbors, and backs up or deletes as a single file.</p>
          <p class="thesis-note">Deploying on stateless containers? Pair with <a href="https://litebucket.dev" rel="noopener">laravel-litebucket</a> to store every tenant SQLite database directly on S3, Cloudflare R2, or Laravel Cloud Object Storage.</p>
        </article>
        <article class="thesis-col">
          <h3>Inspired by <code>activerecord-tenanted</code></h3>
          <p>Built in the spirit of Basecamp's <a href="https://github.com/basecamp/activerecord-tenanted" rel="noopener">activerecord-tenanted</a> (<em>"Everybody Gets a Database"</em>) — proving that structural isolation can feel effortless when the framework handles routing, fail-closed guards, migrations, cache, queues and files natively.</p>
          <p class="thesis-note">Designed from the ground up for <code>laravel-rust</code>'s async Tokio runtime using <code>DatabaseManager::using_connection</code> and <code>laravel::context</code>.</p>
        </article>
      </div>
    </div>
  </section>
</main>
${footer()}
${searchDialog()}
</body>
</html>`;
}

function docsIndex() {
  const cards = guides.map((g, i) => `<a class="guide-card" href="/docs/${g.slug}/"><span class="card-num">${String(i + 1).padStart(2, '0')}</span><h3>${esc(g.title)}</h3><p>${esc(g.lede)}</p></a>`).join('');
  return `${head({ title: 'Documentation — laravel-tenanted', description: 'Guides for laravel-tenanted: setup, tenant resolution, models and migrations, queues and cache, the Inertia org switcher, and deployment.', path: '/docs/' })}
<body class="docs">
<a class="skip" href="#content">Skip to content</a>
${topbar({ active: 'docs', docs: true })}
<div class="docs-shell no-toc">
  ${sidebar('')}
  <div class="nav-scrim" data-close-nav></div>
  <main class="doc" id="content">
    <div class="doc-eyebrow">Documentation</div>
    <h1>laravel-tenanted guides</h1>
    <p class="lede">Seven guides, from the one-line setup and configuration reference to production deployment. Coding agents can also install the skill via <code>npx skills@latest add cole-robertson/laravel-tenanted --skill laravel-tenanted</code> or read <a href="/llms.txt"><code>llms.txt</code></a>.</p>
    <div class="guide-grid">${cards}</div>
  </main>
</div>
${searchDialog()}
</body>
</html>`;
}

function notFound() {
  return `${head({ title: 'Not found — tenanted.dev', description: 'Page not found.', path: '/404' })}
<body class="home">
${topbar({ active: '' })}
<main id="content" class="notfound wrap"><div class="kicker">404</div><h1>No tenant by that name.</h1><p>This page doesn't exist. Try the docs instead.</p><div class="cta"><a class="btn primary" href="/docs/getting-started/">Getting started ${ICON.arrow}</a><a class="btn" href="/">Home</a></div></main>
${searchDialog()}
</body>
</html>`;
}

// ---------- search index ----------
const searchIndex = guides.flatMap((g) => [
  { t: g.title, g: g.nav, u: `/docs/${g.slug}/`, k: 'page' },
  ...g.headings.map((h) => ({ t: h.text, g: g.nav, u: `/docs/${g.slug}/#${h.id}`, k: `h${h.depth}` })),
]);

// ---------- write ----------
rmSync(dist, { recursive: true, force: true });
const out = (p, s) => { const f = join(dist, p); mkdirSync(dirname(f), { recursive: true }); writeFileSync(f, s); };

out('index.html', landing());
out('docs/index.html', docsIndex());
guides.forEach((g, i) => out(`docs/${g.slug}/index.html`, docPage(g, i)));
out('404.html', notFound());
out('search.json', JSON.stringify(searchIndex));
cpSync(join(here, 'src', 'site.css'), join(dist, 'assets', 'site.css'));
cpSync(join(here, 'src', 'site.js'), join(dist, 'assets', 'site.js'));
cpSync(join(here, 'src', 'favicon.svg'), join(dist, 'favicon.svg'));
cpSync(join(here, 'src', 'og-image.png'), join(dist, 'og-image.png'));
out('_headers', `/assets/*\n  Cache-Control: public, max-age=31536000, immutable\n/*\n  X-Content-Type-Options: nosniff\n  Referrer-Policy: strict-origin-when-cross-origin\n`);
out('robots.txt', `User-agent: *\nAllow: /\nSitemap: ${SITE}/sitemap.xml\n`);
out('llms.txt', readFileSync(join(root, 'docs', 'llms.txt'), 'utf8'));
const llmsFull = [
  readFileSync(join(root, 'docs', 'llms.txt'), 'utf8'),
  ...GUIDES.map((g) => `\n\n---\n\n${readFileSync(join(root, 'docs', `${g.slug}.md`), 'utf8').trim()}`),
].join('\n');
out('llms-full.txt', `${llmsFull}\n`);
const urls = ['/', '/docs/', ...guides.map((g) => `/docs/${g.slug}/`)];
out('sitemap.xml', `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls.map((u) => `  <url><loc>${SITE}${u}</loc></url>`).join('\n')}\n</urlset>\n`);

console.log(`Built ${urls.length + 1} pages into ${dist}`);
for (const u of urls) console.log('  ' + u);
