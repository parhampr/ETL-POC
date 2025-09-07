const listView = document.getElementById('list-view');
const detailView = document.getElementById('detail-view');
const cardsGrid = document.getElementById('cards');
const detailContainer = document.getElementById('detail');
const searchInput = document.getElementById('q');

function timeStr(iso){
  try { return new Date(iso).toLocaleString(); } catch(e){ return ''; }
}

function showList(){
  listView.classList.remove('hidden');
  detailView.classList.add('hidden');
}

function showDetail(){
  detailView.classList.remove('hidden');
  listView.classList.add('hidden');
}

let allItems = [];
function renderCards(items){
  cardsGrid.innerHTML = items.map(it => `
    <article class="card">
      <a href="#/a/${it.slug}">
        <h3>${it.title}</h3>
        ${it.subtitle ? `<div class="subtitle">${it.subtitle}</div>` : ''}
        ${it.description ? `<div class="desc">${it.description}</div>` : ''}
        <div class="meta">
          ${it.created ? `<time>${timeStr(it.created)}</time>` : ''}
          ${it.reading_time ? `<span class="reading-time">${it.reading_time}</span>` : ''}
        </div>
      </a>
    </article>
  `).join('');
}

async function loadList(){
  if (allItems.length === 0) {
    const res = await fetch('/api/articles');
    allItems = await res.json();
  }
  const q = (searchInput?.value || '').toLowerCase().trim();
  const filtered = !q ? allItems : allItems.filter(it => {
    const hay = [it.title, it.subtitle, it.description, (it.tags||[]).join(' ')].join(' ').toLowerCase();
    return hay.includes(q);
  });
  renderCards(filtered);
  showList();
}

async function loadArticle(slug){
  const res = await fetch(`/api/articles/${slug}`);
  if (!res.ok) {
    detailContainer.innerHTML = `<p>Article not found.</p>`;
    showDetail();
    return;
  }
  const a = await res.json();
  detailContainer.innerHTML = `
    <div class="backbar"><a class="btn" href="#/">← Back</a></div>
    <article class="article">
      <header>
        <h1>${a.title}</h1>
        ${a.subtitle ? `<div class="subtitle">${a.subtitle}</div>` : ''}
        <div class="meta">
          ${a.created ? `<time>${timeStr(a.created)}</time>` : ''}
          ${a.reading_time ? `<span class="reading-time">${a.reading_time}</span>` : ''}
          ${Array.isArray(a.authors) && a.authors.length ? `<span class="authors">👤 ${a.authors.join(', ')}</span>` : ''}
        </div>
        ${Array.isArray(a.tags) && a.tags.length ? `<ul class="tags">${a.tags.map(t => `<li>${t}</li>`).join('')}</ul>` : ''}
      </header>
      <div class="content">${a.html}</div>
    </article>
  `;
  showDetail();
}

function router(){
  const hash = location.hash || '#/';
  const parts = hash.slice(2).split('/');
  if (parts[0] === '' || parts[0] === 'articles') {
    loadList();
  } else if (parts[0] === 'a' && parts[1]) {
    loadArticle(parts[1]);
  } else {
    loadList();
  }
}

window.addEventListener('hashchange', router);
router();

// Search interactions
if (searchInput) {
  let t;
  searchInput.addEventListener('input', () => {
    clearTimeout(t);
    t = setTimeout(() => loadList(), 120);
  });
}
