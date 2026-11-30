'use strict';

const $ = (id) => document.getElementById(id);
const MAX_FILE_SIZE = 5 * 1024 * 1024;
let state = null;
let selectedFile = null;
let lastUpload = null;
let latestEventId = null;
let polling = false;
let noticeTimer;
let lastFilesSignature = '';
let lastEventsSignature = '';
const pending = new Set();
const shares = new Map();
const esc = (value) => String(value ?? '').replace(/[&<>"']/g, (c) => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const number = (value) => Number.isFinite(Number(value)) ? Number(value) : 0;

function bytes(value) {
  const n = number(value);
  if (n < 1024) return `${n.toLocaleString('ru-RU')} Б`;
  if (n < 1024 * 1024) return `${(n / 1024).toLocaleString('ru-RU', {maximumFractionDigits:1})} КиБ`;
  return `${(n / 1024 / 1024).toLocaleString('ru-RU', {maximumFractionDigits:2})} МиБ`;
}

function date(value, timeOnly = false) {
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return value ? String(value) : '—';
  return d.toLocaleString('ru-RU', timeOnly ? {hour:'2-digit', minute:'2-digit', second:'2-digit'} : {day:'2-digit', month:'2-digit', hour:'2-digit', minute:'2-digit'});
}

function showNotice(message, kind = 'success') {
  clearTimeout(noticeTimer);
  $('notice').textContent = message;
  $('notice').className = `notice ${kind}`;
  $('notice').hidden = false;
  if (kind !== 'error') noticeTimer = setTimeout(() => { $('notice').hidden = true; }, 9000);
}

async function api(path, options = {}) {
  let response;
  try { response = await fetch(path, {cache:'no-store', ...options}); }
  catch { throw new Error('Не удалось связаться с локальным сервером. Проверьте, что стенд запущен, и повторите действие.'); }
  const contentType = response.headers.get('content-type') || '';
  let data;
  if (contentType.includes('application/json')) data = await response.json();
  else data = {error: await response.text()};
  if (!response.ok) throw new Error(data.error || data.message || `Ошибка сервера: HTTP ${response.status}`);
  return data;
}

async function action(key, task) {
  if (pending.has(key)) return;
  pending.add(key);
  updateButtons();
  try { await task(); }
  catch (error) { showNotice(error.message || 'Не удалось выполнить действие.', 'error'); }
  finally {
    pending.delete(key);
    updateButtons();
    await refresh();
  }
}

function setFile(file) {
  selectedFile = file || null;
  const element = $('selected-file');
  element.classList.toggle('has-file', !!selectedFile);
  element.textContent = selectedFile ? `${selectedFile.name} · ${bytes(selectedFile.size)}` : 'Файл ещё не выбран';
  if (selectedFile && selectedFile.size > MAX_FILE_SIZE) showNotice('Этот файл больше 5 МиБ. Выберите файл меньшего размера.', 'error');
  updateButtons();
}

function updateButtons() {
  $('upload-button').disabled = !selectedFile || selectedFile.size > MAX_FILE_SIZE || pending.has('upload');
  $('upload-button').innerHTML = pending.has('upload') ? 'Загрузка…' : 'Загрузить файл <span aria-hidden="true">↗</span>';
  $('repeat-request').disabled = !lastUpload || pending.has('upload');
  $('repeat-event').disabled = !latestEventId || pending.has('event');
  $('worker-toggle').disabled = !state || pending.has('worker');
  $('reset-button').disabled = pending.has('reset');
  if (state) $('worker-toggle').textContent = pending.has('worker') ? 'Применение…' : state.worker?.paused ? 'Возобновить' : 'Приостановить обработку';
  document.querySelectorAll('[data-action]').forEach((button) => {
    button.disabled = pending.has(`file:${button.dataset.id}`);
  });
}

async function upload(repeat = false) {
  if (!repeat) {
    if (!selectedFile || selectedFile.size > MAX_FILE_SIZE) return;
    lastUpload = {file:selectedFile, key:crypto.randomUUID()};
  }
  if (!lastUpload) return;
  const request = lastUpload;
  $('request-note').textContent = `Idempotency-Key: ${request.key} · повтор отправит тот же файл и ключ.`;
  await action('upload', async () => {
    const result = await api('/api/upload', {method:'POST', headers:{'Content-Type':'application/octet-stream', 'X-File-Name':encodeURIComponent(request.file.name), 'Idempotency-Key':request.key}, body:request.file});
    showNotice(result.idempotent ? 'Повторный запрос распознан. Возвращён существующий файл; квота повторно не списана.' : `«${request.file.name}» загружен. Состояние файла и обработка показаны ниже.`);
  });
}

function statusInfo(status) {
  const s = String(status || 'UNKNOWN').toUpperCase();
  if (s === 'READY') return {class:'ready', text:'READY', help:'Файл обработан. Доступны скачивание и создание ссылки.'};
  if (s === 'QUARANTINED') return {class:'quarantined', text:'QUARANTINED', help:'Файл в карантине. Обработчик проверит контрольную сумму перед публикацией.'};
  if (['BLOCKED','REJECTED','FAILED','ERROR'].includes(s)) return {class:'failed', text:s, help:s === 'BLOCKED' ? 'Обнаружен демонстрационный тестовый маркер. Скачивание заблокировано.' : 'Обработка не завершена. Причина отражена в ленте событий.'};
  return {class:'', text:s, help:'Обработка файла ещё не завершена.'};
}

function safeShareUrl(value) {
  try {
    const url = new URL(value, location.origin);
    return ['http:', 'https:'].includes(url.protocol) ? url.href : null;
  } catch { return null; }
}

function renderFiles() {
  const files = Array.isArray(state?.files) ? state.files : [];
  $('file-count').textContent = files.length;
  const signature = JSON.stringify([files, [...shares.entries()]]);
  if (signature === lastFilesSignature) return;
  lastFilesSignature = signature;
  if (!files.length) {
    $('files').innerHTML = '<div class="empty-state"><span class="empty-icon" aria-hidden="true">□</span><h3>Пока нет файлов</h3><p>Загрузите файл, чтобы увидеть весь цикл обработки.</p></div>';
    return;
  }
  $('files').innerHTML = files.map((file) => {
    const status = statusInfo(file.status);
    const id = String(file.id);
    const share = shares.get(id);
    const extension = file.name?.includes('.') ? file.name.split('.').pop().slice(0,4) : 'FILE';
    const ready = status.text === 'READY';
    const checksum = file.sha256 ? `${String(file.sha256).slice(0,16)}…` : 'ожидается';
    return `<article class="file-card">
      <div class="file-main"><span class="file-icon" aria-hidden="true">${esc(extension)}</span><div class="file-info"><div class="file-name">${esc(file.name)}</div><div class="file-meta"><span>${bytes(file.size)}</span><span class="separator">·</span><span>версия ${esc(file.version ?? 1)}</span><span class="separator">·</span><span>${esc(date(file.created_at))}</span></div></div><span class="status-badge ${status.class}">${esc(status.text)}</span></div>
      <div class="file-detail"><span>SHA-256</span><span class="mono checksum" title="${esc(file.sha256 || 'Вычисляется сервером')}">${esc(checksum)}</span></div>
      <p class="file-status-help">${status.help}</p>
      ${ready ? `<div class="file-actions"><a class="button secondary" href="/api/files/${encodeURIComponent(id)}/download">Скачать <span aria-hidden="true">↓</span></a>${!share || share.revoked ? `<button class="button secondary" data-action="share" data-id="${esc(id)}">Создать ссылку <span aria-hidden="true">↗</span></button>` : ''}</div>` : ''}
      ${share && !share.revoked ? `<div class="share-row"><input aria-label="Публичная ссылка на ${esc(file.name)}" readonly value="${esc(share.url)}"><button class="button" data-action="copy" data-id="${esc(id)}">Копировать</button><a href="${esc(share.url)}" target="_blank" rel="noopener noreferrer">Открыть ↗</a><button class="button danger" data-action="revoke" data-id="${esc(id)}">Отозвать</button></div>` : share?.revoked ? '<p class="share-revoked">Ссылка отозвана. Старый адрес больше не даёт доступа.</p>' : ''}
    </article>`;
  }).join('');
}

function renderEvents() {
  const events = Array.isArray(state?.events) ? [...state.events] : [];
  events.sort((a,b) => (new Date(b.created_at).getTime() || 0) - (new Date(a.created_at).getTime() || 0) || number(b.id) - number(a.id));
  const retryable = events.find((event) => event.retryable && (event.id || event.event_id));
  latestEventId = retryable ? String(retryable.id || retryable.event_id) : null;
  $('repeat-event').title = latestEventId ? `Повторить доставку события ${latestEventId}` : 'Сначала загрузите файл, чтобы создать событие';
  const signature = JSON.stringify(events);
  if (signature === lastEventsSignature) return;
  lastEventsSignature = signature;
  if (!events.length) { $('events').innerHTML = '<div class="events-empty">Здесь появятся реальные события сервера.</div>'; return; }
  $('events').innerHTML = events.map((event) => {
    const type = event.type || event.event_type || event.name || 'EVENT';
    const tone = /BLOCK|FAIL|ERROR|REJECT/.test(type) ? 'event-error' : /READY|PROCESSED|COMPLET|IGNORED/.test(type) ? 'event-success' : '';
    const message = typeof event.message === 'string' ? event.message : '';
    const details = event.details && Object.keys(event.details).length ? event.details : null;
    return `<article class="event ${tone}"><div class="event-top"><strong class="event-type mono">${esc(type)}</strong><time class="event-time" title="${esc(date(event.created_at))}">${esc(date(event.created_at, true))}</time></div>${message ? `<p class="event-message">${esc(message)}</p>` : ''}<p class="event-identity mono">#${esc(event.id ?? event.event_id ?? '—')}${event.file_id ? ` · file ${esc(String(event.file_id).slice(0,12))}` : ''}${event.status ? ` · ${esc(event.status)}` : ''}</p>${details ? `<details><summary>Данные события</summary><pre>${esc(typeof details === 'string' ? details : JSON.stringify(details,null,2))}</pre></details>` : ''}</article>`;
  }).join('');
}

function renderState() {
  const quota = state.quota || {};
  const limit = number(quota.limit);
  const used = number(quota.used);
  const reserved = number(quota.reserved);
  const percent = limit > 0 ? Math.min(100, (used + reserved) / limit * 100) : 0;
  $('quota-percent').textContent = `${Math.round(percent)}%`;
  $('quota-used').style.width = `${limit > 0 ? Math.min(100, used / limit * 100) : 0}%`;
  $('quota-reserved').style.width = `${limit > 0 ? Math.min(100 - used / limit * 100, reserved / limit * 100) : 0}%`;
  $('quota-total').textContent = `${bytes(used + reserved)} / ${bytes(limit)}`;
  $('used-value').textContent = bytes(used);
  $('reserved-value').textContent = bytes(reserved);
  $('quota-track').setAttribute('aria-label', `Квота ${bytes(limit)}: занято ${bytes(used)}, зарезервировано ${bytes(reserved)}.`);
  const paused = !!state.worker?.paused;
  $('worker-status').textContent = paused ? 'Обработка приостановлена' : 'Обработчик работает';
  $('worker-icon').textContent = paused ? 'Ⅱ' : '↻';
  $('worker-status').closest('.worker-panel').classList.toggle('paused', paused);
  $('worker-description').textContent = paused ? 'Новые файлы остаются в карантине, их квота зарезервирована. Возобновите обработку, чтобы продолжить.' : 'Обработчик читает Outbox, проверяет файлы и записывает результат в Inbox.';
  $('outbox-count').textContent = number(state.counters?.outbox_pending);
  $('inbox-count').textContent = number(state.counters?.inbox_processed);
  renderFiles();
  renderEvents();
  updateButtons();
}

async function refresh() {
  if (polling) return;
  polling = true;
  try {
    state = await api('/api/state');
    $('connection').className = 'connection online';
    $('connection-text').textContent = 'Локальный стенд подключён';
    $('updated-at').textContent = `Обновлено ${date(new Date().toISOString(), true)}`;
    renderState();
  } catch (error) {
    $('connection').className = 'connection offline';
    $('connection-text').textContent = 'Нет связи с сервером';
    $('updated-at').textContent = 'Не удалось обновить данные';
    $('connection').title = error.message;
  } finally { polling = false; }
}

$('file-input').addEventListener('change', (event) => setFile(event.target.files[0]));
$('drop-zone').addEventListener('dragover', (event) => { event.preventDefault(); $('drop-zone').classList.add('drag-over'); });
$('drop-zone').addEventListener('dragleave', () => $('drop-zone').classList.remove('drag-over'));
$('drop-zone').addEventListener('drop', (event) => { event.preventDefault(); $('drop-zone').classList.remove('drag-over'); setFile(event.dataTransfer.files[0]); });
$('upload-button').addEventListener('click', () => upload());
$('repeat-request').addEventListener('click', () => upload(true));
$('refresh-button').addEventListener('click', refresh);
$('worker-toggle').addEventListener('click', () => action('worker', async () => {
  const paused = !state.worker?.paused;
  await api('/api/worker/pause', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({paused})});
  showNotice(paused ? 'Обработчик приостановлен. Следующая загрузка останется в карантине.' : 'Обработка возобновлена. Очередь будет обработана автоматически.', 'info');
}));
$('repeat-event').addEventListener('click', () => {
  if (!latestEventId) return;
  const id = latestEventId;
  action('event', async () => {
    await api(`/api/events/${encodeURIComponent(id)}/retry`, {method:'POST'});
    showNotice('Событие отправлено повторно. Результат доставки и защита от дубля появятся в ленте.', 'info');
  });
});
$('files').addEventListener('click', async (event) => {
  const button = event.target.closest('[data-action]');
  if (!button) return;
  const id = button.dataset.id;
  const share = shares.get(id);
  if (button.dataset.action === 'copy') {
    try { await navigator.clipboard.writeText(share.url); showNotice('Ссылка скопирована.'); }
    catch { const input = button.parentElement.querySelector('input'); input.focus(); input.select(); showNotice('Выделена ссылка. Нажмите Ctrl+C или ⌘C, чтобы скопировать.', 'info'); }
    return;
  }
  action(`file:${id}`, async () => {
    if (button.dataset.action === 'share') {
      const result = await api(`/api/files/${encodeURIComponent(id)}/share`, {method:'POST'});
      const url = safeShareUrl(result.url);
      if (!url || !result.token) throw new Error('Сервер вернул некорректную ссылку.');
      shares.set(id, {url, token:result.token, revoked:false});
      showNotice('Ссылка создана. Можно открыть, скопировать или отозвать её.');
    } else if (button.dataset.action === 'revoke' && share) {
      await api(`/api/shares/${encodeURIComponent(share.token)}/revoke`, {method:'POST'});
      shares.set(id, {...share, revoked:true});
      showNotice('Ссылка отозвана. Доступ по этому адресу закрыт.');
    }
  });
});
$('reset-button').addEventListener('click', () => {
  if (!confirm('Удалить все локальные демоданные: загруженные файлы, события и публичные ссылки? Это действие нельзя отменить.')) return;
  action('reset', async () => {
    await api('/api/reset', {method:'POST'});
    shares.clear();
    lastUpload = null;
    latestEventId = null;
    $('file-input').value = '';
    setFile(null);
    $('request-note').textContent = 'Повтор запроса использует тот же файл и Idempotency-Key.';
    showNotice('Локальные демоданные удалены. Стенд готов к новой демонстрации.', 'info');
  });
});

refresh();
setInterval(refresh, 1000);
