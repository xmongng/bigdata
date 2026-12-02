const $ = id => document.getElementById(id);
let currentFolder = '';
let currentPath = [];
let uploads = [];
let busy = false;
let selectedFile = null;
const formatSize = size => size < 1024 ? `${size} B` : size < 1048576 ? `${(size / 1024).toFixed(1)} KB` : `${(size / 1048576).toFixed(1)} MB`;
const formatDate = value => new Intl.DateTimeFormat('vi-VN', { day: '2-digit', month: '2-digit', year: 'numeric' }).format(new Date(value));
const make = (tag, className, value) => { const el = document.createElement(tag); el.className = className; el.textContent = value; return el; };
function toast(message) { const el = $('toast'); el.textContent = message; el.classList.add('show'); clearTimeout(toast.timer); toast.timer = setTimeout(() => el.classList.remove('show'), 4200); }
async function api(url, options) {
  const response = await fetch(url, options);
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    const error = new Error(typeof data.detail === 'string' ? data.detail : `HTTP ${response.status}`);
    error.status = response.status;
    throw error;
  }
  return data;
}
function renderBreadcrumbs() {
  const parts = [{ id: '', name: 'Tệp của tôi' }, ...currentPath];
  $('breadcrumbs').replaceChildren(...parts.flatMap((part, i) => {
    const button = make('button', '', part.name);
    button.type = 'button';
    button.addEventListener('click', () => openFolder(part.id));
    return i ? [make('span', '', '/'), button] : [button];
  }));
}
async function openFolder(id = '') {
  try {
    const data = await api('/api/drive?' + new URLSearchParams({ folder_id: id }));
    currentFolder = id;
    currentPath = data.path;
    renderBreadcrumbs();
    $('folder-count').textContent = `${data.folders.length} thư mục`;
    $('file-count').textContent = `${data.files.length} tệp`;
    const folders = data.folders.map(folder => {
      const card = make('button', 'folder-card', '');
      card.type = 'button';
      card.append(make('span', 'folder-glyph', '▰'), make('strong', '', folder.name));
      card.addEventListener('click', () => openFolder(folder.id));
      return card;
    });
    $('folders').replaceChildren(...(folders.length ? folders : [make('div', 'empty', 'Chưa có thư mục nào ở đây.') ]));
    const files = data.files.map(file => {
      const row = make('div', 'file-row', '');
      const name = make('div', 'file-name', '');
      name.append(make('span', 'file-icon', 'JSON'), make('strong', '', file.name));
      row.append(name, make('span', '', formatSize(file.size)), make('span', '', formatDate(file.created_at)), fileActions(file));
      row.title = file.s3_key;
      return row;
    });
    $('files').replaceChildren(...(files.length ? files : [make('div', 'empty', 'Thư mục này chưa có file JSON.') ]));
    history.replaceState(null, '', id ? `/drive?folder=${encodeURIComponent(id)}` : '/drive');
  } catch (error) { toast('Không mở được thư mục: ' + error.message); }
}

function closeFileMenus() {
  document.querySelectorAll('.file-actions-menu').forEach(menu => { menu.hidden = true; });
}

function fileActions(file) {
  const wrap = make('div', 'file-actions', '');
  const trigger = make('button', 'file-more', '⋮');
  trigger.type = 'button';
  trigger.setAttribute('aria-label', `Thao tác với ${file.name}`);
  trigger.setAttribute('aria-haspopup', 'menu');
  const menu = make('div', 'file-actions-menu', '');
  menu.setAttribute('role', 'menu');
  menu.hidden = true;
  const download = make('button', '', '⇩  Tải xuống');
  const rename = make('button', '', '✎  Đổi tên');
  const remove = make('button', 'delete-action', '♲  Xóa');
  for (const item of [download, rename, remove]) { item.type = 'button'; item.setAttribute('role', 'menuitem'); }
  download.addEventListener('click', () => {
    closeFileMenus();
    window.location.assign(`/api/drive/files/${encodeURIComponent(file.id)}/download`);
  });
  rename.addEventListener('click', () => showRenameDialog(file));
  remove.addEventListener('click', () => deleteFile(file));
  trigger.addEventListener('click', event => {
    event.stopPropagation();
    const opening = menu.hidden;
    closeFileMenus();
    closeNewMenu();
    menu.hidden = !opening;
    if (opening) download.focus();
  });
  menu.addEventListener('click', event => event.stopPropagation());
  menu.append(download, rename, remove);
  wrap.append(trigger, menu);
  return wrap;
}

function showRenameDialog(file) {
  closeFileMenus();
  selectedFile = file;
  $('rename-error').textContent = '';
  $('rename-name').value = file.name;
  $('rename-dialog').showModal();
  $('rename-name').focus();
  $('rename-name').select();
}

async function renameFile(event) {
  event.preventDefault();
  if (!selectedFile) return;
  const name = $('rename-name').value.trim();
  const button = $('rename-form').querySelector('[type=submit]');
  button.disabled = true;
  try {
    await api(`/api/drive/files/${encodeURIComponent(selectedFile.id)}`, {
      method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name }),
    });
    $('rename-dialog').close();
    toast(`Đã đổi tên thành “${name}”.`);
    await openFolder(currentFolder);
  } catch (error) { $('rename-error').textContent = error.message; }
  finally { button.disabled = false; }
}

async function deleteFile(file) {
  closeFileMenus();
  if (!window.confirm(`Xóa “${file.name}” khỏi kho file và MinIO?`)) return;
  try {
    await api(`/api/drive/files/${encodeURIComponent(file.id)}`, { method: 'DELETE' });
    toast(`Đã xóa “${file.name}”.`);
    await openFolder(currentFolder);
  } catch (error) { toast('Không xóa được file: ' + error.message); }
}
function showFolderDialog() {
  closeNewMenu();
  $('folder-error').textContent = '';
  $('folder-name').value = '';
  $('folder-location').textContent = currentPath.at(-1)?.name || 'Tệp của tôi';
  $('folder-dialog').showModal();
  $('folder-name').focus();
}

function closeNewMenu() {
  $('new-menu').hidden = true;
  $('new-menu-button').setAttribute('aria-expanded', 'false');
}

function toggleNewMenu() {
  const opening = $('new-menu').hidden;
  $('new-menu').hidden = !opening;
  $('new-menu-button').setAttribute('aria-expanded', String(opening));
  if (opening) $('action-new-folder').focus();
}
async function createFolder(event) {
  event.preventDefault();
  const name = $('folder-name').value.trim();
  if (!name) return;
  const button = $('folder-form').querySelector('[type=submit]');
  button.disabled = true;
  try {
    await api('/api/drive/folders', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name, parent_id: currentFolder }) });
    $('folder-dialog').close();
    await openFolder(currentFolder);
    toast(`Đã tạo thư mục “${name}”.`);
  } catch (error) { $('folder-error').textContent = error.message; }
  finally { button.disabled = false; }
}
function renderQueue() {
  $('queue').hidden = false;
  const completed = uploads.filter(item => item.state === 'done').length;
  $('queue-summary').textContent = `${completed}/${uploads.length} file được API tiếp nhận`;
  $('queue-items').replaceChildren(...uploads.map(item => {
    const card = make('div', 'queue-item ' + item.state, '');
    const top = make('div', 'queue-line', '');
    top.append(make('strong', '', item.file.name), make('span', '', item.state === 'done' ? 'Đã tiếp nhận' : item.state === 'error' ? 'Lỗi' : item.state === 'waiting' ? 'API đang xử lý' : item.state === 'queued' ? 'Chờ tải' : `${item.percent}%`));
    const progress = document.createElement('progress');
    progress.max = 100;
    progress.value = item.percent;
    progress.setAttribute('aria-label', `Tiến trình ${item.file.name}`);
    card.append(top, progress);
    if (item.error) card.append(make('span', '', item.error));
    return card;
  }));
}
function uploadOne(item) {
  return new Promise(resolve => {
    const xhr = new XMLHttpRequest();
    const form = new FormData();
    form.append('files', item.file);
    form.append('folder_id', item.folderId);
    item.state = 'sending';
    renderQueue();
    xhr.upload.addEventListener('progress', event => {
      if (event.lengthComputable) {
        item.percent = Math.min(99, Math.round(event.loaded / event.total * 100));
        renderQueue();
      }
    });
    xhr.upload.addEventListener('load', () => { item.state = 'waiting'; renderQueue(); });
    xhr.addEventListener('load', () => {
      if (xhr.status === 202) { item.percent = 100; item.state = 'done'; }
      else { item.state = 'error'; try { item.error = JSON.parse(xhr.responseText).detail || `HTTP ${xhr.status}`; } catch { item.error = `HTTP ${xhr.status}`; } }
      renderQueue(); resolve();
    });
    xhr.addEventListener('error', () => { item.state = 'error'; item.error = 'Mất kết nối tới API.'; renderQueue(); resolve(); });
    xhr.addEventListener('timeout', () => { item.state = 'error'; item.error = 'Hết thời gian chờ.'; renderQueue(); resolve(); });
    xhr.timeout = 120000;
    xhr.open('POST', '/upload-files');
    xhr.send(form);
  });
}
function queueFiles(entries) {
  uploads.push(...entries.map(({ file, folderId }) => ({ file, folderId, percent: 0, state: 'queued', error: '' })));
  renderQueue();
  if (busy) return;
  busy = true;
  processQueue();
}

async function processQueue() {
  try {
    while (uploads.some(item => item.state === 'queued')) {
      const next = uploads.find(item => item.state === 'queued');
      await uploadOne(next);
      if (currentFolder === next.folderId && next.state === 'done') await openFolder(currentFolder);
    }
  } finally { busy = false; }
}

function validJsonFiles(files) {
  const valid = files.filter(file => file.name.toLowerCase().endsWith('.json') && file.size <= 10 * 1048576);
  if (valid.length !== files.length) toast('Đã bỏ qua file không phải JSON hoặc lớn hơn 10 MB.');
  return valid;
}

function addFiles(files) {
  const valid = validJsonFiles(files);
  if (valid.length) queueFiles(valid.map(file => ({ file, folderId: currentFolder })));
}

async function ensureFolder(parentId, name) {
  try {
    return (await api('/api/drive/folders', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name, parent_id: parentId }),
    })).id;
  } catch (error) {
    if (error.status !== 409) throw error;
    const listing = await api('/api/drive?' + new URLSearchParams({ folder_id: parentId }));
    const existing = listing.folders.find(folder => folder.name.localeCompare(name, 'vi', { sensitivity: 'base' }) === 0);
    if (!existing) throw error;
    return existing.id;
  }
}

async function addFolder(files) {
  const valid = validJsonFiles(files);
  if (!valid.length) return;
  const rootDestination = currentFolder;
  const folderIds = new Map([['', rootDestination]]);
  const entries = [];
  try {
    for (const file of valid) {
      const parts = (file.webkitRelativePath || file.name).split('/').filter(Boolean);
      const folders = parts.slice(0, -1);
      let parentId = rootDestination;
      let key = '';
      for (const name of folders) {
        key = key ? `${key}/${name}` : name;
        if (!folderIds.has(key)) folderIds.set(key, await ensureFolder(parentId, name));
        parentId = folderIds.get(key);
      }
      entries.push({ file, folderId: parentId });
    }
    queueFiles(entries);
    if (currentFolder === rootDestination) await openFolder(currentFolder);
  } catch (error) { toast('Không tạo được cây thư mục: ' + error.message); }
}
$('home').addEventListener('click', () => openFolder(''));
$('new-menu-button').addEventListener('click', event => { event.stopPropagation(); toggleNewMenu(); });
$('new-menu').addEventListener('click', event => event.stopPropagation());
$('action-new-folder').addEventListener('click', showFolderDialog);
$('action-upload-files').addEventListener('click', () => { closeNewMenu(); $('file-input').click(); });
$('action-upload-folder').addEventListener('click', () => { closeNewMenu(); $('folder-input').click(); });
$('cancel-folder').addEventListener('click', () => $('folder-dialog').close());
$('folder-form').addEventListener('submit', createFolder);
$('cancel-rename').addEventListener('click', () => $('rename-dialog').close());
$('rename-form').addEventListener('submit', renameFile);
$('refresh').addEventListener('click', () => openFolder(currentFolder));
$('file-input').addEventListener('change', event => { addFiles([...event.target.files]); event.target.value = ''; });
$('folder-input').addEventListener('change', event => { addFolder([...event.target.files]); event.target.value = ''; });
$('new-menu').addEventListener('keydown', event => {
  const items = [...$('new-menu').querySelectorAll('[role=menuitem]')];
  const current = items.indexOf(document.activeElement);
  if (event.key === 'ArrowDown') { event.preventDefault(); items[(current + 1) % items.length].focus(); }
  if (event.key === 'ArrowUp') { event.preventDefault(); items[(current - 1 + items.length) % items.length].focus(); }
});
document.addEventListener('click', () => { closeNewMenu(); closeFileMenus(); });
document.addEventListener('keydown', event => { if (event.key === 'Escape') { closeNewMenu(); closeFileMenus(); } });
$('queue-close').addEventListener('click', () => { $('queue').hidden = true; });
openFolder(new URLSearchParams(location.search).get('folder') || '');
