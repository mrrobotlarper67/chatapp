'use strict';

/* ------------------------------------------------------------------ helpers */
const $ = (sel, root = document) => root.querySelector(sel);

function el(tag, props = {}, ...kids) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === 'class') node.className = v;
    else if (k === 'dataset') Object.assign(node.dataset, v);
    else if (k.startsWith('on') && typeof v === 'function') node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? '' : String(v));
  }
  for (const kid of kids.flat(9)) {
    if (kid === null || kid === undefined || kid === false) continue;
    node.append(kid.nodeType ? kid : document.createTextNode(String(kid)));
  }
  return node;
}

const fmtTime = (ts) => new Date(ts).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });

function fmtSize(n) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 ** 2) return `${(n / 1024).toFixed(1)} KB`;
  if (n < 1024 ** 3) return `${(n / 1024 ** 2).toFixed(1)} MB`;
  return `${(n / 1024 ** 3).toFixed(1)} GB`;
}

function makeToken() {
  const bytes = crypto.getRandomValues(new Uint8Array(24));
  let s = '';
  for (const b of bytes) s += String.fromCharCode(b);
  return btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

const escapeRe = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
const isRoomConv = (conv) => typeof conv === 'string' && conv.startsWith('room:');

/* ------------------------------------------------------------------ session */
const store = {
  token: localStorage.getItem('orc.token') || makeToken(),
  name: localStorage.getItem('orc.name') || '',
  admin: localStorage.getItem('orc.admin') || '',
};
localStorage.setItem('orc.token', store.token);

const state = {
  ws: null,
  connected: false,
  me: null,
  users: [],
  rooms: new Map(),
  conv: 'main',
  threads: new Map(),
  slow: 0,
  lastSend: 0,
  reply: null,
  file: null,
  editing: null,
  admin: false,
  adminState: null,
  fwd: null,
  retry: 0,
  stopped: false,
};

function threadOf(conv) {
  let t = state.threads.get(conv);
  if (!t) {
    t = { conv, msgs: [], nodes: new Map(), unread: 0, el: null, last: 0 };
    state.threads.set(conv, t);
  }
  return t;
}

const convName = (conv) => {
  if (conv === 'main') return 'Open Room';
  if (isRoomConv(conv)) {
    const r = state.rooms.get(conv.slice(5));
    return r ? r.name : 'Private room';
  }
  const u = state.users.find((x) => x.uid === conv);
  return u ? u.name : 'Direct message';
};

/* ------------------------------------------------------------------ transport */
function send(obj) {
  if (!state.ws || state.ws.readyState !== WebSocket.OPEN) return false;
  state.ws.send(JSON.stringify(obj));
  return true;
}

function connect() {
  if (state.stopped) return;
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  const ws = new WebSocket(`${proto}//${location.host}/ws`);
  state.ws = ws;
  setStatus('Connecting…');

  ws.onopen = () => {
    state.retry = 0;
    send({ type: 'hello', token: store.token, name: store.name, adminToken: store.admin || undefined });
  };

  ws.onmessage = (ev) => {
    let m;
    try { m = JSON.parse(ev.data); } catch { return; }
    if (m && typeof m.type === 'string') handle(m);
  };

  ws.onerror = () => {};

  ws.onclose = (ev) => {
    state.connected = false;
    state.me = null;
    updateSend();
    setStatus('Offline');
    if (state.stopped) return;

    if (ev.code === 4003) return block('You are blocked from this server.');
    if (ev.code === 4001) return block('You were kicked by an admin.', { rejoin: true });
    if (ev.code === 4000) return block('You opened the chat in another tab.');
    if (ev.code === 1008) return block('Too many connections from your network.');
    if (ev.code === 4004) {
      store.token = makeToken();
      localStorage.setItem('orc.token', store.token);
    }
    const wait = Math.min(15000, 500 * 2 ** state.retry++);
    setStatus(`Reconnecting in ${Math.round(wait / 1000)}s…`);
    setTimeout(connect, wait);
  };
}

function block(text, opts = {}) {
  state.stopped = true;
  const banner = $('#banner');
  banner.textContent = '';
  banner.append(text);
  if (opts.rejoin) {
    const btn = el('button', {
      type: 'button',
      onclick: () => {
        state.stopped = false;
        state.retry = 0;
        banner.hidden = true;
        connect();
      },
    }, 'Rejoin');
    btn.style.cssText =
      'margin-left:12px;padding:3px 12px;border:1px solid currentColor;' +
      'border-radius:6px;background:none;color:inherit;cursor:pointer;font:inherit;';
    banner.append(btn);
  }
  banner.hidden = false;
  setStatus('Offline');
}

function setStatus(text) {
  $('#status').textContent = text;
}

let noticeTimer = null;
function notice(text) {
  const n = $('#notice');
  n.textContent = text;
  clearTimeout(noticeTimer);
  noticeTimer = setTimeout(() => { n.textContent = ''; }, 4000);
}

/* ------------------------------------------------------------------ rendering */
function atBottom(log) {
  return log.scrollHeight - log.scrollTop - log.clientHeight < 90;
}

function logEl(conv) {
  const t = threadOf(conv);
  if (!t.el) {
    t.el = el('div', { class: 'log', 'data-conv': conv });
    for (const m of t.msgs) t.el.append(buildMsg(conv, m));
    if (!t.msgs.length) t.el.append(el('div', { class: 'empty' }, 'No messages yet — say hello!'));
    $('#logs').append(t.el);
  }
  return t.el;
}

function renderLog(conv) {
  const t = threadOf(conv);
  const log = logEl(conv);
  log.textContent = '';
  t.nodes.clear();
  for (const m of t.msgs) log.append(buildMsg(conv, m));
  if (!t.msgs.length) log.append(el('div', { class: 'empty' }, 'No messages yet — say hello!'));
}

function renderText(text, mentions) {
  const frag = document.createDocumentFragment();
  const names = (mentions || []).filter(Boolean);
  const mentionSrc = names.length
    ? '@(' + names.map(escapeRe).join('|') + ')'
    : null;

  const plain = (str) => {
    if (!str) return;
    if (!mentionSrc) { frag.append(str); return; }
    const re = new RegExp(mentionSrc, 'gu');
    let last = 0, mt;
    while ((mt = re.exec(str))) {
      if (mt.index > last) frag.append(str.slice(last, mt.index));
      frag.append(el('span', { class: 'mention-tag' }, mt[0]));
      last = mt.index + mt[0].length;
    }
    if (last < str.length) frag.append(str.slice(last));
  };

  const urlRe = /https?:\/\/[^\s<>"']+/g;
  let last = 0, mt;
  while ((mt = urlRe.exec(text))) {
    if (mt.index > last) plain(text.slice(last, mt.index));
    frag.append(el('a', { href: mt[0], target: '_blank', rel: 'noopener noreferrer nofollow' }, mt[0]));
    last = mt.index + mt[0].length;
  }
  if (last < text.length) plain(text.slice(last));
  return frag;
}

function attNode(att) {
  const wrap = el('div', { class: 'att' });
  const src = `/files/${att.id}`;
  if (att.kind === 'image') wrap.append(el('img', { src, alt: att.name, loading: 'lazy' }));
  else if (att.kind === 'video') wrap.append(el('video', { src, controls: true, preload: 'metadata' }));
  else if (att.kind === 'audio') wrap.append(el('audio', { src, controls: true, preload: 'metadata' }));
  else wrap.append(el('a', { class: 'filecard', href: src, download: att.name },
    el('span', {}, att.name), el('small', {}, fmtSize(att.size))));
  return wrap;
}

function quoteNode(conv, replyTo) {
  const label = replyTo.deleted
    ? 'Message deleted'
    : `${replyTo.name}: ${replyTo.text || (replyTo.att ? '📎 attachment' : '…')}`;
  return el('button', {
    class: 'quote', type: 'button',
    onclick: () => {
      const node = threadOf(conv).nodes.get(replyTo.id);
      if (!node) return;
      node.scrollIntoView({ block: 'center', behavior: 'smooth' });
      node.classList.add('flash');
      setTimeout(() => node.classList.remove('flash'), 1300);
    },
  }, label);
}

function reactionsNode(conv, m) {
  const wrap = el('div', { class: 'reacts' });
  for (const [emoji, names] of Object.entries(m.reactions || {})) {
    const mine = state.me && names.includes(state.me.name);
    wrap.append(el('button', {
      class: 'chip' + (mine ? ' mine' : ''), type: 'button', title: names.join(', '),
      onclick: () => send({ type: 'react', conv, id: m.id, emoji }),
    }, `${emoji} ${names.length}`));
  }
  if (!wrap.childElementCount) wrap.hidden = true;
  return wrap;
}

function actionsBar(conv, m) {
  const mine = state.me && m.uid === state.me.uid;
  const isRoomOwner = isRoomConv(conv)
    && state.rooms.get(conv.slice(5))?.owner === (state.me && state.me.uid);
  const bar = el('div', { class: 'actions-bar' });
  bar.append(
    el('button', { type: 'button', onclick: () => setReply(conv, m) }, 'Reply'),
    el('button', {
      type: 'button',
      onclick: (e) => {
        e.stopPropagation();
        openPicker(e.currentTarget, (emoji) => send({ type: 'react', conv, id: m.id, emoji }));
      },
    }, 'React'),
  );
  if (mine) bar.append(el('button', { type: 'button', onclick: () => startEdit(conv, m) }, 'Edit'));
  if (mine || isRoomOwner || (state.admin && conv === 'main')) {
    bar.append(el('button', {
      class: 'danger', type: 'button',
      onclick: () => { if (confirm('Delete this message?')) send({ type: 'delete', conv, id: m.id }); },
    }, 'Delete'));
  }
  bar.append(el('button', { type: 'button', onclick: () => openForward(conv, m) }, 'Forward'));
  return bar;
}

function buildMsg(conv, m) {
  if (m.sys) return el('div', { class: 'sys' }, m.text);

  const t = threadOf(conv);
  const mine = state.me && m.uid === state.me.uid;
  const mentioned = state.me && Array.isArray(m.mentions) && m.mentions.includes(state.me.name);

  const node = el('div', {
    class: 'msg' + (mine ? ' me' : '') + (mentioned ? ' mention' : ''),
    'data-id': m.id,
  });

  if (m.av) {
    node.append(el('img', {
      class: 'av', src: `/avatar/${m.uid}?v=${m.av}`, alt: '', loading: 'lazy', 'data-uid': m.uid,
    }));
  }

  const meta = el('div', { class: 'meta' },
    el('span', { class: 'name' }, m.name),
    el('span', { class: 'time', title: new Date(m.ts).toLocaleString() }, fmtTime(m.ts)),
  );
  if (m.edited) meta.append(el('span', { class: 'edited' }, '(edited)'));

  const body = el('div', { class: 'body' }, meta);
  if (m.replyTo) body.append(quoteNode(conv, m.replyTo));
  if (m.fwd) body.append(el('div', { class: 'fwd' }, `Forwarded from ${m.fwd}`));
  if (m.text) body.append(el('div', { class: 'bubble' }, renderText(m.text, m.mentions)));
  if (m.att) body.append(attNode(m.att));
  body.append(reactionsNode(conv, m));

  node.append(body, actionsBar(conv, m));

  node.addEventListener('click', (e) => {
    if (e.target.closest('button, a, input, .actions-bar')) return;
    if (!matchMedia('(hover: none)').matches) return;
    for (const n of document.querySelectorAll('.msg.tapped')) {
      if (n !== node) n.classList.remove('tapped');
    }
    node.classList.toggle('tapped');
  });

  t.nodes.set(m.id, node);
  return node;
}

/* ------------------------------------------------------------------ threads */
function applyMessage(conv, m) {
  const t = threadOf(conv);
  if (m.id !== undefined && m.id !== null && t.msgs.some((x) => x.id === m.id)) return;

  t.msgs.push(m);
  t.last = m.ts || Date.now();

  if (t.msgs.length > 500) {
    const gone = t.msgs.shift();
    if (gone.id !== undefined && gone.id !== null) t.nodes.delete(gone.id);
    if (t.el && t.el.firstElementChild) t.el.firstElementChild.remove();
  }

  if (t.el) {
    const empty = t.el.querySelector('.empty');
    if (empty) empty.remove();
    const stick = conv === state.conv || atBottom(t.el);
    t.el.append(buildMsg(conv, m));
    if (stick) t.el.scrollTop = t.el.scrollHeight;
  }

  if (conv !== state.conv) {
    t.unread = (t.unread || 0) + 1;
  }
}

function applyEdit(conv, id, text, mentions) {
  const t = threadOf(conv);
  const m = t.msgs.find((x) => x.id === id);
  if (!m) return;
  m.text = text;
  m.edited = true;
  m.mentions = mentions || [];
  const old = t.nodes.get(id);
  if (old) old.replaceWith(buildMsg(conv, m));
}

function applyDelete(conv, id) {
  const t = threadOf(conv);
  const i = t.msgs.findIndex((x) => x.id === id);
  if (i >= 0) t.msgs.splice(i, 1);
  const node = t.nodes.get(id);
  if (node) node.remove();
  t.nodes.delete(id);
  if (t.el && !t.msgs.length) t.el.append(el('div', { class: 'empty' }, 'No messages yet — say hello!'));
}

function applyReactions(conv, id, reactions) {
  const t = threadOf(conv);
  const m = t.msgs.find((x) => x.id === id);
  if (!m) return;
  m.reactions = reactions || {};
  const node = t.nodes.get(id);
  if (!node) return;
  const old = node.querySelector('.reacts');
  const fresh = reactionsNode(conv, m);
  if (old) old.replaceWith(fresh);
  else node.querySelector('.body').append(fresh);
}

function switchConv(conv) {
  state.conv = conv;
  state.reply = null;
  hideCtx();
  const t = threadOf(conv);
  t.unread = 0;
  const log = logEl(conv);
  for (const c of $('#logs').children) c.hidden = c !== log;
  updateTitle();
  renderTabs();
  requestAnimationFrame(() => { log.scrollTop = log.scrollHeight; });
  $('#side').classList.remove('open');
  $('#text').focus();
}

function updateTitle() {
  const conv = state.conv;
  const inRoom = isRoomConv(conv);
  const roomExists = inRoom && state.rooms.has(conv.slice(5));
  $('#roomActions').hidden = !roomExists;
  if (conv === 'main') { $('#title').textContent = 'Open Room'; $('#title').title = ''; return; }
  if (inRoom) {
    const r = state.rooms.get(conv.slice(5));
    $('#title').textContent = r ? r.name : 'Private room';
    $('#title').title = r ? `${r.name} · ${r.members.length} member${r.members.length === 1 ? '' : 's'}` : '';
    return;
  }
  $('#title').textContent = convName(conv);
  $('#title').title = '';
}

function renderTabs() {
  const nav = $('#tabs');
  nav.textContent = '';
  const make = (conv, label, unread) => el('button', {
    class: 'tab'
      + (state.conv === conv ? ' active' : '')
      + (isRoomConv(conv) ? ' room' : ''),
    type: 'button',
    onclick: () => switchConv(conv),
  },
    el('span', { class: 'label' }, label),
    unread ? el('span', { class: 'badge' }, String(unread)) : null,
  );

  nav.append(make('main', 'Open Room', threadOf('main').unread));
  const others = [...state.threads.values()]
    .filter((t) => t.conv !== 'main')
    .sort((a, b) => b.last - a.last);
  for (const t of others) nav.append(make(t.conv, convName(t.conv), t.unread));
}

function renderUsers() {
  const ul = $('#userlist');
  ul.textContent = '';
  for (const u of state.users) {
    if (state.me && u.uid === state.me.uid) continue;
    ul.append(el('li', {},
      u.av ? el('img', { class: 'av', src: `/avatar/${u.uid}?v=${u.av}`, alt: '' }) : null,
      el('span', { class: 'uname' }, u.name),
      el('button', { class: 'mini', type: 'button', onclick: () => switchConv(u.uid) }, 'Message'),
    ));
  }
  $('#count').textContent = state.users.length ? `(${state.users.length})` : '';
}

/* ------------------------------------------------------------------ composer */
const textarea = $('#text');
const sendBtn = $('#send');

function autoGrow() {
  textarea.style.height = 'auto';
  textarea.style.height = Math.min(140, textarea.scrollHeight) + 'px';
}

function updateSend() {
  const has = textarea.value.trim().length > 0 || !!state.file;
  sendBtn.disabled = !state.connected || !has;
}

function setReply(conv, m) {
  state.reply = { conv, id: m.id };
  $('#ctxText').textContent = `Replying to ${m.name}: ${m.text || '📎 attachment'}`;
  $('#ctx').hidden = false;
  textarea.focus();
}
function hideCtx() { $('#ctx').hidden = true; state.reply = null; }

function setFile(f) {
  state.file = f;
  if (!f) { $('#chip').hidden = true; return; }
  $('#chipText').textContent = `${f.name} (${fmtSize(f.size)})`;
  $('#chip').hidden = false;
}

function startEdit(conv, m) {
  state.editing = { conv, id: m.id, hasAtt: !!m.att };
  textarea.value = m.text || '';
  autoGrow();
  updateSend();
  sendBtn.textContent = 'Save';
  textarea.focus();
}

function stopEdit() {
  state.editing = null;
  textarea.value = '';
  sendBtn.textContent = 'Send';
  autoGrow();
  updateSend();
}

$('#composer').addEventListener('submit', (e) => {
  e.preventDefault();
  if (!state.connected) return notice('Not connected.');

  if (state.editing) {
    const text = textarea.value.trim();
    if (!text && !state.editing.hasAtt) return;
    send({ type: 'edit', conv: state.editing.conv, id: state.editing.id, text });
    stopEdit();
    return;
  }

  const text = textarea.value.trim();
  if (!text && !state.file) return;
  const replyTo = state.reply && state.reply.conv === state.conv ? state.reply.id : null;
  send({ type: 'send', conv: state.conv, text, fileId: state.file?.id ?? null, replyTo });
  textarea.value = '';
  setFile(null);
  hideCtx();
  autoGrow();
  updateSend();
});

textarea.addEventListener('input', () => {
  autoGrow();
  updateSend();
  updateAc();
});

textarea.addEventListener('keydown', (e) => {
  if (e.key === 'Enter' && !e.shiftKey) {
    const ac = $('#ac');
    if (!ac.hidden) { e.preventDefault(); ac.querySelector('button')?.click(); return; }
    e.preventDefault();
    $('#composer').requestSubmit();
  } else if (e.key === 'Escape') {
    $('#ac').hidden = true;
    if (state.editing) stopEdit();
  }
});

/* ---- attachments */
$('#attach').addEventListener('click', () => $('#file').click());
$('#file').addEventListener('change', async (e) => {
  const f = e.target.files?.[0];
  e.target.value = '';
  if (!f) return;
  if (f.size > 20 * 1024 * 1024) return notice('File is larger than 20 MB.');
  notice('Uploading…');
  try {
    const res = await fetch(`/upload?name=${encodeURIComponent(f.name)}`, {
      method: 'POST',
      headers: { 'content-type': f.type || 'application/octet-stream', 'x-token': store.token },
      body: f,
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) return notice(data.error || 'Upload failed.');
    setFile(data);
    notice('');
  } catch {
    notice('Upload failed.');
  }
  updateSend();
});
$('#chipCancel').addEventListener('click', () => { setFile(null); updateSend(); });
$('#ctxCancel').addEventListener('click', hideCtx);

/* ---- mention autocomplete */
function updateAc() {
  const ac = $('#ac');
  const before = textarea.value.slice(0, textarea.selectionStart);
  const mt = /(?:^|\s)@([\p{L}\p{N}_.-]*)$/u.exec(before);
  if (!mt) { ac.hidden = true; return; }
  const q = mt[1].toLowerCase();
  const list = state.users
    .filter((u) => (!state.me || u.uid !== state.me.uid) && u.name.toLowerCase().startsWith(q))
    .slice(0, 6);
  if (!list.length) { ac.hidden = true; return; }

  ac.textContent = '';
  for (const u of list) {
    ac.append(el('button', {
      type: 'button',
      onclick: () => {
        const start = textarea.selectionStart - mt[1].length - 1;
        const end = textarea.selectionStart;
        textarea.setRangeText('@' + u.name + ' ', start, end, 'end');
        ac.hidden = true;
        textarea.focus();
        autoGrow();
        updateSend();
      },
    }, u.av ? el('img', { class: 'av', src: `/avatar/${u.uid}?v=${u.av}`, alt: '' }) : null, u.name));
  }
  ac.hidden = false;
}

/* ---- emoji picker */
const EMOJIS = ['👍', '❤️', '😂', '🎉', '🔥', '😮', '😢', '🙏', '👀', '✅', '👎', '💯'];

function openPicker(anchor, cb) {
  const picker = $('#picker');
  picker.textContent = '';
  for (const e of EMOJIS) {
    picker.append(el('button', {
      type: 'button',
      onclick: () => { picker.hidden = true; cb(e); },
    }, e));
  }
  picker.hidden = false;
  const r = anchor.getBoundingClientRect();
  picker.style.left = Math.max(8, Math.min(window.innerWidth - 260, r.left)) + 'px';
  picker.style.top = Math.max(8, r.top - 46) + 'px';
}

document.addEventListener('click', (e) => {
  const picker = $('#picker');
  if (!picker.hidden && !picker.contains(e.target)) picker.hidden = true;
});

/* ------------------------------------------------------------------ profile */
const profile = $('#profile');

$('#meBtn').addEventListener('click', () => {
  $('#pName').value = state.me ? state.me.name : '';
  $('#pMsg').textContent = '';
  renderProfileAv();
  $('#adminLogin').hidden = state.admin;
  $('#adminOpen').hidden = !state.admin;
  profile.showModal();
});

function renderProfileAv() {
  const box = $('#pAv');
  box.textContent = '';
  const av = state.users.find((u) => state.me && u.uid === state.me.uid)?.av || 0;
  if (av) box.append(el('img', { class: 'av', src: `/avatar/${state.me.uid}?v=${av}`, alt: '' }));
}

$('#pSave').addEventListener('click', () => {
  const name = $('#pName').value.trim();
  if (!name) return ($('#pMsg').textContent = 'Enter a name.');
  if (!send({ type: 'rename', name })) $('#pMsg').textContent = 'Not connected.';
});

$('#pPick').addEventListener('click', () => $('#pFile').click());
$('#pFile').addEventListener('change', async (e) => {
  const f = e.target.files?.[0];
  e.target.value = '';
  if (!f) return;
  if (f.size > 256 * 1024) return ($('#pMsg').textContent = 'Picture is larger than 256 KB.');
  const res = await fetch('/avatar', {
    method: 'POST',
    headers: { 'content-type': f.type || 'application/octet-stream', 'x-token': store.token },
    body: f,
  });
  const data = await res.json().catch(() => ({}));
  $('#pMsg').textContent = res.ok ? 'Picture updated.' : (data.error || 'Upload failed.');
});

$('#pRemove').addEventListener('click', async () => {
  const res = await fetch('/avatar', { method: 'DELETE', headers: { 'x-token': store.token } });
  $('#pMsg').textContent = res.ok ? 'Picture removed.' : 'Could not remove the picture.';
});

$('#pLogin').addEventListener('click', () => {
  const password = $('#pPass').value;
  if (!password) return ($('#pMsg').textContent = 'Enter the admin password.');
  send({ type: 'admin_login', password });
  $('#pPass').value = '';
});

$('#pOpenAdmin').addEventListener('click', () => {
  profile.close();
  $('#adminDlg').showModal();
  send({ type: 'admin_state' });
});

/* ------------------------------------------------------------------ rooms */
function openRoomDialog(mode, roomId) {
  const dlg = $('#roomDlg');
  const isAdd = mode === 'add';
  $('#roomDlgTitle').textContent = isAdd ? 'Add people to room' : 'New private room';
  $('#roomSubmit').textContent = isAdd ? 'Add' : 'Create';
  $('#roomNameWrap').hidden = isAdd;
  $('#roomMsg').textContent = '';

  const list = $('#roomMembers');
  list.textContent = '';
  const existing = isAdd ? new Set((state.rooms.get(roomId)?.members || []).map((x) => x.uid)) : new Set();
  let count = 0;
  for (const u of state.users) {
    if (!state.me || u.uid === state.me.uid || existing.has(u.uid)) continue;
    count++;
    list.append(el('li', {},
      el('label', {},
        el('input', { type: 'checkbox', value: u.uid }),
        u.av ? el('img', { class: 'av', src: `/avatar/${u.uid}?v=${u.av}`, alt: '' }) : null,
        el('span', {}, u.name),
      ),
    ));
  }
  if (!count) list.append(el('li', { class: 'muted' }, 'No other users are online right now.'));

  dlg.dataset.mode = mode;
  dlg.dataset.room = roomId || '';
  $('#roomName').value = '';
  dlg.showModal();
  (isAdd ? list.querySelector('input') : $('#roomName'))?.focus();
}

$('#newRoomBtn').addEventListener('click', () => openRoomDialog('create'));
$('#roomAddBtn').addEventListener('click', () => {
  if (isRoomConv(state.conv)) openRoomDialog('add', state.conv.slice(5));
});

$('#roomSubmit').addEventListener('click', () => {
  const dlg = $('#roomDlg');
  const mode = dlg.dataset.mode;
  const roomId = dlg.dataset.room;
  const checked = [...dlg.querySelectorAll('#roomMembers input:checked')].map((x) => x.value);
  if (mode === 'add') {
    if (!checked.length) return ($('#roomMsg').textContent = 'Pick at least one person.');
    for (const uid of checked) send({ type: 'room_add', room: roomId, uid });
    dlg.close();
    return;
  }
  if (!checked.length) return ($('#roomMsg').textContent = 'Pick at least one person.');
  const name = $('#roomName').value.trim();
  if (!send({ type: 'room_create', name: name || 'Private room', members: checked })) {
    $('#roomMsg').textContent = 'Not connected.';
    return;
  }
  dlg.close();
});

$('#roomName').addEventListener('keydown', (e) => {
  if (e.key === 'Enter') { e.preventDefault(); $('#roomSubmit').click(); }
});

function openRoomInfo() {
  if (!isRoomConv(state.conv)) return;
  const r = state.rooms.get(state.conv.slice(5));
  if (!r) return;
  $('#roomInfoTitle').textContent = r.name;
  const list = $('#roomInfoMembers');
  list.textContent = '';
  for (const { uid, name } of r.members) {
    const online = state.users.find((u) => u.uid === uid);
    const isMe = state.me && state.me.uid === uid;
    const isOwner = r.owner === uid;
    list.append(el('li', {},
      online && online.av ? el('img', { class: 'av', src: `/avatar/${uid}?v=${online.av}`, alt: '' }) : null,
      el('span', { class: 'grow' + (isOwner ? ' owner' : '') },
        name,
        isMe ? ' (you)' : '',
        isOwner ? ' ★' : '',
      ),
      el('span', { class: 'muted' }, online ? '' : 'offline'),
      state.me && state.me.uid === r.owner && !isMe
        ? el('button', {
            class: 'mini', type: 'button',
            onclick: () => send({ type: 'room_kick', room: r.id, uid }),
          }, 'Remove')
        : null,
    ));
  }
  $('#roomDeleteBtn').hidden = !(state.me && state.me.uid === r.owner);
  $('#roomLeaveBtn').textContent = state.me && state.me.uid === r.owner
    ? 'Leave (transfers ownership)' : 'Leave room';
  $('#roomInfoDlg').dataset.room = r.id;
  $('#roomInfoDlg').showModal();
}

$('#roomInfoBtn').addEventListener('click', openRoomInfo);

$('#roomLeaveBtn').addEventListener('click', () => {
  const id = $('#roomInfoDlg').dataset.room;
  if (!id) return;
  if (!confirm('Leave this room?')) return;
  send({ type: 'room_leave', room: id });
  $('#roomInfoDlg').close();
});

$('#roomDeleteBtn').addEventListener('click', () => {
  const id = $('#roomInfoDlg').dataset.room;
  if (!id) return;
  if (!confirm('Delete this room for everyone?')) return;
  send({ type: 'room_delete', room: id });
  $('#roomInfoDlg').close();
});

/* ------------------------------------------------------------------ forward */
function openForward(conv, m) {
  state.fwd = { conv, id: m.id };
  const list = $('#fwdList');
  list.textContent = '';

  const targets = [{ conv: 'main', name: 'Open Room' }];
  for (const u of state.users) {
    if (state.me && u.uid === state.me.uid) continue;
    targets.push({ conv: u.uid, name: u.name });
  }
  for (const r of state.rooms.values()) {
    targets.push({ conv: 'room:' + r.id, name: '#' + r.name });
  }

  let any = false;
  for (const t of targets) {
    if (t.conv === conv) continue;
    any = true;
    list.append(el('li', {}, el('button', {
      type: 'button',
      onclick: () => {
        send({ type: 'forward', from: conv, to: t.conv, id: m.id });
        $('#fwd').close();
      },
    }, t.name)));
  }
  if (!any) list.append(el('li', { class: 'muted' }, 'Nowhere to forward to.'));
  $('#fwd').showModal();
}

/* ------------------------------------------------------------------ admin */
function sendAdmin(obj) {
  if (!state.admin) return notice('Admins only.');
  send(obj);
}

function renderAdmin(st) {
  state.adminState = st;
  $('#aSlow').value = st.slow;

  const ut = $('#aUsers');
  ut.textContent = '';
  ut.append(el('tr', {}, el('th', {}, 'Name'), el('th', {}, 'IP'), el('th', {}, 'Status'), el('th', {}, 'Actions')));
  for (const u of st.users) {
    const status = [u.admin ? 'admin' : '', u.muted ? `muted ${u.muted}m` : ''].filter(Boolean).join(', ') || 'active';
    ut.append(el('tr', {},
      el('td', {}, u.name),
      el('td', { class: 'muted' }, u.ip),
      el('td', {}, status),
      el('td', {},
        el('button', { class: 'mini', type: 'button', onclick: () => sendAdmin({ type: 'admin_kick', uid: u.uid }) }, 'Kick'),
        el('button', {
          class: 'mini', type: 'button',
          onclick: () => sendAdmin({ type: 'admin_mute', uid: u.uid, minutes: u.muted ? 0 : 10 }),
        }, u.muted ? 'Unmute' : 'Mute'),
        el('button', {
          class: 'mini', type: 'button',
          onclick: () => {
            const mins = prompt(`Ban ${u.name} for how many minutes? (0 = forever)`, '60');
            if (mins === null) return;
            const reason = prompt('Reason (optional):', '') || '';
            sendAdmin({ type: 'admin_ban', uid: u.uid, minutes: Number(mins) || 0, reason });
          },
        }, 'Ban'),
      ),
    ));
  }

  const bt = $('#aBans');
  bt.textContent = '';
  bt.append(el('tr', {}, el('th', {}, 'IP'), el('th', {}, 'Reason'), el('th', {}, 'Expires'), el('th', {}, '')));
  for (const b of st.bans) {
    bt.append(el('tr', {},
      el('td', {}, b.ip),
      el('td', { class: 'muted' }, b.reason || '—'),
      el('td', { class: 'muted' }, b.expires ? new Date(b.expires).toLocaleString() : 'never'),
      el('td', {}, el('button', {
        class: 'mini', type: 'button',
        onclick: () => sendAdmin({ type: 'admin_unban', ip: b.ip }),
      }, 'Unban')),
    ));
  }
}

$('#aBanBtn').addEventListener('click', () => {
  const ip = $('#aBanIp').value.trim();
  const minutes = Number($('#aBanMin').value) || 0;
  if (!ip) return;
  sendAdmin({ type: 'admin_ban', ip, minutes, reason: '' });
  $('#aBanIp').value = '';
  $('#aBanMin').value = '';
});

$('#aSlowBtn').addEventListener('click', () => {
  sendAdmin({ type: 'admin_slow', seconds: Number($('#aSlow').value) || 0 });
});

$('#aAnnBtn').addEventListener('click', () => {
  const text = $('#aAnn').value.trim();
  if (!text) return;
  sendAdmin({ type: 'admin_announce', text });
  $('#aAnn').value = '';
});

$('#aClear').addEventListener('click', () => {
  if (confirm('Delete every message in the room?')) sendAdmin({ type: 'admin_clear' });
});

/* ------------------------------------------------------------------ server events */
function handle(m) {
  switch (m.type) {
    case 'welcome': {
      state.connected = true;
      state.me = m.me;
      state.slow = m.slow || 0;
      state.admin = !!m.me.admin;
      state.users = m.users || [];
      state.stopped = false;
      $('#banner').hidden = true;
      setStatus('Connected');

      state.rooms = new Map();
      for (const r of m.rooms || []) {
        state.rooms.set(r.id, { id: r.id, name: r.name, owner: r.owner, members: r.members.slice() });
      }

      for (const t of [...state.threads.values()]) if (t.el) t.el.remove();
      state.threads.clear();
      $('#logs').textContent = '';

      const main = threadOf('main');
      main.msgs = (m.history || []).slice();
      main.last = main.msgs.length ? main.msgs[main.msgs.length - 1].ts : Date.now();

      for (const r of m.rooms || []) {
        const t = threadOf('room:' + r.id);
        t.msgs = r.msgs.slice();
        t.last = r.msgs.length ? r.msgs[r.msgs.length - 1].ts : Date.now();
      }

      renderUsers();
      const cur = state.conv;
      const canView =
        cur === 'main' ||
        (isRoomConv(cur) && state.rooms.has(cur.slice(5))) ||
        (!isRoomConv(cur) && state.users.some((u) => u.uid === cur));
      switchConv(canView ? cur : 'main');
      updateSend();
      break;
    }

    case 'users':
      state.users = m.users || [];
      renderUsers();
      renderTabs();
      updateTitle();
      break;

    case 'message': {
      if (isRoomConv(m.conv) && !state.rooms.has(m.conv.slice(5))) {
        const id = m.conv.slice(5);
        state.rooms.set(id, { id, name: 'Private room', owner: null, members: [] });
      }
      if (
        m.conv !== 'main' &&
        !isRoomConv(m.conv) &&
        state.me &&
        m.conv !== state.me.uid &&
        !state.users.some((u) => u.uid === m.conv)
      ) {
        state.users.push({ uid: m.conv, name: m.message.name, av: m.message.av });
        renderUsers();
      }
      applyMessage(m.conv, m.message);
      renderTabs();
      break;
    }

    case 'edit': applyEdit(m.conv, m.id, m.text, m.mentions); break;
    case 'delete': applyDelete(m.conv, m.id); break;
    case 'reactions': applyReactions(m.conv, m.id, m.reactions); break;

    case 'dm_closed': {
      const t = state.threads.get(m.peer);
      if (t) {
        if (t.el) t.el.remove();
        state.threads.delete(m.peer);
        if (state.conv === m.peer) switchConv('main');
        renderTabs();
      }
      break;
    }

    case 'avatar': {
      const u = state.users.find((x) => x.uid === m.uid);
      if (u) u.av = m.av;
      for (const img of document.querySelectorAll(`img.av[data-uid="${CSS.escape(m.uid)}"]`)) {
        if (m.av) img.src = `/avatar/${m.uid}?v=${m.av}`;
        else img.remove();
      }
      renderUsers();
      renderProfileAv();
      break;
    }

    case 'renamed':
      if (state.me) {
        state.me.name = m.name;
        store.name = m.name;
        localStorage.setItem('orc.name', m.name);
      }
      $('#pMsg').textContent = 'Name saved.';
      $('#meName').textContent = m.name;
      break;

    case 'system':
      applyMessage(state.conv, { sys: true, text: m.text, ts: Date.now() });
      renderTabs();
      break;

    case 'slow':
      state.slow = m.seconds || 0;
      break;

    case 'cleared':
      if (m.conv === 'main') {
        const t = threadOf('main');
        t.msgs = [];
        t.nodes.clear();
        if (t.el) { t.el.textContent = ''; t.el.append(el('div', { class: 'empty' }, 'The room was cleared.')); }
      }
      break;

    case 'error':
      notice(m.message);
      if (profile.open) $('#pMsg').textContent = m.message;
      break;

    case 'room_state': {
      const r = m.room;
      const wasKnown = state.rooms.has(r.id);
      state.rooms.set(r.id, { id: r.id, name: r.name, owner: r.owner, members: r.members.slice() });
      const conv = 'room:' + r.id;
      const t = threadOf(conv);
      t.msgs = r.msgs.slice();
      t.last = r.msgs.length ? r.msgs[r.msgs.length - 1].ts : Date.now();
      if (t.el) renderLog(conv);

      if (!wasKnown && state.me && r.owner === state.me.uid) {
        switchConv(conv);
      } else if (!wasKnown) {
        t.unread = r.msgs.length;
        notice(`You were added to a room: ${r.name}`);
      }
      if (state.conv === conv) updateTitle();
      renderTabs();
      break;
    }

    case 'room_members': {
      const room = state.rooms.get(m.room);
      if (room) {
        room.members = m.members.slice();
        room.owner = m.owner;
        room.name = m.name;
      }
      if (state.me && !m.members.some((x) => x.uid === state.me.uid)) {
        handle({ type: 'room_closed', room: m.room });
        break;
      }
      if (state.conv === 'room:' + m.room) updateTitle();
      renderTabs();
      break;
    }

    case 'room_closed': {
      const conv = 'room:' + m.room;
      const wasCurrent = state.conv === conv;
      state.rooms.delete(m.room);
      const t = state.threads.get(conv);
      if (t) {
        if (t.el) t.el.remove();
        state.threads.delete(conv);
      }
      if (wasCurrent) switchConv('main');
      if (m.deleted) notice('The room was deleted by its owner.');
      else if (m.alone) notice('Everyone else left, so the room was closed.');
      renderTabs();
      break;
    }

    case 'admin_ok':
      state.admin = true;
      store.admin = m.token;
      localStorage.setItem('orc.admin', m.token);
      $('#adminLogin').hidden = true;
      $('#adminOpen').hidden = false;
      $('#pMsg').textContent = 'Admin unlocked.';
      break;

    case 'admin_state':
      renderAdmin(m);
      break;
  }
}

/* ------------------------------------------------------------------ boot */
$('#meName').textContent = store.name || 'You';
for (const btn of document.querySelectorAll('dialog [data-close]')) {
  btn.addEventListener('click', () => btn.closest('dialog').close());
}

$('#menuBtn').addEventListener('click', (e) => {
  e.stopPropagation();
  $('#side').classList.toggle('open');
});
document.addEventListener('click', (e) => {
  const side = $('#side');
  if (side.classList.contains('open') && !side.contains(e.target) && e.target.id !== 'menuBtn') {
    side.classList.remove('open');
  }
});

autoGrow();
updateSend();
renderTabs();
switchConv('main');
connect();
