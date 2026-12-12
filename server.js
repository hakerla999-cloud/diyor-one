// Diyor One — мессенджер и лента. Сервер: аккаунты, чаты, группы, каналы, посты, истории.
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { Server } from 'socket.io';

const DIR = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT) || 3000;
const DATA = process.env.DATA_DIR || path.join(DIR, 'data');
const DB_FILE = path.join(DATA, 'db.json');

// ---------- статика ----------
const STATIC = {
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/index.html': ['index.html', 'text/html; charset=utf-8'],
  '/sw.js': ['sw.js', 'text/javascript; charset=utf-8'],
  '/manifest.webmanifest': ['manifest.webmanifest', 'application/manifest+json'],
  '/icon-192.png': ['icon-192.png', 'image/png'],
  '/icon-512.png': ['icon-512.png', 'image/png'],
};
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/healthz') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url === '/robots.txt') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('User-agent: *\nAllow: /\n'); }
  const file = STATIC[url];
  if (!file) { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('Not found'); }
  fs.readFile(path.join(DIR, file[0]), (err, body) => {
    if (err) { res.writeHead(404); return res.end(); }
    res.writeHead(200, { 'content-type': file[1], 'cache-control': 'no-cache' });
    res.end(body);
  });
});
const io = new Server(server, { maxHttpBufferSize: 3e6 });

// ---------- база ----------
let db = { users: {}, sessions: {}, chats: {}, messages: {}, posts: [], stories: [] };
try { db = { ...db, ...JSON.parse(fs.readFileSync(DB_FILE, 'utf8')) }; } catch { /* новая база */ }
let saveTimer = null;
function save() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    try { fs.mkdirSync(DATA, { recursive: true }); fs.writeFileSync(DB_FILE + '.tmp', JSON.stringify(db)); fs.renameSync(DB_FILE + '.tmp', DB_FILE); }
    catch (e) { console.error('save', e.message); }
  }, 1500);
}

const id = () => crypto.randomBytes(8).toString('hex');
const now = () => Date.now();
const clean = (s, max) => String(s ?? '').replace(/[\p{Cc}\p{Cf}]/gu, (c) => (c === '\n' ? c : '')).trim().slice(0, max);
const img = (s, max = 1_200_000) => (typeof s === 'string' && /^data:image\/(jpeg|png|webp);base64,/.test(s) && s.length <= max ? s : null);
const hash = (password, salt = crypto.randomBytes(16).toString('hex')) => salt + ':' + crypto.scryptSync(password, salt, 32).toString('hex');
const verify = (password, stored) => {
  const [salt, h] = String(stored).split(':');
  const test = crypto.scryptSync(password, salt, 32);
  return h && crypto.timingSafeEqual(Buffer.from(h, 'hex'), test);
};

const online = new Map(); // userId -> Set(socket)
const isOnline = (uid) => (online.get(uid)?.size || 0) > 0;
function profile(u) {
  if (!u) return null;
  return { id: u.id, username: u.username, name: u.name, bio: u.bio, avatar: u.avatar, online: isOnline(u.id), lastSeen: u.lastSeen, verified: !!u.verified };
}
function emitTo(uid, event, data) { for (const s of online.get(uid) || []) s.emit(event, data); }
function emitAll(event, data) { for (const set of online.values()) for (const s of set) s.emit(event, data); }

function chatFor(chat, uid) {
  const msgs = db.messages[chat.id] || [];
  const last = msgs[msgs.length - 1] || null;
  const readAt = chat.read?.[uid] || 0;
  const unread = msgs.filter((m) => m.t > readAt && m.from !== uid).length;
  let peerRead = 0;
  if (chat.type === 'dm') { const peer = chat.members.find((m) => m !== uid); peerRead = chat.read?.[peer] || 0; }
  return {
    id: chat.id, type: chat.type, title: chat.title, about: chat.about, avatar: chat.avatar, owner: chat.owner,
    members: chat.type === 'channel' ? [] : chat.members, count: chat.members.length, admins: chat.admins,
    joined: chat.members.includes(uid), last, unread, peerRead, lastAt: chat.lastAt, pinned: !!chat.pinned?.[uid],
  };
}
function visibleUsers(uid) {
  const ids = new Set([uid]);
  for (const c of Object.values(db.chats)) if (c.members.includes(uid) && c.type !== 'channel') c.members.forEach((m) => ids.add(m));
  for (const f of db.users[uid]?.following || []) ids.add(f);
  return Object.fromEntries([...ids].filter((i) => db.users[i]).map((i) => [i, profile(db.users[i])]));
}
function pushChat(chat) {
  for (const m of chat.members) emitTo(m, 'chat', chatFor(chat, m));
}

// стартовый канал, чтобы новичку было что почитать
if (!Object.values(db.chats).some((c) => c.system)) {
  const cid = id();
  db.chats[cid] = { id: cid, type: 'channel', system: true, title: 'Diyor One — новости', about: 'Официальный канал: новые функции и советы.', avatar: null, owner: null, admins: [], members: [], created: now(), lastAt: now(), read: {} };
  db.messages[cid] = [
    { id: id(), from: null, text: 'Добро пожаловать в Diyor One! 👋\nЗдесь можно переписываться, создавать группы и каналы, публиковать посты и истории.', t: now() },
    { id: id(), from: null, text: 'Совет: нажмите «Установить» в меню, чтобы добавить Diyor One на телефон как приложение.', t: now() + 1 },
  ];
  save();
}

// ---------- соединения ----------
io.on('connection', (socket) => {
  let me = null;
  const on = (event, handler, auth = true) => socket.on(event, (data, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      if (auth && !me) return reply({ error: 'Войдите в аккаунт' });
      handler(data && typeof data === 'object' ? data : {}, reply);
    } catch (e) { console.error(event, e); reply({ error: 'Ошибка сервера' }); }
  });
  const user = () => db.users[me];

  function login(uid, reply) {
    me = uid;
    if (!online.has(uid)) online.set(uid, new Set());
    online.get(uid).add(socket);
    const token = crypto.randomBytes(24).toString('hex');
    db.sessions[token] = { uid, t: now() };
    save();
    broadcastPresence(uid);
    reply({ token, me: { ...profile(user()) } });
  }
  function broadcastPresence(uid) {
    const p = profile(db.users[uid]);
    for (const u of Object.keys(visibleUsers(uid))) if (u !== uid) emitTo(u, 'user', p);
  }

  on('register', (d, reply) => {
    const username = clean(d.username, 24).toLowerCase().replace(/^@/, '');
    const name = clean(d.name, 40);
    const password = String(d.password || '');
    if (!/^[a-z0-9_]{4,24}$/.test(username)) return reply({ error: 'Имя пользователя: 4–24 символа, латиница, цифры и _' });
    if (!name) return reply({ error: 'Введите имя' });
    if (password.length < 6) return reply({ error: 'Пароль — минимум 6 символов' });
    if (Object.values(db.users).some((u) => u.username === username)) return reply({ error: 'Это имя пользователя уже занято' });
    const uid = id();
    db.users[uid] = { id: uid, username, name, bio: '', avatar: null, pass: hash(password), created: now(), following: [], lastSeen: now() };
    const news = Object.values(db.chats).find((c) => c.system);
    if (news) news.members.push(uid);
    login(uid, reply);
  }, false);

  on('login', (d, reply) => {
    const username = clean(d.username, 24).toLowerCase().replace(/^@/, '');
    const u = Object.values(db.users).find((x) => x.username === username);
    if (!u || !verify(String(d.password || ''), u.pass)) return reply({ error: 'Неверное имя пользователя или пароль' });
    login(u.id, reply);
  }, false);

  on('resume', (d, reply) => {
    const s = db.sessions[String(d.token || '')];
    if (!s || !db.users[s.uid]) return reply({ error: 'Сессия истекла' });
    me = s.uid;
    if (!online.has(me)) online.set(me, new Set());
    online.get(me).add(socket);
    broadcastPresence(me);
    reply({ me: profile(user()) });
  }, false);

  on('logout', (d, reply) => {
    delete db.sessions[String(d.token || '')];
    save();
    reply({ ok: true });
  });

  on('sync', (d, reply) => {
    const chats = Object.values(db.chats).filter((c) => c.members.includes(me)).map((c) => chatFor(c, me));
    reply({ me: profile(user()), chats, users: visibleUsers(me) });
  });

  on('open', (d, reply) => {
    const chat = db.chats[d.chatId];
    if (!chat) return reply({ error: 'Чат не найден' });
    if (!chat.members.includes(me) && chat.type !== 'channel') return reply({ error: 'Вы не участник' });
    const msgs = (db.messages[chat.id] || []).slice(-150);
    const users = {};
    for (const m of msgs) if (m.from && db.users[m.from]) users[m.from] = profile(db.users[m.from]);
    for (const m of chat.type === 'channel' ? [] : chat.members) if (db.users[m]) users[m] = profile(db.users[m]);
    if (chat.members.includes(me)) markRead(chat);
    reply({ chat: chatFor(chat, me), messages: msgs, users });
  });

  function markRead(chat) {
    (chat.read ||= {})[me] = now();
    save();
    if (chat.type === 'dm') pushChat(chat); else emitTo(me, 'chat', chatFor(chat, me));
  }
  on('read', (d, reply) => { const c = db.chats[d.chatId]; if (c?.members.includes(me)) markRead(c); reply({ ok: true }); });

  on('send', (d, reply) => {
    const chat = db.chats[d.chatId];
    if (!chat || !chat.members.includes(me)) return reply({ error: 'Вы не участник чата' });
    if (chat.type === 'channel' && chat.owner !== me && !chat.admins.includes(me)) return reply({ error: 'В канале пишут только админы' });
    const text = clean(d.text, 4000);
    const image = img(d.image);
    if (!text && !image) return reply({ error: 'Пустое сообщение' });
    const msg = { id: id(), from: me, text, image, t: now(), reply: d.reply ? clean(d.reply, 40) : null };
    (db.messages[chat.id] ||= []).push(msg);
    if (db.messages[chat.id].length > 2000) db.messages[chat.id].splice(0, 200);
    chat.lastAt = msg.t;
    (chat.read ||= {})[me] = msg.t;
    save();
    for (const m of chat.members) emitTo(m, 'msg', { chatId: chat.id, msg, from: profile(user()) });
    pushChat(chat);
    reply({ msg });
  });

  on('delete', (d, reply) => {
    const chat = db.chats[d.chatId];
    const list = db.messages[d.chatId] || [];
    const i = list.findIndex((m) => m.id === d.msgId);
    if (!chat || i < 0 || (list[i].from !== me && chat.owner !== me)) return reply({ error: 'Нельзя удалить' });
    list.splice(i, 1);
    save();
    for (const m of chat.members) emitTo(m, 'deleted', { chatId: chat.id, msgId: d.msgId });
    pushChat(chat);
    reply({ ok: true });
  });

  on('typing', (d) => {
    const chat = db.chats[d.chatId];
    if (!chat?.members.includes(me) || chat.type === 'channel') return;
    for (const m of chat.members) if (m !== me) emitTo(m, 'typing', { chatId: chat.id, uid: me, name: user().name });
  });

  on('dm', (d, reply) => {
    const other = db.users[d.userId];
    if (!other) return reply({ error: 'Пользователь не найден' });
    let chat = Object.values(db.chats).find((c) => c.type === 'dm' && c.members.includes(me) && c.members.includes(other.id) && (other.id !== me || c.members.length === 1));
    if (!chat) {
      const cid = id();
      chat = db.chats[cid] = { id: cid, type: 'dm', members: other.id === me ? [me] : [me, other.id], admins: [], owner: null, created: now(), lastAt: now(), read: {} };
      save();
      pushChat(chat);
    }
    reply({ chatId: chat.id, users: { [other.id]: profile(other) } });
  });

  on('createChat', (d, reply) => {
    const type = d.type === 'channel' ? 'channel' : 'group';
    const title = clean(d.title, 60);
    if (!title) return reply({ error: 'Введите название' });
    const members = [...new Set([me, ...(Array.isArray(d.members) ? d.members : []).filter((m) => db.users[m])])];
    const cid = id();
    const chat = db.chats[cid] = { id: cid, type, title, about: clean(d.about, 200), avatar: img(d.avatar, 300_000), owner: me, admins: [me], members, public: type === 'channel' || !!d.public, created: now(), lastAt: now(), read: {} };
    db.messages[cid] = [{ id: id(), from: null, service: true, text: type === 'channel' ? `Канал «${title}» создан` : `${user().name} создал группу «${title}»`, t: now() }];
    save();
    pushChat(chat);
    reply({ chatId: cid });
  });

  on('join', (d, reply) => {
    const chat = db.chats[d.chatId];
    if (!chat || chat.type === 'dm' || (!chat.public && chat.type !== 'channel')) return reply({ error: 'Нельзя вступить' });
    if (!chat.members.includes(me)) {
      chat.members.push(me);
      if (chat.type === 'group') db.messages[chat.id].push({ id: id(), from: null, service: true, text: `${user().name} вступил в группу`, t: now() });
      save();
    }
    pushChat(chat);
    reply({ ok: true });
  });

  on('leave', (d, reply) => {
    const chat = db.chats[d.chatId];
    if (!chat || chat.type === 'dm') return reply({ error: 'Нельзя выйти' });
    chat.members = chat.members.filter((m) => m !== me);
    if (chat.type === 'group') db.messages[chat.id].push({ id: id(), from: null, service: true, text: `${user().name} покинул группу`, t: now() });
    save();
    emitTo(me, 'chatGone', { chatId: chat.id });
    pushChat(chat);
    reply({ ok: true });
  });

  on('addMember', (d, reply) => {
    const chat = db.chats[d.chatId];
    const u = db.users[d.userId];
    if (!chat || chat.type !== 'group' || !chat.members.includes(me) || !u) return reply({ error: 'Нельзя добавить' });
    if (!chat.members.includes(u.id)) {
      chat.members.push(u.id);
      db.messages[chat.id].push({ id: id(), from: null, service: true, text: `${user().name} добавил ${u.name}`, t: now() });
      save();
    }
    pushChat(chat);
    reply({ ok: true });
  });

  on('editChat', (d, reply) => {
    const chat = db.chats[d.chatId];
    if (!chat || chat.owner !== me) return reply({ error: 'Только владелец' });
    if (d.title) chat.title = clean(d.title, 60) || chat.title;
    if ('about' in d) chat.about = clean(d.about, 200);
    if (d.avatar) chat.avatar = img(d.avatar, 300_000) || chat.avatar;
    save();
    pushChat(chat);
    reply({ ok: true });
  });

  on('pin', (d, reply) => {
    const chat = db.chats[d.chatId];
    if (!chat?.members.includes(me)) return reply({ error: 'Нет чата' });
    (chat.pinned ||= {})[me] = !chat.pinned[me];
    save();
    emitTo(me, 'chat', chatFor(chat, me));
    reply({ ok: true });
  });

  on('search', (d, reply) => {
    const q = clean(d.q, 40).toLowerCase().replace(/^@/, '');
    if (!q) return reply({ users: [], chats: [] });
    const users = Object.values(db.users).filter((u) => u.username.includes(q) || u.name.toLowerCase().includes(q)).slice(0, 20).map(profile);
    const chats = Object.values(db.chats).filter((c) => c.type !== 'dm' && (c.public || c.type === 'channel') && c.title.toLowerCase().includes(q)).slice(0, 20).map((c) => chatFor(c, me));
    reply({ users, chats });
  });

  // ---------- профиль ----------
  on('profile', (d, reply) => {
    const u = db.users[d.userId || me];
    if (!u) return reply({ error: 'Пользователь не найден' });
    const followers = Object.values(db.users).filter((x) => x.following.includes(u.id)).length;
    const posts = db.posts.filter((p) => p.author === u.id).sort((a, b) => b.t - a.t).map(postView);
    reply({ user: profile(u), followers, following: u.following.length, posts, isFollowing: user().following.includes(u.id) });
  });

  on('updateProfile', (d, reply) => {
    const u = user();
    if ('name' in d) u.name = clean(d.name, 40) || u.name;
    if ('bio' in d) u.bio = clean(d.bio, 160);
    if (d.avatar) u.avatar = img(d.avatar, 300_000) || u.avatar;
    if (d.removeAvatar) u.avatar = null;
    if ('username' in d) {
      const username = clean(d.username, 24).toLowerCase().replace(/^@/, '');
      if (!/^[a-z0-9_]{4,24}$/.test(username)) return reply({ error: 'Имя пользователя: 4–24 символа, латиница, цифры и _' });
      if (Object.values(db.users).some((x) => x.username === username && x.id !== u.id)) return reply({ error: 'Это имя пользователя уже занято' });
      u.username = username;
    }
    save();
    broadcastPresence(me);
    emitTo(me, 'user', profile(u));
    reply({ me: profile(u) });
  });

  on('follow', (d, reply) => {
    const u = user();
    if (!db.users[d.userId] || d.userId === me) return reply({ error: 'Нельзя' });
    if (u.following.includes(d.userId)) u.following = u.following.filter((x) => x !== d.userId);
    else { u.following.push(d.userId); emitTo(d.userId, 'notify', { text: `${u.name} подписался на вас`, uid: me }); }
    save();
    reply({ isFollowing: u.following.includes(d.userId) });
  });

  // ---------- лента ----------
  function postView(p) {
    return { ...p, likes: p.likes.length, liked: p.likes.includes(me), author: profile(db.users[p.author]), comments: p.comments.slice(-50).map((c) => ({ ...c, author: profile(db.users[c.author]) })) };
  }
  on('feed', (d, reply) => {
    const follow = new Set([me, ...user().following]);
    let posts = db.posts.filter((p) => follow.has(p.author));
    if (posts.length < 10) posts = [...posts, ...db.posts.filter((p) => !follow.has(p.author)).slice(-30)];
    posts = posts.sort((a, b) => b.t - a.t).slice(0, 60).map(postView);
    const fresh = db.stories.filter((s) => now() - s.t < 86_400_000);
    const byAuthor = {};
    for (const s of fresh) (byAuthor[s.author] ||= []).push({ id: s.id, image: s.image, text: s.text, bg: s.bg, t: s.t, seen: s.views.includes(me), views: s.author === me ? s.views.length : undefined });
    const stories = Object.entries(byAuthor).map(([uid, list]) => ({ user: profile(db.users[uid]), list, seen: list.every((x) => x.seen) }))
      .sort((a, b) => (a.user.id === me ? -1 : b.user.id === me ? 1 : Number(a.seen) - Number(b.seen) || (follow.has(b.user.id) - follow.has(a.user.id))));
    const suggest = Object.values(db.users).filter((u) => u.id !== me && !follow.has(u.id)).slice(-8).map(profile);
    reply({ posts, stories, suggest });
  });

  on('post', (d, reply) => {
    const image = img(d.image);
    if (!image) return reply({ error: 'Добавьте фото' });
    const p = { id: id(), author: me, image, caption: clean(d.caption, 2200), t: now(), likes: [], comments: [] };
    db.posts.push(p);
    if (db.posts.length > 1500) db.posts.splice(0, 100);
    save();
    emitAll('feedChanged');
    reply({ post: postView(p) });
  });

  on('like', (d, reply) => {
    const p = db.posts.find((x) => x.id === d.postId);
    if (!p) return reply({ error: 'Пост не найден' });
    if (p.likes.includes(me)) p.likes = p.likes.filter((x) => x !== me);
    else { p.likes.push(me); if (p.author !== me) emitTo(p.author, 'notify', { text: `${user().name} оценил ваш пост ❤️`, uid: me }); }
    save();
    reply({ likes: p.likes.length, liked: p.likes.includes(me) });
  });

  on('comment', (d, reply) => {
    const p = db.posts.find((x) => x.id === d.postId);
    const text = clean(d.text, 500);
    if (!p || !text) return reply({ error: 'Нельзя' });
    const c = { id: id(), author: me, text, t: now() };
    p.comments.push(c);
    save();
    if (p.author !== me) emitTo(p.author, 'notify', { text: `${user().name}: ${text.slice(0, 60)}`, uid: me });
    reply({ comment: { ...c, author: profile(user()) } });
  });

  on('deletePost', (d, reply) => {
    const i = db.posts.findIndex((x) => x.id === d.postId && x.author === me);
    if (i < 0) return reply({ error: 'Нельзя удалить' });
    db.posts.splice(i, 1);
    save();
    emitAll('feedChanged');
    reply({ ok: true });
  });

  on('story', (d, reply) => {
    const image = img(d.image);
    const text = clean(d.text, 200);
    if (!image && !text) return reply({ error: 'Добавьте фото или текст' });
    db.stories.push({ id: id(), author: me, image, text, bg: /^#[0-9a-f]{6}$/i.test(d.bg) ? d.bg : '#6c4cf5', t: now(), views: [] });
    db.stories = db.stories.filter((s) => now() - s.t < 86_400_000);
    save();
    emitAll('feedChanged');
    reply({ ok: true });
  });

  on('viewStory', (d, reply) => {
    const s = db.stories.find((x) => x.id === d.storyId);
    if (s && !s.views.includes(me) && s.author !== me) { s.views.push(me); save(); }
    reply({ ok: true });
  });

  socket.on('disconnect', () => {
    if (!me) return;
    const set = online.get(me);
    set?.delete(socket);
    if (!set?.size) {
      online.delete(me);
      if (db.users[me]) { db.users[me].lastSeen = now(); save(); broadcastPresence(me); }
    }
  });
});

server.listen(PORT, '0.0.0.0', () => console.log(`Diyor One запущен: http://localhost:${PORT}`));
