/**
 * Голубь Мессенджер — Сервер v2.0
 * Node.js + SQLite + WebSockets
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');
const bcrypt = require('bcryptjs');
const { v4: uuid } = require('uuid');
const Database = require('better-sqlite3');

const DB_PATH = process.env.DB_PATH || path.join(__dirname, 'golub.db');
const db = new Database(DB_PATH);
db.pragma('journal_mode = WAL');
db.pragma('foreign_keys = ON');

db.exec(`
  CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    username TEXT UNIQUE NOT NULL COLLATE NOCASE,
    password TEXT NOT NULL,
    avatar_color TEXT DEFAULT '#6C3AE8',
    created_at INTEGER DEFAULT (strftime('%s','now') * 1000),
    last_seen INTEGER DEFAULT (strftime('%s','now') * 1000)
  );
  CREATE TABLE IF NOT EXISTS sessions (
    token TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    created_at INTEGER DEFAULT (strftime('%s','now') * 1000),
    FOREIGN KEY(user_id) REFERENCES users(id)
  );
  CREATE TABLE IF NOT EXISTS chats (
    id TEXT PRIMARY KEY,
    type TEXT NOT NULL,
    name TEXT,
    created_by TEXT,
    created_at INTEGER DEFAULT (strftime('%s','now') * 1000)
  );
  CREATE TABLE IF NOT EXISTS chat_members (
    chat_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    PRIMARY KEY(chat_id, user_id)
  );
  CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    chat_id TEXT NOT NULL,
    from_id TEXT NOT NULL,
    type TEXT NOT NULL DEFAULT 'text',
    text TEXT,
    media_data TEXT,
    media_name TEXT,
    media_size INTEGER,
    media_duration INTEGER,
    reply_to TEXT,
    edited INTEGER DEFAULT 0,
    deleted INTEGER DEFAULT 0,
    created_at INTEGER DEFAULT (strftime('%s','now') * 1000)
  );
  CREATE INDEX IF NOT EXISTS idx_msg_chat ON messages(chat_id, created_at);
  CREATE INDEX IF NOT EXISTS idx_cm_user ON chat_members(user_id);
`);

const q = {
  createUser: db.prepare('INSERT INTO users(id,name,username,password,avatar_color) VALUES(?,?,?,?,?)'),
  userByUsername: db.prepare('SELECT * FROM users WHERE username=?'),
  userById: db.prepare('SELECT id,name,username,avatar_color,last_seen FROM users WHERE id=?'),
  searchUsers: db.prepare("SELECT id,name,username,avatar_color FROM users WHERE (username LIKE ? OR name LIKE ?) LIMIT 20"),
  touchUser: db.prepare('UPDATE users SET last_seen=? WHERE id=?'),
  addSession: db.prepare('INSERT INTO sessions(token,user_id) VALUES(?,?)'),
  getSession: db.prepare('SELECT s.token, u.id,u.name,u.username,u.avatar_color FROM sessions s JOIN users u ON s.user_id=u.id WHERE s.token=?'),
  delSession: db.prepare('DELETE FROM sessions WHERE token=?'),
  createChat: db.prepare('INSERT INTO chats(id,type,name,created_by) VALUES(?,?,?,?)'),
  chatById: db.prepare('SELECT * FROM chats WHERE id=?'),
  directChat: db.prepare(`SELECT c.* FROM chats c JOIN chat_members a ON c.id=a.chat_id AND a.user_id=? JOIN chat_members b ON c.id=b.chat_id AND b.user_id=? WHERE c.type='direct' LIMIT 1`),
  userChats: db.prepare(`SELECT c.*,(SELECT text FROM messages WHERE chat_id=c.id AND deleted=0 ORDER BY created_at DESC LIMIT 1) as last_text,(SELECT type FROM messages WHERE chat_id=c.id AND deleted=0 ORDER BY created_at DESC LIMIT 1) as last_type,(SELECT created_at FROM messages WHERE chat_id=c.id AND deleted=0 ORDER BY created_at DESC LIMIT 1) as last_at FROM chats c JOIN chat_members cm ON c.id=cm.chat_id WHERE cm.user_id=? ORDER BY COALESCE(last_at,c.created_at) DESC`),
  chatMembers: db.prepare('SELECT u.id,u.name,u.username,u.avatar_color FROM users u JOIN chat_members cm ON u.id=cm.user_id WHERE cm.chat_id=?'),
  addMember: db.prepare('INSERT OR IGNORE INTO chat_members(chat_id,user_id) VALUES(?,?)'),
  isMember: db.prepare('SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?'),
  chatMemberIds: db.prepare('SELECT user_id FROM chat_members WHERE chat_id=?'),
  insertMsg: db.prepare('INSERT INTO messages(id,chat_id,from_id,type,text,media_data,media_name,media_size,media_duration,reply_to) VALUES(?,?,?,?,?,?,?,?,?,?)'),
  chatMsgs: db.prepare('SELECT * FROM messages WHERE chat_id=? AND deleted=0 ORDER BY created_at ASC LIMIT 200'),
  getMsg: db.prepare('SELECT * FROM messages WHERE id=?'),
  editMsg: db.prepare('UPDATE messages SET text=?,edited=1 WHERE id=? AND from_id=?'),
  delMsg: db.prepare('UPDATE messages SET deleted=1 WHERE id=? AND from_id=?'),
};

const COLORS = ['#6C3AE8','#E83A6C','#3A8EE8','#E8923A','#3AE87A','#9B5DEA','#E83AE0','#3AE8E8'];
const randColor = () => COLORS[Math.floor(Math.random()*COLORS.length)];

// ── WebSocket connections: userId -> Set<ws> ──────────────
const conns = new Map();
function broadcast(payload, userIds) {
  const data = JSON.stringify(payload);
  for (const uid of userIds) {
    const socks = conns.get(uid);
    if (!socks) continue;
    for (const ws of socks) {
      try { if (ws.readyState === 1) ws.send(data); } catch(e) {}
    }
  }
}
function chatMemberIds(chatId) {
  return q.chatMemberIds.all(chatId).map(r => r.user_id);
}

// ── Auth helper ───────────────────────────────────────────
function getAuth(req) {
  const h = req.headers.authorization || '';
  const token = h.replace('Bearer ','').trim();
  if (!token) return null;
  const s = q.getSession.get(token);
  if (!s) return null;
  q.touchUser.run(Date.now(), s.id);
  return { ...s, token };
}

function apiErr(res, code, msg) {
  res.writeHead(code);
  res.end(JSON.stringify({ error: msg }));
}
function apiOk(res, data) {
  res.writeHead(200);
  res.end(JSON.stringify(data));
}

// ── HTTP ──────────────────────────────────────────────────
const PORT = process.env.PORT || 3000;
const server = http.createServer((req, res) => {
  const rawUrl = req.url || '/';
  const urlObj = new URL(rawUrl, 'http://x');
  const pathname = urlObj.pathname;

  if (pathname.startsWith('/api/')) {
    res.setHeader('Content-Type','application/json');
    res.setHeader('Access-Control-Allow-Origin','*');
    res.setHeader('Access-Control-Allow-Headers','Content-Type,Authorization');
    res.setHeader('Access-Control-Allow-Methods','GET,POST,PUT,DELETE,OPTIONS');
    if (req.method==='OPTIONS'){res.writeHead(200);res.end();return;}

    let body='';
    req.on('data',d=>{body+=d; if(body.length>20*1024*1024){res.writeHead(413);res.end('Too large');}});
    req.on('end',()=>{
      let data={};
      try{if(body)data=JSON.parse(body);}catch(e){}
      handleAPI(req, res, pathname, urlObj, data);
    });
    return;
  }

  // Static
  const safePath = pathname.replace(/\.\./g,'');
  let fp = path.join(__dirname,'public', safePath === '/' ? 'index.html' : safePath);
  const ext = path.extname(fp);
  const mime = {'.html':'text/html','.js':'application/javascript','.css':'text/css','.png':'image/png','.ico':'image/x-icon','.webmanifest':'application/manifest+json'}[ext] || 'text/plain';
  fs.readFile(fp, (err, d) => {
    if (err) {
      fs.readFile(path.join(__dirname,'public','index.html'), (e2,d2) => {
        if(e2){res.writeHead(404);res.end('Not Found');return;}
        res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Permissions-Policy':'microphone=*, camera=*','Cache-Control':'no-cache'});
        res.end(d2);
      });
      return;
    }
    res.writeHead(200,{'Content-Type': mime+(mime.includes('text')||mime.includes('json')?'; charset=utf-8':''),'Cache-Control': ext==='.html'?'no-cache':'max-age=3600'});
    res.end(d);
  });
});

function handleAPI(req, res, pathname, urlObj, data) {
  // POST /api/register
  if (pathname==='/api/register' && req.method==='POST') {
    const {name,username,password} = data;
    if (!name?.trim()||!username?.trim()||!password) return apiErr(res,400,'Заполните все поля');
    if (password.length<4) return apiErr(res,400,'Пароль минимум 4 символа');
    if (!/^[a-zA-Z0-9_]{2,30}$/.test(username)) return apiErr(res,400,'Логин: только буквы, цифры и _ (2-30 символов)');
    if (q.userByUsername.get(username)) return apiErr(res,409,'Логин уже занят');
    const hash = bcrypt.hashSync(password, 10);
    const id = uuid();
    const color = randColor();
    q.createUser.run(id, name.trim(), username.trim(), hash, color);
    const token = uuid();
    q.addSession.run(token, id);
    return apiOk(res,{token, user:{id, name:name.trim(), username:username.trim(), avatar_color:color}});
  }

  // POST /api/login
  if (pathname==='/api/login' && req.method==='POST') {
    const {username,password} = data;
    if (!username||!password) return apiErr(res,400,'Заполните все поля');
    const user = q.userByUsername.get(username);
    if (!user || !bcrypt.compareSync(password, user.password)) return apiErr(res,401,'Неверный логин или пароль');
    const token = uuid();
    q.addSession.run(token, user.id);
    return apiOk(res,{token, user:{id:user.id, name:user.name, username:user.username, avatar_color:user.avatar_color}});
  }

  // POST /api/logout
  if (pathname==='/api/logout' && req.method==='POST') {
    const me = getAuth(req);
    if (me) q.delSession.run(me.token);
    return apiOk(res,{ok:true});
  }

  // GET /api/me
  if (pathname==='/api/me' && req.method==='GET') {
    const me = getAuth(req);
    if (!me) return apiErr(res,401,'Не авторизован');
    return apiOk(res,{user:{id:me.id, name:me.name, username:me.username, avatar_color:me.avatar_color}});
  }

  // GET /api/users/search?q=...
  if (pathname==='/api/users/search' && req.method==='GET') {
    const me = getAuth(req);
    if (!me) return apiErr(res,401,'Не авторизован');
    const sq = urlObj.searchParams.get('q')||'';
    const pat = '%'+sq+'%';
    const users = q.searchUsers.all(pat,pat).filter(u=>u.id!==me.id);
    return apiOk(res,{users});
  }

  // GET /api/chats
  if (pathname==='/api/chats' && req.method==='GET') {
    const me = getAuth(req);
    if (!me) return apiErr(res,401,'Не авторизован');
    const chats = q.userChats.all(me.id).map(c=>({...c, members:q.chatMembers.all(c.id)}));
    return apiOk(res,{chats});
  }

  // POST /api/chats
  if (pathname==='/api/chats' && req.method==='POST') {
    const me = getAuth(req);
    if (!me) return apiErr(res,401,'Не авторизован');
    const {type, members=[], name} = data;

    if (type==='direct') {
      if (!members[0]) return apiErr(res,400,'Нужен участник');
      const otherId = members[0];
      const existing = q.directChat.get(me.id, otherId);
      if (existing) {
        const msgs = q.chatMsgs.all(existing.id);
        return apiOk(res,{chat:{...existing, members:q.chatMembers.all(existing.id)}, messages:msgs});
      }
      const id = uuid();
      q.createChat.run(id,'direct',null,me.id);
      q.addMember.run(id,me.id);
      q.addMember.run(id,otherId);
      const chat = {...q.chatById.get(id), members:q.chatMembers.all(id)};
      broadcast({type:'new_chat',chat},[otherId]);
      return apiOk(res,{chat, messages:[]});
    }

    if (type==='group') {
      if (!name?.trim()) return apiErr(res,400,'Нужно название');
      const id = uuid();
      q.createChat.run(id,'group',name.trim(),me.id);
      q.addMember.run(id,me.id);
      members.forEach(uid=>q.addMember.run(id,uid));
      const chat = {...q.chatById.get(id), members:q.chatMembers.all(id)};
      broadcast({type:'new_chat',chat},members);
      return apiOk(res,{chat, messages:[]});
    }
    return apiErr(res,400,'Неверный тип');
  }

  // GET/POST /api/chats/:id/messages
  const cmMatch = pathname.match(/^\/api\/chats\/([^/]+)\/messages$/);
  if (cmMatch) {
    const chatId = cmMatch[1];
    const me = getAuth(req);
    if (!me) return apiErr(res,401,'Не авторизован');
    if (!q.isMember.get(chatId,me.id)) return apiErr(res,403,'Нет доступа');

    if (req.method==='GET') {
      return apiOk(res,{messages: q.chatMsgs.all(chatId)});
    }

    if (req.method==='POST') {
      const {type='text',text,media_data,media_name,media_size,media_duration,reply_to} = data;
      if (type==='text' && !text?.trim()) return apiErr(res,400,'Пустое сообщение');
      const id = uuid();
      const now = Date.now();
      q.insertMsg.run(id,chatId,me.id,type,text||null,media_data||null,media_name||null,media_size||null,media_duration||null,reply_to||null);
      const msg = {id,chat_id:chatId,from_id:me.id,type,text:text||null,media_data:media_data||null,media_name:media_name||null,media_size:media_size||null,media_duration:media_duration||null,reply_to:reply_to||null,edited:0,deleted:0,created_at:now};
      broadcast({type:'new_message',message:msg}, chatMemberIds(chatId));
      return apiOk(res,{message:msg});
    }
  }

  // PUT/DELETE /api/messages/:id
  const msgMatch = pathname.match(/^\/api\/messages\/([^/]+)$/);
  if (msgMatch) {
    const msgId = msgMatch[1];
    const me = getAuth(req);
    if (!me) return apiErr(res,401,'Не авторизован');
    const msg = q.getMsg.get(msgId);
    if (!msg) return apiErr(res,404,'Сообщение не найдено');

    if (req.method==='PUT') {
      const {text} = data;
      if (!text?.trim()) return apiErr(res,400,'Пустой текст');
      q.editMsg.run(text.trim(),msgId,me.id);
      const updated = q.getMsg.get(msgId);
      broadcast({type:'edit_message',message:updated}, chatMemberIds(msg.chat_id));
      return apiOk(res,{ok:true});
    }

    if (req.method==='DELETE') {
      q.delMsg.run(msgId,me.id);
      broadcast({type:'delete_message',message_id:msgId,chat_id:msg.chat_id}, chatMemberIds(msg.chat_id));
      return apiOk(res,{ok:true});
    }
  }

  apiErr(res,404,'Not found');
}

// ── WebSocket ─────────────────────────────────────────────
const wss = new WebSocketServer({server});
wss.on('connection', ws => {
  let userId = null;

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw); } catch(e) { return; }

    if (msg.type==='auth') {
      const s = q.getSession.get(msg.token);
      if (!s) { ws.send(JSON.stringify({type:'auth_fail'})); return; }
      userId = s.id;
      if (!conns.has(userId)) conns.set(userId, new Set());
      conns.get(userId).add(ws);
      q.touchUser.run(Date.now(), userId);
      ws.send(JSON.stringify({type:'auth_ok', user_id:userId}));
      // Notify contacts online
      const chats = q.userChats.all(userId);
      const contacts = new Set();
      chats.forEach(c => q.chatMemberIds.all(c.id).forEach(r => { if(r.user_id!==userId) contacts.add(r.user_id); }));
      broadcast({type:'user_online',user_id:userId},[...contacts]);
      return;
    }

    if (msg.type==='typing' && userId && msg.chat_id) {
      if (!q.isMember.get(msg.chat_id, userId)) return;
      const members = chatMemberIds(msg.chat_id).filter(id=>id!==userId);
      broadcast({type:'typing',chat_id:msg.chat_id,user_id:userId}, members);
      return;
    }
  });

  ws.on('close', () => {
    if (!userId) return;
    const socks = conns.get(userId);
    if (socks) {
      socks.delete(ws);
      if (socks.size===0) {
        conns.delete(userId);
        const chats = q.userChats.all(userId);
        const contacts = new Set();
        chats.forEach(c => q.chatMemberIds.all(c.id).forEach(r => { if(r.user_id!==userId) contacts.add(r.user_id); }));
        broadcast({type:'user_offline',user_id:userId},[...contacts]);
      }
    }
  });

  ws.on('error', ()=>{});
});

server.listen(PORT, () => {
  console.log(`🕊️  Голубь запущен на порту ${PORT}`);
  console.log(`   DB: ${DB_PATH}`);
});

process.on('SIGTERM', ()=>{ db.close(); process.exit(0); });
process.on('SIGINT', ()=>{ db.close(); process.exit(0); });
