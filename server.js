// Derbi Ligi sunucusu: TikTok canlı yayın hediyelerini okur, oyun sayfasına WebSocket ile iletir.
// Oyun sayfasını (index.html) da kendisi sunar, tek servis yeterlidir.
import http from 'node:http';
import fs from 'node:fs';
import { WebSocketServer } from 'ws';

const USER = (process.env.TIKTOK_USER || 'ssimurgg').replace(/^@/, '').trim();
const PORT = Number(process.env.PORT) || 3000;
const HTML = fs.readFileSync(new URL('./index.html', import.meta.url));

const lib = await import('tiktok-live-connector');
const Conn =
  lib.TikTokLiveConnection ||
  lib.default?.TikTokLiveConnection ||
  lib.WebcastPushConnection ||
  lib.default?.WebcastPushConnection;
if (!Conn) {
  console.error('tiktok-live-connector beklenen sınıfı vermedi');
  process.exit(1);
}

process.on('uncaughtException', e => console.error('beklenmeyen hata:', e));
process.on('unhandledRejection', e => console.error('beklenmeyen red:', e));

/* web sunucusu */
const server = http.createServer((req, res) => {
  if (req.url === '/healthz') {
    res.writeHead(200);
    res.end('ok');
    return;
  }
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
  res.end(HTML);
});
const wss = new WebSocketServer({ server });

let status = { type: 'status', state: 'connecting', user: USER, msg: '' };
const send = (ws, o) => {
  if (ws.readyState === 1) ws.send(JSON.stringify(o));
};
const broadcast = o => {
  for (const c of wss.clients) send(c, o);
};

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.on('pong', () => {
    ws.isAlive = true;
  });
  ws.on('error', () => {});
  send(ws, status);
});
setInterval(() => {
  for (const c of wss.clients) {
    if (c.isAlive === false) {
      c.terminate();
      continue;
    }
    c.isAlive = false;
    try {
      c.ping();
    } catch {}
  }
}, 25000);

/* hediye verisini sadeleştir (eski ve yeni kütüphane alanlarını birlikte dener) */
function norm(d) {
  const gd = d.giftDetails || {};
  const u = d.user || {};
  return {
    id: d.giftId ?? gd.id,
    name: d.giftName || gd.giftName || '',
    type: d.giftType ?? gd.giftType ?? d.gift?.type,
    group: String(d.groupId ?? ''),
    count: Number(d.repeatCount) || 1,
    end: !!d.repeatEnd,
    diamonds: d.diamondCount ?? gd.diamondCount ?? 0,
    uid: String(d.userId ?? u.userId ?? d.uniqueId ?? u.uniqueId ?? ''),
    user: d.nickname || u.nickname || d.uniqueId || u.uniqueId || 'İzleyici',
    avatar:
      d.profilePictureUrl ||
      u.profilePicture?.url?.[0] ||
      u.profilePicture?.urls?.[0] ||
      u.profilePictureUrl ||
      '',
    pic: d.giftPictureUrl || gd.giftImage?.urlList?.[0] || gd.giftImage?.url?.[0] || '',
  };
}

const streaks = new Map();
function onGift(raw) {
  const g = norm(raw);
  let n = g.count;
  const group = g.group && g.group !== '0' ? g.group : '';
  // seri hediye (ya da türü okunamayan): aynı seri birden çok mesaj yollar, sadece farkı say
  if (g.type === 1 || g.type === undefined || group) {
    const now = Date.now();
    const key = g.uid + ':' + g.id + ':' + group;
    const old = streaks.get(key);
    const last = old && now - old.at < 30000 ? old.count : 0;
    n = g.count >= last ? g.count - last : g.count;
    // seri numarası yoksa bitince sil; varsa tekrar gelen bitiş mesajı sayılmasın diye sakla
    if (g.end && !group) streaks.delete(key);
    else streaks.set(key, { count: Math.max(g.count, group ? last : 0), at: now });
    if (streaks.size > 2000) streaks.delete(streaks.keys().next().value);
  }
  console.log(`gelen: ${g.name || g.id} tür=${g.type} sayı=${g.count} bitti=${g.end} seri=${group || '-'} eklenen=${n}`);
  if (n <= 0) return;
  broadcast({
    type: 'gift',
    name: g.name,
    id: g.id,
    count: n,
    user: g.user,
    avatar: g.avatar,
    diamonds: g.diamonds,
    pic: g.pic,
  });
  console.log(`hediye: ${g.name || g.id} x${n} (${g.user})`);
}

/* yorum ve beğeniler: takımı oyun sayfası seçer */
function who(d) {
  const u = d.user || {};
  return {
    uid: String(d.userId ?? u.userId ?? d.uniqueId ?? u.uniqueId ?? ''),
    user: d.nickname || u.nickname || d.uniqueId || u.uniqueId || 'İzleyici',
    avatar:
      d.profilePictureUrl ||
      u.profilePicture?.url?.[0] ||
      u.profilePicture?.urls?.[0] ||
      u.profilePictureUrl ||
      '',
  };
}
function onChat(d) {
  const text = String(d.comment || d.content || '').slice(0, 150);
  if (text) broadcast({ type: 'chat', text, ...who(d) });
}
function onLike(d) {
  const count = Number(d.likeCount ?? d.count) || 0;
  if (count > 0) broadcast({ type: 'like', count, ...who(d) });
}

/* TikTok bağlantısı, kopunca yeniden dener */
let conn = null;
let timer = null;
let fails = 0;

function setStatus(state, msg = '') {
  status = { type: 'status', state, user: USER, msg };
  broadcast(status);
}
function later() {
  clearTimeout(timer);
  const wait = Math.min(15000 * 2 ** Math.min(fails, 2), 60000);
  fails++;
  timer = setTimeout(start, wait);
}
function start() {
  clearTimeout(timer);
  if (conn) {
    try {
      conn.removeAllListeners?.();
      conn.disconnect();
    } catch {}
    conn = null;
  }
  const opts = process.env.SIGN_API_KEY ? { signApiKey: process.env.SIGN_API_KEY } : {};
  conn = new Conn(USER, opts);
  setStatus('connecting');
  conn.on('gift', onGift);
  conn.on('chat', onChat);
  conn.on('like', onLike);
  conn.on('streamEnd', () => {
    setStatus('offline', 'yayın bitti');
    later();
  });
  conn.on('disconnected', () => {
    setStatus('offline', 'bağlantı koptu');
    later();
  });
  conn.on('error', e => console.error('hata:', e?.info || e?.message || e));
  conn
    .connect()
    .then(() => {
      fails = 0;
      setStatus('live');
      console.log('bağlandı: @' + USER);
    })
    .catch(err => {
      const m = String(err?.message || err).slice(0, 140);
      console.error('bağlanamadı:', m);
      setStatus('offline', m);
      later();
    });
}

server.listen(PORT, () => {
  console.log('sunucu hazır, port ' + PORT + ', kullanıcı @' + USER);
  start();
});
