const express = require('express');
const http = require('http');
const path = require('path');
const { WebSocketServer } = require('ws');
const { WebcastPushConnection } = require('tiktok-live-connector');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });

app.use(express.static(path.join(__dirname, 'public')));
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')));

const rooms = new Map();

function getRoom(u) {
  if (!rooms.has(u)) rooms.set(u, { tiktok: null, clients: new Set(), connecting: false });
  return rooms.get(u);
}

async function ensureTikTok(u) {
  const room = getRoom(u);
  if (room.tiktok || room.connecting) return room;
  room.connecting = true;

  try {
    const conn = new WebcastPushConnection(u, {
      processInitialData: false,
      enableExtendedGiftInfo: true
    });
    await conn.connect();
    room.tiktok = conn;
    console.log('✅ Connected @' + u);

    const bcast = (m) => {
      const d = JSON.stringify(m);
      for (const c of room.clients) if (c.readyState === 1) c.send(d);
    };

    conn.on('like', d => bcast({ type: 'like', user: d.uniqueId, count: d.likeCount }));
    conn.on('gift', d => {
      if (d.giftType === 1 && d.repeatEnd === false) return;
      bcast({
        type: 'gift',
        user: d.uniqueId,
        giftName: d.giftName,
        diamondCount: d.diamondCount,
        repeatCount: d.repeatCount || 1
      });
    });
    conn.on('follow', d => bcast({ type: 'follow', user: d.uniqueId }));
    conn.on('share',  d => bcast({ type: 'share',  user: d.uniqueId }));
    conn.on('chat',   d => bcast({ type: 'comment', user: d.uniqueId, comment: d.comment }));
    conn.on('disconnected', () => { room.tiktok = null; });
  } catch (e) {
    console.error('❌ @' + u + ':', e.message);
    room.connecting = false;
    throw e;
  }

  room.connecting = false;
  return room;
}

wss.on('connection', ws => {
  let username = null;

  ws.on('message', async raw => {
    try {
      const m = JSON.parse(raw);
      if (m.type === 'subscribe' && m.uniqueId) {
        username = m.uniqueId.replace('@', '').trim().toLowerCase();
        const room = getRoom(username);
        room.clients.add(ws);

        ws.send(JSON.stringify({ type: 'status', text: 'Подключение к @' + username + '...' }));

        try {
          await ensureTikTok(username);
          ws.send(JSON.stringify({ type: 'connected', username }));
        } catch (e) {
          ws.send(JSON.stringify({ type: 'error', message: e.message }));
        }
      }
    } catch (e) {
      ws.send(JSON.stringify({ type: 'error', message: e.message }));
    }
  });

  ws.on('close', () => {
    if (username && rooms.has(username)) rooms.get(username).clients.delete(ws);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('🚀 Server on ' + PORT));
