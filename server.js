'use strict';
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 15;
const MAX_WAIT_MS = 30_000;
const app = express();
app.get('/', (_req, res) => res.json({
  name: 'Abtal Al-Saha Matchmaking Server',
  status: 'online', maxPlayers: MAX_PLAYERS, maxWaitSeconds: MAX_WAIT_MS / 1000
}));
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: process.env.ALLOWED_ORIGIN || '*', methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling']
});

let queue = [];
let queueTimer = null;
let matchSeq = 0;
const matches = new Map();
const botNames = ['برق','فهد','نجم','ظل','وميض','شرارة','رعد','صاعقة','بركان','شاهين','ليث','إعصار','صقر','زلزال'];

function cleanName(value) {
  const name = String(value || 'لاعب').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 18);
  return name || 'لاعب';
}
function clearQueueTimerIfEmpty() {
  if (queue.length === 0 && queueTimer) {
    clearTimeout(queueTimer);
    queueTimer = null;
  }
}
function startMatch(reason) {
  if (!queue.length) { clearQueueTimerIfEmpty(); return; }
  if (queueTimer) clearTimeout(queueTimer);
  queueTimer = null;

  const selected = queue.splice(0, MAX_PLAYERS);
  const matchId = `arena-${Date.now()}-${++matchSeq}`;
  const players = selected.map((entry, index) => ({
    id: entry.socket.id,
    name: entry.name,
    bot: false,
    slot: index + 1
  }));
  let botIndex = 0;
  while (players.length < MAX_PLAYERS) {
    players.push({
      id: `bot-${matchId}-${botIndex}`,
      name: botNames[botIndex % botNames.length],
      bot: true,
      slot: players.length + 1
    });
    botIndex++;
  }

  const match = { id: matchId, players, realSocketIds: selected.map(x => x.socket.id), createdAt: Date.now() };
  matches.set(matchId, match);
  for (const entry of selected) {
    entry.socket.join(matchId);
    entry.socket.data.matchId = matchId;
    entry.socket.emit('match:found', {
      matchId,
      players,
      realPlayers: selected.length,
      botPlayers: MAX_PLAYERS - selected.length,
      maxPlayers: MAX_PLAYERS,
      reason
    });
  }
  io.to(matchId).emit('match:ready', { matchId, totalPlayers: MAX_PLAYERS });

  // If more than 15 people were waiting, immediately form the next group.
  if (queue.length >= MAX_PLAYERS) startMatch('full');
  else if (queue.length) ensureQueueTimer();
}
function ensureQueueTimer() {
  if (queueTimer || !queue.length) return;
  queueTimer = setTimeout(() => startMatch('timeout'), MAX_WAIT_MS);
}

io.on('connection', socket => {
  socket.emit('server:hello', { maxPlayers: MAX_PLAYERS, maxWaitSeconds: MAX_WAIT_MS / 1000 });

  socket.on('queue:join', payload => {
    if (socket.data.matchId) return socket.emit('queue:error', { message: 'أنت داخل مباراة بالفعل.' });
    if (queue.some(x => x.socket.id === socket.id)) return;
    const entry = { socket, name: cleanName(payload && payload.name), joinedAt: Date.now() };
    queue.push(entry);
    socket.data.queued = true;
    socket.emit('queue:status', { position: queue.length, waiting: true, maxPlayers: MAX_PLAYERS, maxWaitSeconds: MAX_WAIT_MS / 1000 });

    // A full group starts immediately; otherwise the 30-second cap begins.
    if (queue.length >= MAX_PLAYERS) startMatch('full');
    else ensureQueueTimer();
  });

  socket.on('queue:leave', () => {
    queue = queue.filter(x => x.socket.id !== socket.id);
    socket.data.queued = false;
    clearQueueTimerIfEmpty();
    socket.emit('queue:left');
  });

  socket.on('disconnect', () => {
    queue = queue.filter(x => x.socket.id !== socket.id);
    clearQueueTimerIfEmpty();
    const matchId = socket.data.matchId;
    if (matchId && matches.has(matchId)) {
      const match = matches.get(matchId);
      match.realSocketIds = match.realSocketIds.filter(id => id !== socket.id);
      io.to(matchId).emit('match:player-left', { playerId: socket.id });
    }
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Abtal matchmaking server listening on ${PORT}`);
});
