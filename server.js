const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

const activeLocks = {}; 

io.on('connection', (socket) => {
  const clientIp = socket.handshake.headers['x-forwarded-for'] || socket.handshake.address;
  console.log(`[+] CONNECTED   | Client: ${socket.id} | IP: ${clientIp}`);

  socket.emit('sync_locks', activeLocks);

  socket.on('lock_item', (data) => {
    const { queueId, panitiaName } = data;
    activeLocks[queueId] = panitiaName;
    console.log(`[🔒] LOCKED      | Antrean [ID: ${queueId}] sedang dikerjakan oleh "${panitiaName}"`);
    io.emit('item_locked', { queueId, panitiaName });
  });

  socket.on('unlock_item', (data) => {
    const { queueId, panitiaName } = data;
    delete activeLocks[queueId];
    console.log(`[🔓] UNLOCKED    | Antrean [ID: ${queueId}] dilepas/dibatalkan oleh "${panitiaName || 'Sistem'}"`);
    io.emit('item_unlocked', { queueId });
  });

  socket.on('new_queue_item', (item) => {
    console.log(`[📥] NEW DATA    | Runner mengirim data/foto baru ke antrean! Mem-broadcast ke semua panitia...`);
    io.emit('queue_added', item);
  });

  socket.on('queue_completed', (data) => {
    const { queueId, panitiaName } = data;
    delete activeLocks[queueId];
    console.log(`[✅] COMPLETED   | Antrean [ID: ${queueId}] beres diinput oleh "${panitiaName || 'Sistem'}"`);
    io.emit('item_completed', { queueId });
  });

  socket.on('disconnect', (reason) => {
    console.log(`[-] DISCONNECTED| Client: ${socket.id} terputus. Alasan: ${reason}`);
  });
});

const PORT = 3002;
server.listen(PORT, () => {
  console.log(`=======================================================`);
  console.log(`🚀 SANGSAKALA SOCKET SERVER READY ON PORT ${PORT} `);
  console.log(`📡 Memantau semua aktivitas real-time...`);
  console.log(`=======================================================`);
});
