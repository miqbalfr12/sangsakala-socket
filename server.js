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

// Menyimpan state lock secara detail: { "row_5": { panitiaName: "Budi", socketId: "ABC" } }
const activeLocks = {}; 

// Helper untuk mengirim format simple ke client: { "row_5": "Budi" }
const getSimpleLocks = () => {
  const simple = {};
  for (const [qId, lock] of Object.entries(activeLocks)) {
    simple[qId] = lock.panitiaName;
  }
  return simple;
};

io.on('connection', (socket) => {
  const clientIp = socket.handshake.headers['x-forwarded-for'] || socket.handshake.address;
  console.log(`[+] CONNECTED   | Client: ${socket.id} | IP: ${clientIp}`);

  socket.emit('sync_locks', getSimpleLocks());

  socket.on('lock_item', (data) => {
    const { queueId, panitiaName } = data;
    // Simpan siapa yang nge-lock DAN apa ID koneksinya (socket.id)
    activeLocks[queueId] = { panitiaName, socketId: socket.id };
    console.log(`[🔒] LOCKED      | Antrean [ID: ${queueId}] sedang dikerjakan oleh "${panitiaName}"`);
    io.emit('item_locked', { queueId, panitiaName });
  });

  socket.on('unlock_item', (data) => {
    const { queueId, panitiaName } = data;
    if (activeLocks[queueId]) {
      delete activeLocks[queueId];
      console.log(`[🔓] UNLOCKED    | Antrean [ID: ${queueId}] dilepas/dibatalkan oleh "${panitiaName || 'Sistem'}"`);
      io.emit('item_unlocked', { queueId });
    }
  });

  socket.on('new_queue_item', (item) => {
    console.log(`[📥] NEW DATA    | Runner mengirim data/foto baru ke antrean! Mem-broadcast ke semua panitia...`);
    io.emit('queue_added', item);
  });

  socket.on('queue_completed', (data) => {
    const { queueId, panitiaName } = data;
    if (activeLocks[queueId]) delete activeLocks[queueId];
    console.log(`[✅] COMPLETED   | Antrean [ID: ${queueId}] beres diinput oleh "${panitiaName || 'Sistem'}"`);
    io.emit('item_completed', { queueId });
  });

  socket.on('disconnect', (reason) => {
    console.log(`[-] DISCONNECTED| Client: ${socket.id} terputus. Alasan: ${reason}`);
    
    // AUTO-UNLOCK: Cari semua kunci yang dipegang oleh client ini, lalu lepas secara paksa!
    for (const [queueId, lock] of Object.entries(activeLocks)) {
      if (lock.socketId === socket.id) {
        delete activeLocks[queueId];
        console.log(`[🧹] AUTO-UNLOCK | Kunci antrean [ID: ${queueId}] dilepas otomatis karena client (Browser) ditutup!`);
        io.emit('item_unlocked', { queueId });
      }
    }
  });
});

const PORT = 3002;
server.listen(PORT, () => {
  console.log(`=======================================================`);
  console.log(`🚀 SANGSAKALA SOCKET SERVER READY ON PORT ${PORT} `);
  console.log(`📡 Memantau semua aktivitas real-time...`);
  console.log(`=======================================================`);
});
