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

// Global State Turnamen (diatur oleh Komandan Lapangan)
let globalState = {
  rambahan: "Rambahan 1"
};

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
  
  // Kirim Global State segera setelah ada perangkat (Runner/dll) yang terkoneksi
  socket.emit('sync_global_state', globalState);

  // Event dari Controller untuk mengubah status lapangan
  socket.on('set_global_state', (data) => {
    if (data.rambahan) {
      globalState.rambahan = data.rambahan;
      console.log(`[🌍] GLOBAL STATE| 🚀 Komandan mengubah status lapangan menjadi: ${globalState.rambahan}`);
      io.emit('global_state_changed', globalState);
    }
  });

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
    io.emit('item_completed', data);

    // CLEAR CACHE PROXY & BROADCAST UPDATE KE LIVE SCORE
    console.log(`[🧹] CACHE CLEAR | Cache dibersihkan karena ada skor baru masuk dari Data Entry!`);
    memoryCache = {};
    
    // Beri jeda 3 detik (agar Google Sheet sempat update rumus) lalu minta Klien refresh
    setTimeout(() => {
      io.emit('livescore_updated');
      console.log(`[📢] BROADCAST   | Memerintahkan semua Live Score untuk auto-refresh!`);
    }, 3000);
  });

  // AUTO-UNLOCK
  socket.on('disconnect', (reason) => {
    console.log(`[-] DISCONNECTED| Client: ${socket.id} terputus. Alasan: ${reason}`);
    for (const [queueId, lock] of Object.entries(activeLocks)) {
      if (lock.socketId === socket.id) {
        delete activeLocks[queueId];
        console.log(`[🔓] AUTO-UNLOCK | Kunci antrean [ID: ${queueId}] dilepas otomatis karena client (Browser) ditutup!`);
        io.emit('item_unlocked', { queueId });
      }
    }
  });
});

// ==========================================
// PROXY CACHING (Tameng Google Sheets)
// ==========================================
let memoryCache = {}; // Format: { "url": { data: {}, timestamp: 12345 } }
const CACHE_TTL = 600000; // 10 menit (otomatis di-reset kalau ada input skor)

app.get('/proxy', async (req, res) => {
  const targetUrl = req.query.url;
  
  if (!targetUrl) {
    return res.status(400).json({ error: "Missing url parameter" });
  }

  const now = Date.now();
  
  // 1. Cek apakah ada di cache dan masih valid (belum expired)
  if (memoryCache[targetUrl] && (now - memoryCache[targetUrl].timestamp < CACHE_TTL)) {
    console.log(`[⚡] CACHE HIT   | Menyajikan data dari RAM untuk: ${targetUrl.substring(0, 50)}...`);
    return res.json(memoryCache[targetUrl].data);
  }

  // 2. Fetch ke Google Sheets
  try {
    console.log(`[🌐] FETCH GOOGLE| Mengambil data segar dari Google Sheets...`);
    const response = await fetch(targetUrl);
    
    if (!response.ok) {
      throw new Error(`Google API Error: ${response.status} ${response.statusText}`);
    }
    
    const data = await response.json();
    
    // 3. Simpan ke Cache
    memoryCache[targetUrl] = {
      data: data,
      timestamp: now
    };
    
    res.json(data);
  } catch (error) {
    console.error(`[❌] PROXY ERROR | Gagal mem-fetch data:`, error.message);
    // Kalau error tapi kita punya data usang di cache, berikan data usang daripada error
    if (memoryCache[targetUrl]) {
      console.log(`[⚠️] FALLBACK    | Menggunakan data cache lama karena error fetch.`);
      return res.json(memoryCache[targetUrl].data);
    }
    res.status(500).json({ error: error.message });
  }
});

// Endpoint untuk clear cache paksa (Dipanggil setelah Data-Entry submit)
app.post('/clear-cache', (req, res) => {
  console.log(`[🧹] CACHE CLEAR | Cache dibersihkan karena ada skor baru masuk!`);
  memoryCache = {};
  
  // Beri jeda 3 detik agar Google Sheet merender rumus, lalu teriak ke klien
  setTimeout(() => {
    io.emit('livescore_updated');
    console.log(`[📢] BROADCAST   | Memerintahkan semua Live Score untuk refresh!`);
  }, 3000);
  
  res.json({ success: true, message: "Cache cleared and broadcast triggered" });
});

const PORT = 3002;
server.listen(PORT, () => {
  console.log(`=======================================================`);
  console.log(`🚀 SANGSAKALA SOCKET SERVER READY ON PORT ${PORT} `);
  console.log(`📡 Memantau semua aktivitas real-time...`);
  console.log(`=======================================================`);
});
