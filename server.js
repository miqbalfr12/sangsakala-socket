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

    // CLEAR CACHE & PRE-WARM SEBELUM BROADCAST KE PENONTON
    console.log(`[🧹] CACHE CLEAR | Menandai cache untuk refresh karena ada skor baru masuk dari Data Entry!`);
    
    // Simpan daftar URL yang perlu di-refresh SEBELUM cache dihapus
    const urlsToRefresh = Object.keys(memoryCache);
    
    // Beri jeda 3 detik (agar Google Sheet sempat update rumus)
    setTimeout(async () => {
      // 1. Hapus cache yang sudah basi
      memoryCache = {};
      console.log(`[🗑️] CACHE EMPTY | Cache dikosongkan, mulai pre-warm...`);

      // 2. Pre-warm: fetch ulang semua URL yang diketahui dari Google sekarang
      //    Ini memastikan cache sudah terisi SEBELUM penonton dapat sinyal refresh
      const warmPromises = urlsToRefresh.map(async (url) => {
        try {
          const response = await fetch(url);
          if (response.ok) {
            const freshData = await response.json();
            // Hanya simpan jika data valid (ada isinya)
            if (freshData && freshData.values && freshData.values.length > 0) {
              memoryCache[url] = { data: freshData, timestamp: Date.now() };
              console.log(`[🔥] PRE-WARM    | Cache berhasil dipanaskan untuk: ${url.substring(0, 60)}...`);
            } else {
              console.log(`[⚠️] WARM SKIP   | Data dari Google kosong/parsial, cache tidak diisi.`);
            }
          } else {
            console.log(`[⚠️] WARM FAIL   | Google mengembalikan status ${response.status}, cache tidak diisi.`);
          }
        } catch (err) {
          console.log(`[❌] WARM ERROR  | Gagal pre-warm URL: ${err.message}`);
        }
      });

      // 3. Tunggu semua URL selesai di-warm
      await Promise.all(warmPromises);
      
      // 4. BARU SEKARANG broadcast ke penonton — cache sudah pasti terisi data valid!
      io.emit('livescore_updated');
      console.log(`[📢] BROADCAST   | Cache sudah hangat & valid. Memerintahkan semua Live Score untuk refresh!`);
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

// Endpoint untuk clear cache paksa (Dipanggil setelah Data-Entry submit / tombol di Controller)
app.post('/clear-cache', (req, res) => {
  console.log(`[🧹] CACHE CLEAR | Cache paksa dikosongkan!`);
  
  // Simpan daftar URL yang perlu di-refresh
  const urlsToRefresh = Object.keys(memoryCache);

  // Beri jeda 3 detik agar Google Sheet merender rumus
  setTimeout(async () => {
    // 1. Kosongkan cache lama
    memoryCache = {};
    console.log(`[🗑️] CACHE EMPTY | Cache dikosongkan, mulai pre-warm...`);

    // 2. Pre-warm: ambil data segar dari Google untuk semua URL yang dikenal
    const warmPromises = urlsToRefresh.map(async (url) => {
      try {
        const response = await fetch(url);
        if (response.ok) {
          const freshData = await response.json();
          if (freshData && freshData.values && freshData.values.length > 0) {
            memoryCache[url] = { data: freshData, timestamp: Date.now() };
            console.log(`[🔥] PRE-WARM    | Cache berhasil dipanaskan untuk: ${url.substring(0, 60)}...`);
          }
        }
      } catch (err) {
        console.log(`[❌] WARM ERROR  | Gagal pre-warm URL: ${err.message}`);
      }
    });

    await Promise.all(warmPromises);

    // 3. Baru broadcast ke penonton
    io.emit('livescore_updated');
    console.log(`[📢] BROADCAST   | Cache hangat & valid. Semua Live Score diperintahkan refresh!`);
  }, 3000);

  res.json({ success: true, message: "Cache refresh triggered with pre-warm" });
});

const PORT = 3002;
server.listen(PORT, () => {
  console.log(`=======================================================`);
  console.log(`🚀 SANGSAKALA SOCKET SERVER READY ON PORT ${PORT} `);
  console.log(`📡 Memantau semua aktivitas real-time...`);
  console.log(`=======================================================`);
});
