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
  rambahan: "Rambahan 1",
  tanding: false,
  upp: false,
  sertifikat: false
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
  socket.emit('sync_global_state', globalState);

  socket.on('set_global_state', (data) => {
    // Update field apapun yang dikirim (rambahan, tanding, upp, sertifikat)
    if (typeof data.rambahan !== 'undefined') globalState.rambahan = data.rambahan;
    if (typeof data.tanding !== 'undefined') globalState.tanding = data.tanding;
    if (typeof data.upp !== 'undefined') globalState.upp = data.upp;
    if (typeof data.sertifikat !== 'undefined') globalState.sertifikat = data.sertifikat;
    console.log(`[🎯] GLOBAL STATE| Diperbarui:`, JSON.stringify(globalState));
    io.emit('global_state_changed', globalState);
  });

  socket.on('send_push_notification', (data) => {
    const { title, body } = data;
    console.log(`[📣] NOTIF SENT  | Panitia mengirim notifikasi: "${title}" — "${body}"`);
    io.emit('push_notification', { title, body });
  });

  socket.on('lock_item', (data) => {
    const { queueId, panitiaName } = data;
    activeLocks[queueId] = { panitiaName, socketId: socket.id };
    console.log(`[🔒] LOCKED      | Antrean [ID: ${queueId}] sedang dikerjakan oleh "${panitiaName}"`);
    io.emit('item_locked', { queueId, panitiaName });
  });

  socket.on('unlock_item', (data) => {
    const { queueId, panitiaName } = data;
    if (activeLocks[queueId]) {
      delete activeLocks[queueId];
      console.log(`[🔓] UNLOCKED    | Antrean [ID: ${queueId}] dilepas oleh "${panitiaName || 'Sistem'}"`);
      io.emit('item_unlocked', { queueId });
    }
  });

  socket.on('new_queue_item', (item) => {
    console.log(`[📦] NEW DATA    | Runner mengirim data/foto baru ke antrean!`);
    io.emit('queue_added', item);
  });

  socket.on('queue_completed', (data) => {
    const { queueId, panitiaName } = data;
    if (activeLocks[queueId]) delete activeLocks[queueId];
    console.log(`[✅] COMPLETED   | Antrean [ID: ${queueId}] beres diinput oleh "${panitiaName || 'Sistem'}"`);
    io.emit('item_completed', data);

    // Jadwalkan refresh cache (debounced — reset timer jika ada submit lain dalam 3 detik)
    console.log(`[⏳] SCHEDULED   | Refresh cache dijadwalkan (debounced 3 detik)...`);
    scheduleRefresh();
  });

  socket.on('disconnect', (reason) => {
    console.log(`[-] DISCONNECTED| Client: ${socket.id} terputus. Alasan: ${reason}`);
    for (const [queueId, lock] of Object.entries(activeLocks)) {
      if (lock.socketId === socket.id) {
        delete activeLocks[queueId];
        console.log(`[🔓] AUTO-UNLOCK | Kunci antrean [ID: ${queueId}] dilepas otomatis karena browser ditutup!`);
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

// ==========================================
// DEBOUNCED CACHE REFRESH
// Menjamin hanya 1 siklus pre-warm yang jalan,
// meskipun 5 operator submit serentak dalam 3 detik.
// Timer di-reset setiap kali ada submit baru.
// ==========================================
let refreshDebounceTimer = null;
let isPreWarming = false;
let needsAnotherWarm = false;

function scheduleRefresh() {
  if (refreshDebounceTimer) {
    clearTimeout(refreshDebounceTimer);
    console.log("[🔄] DEBOUNCE    | Submit baru masuk! Timer refresh di-reset, tunggu 3 detik lagi...");
  }

  refreshDebounceTimer = setTimeout(async () => {
    refreshDebounceTimer = null;
    
    if (isPreWarming) {
      console.log("[🔒] WARM LOCK   | Pre-warm sedang berjalan, dijadwalkan ulang setelah selesai.");
      needsAnotherWarm = true;
      return;
    }
    
    await runPreWarm();
  }, 3000);
}

async function runPreWarm() {
  isPreWarming = true;
  needsAnotherWarm = false;

  const urlsToRefresh = Object.keys(memoryCache);
  if (urlsToRefresh.length === 0) {
    console.log("[📢] BROADCAST   | Tidak ada URL di cache, broadcast langsung.");
    io.emit('livescore_updated');
    isPreWarming = false;
    return;
  }

  console.log(`[🔥] PRE-WARM    | Mulai pre-warm ${urlsToRefresh.length} URL dari Google Sheets (Sekuensial)...`);

  for (const url of urlsToRefresh) {
    try {
      let response;
      for (let attempt = 1; attempt <= 3; attempt++) {
        response = await fetch(url);
        if (response.ok) break;
        if (response.status === 429 && attempt < 3) {
          console.log(`[⚠️] WARM 429    | Terlalu banyak request. Tunggu ${attempt * 1.5}s sebelum coba lagi...`);
          await new Promise(res => setTimeout(res, attempt * 1500));
        } else { break; }
      }

      if (response.ok) {
        const freshData = await response.json();
        if (freshData && freshData.values && freshData.values.length > 0) {
          memoryCache[url] = { data: freshData, timestamp: Date.now() };
          console.log(`[✅] PRE-WARM OK | Cache dipanaskan: ${url.substring(0, 60)}...`);
        } else {
          console.log(`[⚠️] WARM SKIP   | Data Google kosong/parsial, tidak disimpan ke cache.`);
        }
      } else {
        console.log(`[⚠️] WARM FAIL   | Google mengembalikan status ${response.status}.`);
      }
    } catch (err) {
      console.log(`[❌] WARM ERROR  | Gagal pre-warm: ${err.message}`);
    }
    await new Promise(resolve => setTimeout(resolve, 500));
  }

  console.log("[📢] BROADCAST   | Cache hangat & valid. Semua Live Score diperintahkan refresh!");
  io.emit('livescore_updated');

  isPreWarming = false;
  if (needsAnotherWarm) {
    console.log("[🔄] WARM RESTART| Menjalankan pre-warm ulang karena ada submit saat proses berlangsung...");
    scheduleRefresh();
  }
}

// ==========================================
// PROXY CACHING (Tameng Google Sheets)
// ==========================================
let memoryCache = {}; // Format: { "url": { data: {}, timestamp: 12345 } }
const CACHE_TTL = 600000; // 10 menit (otomatis di-reset kalau ada input skor)

// ==========================================
// DEBOUNCED CACHE REFRESH
// Menjamin hanya 1 siklus pre-warm yang jalan,
// meskipun 5 operator submit serentak dalam 3 detik.
// Timer di-reset setiap kali ada submit baru.
// ==========================================

let refreshDebounceTimer = null;
let isPreWarming = false;
let needsAnotherWarm = false;

function scheduleRefresh() {
  if (refreshDebounceTimer) {
    clearTimeout(refreshDebounceTimer);
    console.log("[🔄] DEBOUNCE    | Submit baru masuk! Timer refresh di-reset, tunggu 3 detik lagi...");
  }

  refreshDebounceTimer = setTimeout(async () => {
    refreshDebounceTimer = null;
    
    if (isPreWarming) {
      console.log("[🔒] WARM LOCK   | Pre-warm sedang berjalan, dijadwalkan ulang setelah selesai.");
      needsAnotherWarm = true;
      return;
    }
    
    await runPreWarm();
  }, 3000);
}

async function runPreWarm() {
  isPreWarming = true;
  needsAnotherWarm = false;

  const urlsToRefresh = Object.keys(memoryCache);
  if (urlsToRefresh.length === 0) {
    console.log("[📢] BROADCAST   | Tidak ada URL di cache, broadcast langsung.");
    io.emit('livescore_updated');
    isPreWarming = false;
    return;
  }

  console.log(`[🔥] PRE-WARM    | Mulai pre-warm ${urlsToRefresh.length} URL dari Google Sheets (Sekuensial)...`);

    
    for (const url of urlsToRefresh) {
      try {
        let response;
        // Retry logic khusus untuk pre-warm
        for (let attempt = 1; attempt <= 3; attempt++) {
          response = await fetch(url);
          if (response.ok) break;
          
          if (response.status === 429 && attempt < 3) {
            console.log(`[⚠️] WARM 429    | Terlalu banyak request. Tunggu ${attempt * 1.5}s sebelum coba lagi...`);
            await new Promise(res => setTimeout(res, attempt * 1500));
          } else {
            break;
          }
        }

        if (response.ok) {
          const freshData = await response.json();
          if (freshData && freshData.values && freshData.values.length > 0) {
            memoryCache[url] = { data: freshData, timestamp: Date.now() };
            console.log(`[✅] PRE-WARM OK | Cache dipanaskan: ${url.substring(0, 60)}...`);
          } else {
            console.log(`[⚠️] WARM SKIP   | Data Google kosong/parsial, tidak disimpan ke cache.`);
          }
        } else {
          console.log(`[⚠️] WARM FAIL   | Google mengembalikan status ${response.status}.`);
        }
      } catch (err) {
        console.log(`[❌] WARM ERROR  | Gagal pre-warm: ${err.message}`);
      }
      
      // Jeda aman 500ms antar sheet supaya Google tidak marah
      await new Promise(resolve => setTimeout(resolve, 500));
    }

    // BARU broadcast ke penonton setelah cache terisi data yang valid
    io.emit('livescore_updated');
    console.log(`[📢] BROADCAST   | Cache hangat & valid. Semua Live Score diperintahkan refresh!`);
  }, 3000); // 3 detik — cukup untuk Google Sheet update rumus
}

// ==========================================
// PROXY ENDPOINT
// ==========================================
app.get('/proxy', async (req, res) => {
  const targetUrl = req.query.url;

  if (!targetUrl) {
    return res.status(400).json({ error: "Missing url parameter" });
  }

  const now = Date.now();

  // 1. Cek cache — sajikan dari RAM jika masih valid
  if (memoryCache[targetUrl] && (now - memoryCache[targetUrl].timestamp < CACHE_TTL)) {
    console.log(`[💾] CACHE HIT   | Menyajikan dari RAM: ${targetUrl.substring(0, 50)}...`);
    return res.json(memoryCache[targetUrl].data);
  }

  // 2. Cache miss — fetch ke Google Sheets
  try {
    console.log(`[📡] FETCH GOOGLE| Mengambil data segar dari Google Sheets...`);
    
    let response;
    let attempt = 1;
    const maxRetries = 3;

    while (attempt <= maxRetries) {
      response = await fetch(targetUrl);
      if (response.ok) break;

      if (response.status === 429 && attempt < maxRetries) {
        console.warn(`[⚠️] PROXY 429   | Rate limit Google. Percobaan ${attempt}/${maxRetries}. Tunggu ${attempt} detik...`);
        await new Promise(res => setTimeout(res, attempt * 1000));
        attempt++;
      } else {
        break; // Error lain (400, 404, 500) langsung keluar dari loop
      }
    }

    if (!response.ok) {
      throw new Error(`Google API Error: ${response.status} ${response.statusText}`);
    }

    const data = await response.json();

    // 3. Simpan ke cache
    memoryCache[targetUrl] = { data, timestamp: now };
    console.log(`[💾] CACHE STORE | Disimpan ke cache: ${targetUrl.substring(0, 50)}...`);

    res.json(data);
  } catch (error) {
    console.error(`[❌] PROXY ERROR | Gagal fetch data:`, error.message);
    // Fallback: gunakan data cache lama jika ada
    if (memoryCache[targetUrl]) {
      console.log(`[♻️] FALLBACK    | Menggunakan cache lama karena error fetch.`);
      return res.json(memoryCache[targetUrl].data);
    }
    res.status(500).json({ error: error.message });
  }
});

// ==========================================
// MANUAL CLEAR CACHE (Dari tombol Controller)
// ==========================================
app.post('/clear-cache', (req, res) => {
  console.log(`[🛠️] MANUAL CLR  | Tombol Force Refresh ditekan dari Controller!`);
  scheduleRefresh(); // Pakai debounce yang sama agar tidak bentrok
  res.json({ success: true, message: "Cache refresh scheduled (debounced)" });
});

// ==========================================
// DEAD LETTER QUEUE (DLQ)
// ==========================================
const fs = require('fs');
const path = require('path');
const dlqFile = path.join(__dirname, 'dlq.json');

const getDLQ = () => {
  try {
    if (!fs.existsSync(dlqFile)) return [];
    const data = fs.readFileSync(dlqFile, 'utf8');
    return JSON.parse(data) || [];
  } catch (err) {
    console.error('[DLQ] Error reading DLQ:', err);
    return [];
  }
};

const saveDLQ = (queue) => {
  try {
    fs.writeFileSync(dlqFile, JSON.stringify(queue, null, 2), 'utf8');
  } catch (err) {
    console.error('[DLQ] Error saving DLQ:', err);
  }
};

app.get('/dlq', (req, res) => {
  res.json({ success: true, data: getDLQ() });
});

app.post('/dlq', (req, res) => {
  const { type, payload, errorMsg } = req.body;
  if (!type || !payload) return res.status(400).json({ error: "Missing payload" });

  const queue = getDLQ();
  const newItem = {
    id: Date.now().toString() + Math.random().toString(36).substr(2, 5),
    type,
    payload,
    timestamp: Date.now(),
    errorMsg: errorMsg || "Google Sibuk"
  };
  queue.push(newItem);
  saveDLQ(queue);
  
  console.log(`[DLQ] 📦 Tersimpan di DLQ: ${type}`);
  res.json({ success: true, data: newItem });
});

app.delete('/dlq/:id', (req, res) => {
  const { id } = req.params;
  const queue = getDLQ();
  const newQueue = queue.filter(q => q.id !== id);
  saveDLQ(newQueue);
  
  console.log(`[DLQ] 🗑️ Dihapus dari DLQ: ${id}`);
  res.json({ success: true });
});

const PORT = 3002;
server.listen(PORT, () => {
  console.log(`=======================================================`);
  console.log(`🚀 SANGSAKALA SOCKET SERVER READY ON PORT ${PORT}`);
  console.log(`📡 Memantau semua aktivitas real-time...`);
  console.log(`=======================================================`);
});
