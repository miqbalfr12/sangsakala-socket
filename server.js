const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const fs = require('fs');
const path = require('path');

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

// Integrasi Redis untuk Mutex Lock yang skalabel & anti Race-Condition
// Graceful Fallback: Jika Redis tidak tersedia (lokal dev), pakai in-memory Map
let redis = null;
let useMemoryFallback = false;

// In-Memory Fallback Store (pengganti Redis jika offline)
const memLocks = new Map();     // key -> JSON payload
const memSockLocks = new Map(); // socketId -> Set<queueId>

try {
  const Redis = require('ioredis');
  const redisInstance = new Redis(process.env.REDIS_URL || 'redis://127.0.0.1:6379', {
    maxRetriesPerRequest: 3,
    retryStrategy(times) {
      if (times > 3) return null; // Stop retrying after 3 attempts
      return Math.min(times * 200, 1000);
    },
    lazyConnect: true,
    enableOfflineQueue: false,
  });

  redisInstance.connect().then(() => {
    redis = redisInstance;
    console.log('[REDIS] ✅ Terhubung ke Redis untuk Manajemen Penguncian Antrean.');
  }).catch(() => {
    useMemoryFallback = true;
    console.log('[REDIS] ⚠️ Redis tidak tersedia. Menggunakan In-Memory Lock (mode lokal/dev).');
  });

  redisInstance.on('error', () => {
    if (!useMemoryFallback) {
      useMemoryFallback = true;
      redis = null;
      console.log('[REDIS] ⚠️ Koneksi Redis terputus. Beralih ke In-Memory Lock.');
    }
  });
  redisInstance.on('connect', () => {
    if (useMemoryFallback) {
      useMemoryFallback = false;
      redis = redisInstance;
      console.log('[REDIS] ✅ Reconnected ke Redis! Beralih kembali dari In-Memory.');
    }
  });
} catch (e) {
  useMemoryFallback = true;
  console.log('[REDIS] ⚠️ ioredis tidak tersedia. Menggunakan In-Memory Lock.');
}

// Unified Lock Interface — works identically with Redis or Memory
const lockStore = {
  async setnx(key, value) {
    if (redis && !useMemoryFallback) return redis.setnx(key, value);
    if (memLocks.has(key)) return 0;
    memLocks.set(key, value);
    return 1;
  },
  async expire(key, seconds) {
    if (redis && !useMemoryFallback) return redis.expire(key, seconds);
    // In-memory TTL: auto-delete after seconds
    setTimeout(() => memLocks.delete(key), seconds * 1000);
  },
  async get(key) {
    if (redis && !useMemoryFallback) return redis.get(key);
    return memLocks.get(key) || null;
  },
  async del(key) {
    if (redis && !useMemoryFallback) return redis.del(key);
    memLocks.delete(key);
  },
  async keys(pattern) {
    if (redis && !useMemoryFallback) return redis.keys(pattern);
    const prefix = pattern.replace('*', '');
    return [...memLocks.keys()].filter(k => k.startsWith(prefix));
  },
  async mget(keys) {
    if (redis && !useMemoryFallback) return redis.mget(keys);
    return keys.map(k => memLocks.get(k) || null);
  },
  async sadd(key, member) {
    if (redis && !useMemoryFallback) return redis.sadd(key, member);
    if (!memSockLocks.has(key)) memSockLocks.set(key, new Set());
    memSockLocks.get(key).add(member);
  },
  async srem(key, member) {
    if (redis && !useMemoryFallback) return redis.srem(key, member);
    memSockLocks.get(key)?.delete(member);
  },
  async smembers(key) {
    if (redis && !useMemoryFallback) return redis.smembers(key);
    return [...(memSockLocks.get(key) || [])];
  },
  async delSockLocks(key) {
    if (redis && !useMemoryFallback) return redis.del(key);
    memSockLocks.delete(key);
  },
};

// Global State Turnamen per Event
const stateFile = path.join(__dirname, 'state.json');
const DEFAULT_EVENT = 'indonesia-horsebow-competition-2026';

const defaultEventState = () => ({
  rambahan: "Rambahan 1",
  tanding: false,
  aduan: false,
  upp: false,
  sertifikat: false,
  allowRunnerManualRambahan: false
});

const loadAllStates = () => {
  try {
    if (fs.existsSync(stateFile)) {
      const raw = fs.readFileSync(stateFile, 'utf8');
      const parsed = JSON.parse(raw);
      if (parsed.events) return parsed;
      // Migrasi flat object menjadi format per event
      return {
        events: {
          [DEFAULT_EVENT]: parsed,
          'scoring-day-selekcab-garut-2026': defaultEventState()
        }
      };
    }
  } catch (err) {
    console.error('[STATE] Error reading state.json:', err);
  }
  return {
    events: {
      [DEFAULT_EVENT]: {
        rambahan: "Rambahan 1",
        tanding: "done",
        aduan: "done",
        upp: "done",
        sertifikat: "done",
        allowRunnerManualRambahan: false
      },
      'scoring-day-selekcab-garut-2026': defaultEventState()
    }
  };
};

let allStates = loadAllStates();

const getEventState = (slug) => {
  const s = slug || DEFAULT_EVENT;
  if (!allStates.events) allStates.events = {};
  if (!allStates.events[s]) {
    allStates.events[s] = defaultEventState();
  }
  return allStates.events[s];
};

const saveAllStates = () => {
  fs.promises.writeFile(stateFile, JSON.stringify(allStates, null, 2), 'utf8').catch((err) => {
    console.error('[STATE] Error saving state.json:', err);
  });
};

app.get('/global-state', (req, res) => {
  const eventSlug = req.query.event || DEFAULT_EVENT;
  res.json({ success: true, state: getEventState(eventSlug) });
});

// Helper untuk mengirim format simple ke client: { "row_5": "Budi" }
const getSimpleLocks = async () => {
  const simple = {};
  try {
    const keys = await lockStore.keys('lock:*');
    if (keys.length > 0) {
      const values = await lockStore.mget(keys);
      keys.forEach((key, idx) => {
        if (values[idx]) {
          const qId = key.replace('lock:', '');
          try {
            const parsed = JSON.parse(values[idx]);
            simple[qId] = parsed.panitiaName;
          } catch(e) {}
        }
      });
    }
  } catch(e) {
    console.error('[REDIS] Error getSimpleLocks:', e);
  }
  return simple;
};

io.on('connection', async (socket) => {
  const clientIp = socket.handshake.headers['x-forwarded-for'] || socket.handshake.address;
  let clientEvent = socket.handshake.query?.event || DEFAULT_EVENT;
  socket.join(clientEvent);
  console.log(`[+] CONNECTED   | Client: ${socket.id} | IP: ${clientIp} | Event: ${clientEvent}`);

  socket.emit('sync_locks', await getSimpleLocks());
  socket.emit('sync_global_state', getEventState(clientEvent));

  socket.on('join_event', (slug) => {
    if (slug) {
      socket.leave(clientEvent);
      clientEvent = slug;
      socket.join(clientEvent);
      socket.emit('sync_global_state', getEventState(clientEvent));
    }
  });

  socket.on('set_global_state', (data) => {
    const targetEvent = data.eventSlug || clientEvent || DEFAULT_EVENT;
    const evState = getEventState(targetEvent);
    if (typeof data.rambahan !== 'undefined') evState.rambahan = data.rambahan;
    if (typeof data.tanding !== 'undefined') evState.tanding = data.tanding;
    if (typeof data.aduan !== 'undefined') evState.aduan = data.aduan;
    if (typeof data.upp !== 'undefined') evState.upp = data.upp;
    if (typeof data.sertifikat !== 'undefined') evState.sertifikat = data.sertifikat;
    if (typeof data.allowRunnerManualRambahan !== 'undefined') evState.allowRunnerManualRambahan = data.allowRunnerManualRambahan;
    saveAllStates();
    console.log(`[🎯] GLOBAL STATE [${targetEvent}]| Diperbarui:`, JSON.stringify(evState));
    io.to(targetEvent).emit('global_state_changed', evState);
    io.emit('global_state_changed', evState);
  });

  socket.on("force_logout_all", () => { io.emit("force_logout"); console.log("[LOGOUT] Force logout signal broadcasted to all panitia clients!"); });
  socket.on('send_push_notification', (data) => {
    const { title, body } = data;
    console.log(`[📣] NOTIF SENT  | Panitia mengirim notifikasi: "${title}" — "${body}"`);
    io.emit('push_notification', { title, body });
  });

  socket.on('lock_item', async (data) => {
    const { queueId, panitiaName } = data;
    const lockKey = `lock:${queueId}`;
    const sockLockKey = `sock_locks:${socket.id}`;
    const payload = JSON.stringify({ panitiaName, socketId: socket.id });

    try {
      const acquired = await lockStore.setnx(lockKey, payload);
      if (acquired) {
        await lockStore.expire(lockKey, 300); // 5 menit TTL
        await lockStore.sadd(sockLockKey, queueId);
        await lockStore.expire(sockLockKey, 300);
        
        console.log(`[🔒] LOCKED      | Antrean [ID: ${queueId}] sedang dikerjakan oleh "${panitiaName}" (Redis)`);
        io.emit('item_locked', { queueId, panitiaName });
      } else {
        console.log(`[⚠️] LOCK DENIED | "${panitiaName}" gagal mengunci [ID: ${queueId}] (Sudah dikunci)`);
        socket.emit('lock_denied', { queueId });
      }
    } catch (e) {
      console.error('[REDIS] Error lock_item:', e);
    }
  });

  socket.on('unlock_item', async (data) => {
    const { queueId, panitiaName } = data;
    const lockKey = `lock:${queueId}`;
    const sockLockKey = `sock_locks:${socket.id}`;

    try {
      const lockData = await lockStore.get(lockKey);
      if (lockData) {
        await lockStore.del(lockKey);
        await lockStore.srem(sockLockKey, queueId);
        console.log(`[🔓] UNLOCKED    | Antrean [ID: ${queueId}] dilepas oleh "${panitiaName || 'Sistem'}" (Redis)`);
        io.emit('item_unlocked', { queueId });
      }
    } catch (e) {
      console.error('[REDIS] Error unlock_item:', e);
    }
  });

  socket.on('new_queue_item', (item) => {
    console.log(`[📦] NEW DATA    | Runner mengirim data/foto baru ke antrean!`);
    io.emit('queue_added', item);
  });

  socket.on('queue_completed', async (data) => {
    const { queueId, panitiaName } = data;
    const lockKey = `lock:${queueId}`;
    
    try {
      await lockStore.del(lockKey);
    } catch (e) {
      console.error('[REDIS] Error queue_completed:', e);
    }
    
    console.log(`[✅] COMPLETED   | Antrean [ID: ${queueId}] beres diinput oleh "${panitiaName || 'Sistem'}"`);
    io.emit('item_completed', data);

    // Jadwalkan refresh cache (debounced — reset timer jika ada submit lain dalam 3 detik)
    console.log(`[⏳] SCHEDULED   | Refresh cache dijadwalkan (debounced 3 detik)...`);
    scheduleRefresh(data.kategori);
  });

  socket.on('disconnect', async (reason) => {
    console.log(`[-] DISCONNECTED| Client: ${socket.id} terputus. Alasan: ${reason}`);
    const sockLockKey = `sock_locks:${socket.id}`;
    
    try {
      const myLocks = await lockStore.smembers(sockLockKey);
      if (myLocks && myLocks.length > 0) {
        for (const qId of myLocks) {
          await lockStore.del(`lock:${qId}`);
          console.log(`[🔓] AUTO-UNLOCK | Kunci antrean [ID: ${qId}] dilepas otomatis (Redis) karena browser ditutup!`);
          io.emit('item_unlocked', { queueId: qId });
        }
      }
      await lockStore.delSockLocks(sockLockKey);
    } catch (e) {
      console.error('[REDIS] Error auto-unlock on disconnect:', e);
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
const KUMPULAN_SHEET = {
 "u9-pa": "1KTwsvCBCCTvLkc4uMrqUQ-num83e-UF2CM77hi_CN0M",
 "u9-pi": "10tweHIJH-nUpuJmQ5uNZ0r2XlQGOEMMhyCQh4e3lg3M",
 "u12-pa": "1zDuNLaFuKgLoRDiZFO48iUp04hHi0zkvkpRwVOApcek",
 "u12-pi": "1g1w9rUuUyvInVM0ZHRmTQLoC3d0mE53fD1glYM_EZt4",
 "u15-pa": "1VdhLbrohzZvSAMPHs_5Gh-AHJXWnOMgwrjlHjPei2HQ",
 "u15-pi": "1-vY96I_WsE1XF97HQsWAtJnP0iE954lytpDnsUYCGMw",
 "dewasa-pa": "1ykKOxSX9QTfNXex0r233CfQaa6O0rzEbcuDk4C3PyCo",
 "dewasa-pi": "11G9zzIruR4PKPX-4f6N2GEJOQ6tn2DQvJTADEJexFuw",
 "demo-template": "1V2XN00xubViTBSM6Pca71N9m0Leitsxt4G_yRqbNQXg",
 "demo-template-dua": "1OlZyhGcEEfJKK0YfeLdXfRc9Pdi0kxeStl9p7agJSLk"
};

let refreshDebounceTimer = null;
let isPreWarming = false;
let needsAnotherWarm = false;
let pendingSheetIdsToWarm = new Set();

function scheduleRefresh(kategori = null) {
  if (kategori && KUMPULAN_SHEET[kategori]) {
    pendingSheetIdsToWarm.add(KUMPULAN_SHEET[kategori]);
  } else if (!kategori) {
    pendingSheetIdsToWarm.add("ALL");
  }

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

  const allUrls = Object.keys(memoryCache);
  let urlsToRefresh = [];

  if (pendingSheetIdsToWarm.has("ALL")) {
    urlsToRefresh = allUrls;
  } else if (pendingSheetIdsToWarm.size > 0) {
    urlsToRefresh = allUrls.filter(url => {
      for (const sheetId of pendingSheetIdsToWarm) {
        if (url.includes(sheetId)) return true;
      }
      return false;
    });
  }

  pendingSheetIdsToWarm.clear();

  if (urlsToRefresh.length === 0) {
    console.log("[📢] BROADCAST   | Tidak ada URL spesifik di cache, abaikan pre-warm.");
    isPreWarming = false;
    if (needsAnotherWarm) scheduleRefresh();
    return;
  }

  console.log(`[🔥] PRE-WARM    | Mulai pre-warm ${urlsToRefresh.length} URL (Spesifik/Targeted)...`);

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
// PROXY ENDPOINT
// ==========================================
app.get('/proxy', async (req, res) => {
  const targetUrl = req.query.url;

  if (!targetUrl) {
    return res.status(400).json({ error: "Missing url parameter" });
  }

  // Proteksi SSRF: Hanya izinkan domain Google API resmi jika ada fallback lama
  if (
    typeof targetUrl !== "string" ||
    (!targetUrl.startsWith("https://sheets.googleapis.com/") &&
     !targetUrl.startsWith("https://script.google.com/"))
  ) {
    return res.status(403).json({ error: "Forbidden: Proxy hanya diizinkan untuk endpoint resmi Google API" });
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
// MANUAL CLEAR CACHE (Dari tombol Controller / sangsakala-api)
// ==========================================
const isAuthorizedInternalOp = (req) => {
  // 1. Cek Header Secret Internal Server (sangsakala-api / Next.js)
  const secret = req.headers['x-socket-secret'];
  if (secret && secret === (process.env.SOCKET_SECRET || 'SANGSAKALA_SECRET')) return true;

  // 2. Cek Master PIN (Bypass darurat)
  const pin = req.headers['x-pin'] || (req.body && req.body.pin);
  if (pin && (pin === (process.env.MASTER_PIN || '082026') || pin === '082026')) return true;

  // 3. Cek Koneksi Internal Murni (Langsung ke localhost:3002 tanpa melalui reverse proxy publik)
  const forwarded = req.headers['x-forwarded-for'];
  const remoteIp = req.socket.remoteAddress || '';
  if (!forwarded && (remoteIp.includes('127.0.0.1') || remoteIp.includes('::1') || req.ip === '127.0.0.1')) {
    return true;
  }

  return false;
};

app.post('/clear-cache', (req, res) => {
  if (!isAuthorizedInternalOp(req)) {
    return res.status(403).json({ success: false, error: "Forbidden: Akses hanya diizinkan untuk internal server atau dengan PIN" });
  }

  const kategori = req.body ? req.body.kategori : null;
  console.log(`[🛠️] LIVE NOTIF  | Notifikasi DB Lokal/Refresh diterima! Kategori: ${kategori || 'ALL'}`);
  
  // ⚡ SEGERA broadcast ke seluruh browser penonton live tanpa menunggu Google Sheets
  io.emit('livescore_updated', { kategori });
  io.emit('stages_updated', { kategori });

  scheduleRefresh(kategori); // Background pre-warm jika ada Google Sheets cache
  res.json({ success: true, message: "Live score refresh broadcasted instantly" });
});

// ==========================================
// DEAD LETTER QUEUE (DLQ)
// ==========================================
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
  fs.promises.writeFile(dlqFile, JSON.stringify(queue, null, 2), 'utf8').catch((err) => {
    console.error('[DLQ] Error saving DLQ:', err);
  });
};

app.get('/dlq', (req, res) => {
  if (!isAuthorizedInternalOp(req)) return res.status(403).json({ error: "Forbidden" });
  res.json({ success: true, data: getDLQ() });
});
app.post('/dlq', (req, res) => {
  if (!isAuthorizedInternalOp(req)) return res.status(403).json({ error: "Forbidden" });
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


// ==========================================
// AUTO RETRY DLQ (DEPRECATED & DISABLED)
// ==========================================
// Google Spreadsheet & GAS sudah 100% dipensiunkan.
// Seluruh sistem sekarang menggunakan PostgreSQL 16 + Bun Hono.
// Auto-retry DLQ dinonaktifkan permanen untuk efisiensi CPU dan RAM.


