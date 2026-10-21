const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const pkg = require('./package.json');
const logger = require('./logger');

// Fail-Fast Startup Guard: Pastikan env penting terdefinisi di mode production
const isProd = process.env.NODE_ENV === 'production';
if (isProd && (!process.env.SOCKET_SECRET || !process.env.MASTER_PIN)) {
  logger.error('[FATAL] Fail-Fast: SOCKET_SECRET dan MASTER_PIN wajib dikonfigurasi di environment production!');
  process.exit(1);
}

const app = express();
app.use(cors());
app.use(express.json());

// Diagnostic & Health Check Endpoint
app.get(['/', '/health'], (req, res) => {
  res.json({
    status: 'ok',
    service: 'sangsakala-socket',
    version: pkg.version,
    timestamp: new Date().toISOString()
  });
});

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
    logger.info('[REDIS] ✅ Terhubung ke Redis untuk Manajemen Penguncian Antrean.');
  }).catch(() => {
    useMemoryFallback = true;
    logger.info('[REDIS] ⚠️ Redis tidak tersedia. Menggunakan In-Memory Lock (mode lokal/dev).');
  });

  redisInstance.on('error', () => {
    if (!useMemoryFallback) {
      useMemoryFallback = true;
      redis = null;
      logger.info('[REDIS] ⚠️ Koneksi Redis terputus. Beralih ke In-Memory Lock.');
    }
  });
  redisInstance.on('connect', () => {
    if (useMemoryFallback) {
      useMemoryFallback = false;
      redis = redisInstance;
      logger.info('[REDIS] ✅ Reconnected ke Redis! Beralih kembali dari In-Memory.');
    }
  });
} catch (e) {
  useMemoryFallback = true;
  logger.info('[REDIS] ⚠️ ioredis tidak tersedia. Menggunakan In-Memory Lock.');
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
    logger.error('[STATE] Error reading state.json:', err);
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
    logger.error('[STATE] Error saving state.json:', err);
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
    logger.error('[REDIS] Error getSimpleLocks:', e);
  }
  return simple;
};

// Helper verifikasi hak akses administratif socket (Task S1.1 & S1.3)
const isSocketAdmin = (socket, data = {}) => {
  const expectedSecret = process.env.SOCKET_SECRET || (isProd ? null : 'SANGSAKALA_SECRET');
  const expectedPin = process.env.MASTER_PIN || (isProd ? null : '082026');

  const token = data?.token || data?.adminToken || socket.handshake?.auth?.token;
  const secret = data?.secret || socket.handshake?.auth?.secret || socket.handshake?.headers?.['x-socket-secret'];
  const pin = data?.pin || socket.handshake?.auth?.pin || socket.handshake?.headers?.['x-pin'];

  // 1. Cek Socket Secret
  if (expectedSecret && secret && secret === expectedSecret) return true;

  // 2. Cek Master PIN
  if (expectedPin && pin && pin === expectedPin) return true;

  // 3. Cek JWT Token Admin (HMAC SHA-256)
  if (token) {
    try {
      const jwtSecret = process.env.JWT_SECRET || (isProd ? null : 'sangsakala-super-secret-jwt-key-2026-fespati');
      if (jwtSecret) {
        const parts = token.split('.');
        if (parts.length === 3) {
          const [headerB64, payloadB64, signature] = parts;
          const expectedSig = crypto.createHmac('sha256', jwtSecret)
            .update(`${headerB64}.${payloadB64}`)
            .digest('base64url');
          if (crypto.timingSafeEqual(Buffer.from(signature), Buffer.from(expectedSig))) {
            const payload = JSON.parse(Buffer.from(payloadB64, 'base64url').toString('utf8'));
            const role = (payload.role || '').toLowerCase();
            if (['admin', 'master', 'superadmin'].includes(role)) {
              return true;
            }
          }
        }
      }
    } catch (e) {
      // Token parsing failed
    }
  }

  // 4. Koneksi Langsung Localhost (Hanya jika tanpa reverse proxy header x-forwarded-for)
  const forwarded = socket.handshake?.headers?.['x-forwarded-for'];
  const remote = socket.handshake?.address || '';
  if (!forwarded && (remote.includes('127.0.0.1') || remote.includes('::1'))) {
    return true;
  }

  return false;
};

io.on('connection', async (socket) => {
  const clientIp = socket.handshake.headers['x-forwarded-for'] || socket.handshake.address;
  let clientEvent = socket.handshake.query?.event || DEFAULT_EVENT;
  socket.join(clientEvent);
  logger.info(`[+] CONNECTED   | Client: ${socket.id} | IP: ${clientIp} | Event: ${clientEvent}`);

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
    if (!isSocketAdmin(socket, data)) {
      logger.warn(`[UNAUTHORIZED] Socket [${socket.id}] ditolak memodifikasi set_global_state (kurang token/PIN).`);
      socket.emit('auth_error', { message: 'Unauthorized: Perlu secret, PIN master, atau token admin' });
      return;
    }
    const targetEvent = data.eventSlug || clientEvent || DEFAULT_EVENT;
    const evState = getEventState(targetEvent);
    if (typeof data.rambahan !== 'undefined') evState.rambahan = data.rambahan;
    if (typeof data.tanding !== 'undefined') evState.tanding = data.tanding;
    if (typeof data.aduan !== 'undefined') evState.aduan = data.aduan;
    if (typeof data.upp !== 'undefined') evState.upp = data.upp;
    if (typeof data.sertifikat !== 'undefined') evState.sertifikat = data.sertifikat;
    if (typeof data.allowRunnerManualRambahan !== 'undefined') evState.allowRunnerManualRambahan = data.allowRunnerManualRambahan;
    saveAllStates();
    logger.info(`[🎯] GLOBAL STATE [${targetEvent}]| Diperbarui:`, JSON.stringify(evState));
    io.to(targetEvent).emit('global_state_changed', evState);
    io.emit('global_state_changed', evState);
  });

  socket.on("force_logout_all", (data) => {
    if (!isSocketAdmin(socket, data)) {
      logger.warn(`[UNAUTHORIZED] Socket [${socket.id}] ditolak memicu force_logout_all (kurang token/PIN).`);
      socket.emit('auth_error', { message: 'Unauthorized: Perlu secret, PIN master, atau token admin' });
      return;
    }
    io.emit("force_logout");
    logger.info("[LOGOUT] Force logout signal broadcasted to all panitia clients!");
  });

  socket.on('send_push_notification', (data) => {
    if (!isSocketAdmin(socket, data)) {
      logger.warn(`[UNAUTHORIZED] Socket [${socket.id}] ditolak memicu send_push_notification (kurang token/PIN).`);
      socket.emit('auth_error', { message: 'Unauthorized: Perlu secret, PIN master, atau token admin' });
      return;
    }
    const { title, body } = data;
    logger.info(`[📣] NOTIF SENT  | Panitia mengirim notifikasi: "${title}" — "${body}"`);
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
        
        logger.info(`[🔒] LOCKED      | Antrean [ID: ${queueId}] sedang dikerjakan oleh "${panitiaName}" (Redis)`);
        io.emit('item_locked', { queueId, panitiaName });
      } else {
        logger.info(`[⚠️] LOCK DENIED | "${panitiaName}" gagal mengunci [ID: ${queueId}] (Sudah dikunci)`);
        socket.emit('lock_denied', { queueId });
      }
    } catch (e) {
      logger.error('[REDIS] Error lock_item:', e);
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
        logger.info(`[🔓] UNLOCKED    | Antrean [ID: ${queueId}] dilepas oleh "${panitiaName || 'Sistem'}" (Redis)`);
        io.emit('item_unlocked', { queueId });
      }
    } catch (e) {
      logger.error('[REDIS] Error unlock_item:', e);
    }
  });

  socket.on('new_queue_item', (item) => {
    logger.info(`[📦] NEW DATA    | Runner mengirim data/foto baru ke antrean!`);
    io.emit('queue_added', item);
  });

  socket.on('queue_completed', async (data) => {
    const { queueId, panitiaName } = data;
    const lockKey = `lock:${queueId}`;
    
    try {
      await lockStore.del(lockKey);
    } catch (e) {
      logger.error('[REDIS] Error queue_completed:', e);
    }
    
    logger.info(`[✅] COMPLETED   | Antrean [ID: ${queueId}] beres diinput oleh "${panitiaName || 'Sistem'}"`);
    io.emit('item_completed', data);
    io.emit('livescore_updated', { kategori: data.kategori });
  });

  socket.on('disconnect', async (reason) => {
    logger.info(`[-] DISCONNECTED| Client: ${socket.id} terputus. Alasan: ${reason}`);
    const sockLockKey = `sock_locks:${socket.id}`;
    
    try {
      const myLocks = await lockStore.smembers(sockLockKey);
      if (myLocks && myLocks.length > 0) {
        for (const qId of myLocks) {
          await lockStore.del(`lock:${qId}`);
          logger.info(`[🔓] AUTO-UNLOCK | Kunci antrean [ID: ${qId}] dilepas otomatis (Redis) karena browser ditutup!`);
          io.emit('item_unlocked', { queueId: qId });
        }
      }
      await lockStore.delSockLocks(sockLockKey);
    } catch (e) {
      logger.error('[REDIS] Error auto-unlock on disconnect:', e);
    }
  });
});

// ==========================================
// PROXY ENDPOINT (DEPRECATED & RETIRED)
// ==========================================
app.get('/proxy', (req, res) => {
  res.status(410).json({
    error: "Gone",
    message: "Google Sheets proxy telah dipensiunkan permanen. Seluruh live scoring dilayani langsung oleh PostgreSQL 16 via sangsakala-api."
  });
});


// ==========================================
// MANUAL CLEAR CACHE (Dari tombol Controller / sangsakala-api)
// ==========================================
const isAuthorizedInternalOp = (req) => {
  // 1. Cek Header Secret Internal Server (sangsakala-api / Next.js)
  const secret = req.headers['x-socket-secret'];
  const expectedSecret = process.env.SOCKET_SECRET || (isProd ? null : 'SANGSAKALA_SECRET');
  if (expectedSecret && secret && secret === expectedSecret) return true;

  // 2. Cek Master PIN (Bypass darurat)
  const pin = req.headers['x-pin'] || (req.body && req.body.pin);
  const expectedPin = process.env.MASTER_PIN || (isProd ? null : '082026');
  if (expectedPin && pin && pin === expectedPin) return true;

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
  logger.info(`[🛠️] LIVE NOTIF  | Notifikasi DB Lokal/Refresh diterima! Kategori: ${kategori || 'ALL'}`);
  
  // ⚡ SEGERA broadcast ke seluruh browser penonton live
  io.emit('livescore_updated', {
    kategori,
    kategoriSlug: req.body?.kategoriSlug || kategori,
    kategoriName: req.body?.kategoriName || null,
    event: req.body?.event || null,
  });
  io.emit('stages_updated', {
    kategori,
    kategoriSlug: req.body?.kategoriSlug || kategori,
    kategoriName: req.body?.kategoriName || null,
    event: req.body?.event || null,
  });

  // ⚡ JIKA MERUPAKAN NOTIFIKASI ANTREAN RUNNER / SUPERSEDE SCORECARD
  if (req.body?.isQueueUpdate || req.body?.queueId || req.body?.idPeserta) {
    logger.info(`[📦] QUEUE SIGNAL | Broadcast antrean via clear-cache untuk ${req.body?.idPeserta || 'item'}`);
    io.emit('queue_added', req.body);
    io.emit('new_queue_item', req.body);
    io.emit('queue_updated', req.body);
  }

  res.json({ success: true, message: "Live score refresh broadcasted instantly" });
});

// ==========================================
// NOTIFIKASI ANTREAN SCORECARD RUNNER (Realtime Auto-Refresh)
// ==========================================
app.post(['/notify-queue', '/queue-updated'], (req, res) => {
  if (!isAuthorizedInternalOp(req)) {
    return res.status(403).json({ success: false, error: "Forbidden: Akses hanya diizinkan untuk internal server atau dengan PIN" });
  }

  const payload = req.body || {};
  logger.info(`[📦] QUEUE EVENT | Antrean diperbarui (Runner/API): ${payload.namaPeserta || payload.idPeserta || 'Scorecard'}`);

  // Broadcast ke seluruh admin, data-entry, dan viewer
  io.emit('queue_added', payload);
  io.emit('new_queue_item', payload);
  io.emit('queue_updated', payload);
  io.emit('livescore_updated', {
    kategori: payload.kategori,
    kategoriSlug: payload.kategoriSlug || payload.kategori,
    event: payload.eventSlug || payload.event || null,
  });

  res.json({ success: true, message: "Queue event broadcasted instantly" });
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
    logger.error('[DLQ] Error reading DLQ:', err);
    return [];
  }
};

const saveDLQ = (queue) => {
  fs.promises.writeFile(dlqFile, JSON.stringify(queue, null, 2), 'utf8').catch((err) => {
    logger.error('[DLQ] Error saving DLQ:', err);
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
  
  logger.info(`[DLQ] 📦 Tersimpan di DLQ: ${type}`);
  res.json({ success: true, data: newItem });
});

app.delete('/dlq/:id', (req, res) => {
  const { id } = req.params;
  const queue = getDLQ();
  const newQueue = queue.filter(q => q.id !== id);
  saveDLQ(newQueue);
  
  logger.info(`[DLQ] 🗑️ Dihapus dari DLQ: ${id}`);
  res.json({ success: true });
});

const PORT = 3002;
server.listen(PORT, () => {
  logger.info(`=======================================================`);
  logger.info(`🚀 SANGSAKALA SOCKET SERVER READY ON PORT ${PORT}`);
  logger.info(`📡 Memantau semua aktivitas real-time...`);
  logger.info(`=======================================================`);
});


// ==========================================
// AUTO RETRY DLQ (DEPRECATED & DISABLED)
// ==========================================
// Google Spreadsheet & GAS sudah 100% dipensiunkan.
// Seluruh sistem sekarang menggunakan PostgreSQL 16 + Bun Hono.
// Auto-retry DLQ dinonaktifkan permanen untuk efisiensi CPU dan RAM.



