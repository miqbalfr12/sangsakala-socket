# 🔌 ARCH: `sangsakala-socket` — Dokumen Arsitektur Internal

> **Status**: Aktif (Living Document)
> **Versi SemVer**: `v2.11.7`
> **Tanggal Dibuat**: 25 September 2026
> **Terakhir Diperbarui**: 21 Oktober 2026 (Gen-2 SSOT: Async 5-tier Socket Admin Guard, Fallback Selekcab State Done, Deprecate allowRunnerManualRambahan)
> **Penulis Analisis**: Senior Developer (AI Agent)
> **Scope**: HANYA `sangsakala-socket`. Sub-project lain diabaikan penuh.
> **Referensi Kode**: Seluruh analisis merujuk kode aktual yang dibaca dari filesystem.

---

## 📌 1. Gambaran Umum Service

`sangsakala-socket` adalah **Realtime Engine & Distributed Mutex Server** ekosistem Sangsakala. Service ini menjadi jantung komunikasi dua arah antara seluruh operator lapangan (runner, data-entry) dan seluruh display penonton (proyektor live score).

Service ini memiliki **dua peran ganda** yang penting:
1. **Realtime Signaling**: Meneruskan sinyal "ada data baru" dari backend (`sangsakala-api`) ke seluruh browser yang terhubung — tanpa polling.
2. **Distributed Mutex / Item Lock**: Mencegah dua operator data-entry mengerjakan item antrean foto yang sama secara bersamaan (*race condition prevention*).

### Stack Teknologi

| Komponen | Teknologi | Versi |
|:---|:---|:---|
| **Runtime** | Node.js | (lihat VPS: Node v22.23.2 via NVM) |
| **HTTP Framework** | Express.js | ^5.2.1 |
| **Realtime Engine** | Socket.io (Server) | ^4.8.3 |
| **CORS** | `cors` npm package | ^2.8.6 |
| **Redis Client**| `ioredis` | ^6.0.0 |
| **Persistence** | File JSON di disk (`state.json`, `dlq.json`) & Redis | — |

> [!NOTE]
> Database utama PostgreSQL di-handle oleh `sangsakala-api`. Service ini kini memanfaatkan **Redis** khusus untuk Distributed Mutex Lock (pencegah *race condition*). Sementara itu, state global turnamen tetap persisten ke **dua file JSON lokal** di disk VPS.

### Konfigurasi Environment

| Variable | Nilai Default | Fungsi |
|:---|:---|:---|
| `PORT` | `3002` (hardcoded di server.js) | Port listen service |
| `SOCKET_SECRET` | `'SANGSAKALA_SECRET'` | Secret untuk memvalidasi request dari `sangsakala-api` |
| `MASTER_PIN` | `'082026'` | PIN bypass darurat untuk trigger manual |

---

## 🗂️ 2. Struktur Folder & Tanggung Jawab File

```
sangsakala-socket/
├── server.js       # [SATU-SATUNYA FILE KODE] Seluruh logika server ada di sini (486 baris)
├── state.json      # [PERSISTENCE] State global turnamen per event — dibaca saat startup, ditulis saat ada perubahan
├── dlq.json        # [PERSISTENCE] Dead Letter Queue — arsip historis entry yang pernah gagal dikirim ke Google Sheets
├── package.json    # Dependensi: express, socket.io, cors
└── .gitignore      # Mengabaikan node_modules
```

> [!IMPORTANT]
> **Arsitektur Monofile**: Berbeda dengan `sangsakala-api` yang memiliki struktur modular, seluruh logika `sangsakala-socket` terkonsentrasi dalam **satu file tunggal `server.js`** (486 baris). Ini adalah pola yang valid untuk service dengan tanggung jawab yang terbatas dan terdefinisi jelas.

### Tanggung Jawab Setiap Blok dalam `server.js`

| Baris | Blok | Tanggung Jawab |
|:---|:---|:---|
| 1–18 | **Bootstrap** | Inisialisasi Express, HTTP server, Socket.io Server, CORS |
| 20–97 | **State Management** | `activeLocks` map, `state.json` load/save, `getEventState()`, `saveAllStates()` |
| 85–88 | **REST: GET /global-state** | Endpoint polling fallback untuk membaca state saat ini |
| 99–181 | **Socket.io Event Handlers** | Semua event WebSocket dua arah: connect, join_event, set_global_state, lock_item, unlock_item, disconnect, dll. |
| 183–304 | **Proxy Cache & Pre-warm** | [LEGACY] Cache proxy Google Sheets + debounced pre-warm logic |
| 306–373 | **REST: GET /proxy** | [LEGACY] Endpoint proxy ke Google Sheets API dengan caching 10 menit |
| 375–411 | **REST: POST /clear-cache** | **ENDPOINT UTAMA PRODUKSI** — trigger broadcast dari `sangsakala-api` |
| 413–467 | **Dead Letter Queue (DLQ)** | [LEGACY] CRUD DLQ berbasis file JSON |
| 469–475 | **Server Listen** | Jalankan server di port 3002 |
| 478–484 | **Auto Retry DLQ (DISABLED)** | Komentar berisi auto-retry yang sudah dinonaktifkan permanen |

---

## 🔄 3. Alur Proses & Keterkaitan Fungsi (Function Tracing)

### 3.1 Siklus Hidup Koneksi Client (Connection Lifecycle)

```mermaid
sequenceDiagram
    autonumber
    actor Client as Browser Client (Viewer/Operator)
    participant SIO as Socket.io Server (io)
    participant State as In-Memory State
    participant FS as state.json (Disk)

    Client->>SIO: WebSocket Handshake (query: ?event=selekcab-garut-2026)
    SIO->>SIO: socket.join(clientEvent) → masuk ke room event ini
    Note over SIO: clientEvent = query.event || DEFAULT_EVENT
    SIO->>State: getSimpleLocks() → { "queueId1": "Budi", ... }
    SIO->>State: getEventState(clientEvent) → { rambahan, tanding, aduan, ... }
    SIO-->>Client: emit('sync_locks', simpleLocks)
    SIO-->>Client: emit('sync_global_state', eventState)
    Note over Client: Client langsung mendapat state terkini saat baru connect

    Client->>SIO: on('join_event', newSlug) [opsional, jika ganti event]
    SIO->>SIO: socket.leave(clientEvent)
    SIO->>SIO: clientEvent = newSlug; socket.join(newSlug)
    SIO-->>Client: emit('sync_global_state', getEventState(newSlug))

    Client->>SIO: on('disconnect', reason)
    SIO->>SIO: Loop activeLocks: hapus semua lock milik socket.id ini
    SIO-->>All: emit('item_unlocked', { queueId }) [untuk setiap lock yang dilepas]
    Note over SIO: AUTO-UNLOCK — mencegah lock "zombie" saat browser crash/tutup
```

### 3.2 Alur Distributed Lock (Item Locking untuk Data-Entry) via Redis

Ini adalah mekanisme **mutual exclusion** yang mencegah dua operator mengerjakan antrean foto yang sama:

```mermaid
sequenceDiagram
    autonumber
    actor DE1 as Operator Data-Entry A (Socket: abc123)
    actor DE2 as Operator Data-Entry B (Socket: xyz789)
    participant SIO as sangsakala-socket
    participant Redis as Redis Server (In-Memory)

    DE1->>SIO: emit('lock_item', { queueId: "uuid-foto-123", panitiaName: "Budi" })
    SIO->>Redis: SETNX lock:uuid-foto-123 {panitiaName:"Budi", socketId:"abc123"}
    
    alt Redis merespons 1 (Lock Sukses - Pertama)
        SIO->>Redis: EXPIRE lock:uuid-foto-123 300 (TTL 5 Menit)
        SIO->>Redis: SADD sock_locks:abc123 uuid-foto-123
        SIO-->>All: emit('item_locked', { queueId: "uuid-foto-123", panitiaName: "Budi" })
        Note over DE2: DE2 menerima 'item_locked' → UI menonaktifkan tombol buka item ini
    else DE2 klik di milidetik bersamaan
        DE2->>SIO: emit('lock_item', { queueId: "uuid-foto-123" })
        SIO->>Redis: SETNX lock:uuid-foto-123 (Gagal)
        SIO-->>DE2: emit('lock_denied', { queueId: "uuid-foto-123" })
        Note over DE2: UI DE2 menampilkan error "Bounce-back" & menutup modal form
    end

    alt DE1 selesai input (normal)
        DE1->>SIO: emit('unlock_item', { queueId: "uuid-foto-123", panitiaName: "Budi" })
        SIO->>Redis: DEL lock:uuid-foto-123 & SREM sock_locks:abc123
        SIO-->>All: emit('item_unlocked', { queueId: "uuid-foto-123" })
    else DE1 disconnect mendadak (browser crash/tutup)
        SIO->>SIO: on('disconnect') handler terpicu
        SIO->>Redis: SMEMBERS sock_locks:abc123
        SIO->>Redis: Loop: DEL lock:uuid-foto-123 (berdasarkan member set)
        SIO->>Redis: DEL sock_locks:abc123
        SIO-->>All: emit('item_unlocked', { queueId: "uuid-foto-123" })
        Note over DE2: Lock otomatis dilepas!
    end
```

> [!IMPORTANT]
> **Redis Mutex System**: Alih-alih variabel objek memori (RAM), proses lock menggunakan **`ioredis`** dengan `SETNX` atomik. Sistem dilengkapi dengan **Auto-Expire (TTL)** untuk menjamin tidak ada "zombie lock" meskipun socket server down.

### 3.3 Alur Sinkronisasi Global State Turnamen

```mermaid
sequenceDiagram
    autonumber
    actor Admin as Admin/Komandan Lapangan (sangsakala-admin)
    participant SIO as sangsakala-socket
    participant State as In-Memory allStates (RAM)
    participant FS as state.json (Disk)
    actor AllClients as Semua Client Terhubung (Runner/DE/Viewer)

    Admin->>SIO: emit('set_global_state', { eventSlug: "selekcab-2026", rambahan: "Rambahan 3", tanding: true })
    SIO->>State: getEventState("selekcab-2026") → ambil/buat state event ini
    SIO->>State: Merge: evState.rambahan = "Rambahan 3", evState.tanding = true
    SIO->>FS: saveAllStates() [async, fs.promises.writeFile — non-blocking]
    SIO-->>AllClients: io.to("selekcab-2026").emit('global_state_changed', evState)
    SIO-->>AllClients: io.emit('global_state_changed', evState) [broadcast ke SEMUA, termasuk di luar room]
    Note over AllClients: Runner secara otomatis update label rambahan aktif di UI mereka
    Note over AllClients: Data-entry secara otomatis sinkron dengan rambahan yang sedang berlangsung
```

> [!NOTE]
> **Double-Broadcast Pattern**: Pada baris 128–129, server melakukan dua broadcast:
> 1. `io.to(targetEvent).emit(...)` — ke room event spesifik
> 2. `io.emit(...)` — ke **semua** client terhubung (tanpa filter room)
>
> Ini memastikan client yang belum bergabung ke room event yang benar tetap mendapat update. Trade-off: client dari event lain juga menerima event ini dan harus mengabaikannya di sisi frontend.

**Struktur `state.json` (persisten ke disk):**

```json
{
  "events": {
    "indonesia-horsebow-competition-2026": {
      "rambahan": "Rambahan 1",
      "tanding": "done",
      "aduan": "done",
      "upp": "done",
      "sertifikat": "done",
      "allowRunnerManualRambahan": false
    },
    "scoring-day-selekcab-garut-2026": {
      "rambahan": "Selesai",
      "tanding": "done",
      "aduan": "done",
      "upp": "done",
      "sertifikat": "done",
      "allowRunnerManualRambahan": false
    }
  }
}
```

- `rambahan`: Label rambahan aktif event
- `tanding`, `aduan`, `upp`, `sertifikat`: Status timeline acara — `"pending"`, `"loading"`, atau `"done"`
- `allowRunnerManualRambahan`: **[DEPRECATED / RETIRED]** Properti legacy dipertahankan di file JSON untuk backward-compatibility, namun sudah tidak lagi digunakan atau ditampilkan di antarmuka Controller/Runner manapun.

### 3.4 Mekanisme Keamanan Otorisasi Admin Socket 5-Lapis (Async `isSocketAdmin`)

Untuk mencegah modifikasi `state.json` atau broadcast notifikasi oleh pihak tidak berwenang, seluruh event mutasi (`set_global_state`, `send_push_notification`, `force_logout_all`) diproteksi oleh fungsi `async isSocketAdmin(socket, payload)`:
1. **Tier 1 (Master PIN)**: Mengecek `MASTER_PIN` (`082026`) di payload/auth.
2. **Tier 2 (Internal Secret)**: Mengecek `SOCKET_SECRET` (`SANGSAKALA_SECRET`).
3. **Tier 3 (JWT Signature)**: Verifikasi kriptografis token JWT HMAC-SHA256 bawaan `sangsakala-admin` / panitia.
4. **Tier 4 (Localhost Bypass)**: Bypass untuk request internal cluster dari IP `127.0.0.1`, `::1`, atau `localhost`.
5. **Tier 5 (Local API Validation & In-Memory Cache)**: Validasi remote fallback ke `POST http://127.0.0.1:4000/auth/login` dengan cache in-memory 5 menit agar tidak membebani database auth.

### 3.5 Alur Trigger Live Score Refresh (Dari `sangsakala-api`)

Ini adalah alur **paling kritis** dalam pipeline live-scoring. Dipicu setiap kali ada skor baru disimpan di database:

```mermaid
sequenceDiagram
    autonumber
    participant API as sangsakala-api (Bun/Hono)
    participant SIO as sangsakala-socket (Express/Socket.io)
    participant Auth as isAuthorizedInternalOp()
    actor Viewers as Semua Display Penonton (Proyektor/HP)

    API-)SIO: POST /clear-cache (fire-and-forget)
    Note over API: Header: x-socket-secret: "SANGSAKALA_SECRET"
    Note over API: Body: { "kategori": "u9-pa" }
    Note over API,SIO: API tidak await response — kegagalan socket tidak menggagalkan API response

    SIO->>Auth: isAuthorizedInternalOp(req)
    Auth->>Auth: Cek 1: req.headers['x-socket-secret'] === env.SOCKET_SECRET?
    Note over Auth: ✅ Match → authorized = true
    Auth-->>SIO: true

    SIO-->>Viewers: io.emit('livescore_updated', { kategori: "u9-pa" }) ← INSTAN!
    SIO-->>Viewers: io.emit('stages_updated', { kategori: "u9-pa" })

    SIO-->>API: 200 { success: true, message: "Live score refresh broadcasted instantly" }

    Viewers->>API: GET /scores/viewer/u9-pa (setelah terima 'livescore_updated')
    Note over Viewers: Viewer tarik data skor terbaru langsung dari sangsakala-api/PostgreSQL
```

**Tiga lapisan otorisasi di `isAuthorizedInternalOp()`:**

```javascript
const isAuthorizedInternalOp = (req) => {
  // Layer 1: Server-to-Server secret header (path utama dari sangsakala-api)
  const secret = req.headers['x-socket-secret'];
  if (secret && secret === (process.env.SOCKET_SECRET || 'SANGSAKALA_SECRET')) return true;

  // Layer 2: Master PIN via header x-pin atau body.pin (bypass darurat manual)
  const pin = req.headers['x-pin'] || (req.body && req.body.pin);
  if (pin && (pin === (process.env.MASTER_PIN || '082026') || pin === '082026')) return true;

  // Layer 3: Koneksi loopback murni tanpa reverse proxy header
  // (request langsung ke localhost:3002 dari dalam VPS)
  const forwarded = req.headers['x-forwarded-for'];
  const remoteIp = req.socket.remoteAddress || '';
  if (!forwarded && (remoteIp.includes('127.0.0.1') || remoteIp.includes('::1'))) return true;

  return false; // → HTTP 403
};
```

---

## 💾 4. State Management & Logika Khusus

### 4.1 Tiga Lapisan State

```
┌─────────────────────────────────────────────────────────────────┐
│ LAPISAN 1: In-Memory Pure (Hilang saat restart)                 │
│ const activeLocks = {}  ← Distributed Mutex per queueId         │
│ let allStates = loadAllStates()  ← Dimuat dari disk saat boot   │
└─────────────────────────────────────────────────────────────────┘
                          │
                          ▼ disinkronkan saat ada perubahan
┌─────────────────────────────────────────────────────────────────┐
│ LAPISAN 2: File JSON di Disk (Persisten lintas restart)         │
│ state.json  ← Global state turnamen per event                   │
│ dlq.json    ← Dead letter queue (arsip historis GSheets error)  │
└─────────────────────────────────────────────────────────────────┘
                          │
                          │ TIDAK ADA
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│ LAPISAN 3: Database / Redis                                      │
│ ← TIDAK DIGUNAKAN oleh sangsakala-socket                        │
│ Socket server ini sepenuhnya stateless dari sisi DB.            │
│ Source of truth data turnamen ada di sangsakala-api + PostgreSQL │
└─────────────────────────────────────────────────────────────────┘
```

### 4.2 Distributed Lock (`activeLocks`) — Analisis Mendalam

**Struktur data:**
```javascript
// Keyed by queueId (UUID item antrean)
const activeLocks = {
  "550e8400-e29b-41d4-a716-446655440000": {
    panitiaName: "Budi",   // Nama operator yang mengklaim lock
    socketId: "abc123xyz"  // Socket ID untuk auto-unlock saat disconnect
  }
};
```

**Tiga jalur pelepasan lock:**

| Jalur | Trigger | Handler |
|:---|:---|:---|
| **Normal Release** | Operator submit skor lalu server panggil `emit('unlock_item')` | `socket.on('unlock_item', ...)` → `delete activeLocks[queueId]` |
| **Queue Completed** | Event `queue_completed` menerima notifikasi selesai | `socket.on('queue_completed', ...)` → `delete activeLocks[queueId]` |
| **Auto-Unlock (Crash)** | Browser ditutup/crash → Socket disconnect | `socket.on('disconnect', ...)` → loop hapus semua lock milik `socket.id` |

**Pola Auto-Unlock saat Disconnect:**
```javascript
socket.on('disconnect', (reason) => {
  // Cari dan hapus SEMUA lock yang dimiliki socket yang baru disconnect
  for (const [queueId, lock] of Object.entries(activeLocks)) {
    if (lock.socketId === socket.id) {           // ← Kunci: match by socketId
      delete activeLocks[queueId];
      io.emit('item_unlocked', { queueId });    // ← Beritahu semua client
    }
  }
});
```

> [!IMPORTANT]
> Skenario race condition yang **masih ada**: Jika dua operator mengklaim lock pada antrean yang sama dalam milidetik yang sama (sebelum event `item_locked` sampai ke keduanya), keduanya bisa melihat item sebagai "bebas". Lock terakhir yang tiba akan menimpa lock pertama (`activeLocks[queueId] = ...`). Dalam praktik turnamen ini sangat jarang terjadi karena operator human tidak mungkin klik tombol dalam interval sub-millisecond.

### 4.3 Debounced Cache Refresh — Logika Concurrency

Logika ini (blok `scheduleRefresh` + `runPreWarm`) adalah mekanisme **debounce + mutual exclusion** untuk menangani situasi banyak operator submit skor bersamaan:

```mermaid
flowchart TD
    A["queue_completed event\n(atau POST /clear-cache)"] --> B["scheduleRefresh(kategori)"]
    B --> C{"refreshDebounceTimer\nada?"}
    C -- Ya --> D["clearTimeout(timer)\nReset! 'Timer di-reset...'"]
    D --> E["Set timer baru 3000ms"]
    C -- Tidak --> E

    E --> F["Setelah 3000ms idle..."]
    F --> G{"isPreWarming === true?"}
    G -- Ya --> H["needsAnotherWarm = true\nReturn — tunggu giliran"]
    G -- Tidak --> I["runPreWarm()"]

    I --> J["isPreWarming = true"]
    J --> K["Kumpulkan URL dari memoryCache\nyang cocok dengan pendingSheetIds"]
    K --> L{"urlsToRefresh\nada?"}
    L -- Tidak --> M["Log skip\nio.emit('livescore_updated') tetap dipanggil?\nTidak! Langsung return"]
    L -- Ya --> N["Loop: fetch tiap URL\n3x retry, 500ms delay antar URL"]
    N --> O["Update memoryCache[url]"]
    O --> P["io.emit('livescore_updated')"]

    P --> Q["isPreWarming = false"]
    Q --> R{"needsAnotherWarm?"}
    R -- Ya --> S["scheduleRefresh() ulang"]
    R -- Tidak --> T["Selesai"]
```

> [!NOTE]
> **Catatan Penting Tentang Legacy Code**: Blok `scheduleRefresh()`/`runPreWarm()` adalah warisan dari era Google Sheets. Dalam skenario **PostgreSQL murni saat ini**:
> - `pendingSheetIdsToWarm` mungkin diisi dengan sheet ID dari `KUMPULAN_SHEET`, tapi `memoryCache` kosong (tidak ada URL yang pernah di-proxy).
> - `urlsToRefresh.length` akan selalu `0` karena tidak ada URL yang match.
> - `runPreWarm()` akan langsung `return` tanpa melakukan fetch apapun.
> - Broadcast `livescore_updated` dari `POST /clear-cache` **sudah terjadi sebelum** `scheduleRefresh()` dipanggil, jadi tidak ada delay untuk penonton.
>
> **Kesimpulan**: Fungsi ini aman diabaikan dari perspektif fungsional, tapi membebani CPU log yang tidak perlu setiap kali ada skor masuk.

**Tiga variabel state debounce:**

| Variabel | Tipe | Fungsi |
|:---|:---|:---|
| `refreshDebounceTimer` | `NodeJS.Timeout \| null` | Handle timeout debounce 3 detik |
| `isPreWarming` | `boolean` | Mutex flag: mencegah dua `runPreWarm()` berjalan bersamaan |
| `needsAnotherWarm` | `boolean` | Flag "ada request masuk saat pre-warm sedang jalan" |
| `pendingSheetIdsToWarm` | `Set<string>` | Kumpulan sheet ID yang perlu di-refresh |

### 4.4 Global State Persistence Pattern

**Siklus hidup `state.json`:**

```
Server Startup
    ↓
loadAllStates()
    → fs.readFileSync(stateFile)  ← sinkron (blocking, hanya di startup)
    → JSON.parse()
    → Migrasi format lama jika perlu (flat → per-event structure)
    ↓
allStates = { events: { ... } }  ← Live di RAM
    ↓
[Setiap perubahan via set_global_state event]
    ↓
saveAllStates()
    → fs.promises.writeFile()  ← ASYNC (non-blocking)
    → Error handling via .catch()
```

**Pola Migrasi Format:**

```javascript
// Jika state.json lama (format flat, sebelum multi-event):
// { "rambahan": "R1", "tanding": false, ... }
// Dimigrasi ke format baru:
// { "events": { "indonesia-horsebow-competition-2026": { ... }, "selekcab": defaultState } }
if (parsed.events) return parsed;          // ← Format baru: langsung pakai
return {                                   // ← Format lama: migrate
  events: {
    [DEFAULT_EVENT]: parsed,
    'scoring-day-selekcab-garut-2026': defaultEventState()
  }
};
```

### 4.5 Dead Letter Queue (DLQ) — Status & Analisis

File [`dlq.json`](file:///d:/Baelz/Unduhan/Fespati%20Stuff/Sangsakala/sangsakala-socket/dlq.json) berisi 3 entri historis dari **era Google Sheets**, semua bertipe `input-score` dengan `errorMsg: "Server Google sedang sibuk atau menolak permintaan (Rate Limit)."`. File ini merupakan **arsip dead code** — tidak ada kode aktif yang menulis ke DLQ dari sistem PostgreSQL saat ini.

```javascript
// Endpoint CRUD DLQ masih ada tapi tidak dipanggil oleh sistem manapun:
app.get('/dlq', ...)    // ← Baca DLQ (butuh isAuthorizedInternalOp)
app.post('/dlq', ...)   // ← Tambah item ke DLQ
app.delete('/dlq/:id')  // ← Hapus item dari DLQ

// Auto-retry DLQ loop yang dulu ada: DINONAKTIFKAN PERMANEN (baris 479-484)
// "Google Spreadsheet & GAS sudah 100% dipensiunkan."
```

---

## 📡 5. Peta Interaksi Antar Layer

```mermaid
flowchart LR
    subgraph Inbound["📥 Inbound (Menerima)"]
        A1["sangsakala-api\nPOST /clear-cache\n(x-socket-secret)"]
        A2["score-viewer BFF\nPOST /clear-cache\n(x-pin via Next.js API route)"]
        A3["sangsakala-admin\nWebSocket: set_global_state\nWebSocket: send_push_notification\nWebSocket: force_logout_all"]
        A4["score-viewer Operator\nWebSocket: lock_item\nWebSocket: unlock_item\nWebSocket: queue_completed\nWebSocket: new_queue_item"]
        A5["score-viewer Viewer\nWebSocket: connect\nWebSocket: join_event"]
    end

    subgraph Socket["⚡ sangsakala-socket\n(Port 3002)"]
        B1["HTTP REST Layer\n(Express)"]
        B2["WebSocket Layer\n(Socket.io)"]
        B3["In-Memory State\nactiveLocks\nallStates\nmemoryCache"]
        B4["File Persistence\nstate.json\ndlq.json"]
    end

    subgraph Outbound["📤 Outbound (Mengirim)"]
        C1["Broadcast: livescore_updated\n→ score-viewer display"]
        C2["Broadcast: stages_updated\n→ score-viewer display"]
        C3["Broadcast: global_state_changed\n→ semua client"]
        C4["Broadcast: item_locked / item_unlocked\n→ semua data-entry"]
        C5["Broadcast: push_notification\n→ semua tablet panitia"]
        C6["Broadcast: force_logout\n→ semua panitia"]
        C7["Broadcast: queue_added\n→ semua data-entry"]
    end

    A1 --> B1
    A2 --> B1
    A3 --> B2
    A4 --> B2
    A5 --> B2

    B1 <--> B3
    B2 <--> B3
    B3 <-.-> B4

    B1 --> C1
    B1 --> C2
    B2 --> C3
    B2 --> C4
    B2 --> C5
    B2 --> C6
    B2 --> C7
```

### Tabel Lengkap Semua Event Socket.io

#### Events yang Diterima (Server Listening)

| Event | Dari Client | Payload | Aksi Server |
|:---|:---|:---|:---|
| `join_event` | Semua client | `slug: string` | `socket.leave(old)`, `socket.join(new)`, emit `sync_global_state` |
| `set_global_state` | Admin/Controller | `{ eventSlug?, rambahan?, tanding?, aduan?, upp?, sertifikat?, allowRunnerManualRambahan? }` | Update `allStates`, save ke disk, broadcast `global_state_changed` |
| `force_logout_all` | Admin | `(none)` | `io.emit('force_logout')` ke semua client |
| `send_push_notification` | Admin | `{ title, body }` | `io.emit('push_notification', { title, body })` |
| `lock_item` | Data-Entry | `{ queueId, panitiaName }` | `activeLocks[queueId] = {panitiaName, socketId}`, `io.emit('item_locked')` |
| `unlock_item` | Data-Entry | `{ queueId, panitiaName }` | `delete activeLocks[queueId]`, `io.emit('item_unlocked')` |
| `new_queue_item` | Runner/Score-Viewer | `item object` | `io.emit('queue_added', item)` |
| `queue_completed` | Data-Entry | `{ queueId, panitiaName, kategori }` | Delete lock, `io.emit('item_completed')`, `scheduleRefresh(kategori)` |
| `disconnect` | (Auto Socket) | `reason: string` | Auto-unlock semua lock milik socket ini |

#### Events yang Dipancarkan (Server Emitting)

| Event | Dipancarkan Ke | Trigger | Payload |
|:---|:---|:---|:---|
| `sync_locks` | Socket baru saja connect | Saat connect | `{ [queueId]: panitiaName }` — state kunci saat ini |
| `sync_global_state` | Socket baru saja connect | Saat connect / join_event | `{ rambahan, tanding, aduan, ... }` |
| `global_state_changed` | `io.to(room)` + `io.emit` | `set_global_state` event | State event yang baru diperbarui |
| `item_locked` | `io.emit` (broadcast) | `lock_item` event | `{ queueId, panitiaName }` |
| `item_unlocked` | `io.emit` (broadcast) | `unlock_item`, `disconnect`, `queue_completed` | `{ queueId }` |
| `item_completed` | `io.emit` (broadcast) | `queue_completed` event | `{ queueId, panitiaName, ... }` |
| `queue_added` | `io.emit` (broadcast) | `new_queue_item` event | Item antrean baru |
| `livescore_updated` | `io.emit` (broadcast) | `POST /clear-cache` atau `runPreWarm()` | `{ kategori? }` |
| `stages_updated` | `io.emit` (broadcast) | `POST /clear-cache` | `{ kategori? }` |
| `push_notification` | `io.emit` (broadcast) | `send_push_notification` event | `{ title, body }` |
| `force_logout` | `io.emit` (broadcast) | `force_logout_all` event | `(none)` |

---

## ⚠️ 6. Catatan Teknis & Temuan Analisis

### 6.1 Legacy Code yang Masih Hidup (Technical Debt)

| Item | Lokasi | Status | Dampak |
|:---|:---|:---|:---|
| `KUMPULAN_SHEET` map | Baris 195–206 | **Dead code** — tidak ada caller yang mengisi `memoryCache` dengan URL ini | Tidak ada dampak fungsional |
| `memoryCache` + `/proxy` endpoint | Baris 186, 309–373 | **Legacy Google Sheets proxy** — tidak digunakan produksi | Endpoint masih aktif tapi tidak ada caller |
| `scheduleRefresh()` + `runPreWarm()` | Baris 213–303 | **Partially dead** — dipanggil tapi `urlsToRefresh` selalu kosong | CPU dan memory overhead log yang tidak perlu |
| `dlq.json` + `/dlq` CRUD | Baris 413–467 | **Arsip historis** — tidak ada yang menulis ke DLQ dari sistem baru | 3 item lama tersisa di file |
| `DLQ Auto-Retry` | Baris 479–484 | **Dinonaktifkan permanen** dengan komentar jelas | Tidak ada dampak |

### 6.2 Potensi Masalah Produksi

1. **Broadcast `global_state_changed` ke seluruh room (io.emit)**: Baris 129 memancarkan event ke **semua** client dari semua event, bukan hanya ke `io.to(targetEvent)`. Client dari event berbeda menerima event yang tidak relevan dan harus memfilter di sisi frontend. Ini berpotensi memicu re-render yang tidak perlu pada event yang tidak terkait.

2. **Race condition minimal pada `activeLocks`**: Baca-tulis `activeLocks` (plain JavaScript object) terjadi di event loop tunggal Node.js, sehingga tidak ada akses concurrent sejati — ini aman. Node.js event loop adalah single-threaded.

3. **`state.json` tulis async tanpa konfirmasi**: `saveAllStates()` menggunakan `fs.promises.writeFile().catch()`. Jika server crash tepat setelah update state tapi sebelum write selesai, perubahan terakhir bisa hilang. Dalam praktik turnamen ini sangat jarang terjadi.

4. **Port hardcoded `3002`**: Baris 469 `const PORT = 3002` — tidak membaca dari `process.env.PORT`. Berbeda dengan dokumentasi `ecosystem.config.cjs` yang menset `PORT: 3002` via env. Ini tidak masalah karena nilainya sama, tapi ideally membaca dari env.

### 6.3 Aset yang Harus Dipertahankan

| Komponen | Alasan Dipertahankan |
|:---|:---|
| `activeLocks` object + disconnect auto-unlock | Core fungsi mutex. Tidak boleh dihapus. |
| `POST /clear-cache` + `isAuthorizedInternalOp()` | Satu-satunya jalur trigger broadcast live score ke viewer. |
| `io.on('connection')` lifecycle handlers | Core realtime: `join_event`, `set_global_state`, `lock_item`, `unlock_item`, `disconnect`. |
| `state.json` persistence | Menjaga state rambahan/tahapan tidak hilang saat server restart. |

---

## 🏗️ 7. Diagram Arsitektur Keseluruhan

```mermaid
flowchart TD
    subgraph SocketServer["⚡ sangsakala-socket (Port 3002)"]
        subgraph ExpressHTTP["Express HTTP Layer"]
            EP1["GET /global-state\n(fallback polling state)"]
            EP2["POST /clear-cache\n(trigger dari API)\n[isAuthorizedInternalOp]"]
            EP3["GET /proxy\n[LEGACY: Google Sheets]"]
            EP4["GET|POST|DELETE /dlq\n[LEGACY: Dead Letter Queue]"]
        end

        subgraph SocketIO["Socket.io WebSocket Layer"]
            EV1["on: connect\n→ join room, sync_locks, sync_global_state"]
            EV2["on: join_event\n→ switch room"]
            EV3["on: set_global_state\n→ update + persist + broadcast"]
            EV4["on: lock_item / unlock_item\n→ mutex CRUD"]
            EV5["on: new_queue_item\n→ relay ke semua DE"]
            EV6["on: queue_completed\n→ release lock + schedule refresh"]
            EV7["on: disconnect\n→ auto-release semua lock milik socket ini"]
            EV8["on: send_push_notification\n→ blast modal darurat"]
            EV9["on: force_logout_all\n→ kick semua panitia"]
        end

        subgraph InMemory["In-Memory State (RAM)"]
            M1["activeLocks {}\n(Distributed Mutex)"]
            M2["allStates {events:{}}\n(Global Tournament State)"]
            M3["memoryCache {}\n(Legacy GSheets Proxy Cache)"]
            M4["Debounce State:\nrefreshDebounceTimer\nisPreWarming\nneedsAnotherWarm\npendingSheetIdsToWarm"]
        end

        subgraph DiskPersistence["File Persistence (Disk)"]
            F1["state.json\n(Multi-event global state)"]
            F2["dlq.json\n(Legacy DLQ archive)"]
        end
    end

    EV3 --> M2
    M2 -.->|async write| F1
    M2 -.->|load at startup| F1
    EV4 --> M1
    EV7 --> M1
    EP2 -->|io.emit| All["📺 Semua Browser\n(Viewer + Operator)"]
    EP2 --> M4
    EV6 --> M4
    M4 -.->|3s debounce| M3
    M3 -.->|Legacy GSheets fetch| GAS["🚫 Google Sheets\n(Tidak aktif)"]

    API["sangsakala-api"] -->|POST /clear-cache\nx-socket-secret| EP2
    BFF["score-viewer BFF\n(Next.js Route)"] -->|POST /clear-cache\nx-pin| EP2
    AdminClient["sangsakala-admin"] <-->|WebSocket| EV3
    OperatorClient["score-viewer Operator"] <-->|WebSocket| EV4
    ViewerClient["score-viewer Display"] <-->|WebSocket| EV1
```

---

*Dokumen ini dihasilkan dari analisis kode sumber aktual `sangsakala-socket/server.js` (486 baris) pada 25 September 2026.*
