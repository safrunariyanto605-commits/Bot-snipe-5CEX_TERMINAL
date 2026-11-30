// ==========================================
// ROBOT 5-BURSA SPOT - SNIPER 1.2 DETIK - 10 SLOT (5 BURSA x 2 SLOT)
// Bursa: BINANCE, OKX, BYBIT, MEXC, BINGX
// Spot Only | 5 Bursa x 2 Slot (30 USDT / Slot) | Modal Berputar Otomatis
// TP: 1000% (50%) -> 5000% (50% sisa) -> 10000% (100% sisa) | No SL
// Server HTTP /api/state, /api/config & GET / (index.html) di PORT 8080
// ==========================================

require('dotenv').config();
const ccxt = require('ccxt');
const WebSocket = require('ws');
const http = require('http');
const fs = require('fs');
const path = require('path');

const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const HTTP_PORT = Number(process.env.PORT || 8080);
const API_TOKEN = process.env.API_TOKEN || '';

// --- KUNCI FITUR & KONFIGURASI UTAMA (LOCKED) ---
const LOCKED_CONFIG = Object.freeze({
  EXCHANGES: Object.freeze(['binance', 'okx', 'bybit', 'mexc', 'bingx']),
  SLOTS_PER_EXCHANGE: 2,
  MODAL_PER_SLOT_USDT: 30,
  TP1: 10,    // 1000% - 50% dari total beli
  TP2: 50,    // 5000% - 50% dari sisa setelah TP1
  TP3: 100,   // 10000% - 100% dari sisa setelah TP2
  MARKET_POLL_MS: 10000,
  TICKER_POLL_MS: 1000,
  SALDO_POLL_MS: 15000,
  CEK_SLOT_MS: 15000,
  CANDLE_INTERVAL_MS: 60000,
  MAX_CANDLES: 45,
  TIMEOUT_POOL_MS: 700,
  TARGET_DETIK: 1.2,
  DEV_ID_LIMIT: 100,
  MAX_LOGS: 100,
  CORE_RULES_LOCKED: true,
});

const SLOTS_PER_EXCHANGE = LOCKED_CONFIG.SLOTS_PER_EXCHANGE;
const MAX_SLOT = LOCKED_CONFIG.EXCHANGES.length * SLOTS_PER_EXCHANGE;
const MODAL_PER_SLOT_USDT = LOCKED_CONFIG.MODAL_PER_SLOT_USDT;
const TP1 = LOCKED_CONFIG.TP1;
const TP2 = LOCKED_CONFIG.TP2;
const TP3 = LOCKED_CONFIG.TP3;
const MARKET_POLL_MS = LOCKED_CONFIG.MARKET_POLL_MS;
const CEK_SLOT_MS = LOCKED_CONFIG.CEK_SLOT_MS;
const TIMEOUT_POOL_MS = LOCKED_CONFIG.TIMEOUT_POOL_MS;
const TARGET_DETIK = LOCKED_CONFIG.TARGET_DETIK;
const DEV_ID_LIMIT = LOCKED_CONFIG.DEV_ID_LIMIT;

const FILE_SUDAH_DIBELI = path.join(__dirname, 'udah_dibeli_5cex.json');
const FILE_SLOT = path.join(__dirname, 'slot_5cex_spot.json');
const FILE_CA_IDS = path.join(__dirname, 'sniper_ca_ids.json');
const FILE_DEV_IDS = path.join(__dirname, 'sniper_wallet_dev_100.json');
const FILE_SNIPER_CONFIG = path.join(__dirname, 'sniper_config.json');
const FILE_HISTORY = path.join(__dirname, 'history.json');
const FILE_INDEX_HTML = path.join(__dirname, 'index.html');

const startedAt = Date.now();
const logsBuffer = [];

function pushLog(exchange, line) {
  const exTag = String(exchange || 'SYSTEM').toUpperCase();
  const msg = String(line ?? '');
  console.log(`[${exTag}] ${msg}`);
  logsBuffer.unshift({
    exchange: exTag,
    line: msg,
    ts: Date.now(),
  });
  if (logsBuffer.length > LOCKED_CONFIG.MAX_LOGS) {
    logsBuffer.length = LOCKED_CONFIG.MAX_LOGS;
  }
}

function buatSlotKosong(nomor) {
  return {
    slotId: nomor,
    status: 'kosong', // 'kosong' | 'aktif'
    symbol: null,
    hargaBeli: 0,
    jumlahTerbeli: 0,
    modalUSDT: MODAL_PER_SLOT_USDT,
    tpOrders: [],
    realizedPnlLama: 0,
    tpGagal: false,
    waktuBeli: null,
    kecepatanDetik: null,
  };
}

function buatStrukturSlotsAwal() {
  const obj = {};
  for (const exId of LOCKED_CONFIG.EXCHANGES) {
    obj[exId] = Array.from({ length: SLOTS_PER_EXCHANGE }, (_, idx) => buatSlotKosong(idx + 1));
  }
  return obj;
}

function muatSudahDibeli() {
  try {
    if (!fs.existsSync(FILE_SUDAH_DIBELI)) return new Set();
    const raw = JSON.parse(fs.readFileSync(FILE_SUDAH_DIBELI, 'utf8'));
    return new Set(Array.isArray(raw) ? raw : []);
  } catch (e) {
    pushLog('STATE', `Gagal baca riwayat beli 5-CEX: ${e.message}`);
    return new Set();
  }
}

function simpanSudahDibeli(setData) {
  try {
    fs.writeFileSync(FILE_SUDAH_DIBELI, JSON.stringify([...setData], null, 2));
  } catch (e) {
    pushLog('STATE', `Gagal simpan riwayat beli 5-CEX: ${e.message}`);
  }
}

function resetSudahDibeli() {
  udahDibeli.clear();
  try {
    if (fs.existsSync(FILE_SUDAH_DIBELI)) {
      fs.unlinkSync(FILE_SUDAH_DIBELI);
    }
  } catch (e) {
    pushLog('STATE', `Gagal hapus file udah_dibeli_5cex.json: ${e.message}`);
  }
  pushLog('SYSTEM', 'Daftar udah_dibeli_5cex telah di-RESET.');
}

function muatSlotsPerBursa() {
  const defMap = buatStrukturSlotsAwal();
  try {
    if (!fs.existsSync(FILE_SLOT)) return defMap;
    const raw = JSON.parse(fs.readFileSync(FILE_SLOT, 'utf8'));
    if (!raw || typeof raw !== 'object') return defMap;

    for (const exId of LOCKED_CONFIG.EXCHANGES) {
      const list = Array.isArray(raw[exId]) ? raw[exId] : [];
      defMap[exId] = Array.from({ length: SLOTS_PER_EXCHANGE }, (_, idx) => {
        const saved = list.find((s) => s && Number(s.slotId) === idx + 1) || list[idx];
        if (!saved || saved.status !== 'aktif') return buatSlotKosong(idx + 1);
        return {
          slotId: idx + 1,
          status: 'aktif',
          symbol: saved.symbol || null,
          hargaBeli: Number(saved.hargaBeli || 0),
          jumlahTerbeli: Number(saved.jumlahTerbeli || 0),
          modalUSDT: Number(saved.modalUSDT || MODAL_PER_SLOT_USDT),
          tpOrders: Array.isArray(saved.tpOrders) ? saved.tpOrders : [],
          realizedPnlLama: Number(saved.realizedPnlLama || 0),
          tpGagal: Boolean(saved.tpGagal),
          waktuBeli: saved.waktuBeli || null,
          kecepatanDetik: saved.kecepatanDetik != null ? Number(saved.kecepatanDetik) : null,
        };
      });
    }
    return defMap;
  } catch (e) {
    pushLog('SLOT', `Gagal baca file slot 5-CEX, pakai default: ${e.message}`);
    return defMap;
  }
}

function simpanSlotsPerBursa(slotsMap) {
  try {
    fs.writeFileSync(FILE_SLOT, JSON.stringify(slotsMap, null, 2));
  } catch (e) {
    pushLog('SLOT', `Gagal simpan file slot 5-CEX: ${e.message}`);
  }
}

function muatHistory() {
  try {
    if (!fs.existsSync(FILE_HISTORY)) return [];
    const raw = JSON.parse(fs.readFileSync(FILE_HISTORY, 'utf8'));
    if (!Array.isArray(raw)) return [];
    return raw.map((item) => ({
      ...item,
      type: item.type === 'TP' || item.type === 'BELI'
        ? item.type
        : String(item.jualHold || '').toUpperCase().startsWith('TP') || String(item.jualHold || '').toUpperCase().startsWith('JUAL')
        ? 'TP'
        : 'BELI',
    }));
  } catch (_) {
    return [];
  }
}

function simpanHistory(list) {
  try {
    fs.writeFileSync(FILE_HISTORY, JSON.stringify(list.slice(-500), null, 2));
  } catch (e) {
    pushLog('HISTORY', `Gagal simpan history.json: ${e.message}`);
  }
}

function catatHistoryEntry(entry) {
  const item = {
    id: `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
    type: entry.type === 'TP' ? 'TP' : 'BELI',
    exchange: String(entry.exchange || 'BINANCE').toUpperCase(),
    pair: entry.pair || '-',
    beliHarga: entry.beliHarga ?? '-',
    jualHold: entry.jualHold || 'HOLD',
    untungRugi: Number(entry.untungRugi || 0),
    kecepatanDetik: entry.kecepatanDetik != null ? Number(entry.kecepatanDetik) : null,
    timestamp: entry.timestamp || Date.now(),
  };
  historyList.push(item);
  simpanHistory(historyList);
  return item;
}

// --- SNIPER CA (LIST DINAMIS + BARIS KOSONG DI BAWAH + SAVE MENJADI SATU) ---
function isValidCaEntry(rawEntry) {
  const s = String(rawEntry || '').trim();
  if (!s) return false;
  const parts = s.split(':');
  const addr = parts.length > 1 ? parts.slice(1).join(':').trim() : s;
  const isEvm = /^0x[a-fA-F0-9]{40}$/.test(addr);
  const isSol = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(addr);
  return isEvm || isSol;
}

function muatCaIds() {
  try {
    if (!fs.existsSync(FILE_CA_IDS)) return [];
    const raw = JSON.parse(fs.readFileSync(FILE_CA_IDS, 'utf8'));
    if (!Array.isArray(raw)) return [];
    return raw.map((x) => String(x || '').trim()).filter(isValidCaEntry);
  } catch (_) {
    return [];
  }
}

function simpanCaIds(listInput) {
  const merged = (Array.isArray(listInput) ? listInput : [])
    .map((x) => String(x || '').trim())
    .filter(isValidCaEntry);
  try {
    fs.writeFileSync(FILE_CA_IDS, JSON.stringify(merged, null, 2));
  } catch (e) {
    pushLog('SNIPER-CA', `Gagal simpan CA IDs: ${e.message}`);
  }
  return merged;
}

// --- KONFIGURASI SNIPER PERSISTEN (DEV FILTER) ---
function muatSniperConfig() {
  try {
    if (!fs.existsSync(FILE_SNIPER_CONFIG)) return { devFilterEnabled: false };
    const raw = JSON.parse(fs.readFileSync(FILE_SNIPER_CONFIG, 'utf8'));
    return {
      devFilterEnabled: Boolean(raw && raw.devFilterEnabled === true),
    };
  } catch (e) {
    pushLog('CONFIG', `Gagal baca sniper_config.json: ${e.message}`);
    return { devFilterEnabled: false };
  }
}

function simpanSniperConfig(cfg) {
  try {
    const payload = {
      devFilterEnabled: Boolean(cfg && cfg.devFilterEnabled === true),
      updatedAt: new Date().toISOString(),
    };
    fs.writeFileSync(FILE_SNIPER_CONFIG, JSON.stringify(payload, null, 2));
  } catch (e) {
    pushLog('CONFIG', `Gagal simpan sniper_config.json: ${e.message}`);
  }
}

// --- SNIPER WALLET DEV / BLUNDE (100 ID, TERSEMBUNYI SAMPAI KLIK ID) ---
let sniperWalletDevTersembunyi = true;
let sniperWalletDevAktif = false;
const sniperCfgAwal = muatSniperConfig();
let devFilterEnabled = sniperCfgAwal.devFilterEnabled;

function muatDevIds100() {
  const kosong100 = Array.from({ length: DEV_ID_LIMIT }, () => '');
  try {
    if (!fs.existsSync(FILE_DEV_IDS)) return kosong100;
    const raw = JSON.parse(fs.readFileSync(FILE_DEV_IDS, 'utf8'));
    if (!Array.isArray(raw)) return kosong100;
    return Array.from({ length: DEV_ID_LIMIT }, (_, i) => String(raw[i] || '').trim());
  } catch (_) {
    return kosong100;
  }
}

function simpanDevIds100(list100) {
  const normalized = Array.from({ length: DEV_ID_LIMIT }, (_, i) =>
    Array.isArray(list100) ? String(list100[i] || '').trim() : ''
  );
  try {
    fs.writeFileSync(FILE_DEV_IDS, JSON.stringify(normalized, null, 2));
  } catch (e) {
    pushLog('SNIPER-DEV', `Gagal simpan 100 ID Wallet Dev: ${e.message}`);
  }
  return normalized;
}

function bukaSniperWalletDevLewatId() {
  sniperWalletDevTersembunyi = false;
  sniperWalletDevAktif = true;
  return {
    visible: !sniperWalletDevTersembunyi,
    active: sniperWalletDevAktif,
    totalSlots: DEV_ID_LIMIT,
    ids: devIds100,
  };
}

let caIds = muatCaIds();
let devIds100 = muatDevIds100();
let historyList = muatHistory();

const udahDibeli = muatSudahDibeli();
const slotsPerBursa = muatSlotsPerBursa();
const sedangDiproses = new Set();
const marketSpotLamaPerEx = new Map();
const hargaWS = new Map();
const subscribedKeys = new Set();
const saldoFreePerEx = new Map();
const saldoFailStreakPerEx = new Map();
const candleSeries = [];
const pnlHistorySeries = [];

let sedangPolling = false;
let sedangPollingTicker = false;
let sedangPollingSaldo = false;
let sedangCekSlot = false;
let terakhirAdaListing = Date.now();
let wsSubId = 1;

// --- INISIALISASI 5 BURSA: BINANCE, OKX, BYBIT, MEXC, BINGX ---
const clients = new Map();
const wsPerEx = new Map();
const reconnectTimersPerEx = new Map();

function buatClientBursa(exId) {
  const upper = exId.toUpperCase();
  const apiKey = process.env[`${upper}_API_KEY`];
  const secret = process.env[`${upper}_SECRET`];
  const password = process.env[`${upper}_PASSWORD`] || process.env[`${upper}_PASSPHRASE`];

  const opts = {
    apiKey,
    secret,
    enableRateLimit: true,
    options: { defaultType: 'spot' },
  };
  if (password) opts.password = password;

  const ExchangeClass = ccxt[exId];
  if (!ExchangeClass) {
    throw new Error(`Bursa ${exId} tidak didukung CCXT`);
  }
  return new ExchangeClass(opts);
}

for (const exId of LOCKED_CONFIG.EXCHANGES) {
  clients.set(exId, buatClientBursa(exId));
  marketSpotLamaPerEx.set(exId, new Set());
  saldoFreePerEx.set(exId, 0);
  saldoFailStreakPerEx.set(exId, 0);
}

function kirimTelegram(pesan) {
  if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID) return;
  fetch(`https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ chat_id: TELEGRAM_CHAT_ID, text: pesan }),
    signal: AbortSignal.timeout(2000),
  }).catch((e) => {
    pushLog('TELEGRAM', `Gagal kirim: ${e.message}`);
  });
}

function cariSlotKosongBursa(exId) {
  const list = slotsPerBursa[exId] || [];
  return list.find((s) => s.status === 'kosong') || null;
}

function hitungSlotAktifBursa(exId) {
  const list = slotsPerBursa[exId] || [];
  return list.filter((s) => s.status === 'aktif').length;
}

function hitungTotalSlotAktif() {
  return LOCKED_CONFIG.EXCHANGES.reduce((sum, exId) => sum + hitungSlotAktifBursa(exId), 0);
}

function ringkasanSlot() {
  const parts = [];
  for (const exId of LOCKED_CONFIG.EXCHANGES) {
    const list = slotsPerBursa[exId] || [];
    const sText = list
      .map((s) => (s.status === 'aktif' ? `S${s.slotId}:${s.symbol}${s.tpGagal ? '[TP-GAGAL]' : ''}` : `S${s.slotId}:KOSONG`))
      .join(',');
    parts.push(`${exId.toUpperCase()}(${sText})`);
  }
  return parts.join(' | ');
}

// --- BLUNDER WALLET & WALLET DEV (TANPA RUMUS PALSU) ---
function bangunDataBlunderSpider() {
  const aktifDev = devIds100.filter((x) => x && x.trim().length > 0);
  const aktifCa = caIds.filter((x) => x && x.trim().length > 0);

  return {
    source: 'UNVERIFIED_ONCHAIN',
    devHoldingPct: null,
    blunderHoldingPct: null,
    devFilterEnabled,
    devConfiguredCount: aktifDev.length,
    caConfiguredCount: aktifCa.length,
    sniperDevVisible: !sniperWalletDevTersembunyi,
    sniperDevActive: sniperWalletDevAktif,
    totalDevSlots: DEV_ID_LIMIT,
    splits: [],
  };
}

function parseCaEntry(rawEntry) {
  const clean = String(rawEntry || '').trim();
  if (!clean) return null;
  if (clean.includes(':')) {
    const idx = clean.indexOf(':');
    const symPart = clean.slice(0, idx).trim().toUpperCase();
    const addrPart = clean.slice(idx + 1).trim();
    return { symbol: symPart || null, address: addrPart || null };
  }
  return { symbol: null, address: clean };
}

// FILTER CA = FILTER SIMBOL SAJA (tidak memverifikasi kecocokan address on-chain)
function cocokDenganCa(symbol, caList) {
  const validList = (Array.isArray(caList) ? caList : []).filter(isValidCaEntry);
  if (validList.length === 0) return true;
  const upperSym = String(symbol || '').toUpperCase();
  const baseSym = upperSym.split('/')[0];

  const entriesWithSymbol = validList
    .map(parseCaEntry)
    .filter((p) => p && Boolean(p.symbol));

  if (entriesWithSymbol.length === 0) {
    pushLog('SNIPER-CA', 'WARNING: CA tanpa simbol, filter tidak aktif');
    return true;
  }

  return entriesWithSymbol.some(
    (parsed) => parsed.symbol === baseSym || parsed.symbol === upperSym
  );
}

async function cekWalletDevCocok(symbol, devList) {
  if (!devFilterEnabled) return true;
  const aktifDev = (Array.isArray(devList) ? devList : [])
    .map((x) => String(x || '').trim())
    .filter((x) => x.length > 0);
  if (aktifDev.length === 0) return true;

  const baseToken = String(symbol || '').split('/')[0].toUpperCase();
  return aktifDev.some((entry) => {
    const upper = entry.toUpperCase();
    return upper.endsWith(`:${baseToken}`) || upper.endsWith(`/${baseToken}`);
  });
}

async function cekSaldoUSDTBebas(client, exId, { logOnError = true } = {}) {
  try {
    const balance = await client.fetchBalance({ type: 'spot' });
    const freeUSDT = Number(balance?.USDT?.free ?? balance?.free?.USDT ?? 0);
    const val = Number.isNaN(freeUSDT) ? 0 : freeUSDT;
    saldoFreePerEx.set(exId, val);
    saldoFailStreakPerEx.set(exId, 0);
    return val;
  } catch (e) {
    const nextStreak = (saldoFailStreakPerEx.get(exId) || 0) + 1;
    saldoFailStreakPerEx.set(exId, nextStreak);
    if (logOnError || nextStreak >= 3) {
      pushLog(exId, `Gagal cek saldo USDT (${nextStreak}x): ${e.message}`);
    }
    return saldoFreePerEx.get(exId) || 0;
  }
}

async function pollSemuaSaldoBerkala() {
  if (sedangPollingSaldo) return;
  sedangPollingSaldo = true;
  try {
    for (const exId of LOCKED_CONFIG.EXCHANGES) {
      await cekSaldoUSDTBebas(clients.get(exId), exId, { logOnError: false });
    }
  } finally {
    sedangPollingSaldo = false;
  }
}

async function requestDexScreener(query) {
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      const res = await fetch(
        `https://api.dexscreener.com/latest/dex/search?q=${encodeURIComponent(query)}`,
        { signal: AbortSignal.timeout(TIMEOUT_POOL_MS) }
      );
      if (!res.ok) {
        if (attempt === 2) {
          return { ok: false, reason: `HTTP ${res.status}` };
        }
        continue;
      }
      const data = await res.json();
      return { ok: true, data };
    } catch (e) {
      if (attempt === 2) {
        return { ok: false, reason: e.message };
      }
    }
  }
  return { ok: false, reason: 'UNKNOWN' };
}

async function cekFilterPoolKedua(symbol) {
  const token = symbol.split('/')[0].toUpperCase();
  const matchedRaw = caIds.find((c) => {
    const parsed = parseCaEntry(c);
    return parsed && (!parsed.symbol || parsed.symbol === token);
  });
  const parsedCa = matchedRaw ? parseCaEntry(matchedRaw) : null;
  const addrFilter = parsedCa?.address ? parsedCa.address.toUpperCase() : null;
  const query = addrFilter || token;

  const resp = await requestDexScreener(query);
  if (!resp.ok) {
    pushLog('FILTER-POOL', `${token} gagal/timeout (${resp.reason}) setelah 1x retry -> SKIP demi aman`);
    return false;
  }

  const pairs = Array.isArray(resp.data?.pairs) ? resp.data.pairs : [];
  if (pairs.length === 0) {
    pushLog('FILTER-POOL', `${token} TIDAK ADA POOL SAMA SEKALI -> FRESH, BELI!`);
    return true;
  }

  const cocok = pairs.filter((p) => {
    if (!p || !p.baseToken) return false;
    if (addrFilter) {
      return String(p.baseToken.address || '').toUpperCase() === addrFilter;
    }
    return typeof p.baseToken.symbol === 'string' && p.baseToken.symbol.toUpperCase() === token;
  });

  if (cocok.length === 0) {
    pushLog('FILTER-POOL', `${token} Tidak ada pool cocok -> FRESH, BELI!`);
    return true;
  }

  pushLog('FILTER-POOL', `${token} SUDAH ADA POOL (${cocok.length} pool) -> SKIP, EXIT LIQUIDITY`);
  return false;
}

function kirimSubWS(exId, socket, symbol) {
  if (!socket || socket.readyState !== WebSocket.OPEN) return;
  if (exId === 'binance') {
    const clean = symbol.replace('/', '').toLowerCase();
    socket.send(
      JSON.stringify({
        method: 'SUBSCRIBE',
        params: [`${clean}@ticker`],
        id: wsSubId++,
      })
    );
  }
}

function nyalainWSBursa(exId) {
  const prevTimer = reconnectTimersPerEx.get(exId);
  if (prevTimer) {
    clearTimeout(prevTimer);
    reconnectTimersPerEx.delete(exId);
  }

  if (exId !== 'binance') {
    pushLog(exId, 'Feed ticker polling 1s aktif.');
    return;
  }

  const socket = new WebSocket('wss://stream.binance.com:9443/ws');
  wsPerEx.set(exId, socket);

  socket.on('open', () => {
    pushLog('BINANCE', 'Terhubung ke Binance Spot WebSocket.');
    for (const key of subscribedKeys) {
      if (key.startsWith(`${exId}:`)) {
        kirimSubWS(exId, socket, key.slice(exId.length + 1));
      }
    }
  });

  socket.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      const symRaw = msg?.s;
      const harga = parseFloat(msg?.c);
      if (symRaw && !Number.isNaN(harga) && harga > 0) {
        const upper = String(symRaw).toUpperCase();
        if (upper.endsWith('USDT')) {
          const base = upper.slice(0, -4);
          const pairKey = `${exId}:${base}/USDT`;
          hargaWS.set(pairKey, harga);
          if (pairKey === 'binance:BTC/USDT') {
            catatTickCandle(harga);
          }
        }
      }
    } catch (_) {}
  });

  socket.on('close', () => {
    pushLog('BINANCE', 'WS terputus, reconnect dalam 3 detik...');
    reconnectTimersPerEx.set(exId, setTimeout(() => nyalainWSBursa(exId), 3000));
  });

  socket.on('error', (e) => {
    pushLog('BINANCE', `WS Error: ${e.message}`);
  });
}

function nyalainSemuaWS() {
  for (const exId of LOCKED_CONFIG.EXCHANGES) {
    nyalainWSBursa(exId);
  }
}

function subscribeWS(exId, symbol) {
  const key = `${exId}:${symbol}`;
  subscribedKeys.add(key);
  kirimSubWS(exId, wsPerEx.get(exId), symbol);
}

function catatTickCandle(px) {
  if (!Number.isFinite(px) || px <= 0) return;
  const now = Date.now();
  const prev = candleSeries.length > 0 ? candleSeries[candleSeries.length - 1] : null;
  if (!prev || now - prev.ts >= LOCKED_CONFIG.CANDLE_INTERVAL_MS) {
    candleSeries.push({ o: px, h: px, l: px, c: px, ts: now });
    if (candleSeries.length > LOCKED_CONFIG.MAX_CANDLES) {
      candleSeries.shift();
    }
  } else {
    prev.h = Math.max(prev.h, px);
    prev.l = Math.min(prev.l, px);
    prev.c = px;
  }
}

async function pollTickerEmpatBursaLain() {
  if (sedangPollingTicker) return;
  sedangPollingTicker = true;

  const nonBinance = ['okx', 'bybit', 'mexc', 'bingx'];
  const coreSyms = ['BTC/USDT', 'ETH/USDT', 'SOL/USDT'];

  try {
    for (const exId of nonBinance) {
      const client = clients.get(exId);
      if (!client) continue;

      const targets = new Set(coreSyms);
      for (const slot of slotsPerBursa[exId] || []) {
        if (slot.status === 'aktif' && slot.symbol) targets.add(slot.symbol);
      }

      for (const sym of targets) {
        try {
          const t = await client.fetchTicker(sym);
          const px = Number(t?.last ?? t?.close ?? t?.ask ?? 0);
          if (Number.isFinite(px) && px > 0) {
            hargaWS.set(`${exId}:${sym}`, px);
          }
        } catch (_) {}
      }
    }

    const btcPx = hargaWS.get('binance:BTC/USDT') || hargaWS.get('okx:BTC/USDT') || hargaWS.get('bybit:BTC/USDT');
    if (btcPx) catatTickCandle(btcPx);
  } finally {
    sedangPollingTicker = false;
  }
}

function formatHarga(client, symbol, harga) {
  try {
    return Number(client.priceToPrecision(symbol, harga));
  } catch (_) {
    return harga;
  }
}

function formatJumlah(client, symbol, jumlah) {
  try {
    return Number(client.amountToPrecision(symbol, jumlah));
  } catch (_) {
    return jumlah;
  }
}

async function pasangTPBertingkatUntukSlot(client, exId, slot, symbol, hargaBeli, jumlahTerbeli) {
  const market = client.market(symbol);
  const minAmount = market?.limits?.amount?.min ?? 0;

  const qtyTP1 = formatJumlah(client, symbol, jumlahTerbeli * 0.5);
  const sisaSetelahTP1 = Math.max(0, jumlahTerbeli - qtyTP1);

  const qtyTP2 = formatJumlah(client, symbol, sisaSetelahTP1 * 0.5);
  const sisaSetelahTP2 = Math.max(0, sisaSetelahTP1 - qtyTP2);

  const qtyTP3 = formatJumlah(client, symbol, sisaSetelahTP2);

  const daftarTP = [
    { harga: formatHarga(client, symbol, hargaBeli * TP1), jumlah: qtyTP1, label: 'TP1 1000% (50%)' },
    { harga: formatHarga(client, symbol, hargaBeli * TP2), jumlah: qtyTP2, label: 'TP2 5000% (50% sisa)' },
    { harga: formatHarga(client, symbol, hargaBeli * TP3), jumlah: qtyTP3, label: 'TP3 10000% (100% sisa)' },
  ];

  const tpTercatat = [];
  let adaGagalTP = false;

  for (const tp of daftarTP) {
    try {
      if (!tp.jumlah || tp.jumlah <= 0 || (minAmount > 0 && tp.jumlah < minAmount)) {
        throw new Error(`Qty TP (${tp.jumlah}) di bawah batas minimum (${minAmount})`);
      }
      if (!tp.harga || tp.harga <= 0) {
        throw new Error('Harga TP tidak valid');
      }
      const orderTP = await client.createLimitSellOrder(symbol, tp.jumlah, tp.harga);
      tpTercatat.push({
        id: orderTP?.id || null,
        label: tp.label,
        harga: tp.harga,
        jumlah: tp.jumlah,
        filledQty: 0,
        realizedPnl: 0,
        status: 'open',
      });
      pushLog(exId, `SLOT ${slot.slotId} ${tp.label} terpasang @ ${tp.harga} (Qty: ${tp.jumlah})`);
    } catch (e) {
      adaGagalTP = true;
      pushLog(exId, `SLOT ${slot.slotId} GAGAL pasang ${tp.label} ${symbol}: ${e.message}`);
    }
  }

  return {
    tpTercatat,
    tpGagal: adaGagalTP || tpTercatat.length === 0,
  };
}

async function pasangTPUlangSlot(exIdRaw, slotIdRaw) {
  const exId = String(exIdRaw || '').toLowerCase();
  const slotId = Number(slotIdRaw);
  const client = clients.get(exId);
  const list = slotsPerBursa[exId] || [];
  const slot = list.find((s) => Number(s.slotId) === slotId);

  if (!client || !slot || slot.status !== 'aktif' || !slot.symbol) {
    throw new Error('Slot tidak aktif atau tidak ditemukan');
  }

  const pnlTpLama = (slot.tpOrders || []).reduce((acc, o) => acc + Number(o.realizedPnl || 0), 0);
  slot.realizedPnlLama = Number((Number(slot.realizedPnlLama || 0) + pnlTpLama).toFixed(4));

  // Batalkan TP lama yang masih open sebelum memasang TP baru agar tidak double TP
  for (const oldTp of slot.tpOrders || []) {
    if (oldTp && oldTp.id && oldTp.status === 'open') {
      try {
        await client.cancelOrder(oldTp.id, slot.symbol);
        oldTp.status = 'canceled';
      } catch (e) {
        pushLog(exId, `SLOT ${slot.slotId} Gagal cancel TP lama (${oldTp.id}): ${e.message}`);
      }
    }
  }

  const sisaQty = Math.max(
    0,
    Number(slot.jumlahTerbeli || 0) -
      (slot.tpOrders || []).reduce((acc, o) => acc + Number(o.filledQty || 0), 0)
  );
  const qtyBasis = sisaQty > 0 ? sisaQty : Number(slot.jumlahTerbeli || 0);
  if (qtyBasis <= 0 || Number(slot.hargaBeli || 0) <= 0) {
    throw new Error('Data hargaBeli / jumlahTerbeli slot tidak valid');
  }

  const res = await pasangTPBertingkatUntukSlot(
    client,
    exId,
    slot,
    slot.symbol,
    Number(slot.hargaBeli),
    qtyBasis
  );
  slot.tpOrders = res.tpTercatat;
  slot.tpGagal = res.tpGagal;
  simpanSlotsPerBursa(slotsPerBursa);
  pushLog(exId, `SLOT ${slot.slotId} Pasang TP ulang ${slot.symbol} -> tpGagal=${slot.tpGagal}`);
  return slot;
}

async function jualManualSlot(exIdRaw, slotIdRaw) {
  const exId = String(exIdRaw || '').toLowerCase();
  const slotId = Number(slotIdRaw);
  const client = clients.get(exId);
  const list = slotsPerBursa[exId] || [];
  const slot = list.find((s) => Number(s.slotId) === slotId);

  if (!client || !slot || slot.status !== 'aktif' || !slot.symbol) {
    throw new Error('Slot tidak aktif atau tidak ditemukan');
  }

  const symbol = slot.symbol;
  const filledSoFar = (slot.tpOrders || []).reduce((acc, o) => acc + Number(o.filledQty || 0), 0);
  const qtySisa = formatJumlah(client, symbol, Math.max(0, Number(slot.jumlahTerbeli || 0) - filledSoFar));

  let minAmount = 0;
  try {
    const mkt = client.market ? client.market(symbol) : null;
    minAmount = Number(mkt?.limits?.amount?.min ?? 0);
  } catch (_) {}

  if (qtySisa > 0 && minAmount > 0 && qtySisa < minAmount) {
    throw new Error(`Qty sisa (${qtySisa}) di bawah batas minimum jual (${minAmount}); TP lama dipertahankan.`);
  }

  for (const tp of slot.tpOrders || []) {
    if (tp.id && tp.status === 'open') {
      try {
        await client.cancelOrder(tp.id, symbol);
        tp.status = 'canceled';
      } catch (_) {}
    }
  }

  let sellPrice = Number(hargaWS.get(`${exId}:${symbol}`) || slot.hargaBeli || 0);
  let realizedDelta = 0;

  if (qtySisa > 0) {
    const orderSell = await client.createMarketSellOrder(symbol, qtySisa);
    const soldQty = Number(orderSell?.filled || qtySisa);
    sellPrice = Number(orderSell?.average || orderSell?.price || sellPrice);
    realizedDelta = (sellPrice - Number(slot.hargaBeli || 0)) * soldQty;
  }

  catatHistoryEntry({
    type: 'TP',
    exchange: exId,
    pair: symbol,
    beliHarga: slot.hargaBeli,
    jualHold: `JUAL MANUAL @ ${sellPrice}`,
    untungRugi: Number(realizedDelta.toFixed(2)),
    timestamp: Date.now(),
  });

  const fresh = buatSlotKosong(slot.slotId);
  Object.assign(slot, fresh);
  simpanSlotsPerBursa(slotsPerBursa);
  await cekSaldoUSDTBebas(client, exId);
  pushLog(exId, `SLOT ${slotId} JUAL MANUAL ${symbol} selesai. Slot dibuka.`);
  return slot;
}

async function beliDanPasangTPUntukSlot(slot, exId, symbol, tMulai) {
  const client = clients.get(exId);
  const market = client.market(symbol);
  const minCost = market?.limits?.cost?.min ?? 0;
  const minAmount = market?.limits?.amount?.min ?? 0;

  if (minCost > 0 && MODAL_PER_SLOT_USDT < minCost) {
    throw new Error(`Modal ${MODAL_PER_SLOT_USDT} USDT lebih kecil dari minCost ${minCost} USDT`);
  }

  let hargaAcuan = hargaWS.get(`${exId}:${symbol}`);
  if (!hargaAcuan || hargaAcuan <= 0) {
    const ticker = await client.fetchTicker(symbol);
    hargaAcuan = ticker.ask || ticker.last || ticker.close;
  }
  if (!hargaAcuan || hargaAcuan <= 0) {
    throw new Error('Harga acuan tidak valid');
  }

  const estimasiJumlah = formatJumlah(client, symbol, MODAL_PER_SLOT_USDT / hargaAcuan);
  if (!estimasiJumlah || estimasiJumlah <= 0) {
    throw new Error('Jumlah beli setelah pembulatan tidak valid');
  }
  if (minAmount > 0 && estimasiJumlah < minAmount) {
    throw new Error(`Jumlah ${estimasiJumlah} lebih kecil dari minAmount ${minAmount}`);
  }

  pushLog(exId, `SLOT ${slot.slotId} BELI ${symbol} | Modal: ${MODAL_PER_SLOT_USDT} USDT | Est. Qty: ${estimasiJumlah}`);
  const order = await client.createMarketBuyOrder(symbol, estimasiJumlah);
  const durasiDetik = Number(((Date.now() - tMulai) / 1000).toFixed(2));

  let orderFinal = order;
  if (order?.id && (!order.filled || order.filled <= 0)) {
    await new Promise((r) => setTimeout(r, 250));
    try {
      orderFinal = await client.fetchOrder(order.id, symbol);
    } catch (_) {}
  }

  const jumlahTerbeli = formatJumlah(
    client,
    symbol,
    orderFinal?.filled > 0 ? orderFinal.filled : orderFinal?.amount > 0 ? orderFinal.amount : estimasiJumlah
  );
  const hargaBeli =
    orderFinal?.average > 0 ? orderFinal.average : orderFinal?.price > 0 ? orderFinal.price : hargaAcuan;

  if (!jumlahTerbeli || jumlahTerbeli <= 0 || !hargaBeli || hargaBeli <= 0) {
    throw new Error('Data fill order tidak valid');
  }

  pushLog(exId, `SLOT ${slot.slotId} Sukses BELI ${symbol} @ ${hargaBeli} | Qty: ${jumlahTerbeli} | ${durasiDetik}s`);

  const tpRes = await pasangTPBertingkatUntukSlot(client, exId, slot, symbol, hargaBeli, jumlahTerbeli);

  slot.status = 'aktif';
  slot.symbol = symbol;
  slot.hargaBeli = hargaBeli;
  slot.jumlahTerbeli = jumlahTerbeli;
  slot.modalUSDT = MODAL_PER_SLOT_USDT;
  slot.tpOrders = tpRes.tpTercatat;
  slot.realizedPnlLama = 0;
  slot.tpGagal = tpRes.tpGagal;
  slot.waktuBeli = new Date().toISOString();
  slot.kecepatanDetik = durasiDetik;
  simpanSlotsPerBursa(slotsPerBursa);

  catatHistoryEntry({
    type: 'BELI',
    exchange: exId,
    pair: symbol,
    beliHarga: hargaBeli,
    jualHold: slot.tpGagal ? 'SLOT AKTIF - TP GAGAL' : 'HOLD',
    untungRugi: 0,
    kecepatanDetik: durasiDetik,
    timestamp: Date.now(),
  });

  kirimTelegram(
    `🟢 BELI SPOT [${exId.toUpperCase()}] [SLOT ${slot.slotId}/${SLOTS_PER_EXCHANGE}]\nKoin: ${symbol}\nHarga: ${hargaBeli}\nModal: ${MODAL_PER_SLOT_USDT} USDT\nJumlah: ${jumlahTerbeli}\nKecepatan: ${durasiDetik}s`
  );
}

async function evaluasiStatusSlotAktif() {
  if (sedangCekSlot) return;
  sedangCekSlot = true;

  try {
    for (const exId of LOCKED_CONFIG.EXCHANGES) {
      const client = clients.get(exId);
      const list = slotsPerBursa[exId] || [];

      for (const slot of list) {
        if (slot.status !== 'aktif' || !slot.symbol) continue;

        if (!Array.isArray(slot.tpOrders) || slot.tpOrders.length === 0) {
          slot.tpGagal = true;
          simpanSlotsPerBursa(slotsPerBursa);
          pushLog(exId, `SLOT ${slot.slotId} ${slot.symbol} tpOrders kosong (tpGagal=true) -> slot tetap AKTIF.`);
          continue;
        }

        let semuaSelesai = true;
        let adaGagalTP = Boolean(slot.tpGagal);

        for (const tp of slot.tpOrders) {
          if (!tp.id) {
            adaGagalTP = true;
            semuaSelesai = false;
            continue;
          }
          if (tp.status === 'closed' || tp.status === 'canceled') continue;

          try {
            const info = await client.fetchOrder(tp.id, slot.symbol);
            const st = (info?.status || '').toLowerCase();
            const filled = Number(info?.filled ?? tp.filledQty ?? 0);
            const avgSell = Number(info?.average ?? info?.price ?? tp.harga ?? 0);

            if (filled > (tp.filledQty || 0)) {
              const deltaQty = filled - (tp.filledQty || 0);
              const sellPx = avgSell > 0 ? avgSell : tp.harga;
              const pnlDelta = (sellPx - slot.hargaBeli) * deltaQty;
              tp.filledQty = filled;
              tp.realizedPnl = Number(((tp.realizedPnl || 0) + pnlDelta).toFixed(4));

              catatHistoryEntry({
                type: 'TP',
                exchange: exId,
                pair: slot.symbol,
                beliHarga: slot.hargaBeli,
                jualHold: `${tp.label} @ ${sellPx}`,
                untungRugi: Number(pnlDelta.toFixed(2)),
                timestamp: Date.now(),
              });
            }

            if (st === 'closed' || st === 'filled') {
              tp.status = 'closed';
            } else if (st === 'canceled' || st === 'cancelled' || st === 'expired' || st === 'rejected') {
              tp.status = 'canceled';
              adaGagalTP = true;
            } else {
              semuaSelesai = false;
            }
          } catch (_) {
            semuaSelesai = false;
          }
        }

        slot.tpGagal = adaGagalTP;
        simpanSlotsPerBursa(slotsPerBursa);

        if (semuaSelesai && !adaGagalTP) {
          const koinSelesai = slot.symbol;
          const noSlot = slot.slotId;
          const pnlTpBaru = slot.tpOrders.reduce((acc, o) => acc + Number(o.realizedPnl || 0), 0);
          const totalSlotPnl = Number(slot.realizedPnlLama || 0) + pnlTpBaru;

          const freshSlot = buatSlotKosong(noSlot);
          Object.assign(slot, freshSlot);
          simpanSlotsPerBursa(slotsPerBursa);

          pushLog(exId, `SLOT ${noSlot} SELESAI ${koinSelesai} (PnL: ${totalSlotPnl >= 0 ? '+' : ''}${totalSlotPnl.toFixed(2)} USDT). Slot dibuka.`);
        } else if (semuaSelesai && adaGagalTP) {
          pushLog(exId, `SLOT ${slot.slotId} ${slot.symbol} ada TP gagal/canceled -> slot tetap AKTIF (tpGagal=true).`);
        }
      }
    }
  } catch (e) {
    pushLog('CEK-SLOT', `Error: ${e.message}`);
  } finally {
    sedangCekSlot = false;
  }
}

function ambilDaftarSpotUSDT(markets) {
  const hasil = new Set();
  for (const [symbol, market] of Object.entries(markets || {})) {
    if (
      market &&
      market.spot === true &&
      market.active !== false &&
      symbol.endsWith('/USDT')
    ) {
      hasil.add(symbol);
    }
  }
  return hasil;
}

async function prosesKandidatSpot(exId, symbol, tMulai) {
  const dedupKey = `${exId}:${symbol}`;
  if (udahDibeli.has(dedupKey) || sedangDiproses.has(dedupKey)) return;
  sedangDiproses.add(dedupKey);

  try {
    const slotKosong = cariSlotKosongBursa(exId);
    if (!slotKosong) {
      pushLog(exId, `Listing ${symbol} di-SKIP -> 2/2 slot ${exId.toUpperCase()} sedang aktif.`);
      return;
    }

    if (caIds.some(isValidCaEntry) && !cocokDenganCa(symbol, caIds)) {
      pushLog(exId, `FILTER CA = FILTER SIMBOL SAJA: simbol ${symbol} tidak cocok, SKIP`);
      return;
    }

    if (devFilterEnabled && devIds100.some((x) => x && x.trim().length > 0)) {
      const devOk = await cekWalletDevCocok(symbol, devIds100);
      if (!devOk) {
        pushLog(exId, `DEV filter tidak cocok untuk ${symbol}, SKIP`);
        return;
      }
    }

    pushLog(exId, `Kandidat ${symbol} lolos trigger -> Slot ${slotKosong.slotId} (${hitungSlotAktifBursa(exId)}/${SLOTS_PER_EXCHANGE} aktif)`);
    subscribeWS(exId, symbol);

    const lolos = await cekFilterPoolKedua(symbol);
    if (!lolos) return;

    const slotTarget = cariSlotKosongBursa(exId);
    if (!slotTarget) {
      pushLog(exId, `${symbol} batal beli karena slot terisi proses paralel.`);
      return;
    }

    const client = clients.get(exId);
    const saldoBebas = await cekSaldoUSDTBebas(client, exId);
    if (saldoBebas < MODAL_PER_SLOT_USDT) {
      pushLog(exId, `Saldo USDT bebas (${saldoBebas.toFixed(2)}) < ${MODAL_PER_SLOT_USDT} USDT untuk Slot ${slotTarget.slotId}. Standby.`);
      return;
    }

    await beliDanPasangTPUntukSlot(slotTarget, exId, symbol, tMulai);
    udahDibeli.add(dedupKey);
    simpanSudahDibeli(udahDibeli);
    pushLog(exId, `${symbol} masuk Slot ${slotTarget.slotId} & tercatat beli 1x. No SL.`);
  } catch (e) {
    pushLog(exId, `Gagal proses ${symbol}: ${e.message}`);
    kirimTelegram(`🔴 GAGAL BELI SPOT [${exId.toUpperCase()}]\nKoin: ${symbol}\nError: ${e.message}`);
  } finally {
    sedangDiproses.delete(dedupKey);
  }
}

function formatUptime(ms) {
  const totalMin = Math.floor(Math.max(0, ms) / 60000);
  const jam = Math.floor(totalMin / 60);
  const menit = totalMin % 60;
  return `${jam}j ${String(menit).padStart(2, '0')}m`;
}

function bangunStatePayload() {
  const startOfToday = new Date();
  startOfToday.setHours(0, 0, 0, 0);
  const todayMs = startOfToday.getTime();

  let totalPnl = 0;
  let rewardToday = 0;
  let totalBuys = 0;

  for (const h of historyList) {
    const val = Number(h.untungRugi || 0);
    if (h.type === 'BELI') {
      totalBuys += 1;
    } else {
      totalPnl += val;
      if (Number(h.timestamp || 0) >= todayMs) {
        rewardToday += val;
      }
    }
  }
  totalPnl = Number(totalPnl.toFixed(2));
  rewardToday = Number(rewardToday.toFixed(2));

  const tpEntries = historyList.filter((h) => h.type === 'TP');
  const lastTpEntry = tpEntries.length > 0 ? tpEntries[tpEntries.length - 1] : null;
  const rewardLast = lastTpEntry ? Number(lastTpEntry.untungRugi || 0) : 0;
  const rewardLastPair = lastTpEntry ? lastTpEntry.pair : '-';

  if (pnlHistorySeries.length === 0 || pnlHistorySeries[pnlHistorySeries.length - 1] !== totalPnl) {
    pnlHistorySeries.push(totalPnl);
    if (pnlHistorySeries.length > 60) pnlHistorySeries.shift();
  }

  let freeUsdtTotal = 0;
  const exchangesPayload = LOCKED_CONFIG.EXCHANGES.map((exId) => {
    const freeUsdt = Number((saldoFreePerEx.get(exId) || 0).toFixed(2));
    freeUsdtTotal += freeUsdt;

    const exPnl = Number(
      historyList
        .filter((item) => item.type === 'TP' && String(item.exchange || '').toLowerCase() === exId)
        .reduce((acc, item) => acc + Number(item.untungRugi || 0), 0)
        .toFixed(2)
    );

    const slotsFormatted = (slotsPerBursa[exId] || []).map((sl) => {
      if (sl.status !== 'aktif' || !sl.symbol) {
        return { empty: true, status: 'HOLD', tpGagal: false };
      }
      return {
        symbol: sl.symbol,
        hargaBeli: sl.hargaBeli,
        jumlahTerbeli: sl.jumlahTerbeli,
        modal: `${sl.modalUSDT || MODAL_PER_SLOT_USDT} USDT`,
        holdSince: sl.waktuBeli,
        holdDuration: 'HOLD',
        status: sl.tpGagal ? 'SLOT AKTIF - TP GAGAL' : 'HOLD',
        tpGagal: Boolean(sl.tpGagal),
      };
    });

    return {
      name: exId.toUpperCase(),
      freeUsdt,
      totalPnl: exPnl,
      uptime: formatUptime(Date.now() - startedAt),
      slots: slotsFormatted,
    };
  });

  const activeSlots = hitungTotalSlotAktif();
  const speeds = historyList
    .filter((x) => x.type === 'BELI')
    .map((x) => Number(x.kecepatanDetik))
    .filter((n) => Number.isFinite(n) && n > 0);
  const avgSpeedSec =
    speeds.length > 0
      ? Number((speeds.reduce((a, b) => a + b, 0) / speeds.length).toFixed(2))
      : null;

  const prices = [
    {
      symbol: 'BTC/USDT',
      price: hargaWS.get('binance:BTC/USDT') ?? hargaWS.get('okx:BTC/USDT') ?? '-',
      exchange: 'BINANCE',
    },
    {
      symbol: 'ETH/USDT',
      price: hargaWS.get('binance:ETH/USDT') ?? hargaWS.get('bybit:ETH/USDT') ?? '-',
      exchange: 'BINANCE',
    },
    {
      symbol: 'SOL/USDT',
      price: hargaWS.get('binance:SOL/USDT') ?? hargaWS.get('okx:SOL/USDT') ?? '-',
      exchange: 'BINANCE',
    },
  ];

  return {
    ok: true,
    mode: 'LIVE',
    serverTime: Date.now(),
    header: {
      freeUsdtTotal: Number(freeUsdtTotal.toFixed(2)),
      activeSlots,
      maxSlots: MAX_SLOT,
      totalBuys,
      totalHold: activeSlots,
      avgSpeedSec,
      pnlTotal: totalPnl,
      uptime: formatUptime(Date.now() - startedAt),
    },
    reward: {
      total: totalPnl,
      today: rewardToday,
      last: rewardLast,
      lastPair: rewardLastPair,
    },
    blunderSpider: bangunDataBlunderSpider(),
    caIds,
    devIds: devIds100,
    prices,
    exchanges: exchangesPayload,
    candles: candleSeries.map(({ o, h, l, c }) => ({ o, h, l, c })),
    pnlHistory: [...pnlHistorySeries],
    history: historyList.map((item) => ({
      type: item.type,
      pair: item.pair,
      beliHarga: item.beliHarga,
      jualHold: item.jualHold,
      untungRugi: item.untungRugi,
    })),
    logs: [...logsBuffer],
  };
}

function isAllowedOrigin(origin, hostHeader) {
  if (!origin || origin === 'null') return true;
  try {
    const parsedOrigin = new URL(origin);
    const originHost = parsedOrigin.hostname.toLowerCase();

    if (hostHeader) {
      const serverHostname = String(hostHeader).split(':')[0].toLowerCase();
      if (serverHostname && originHost === serverHostname) {
        return true;
      }
    }

    if (originHost === 'localhost' || originHost === '127.0.0.1' || originHost === '::1') {
      return true;
    }
    if (originHost.startsWith('192.168.') || originHost.startsWith('10.')) {
      return true;
    }
    const octets = originHost.split('.').map(Number);
    if (octets.length === 4 && octets[0] === 172 && octets[1] >= 16 && octets[1] <= 31) {
      return true;
    }
    return false;
  } catch (_) {
    return false;
  }
}

function mulaiHttpServer() {
  const server = http.createServer((req, res) => {
    const urlPath = (req.url || '/').split('?')[0];
    const origin = req.headers.origin || '';
    const hostHeader = req.headers.host || '';

    if (isAllowedOrigin(origin, hostHeader)) {
      res.setHeader('Access-Control-Allow-Origin', origin && origin !== 'null' ? origin : '*');
    }
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, x-api-token');

    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    if (req.method === 'GET' && urlPath === '/') {
      if (fs.existsSync(FILE_INDEX_HTML)) {
        const html = fs.readFileSync(FILE_INDEX_HTML, 'utf8');
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(html);
        return;
      }
    }

    if (req.method === 'GET' && urlPath === '/api/state') {
      const providedToken = String(req.headers['x-api-token'] || '');
      if (API_TOKEN && providedToken !== API_TOKEN) {
        res.writeHead(401, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ ok: false, error: 'Unauthorized: invalid x-api-token' }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify(bangunStatePayload()));
      return;
    }

    if (req.method === 'POST' && urlPath === '/api/config') {
      const providedToken = String(req.headers['x-api-token'] || '');
      if (API_TOKEN && providedToken !== API_TOKEN) {
        res.writeHead(401, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ ok: false, error: 'Unauthorized: invalid x-api-token' }));
        return;
      }

      let body = '';
      req.on('data', (chunk) => {
        body += chunk.toString('utf8');
      });
      req.on('end', async () => {
        try {
          const payload = body ? JSON.parse(body) : {};
          if (Array.isArray(payload.caIds)) {
            caIds = simpanCaIds(payload.caIds);
            pushLog('SNIPER-CA', `Tersimpan ${caIds.length} CA ID via /api/config (FILTER CA = FILTER SIMBOL SAJA).`);
          }
          if (Array.isArray(payload.devIds)) {
            devIds100 = simpanDevIds100(payload.devIds);
            const filled = devIds100.filter((x) => x.length > 0).length;
            pushLog('SNIPER-DEV', `Tersimpan ${filled}/100 Wallet Dev ID via /api/config.`);
          }
          if (typeof payload.devFilterEnabled === 'boolean') {
            devFilterEnabled = payload.devFilterEnabled;
            simpanSniperConfig({ devFilterEnabled });
            pushLog('SNIPER-DEV', `DEV Filter diset ke ${devFilterEnabled ? 'ON' : 'OFF'} (tersimpan).`);
          }
          if (payload.resetUdahDibeli === true) {
            resetSudahDibeli();
          }
          if (payload.retryTp && typeof payload.retryTp === 'object') {
            await pasangTPUlangSlot(payload.retryTp.exchange, payload.retryTp.slotId);
          }
          if (payload.manualSell && typeof payload.manualSell === 'object') {
            await jualManualSlot(payload.manualSell.exchange, payload.manualSell.slotId);
          }

          res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(
            JSON.stringify({
              ok: true,
              caIds,
              devIds: devIds100,
              devFilterEnabled,
            })
          );
        } catch (err) {
          res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ ok: false, error: err.message }));
        }
      });
      return;
    }

    res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: false, error: 'Not found' }));
  });

  server.listen(HTTP_PORT, () => {
    pushLog('HTTP', `Server API & HTML aktif di http://localhost:${HTTP_PORT}`);
    if (!API_TOKEN) {
      pushLog('SECURITY', 'WARNING: API_TOKEN kosong, /api/config terbuka');
    }
  });
}

async function main() {
  pushLog('SYSTEM', '=== ROBOT 5-BURSA SPOT SNIPER (1.2 DETIK) - 10 SLOT (5x2) ===');
  pushLog('CONFIG', `Bursa: ${LOCKED_CONFIG.EXCHANGES.map((e) => e.toUpperCase()).join(', ')} | Slots: ${MAX_SLOT} | Modal/Slot: ${MODAL_PER_SLOT_USDT} USDT`);
  pushLog('SLOT', `Status awal: ${ringkasanSlot()}`);

  mulaiHttpServer();
  nyalainSemuaWS();
  await pollTickerEmpatBursaLain();
  setInterval(pollTickerEmpatBursaLain, LOCKED_CONFIG.TICKER_POLL_MS);

  for (const exId of LOCKED_CONFIG.EXCHANGES) {
    try {
      const markets = await clients.get(exId).loadMarkets();
      marketSpotLamaPerEx.set(exId, ambilDaftarSpotUSDT(markets));
      await cekSaldoUSDTBebas(clients.get(exId), exId, { logOnError: true });
      pushLog(exId, `Tercatat ${marketSpotLamaPerEx.get(exId).size} pair Spot USDT existing.`);
    } catch (e) {
      pushLog(exId, `Gagal memuat market Spot awal: ${e.message}`);
    }
  }

  setInterval(pollSemuaSaldoBerkala, LOCKED_CONFIG.SALDO_POLL_MS);
  await evaluasiStatusSlotAktif();
  setInterval(evaluasiStatusSlotAktif, CEK_SLOT_MS);

  const loopPolling = async () => {
    if (sedangPolling) return;
    sedangPolling = true;

    try {
      for (const exId of LOCKED_CONFIG.EXCHANGES) {
        try {
          const markets = await clients.get(exId).loadMarkets(true);
          const spotSekarang = ambilDaftarSpotUSDT(markets);
          const marketLama = marketSpotLamaPerEx.get(exId) || new Set();

          for (const symbol of spotSekarang) {
            if (marketLama.has(symbol)) continue;
            marketLama.add(symbol);
            terakhirAdaListing = Date.now();

            const dedupKey = `${exId}:${symbol}`;
            if (udahDibeli.has(dedupKey)) {
              pushLog(exId, `SKIP ${symbol} sudah pernah dibeli sebelumnya.`);
              continue;
            }

            const tMulai = Date.now();
            setImmediate(() => prosesKandidatSpot(exId, symbol, tMulai));
          }

          marketSpotLamaPerEx.set(exId, marketLama);
        } catch (eEx) {
          pushLog(exId, `Polling error: ${eEx.message}`);
        }
        await new Promise((r) => setTimeout(r, 250));
      }
    } catch (e) {
      pushLog('POLLING', `Error: ${e.message}`);
    } finally {
      sedangPolling = false;
      const jeda = Date.now() - terakhirAdaListing > 10 * 60 * 1000 ? 15000 : MARKET_POLL_MS;
      setTimeout(loopPolling, jeda);
    }
  };

  loopPolling();
}

module.exports = {
  LOCKED_CONFIG,
  muatCaIds,
  simpanCaIds,
  muatDevIds100,
  simpanDevIds100,
  muatSniperConfig,
  simpanSniperConfig,
  bukaSniperWalletDevLewatId,
  bangunDataBlunderSpider,
  bangunStatePayload,
};

main();
