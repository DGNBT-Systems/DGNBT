const express = require('express');
const path = require('path');
const fs = require('fs');
const QRCode = require('qrcode');
const { Client, LocalAuth } = require('whatsapp-web.js');

const app = express();
const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || 'change-this-password';
const DATA_DIR = process.env.DATA_DIR || '/data';
fs.mkdirSync(DATA_DIR, { recursive: true });
const DB_FILE = path.join(DATA_DIR, 'dgnbt.json');
let db = { drivers: {}, groups: {}, jobs: [], activity: [], routing: { sourceGroupIds: [], targetGroupId: '', enabled: false }, botActive: true };
try { if (fs.existsSync(DB_FILE)) db = { ...db, ...JSON.parse(fs.readFileSync(DB_FILE, 'utf8')) }; } catch (e) { console.error('DB read:', e.message); }
function save() { fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 2)); }
let status = 'Başlatılıyor';
let qrData = null;
let clientInfo = null;
let lastError = null;
const sessions = new Set();

app.use(express.json({ limit: '1mb' }));
app.use(express.static(path.join(__dirname, '..', 'public')));
function auth(req, res, next) {
  const token = req.headers.authorization?.replace(/^Bearer /, '') || req.query.token;
  if (!token || !sessions.has(token)) return res.status(401).json({ error: 'Oturum açılmalı' });
  next();
}
app.post('/api/login', (req, res) => {
  if (req.body.password !== ADMIN_PASSWORD) return res.status(401).json({ error: 'Şifre hatalı' });
  const token = require('crypto').randomBytes(32).toString('hex');
  sessions.add(token);
  res.json({ token });
});
app.get('/health', (req, res) => res.json({ ok: true, app: 'DGNBT', status }));
app.get('/api/state', auth, (req, res) => res.json({
  status, qr: qrData, client: clientInfo, lastError, routing: db.routing, botActive: db.botActive !== false, reconnectAttempts,
  drivers: Object.values(db.drivers).sort((a,b) => b.updatedAt.localeCompare(a.updatedAt)),
  groups: Object.values(db.groups).sort((a,b) => a.name.localeCompare(b.name)),
  jobs: db.jobs.slice(0,100), activity: db.activity.slice(0,100),
  counts: { drivers: Object.keys(db.drivers).length, groups: Object.keys(db.groups).length, jobs: db.jobs.length }
}));
app.post('/api/groups/refresh', auth, async (req,res) => {
  if (!client || !whatsappReady) return res.status(409).json({ error: 'WhatsApp bağlı değil' });
  try {
    const count = await syncGroups();
    res.json({ groups: count });
  } catch(e) { lastError='Grup listesi alınamadı: '+e.message; console.error('group sync:',e.message); res.status(504).json({ error:'WhatsApp grup listesi zaman aşımına uğradı. Biraz bekleyip tekrar deneyin.' }); }
});
app.post('/api/control', auth, (req,res) => { const active=!!req.body?.active; db.botActive=active; save(); addActivity(active?'DGNBT botu etkinleştirildi':'DGNBT botu durduruldu'); res.json({ok:true,botActive:active}); });
app.post('/api/routing', auth, (req,res) => { const v=req.body||{}; if(!Array.isArray(v.sourceGroupIds)||typeof v.targetGroupId!=='string') return res.status(400).json({error:'Kaynak ve hedef grup gerekli'}); db.routing={sourceGroupIds:v.sourceGroupIds.filter(x=>typeof x==='string'),targetGroupId:v.targetGroupId,enabled:!!v.enabled}; save(); addActivity('Otomatik aktarım ayarları kaydedildi'); res.json({ok:true}); });
app.post('/api/send', auth, async (req,res) => {
  const { groupId, message } = req.body || {};
  if (!client || status !== 'Bağlandı') return res.status(409).json({ error: 'WhatsApp bağlı değil' });
  if (!groupId || !message?.trim()) return res.status(400).json({ error: 'Grup ve mesaj gerekli' });
  try {
    await client.sendMessage(groupId, message.trim());
    db.activity.unshift({ at:new Date().toISOString(), text:'İlan gönderildi: ' + (db.groups[groupId]?.name || groupId) });
    save(); res.json({ ok:true });
  } catch(e) { res.status(500).json({ error:e.message }); }
});
app.post('/api/drivers', auth, (req,res) => {
  const { phone, name, vehicle, note } = req.body || {};
  const key = String(phone || '').replace(/\D/g,'');
  if (key.length < 10) return res.status(400).json({ error:'Geçerli telefon numarası gerekli' });
  db.drivers[key] = { ...(db.drivers[key] || {}), phone:key, name:name || db.drivers[key]?.name || 'İsimsiz şoför', vehicle:vehicle || '', note:note || '', updatedAt:new Date().toISOString(), source:'panel' };
  save(); res.json({ ok:true, driver:db.drivers[key] });
});

let client;
let groupSyncPromise = null;
function syncGroups() {
  if (groupSyncPromise) return groupSyncPromise;
  groupSyncPromise = (async () => {
    const page = client?.pupPage;
    console.log('GROUP SYNC: started', { ready:whatsappReady, page:!!page, closed:page?.isClosed?.() });
    if (!client || !whatsappReady || !page || page.isClosed()) {
      throw new Error('WhatsApp Web sayfası hazır değil');
    }

    // First verify that Chromium's page thread is responsive before reading
    // WhatsApp's chat collection. The Web app may still be finishing its initial sync.
    let probeTimer;
    const probe = await Promise.race([
      page.evaluate(() => ({ readyState:document.readyState, title:document.title })),
      new Promise((_, reject) => { probeTimer = setTimeout(() => reject(new Error('WhatsApp sayfası yanıt vermiyor (ön kontrol)')), 12000); })
    ]).finally(() => clearTimeout(probeTimer));
    console.log('GROUP SYNC: page probe passed', probe);

    // Do not call client.getChats(): it serializes every chat and can fail
    // against recent WhatsApp Web builds. Read only the group ID and title.
    let timeout;
    const groups = await Promise.race([
      page.evaluate(() => {
        const collections = window.require('WAWebCollections');
        const models = collections.Chat.getModelsArray();
        return models.flatMap(chat => {
          const rawId = chat.id;
          const id = rawId?._serialized || rawId?.$1;
          if (typeof id !== 'string' || !id.endsWith('@g.us')) return [];
          const participants = chat.groupMetadata?.participants;
          return [{
            id,
            name: chat.name || chat.formattedTitle || chat.contact?.name || 'İsimsiz grup',
            participants: Array.isArray(participants) ? participants.length :
              (Array.isArray(participants?.models) ? participants.models.length : 0)
          }];
        });
      }),
      new Promise((_, reject) => {
        timeout = setTimeout(() => reject(new Error('WhatsApp grup listesi 90 saniyede yanıt vermedi')), 90000);
      })
    ]).finally(() => clearTimeout(timeout));

    if (!Array.isArray(groups)) throw new Error('WhatsApp grup listesi geçersiz yanıt verdi');
    for (const group of groups) {
      db.groups[group.id] = { id:group.id, name:group.name, participants:group.participants };
    }
    save();
    addActivity('WhatsApp grupları eşitlendi: ' + groups.length);
    console.log('GROUP SYNC: completed', groups.length, 'groups');
    return groups.length;
  })().catch(e => {
    console.error('GROUP SYNC ERROR:', e.stack || e.message);
    throw e;
  }).finally(() => { groupSyncPromise = null; });
  return groupSyncPromise;
}
function addActivity(text) { db.activity.unshift({ at:new Date().toISOString(), text }); db.activity = db.activity.slice(0,300); save(); }
function normalizePhone(raw) { return String(raw || '').replace(/\D/g,''); }
function recordDriver(phone, name, message) {
  const key = normalizePhone(phone);
  if (key.length < 10) return;
  const old = db.drivers[key] || {};
  db.drivers[key] = { ...old, phone:key, name: old.name || name || 'WhatsApp şoförü', lastMessage:message.slice(0,300), updatedAt:new Date().toISOString(), source:old.source || 'whatsapp' };
  save();
}
let reconnectAttempts = 0;
let reconnectTimer = null;
let initializing = false;
let whatsappReady = false;
let shuttingDown = false;
function scheduleReconnect(reason) {
  if (shuttingDown || reconnectTimer) return;
  reconnectAttempts += 1;
  const delay = Math.min(60000, 5000 * Math.pow(2, Math.min(reconnectAttempts - 1, 4)));
  status = 'Yeniden bağlanacak';
  lastError = String(reason || 'Bağlantı kesildi');
  addActivity('WhatsApp bağlantısı koptu; ' + Math.round(delay/1000) + ' saniye sonra yeniden denenecek');
  reconnectTimer = setTimeout(async () => {
    reconnectTimer = null;
    try { if (client) { client.removeAllListeners('disconnected'); await client.destroy(); } } catch(e) {}
    client = null;
    startWhatsApp();
  }, delay);
}
function startWhatsApp() {
  if (initializing || shuttingDown) return;
  initializing = true;
  whatsappReady = false;
  status = 'WhatsApp başlatılıyor';
  const authDir = path.join(DATA_DIR, 'whatsapp-session');
  const profileDir = path.join(authDir, 'session-dgnbt');
  // Railway may move the persistent volume between hosts. Remove only Chromium
  // singleton/lock artifacts; keep the WhatsApp LocalAuth credentials intact.
  try {
    if (fs.existsSync(profileDir)) {
      for (const name of fs.readdirSync(profileDir)) {
        if (/^(Singleton(Lock|Cookie|Socket)|DevToolsActivePort|\.org\.chromium\.Chromium\.)/.test(name)) {
          try { fs.rmSync(path.join(profileDir, name), { recursive:true, force:true }); }
          catch(e) { console.warn('Chromium lock cleanup:', name, e.message); }
        }
      }
    }
  } catch(e) { console.warn('Chromium profile cleanup:', e.message); }
  const nextClient = new Client({
    authStrategy: new LocalAuth({ dataPath:authDir, clientId:'dgnbt' }),
    puppeteer: {
      headless: true,
      executablePath:process.env.PUPPETEER_EXECUTABLE_PATH || '/usr/bin/chromium',
      protocolTimeout:300000,
      args:['--headless=new','--no-sandbox','--disable-setuid-sandbox','--disable-dev-shm-usage','--disable-gpu','--disable-background-networking','--disable-background-timer-throttling','--disable-renderer-backgrounding','--disable-backgrounding-occluded-windows','--disable-extensions','--disable-sync','--disable-default-apps','--disable-component-update','--disable-features=Translate,BackForwardCache,MediaRouter,OptimizationHints,IntensiveWakeUpThrottling']
    }
  });
  client = nextClient;
  nextClient.on('qr', async qr => { console.log('WHATSAPP EVENT: QR received'); try { qrData = await QRCode.toDataURL(qr); status='QR bekleniyor'; initializing=false; } catch(e) { lastError='QR oluşturulamadı: '+e.message; console.error('QR generation:',e); } });
  nextClient.on('authenticated', () => { console.log('WHATSAPP EVENT: authenticated'); status='Kimlik doğrulandı'; qrData=null; });
  nextClient.on('loading_screen', (percent, message) => { console.log('WHATSAPP loading:', percent, message); if (!whatsappReady) status='WhatsApp yükleniyor %'+percent; });
  nextClient.on('change_state', state => { console.log('WHATSAPP state:', state); });
  nextClient.on('ready', async () => {
    console.log('WHATSAPP EVENT: ready');
    initializing=false; whatsappReady=true; reconnectAttempts=0; status='Bağlandı'; qrData=null;
    clientInfo={ phone:nextClient.info?.wid?.user || '', name:nextClient.info?.pushname || '' };
    addActivity('WhatsApp bağlantısı hazır');
    setTimeout(() => syncGroups().catch(e => { lastError='Grup listesi alınamadı: ' + e.message; console.error('group sync:',e.message); }), 60000);
  });
  nextClient.on('auth_failure', msg => { console.error('WHATSAPP EVENT: auth_failure', msg); whatsappReady=false; initializing=false; status='Oturum hatası'; lastError=String(msg); addActivity('WhatsApp oturum doğrulaması başarısız; QR yeniden okutulmalı'); });
  nextClient.on('disconnected', reason => { console.error('WHATSAPP EVENT: disconnected', reason); whatsappReady=false; initializing=false; scheduleReconnect(reason); });
  nextClient.on('message', async msg => {
    try {
      if (msg.fromMe || msg.from.endsWith('@status') || db.botActive === false) return;
      const isGroup = msg.from.endsWith('@g.us');
      // Avoid per-message Puppeteer evaluations (getContact/getChat). A burst of
      // incoming events can otherwise block the browser CDP channel and prevent
      // the initial group-list sync from completing.
      const messageData = msg._data || {};
      const phone = isGroup ? (msg.author?.split('@')[0] || '') : (msg.from?.split('@')[0] || '');
      const name = messageData.notifyName || messageData.pushName || messageData.sender?.name || '';
      if (phone) recordDriver(phone, name, msg.body || '');
      if (!isGroup) { addActivity('Özel mesaj alındı: ' + (name || phone)); return; }
      const groupName = db.groups[msg.from]?.name || messageData.chat?.name || 'WhatsApp grubu';
      db.groups[msg.from] = { id:msg.from, name:groupName, participants:db.groups[msg.from]?.participants || 0 };
      const body = String(msg.body || '').trim();
      const adPattern = /(transfer|şoför|sofor|personel|iş\s*var|is\s*var|araç|arac|alım|alim|bırak|birak|güzergah|güzergâh|istanbul|ankara|antalya|bursa|izmir|sabiha|havalimanı|havaalanı|km|tl|₺|\+?90\s?5\d{2})/i;
      const selected = db.routing?.enabled && db.routing.sourceGroupIds.includes(msg.from);
      if (selected && body.length >= 18 && adPattern.test(body) && db.routing.targetGroupId) {
        const crypto = require('crypto');
        const digest = crypto.createHash('sha256').update(body.replace(/\s+/g,' ').toLocaleLowerCase('tr-TR')).digest('hex');
        if (!db.jobs.some(j => j.digest === digest)) {
          await nextClient.sendMessage(db.routing.targetGroupId, body);
          db.jobs.unshift({ id:crypto.randomUUID(), digest, text:body, sourceGroupId:msg.from, sourceGroupName:chat.name || 'Grup', forwardedAt:new Date().toISOString() });
          db.jobs = db.jobs.slice(0,500);
          addActivity('İlan hedef gruba aktarıldı: ' + groupName);
        } else addActivity('Tekrarlanan ilan atlandı: ' + groupName);
      } else addActivity('Gruptan mesaj alındı: ' + groupName);
      save();
    } catch(e) { console.error('message handler:',e.message); lastError='Mesaj işleme: '+e.message; }
  });
  console.log('WHATSAPP initialize: calling initialize()', { authDir, profileDir, chromium: process.env.PUPPETEER_EXECUTABLE_PATH || '/usr/bin/chromium' });
  nextClient.initialize().then(() => {
    console.log('WHATSAPP initialize: promise resolved');
    const page = nextClient.pupPage;
    if (page) {
      page.on('pageerror', e => console.error('WHATSAPP PAGE ERROR:', e.message));
      page.on('console', msg => { if (msg.type() === 'error') console.error('WHATSAPP PAGE CONSOLE:', msg.text().slice(0,500)); });
      page.on('requestfailed', req => console.error('WHATSAPP REQUEST FAILED:', req.url().slice(0,250), req.failure()?.errorText));
      // Avoid a second Puppeteer/CDP evaluation during the initial group sync.
      // Concurrent page.evaluate calls can stall Chromium on the 1 GB instance.
    } else console.error('WHATSAPP PAGE CHECK: pupPage missing');
  }).catch(e => { initializing=false; status='Bağlantı hatası'; lastError=e.message; console.error('WhatsApp initialize:',e); scheduleReconnect(e.message); });
}
app.listen(PORT, () => { console.log('DGNBT listening on', PORT); startWhatsApp(); });
process.on('SIGTERM', async () => { shuttingDown=true; if(reconnectTimer) clearTimeout(reconnectTimer); try { if(client) await client.destroy(); } catch(e) {} process.exit(0); });
process.on('SIGINT', async () => { shuttingDown=true; if(reconnectTimer) clearTimeout(reconnectTimer); try { if(client) await client.destroy(); } catch(e) {} process.exit(0); });
