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
let db = { drivers: {}, groups: {}, jobs: [], activity: [], routing: { sourceGroupIds: [], targetGroupId: '', enabled: false } };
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
  status, qr: qrData, client: clientInfo, lastError, routing: db.routing,
  drivers: Object.values(db.drivers).sort((a,b) => b.updatedAt.localeCompare(a.updatedAt)),
  groups: Object.values(db.groups).sort((a,b) => a.name.localeCompare(b.name)),
  jobs: db.jobs.slice(0,100), activity: db.activity.slice(0,100),
  counts: { drivers: Object.keys(db.drivers).length, groups: Object.keys(db.groups).length, jobs: db.jobs.length }
}));
app.post('/api/groups/refresh', auth, async (req,res) => {
  if (!client || status !== 'Bağlandı') return res.status(409).json({ error: 'WhatsApp bağlı değil' });
  try {
    const chats = await client.getChats();
    for (const c of chats.filter(x => x.isGroup)) db.groups[c.id._serialized] = { id:c.id._serialized, name:c.name || 'İsimsiz grup', participants:c.participants?.length || 0 };
    save(); res.json({ groups: Object.keys(db.groups).length });
  } catch(e) { res.status(500).json({ error:e.message }); }
});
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
function addActivity(text) { db.activity.unshift({ at:new Date().toISOString(), text }); db.activity = db.activity.slice(0,300); save(); }
function normalizePhone(raw) { return String(raw || '').replace(/\D/g,''); }
function recordDriver(phone, name, message) {
  const key = normalizePhone(phone);
  if (key.length < 10) return;
  const old = db.drivers[key] || {};
  db.drivers[key] = { ...old, phone:key, name: old.name || name || 'WhatsApp şoförü', lastMessage:message.slice(0,300), updatedAt:new Date().toISOString(), source:old.source || 'whatsapp' };
  save();
}
function startWhatsApp() {
  client = new Client({
    authStrategy: new LocalAuth({ dataPath:path.join(DATA_DIR, 'whatsapp-session'), clientId:'dgnbt' }),
    puppeteer: { headless:true, executablePath:process.env.PUPPETEER_EXECUTABLE_PATH || '/usr/bin/chromium', args:['--no-sandbox','--disable-setuid-sandbox','--disable-dev-shm-usage'] }
  });
  client.on('qr', async qr => { qrData = await QRCode.toDataURL(qr); status='QR bekleniyor'; });
  client.on('authenticated', () => { status='Kimlik doğrulandı'; qrData=null; });
  client.on('ready', async () => {
    status='Bağlandı'; qrData=null; clientInfo={ phone:client.info?.wid?.user || '', name:client.info?.pushname || '' }; addActivity('WhatsApp bağlantısı hazır');
    try {
      const chats = await client.getChats();
      const groupChats = chats.filter(x => x.isGroup);
      for (const c of groupChats) db.groups[c.id._serialized] = { id:c.id._serialized, name:c.name || 'İsimsiz grup', participants:c.participants?.length || 0 };
      save();
      addActivity('WhatsApp grupları otomatik yüklendi: ' + groupChats.length);
    } catch(e) { lastError='Grup listesi alınamadı: ' + e.message; console.error('group sync:', e.message); }
  });
  client.on('auth_failure', msg => { status='Oturum hatası'; lastError=String(msg); });
  client.on('disconnected', reason => { status='Bağlantı kesildi'; lastError=String(reason); });
  client.on('message', async msg => {
    try {
      if (msg.fromMe || msg.from.endsWith('@status')) return;
      const isGroup = msg.from.endsWith('@g.us');
      const contact = await msg.getContact();
      const phone = isGroup ? (msg.author?.split('@')[0] || '') : (contact.number || msg.from.split('@')[0]);
      const name = contact.pushname || contact.name || '';
      if (phone) recordDriver(phone, name, msg.body || '');
      if (!isGroup) { addActivity('Özel mesaj alındı: ' + (name || phone)); return; }
      const chat = await msg.getChat();
      db.groups[msg.from] = { id:msg.from, name:chat.name || 'WhatsApp grubu', participants:chat.participants?.length || 0 };
      const body = String(msg.body || '').trim();
      const adPattern = /(transfer|şoför|sofor|personel|iş\s*var|is\s*var|araç|arac|alım|alim|bırak|birak|güzergah|güzergâh|istanbul|ankara|antalya|bursa|izmir|sabiha|havalimanı|havaalanı|km|tl|₺|\+?90\s?5\d{2})/i;
      const selected = db.routing?.enabled && db.routing.sourceGroupIds.includes(msg.from);
      if (selected && body.length >= 18 && adPattern.test(body) && db.routing.targetGroupId) {
        const crypto = require('crypto');
        const digest = crypto.createHash('sha256').update(body.replace(/\s+/g,' ').toLocaleLowerCase('tr-TR')).digest('hex');
        if (!db.jobs.some(j => j.digest === digest)) {
          await client.sendMessage(db.routing.targetGroupId, body);
          db.jobs.unshift({ id:crypto.randomUUID(), digest, text:body, sourceGroupId:msg.from, sourceGroupName:chat.name || 'Grup', forwardedAt:new Date().toISOString() });
          db.jobs = db.jobs.slice(0,500);
          addActivity('İlan Venom hedefine aktarıldı: ' + (chat.name || 'Kaynak grup'));
        } else addActivity('Tekrarlanan ilan atlandı: ' + (chat.name || 'Kaynak grup'));
      } else addActivity('Gruptan mesaj alındı: ' + (chat.name || 'Grup'));
      save();
    } catch(e) { console.error('message handler:',e.message); lastError='Mesaj işleme: '+e.message; }
  });
  client.initialize().catch(e => { status='Başlatılamadı'; lastError=e.message; console.error(e); });
}
app.listen(PORT, () => { console.log('DGNBT listening on', PORT); startWhatsApp(); });
