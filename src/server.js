const express = require('express');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const QRCode = require('qrcode');
const pino = require('pino');

const app = express();
const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || 'change-this-password';
const DATA_DIR = process.env.DATA_DIR || '/data';
fs.mkdirSync(DATA_DIR, { recursive: true });
const DB_FILE = path.join(DATA_DIR, 'dgnbt.json');
// Remove only the obsolete whatsapp-web.js session; preserve active Baileys auth and DGNBT data.
const OLD_SESSION_DIR = path.join(DATA_DIR, 'whatsapp-session');
try {
  if (fs.existsSync(OLD_SESSION_DIR)) {
    fs.rmSync(OLD_SESSION_DIR, { recursive: true, force: true });
    console.log('Obsolete WhatsApp session removed:', OLD_SESSION_DIR);
  }
} catch (e) {
  console.error('Could not remove obsolete WhatsApp session:', e.message);
}
let db = { drivers: {}, groups: {}, jobs: [], activity: [], routing: { sourceGroupIds: [], targetGroupId: '', enabled: false }, botActive: true };
try { if (fs.existsSync(DB_FILE)) db = { ...db, ...JSON.parse(fs.readFileSync(DB_FILE, 'utf8')) }; } catch (e) { console.error('DB read:', e.message); }
function save() { fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 2)); }

let status = 'Başlatılıyor';
let qrData = null;
let clientInfo = null;
let lastError = null;
const sessions = new Set();
let client = null;
let whatsappReady = false;
let initializing = false;
let shuttingDown = false;
let reconnectAttempts = 0;
let reconnectTimer = null;
let groupSyncPromise = null;
let connectionGeneration = 0;
let DisconnectReason = null;

app.use(express.json({ limit: '1mb' }));
app.use(express.static(path.join(__dirname, '..', 'public')));
function auth(req, res, next) {
  const token = req.headers.authorization?.replace(/^Bearer /, '') || req.query.token;
  if (!token || !sessions.has(token)) return res.status(401).json({ error: 'Oturum açılmalı' });
  next();
}
app.post('/api/login', (req, res) => {
  if (req.body.password !== ADMIN_PASSWORD) return res.status(401).json({ error: 'Şifre hatalı' });
  const token = crypto.randomBytes(32).toString('hex');
  sessions.add(token);
  res.json({ token });
});
app.get('/health', (req, res) => res.json({ ok: true, app: 'DGNBT', status }));
app.get('/api/state', auth, (req, res) => res.json({
  status, qr: qrData, client: clientInfo, lastError, routing: db.routing, botActive: db.botActive !== false, reconnectAttempts,
  drivers: Object.values(db.drivers).sort((a,b) => (b.updatedAt || '').localeCompare(a.updatedAt || '')),
  groups: Object.values(db.groups).sort((a,b) => a.name.localeCompare(b.name)),
  jobs: db.jobs.slice(0,100), activity: db.activity.slice(0,100),
  counts: { drivers: Object.keys(db.drivers).length, groups: Object.keys(db.groups).length, jobs: db.jobs.length }
}));
app.post('/api/groups/refresh', auth, async (req,res) => {
  if (!client || !whatsappReady) return res.status(409).json({ error: 'WhatsApp bağlı değil' });
  try {
    const count = await syncGroups();
    res.json({ groups: count });
  } catch(e) {
    lastError='Grup listesi alınamadı: '+e.message;
    console.error('group sync:',e.stack || e.message);
    res.status(504).json({ error:'WhatsApp grup listesi alınamadı: '+e.message });
  }
});
app.post('/api/control', auth, (req,res) => {
  const active=!!req.body?.active;
  db.botActive=active; save();
  addActivity(active?'DGNBT botu etkinleştirildi':'DGNBT botu durduruldu');
  res.json({ok:true,botActive:active});
});
app.post('/api/routing', auth, (req,res) => {
  const v=req.body||{};
  if(!Array.isArray(v.sourceGroupIds)||typeof v.targetGroupId!=='string') return res.status(400).json({error:'Kaynak ve hedef grup gerekli'});
  db.routing={sourceGroupIds:v.sourceGroupIds.filter(x=>typeof x==='string'),targetGroupId:v.targetGroupId,enabled:!!v.enabled};
  save(); addActivity('Otomatik aktarım ayarları kaydedildi'); res.json({ok:true});
});
app.post('/api/send', auth, async (req,res) => {
  const { groupId, message } = req.body || {};
  if (!client || !whatsappReady) return res.status(409).json({ error: 'WhatsApp bağlı değil' });
  if (!groupId || !message?.trim()) return res.status(400).json({ error: 'Grup ve mesaj gerekli' });
  try {
    await client.sendMessage(groupId, { text:message.trim() });
    addActivity('İlan gönderildi: ' + (db.groups[groupId]?.name || groupId));
    res.json({ ok:true });
  } catch(e) { lastError='Mesaj gönderilemedi: '+e.message; res.status(500).json({ error:e.message }); }
});
app.post('/api/drivers', auth, (req,res) => {
  const { phone, name, vehicle, note } = req.body || {};
  const key = String(phone || '').replace(/\D/g,'');
  if (key.length < 10) return res.status(400).json({ error:'Geçerli telefon numarası gerekli' });
  db.drivers[key] = { ...(db.drivers[key] || {}), phone:key, name:name || db.drivers[key]?.name || 'İsimsiz şoför', vehicle:vehicle || '', note:note || '', updatedAt:new Date().toISOString(), source:'panel' };
  save(); res.json({ ok:true, driver:db.drivers[key] });
});

function addActivity(text) {
  db.activity.unshift({ at:new Date().toISOString(), text });
  db.activity = db.activity.slice(0,300);
  save();
}
function normalizePhone(raw) { return String(raw || '').replace(/\D/g,''); }
function recordDriver(phone, name, message) {
  const key = normalizePhone(phone);
  if (key.length < 10) return;
  const old = db.drivers[key] || {};
  db.drivers[key] = { ...old, phone:key, name:old.name || name || 'WhatsApp şoförü', lastMessage:String(message || '').slice(0,300), updatedAt:new Date().toISOString(), source:old.source || 'whatsapp' };
  save();
}
function upsertGroup(group) {
  const id = group?.id || group?.jid;
  if (!id || !String(id).endsWith('@g.us')) return;
  const previous = db.groups[id] || {};
  db.groups[id] = {
    id,
    name:group.subject || group.name || previous.name || 'İsimsiz grup',
    participants:Array.isArray(group.participants) ? group.participants.length : (previous.participants || 0)
  };
}
async function syncGroups() {
  if (groupSyncPromise) return groupSyncPromise;
  groupSyncPromise = (async () => {
    if (!client || !whatsappReady) throw new Error('WhatsApp bağlı değil');
    console.log('GROUP SYNC: Baileys groupFetchAllParticipating başladı');
    let timeout;
    const groups = await Promise.race([
      client.groupFetchAllParticipating(),
      new Promise((_, reject) => { timeout=setTimeout(() => reject(new Error('WhatsApp grup listesi 60 saniyede yanıt vermedi')),60000); })
    ]).finally(() => clearTimeout(timeout));
    const list = Object.values(groups || {});
    for (const group of list) upsertGroup(group);
    save();
    addActivity('WhatsApp grupları eşitlendi: ' + list.length);
    console.log('GROUP SYNC: tamamlandı', list.length);
    return list.length;
  })().catch(e => {
    console.error('GROUP SYNC ERROR:',e.stack || e.message);
    throw e;
  }).finally(() => { groupSyncPromise=null; });
  return groupSyncPromise;
}
function unwrapMessage(message) {
  let current = message || {};
  for (let i=0;i<6;i++) {
    const next = current.ephemeralMessage?.message ||
      current.viewOnceMessage?.message ||
      current.viewOnceMessageV2?.message ||
      current.documentWithCaptionMessage?.message;
    if (!next) break;
    current = next;
  }
  return current;
}
function extractMessageText(message) {
  const m=unwrapMessage(message);
  return m.conversation ||
    m.extendedTextMessage?.text ||
    m.imageMessage?.caption ||
    m.videoMessage?.caption ||
    m.documentMessage?.caption ||
    m.buttonsResponseMessage?.selectedDisplayText ||
    m.templateButtonReplyMessage?.selectedDisplayText ||
    m.listResponseMessage?.title ||
    m.pollCreationMessage?.name ||
    '';
}
function jidPhone(jid) {
  if (!jid || typeof jid !== 'string') return '';
  return normalizePhone(jid.split('@')[0].split(':')[0]);
}
async function handleIncomingMessage(msg, sock, generation) {
  if (generation !== connectionGeneration || !msg?.message || msg.key?.fromMe) return;
  const key=msg.key || {};
  const remote=key.remoteJid || '';
  if (!remote || remote === 'status@broadcast' || remote.endsWith('@broadcast')) return;
  if (db.botActive === false) return;
  const isGroup=remote.endsWith('@g.us');
  const senderJid=isGroup ? (key.participantAlt || key.participant) : (key.remoteJidAlt || remote);
  const phone=jidPhone(senderJid);
  const name=msg.pushName || '';
  const body=String(extractMessageText(msg.message) || '').trim();
  if (phone.length >= 10) recordDriver(phone,name,body);
  if (!isGroup) {
    addActivity('Özel mesaj alındı: ' + (name || phone || 'WhatsApp kullanıcısı'));
    return;
  }
  const groupName=db.groups[remote]?.name || 'WhatsApp grubu';
  if (!db.groups[remote]) {
    db.groups[remote]={id:remote,name:groupName,participants:0};
    save();
  }
  const adPattern=/(transfer|şoför|sofor|personel|iş\s*var|is\s*var|araç|arac|alım|alim|bırak|birak|güzergah|güzergâh|istanbul|ankara|antalya|bursa|izmir|sabiha|havalimanı|havaalanı|km|tl|₺|\+?90\s?5\d{2})/i;
  const selected=db.routing?.enabled && db.routing.sourceGroupIds.includes(remote);
  if (selected && body.length >= 18 && adPattern.test(body) && db.routing.targetGroupId) {
    const digest=crypto.createHash('sha256').update(body.replace(/\s+/g,' ').toLocaleLowerCase('tr-TR')).digest('hex');
    if (!db.jobs.some(j=>j.digest===digest)) {
      await sock.sendMessage(db.routing.targetGroupId,{text:body});
      db.jobs.unshift({id:crypto.randomUUID(),digest,text:body,sourceGroupId:remote,sourceGroupName:groupName,forwardedAt:new Date().toISOString()});
      db.jobs=db.jobs.slice(0,500);
      addActivity('İlan hedef gruba aktarıldı: '+groupName);
    } else addActivity('Tekrarlanan ilan atlandı: '+groupName);
  } else addActivity('Gruptan mesaj alındı: '+groupName);
  save();
}
function scheduleReconnect(reason, generation) {
  if (shuttingDown || reconnectTimer || generation !== connectionGeneration) return;
  reconnectAttempts += 1;
  const delay=Math.min(60000,5000*Math.pow(2,Math.min(reconnectAttempts-1,4)));
  status='Yeniden bağlanacak';
  whatsappReady=false;
  lastError=String(reason || 'Bağlantı kesildi');
  addActivity('WhatsApp bağlantısı kesildi; '+Math.round(delay/1000)+' saniye sonra yeniden denenecek');
  reconnectTimer=setTimeout(() => {
    reconnectTimer=null;
    if (shuttingDown) return;
    const old=client;
    client=null;
    initializing=false;
    try { old?.end(new Error('Bağlantı yeniden başlatılıyor')); } catch(e) {}
    startWhatsApp();
  },delay);
}
async function startWhatsApp() {
  if (initializing || shuttingDown) return;
  initializing=true;
  whatsappReady=false;
  status='WhatsApp başlatılıyor';
  const generation=++connectionGeneration;
  try {
    const baileys=await import('@whiskeysockets/baileys');
    const makeWASocket=baileys.default;
    DisconnectReason=baileys.DisconnectReason;
    const {state,saveCreds}=await baileys.useMultiFileAuthState(path.join(DATA_DIR,'baileys-session'));
    const sock=makeWASocket({
      auth:state,
      logger:pino({level:'silent'}),
      browser:baileys.Browsers.ubuntu('Chrome'),
      markOnlineOnConnect:false,
      syncFullHistory:false,
      printQRInTerminal:false,
      generateHighQualityLinkPreview:false
    });
    client=sock;
    sock.ev.on('creds.update',saveCreds);
    sock.ev.on('connection.update',async update=>{
      if (generation!==connectionGeneration || shuttingDown) return;
      const {connection,qr,lastDisconnect}=update;
      if (qr) {
        try {
          qrData=await QRCode.toDataURL(qr);
          status='QR bekleniyor';
          initializing=false;
          console.log('WHATSAPP EVENT: QR hazır');
        } catch(e) { lastError='QR oluşturulamadı: '+e.message; console.error('QR generation:',e); }
      }
      if (connection==='connecting') status='WhatsApp bağlanıyor';
      if (connection==='open') {
        initializing=false;
        whatsappReady=true;
        reconnectAttempts=0;
        status='Bağlandı';
        qrData=null;
        lastError=null;
        const rawId=sock.user?.id || '';
        clientInfo={phone:rawId.split('@')[0].split(':')[0],name:sock.user?.name || ''};
        addActivity('WhatsApp bağlantısı hazır');
        console.log('WHATSAPP EVENT: open',clientInfo);
        setTimeout(()=>syncGroups().catch(e=>{lastError='Grup listesi alınamadı: '+e.message;console.error('group sync:',e.message);}),5000);
      }
      if (connection==='close') {
        whatsappReady=false;
        initializing=false;
        const error=lastDisconnect?.error;
        const code=error?.output?.statusCode;
        console.error('WHATSAPP EVENT: close',code,error?.message || error);
        if (code===DisconnectReason?.loggedOut) {
          status='Oturum kapandı';
          lastError='WhatsApp oturumu kapatılmış. Yeni QR okutulmalı.';
          qrData=null;
          addActivity('WhatsApp oturumu kapandı; yeniden QR eşleştirmesi gerekiyor');
        } else scheduleReconnect(error?.message || 'Bağlantı kesildi',generation);
      }
    });
    sock.ev.on('groups.upsert',groups=>{ for(const group of groups||[]) upsertGroup(group); save(); });
    sock.ev.on('groups.update',updates=>{
      for(const update of updates||[]) {
        const old=db.groups[update.id] || {id:update.id,name:'İsimsiz grup',participants:0};
        db.groups[update.id]={...old,name:update.subject || old.name};
      }
      save();
    });
    sock.ev.on('messages.upsert',async event=>{
      if (generation!==connectionGeneration) return;
      for (const msg of event.messages||[]) {
        try { await handleIncomingMessage(msg,sock,generation); }
        catch(e) { console.error('message handler:',e.message); lastError='Mesaj işleme: '+e.message; }
      }
    });
    console.log('WHATSAPP initialize: Baileys socket başlatıldı', {authDir:path.join(DATA_DIR,'baileys-session')});
  } catch(e) {
    initializing=false;
    status='Bağlantı hatası';
    lastError=e.message;
    console.error('WhatsApp initialize:',e.stack || e.message);
    scheduleReconnect(e.message,generation);
  }
}
app.listen(PORT,()=>{console.log('DGNBT listening on',PORT);startWhatsApp();});
process.on('SIGTERM',async()=>{
  shuttingDown=true;
  if(reconnectTimer) clearTimeout(reconnectTimer);
  try { if(client) client.end(new Error('SIGTERM')); } catch(e) {}
  process.exit(0);
});
process.on('SIGINT',async()=>{
  shuttingDown=true;
  if(reconnectTimer) clearTimeout(reconnectTimer);
  try { if(client) client.end(new Error('SIGINT')); } catch(e) {}
  process.exit(0);
});
