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
function inspectDataStorage(dir, depth=0) {
  const result={files:0,bytes:0,children:{}};
  try {
    for(const entry of fs.readdirSync(dir,{withFileTypes:true})) {
      const full=path.join(dir,entry.name);
      if(entry.isDirectory() && depth<2) result.children[entry.name]=inspectDataStorage(full,depth+1);
      else if(entry.isFile()) { const size=fs.statSync(full).size; result.files++; result.bytes+=size; }
    }
  } catch(e) { result.error=e.message; }
  return result;
}
try {
  const stat=fs.statfsSync(DATA_DIR);
  const sessionDir=path.join(DATA_DIR,'baileys-session');
  const names=fs.existsSync(sessionDir)?fs.readdirSync(sessionDir):[];
  const prefixes={};
  for(const name of names){const prefix=name.split('-')[0];prefixes[prefix]=(prefixes[prefix]||0)+1;}
  console.log('DGNBT STORAGE:',JSON.stringify({usage:inspectDataStorage(DATA_DIR),freeBytes:stat.bavail*stat.bsize,totalBytes:stat.blocks*stat.bsize,sessionFileSamples:names.slice(0,30),sessionPrefixes:prefixes}));
} catch(e) { console.error('DGNBT STORAGE INSPECT:',e.message); }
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

app.post('/api/assign-job', auth, async (req,res) => {
  const job=db.jobs.find(x=>x.id===req.body?.jobId);
  const driver=db.drivers[normalizePhone(req.body?.phone)];
  if(!job||!driver)return res.status(404).json({error:'İlan veya şoför bulunamadı'});
  job.status='ATANDI';job.assignedDriver={name:driver.name,phone:driver.phone};job.assignedAt=new Date().toISOString();
  driver.status='DOLU';driver.updatedAt=new Date().toISOString();save();
  try { if(client&&whatsappReady) await client.sendMessage(driver.phone+'@s.whatsapp.net',{text:'✅ İş sana atandı.\n\n'+job.text}); }
  catch(e){lastError='Atama bildirimi gönderilemedi: '+e.message;}
  addActivity('İş şoföre atandı: '+(driver.name||driver.phone));
  res.json({ok:true});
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

function normalizeText(value='') {
  return String(value).toLocaleLowerCase('tr-TR').replaceAll('ı','i').normalize('NFKD').replace(/[\u0300-\u036f]/g,'').replace(/[^a-z0-9\s]/g,' ').replace(/\s+/g,' ').trim();
}
function parseJob(text) {
  const lines=String(text||'').split(/\r?\n/).map(x=>x.trim()).filter(Boolean);
  if(!lines.length) return null;
  const job={raw:String(text)};
  const first=lines[0].replace(/[👉➡️→]/gu,' ').trim();
  let m=first.match(/^(.+?)\s*[-–—>\/]+\s*(.+?)\s+(\d[\d.,]*\s*\+*)$/u);
  if(m){job.origin=m[1].trim();job.destination=m[2].trim();job.price=m[3].replace(/\s+/g,'');}
  if(!job.origin){
    m=first.match(/^(.+?)\s+(\d[\d.,]*(?:\s*\+\s*\d[\d.,]*)*\s*\+*)$/u);
    if(m){const parts=m[1].split(/\s+/);if(parts.length>=2){job.origin=parts[0];job.destination=parts.slice(1).join(' ');job.price=m[2].replace(/\s+/g,'');}}
  }
  for(const line of lines){
    const kv=line.match(/^([^:=-]+)\s*[:=-]\s*(.+)$/);
    if(!kv)continue;
    const k=normalizeText(kv[1]),v=kv[2].trim();
    if(['cikis','nereden'].includes(k))job.origin=v;
    if(['varis','nereye'].includes(k))job.destination=v;
    if(['ucret','fiyat'].includes(k))job.price=v;
    if(['km','mesafe'].includes(k))job.distance=v;
    if(['arac','arac tipi'].includes(k))job.vehicle=v;
  }
  const all=normalizeText(text);
  const km=String(text).match(/\b\d+(?:[.,]\d+)?\s*km\b/i);if(km)job.distance=km[0];
  if(!job.price){const p=String(text).match(/\b\d{3,}(?:[.,]\d+)?\s*(?:tl|₺)?\s*\+*/i);if(p)job.price=p[0].trim();}
  if(!job.origin && !job.destination && !job.price){
    const context=/\b(transfer|sofor|personel|havalimani|havaalani|airport|yolcu|musteri|arac lazim|is var|is aktarimi)\b/.test(all);
    if(!context)return null;
  }
  job.createdAt=new Date().toISOString();
  return job;
}
function isJobPost(text) {
  const raw=String(text||'').trim();if(raw.length<8)return false;
  const n=normalizeText(raw);
  const parsed=parseJob(raw);
  if(parsed && (parsed.origin||parsed.destination||parsed.price))return true;
  const fare=/\b\d{3,}(?:[.,]\d+)?\s*(?:tl|₺)?\s*\+*/i.test(raw);
  const route=/[-–—→>\/]/.test(raw)||/\b\d+(?:[.,]\d+)?\s*km\b/i.test(raw);
  const context=/\b(transfer|sofor|personel|havalimani|havaalani|airport|yolcu|musteri|vip|arac|is var|is aktarimi|al is|birakis)\b/.test(n);
  return (fare&&route)||(context&&(fare||route));
}
function cleanJobText(text) {
  return String(text||'').split(/\r?\n/).filter(line=>{
    const n=normalizeText(line);
    return !/^(iletisim|telefon|tel|whatsapp|numara)\b/.test(n) && !/(https?:\/\/|www\.|wa\.me\/|chat\.whatsapp\.com)/i.test(line);
  }).map(line=>line.replace(/\b(?:\+?90[\s().-]*)?0?5\d{2}[\s().-]*\d{3}[\s().-]*\d{2}[\s().-]*\d{2}\b/g,'[iletişim gizlendi]')).join('\n').trim();
}
function jobFingerprint(text) {
  const cleaned=String(text||'').split(/\r?\n/).filter(line=>{
    const n=normalizeText(line);
    return n && !/(https?:\/\/|www\.|wa\.me\/|chat\.whatsapp\.com|iletisim|telefon|whatsapp|numara)/i.test(n) && !/(?:\+?90[\s().-]*)?0?5\d{2}[\s().-]*\d{3}[\s().-]*\d{2}[\s().-]*\d{2}/.test(line);
  }).join(' ');
  return crypto.createHash('sha256').update(normalizeText(cleaned)).digest('hex');
}
function districtMatches(origin,district) {
  const a=normalizeText(origin),b=normalizeText(district);
  return !!a&&!!b&&(a===b||a.startsWith(b+' ')||a.includes(b));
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
    const normalized=normalizeText(body);
    const availability=body.match(/^(.+?)\s+(boş|bos)$/i);
    if(availability && phone.length>=10){
      const district=availability[1].trim();
      db.drivers[phone]={...(db.drivers[phone]||{}),phone,name:db.drivers[phone]?.name||name||'Şoför',district,districtKey:normalizeText(district),status:'BOŞ',updatedAt:new Date().toISOString()};
      addActivity('Şoför BOŞ kaydedildi: '+(name||phone)+' · '+district);
      try{await sock.sendMessage(remote,{text:'✅ '+district+' için BOŞ olarak kaydedildin. DOLU yazınca durumun güncellenecek.'});}catch(e){}
    } else if(/^dolu$/i.test(normalized) && db.drivers[phone]){
      db.drivers[phone].status='DOLU';db.drivers[phone].updatedAt=new Date().toISOString();
      addActivity('Şoför DOLU oldu: '+(name||phone));
      try{await sock.sendMessage(remote,{text:'✅ DOLU olarak güncellendin.'});}catch(e){}
    } else addActivity('Özel mesaj alındı: ' + (name || phone || 'WhatsApp kullanıcısı'));
    return;
  }
  const groupName=db.groups[remote]?.name || 'WhatsApp grubu';
  if (!db.groups[remote]) {
    db.groups[remote]={id:remote,name:groupName,participants:0};
    save();
  }
  if (db.routing?.targetGroupId === remote && /^v$/i.test(body)) {
    const wrapped=unwrapMessage(msg.message);
    const quotedId=wrapped.extendedTextMessage?.contextInfo?.stanzaId || wrapped.imageMessage?.contextInfo?.stanzaId || wrapped.videoMessage?.contextInfo?.stanzaId || wrapped.documentMessage?.contextInfo?.stanzaId;
    const requested=db.jobs.find(j=>j.forwardedMessageId===quotedId && j.targetGroupId===remote);
    if(requested && phone.length>=10){
      requested.leads ||= [];
      if(!requested.leads.some(x=>x.phone===phone && x.status==='BEKLIYOR')){
        requested.leads.push({phone,name:name||phone,status:'BEKLIYOR',createdAt:new Date().toISOString()});
        addActivity('İş talebi alındı: '+(name||phone)+' · '+(requested.origin||'İlan'));
        try{await sock.sendMessage(remote,{text:'📥 '+(name||'Şoför')+' talebi kaydedildi. Yönetici atama yapacak.'});}catch(e){}
        save();
      }
    }
    return;
  }
  const selected=db.routing?.enabled && db.routing.sourceGroupIds.includes(remote);
  if (selected && isJobPost(body) && db.routing.targetGroupId) {
    const digest=jobFingerprint(body);
    if (!db.jobs.some(j=>j.digest===digest)) {
      const parsed=parseJob(body)||{};
      const clean=cleanJobText(body);
      const formatted=['📥 DGNBT İLAN AKTARIMI','Kaynak grup: '+groupName,
        parsed.origin?'Çıkış: '+parsed.origin:'',
        parsed.destination?'Varış: '+parsed.destination:'',
        parsed.price?'Ücret: '+parsed.price:'',
        parsed.distance?'Mesafe: '+parsed.distance:'',
        parsed.vehicle?'Araç: '+parsed.vehicle:'',
        '',clean].filter(Boolean).join('\n');
      const sent=await sock.sendMessage(db.routing.targetGroupId,{text:formatted});
      const job={id:crypto.randomUUID(),digest,text:body,cleanText:clean,sourceGroupId:remote,sourceGroupName:groupName,
        origin:parsed.origin||'',destination:parsed.destination||'',price:parsed.price||'',distance:parsed.distance||'',
        vehicle:parsed.vehicle||'',forwardedAt:new Date().toISOString(),forwardedMessageId:sent?.key?.id||null,
        targetGroupId:db.routing.targetGroupId,status:'BEKLIYOR',notifiedDriverPhones:[]};
      db.jobs.unshift(job);db.jobs=db.jobs.slice(0,500);
      addActivity('İlan ayrıştırıldı ve hedef gruba aktarıldı: '+groupName+' · '+(job.origin||'Güzergâh yok')+' → '+(job.destination||'')+' · '+(job.price||'Ücret yok'));
      const origin=job.origin;
      for(const driver of Object.values(db.drivers)){
        if(driver.status==='BOŞ'&&districtMatches(origin,driver.district||driver.districtKey)&&!job.notifiedDriverPhones.includes(driver.phone)){
          try{await sock.sendMessage(driver.phone+'@s.whatsapp.net',{text:'📍 BÖLGENE UYGUN İŞ\n'+formatted+'\n\nİlgileniyorsan ilan mesajına V diye yanıt ver.'});job.notifiedDriverPhones.push(driver.phone);}
          catch(e){console.error('Driver job notification:',e.message);}
        }
      }
      save();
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
    const authDir=path.join(DATA_DIR,'baileys-session');
    const authJournal=path.join(DATA_DIR,'baileys-keys.ndjson');
    fs.mkdirSync(authDir,{recursive:true});
    const BufferJSON=baileys.BufferJSON;
    const keyTypes=['app-state-sync-key','app-state-sync-version','sender-key-memory','device-list','identity','sender-key','pre-key','session','message','lid','tctoken'];
    const keyMap=new Map();
    if(fs.existsSync(authJournal)){
      const journal=fs.readFileSync(authJournal,'utf8');
      for(const line of journal.split('\n')){
        if(!line)continue;
        try{const item=JSON.parse(line,BufferJSON.reviver);if(item.d)keyMap.delete(item.f);else keyMap.set(item.f,item.v);}catch(e){console.error('Auth journal row skipped:',e.message);}
      }
    }
    const credsPath=path.join(authDir,'creds.json');
    let creds=fs.existsSync(credsPath)?JSON.parse(fs.readFileSync(credsPath,'utf8'),BufferJSON.reviver):baileys.initAuthCreds();
    const authFiles=fs.readdirSync(authDir).filter(name=>name.endsWith('.json')&&!['creds.json','creds.json.bak','creds.json.tmp'].includes(name));
    let migrated=0, pending=[];
    const journalFd=fs.openSync(authJournal,'a');
    try{
      for(const name of authFiles){
        const stem=name.slice(0,-5);
        const type=keyTypes.find(t=>stem.startsWith(t+'-'));
        if(!type)continue;
        if(keyMap.has(name)){try{fs.unlinkSync(path.join(authDir,name));}catch(e){}continue;}
        let value;
        try{value=JSON.parse(fs.readFileSync(path.join(authDir,name),'utf8'),BufferJSON.reviver);}catch(e){console.error('Auth key could not be read:',name,e.message);continue;}
        pending.push({name,value});
        if(pending.length>=200){
          const rows=pending.map(x=>JSON.stringify({f:x.name,v:x.value},BufferJSON.replacer)).join('\n')+'\n';
          fs.writeSync(journalFd,rows);fs.fsyncSync(journalFd);
          for(const item of pending){keyMap.set(item.name,item.value);try{fs.unlinkSync(path.join(authDir,item.name));}catch(e){}migrated++;}
          pending=[];
        }
      }
      if(pending.length){
        const rows=pending.map(x=>JSON.stringify({f:x.name,v:x.value},BufferJSON.replacer)).join('\n')+'\n';
        fs.writeSync(journalFd,rows);fs.fsyncSync(journalFd);
        for(const item of pending){keyMap.set(item.name,item.value);try{fs.unlinkSync(path.join(authDir,item.name));}catch(e){}migrated++;}
      }
    } finally {fs.closeSync(journalFd);}
    if(migrated)console.log('Baileys auth keys safely migrated to compact journal:',migrated);
    const state={creds,keys:{
      get:async(type,ids)=>{
        const result={};
        for(const id of ids){
          const value=keyMap.get(type+'-'+id+'.json');
          if(value!==undefined)result[id]=type==='app-state-sync-key'?baileys.proto.Message.AppStateSyncKeyData.fromObject(value):value;
        }
        return result;
      },
      set:async(data)=>{
        const rows=[];
        for(const [type,entries] of Object.entries(data||{})){
          for(const [id,value] of Object.entries(entries||{})){
            const file=type+'-'+id+'.json';
            if(value===null){keyMap.delete(file);rows.push(JSON.stringify({f:file,d:1}));}
            else{keyMap.set(file,value);rows.push(JSON.stringify({f:file,v:value},BufferJSON.replacer));}
          }
        }
        if(rows.length)fs.appendFileSync(authJournal,rows.join('\n')+'\n');
      }
    }};
    const saveCreds=()=>{
      const temp=credsPath+'.tmp';
      fs.writeFileSync(temp,JSON.stringify(creds,BufferJSON.replacer));
      fs.renameSync(temp,credsPath);
    };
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
