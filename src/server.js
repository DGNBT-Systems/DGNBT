const express = require('express');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const zlib = require('zlib');
const { pipeline } = require('stream/promises');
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
// Restore the user's confirmed DGNBT destination group (VENOM, not VENOM - 2).
if (!db.routing?.targetGroupId) {
  db.routing = { ...(db.routing || {}), targetGroupId: '120363431572682884@g.us' };
  const targetGroupId = db.routing.targetGroupId;
  db.groups[targetGroupId] = { ...(db.groups[targetGroupId] || {}), id: targetGroupId, name: '꧁ঔৣ☠︎ VENOM ☠︎ঔৣ꧂' };
}
function save() {
  const temp=DB_FILE+'.tmp';
  const payload=JSON.stringify(db,null,2);
  // Atomic replace: a full disk can fail the temp write without truncating the last good database.
  fs.writeFileSync(temp,payload);
  fs.renameSync(temp,DB_FILE);
}
// Explicit recovery activation requested by the user: enable forwarding once
// when a destination and saved source groups exist. Later dashboard stops are respected.
if (!db.routingRecoveryActivationV2) {
  if (db.routing?.targetGroupId && Array.isArray(db.routing?.sourceGroupIds) && db.routing.sourceGroupIds.length) {
    db.routing.enabled = true;
    console.log('ROUTING RECOVERY ACTIVATED:', JSON.stringify({sources:db.routing.sourceGroupIds.length,target:db.routing.targetGroupId}));
  }
  db.routingRecoveryActivationV2 = true;
  save();
}

// One-time live recovery: restore forwarding after the saved 93-source selection
// survived a prior panel stop. This does not alter the selected groups or target.
if (!db.routingRecoveryActivationV3) {
  if (db.routing?.targetGroupId && Array.isArray(db.routing?.sourceGroupIds) && db.routing.sourceGroupIds.length) {
    db.routing.enabled = true;
    console.log('ROUTING RECOVERY V3 ACTIVATED:', JSON.stringify({sources:db.routing.sourceGroupIds.length,target:db.routing.targetGroupId}));
  }
  db.routingRecoveryActivationV3 = true;
  save();
}

let status = 'Başlatılıyor';
let qrData = null;
let clientInfo = null;
let lastError = null;
const sessions = new Map();
const loginFailures = new Map();
const requestWindows = new Map();
const SESSION_IDLE_MS = 30 * 60 * 1000;
const SESSION_MAX_MS = 12 * 60 * 60 * 1000;
const LOGIN_WINDOW_MS = 15 * 60 * 1000;
const MAX_LOGIN_FAILURES = 8;
const API_WINDOW_MS = 60 * 1000;
const API_MAX_REQUESTS = 240;
let client = null;
let whatsappReady = false;
let initializing = false;
let shuttingDown = false;
let reconnectAttempts = 0;
let reconnectTimer = null;
let groupSyncPromise = null;
let groupMetadataPending = false;
let connectionGeneration = 0;
let liveMessagesSince = 0;
let DisconnectReason = null;

app.set('trust proxy', 1);
app.disable('x-powered-by');
app.use((req,res,next)=>{
  res.setHeader('X-Content-Type-Options','nosniff');
  res.setHeader('X-Frame-Options','DENY');
  res.setHeader('Referrer-Policy','no-referrer');
  res.setHeader('Permissions-Policy','camera=(), microphone=(), geolocation=(self)');
  res.setHeader('Cache-Control','no-store');
  res.setHeader('Strict-Transport-Security','max-age=31536000; includeSubDomains');
  next();
});
app.use(express.json({ limit: '64kb', strict: true }));
function clientIp(req){return String(req.ip||req.socket?.remoteAddress||'unknown').slice(0,100);}
function originGuard(req,res,next){
  const origin=req.get('origin');
  if(origin){
    try{
      const parsed=new URL(origin);
      const forwardedHost=String(req.get('x-forwarded-host')||req.get('host')||'').split(',')[0].trim();
      if(!['https:','http:'].includes(parsed.protocol)||parsed.host!==forwardedHost)
        return res.status(403).json({error:'Güvenlik duvarı: farklı kaynaktan istek reddedildi'});
    }catch(e){return res.status(403).json({error:'Geçersiz istek kaynağı'});}
  }
  if(req.get('sec-fetch-site')==='cross-site')
    return res.status(403).json({error:'Güvenlik duvarı: çapraz site isteği engellendi'});
  next();
}
function rateLimit(req,res,next){
  const now=Date.now(),ip=clientIp(req),entry=requestWindows.get(ip);
  if(!entry||now-entry.start>=API_WINDOW_MS){requestWindows.set(ip,{start:now,count:1});return next();}
  entry.count++;
  if(entry.count>API_MAX_REQUESTS){res.setHeader('Retry-After',String(Math.ceil((API_WINDOW_MS-(now-entry.start))/1000)));return res.status(429).json({error:'Çok fazla istek. Kısa süre sonra tekrar dene.'});}
  if(requestWindows.size>5000){for(const [key,value] of requestWindows)if(now-value.start>API_WINDOW_MS)requestWindows.delete(key);}
  next();
}
app.use('/api',rateLimit);
app.use('/api', (req,res,next)=>{
  if(['POST','PUT','PATCH','DELETE'].includes(req.method)){
    if(req.path!=='/login' && !req.is('application/json'))
      return res.status(415).json({error:'Yalnızca JSON istekleri kabul edilir'});
    return originGuard(req,res,next);
  }
  next();
});
app.use(express.static(path.join(__dirname, '..', 'public'),{etag:true, maxAge:'5m'}));
function auth(req, res, next) {
  const token = req.headers.authorization?.replace(/^Bearer\s+/i, '');
  const session = token && sessions.get(token);
  const now=Date.now();
  if(!session || now-session.lastSeen>SESSION_IDLE_MS || now-session.created>SESSION_MAX_MS){
    if(token)sessions.delete(token);
    return res.status(401).json({ error: 'Oturum süresi doldu. Yeniden giriş yap.' });
  }
  session.lastSeen=now;
  next();
}
app.post('/api/login', (req, res) => {
  const ip=clientIp(req),now=Date.now();
  let state=loginFailures.get(ip);
  if(state&&now-state.start>=LOGIN_WINDOW_MS){loginFailures.delete(ip);state=null;}
  if(state?.lockedUntil>now){
    res.setHeader('Retry-After',String(Math.ceil((state.lockedUntil-now)/1000)));
    return res.status(429).json({error:'Güvenlik kilidi etkin. Bir süre sonra tekrar dene.'});
  }
  const configuredPassword=process.env.ADMIN_PASSWORD;
  const supplied=typeof req.body?.password==='string'?req.body.password:'';
  const expected=typeof configuredPassword==='string'?configuredPassword:'';
  const valid=!!expected && expected!=='change-this-password' && supplied.length<=512 &&
    crypto.timingSafeEqual(crypto.createHash('sha256').update(supplied).digest(),crypto.createHash('sha256').update(expected).digest());
  if(!valid){
    if(!state)state={start:now,count:0};
    state.count++;
    if(state.count>=MAX_LOGIN_FAILURES)state.lockedUntil=now+LOGIN_WINDOW_MS;
    loginFailures.set(ip,state);
    return res.status(401).json({error:'Şifre hatalı'});
  }
  loginFailures.delete(ip);
  const token=crypto.randomBytes(32).toString('hex');
  sessions.set(token,{created:now,lastSeen:now});
  res.json({token,expiresIn:SESSION_MAX_MS});
});
app.post('/api/logout',auth,(req,res)=>{
  const token=req.headers.authorization?.replace(/^Bearer\s+/i,'');
  if(token)sessions.delete(token);
  res.json({ok:true});
});
app.get('/health', (req, res) => res.json({ ok: true, app: 'DGNBT', status }));
app.get('/api/state', auth, (req, res) => res.json({
  status, qr: qrData, client: clientInfo, lastError, routing: db.routing, botActive: db.botActive !== false, reconnectAttempts,
  drivers: Object.values(db.drivers).sort((a,b) => (b.updatedAt || '').localeCompare(a.updatedAt || '')),
  passengers: Object.values(db.passengers || {}).sort((a,b) => (b.updatedAt || '').localeCompare(a.updatedAt || '')),
  groups: Object.values(db.groups).sort((a,b) => a.name.localeCompare(b.name)),
  jobs: db.jobs.slice(0,100), activity: db.activity.slice(0,100),
  driverStats: Object.values(db.drivers).map(d=>{const assigned=db.jobs.filter(j=>normalizePhone(j.assignedDriver?.phone)===normalizePhone(d.phone));return {phone:d.phone,assigned:assigned.length,completed:assigned.filter(j=>(j.tracking?.status||j.status)==='TAMAMLANDI').length,cancelled:assigned.filter(j=>(j.tracking?.status||j.status)==='IPTAL').length,active:assigned.filter(j=>!['TAMAMLANDI','IPTAL'].includes(j.tracking?.status||j.status)).length};}),
  counts: { drivers: Object.keys(db.drivers).length, passengers: Object.keys(db.passengers || {}).length, groups: Object.keys(db.groups).length, jobs: db.jobs.length }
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
  const sourceGroupIds=[...new Set(v.sourceGroupIds.filter(x=>typeof x==='string'&&x.endsWith('@g.us')))];
  const targetGroupId=v.targetGroupId.trim();
  if(v.enabled===true&&(!sourceGroupIds.length||!targetGroupId.endsWith('@g.us'))) return res.status(400).json({error:'Aktarım için hedef grup ve en az bir kaynak grup seçilmeli'});
  db.routing={sourceGroupIds,targetGroupId,enabled:v.enabled===true};
  save(); addActivity(db.routing.enabled?'Otomatik iş aktarımı etkinleştirildi':'Otomatik aktarım ayarları kaydedildi'); res.json({ok:true,routing:db.routing});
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

function driverSafeJobSummary(job){
  const lines=[];
  if(job.origin || job.destination) lines.push('📍 Güzergâh: '+(job.origin||'Belirtilmedi')+' → '+(job.destination||'Belirtilmedi'));
  if(job.price) lines.push('💰 Ücret: '+job.price);
  if(job.vehicle) lines.push('🚘 Araç: '+job.vehicle);
  if(job.distance) lines.push('📏 Mesafe: '+job.distance);
  if(!lines.length) lines.push('Yeni bir iş atandı. İşin özel ayrıntıları için yöneticinle iletişime geç.');
  lines.push('🔒 Yolcu iletişim bilgileri ve özel müşteri notları yalnızca yönetici panelindedir.');
  return lines.join('\n');
}
app.post('/api/assign-job', auth, async (req,res) => {
  const job=db.jobs.find(x=>x.id===req.body?.jobId);
  const driver=db.drivers[normalizePhone(req.body?.phone)];
  if(!job||!driver)return res.status(404).json({error:'İlan veya şoför bulunamadı'});
  if(job.assignedDriver && normalizePhone(job.assignedDriver.phone)!==normalizePhone(driver.phone))return res.status(409).json({error:'Bu işe zaten başka bir şoför atanmış'});
  if(driver.activeJobId && driver.activeJobId!==job.id){const active=db.jobs.find(x=>x.id===driver.activeJobId);if(active && !['TAMAMLANDI','IPTAL'].includes(active.tracking?.status||active.status))return res.status(409).json({error:'Şoförün zaten aktif bir işi var'});}
  const now=new Date().toISOString(),trackToken=crypto.randomBytes(24).toString('hex');
  const lead=(job.leads||[]).find(x=>x.phone===driver.phone);
  if(lead){lead.status='ATANDI';lead.assignedAt=now;}
  job.status='ATANDI';job.assignedDriver={name:driver.name,phone:driver.phone};job.assignedAt=now;job.trackToken=trackToken;
  job.tracking={status:'ATANDI',history:[{status:'ATANDI',at:now,by:'panel'}]};
  driver.status='DOLU';driver.updatedAt=now;driver.activeJobId=job.id;save();
  const base=(req.get('x-forwarded-proto')||req.protocol)+'://'+req.get('host');
  const trackUrl=base+'/driver.html?token='+trackToken;
  let notificationSent=false,notificationError='';
  try{if(client&&whatsappReady){await client.sendMessage(driver.phone+'@s.whatsapp.net',{text:'✅ İş sana atandı.\n\n'+driverSafeJobSummary(job)+'\n\n📍 Durum ve konum bildirimi: '+trackUrl});notificationSent=true;}else notificationError='WhatsApp bağlı değil; atama kaydedildi ancak şoföre mesaj gönderilemedi.';}
  catch(e){notificationError='Atama kaydedildi ancak bildirim gönderilemedi: '+e.message;lastError=notificationError;}
  addActivity('İş şoföre atandı: '+(driver.name||driver.phone));res.json({ok:true,trackUrl,notificationSent,notificationError});
});
const TRACK_STATUSES=['KABUL EDILDI','YOLA CIKTI','YOLCU ALINDI','TAMAMLANDI','IPTAL'];
function findTrackedJob(token){return db.jobs.find(j=>j.trackToken===token);}
app.get('/api/driver-track/:token',(req,res)=>{
  const job=findTrackedJob(req.params.token);if(!job)return res.status(404).json({error:'Takip bağlantısı geçersiz'});
  res.json({ok:true,job:{id:job.id,text:driverSafeJobSummary(job),origin:job.origin||'',destination:job.destination||'',price:job.price||'',vehicle:job.vehicle||'',distance:job.distance||'',status:job.tracking?.status||job.status||'ATANDI',history:job.tracking?.history||[]},driver:job.assignedDriver?{name:job.assignedDriver.name||''}:{}});
});
app.post('/api/driver-track/:token',(req,res)=>{
  const job=findTrackedJob(req.params.token);if(!job)return res.status(404).json({error:'Takip bağlantısı geçersiz'});
  const status=String(req.body?.status||'').toUpperCase();if(status&&!TRACK_STATUSES.includes(status))return res.status(400).json({error:'Geçersiz durum'});
  const now=new Date().toISOString();job.tracking=job.tracking||{status:'ATANDI',history:[]};
  if(status){job.tracking.status=status;job.status=status;job.tracking.history.unshift({status,at:now,by:'driver'});job.tracking.history=job.tracking.history.slice(0,50);
    const phone=normalizePhone(job.assignedDriver?.phone),driver=db.drivers[phone];
    if(driver){driver.status=['TAMAMLANDI','IPTAL'].includes(status)?'BOŞ':'DOLU';driver.updatedAt=now;if(['TAMAMLANDI','IPTAL'].includes(status))driver.activeJobId='';}
    addActivity('İş durumu '+status+': '+(job.assignedDriver?.name||phone));
  }
  const lat=Number(req.body?.lat),lng=Number(req.body?.lng);
  if(Number.isFinite(lat)&&Number.isFinite(lng)&&Math.abs(lat)<=90&&Math.abs(lng)<=180)job.location={lat,lng,accuracy:Number(req.body?.accuracy)||null,updatedAt:now};
  save();res.json({ok:true,status:job.tracking.status,location:job.location||null});
});
app.post('/api/jobs/:id/status',auth,(req,res)=>{
  const job=db.jobs.find(x=>x.id===req.params.id),status=String(req.body?.status||'').toUpperCase();
  if(!job)return res.status(404).json({error:'İş bulunamadı'});
  if(!['ATANDI','KABUL EDILDI','YOLA CIKTI','YOLCU ALINDI','TAMAMLANDI','IPTAL'].includes(status))return res.status(400).json({error:'Geçersiz durum'});
  const now=new Date().toISOString();job.status=status;job.tracking=job.tracking||{history:[]};job.tracking.status=status;job.tracking.history=job.tracking.history||[];
  job.tracking.history.unshift({status,at:now,by:'panel'});job.tracking.history=job.tracking.history.slice(0,50);
  const driver=db.drivers[normalizePhone(job.assignedDriver?.phone)];if(driver){driver.status=['TAMAMLANDI','IPTAL'].includes(status)?'BOŞ':'DOLU';driver.updatedAt=now;if(['TAMAMLANDI','IPTAL'].includes(status))driver.activeJobId='';}
  addActivity('Panelden iş durumu güncellendi: '+status);save();res.json({ok:true});
});

app.post('/api/drivers', auth, (req,res) => {
  const { phone, name, vehicle, note, district } = req.body || {};
  const key = normalizePhone(phone);
  if (key.length < 10) return res.status(400).json({ error:'Geçerli telefon numarası gerekli' });
  const old=db.drivers[key]||{};
  db.drivers[key] = { ...old, phone:key, name:name || old.name || 'İsimsiz şoför', vehicle:vehicle ?? old.vehicle ?? '', note:note ?? old.note ?? '', district:district ?? old.district ?? '', updatedAt:new Date().toISOString(), source:old.source || 'panel' };
  save(); res.json({ ok:true, driver:db.drivers[key] });
});
app.post('/api/passengers', auth, (req,res) => {
  const {phone,name,note}=req.body||{},key=normalizePhone(phone);
  if(key.length<10)return res.status(400).json({error:'Geçerli yolcu telefon numarası gerekli'});
  db.passengers=db.passengers||{};
  const old=db.passengers[key]||{};
  db.passengers[key]={...old,phone:key,name:String(name||old.name||'İsimsiz yolcu').trim(),note:String(note??old.note??'').trim(),createdAt:old.createdAt||new Date().toISOString(),updatedAt:new Date().toISOString(),source:old.source||'panel'};
  save();res.json({ok:true,passenger:db.passengers[key]});
});
app.put('/api/passengers/:phone', auth, (req,res) => {
  const key=normalizePhone(req.params.phone),old=(db.passengers||{})[key];
  if(!old)return res.status(404).json({error:'Yolcu bulunamadı'});
  const {name,note}=req.body||{};
  db.passengers[key]={...old,name:name??old.name,note:note??old.note,updatedAt:new Date().toISOString()};
  save();res.json({ok:true,passenger:db.passengers[key]});
});
app.post('/api/jobs/:id/passenger', auth, (req,res) => {
  const job=db.jobs.find(x=>x.id===req.params.id),key=normalizePhone(req.body?.phone);
  const passenger=(db.passengers||{})[key];
  if(!job)return res.status(404).json({error:'İş bulunamadı'});
  if(!passenger)return res.status(404).json({error:'Kayıtlı yolcu bulunamadı'});
  job.passenger={name:passenger.name,phone:passenger.phone};
  passenger.updatedAt=new Date().toISOString();
  save();addActivity('Yolcu işe bağlandı: '+passenger.name+' · '+(job.origin||'')+' → '+(job.destination||''));
  res.json({ok:true,passenger:job.passenger});
});
app.put('/api/drivers/:phone', auth, (req,res) => {
  const key=normalizePhone(req.params.phone),old=db.drivers[key];
  if(!old)return res.status(404).json({error:'Şoför bulunamadı'});
  const {name,vehicle,note,district,status}=req.body||{};
  if(status!==undefined && !['BOŞ','DOLU'].includes(String(status).toUpperCase()))return res.status(400).json({error:'Geçersiz şoför durumu'});
  db.drivers[key]={...old,name:name??old.name,vehicle:vehicle??old.vehicle,note:note??old.note,district:district??old.district,status:status?String(status).toUpperCase():old.status,updatedAt:new Date().toISOString()};
  save();res.json({ok:true,driver:db.drivers[key]});
});

function addActivity(text) {
  db.activity.unshift({ at:new Date().toISOString(), text });
  db.activity = db.activity.slice(0,300);
  save();
}
function normalizePhone(raw) {
  let digits=String(raw||'').replace(/\D/g,'');
  if(digits.startsWith('00'))digits=digits.slice(2);
  if(digits.length===11 && digits.startsWith('0'))digits='90'+digits.slice(1);
  else if(digits.length===10)digits='90'+digits;
  return digits;
}
// Canonicalize existing Turkish driver keys once, merging duplicate 05xx/90 5xx records.
let driverKeysChanged=false;
const normalizedDrivers={};
for(const [oldKey,driver] of Object.entries(db.drivers||{})){
  const key=normalizePhone(driver?.phone||oldKey);
  if(!key)continue;
  normalizedDrivers[key]={...(normalizedDrivers[key]||{}),...driver,phone:key};
  if(key!==oldKey)driverKeysChanged=true;
}
if(driverKeysChanged){db.drivers=normalizedDrivers;save();console.log('DRIVER PHONE KEYS NORMALIZED:',Object.keys(db.drivers).length);}
function recordDriver(phone, name, message) {
  const key = normalizePhone(phone);
  if (key.length < 10) return;
  const old = db.drivers[key] || {};
  db.drivers[key] = { ...old, phone:key, name:old.name || name || 'WhatsApp şoförü', lastMessage:String(message || '').slice(0,300), updatedAt:new Date().toISOString(), source:old.source || 'whatsapp' };
  save();
}
function usableGroupName(value) {
  // Turkish capital dotted İ must normalize to plain i; /i alone does not
  // reliably match the stored placeholder 'İsimsiz grup'.
  const name=String(value||'').trim().normalize('NFKC').toLocaleLowerCase('tr-TR');
  return !!name && name !== 'isimsiz grup' && name !== 'siz grup';
}
function upsertGroup(group) {
  const id = group?.id || group?.jid;
  if (!id || !String(id).endsWith('@g.us')) return;
  const previous = db.groups[id] || {};
  const incomingName=[group.subject,group.name].find(usableGroupName);
  db.groups[id] = {
    id,
    // Never let a placeholder overwrite a real name, and allow later metadata to replace placeholders.
    name:incomingName || (usableGroupName(previous.name) ? previous.name : 'İsimsiz grup'),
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

    // Only query metadata for groups the account currently belongs to.
    // Rotate through unnamed groups in small batches to avoid WhatsApp rate limits.
    const metadataTargets=list
      .map(group=>[group?.id || group?.jid,group])
      .filter(([id])=>id && id.endsWith('@g.us') && !usableGroupName(db.groups[id]?.name));
    let metadataUpdated=0;
    const cursorId=db.groupMetadataCursorId || '';
    let cursorIndex=metadataTargets.findIndex(([id])=>id===cursorId);
    if(cursorIndex<0) cursorIndex=0;
    let attempted=0;
    for(let step=0;step<Math.min(5,metadataTargets.length);step++) {
      const index=(cursorIndex+step)%metadataTargets.length;
      const [id,group]=metadataTargets[index];
      try {
        const metadata=await client.groupMetadata(id);
        attempted++;
        if(usableGroupName(metadata?.subject)) {
          upsertGroup({...metadata,...group,id,subject:metadata.subject});
          metadataUpdated++;
        }
      } catch(e) {
        const message=String(e.message||e);
        console.warn('GROUP METADATA unavailable:',id,message);
        if(/rate-overlimit|rate.?limit|too many requests/i.test(message)) break;
        attempted++;
      }
      if(step<Math.min(5,metadataTargets.length)-1) {
        await new Promise(resolve=>setTimeout(resolve,10000));
      }
    }
    const nextIndex=(cursorIndex+attempted)%Math.max(metadataTargets.length,1);
    db.groupMetadataCursorId=metadataTargets[nextIndex]?.[0] || '';
    save();
    const stillUnnamed=list.filter(group=>{
      const id=group?.id || group?.jid;
      return id && !usableGroupName(db.groups[id]?.name);
    }).length;
    groupMetadataPending=stillUnnamed>0;
    addActivity('WhatsApp grupları eşitlendi: ' + list.length + ' · isim güncellendi: ' + metadataUpdated);
    console.log('GROUP SYNC: tamamlandı', {total:list.length,metadataUpdated,stillUnnamed,metadataCursor:db.groupMetadataCursorId});
    return list.length;
  })().catch(e => {
    console.error('GROUP SYNC ERROR:',e.stack || e.message);
    throw e;
  }).finally(() => { groupSyncPromise=null; });
  return groupSyncPromise;
}
function scheduleGroupMetadataSync(delay=60000) {
  setTimeout(async()=>{
    if(!client || !whatsappReady) return scheduleGroupMetadataSync(60000);
    try {
      await syncGroups();
    } catch(e) {
      lastError='Grup isimleri eşitlenemedi: '+e.message;
      console.error('GROUP METADATA BACKGROUND SYNC:',e.message);
    }
    if(groupMetadataPending) scheduleGroupMetadataSync(60000);
  },delay);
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
  const raw = String(text || '');
  const lines = raw.split(/\r?\n/).map(x => x.trim()).filter(Boolean);
  if (!lines.length) return null;

  const job = { raw };
  const cleanValue = value => String(value || '')
    .replace(/^[\s*_\u007e\`|•·▪▫►▶➤📍🚘🚗➡️👉🟢🔴🟠🔵⚡💰🏁:*_-]+/u, '')
    .replace(/[\s*_\u007e\`|•·▪▫►▶➤📍🚘🚗➡️👉🟢🔴🟠🔵⚡💰🏁:*_-]+$/u, '')
    .replace(/\s+/g, ' ')
    .trim();

  const setIfEmpty = (key, value) => {
    const v = cleanValue(value);
    if (v && !job[key]) job[key] = v;
  };

  // First read explicit "from / to" fields, regardless of emoji or Markdown decoration.
  for (const originalLine of lines) {
    const line = originalLine.replace(/[*_\u007e\`]/g, '').trim();
    const kv = line.match(/^[^\p{L}\p{N}]*([\p{L}\p{N}][^:：=]{0,45}?)\s*[:：=]\s*(.+?)\s*$/u);
    if (!kv) continue;
    const key = normalizeText(kv[1]);
    const value = cleanValue(kv[2]);
    if (/^(cikis|nereden|kalkis|alis|alinacak yer|alis noktasi|baslangic|pickup|from)$/.test(key)) setIfEmpty('origin', value);
    if (/^(varis|nereye|birakilis|birakilacak yer|varis noktasi|hedef|destination|dropoff|to|bitis)$/.test(key)) setIfEmpty('destination', value);
    if (/^(guzergah|rota|route|hat|yolculuk)$/.test(key)) {
      const routeParts = splitRoute(value);
      if (routeParts) {
        setIfEmpty('origin', routeParts[0]);
        setIfEmpty('destination', routeParts[1]);
      }
    }
    if (/^(ucret|fiyat|tutar|price)$/.test(key)) setIfEmpty('price', value);
    if (/^(km|mesafe|distance)$/.test(key)) setIfEmpty('distance', value);
    if (/^(arac|arac tipi|vehicle)$/.test(key)) setIfEmpty('vehicle', value);
  }

  function splitRoute(value) {
    const cleaned = cleanValue(String(value || '')
      .replace(/^(?:g[uü]zerg[aâ]h|rota|route|hat|yolculuk)\s*[:：=-]\s*/i, ''));
    // WhatsApp ads use arrows, slash, pipe, and hyphens both with and without spaces.
    const parts = cleaned.split(/\s*(?:➡️?|➜|➝|→|➔|➤|➞|⟶|->|=>|>|–|—|\/|\|)\s*|\s*-\s*/u)
      .map(cleanValue).filter(Boolean);
    return parts.length >= 2 ? [parts[0], parts.slice(1).join(' → ')] : null;
  }

  // Then inspect every line for a combined route. Strip formatting before testing,
  // since WhatsApp bold/italic markers often wrap the entire route label.
  for (const originalLine of lines) {
    if (job.origin && job.destination) break;
    let line = originalLine
      .replace(/[*_\u007e\`]/g, '')
      .replace(/[👉📍🚘🚗🟢🔴🟠🔵⚡💰🏁⭐🔥]/gu, ' ')
      .replace(/^[\s|•·▪▫►▶➤]+/u, '')
      .replace(/^\s*(?:g[uü]zerg[aâ]h|rota|route|hat|yolculuk)\s*[:：=-]\s*/iu, '')
      .replace(/\s+/g, ' ')
      .trim();
    if (!line || /^[\d\s.,+₺tlTL]+$/u.test(line)) continue;
    line = line.replace(/\s+\d[\d.,]*(?:\s*\+)?\s*(?:t+l+|₺)?\s*$/iu, '').trim();
    const parts = splitRoute(line);
    if (parts) {
      setIfEmpty('origin', parts[0]);
      setIfEmpty('destination', parts[1]);
    }
  }

  // Some source groups post the route as two separate location lines followed by a bare fare:
  // BAĞCILAR GÖZTEPE
  // ŞİŞLİ
  // 800
  // Treat this as a route only when the two lines immediately before a standalone fare
  // both look like place names; do not guess from arbitrary prose.
  if (!job.origin || !job.destination) {
    const isPlaceLine = value => {
      const cleaned = cleanValue(String(value || '')
        .replace(/[📍🚘🚗👉➡️➜⭐🔥⚡💰🏁]/gu, ' ')
        .replace(/[*_~`]/g, ' '));
      const normalized = normalizeText(cleaned);
      const words = cleaned.split(/\s+/).filter(Boolean);
      const excluded = /^(acil|vip|bayan|bay|erkek|kadin|personel|transfer|yolcu|musteri|sofor|surucu|arac|is|isimiz|gidis|donus|tek yon|gidiş dönüş|ucret|fiyat|not|detay|iletisim|telefon|whatsapp|bagaj|koltuk|km)$/;
      return cleaned.length >= 2 && cleaned.length <= 45 &&
        words.length >= 1 && words.length <= 5 &&
        /^[\p{L}][\p{L}\s.'’()-]*$/u.test(cleaned) &&
        !excluded.test(normalized);
    };
    const fareOnly = /^(?:₺\s*)?\d{2,6}(?:[.,]\d+)?\s*(?:tl|₺)?\s*\+*$/iu;
    const separatorsOnly = /^[\s━─═_*-]+$/u;
    for (let i = lines.length - 1; i >= 0; i--) {
      if (!fareOnly.test(lines[i].replace(/[*_~`]/g, '').trim())) continue;
      const beforeFare = lines.slice(0, i).filter(line => !separatorsOnly.test(line));
      if (beforeFare.length < 2) continue;
      const from = beforeFare[beforeFare.length - 2];
      const to = beforeFare[beforeFare.length - 1];
      if (isPlaceLine(from) && isPlaceLine(to)) {
        setIfEmpty('origin', from);
        setIfEmpty('destination', to);
        break;
      }
    }
  }

  // Also recognize compact source-group routes where the origin suffix is attached
  // to the final origin word and the destination has no directional suffix:
  // "ESENYURT KIRACTAN ESENYURT MEHTERÇEŞME 350 TL".
  if (!job.origin || !job.destination) {
    for (const originalLine of lines) {
      let line = originalLine.replace(/[*_~\`]/g, ' ').replace(/\s+/g, ' ').trim();
      line = line.replace(/\s+\d[\d.,]*(?:\s*\+)?\s*(?:t+l+|₺)?\s*$/iu, '').trim();
      const m = line.match(/^(.+?)\s+([\p{L}]+?)(?:['’]?(?:dan|den|tan|ten))\s+(.+)$/iu);
      if (!m) continue;
      const origin = cleanValue(m[1] + ' ' + m[2]);
      const destination = cleanValue(m[3]);
      const words = (origin + ' ' + destination).split(/\s+/).filter(Boolean);
      if (words.length >= 3 && origin.length >= 3 && destination.length >= 3) {
        setIfEmpty('origin', origin);
        setIfEmpty('destination', destination);
        break;
      }
    }
  }

  // Recognize natural-language "X'dan Y'ye" / "X'den Y'ye" route descriptions.
  if (!job.origin || !job.destination) {
    for (const line of lines) {
      const m = line.replace(/[*_\u007e\`]/g, '').match(/(?:^|\s)([\p{L}][\p{L}\s.'’-]{1,35}?)(?:['’](?:dan|den|tan|ten)|(?:dan|den|tan|ten))\s+([\p{L}][\p{L}\s.'’-]{1,35}?)(?:['’](?:ya|ye|a|e)|(?:ya|ye|a|e))(?:\s|$)/iu);
      if (m) {
        setIfEmpty('origin', m[1]);
        setIfEmpty('destination', m[2]);
        break;
      }
    }
  }

  const all = normalizeText(raw);
  const km = raw.match(/\b\d+(?:[.,]\d+)?\s*km\b/i);
  if (km) job.distance = km[0];

  if (!job.price) {
    const labelledPrice = raw.match(/(?:ucret|fiyat|tutar|price)\s*[:：=-]?\s*(\d[\d.,]*(?:\s*\+)?\s*(?:tl|₺)?)/iu);
    const fare = labelledPrice || raw.match(/\b(\d{3,6}(?:[.,]\d+)?\s*(?:tl|₺)?\s*\+*)/i);
    if (fare) job.price = fare[1].trim();
  }

  if (!job.origin && !job.destination && !job.price) {
    const context = /\b(transfer|sofor|personel|havalimani|havaalani|airport|yolcu|musteri|arac lazim|is var|is aktarimi)\b/.test(all);
    if (!context) return null;
  }
  job.createdAt = new Date().toISOString();
  return job;
}
function isJobPost(text) {
  const raw = String(text || '').trim();
  if (!raw) return false;
  if (parseJob(raw)) return true;
  const normalizedText = normalizeText(raw);
  const hasFare = /\b\d{2,}(?:[.,]\d+)?\s*(?:tl|₺)?\s*\+?\s*(?:\d{2,})?\s*\+?\b/i.test(raw) ||
    /\b\d{3,}\s*(?:tl|₺)\b/i.test(raw);
  const hasDistance = /\b\d+(?:[.,]\d+)?\s*km\b/i.test(raw);
  const hasJobContext = /\b(acil|kayitli|bayan|bay|vip|transfer|havalimani|havaalani|airport|saw|semt ici|sehir ici|sehirler arasi|gidis donus|tek yon|al is|birakis|yolcu|musteri|personel|otel|ucus|sofor|surucu|is aktarimi)\b/i.test(normalizedText);
  if (hasDistance && hasFare && hasJobContext) return true;
  const lines = raw.split(/\r?\n/).map(line => line.trim()).filter(Boolean);
  const routeWithFare = lines.some(line =>
    /(?:\/\/|\/|👉|➡️|→|[-–—])/.test(line) && /\d{2,}(?:[.,]\d+)?\s*\+/.test(line)
  );
  if (routeWithFare) return true;
  const shortRoute = lines.some(line =>
    /^.{2,}?\s*[-–—→>]\s*[\p{L}\d ().]+?\s+\d{2,}(?:[.,]\d+)?\s*\+?$/iu.test(line)
  );
  const compactDistrictRoute = lines.some(line => {
    const cleaned = line.replace(/[👉➡️→]/gu, ' ').replace(/[⭐🔥⚡📍💰🏁]/gu, ' ').replace(/\s+/g, ' ').trim();
    return /^[\p{L}\d][\p{L}\d.'’()/-]*(?:\s+[\p{L}\d][\p{L}\d.'’()/-]*){1,6}\s+\d[\d.,]*(?:\s*\+\s*\d[\d.,]*)*\s*\+*$/iu.test(cleaned);
  });
  if (shortRoute || compactDistrictRoute) return true;
  const explicitJob = /\b(is var|isimiz var|yeni is|is aktarimi|transfer|arac lazim|sofor lazim|surucu lazim|yolcu)\b/i.test(normalizedText);
  const hasRouteOrTripDetail = /[-–—→>]/.test(raw) || hasDistance ||
    /\b(saw|havalimani|havaalani|airport|gidis|donus|semt ici|km|yolcu)\b/i.test(normalizedText);
  return explicitJob && (hasFare || hasRouteOrTripDetail);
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
function getQuotedMessageId(message) {
  const wrapped = unwrapMessage(message?.message || {});
  return [
    wrapped.extendedTextMessage?.contextInfo?.stanzaId,
    wrapped.imageMessage?.contextInfo?.stanzaId,
    wrapped.videoMessage?.contextInfo?.stanzaId,
    wrapped.documentMessage?.contextInfo?.stanzaId
  ].find(Boolean) || null;
}

async function handleIncomingMessage(msg, sock, generation) {
  if (generation !== connectionGeneration || !msg?.message || msg.key?.fromMe || !whatsappReady) return;
  const messageTimestamp=Number(msg.messageTimestamp||0);
  if(messageTimestamp && liveMessagesSince && messageTimestamp<liveMessagesSince)return;
  const key = msg.key || {};
  const remote = key.remoteJid || '';
  if (!remote || remote === 'status@broadcast' || remote.endsWith('@broadcast')) return;
  if (db.botActive === false) return;

  const isGroup = remote.endsWith('@g.us');
  const isPrivate = remote.endsWith('@s.whatsapp.net') || remote.endsWith('@lid');
  if (!isGroup && !isPrivate) return;

  const phoneJid = isGroup
    ? [key.participantAlt, key.participant].find(x => typeof x === 'string' && x.endsWith('@s.whatsapp.net'))
    : [key.remoteJidAlt, remote].find(x => typeof x === 'string' && x.endsWith('@s.whatsapp.net'));
  const senderJid = phoneJid || (isGroup ? (key.participantAlt || key.participant || '') : remote);
  const phone = jidPhone(phoneJid || senderJid);
  const name = msg.pushName || '';
  const body = String(extractMessageText(msg.message) || '').trim();
  const normalized = normalizeText(body);
  const now = new Date().toISOString();

  // Private chat: driver availability registration/update, as in ARKON.
  if (isPrivate) {
    const availability = body.match(/^(?:(.+?)\s+)?(boş|bos)$/i);
    if (phone.length >= 10 && availability) {
      const old = db.drivers[phone] || {};
      const district = (availability[1] || old.district || '').trim();
      db.drivers[phone] = {
        ...old, phone, name: old.name || name || 'WhatsApp şoförü',
        district, districtKey: district ? normalizeText(district) : (old.districtKey || ''),
        status: 'BOŞ', updatedAt: now, source: old.source || 'whatsapp'
      };
      addActivity('Şoför BOŞ kaydedildi: ' + (name || phone) + (district ? ' · ' + district : ''));
      try { await sock.sendMessage(remote, { text: '✅ ' + (district || 'Müsait') + ' için BOŞ olarak kaydedildin. DOLU yazınca durumun güncellenecek.' }); } catch(e) {}
      save();
      return;
    }
    if (phone.length >= 10 && /^dolu$/i.test(normalized)) {
      const old = db.drivers[phone] || {};
      db.drivers[phone] = { ...old, phone, name: old.name || name || 'WhatsApp şoförü', status: 'DOLU', updatedAt: now, source: old.source || 'whatsapp' };
      addActivity('Şoför DOLU oldu: ' + (name || phone));
      try { await sock.sendMessage(remote, { text: '✅ DOLU olarak güncellendin.' }); } catch(e) {}
      save();
      return;
    }
    // Save ordinary private replies too; a message without a quoted job is not assigned to a specific job.
    if (phone.length >= 10 && body) {
      const old = db.drivers[phone] || {};
      db.drivers[phone] = { ...old, phone, name:old.name || name || 'WhatsApp şoförü', lastMessage:body.slice(0,300), lastSeenAt:now, updatedAt:now, source:old.source || 'whatsapp' };
      save();
    }
    return;
  }

  const groupName = db.groups[remote]?.name || 'WhatsApp grubu';
  if (!db.groups[remote]) {
    db.groups[remote] = { id:remote, name:groupName, participants:0 };
    save();
  }

  // Destination group driver status messages: "Beylikdüzü BOŞ", "BOŞ", or "DOLU".
  if (db.routing?.targetGroupId === remote && phone.length >= 10) {
    const availability = body.match(/^(?:(.+?)\s+)?(boş|bos)$/i);
    if (availability || /^dolu$/i.test(normalized)) {
      const old = db.drivers[phone] || {};
      const district = (availability?.[1] || old.district || '').trim();
      const isAvailable = Boolean(availability);
      db.drivers[phone] = {
        ...old, phone, name:old.name || name || 'WhatsApp şoförü',
        district, districtKey:district ? normalizeText(district) : (old.districtKey || ''),
        status:isAvailable ? 'BOŞ' : 'DOLU',
        updatedAt:now, source:old.source || 'whatsapp'
      };
      addActivity('Şoför ' + db.drivers[phone].status + ' kaydedildi: ' + (name || phone) + (district ? ' · ' + district : ''));
      save();
      try {
        await sock.sendMessage(remote, { text:isAvailable
          ? '✅ ' + (db.drivers[phone].name || phone) + ' BOŞ olarak kaydedildi.' + (district ? ' Bölge: ' + district : '')
          : '✅ ' + (db.drivers[phone].name || phone) + ' DOLU olarak kaydedildi.' });
      } catch(e) {}
      return;
    }
  }

  // Any driver's reply to a forwarded DGNBT job is saved as a contactable lead.
  if (db.routing?.targetGroupId === remote) {
    const quotedId = getQuotedMessageId(msg);
    if (quotedId && body && phone.length >= 10) {
      const requested = db.jobs.find(j => j.forwardedMessageId === quotedId && j.targetGroupId === remote);
      if (requested) {
        const driver = db.drivers[phone] || {
          phone, name:name || 'WhatsApp şoförü', status:'BOŞ',
          source:'whatsapp', registered:true, updatedAt:now
        };
        driver.phone = phone;
        driver.name = driver.name || name || 'WhatsApp şoförü';
        driver.registered = true;
        driver.lastMessage = body.slice(0,300);
        driver.updatedAt = now;
        db.drivers[phone] = driver;
        requested.leads ||= [];
        const existing = requested.leads.find(x => x.phone === phone && ['BEKLIYOR','ATANDI'].includes(x.status));
        if (existing) {
          existing.replyText = body.slice(0,500);
          existing.lastReplyAt = now;
        } else {
          requested.leads.push({ phone, name:driver.name, status:'BEKLIYOR', replyText:body.slice(0,500), createdAt:now });
        }
        addActivity('İlan yanıtı alındı: ' + driver.name + ' (' + phone + ') · ' + (requested.origin || 'İlan'));
        save();
        return;
      }
    }
  }

  // Only selected source groups are treated as passenger/job-ad sources.
  const sourceIds = Array.isArray(db.routing?.sourceGroupIds) ? db.routing.sourceGroupIds : [];
  const selected = db.routing?.enabled === true && sourceIds.includes(remote);
  if (isGroup) {
    console.log('INCOMING GROUP MESSAGE:', JSON.stringify({
      group: groupName, groupId: remote, upsertMessageId: key.id || '',
      selected, routingEnabled: db.routing?.enabled === true,
      selectedSourceCount: sourceIds.length, hasText: Boolean(body),
      preview: body.slice(0,180), acceptedByFilter: isJobPost(body),
      targetConfigured: Boolean(db.routing?.targetGroupId)
    }));
  }
  if (selected && isJobPost(body) && db.routing.targetGroupId) {
    const digest = jobFingerprint(body);
    if (!db.jobs.some(j => j.digest === digest && Date.now()-new Date(j.forwardedAt||0).getTime()<6*60*60*1000)) {
      const parsed = parseJob(body) || {};
      // Do not forward fare-only / source-name-only messages as job listings.
      // A valid transfer announcement must have both ends of its route.
      if (!parsed.origin || !parsed.destination) {
        addActivity('İlan aktarılmadı: güzergâh eksik · ' + groupName);
        console.log('DGNBT ROUTING SKIPPED: missing route', {
          group: groupName, preview: body.slice(0,180),
          origin: parsed.origin || '', destination: parsed.destination || ''
        });
        return;
      }
      const clean = cleanJobText(body);
      const route = parsed.origin || parsed.destination
        ? (parsed.origin || 'Belirtilmedi') + ' ➜ ' + (parsed.destination || 'Belirtilmedi')
        : '';
      // Include the complete privacy-cleaned source announcement after the parsed summary.
      // This prevents unparsed route, vehicle, passenger and trip notes from being discarded.
      const formatted = [
        '📡 *DGNBT | CANLI İŞ AKIŞI*',
        '━━━━━━━━━━━━━━━━━━',
        route ? '🚘 *' + route + '*' : '',
        parsed.price ? '💰 *' + parsed.price + (/\btl\b|₺/i.test(parsed.price) ? '' : ' TL') + '*' : '',
        parsed.distance ? '📏 ' + parsed.distance : '',
        parsed.vehicle ? '🚗 ' + parsed.vehicle : '',
        '📥 Kaynak: ' + groupName,
        '━━━━━━━━━━━━━━━━━━',
        '*İLAN DETAYLARI*',
        clean || 'Kaynak ilan metni boş.',
        '━━━━━━━━━━━━━━━━━━',
        '⚡ *DGNBT | AKILLI TRANSFER AĞI*'
      ].filter(Boolean).join('\n');
      try {
        const sent = await sock.sendMessage(db.routing.targetGroupId, { text:formatted });
        const job = {
          id:crypto.randomUUID(), digest, text:body, cleanText:clean,
          sourceGroupId:remote, sourceGroupName:groupName,
          origin:parsed.origin || '', destination:parsed.destination || '',
          price:parsed.price || '', distance:parsed.distance || '', vehicle:parsed.vehicle || '',
          forwardedAt:now, forwardedMessageId:sent?.key?.id || null,
          targetGroupId:db.routing.targetGroupId, status:'BEKLIYOR',
          notifiedDriverPhones:[], leads:[]
        };
        db.jobs.unshift(job);
        db.jobs = db.jobs.slice(0,1000);
        addActivity('İlan aktarıldı: ' + groupName + ' · ' + (job.origin || 'Güzergâh yok') + ' → ' + (job.destination || '') + ' · ' + (job.price || 'Ücret yok'));
        save();
      } catch(e) {
        console.error('JOB FORWARD FAILED:',e.stack || e.message);
        addActivity('İlan aktarılamadı: ' + groupName + ' · ' + e.message);
      }
    } else {
      addActivity('Tekrarlanan ilan atlandı: ' + groupName);
    }
    return;
  }
  save();
}
let freshReconnectInProgress=false;
async function startFreshPairing(reason,generation) {
  if(generation!==connectionGeneration || freshReconnectInProgress || shuttingDown) return;
  freshReconnectInProgress=true;
  whatsappReady=false;
  qrData=null;
  status='Yeni QR hazırlanıyor';
  lastError=reason;
  const stamp=Date.now();
  const archive=path.join(DATA_DIR,'whatsapp-oturum-arsiv-'+stamp);
  try {
    fs.mkdirSync(archive,{recursive:true});
    const preserve=[
      ['baileys-session',path.join(archive,'baileys-session')],
      ['baileys-keys.ndjson',path.join(archive,'baileys-keys.ndjson')],
      ['baileys-keys.ndjson.gz',path.join(archive,'baileys-keys.ndjson.gz')]
    ];
    for(const [name,destination] of preserve){
      const source=path.join(DATA_DIR,name);
      if(fs.existsSync(source)) fs.renameSync(source,destination);
    }
    fs.writeFileSync(path.join(DATA_DIR,'force-fresh-auth'),String(stamp));
    client=null;
    initializing=false;
    addActivity('Eski WhatsApp oturumu silinmeden arşivlendi; yeni QR hazırlanıyor.');
    console.log('WHATSAPP fresh pairing: old auth archived',archive);
    setTimeout(()=>{freshReconnectInProgress=false;startWhatsApp();},500);
  } catch(e) {
    freshReconnectInProgress=false;
    status='QR hazırlama hatası';
    lastError='Eski oturum arşivlenemedi: '+e.message;
    console.error('WHATSAPP fresh pairing failed:',e.stack||e.message);
  }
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
    const compressedJournal=authJournal+'.gz';
    const backupPointer=path.join(DATA_DIR,'baileys-keys-backup.json');
    const forceFreshAuth=fs.existsSync(path.join(DATA_DIR,'force-fresh-auth'));
    let journalFile=authJournal;
    let journalGzip=false;
    fs.mkdirSync(authDir,{recursive:true});

    // Compress the oversized append-only auth journal. First upload a verified
    // gzip backup to Railway Object Storage; only then reclaim the full volume.
    const s3Ready=!!(process.env.DGNBT_S3_ENDPOINT&&process.env.DGNBT_S3_BUCKET&&process.env.DGNBT_S3_ACCESS_KEY_ID&&process.env.DGNBT_S3_SECRET_ACCESS_KEY);
    const makeS3=()=>{const {S3Client}=require('@aws-sdk/client-s3');return new S3Client({region:process.env.DGNBT_S3_REGION||'auto',endpoint:process.env.DGNBT_S3_ENDPOINT,forcePathStyle:false,credentials:{accessKeyId:process.env.DGNBT_S3_ACCESS_KEY_ID,secretAccessKey:process.env.DGNBT_S3_SECRET_ACCESS_KEY}});};
    const backupKey='backups/baileys-keys-current.ndjson.gz';
    const {S3Client,GetObjectCommand,PutObjectCommand,HeadObjectCommand}=require('@aws-sdk/client-s3');
    const restoreCompressed=async()=>{
      const obj=await makeS3().send(new GetObjectCommand({Bucket:process.env.DGNBT_S3_BUCKET,Key:backupKey}));
      await pipeline(obj.Body,fs.createWriteStream(compressedJournal));
      console.log('Auth journal restored from object-storage backup');
    };
    if(!forceFreshAuth) {
    console.log('Auth journal recovery check:',JSON.stringify({s3Ready,rawExists:fs.existsSync(authJournal),compressedExists:fs.existsSync(compressedJournal)}));
    // If a local compressed journal exists, refresh it from the confirmed remote backup.
    // This avoids repeatedly loading a truncated gzip left by an interrupted full-disk write.
    if(s3Ready&&fs.existsSync(compressedJournal)){
      try{
        await makeS3().send(new HeadObjectCommand({Bucket:process.env.DGNBT_S3_BUCKET,Key:backupKey}));
        fs.unlinkSync(compressedJournal);
        await restoreCompressed();
        console.log('Local auth journal refreshed from confirmed object-storage backup');
      }catch(e){
        console.error('Auth journal remote backup unavailable; salvaging valid local journal rows:',e.message);
        if(!fs.existsSync(compressedJournal)) throw e;
        // Salvage directly into object storage: the local volume has no free space
        // for a second copy, so never create a temporary recovered journal on /data.
        const source=fs.createReadStream(compressedJournal);
        await new Promise((resolve,reject)=>{source.once('open',resolve);source.once('error',reject);});
        const input=source.pipe(zlib.createGunzip());
        const lines=require('readline').createInterface({input,crlfDelay:Infinity});
        const {Readable}=require('stream');
        let recoveredRows=0,skippedRows=0;
        async function* validJournalRows(){
          try{
            for await(const line of lines){
              if(!line)continue;
              try{JSON.parse(line);yield line+'\\n';recoveredRows++;}
              catch(e){skippedRows++;}
            }
          }catch(readError){
            console.error('Truncated journal tail ignored after salvage:',readError.message);
          }
        }
        const {Upload}=require('@aws-sdk/lib-storage');
        const recoveredStream=Readable.from(validJournalRows()).pipe(zlib.createGzip({level:9}));
        const upload=new Upload({client:makeS3(),params:{Bucket:process.env.DGNBT_S3_BUCKET,Key:backupKey,Body:recoveredStream,ContentType:'application/gzip'},queueSize:2,partSize:8*1024*1024});
        await upload.done();
        console.log('Salvaged auth journal backed up:',JSON.stringify({recoveredRows,skippedRows}));
        // The verified remote copy now exists; reclaim the corrupt local file and restore it.
        fs.unlinkSync(compressedJournal);
        await restoreCompressed();
        journalFile=compressedJournal;journalGzip=true;
        console.log('Auth journal restored from salvaged object-storage backup');
      }
    }
    if(!fs.existsSync(authJournal)&&!fs.existsSync(compressedJournal)&&s3Ready){
      try{await restoreCompressed();}catch(e){console.error('Auth journal backup restore failed:',e.message);}
    }
    if(!fs.existsSync(authJournal)&&!fs.existsSync(compressedJournal)&&s3Ready){
      try{await restoreCompressed();}catch(e){console.error('Auth journal backup restore failed:',e.message);}
    }
    }
    if(!forceFreshAuth && fs.existsSync(compressedJournal)){
      journalFile=compressedJournal;journalGzip=true;
      if(fs.existsSync(authJournal)){try{fs.unlinkSync(authJournal);console.log('Removed raw journal after compressed copy was present');}catch(e){}}
    } else if(!forceFreshAuth && fs.existsSync(authJournal)&&s3Ready){
      try{
        const clientS3=makeS3();
        const compressedStream=fs.createReadStream(authJournal).pipe(zlib.createGzip({level:9}));
        const {Upload}=require('@aws-sdk/lib-storage');
        const upload=new Upload({client:clientS3,params:{Bucket:process.env.DGNBT_S3_BUCKET,Key:backupKey,Body:compressedStream,ContentType:'application/gzip'},queueSize:2,partSize:8*1024*1024});
        await upload.done();
        console.log('Auth journal backup uploaded to object storage');
        // The complete remote backup is durable before the full local file is removed.
        fs.unlinkSync(authJournal);
        await restoreCompressed();
        journalFile=compressedJournal;journalGzip=true;
        console.log('Auth journal compacted safely:',JSON.stringify({compressedBytes:fs.statSync(compressedJournal).size,backupKey}));
      }catch(e){
        console.error('Auth journal compression/backup failed:',e.message);
        if(!fs.existsSync(authJournal)&&!fs.existsSync(compressedJournal)){
          try{await restoreCompressed();journalFile=compressedJournal;journalGzip=true;}catch(re){console.error('Auth journal recovery failed:',re.message);}
        }
      }
    }
    const BufferJSON=baileys.BufferJSON;
    const keyTypes=['app-state-sync-key','app-state-sync-version','sender-key-memory','device-list','identity','sender-key','pre-key','session','message','lid','tctoken'];
    const keyMap=new Map();
    if(fs.existsSync(journalFile)){
      // Stream the append-only journal: reading/splitting the entire file can exhaust Node's heap.
      const rawInput=fs.createReadStream(journalFile);
      const decodedInput=journalGzip?rawInput.pipe(zlib.createGunzip()):rawInput;
      const lines=require('readline').createInterface({input:decodedInput,crlfDelay:Infinity});
      let badRows=0;
      for await (const line of lines){
        if(!line)continue;
        try{const item=JSON.parse(line,BufferJSON.reviver);if(item.d)keyMap.delete(item.f);else keyMap.set(item.f,item.v);}
        catch(e){badRows++;if(badRows<=5)console.error('Auth journal row skipped:',e.message);}
      }
      console.log('Auth journal loaded:',JSON.stringify({keys:keyMap.size,badRows}));
    }
    const credsPath=path.join(authDir,'creds.json');
    let creds=fs.existsSync(credsPath)?JSON.parse(fs.readFileSync(credsPath,'utf8'),BufferJSON.reviver):baileys.initAuthCreds();
    // The active creds.json is preserved; these interrupted-write leftovers are obsolete.
    for(const stale of ['creds.json.bak','creds.json.tmp']){try{fs.unlinkSync(path.join(authDir,stale));}catch(e){}}
    const authFiles=fs.readdirSync(authDir).filter(name=>(name.endsWith('.json')||name.endsWith('.json.bak'))&&!['creds.json','creds.json.bak'].includes(name));
    let migrated=0;
    const journalFd=journalGzip?null:fs.openSync(journalFile,'a');
    const migrationRows=[];
    try{
      for(const name of authFiles){
        const keyFile=name.endsWith('.json.bak')?name.slice(0,-4):name;
        const stem=keyFile.slice(0,-5);
        const type=keyTypes.find(t=>stem.startsWith(t+'-'));
        if(!type)continue;
        if(keyMap.has(keyFile)){try{fs.unlinkSync(path.join(authDir,name));}catch(e){}continue;}
        let value;
        try{value=JSON.parse(fs.readFileSync(path.join(authDir,name),'utf8'),BufferJSON.reviver);}catch(e){console.error('Auth key could not be read:',name,e.message);continue;}
        const row=JSON.stringify({f:keyFile,v:value},BufferJSON.replacer)+'\\n';
        if(journalGzip)migrationRows.push(row);else fs.writeSync(journalFd,row);
        keyMap.set(keyFile,value);
        try{fs.unlinkSync(path.join(authDir,name));}catch(e){}
        migrated++;
        if(!journalGzip&&migrated%1000===0)fs.fsyncSync(journalFd);
      }
      if(journalGzip&&migrationRows.length)fs.appendFileSync(journalFile,zlib.gzipSync(migrationRows.join('')));
      if(journalFd!==null)fs.fsyncSync(journalFd);
    } finally {if(journalFd!==null)fs.closeSync(journalFd);}
    if(migrated)console.log('Baileys auth keys safely migrated to compact journal:',migrated);
    // Keep the existing append-only journal in place. Rewriting a 350MB journal
    // needs extra volume space and previously exhausted the 450MB persistent volume.
    const journalBytes=fs.existsSync(journalFile)?fs.statSync(journalFile).size:0;
    console.log('Auth journal ready:',JSON.stringify({keys:keyMap.size,bytes:journalBytes,compressed:journalGzip}));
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
        if(rows.length){
          const payload=rows.join('\n')+'\n';
          fs.appendFileSync(journalFile,journalGzip?zlib.gzipSync(payload):payload);
        }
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
        liveMessagesSince=Math.floor(Date.now()/1000);
        reconnectAttempts=0;
        status='Bağlandı';
        qrData=null;
        lastError=null;
        const rawId=sock.user?.id || '';
        clientInfo={phone:rawId.split('@')[0].split(':')[0],name:sock.user?.name || ''};
        try{fs.unlinkSync(path.join(DATA_DIR,'force-fresh-auth'));}catch(e){}
        freshReconnectInProgress=false;
        addActivity('WhatsApp bağlantısı hazır');
        console.log('WHATSAPP EVENT: open',clientInfo);
        setTimeout(async()=>{
          try { await syncGroups(); }
          catch(e) { lastError='Grup listesi alınamadı: '+e.message; console.error('group sync:',e.message); }
          if(groupMetadataPending) scheduleGroupMetadataSync(60000);
        },5000);
      }
      if (connection==='close') {
        whatsappReady=false;
        initializing=false;
        const error=lastDisconnect?.error;
        const code=error?.output?.statusCode;
        console.error('WHATSAPP EVENT: close',code,error?.message || error);
        if (code===DisconnectReason?.loggedOut && !/conflict/i.test(String(error?.message || ''))) {
          startFreshPairing('WhatsApp oturumu kapatılmış; yeni QR eşleştirmesi başlatılıyor.',generation);
        } else scheduleReconnect(error?.message || 'Bağlantı kesildi',generation);
      }
    });
    sock.ev.on('groups.upsert',groups=>{ for(const group of groups||[]) upsertGroup(group); save(); });
    sock.ev.on('groups.update',updates=>{
      for(const update of updates||[]) {
        const old=db.groups[update.id] || {id:update.id,name:'İsimsiz grup',participants:0};
        db.groups[update.id]={...old,name:usableGroupName(update.subject) ? update.subject : old.name};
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
    // Deliberately ignore historical message sync; only live incoming messages are processed.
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
