import 'dotenv/config';
import express from 'express';
import pino from 'pino';
import process from 'node:process';
import { MongoClient } from 'mongodb';
import makeWASocket, {
  DisconnectReason,
  makeCacheableSignalKeyStore,
  downloadMediaMessage,
  WAMessageStubType,
} from '@whiskeysockets/baileys';
import { useMongoAuthState } from './auth.js';

const APP_NAME = 'KYZEN';
const APP_VERSION = '3.4.0';
const DEVELOPER = 'Derisdecloner_x4';
const logger = pino({ level: process.env.LOG_LEVEL || 'info' });
const app = express();
app.disable('x-powered-by');
const PORT = Number(process.env.PORT || 10000);
const PHONE_NUMBER = String(process.env.PHONE_NUMBER || '').replace(/\D/g, '');
const ADMIN_NUMBER = String(process.env.ADMIN_NUMBER || '').replace(/\D/g, '');
const MONGODB_URI = process.env.MONGODB_URI;
const DB_NAME = process.env.MONGODB_DB || 'mindora';
if (!/^\d{8,15}$/.test(PHONE_NUMBER)) throw new Error('PHONE_NUMBER is required (digits with country code).');
if (!/^\d{8,15}$/.test(ADMIN_NUMBER)) throw new Error('ADMIN_NUMBER is required (digits with country code).');
if (!MONGODB_URI) throw new Error('MONGODB_URI is required.');

let mongoClient, db, users, settingsCollection, adminLogs, systemLogs, authCollection, deletedCache, viewOnceCache;
let socket = null, waState = 'starting', dbConnected = false, connectInProgress = false;
let shuttingDown = false, pairingCodeRequested = false, reconnectTimer = null, reconnectAttempt = 0;
let globalSettings = { lockdown: false, antidelete: false, vv: false };
const seenIds = new Map();
const startedAt = Date.now();

const digits = (v) => String(v || '').replace(/\D/g, '');
const validPhone = (v) => /^\d{8,15}$/.test(digits(v));
const isPrivate = (jid) => typeof jid === 'string' && (jid.endsWith('@s.whatsapp.net') || jid.endsWith('@lid')) && !jid.endsWith('@g.us');
const phoneFromJid = (jid) => jid?.endsWith('@s.whatsapp.net') && validPhone(jid.split('@')[0]) ? digits(jid.split('@')[0]) : null;
const formatDuration = (n) => { let s=Math.max(0,Math.floor(n)); const d=Math.floor(s/86400); s%=86400; const h=Math.floor(s/3600); s%=3600; const m=Math.floor(s/60); s%=60; return [d&&`${d}d`,h&&`${h}h`,m&&`${m}m`,`${s}s`].filter(Boolean).join(' '); };
const shortError = (e) => String(e?.message || e || 'Unknown error').replace(/mongodb(?:\+srv)?:\/\/[^\s]+/gi,'[database URI hidden]').slice(0,400);

async function logError(scope, error) {
  logger.error({ scope, error: shortError(error) }, 'KYZEN error');
  if (systemLogs) await systemLogs.insertOne({ scope, message: shortError(error), createdAt: new Date() }).catch(() => {});
}
async function audit(actor, action, target = null) {
  await adminLogs.insertOne({ actor, action, target, createdAt: new Date() }).catch((e) => logError('audit', e));
}
async function initializeDatabase() {
  mongoClient = new MongoClient(MONGODB_URI, { maxPoolSize: 8, serverSelectionTimeoutMS: 15000 });
  await mongoClient.connect(); db = mongoClient.db(DB_NAME);
  users = db.collection('users'); settingsCollection = db.collection('settings');
  adminLogs = db.collection('admin_logs'); systemLogs = db.collection('system_logs');
  authCollection = db.collection('auth'); deletedCache = db.collection('antidelete_cache'); viewOnceCache = db.collection('view_once_events');
  await Promise.all([
    users.createIndex({ phone: 1 }, { unique: true }),
    adminLogs.createIndex({ createdAt: -1 }),
    systemLogs.createIndex({ createdAt: -1 }),
    systemLogs.createIndex({ createdAt: 1 }, { expireAfterSeconds: 1209600 }),
    deletedCache.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
    deletedCache.createIndex({ messageId: 1 }, { unique: true }),
    viewOnceCache.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
    viewOnceCache.createIndex({ messageId: 1 }, { unique: true }),
  ]);
  await settingsCollection.updateOne({ _id: 'global' }, { $setOnInsert: { lockdown: false, antidelete: false, vv: false } }, { upsert: true });
  const s = await settingsCollection.findOne({ _id: 'global' });
  globalSettings = { lockdown: Boolean(s?.lockdown), antidelete: Boolean(s?.antidelete), vv: Boolean(s?.vv) };
  await users.updateOne({ phone: ADMIN_NUMBER }, { $set: { role: 'admin', allowed: true, banned: false, updatedAt: new Date() }, $setOnInsert: { phone: ADMIN_NUMBER, displayName: DEVELOPER, customName: true, joinedAt: new Date() } }, { upsert: true });
  dbConnected = true; logger.info({ database: DB_NAME }, 'MongoDB connected');
}
async function setSetting(key, value) {
  await settingsCollection.updateOne({ _id: 'global' }, { $set: { [key]: Boolean(value), updatedAt: new Date() } }, { upsert: true });
  globalSettings[key] = Boolean(value);
}
function selfChatJid() {
  const raw = socket?.user?.id;
  if (!raw) return null;
  // Baileys may expose a device-qualified JID (number:device@s.whatsapp.net).
  return String(raw).replace(/:\d+(?=@)/, '');
}
async function sendText(_jid, text) {
  if (socket && waState === 'connected') {
    const destination = _jid;
    if (destination) await socket.sendMessage(destination, { text: String(text).slice(0, 3900) });
  }
}
function unwrap(message) {
  let m = message;
  for (let i=0; i<5 && m; i++) {
    if (m.ephemeralMessage?.message) m=m.ephemeralMessage.message;
    else if (m.documentWithCaptionMessage?.message) m=m.documentWithCaptionMessage.message;
    else break;
  }
  return m || {};
}
function getText(message) {
  const m=unwrap(message);
  return String(m.conversation || m.extendedTextMessage?.text || m.imageMessage?.caption || m.videoMessage?.caption || m.documentMessage?.caption || '').trim();
}
function isViewOnce(message) {
  const m=message || {};
  return Boolean(m.viewOnceMessage || m.viewOnceMessageV2 || m.viewOnceMessageV2Extension
    || m.imageMessage?.viewOnce || m.videoMessage?.viewOnce
    || m.ephemeralMessage?.message?.viewOnceMessage || m.ephemeralMessage?.message?.viewOnceMessageV2);
}
function getQuotedContext(message) {
  const m=unwrap(message);
  return m.extendedTextMessage?.contextInfo || m.imageMessage?.contextInfo || m.videoMessage?.contextInfo || m.documentMessage?.contextInfo || m.stickerMessage?.contextInfo || null;
}
function commandParts(text) {
  const t=String(text||'').trim(); if(!t.startsWith('.')) return null;
  const i=t.indexOf(' '); return { command:(i<0?t:t.slice(0,i)).toLowerCase(), args:i<0?'':t.slice(i+1).trim() };
}
async function senderPhone(message) {
  const k=message.key||{}; const list=[k.remoteJidAlt,k.participantAlt,k.remoteJid,k.participant];
  for(const x of list){const p=phoneFromJid(x); if(p) return p;}
  const lid=list.find(x=>typeof x==='string'&&x.endsWith('@lid'));
  if(lid&&socket?.signalRepository?.lidMapping?.getPNForLID){try{return phoneFromJid(await socket.signalRepository.lidMapping.getPNForLID(lid));}catch{}}
  return null;
}
async function adminHelp(jid) {
  return sendText(jid, `🔐 *KYZEN ADMIN COMMANDS*\n\n.add 2348012345678 — authorize a number\n.users [page] — list authorized users\n.user 2348012345678 — view user\n.delete user 2348012345678 — remove user\n.rename 2348012345678 Name — rename user\n.ban / .unban 2348012345678 — access control\n.count — count users\n.lockdown on/off — restrict non-admin access\n.antidelete on/off — detect and report deleted messages\n.vv on/off — notify when View Once media arrives\n.runtime / .health — runtime report\n.uptime / .ping / .memory / .database / .connection\n.logs — recent errors\n.helpadmin — this guide\n.restart — restart instructions\n.about — KYZEN information\n\nOnly the configured admin number can use admin commands.`);
}
async function userHelp(jid) {
  return sendText(jid, `🤖 *KYZEN — WHATSAPP UTILITIES*\n\n.getpp — reply to a private-chat message with this command, or react 🖼️. When used by the spare account in another chat, results go to its self-chat; admin-issued commands reply to the admin chat.\nReaction shortcuts: 🖼️ = .getpp; 👁️ = .vv.\n\n.antidelete is controlled by the admin: it can report and restore content the bot received and cached before a deletion.\n.vv is controlled by the admin: it detects View Once messages. Spare-account results and anti-delete reports go to the spare account's self-chat; admin-issued commands reply to the admin chat. Protected media is not copied.\n\n.help — this guide\n.about — bot information\n.status — connection status\n\n_Developed by ${DEVELOPER}_`);
}
async function adminUsers(jid, args) {
  const page=Math.max(1,Math.min(1000,parseInt(args,10)||1)), size=15;
  const total=await users.countDocuments({allowed:true});
  const rows=await users.find({allowed:true}).sort({joinedAt:1}).skip((page-1)*size).limit(size).toArray();
  if(!rows.length) return sendText(jid,`No users on page ${page}. Total: ${total}.`);
  const lines=rows.map((u,i)=>`${(page-1)*size+i+1}. *${u.displayName||u.whatsappName||'Unknown'}*\n${u.phone} · ${u.banned?'BANNED':u.role==='admin'?'ADMIN':'ACTIVE'}`);
  return sendText(jid,`👥 *KYZEN USERS — PAGE ${page}*\nTotal: ${total}\n\n${lines.join('\n\n')}\n\nNext: *.users ${page+1}*`);
}
async function runtime(jid) {
  const m=process.memoryUsage(); const authCount=await authCollection.countDocuments({});
  return sendText(jid,`🖥️ *KYZEN RUNTIME*\nStatus: ${waState==='connected'&&dbConnected?'ONLINE':'DEGRADED'}\nVersion: ${APP_VERSION}\nNode: ${process.version}\nUptime: ${formatDuration(process.uptime())}\nWhatsApp: ${waState}\nMongoDB: ${dbConnected?'connected':'disconnected'}\nSaved auth records: ${authCount}\nAnti-delete: ${globalSettings.antidelete?'ON':'OFF'}\nView Once detection: ${globalSettings.vv?'ON':'OFF'}\nMemory RSS: ${(m.rss/1048576).toFixed(1)} MB`);
}
async function adminCommand(jid, phone, command, args, started) {
  const target=digits(args.split(/\s+/)[0]||'');
  if(command==='.helpadmin') return adminHelp(jid);
  if(command==='.runtime'||command==='.health') return runtime(jid);
  if(command==='.restart') return sendText(jid,'Open Render → your KYZEN service → Manual Deploy or service controls → Restart.');
  if(command==='.uptime') return sendText(jid,`⏱️ Uptime: *${formatDuration(process.uptime())}*`);
  if(command==='.ping') return sendText(jid,`🏓 Processing latency: *${Date.now()-started} ms*`);
  if(command==='.memory'){const m=process.memoryUsage();return sendText(jid,`RSS: ${(m.rss/1048576).toFixed(1)} MB\nHeap: ${(m.heapUsed/1048576).toFixed(1)} MB`);}
  if(command==='.database') return sendText(jid,`MongoDB: *${dbConnected?'CONNECTED':'DISCONNECTED'}*`);
  if(command==='.connection') return sendText(jid,`WhatsApp: *${waState.toUpperCase()}*`);
  if(command==='.logs'){const rows=await systemLogs.find({}).sort({createdAt:-1}).limit(8).toArray();return sendText(jid,rows.length?rows.map((r,i)=>`${i+1}. ${r.scope}: ${r.message}`).join('\n'):'No recent errors.');}
  if(command==='.count'){const [a,b]=await Promise.all([users.countDocuments({allowed:true}),users.countDocuments({allowed:true,banned:true})]);return sendText(jid,`Allowed: ${a}\nBanned: ${b}`);}
  if(command==='.users') return adminUsers(jid,args);
  if(command==='.antidelete'||command==='.vv'||command==='.lockdown'){
    const v=args.toLowerCase(); if(!['on','off'].includes(v)) return sendText(jid,`Usage: *${command} on* or *${command} off*`);
    const key=command==='.antidelete'?'antidelete':command==='.vv'?'vv':'lockdown'; await setSetting(key,v==='on'); await audit(phone,`${key}_${v}`);
    const desc=key==='antidelete'?'Anti-delete':key==='vv'?'View Once detection':'Lockdown';
    return sendText(jid,`✅ ${desc} is now *${v.toUpperCase()}*.`);
  }
  if(command==='.add'){
    if(!validPhone(target)) return sendText(jid,'Usage: *.add 2348012345678*');
    if(target===ADMIN_NUMBER) return sendText(jid,'Admin already has access.');
    await users.updateOne({phone:target},{$set:{allowed:true,banned:false,addedBy:phone,updatedAt:new Date()},$setOnInsert:{phone:target,displayName:'Name not known yet',customName:false,joinedAt:new Date()}},{upsert:true});
    await audit(phone,'user_added',target); return sendText(jid,`✅ ${target} is now authorized.`);
  }
  if(command==='.user'){
    if(!validPhone(target)) return sendText(jid,'Usage: *.user 2348012345678*');
    const u=await users.findOne({phone:target}); return sendText(jid,u?`Number: ${u.phone}\nName: ${u.displayName||u.whatsappName||'Unknown'}\nAllowed: ${Boolean(u.allowed)}\nBanned: ${Boolean(u.banned)}`:'User not found.');
  }
  if(command==='.delete'){
    const match=args.match(/^user\s+([+\d\s()-]+)$/i), n=digits(match?.[1]||'');
    if(!validPhone(n)) return sendText(jid,'Usage: *.delete user 2348012345678*');
    if(n===ADMIN_NUMBER) return sendText(jid,'Admin cannot be deleted.');
    await users.deleteOne({phone:n}); await audit(phone,'user_deleted',n); return sendText(jid,`🗑️ Removed ${n} from the access list.`);
  }
  if(command==='.rename'){
    const m=args.match(/^([+\d\s()-]+)\s+(.+)$/), n=digits(m?.[1]||''), name=String(m?.[2]||'').trim().slice(0,50);
    if(!validPhone(n)||!name) return sendText(jid,'Usage: *.rename 2348012345678 Display Name*');
    const r=await users.updateOne({phone:n,allowed:true},{$set:{displayName:name,customName:true,updatedAt:new Date()}});return sendText(jid,r.matchedCount?`✅ Name saved: ${name}`:'User not found. Add them first.');
  }
  if(command==='.ban'||command==='.unban'){
    if(!validPhone(target)||target===ADMIN_NUMBER) return sendText(jid,`Usage: *${command} 2348012345678*`);
    const r=await users.updateOne({phone:target,allowed:true},{$set:{banned:command==='.ban',updatedAt:new Date()}});return sendText(jid,r.matchedCount?(command==='.ban'?'🚫 User banned.':'✅ User unbanned.'):'User not found.');
  }
  return null;
}
async function handleCommand(jid, phone, text, started) {
  const parsed=commandParts(text); if(!parsed) return false;
  const {command,args}=parsed; const admin=phone===ADMIN_NUMBER;
  if(command==='.about') { await sendText(jid,`🤖 *KYZEN*\nWhatsApp utility assistant powered by Node.js, Baileys and MongoDB.\n\nDeveloper: *${DEVELOPER}*\nVersion: *${APP_VERSION}*`); return true; }
  if(command==='.help'||command==='.start'||command==='.commands'){await userHelp(jid);return true;}
  if(command==='.status'){await sendText(jid,`KYZEN: ${waState}\nDatabase: ${dbConnected?'connected':'disconnected'}`);return true;}
  if(admin){const r=await adminCommand(jid,phone,command,args,started);if(r!==null)return true;}
  if(command.startsWith('.')){await sendText(jid,admin?'Unknown command. Use *.helpadmin*.':'Unknown command. Use *.help*.');return true;}
  return false;
}

// Interactive result destination is supplied by the caller: admin chat for admin-issued commands, spare self-chat for spare-originated utility actions.
async function handleGetPP(message, text, reacted = false, destinationOverride = null) {
  const parsed = commandParts(text);
  if (!reacted && parsed?.command !== '.getpp') return false;
  const chatJid = message.key?.remoteJid;
  const destination = destinationOverride || chatJid;
  const context = getQuotedContext(message.message);
  if (!isPrivate(chatJid) || (!reacted && !context?.stanzaId)) {
    await sendText(destination, "Reply to a person's message with *.getpp* or react 🖼️ to their message.");
    return true;
  }
  try {
    const url = await socket.profilePictureUrl(chatJid, 'image');
    if (!url) throw new Error('No profile picture URL');
    if (!destination) throw new Error('Could not determine the result destination');
    await socket.sendMessage(destination, { image: { url }, caption: `🖼️ Profile picture retrieved from ${phoneFromJid(chatJid) || 'the selected contact'}.` });
  } catch {
    await sendText(destination, '❌ No profile picture found.');
  }
  return true;
}
async function rememberViewOnce(message) {
  if (!message?.key?.id || !isViewOnce(message.message)) return;
  const jid = message.key.remoteJid;
  if (!isPrivate(jid)) return;
  await viewOnceCache.updateOne(
    { messageId: message.key.id },
    { $set: { messageId: message.key.id, jid, sender: message.key.participant || jid,
      createdAt: new Date(), expiresAt: new Date(Date.now() + 7 * 86400000) } },
    { upsert: true },
  );
}
async function notifyViewOnce(record, source = 'message', destination = selfChatJid()) {
  const who = record?.sender?.split('@')[0] || 'Contact';
  await sendText(destination, `👁️ *View Once ${source} detected*\nFrom: ${who}\nThe media is protected and has not been copied or retained.`);
}
async function handleVV(message, text, reacted = false, destinationOverride = null) {
  const parsed = commandParts(text);
  if (!reacted && parsed?.command !== '.vv') return false;
  const destination = destinationOverride || message.key?.remoteJid;
  const context = getQuotedContext(message.message);
  const targetId = reacted ? unwrap(message.message).reactionMessage?.key?.id : context?.stanzaId;
  if (!targetId) {
    await sendText(destination, 'Reply to a View Once message with *.vv* or react 👁️ to it.');
    return true;
  }
  const record = await viewOnceCache.findOne({ messageId: targetId });
  if (!record) {
    await sendText(destination, '👁️ No matching View Once message was found. It may have expired or was not received by KYZEN.');
    return true;
  }
  await notifyViewOnce(record, 'message selected', destination);
  return true;
}
async function handleReaction(message, destinationOverride = null) {
  const reaction = unwrap(message.message).reactionMessage;
  if (!reaction) return false;
  const emoji = String(reaction.text || '').trim();
  if (emoji === '🖼️') return handleGetPP(message, '', true, destinationOverride);
  if (emoji === '👁️') return handleVV(message, '', true, destinationOverride);
  return false;
}
function messageType(m) {
  const x=unwrap(m);
  if(x.imageMessage) return 'image'; if(x.videoMessage) return 'video'; if(x.audioMessage) return 'audio';
  if(x.stickerMessage) return 'sticker'; if(x.documentMessage) return 'document';
  if(x.conversation||x.extendedTextMessage?.text) return 'text'; return null;
}
async function cacheIncoming(message) {
  if(!globalSettings.antidelete || !message?.key?.id || message.key.fromMe || isViewOnce(message.message)) return;
  const jid=message.key.remoteJid; if(!isPrivate(jid)) return;
  const type=messageType(message.message); if(!type) return;
  const body={ text:getText(message.message), type, caption:'', mimetype:'', fileName:'', media:null };
  const m=unwrap(message.message);
  const mediaNode=m.imageMessage||m.videoMessage||m.audioMessage||m.stickerMessage||m.documentMessage;
  if(mediaNode){
    body.caption=String(mediaNode.caption||'').slice(0,1000); body.mimetype=mediaNode.mimetype||''; body.fileName=mediaNode.fileName||'';
    try { const buf=await downloadMediaMessage(message,'buffer',{}, {logger,reuploadRequest:socket.updateMediaMessage}); if(Buffer.isBuffer(buf)&&buf.length<=15*1024*1024) body.media=buf; }
    catch(e){logger.debug({error:shortError(e)},'Could not cache incoming media before deletion');}
  }
  await deletedCache.updateOne({messageId:message.key.id},{$set:{messageId:message.key.id,jid,sender:message.key.participant||jid,body,createdAt:new Date(),expiresAt:new Date(Date.now()+7*86400000)}},{upsert:true});
}
async function notifyDeleted(key) {
  if(!globalSettings.antidelete || !key?.id) return;
  const saved=await deletedCache.findOne({messageId:key.id}); if(!saved) return;
  await deletedCache.deleteOne({messageId:key.id});
  const b=saved.body||{};
  const who=saved.sender?.split('@')[0]||'Contact';
  const label=`🗑️ *A message was deleted*\nFrom: ${who}`;
  try {
    if(b.type==='text'&&b.text) await sendText(selfChatJid(),`${label}\n\n${b.text}`);
    else if(b.media){
      const content={caption:`${label}${b.caption?`\n\n${b.caption}`:''}`};
      if(b.type==='image') content.image=b.media;
      else if(b.type==='video') content.video=b.media;
      else if(b.type==='audio') { content.audio=b.media; content.mimetype=b.mimetype||'audio/ogg; codecs=opus'; }
      else if(b.type==='sticker') { delete content.caption; content.sticker=b.media; }
      else if(b.type==='document') { content.document=b.media; content.mimetype=b.mimetype||'application/octet-stream'; if(b.fileName)content.fileName=b.fileName; content.caption=label; }
      await socket.sendMessage(selfChatJid(),content);
    } else await sendText(selfChatJid(),`${label}\n(Media content could not be cached before deletion.)`);
  } catch(e){await logError('anti-delete restore',e);}
}
async function handleIncoming(message) {
  const key = message?.key || {};
  if (!key.remoteJid || !isPrivate(key.remoteJid)) return;

  const text = getText(message.message);

  // Messages sent by the linked spare account to other private chats are its own
  // utility actions. Their results belong in the spare account's self-chat.
  if (key.fromMe) {
    const selfJid = selfChatJid();
    if (await handleReaction(message, selfJid)) return;
    if (text) {
      if (await handleGetPP(message, text, false, selfJid)) return;
      if (await handleVV(message, text, false, selfJid)) return;
    }
    return;
  }

  if (key.id) {
    if (seenIds.has(key.id)) return;
    seenIds.set(key.id, Date.now());
    if (seenIds.size > 1500) {
      for (const [id, t] of seenIds) if (Date.now() - t > 600000) seenIds.delete(id);
    }
  }

  // Keep only View Once metadata; never copy or retain protected media.
  await rememberViewOnce(message);
  if (globalSettings.vv && isViewOnce(message.message)) {
    await notifyViewOnce({ jid: key.remoteJid, sender: key.participant || key.remoteJid }, 'media received', selfChatJid());
  }

  // Cache ordinary incoming messages before processing commands, even when admin is offline.
  await cacheIncoming(message);

  const phone = await senderPhone(message);
  if (!phone) return;
  const user = await users.findOne({ phone });
  const admin = phone === ADMIN_NUMBER;
  if (!admin && (!user || !user.allowed || user.banned)) return;
  if (!admin && globalSettings.lockdown) return;

  // Commands/reactions sent by the admin to the spare number always reply to admin chat.
  if (admin && await handleReaction(message, key.remoteJid)) return;
  if (admin && text) {
    if (await handleGetPP(message, text, false, key.remoteJid)) return;
    if (await handleVV(message, text, false, key.remoteJid)) return;
  }
  if (!text) return;
  const handled = await handleCommand(key.remoteJid, phone, text, Date.now());
  if (handled) return;
}
async function connectWhatsApp(){
  if(connectInProgress||shuttingDown)return; connectInProgress=true; pairingCodeRequested=false; waState='connecting';
  try{
    const {state,saveCreds}=await useMongoAuthState(db);
    const sock=makeWASocket({auth:{creds:state.creds,keys:makeCacheableSignalKeyStore(state.keys,logger)},logger,markOnlineOnConnect:false,syncFullHistory:false,connectTimeoutMs:60000,defaultQueryTimeoutMs:60000});
    socket=sock;
    sock.ev.on('creds.update',u=>saveCreds(u).catch(e=>logError('save credentials',e)));
    sock.ev.on('messages.upsert',async({messages,type})=>{if(type!=='notify'&&type!=='append')return;for(const m of messages){try{if(m.message?.protocolMessage?.type===0){await notifyDeleted(m.message.protocolMessage.key);continue;}if(type==='append'&&!m.key?.fromMe)continue;await handleIncoming(m);}catch(e){await logError('message event',e);}}});
    sock.ev.on('messages.update',async(updates)=>{for(const u of updates||[]){const type=u.update?.messageStubType;if(type===WAMessageStubType.REVOKE)await notifyDeleted(u.key);}});
    sock.ev.on('connection.update',async(u)=>{
      const {connection,lastDisconnect,qr}=u;
      if(qr&&!state.creds.registered&&!pairingCodeRequested){pairingCodeRequested=true;try{const code=await sock.requestPairingCode(PHONE_NUMBER);console.log('\nKYZEN WHATSAPP PAIRING CODE:',code,'\nLink via WhatsApp → Linked Devices → Link with phone number instead.');}catch(e){pairingCodeRequested=false;await logError('pairing code',e);}}
      if(connection==='open'){const wasConnected=waState==='connected';waState='connected';reconnectAttempt=0;logger.info('KYZEN connected to WhatsApp');if(!wasConnected)await sendText(`${ADMIN_NUMBER}@s.whatsapp.net`,'✅ KYZEN is awake and connected to WhatsApp. You can send commands from your admin number.');}
      if(connection==='close'){
        const code=Number(lastDisconnect?.error?.output?.statusCode||lastDisconnect?.error?.statusCode||0);socket=null;waState=code===DisconnectReason.loggedOut?'logged_out':'disconnected';
        if(code===DisconnectReason.loggedOut){logger.error('WhatsApp logged out; re-pair required.');return;}
        if(!shuttingDown&&!reconnectTimer){reconnectAttempt++;const delay=code===DisconnectReason.restartRequired?1500:Math.min(30000,2000*2**Math.min(reconnectAttempt-1,4));reconnectTimer=setTimeout(()=>{reconnectTimer=null;connectWhatsApp().catch(e=>logError('reconnect',e));},delay);}
      }
    });
  }catch(e){await logError('WhatsApp connection',e);throw e;}finally{connectInProgress=false;}
}
app.get('/',(_req,res)=>res.sendFile(new URL('./index.html', import.meta.url).pathname));
// Lightweight endpoint polled by the Render-hosted wake page.
app.get('/heartbeat',(_req,res)=>res.status(200).json({ok:true,app:APP_NAME,version:APP_VERSION,message:'KYZEN service reached'}));
app.get('/healthz',(_req,res)=>res.status(waState==='connected'&&dbConnected?200:503).json({app:APP_NAME,version:APP_VERSION,whatsapp:waState,database:dbConnected?'connected':'disconnected',uptimeSeconds:Math.floor(process.uptime())}));
const server=app.listen(PORT,()=>logger.info({port:PORT},'KYZEN health server listening'));
async function shutdown(signal){if(shuttingDown)return;shuttingDown=true;logger.info({signal},'Shutting down KYZEN');if(reconnectTimer)clearTimeout(reconnectTimer);try{socket?.end(new Error('Process shutdown'));}catch{}try{await mongoClient?.close();}catch{}server.close(()=>process.exit(0));setTimeout(()=>process.exit(0),8000).unref();}
process.on('SIGTERM',()=>shutdown('SIGTERM'));process.on('SIGINT',()=>shutdown('SIGINT'));
await initializeDatabase();
await connectWhatsApp();
