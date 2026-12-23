import 'dotenv/config';
import express from 'express';
import os from 'node:os';
import process from 'node:process';
import pino from 'pino';
import { MongoClient, ObjectId } from 'mongodb';
import makeWASocket, {
  DisconnectReason,
  makeCacheableSignalKeyStore,
} from '@whiskeysockets/baileys';
import { AkinatorClient, Languages, Answers, Themes } from 'akinator-client';
import { useMongoAuthState } from './auth.js';

const APP_NAME = 'MINDORA';
const APP_VERSION = '2.0.0';
const DEVELOPER = 'Derisdecloner_x4';
const INACTIVITY_MS = 15 * 60 * 1000;
const MAX_QUESTIONS = { easy: 15, normal: 28, hard: 45 };
const REGIONS = { general: 'en', animals: 'en_animals', objects: 'en_objects' };
const ANSWERS = new Map([
  ['yes', 'y'], ['y', 'y'],
  ['no', 'n'], ['n', 'n'],
  ['idk', 'idk'], ["i don't know", 'idk'], ['dont know', 'idk'], ['i dont know', 'idk'],
  ['probably', 'p'], ['p', 'p'],
  ['probably not', 'pn'], ['pn', 'pn'],
]);

const logger = pino({ level: process.env.LOG_LEVEL || 'info' });
const app = express();
app.disable('x-powered-by');

const PORT = Number(process.env.PORT || 10000);
const PHONE_NUMBER = String(process.env.PHONE_NUMBER || '').replace(/\D/g, '');
const ADMIN_NUMBER = String(process.env.ADMIN_NUMBER || '').replace(/\D/g, '');
const MONGODB_URI = process.env.MONGODB_URI;
const DB_NAME = process.env.MONGODB_DB || 'mindora';

if (!/^\d{8,15}$/.test(PHONE_NUMBER)) {
  throw new Error('PHONE_NUMBER is required. Use digits only, including the country code.');
}
if (!/^\d{8,15}$/.test(ADMIN_NUMBER)) {
  throw new Error('ADMIN_NUMBER is required. Use digits only, including the country code.');
}
if (!MONGODB_URI) {
  throw new Error('MONGODB_URI is required. Add your MongoDB Atlas connection string in Render.');
}

const runtimeStartedAt = Date.now();
const cpuStartedAt = process.hrtime.bigint();
const cpuUsageStarted = process.cpuUsage();
const recentErrors = [];
const gamesInMemory = new Map();
const userQueues = new Map();
const seenMessageIds = new Map();

let mongoClient;
let db;
let users;
let games;
let history;
let imageCache;
let settingsCollection;
let adminLogs;
let systemLogs;
let authCollection;
let socket = null;
let waState = 'starting';
let dbConnected = false;
let connectInProgress = false;
let shuttingDown = false;
let pairingCodeRequested = false;
let reconnectTimer = null;
let reconnectAttempt = 0;
let globalSettings = { maintenance: false, lockdown: false };

function normalizePhone(value) {
  return String(value || '').replace(/\D/g, '');
}

function validPhone(value) {
  return /^\d{8,15}$/.test(normalizePhone(value));
}

function formatDuration(totalSeconds) {
  const seconds = Math.max(0, Math.floor(totalSeconds));
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor((seconds % 86400) / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  const secs = seconds % 60;
  return [days ? `${days}d` : '', hours ? `${hours}h` : '', minutes ? `${minutes}m` : '', `${secs}s`]
    .filter(Boolean).join(' ');
}

function shortError(error) {
  return String(error?.message || error || 'Unknown error')
    .replace(/mongodb(?:\+srv)?:\/\/[^\s]+/gi, '[database connection hidden]')
    .replace(/(password|token|secret)=?[^\s&]+/gi, '$1=[hidden]')
    .slice(0, 500);
}

async function logError(scope, error) {
  const message = `${scope}: ${shortError(error)}`;
  logger.error({ scope, error: shortError(error) }, 'MINDORA error');
  recentErrors.unshift({ scope, message: shortError(error), at: new Date() });
  if (recentErrors.length > 40) recentErrors.length = 40;

  if (systemLogs) {
    try {
      await systemLogs.insertOne({ scope, message: shortError(error), createdAt: new Date() });
    } catch (logFailure) {
      logger.error({ error: shortError(logFailure) }, 'Could not save system log');
    }
  }
}

async function audit(actor, action, target = null, details = null) {
  try {
    await adminLogs.insertOne({ actor, action, target, details, createdAt: new Date() });
  } catch (error) {
    await logError('admin audit log', error);
  }
}

async function initializeDatabase() {
  mongoClient = new MongoClient(MONGODB_URI, {
    maxPoolSize: 8,
    minPoolSize: 0,
    serverSelectionTimeoutMS: 15000,
    connectTimeoutMS: 15000,
  });
  mongoClient.on('serverHeartbeatFailed', () => { dbConnected = false; });
  mongoClient.on('serverHeartbeatSucceeded', () => { dbConnected = true; });
  await mongoClient.connect();
  db = mongoClient.db(DB_NAME);

  users = db.collection('users');
  games = db.collection('games');
  history = db.collection('game_history');
  imageCache = db.collection('image_cache');
  settingsCollection = db.collection('settings');
  adminLogs = db.collection('admin_logs');
  systemLogs = db.collection('system_logs');
  authCollection = db.collection('auth');

  await Promise.all([
    users.createIndex({ phone: 1 }, { unique: true }),
    games.createIndex({ phone: 1 }, { unique: true }),
    games.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
    history.createIndex({ phone: 1, completedAt: -1 }),
    imageCache.createIndex({ cachedAt: 1 }),
    adminLogs.createIndex({ createdAt: -1 }),
    systemLogs.createIndex({ createdAt: -1 }),
    systemLogs.createIndex({ createdAt: 1 }, { expireAfterSeconds: 60 * 60 * 24 * 14 }),
  ]);

  await settingsCollection.updateOne(
    { _id: 'global' },
    { $setOnInsert: { maintenance: false, lockdown: false, updatedAt: new Date() } },
    { upsert: true },
  );
  const savedSettings = await settingsCollection.findOne({ _id: 'global' });
  globalSettings = {
    maintenance: Boolean(savedSettings?.maintenance),
    lockdown: Boolean(savedSettings?.lockdown),
  };

  await users.updateOne(
    { phone: ADMIN_NUMBER },
    {
      $set: { role: 'admin', allowed: true, banned: false, updatedAt: new Date() },
      $setOnInsert: {
        phone: ADMIN_NUMBER,
        displayName: DEVELOPER,
        customName: true,
        joinedAt: new Date(),
        gamesPlayed: 0,
        correctGuesses: 0,
        currentStreak: 0,
        bestStreak: 0,
        preferredRegion: 'en',
        difficulty: 'normal',
      },
    },
    { upsert: true },
  );

  dbConnected = true;
  logger.info({ database: DB_NAME }, 'MongoDB connected');
}

async function setGlobalSetting(name, value) {
  if (!['maintenance', 'lockdown'].includes(name)) return;
  await settingsCollection.updateOne(
    { _id: 'global' },
    { $set: { [name]: Boolean(value), updatedAt: new Date() } },
    { upsert: true },
  );
  globalSettings[name] = Boolean(value);
}

function getMessageText(messageContent) {
  let content = messageContent;
  for (let i = 0; i < 5 && content; i += 1) {
    if (content.ephemeralMessage?.message) content = content.ephemeralMessage.message;
    else if (content.viewOnceMessage?.message) content = content.viewOnceMessage.message;
    else if (content.viewOnceMessageV2?.message) content = content.viewOnceMessageV2.message;
    else if (content.documentWithCaptionMessage?.message) content = content.documentWithCaptionMessage.message;
    else break;
  }

  return String(
    content?.conversation
    || content?.extendedTextMessage?.text
    || content?.imageMessage?.caption
    || content?.videoMessage?.caption
    || content?.documentMessage?.caption
    || '',
  ).trim();
}

function isPrivateChat(jid) {
  return typeof jid === 'string'
    && (jid.endsWith('@s.whatsapp.net') || jid.endsWith('@lid'))
    && !jid.endsWith('@g.us');
}

function phoneFromJid(jid) {
  if (typeof jid !== 'string' || !jid.endsWith('@s.whatsapp.net')) return null;
  const number = normalizePhone(jid.split('@')[0]);
  return validPhone(number) ? number : null;
}

async function resolveSenderPhone(message) {
  const key = message?.key || {};
  const candidates = [key.remoteJidAlt, key.participantAlt, key.remoteJid, key.participant];
  for (const candidate of candidates) {
    const number = phoneFromJid(candidate);
    if (number) return number;
  }

  const lid = candidates.find((candidate) => typeof candidate === 'string' && candidate.endsWith('@lid'));
  if (lid && socket?.signalRepository?.lidMapping?.getPNForLID) {
    try {
      const mapped = await socket.signalRepository.lidMapping.getPNForLID(lid);
      const number = phoneFromJid(mapped);
      if (number) return number;
    } catch (error) {
      logger.debug({ error: shortError(error) }, 'Could not resolve WhatsApp LID mapping');
    }
  }

  return null;
}

async function sendText(chatJid, text) {
  if (!socket || waState !== 'connected') return;
  try {
    await socket.sendMessage(chatJid, { text: String(text).slice(0, 3900) });
  } catch (error) {
    await logError('send text', error);
  }
}

async function sendLongText(chatJid, text) {
  const parts = [];
  let remaining = String(text);
  while (remaining.length > 3500) {
    let splitAt = remaining.lastIndexOf('\n', 3500);
    if (splitAt < 1200) splitAt = 3500;
    parts.push(remaining.slice(0, splitAt));
    remaining = remaining.slice(splitAt).trimStart();
  }
  if (remaining) parts.push(remaining);
  for (const part of parts) await sendText(chatJid, part);
}

function safePhotoUrl(value) {
  if (typeof value !== 'string' || value.length > 2000) return null;
  try {
    const parsed = new URL(value);
    return ['http:', 'https:'].includes(parsed.protocol) ? parsed.toString() : null;
  } catch {
    return null;
  }
}

function userName(user) {
  return user?.displayName || user?.whatsappName || 'Unknown user';
}

function commandParts(text) {
  const trimmed = text.trim();
  if (!trimmed.startsWith('.')) return null;
  const firstSpace = trimmed.indexOf(' ');
  const command = (firstSpace === -1 ? trimmed : trimmed.slice(0, firstSpace)).toLowerCase();
  const args = firstSpace === -1 ? '' : trimmed.slice(firstSpace + 1).trim();
  return { command, args };
}

function queueByUser(phone, task) {
  const previous = userQueues.get(phone) || Promise.resolve();
  const current = previous.catch(() => undefined).then(task);
  userQueues.set(phone, current);
  return current.finally(() => {
    if (userQueues.get(phone) === current) userQueues.delete(phone);
  });
}

// Compatibility adapter: keeps the existing WhatsApp/game code stable while
// switching the underlying engine to akinator-client.
class MindoraAkinatorSession {
  constructor() {
    this.client = new AkinatorClient({
      language: Languages.English,
      theme: Themes.Character,
    });
    this.step = 0;
    this.question = '';
    this.progression = 0;
    this.guessed = false;
    this.guess = null;
  }

  sync(result = {}) {
    this.question = String(result.question ?? this.client.question ?? '');
    this.progression = Number(result.progression ?? this.client.progression ?? 0);
    this.guessed = Boolean(this.client.won);
    const win = this.client.winResult || result.winResult || null;
    this.guess = win ? {
      name: win.name || 'Unknown character',
      description: win.description || '',
      photo: win.pictureUrl || null,
    } : null;
    return this;
  }

  async start() {
    const result = await this.client.start();
    this.step = 1;
    return this.sync(result);
  }

  async answer(value) {
    const answerMap = {
      y: Answers.Yes,
      n: Answers.No,
      idk: Answers.IDontKnow,
      p: Answers.Probably,
      pn: Answers.ProbablyNot,
    };
    if (!(value in answerMap)) throw new Error(`Unsupported answer: ${value}`);
    const result = await this.client.answer(answerMap[value]);
    this.step += 1;
    return this.sync(result);
  }

  async choice() {
    if (typeof this.client.submitWin !== 'function') {
      throw new Error('akinator-client does not expose submitWin() in the installed version.');
    }
    await this.client.submitWin();
    return this.sync();
  }

  async exclude() {
    if (typeof this.client.continue !== 'function') {
      throw new Error('akinator-client does not expose continue() in the installed version.');
    }
    await this.client.continue();
    this.guessed = false;
    this.guess = null;
    return this.sync();
  }

  // This package guesses through its answer flow; it has no documented
  // forced-guess method. Keep the existing question-limit hook harmless.
  async win() {
    return this.sync();
  }
}

async function startAkinator() {
  const aki = new MindoraAkinatorSession();
  await aki.start();
  return aki;
}

async function replayGame(gameDoc) {
  const aki = await startAkinator(gameDoc.region || 'en');
  for (const action of gameDoc.actions || []) {
    if (action.type === 'answer') await aki.answer(action.value);
    else if (action.type === 'exclude') await aki.exclude();
    else if (action.type === 'win') await aki.win();
  }
  return aki;
}

async function getAkinatorSession(gameDoc) {
  const cached = gamesInMemory.get(gameDoc.phone);
  if (cached && cached.updatedAt === new Date(gameDoc.updatedAt).getTime()) return cached.aki;

  const aki = await replayGame(gameDoc);
  gamesInMemory.set(gameDoc.phone, {
    aki,
    updatedAt: new Date(gameDoc.updatedAt).getTime(),
  });
  return aki;
}

async function saveGame(phone, gameDoc, aki) {
  const now = new Date();
  gameDoc.updatedAt = now;
  gameDoc.lastActivity = now;
  gameDoc.expiresAt = new Date(now.getTime() + INACTIVITY_MS);
  if (aki) gameDoc.akiStep = Number(aki.step || gameDoc.akiStep || 0);
  await games.replaceOne({ phone }, gameDoc, { upsert: true });
  gamesInMemory.set(phone, { aki, updatedAt: now.getTime() });
}

async function deleteGame(phone) {
  await games.deleteOne({ phone });
  gamesInMemory.delete(phone);
}

async function getImageForGuess(guess) {
  const name = String(guess?.name || '').trim();
  const nameKey = name.toLowerCase();
  const directPhoto = safePhotoUrl(guess?.photo);
  if (directPhoto) {
    if (nameKey) {
      await imageCache.updateOne(
        { _id: nameKey },
        { $set: { name, url: directPhoto, cachedAt: new Date() } },
        { upsert: true },
      );
    }
    return directPhoto;
  }

  if (!nameKey) return null;
  const cached = await imageCache.findOne({ _id: nameKey });
  return safePhotoUrl(cached?.url);
}

function guessCaption(guess, doc) {
  const name = String(guess?.name || 'Unknown character').slice(0, 160);
  const description = String(guess?.description || '').trim().slice(0, 650);
  const attempt = (doc.guesses || []).length;
  return [
    '🧠 *MINDORA HAS A GUESS!*',
    '',
    `I think your character is: *${name}*`,
    description ? `\n_${description}_` : '',
    '',
    `Guess attempt: ${attempt}`,
    'Was I correct? Reply *YES* or *NO*.',
    'Reply *.stop* to end the game.',
  ].filter(Boolean).join('\n');
}

async function presentGuess(chatJid, phone, gameDoc, aki) {
  const guess = aki.guess || {};
  const normalizedGuess = {
    name: String(guess.name || 'Unknown character').slice(0, 160),
    description: String(guess.description || '').slice(0, 650),
    photo: safePhotoUrl(guess.photo),
    step: Number(aki.step || gameDoc.akiStep || 0),
    at: new Date(),
  };
  gameDoc.guesses = Array.isArray(gameDoc.guesses) ? gameDoc.guesses : [];

  const lastGuess = gameDoc.guesses.at(-1);
  if (!lastGuess || lastGuess.name !== normalizedGuess.name || lastGuess.step !== normalizedGuess.step) {
    gameDoc.guesses.push(normalizedGuess);
  }
  gameDoc.phase = 'guess_pending';
  gameDoc.pendingGuess = normalizedGuess;
  await saveGame(phone, gameDoc, aki);

  let photo = normalizedGuess.photo;
  if (!photo) photo = await getImageForGuess(guess);
  const caption = guessCaption({ ...guess, ...normalizedGuess }, gameDoc);

  if (photo && socket) {
    try {
      await socket.sendMessage(chatJid, { image: { url: photo }, caption: caption.slice(0, 1000) });
      return;
    } catch (error) {
      await logError('send character image', error);
      if (normalizedGuess.name) {
        await imageCache.deleteOne({ _id: normalizedGuess.name.toLowerCase(), url: photo }).catch(() => undefined);
      }
    }
  }

  await sendText(chatJid, `${caption}\n\n_(The guessing service did not provide a usable character picture for this result.)_`);
}

async function finishGame(phone, chatJid, gameDoc, wasCorrect) {
  const guesses = gameDoc.guesses || [];
  const finalGuess = guesses.at(-1) || gameDoc.pendingGuess || null;
  const completedAt = new Date();

  await history.insertOne({
    phone,
    guesses,
    finalGuess,
    result: Boolean(wasCorrect),
    step: Number(gameDoc.akiStep || 0),
    region: gameDoc.region || 'en',
    difficulty: gameDoc.difficulty || 'normal',
    completedAt,
  });

  const current = await users.findOne({ phone });
  const nextStreak = wasCorrect ? Number(current?.currentStreak || 0) + 1 : 0;
  await users.updateOne(
    { phone },
    {
      $inc: {
        gamesPlayed: 1,
        ...(wasCorrect ? { correctGuesses: 1 } : {}),
      },
      $set: {
        currentStreak: nextStreak,
        bestStreak: Math.max(Number(current?.bestStreak || 0), nextStreak),
        lastPlayedAt: completedAt,
      },
    },
  );

  await deleteGame(phone);
  if (wasCorrect) {
    await sendText(chatJid, `🎉 *MINDORA got it right!*\n\nThe answer was *${finalGuess?.name || 'your character'}*.\nYour current correct-guess streak is *${nextStreak}*.\n\nSend *.mindora* for another round.`);
  } else {
    await sendText(chatJid, `Game recorded. MINDORA couldn't identify the character this time.\n\nSend *.mindora* to try again.`);
  }
}

async function startGame(phone, chatJid, user, force = false) {
  const current = await games.findOne({ phone });
  if (current && !force) {
    await sendText(chatJid, `You already have a MINDORA game in progress. Answer the current question, or send *.stop* to cancel it.`);
    return;
  }
  if (current && force) await deleteGame(phone);

  const region = REGIONS[user?.preferredCategory] || user?.preferredRegion || 'en';
  const difficulty = MAX_QUESTIONS[user?.difficulty] ? user.difficulty : 'normal';
  const aki = await startAkinator(region);
  const now = new Date();
  const gameDoc = {
    phone,
    region,
    category: user?.preferredCategory || 'general',
    difficulty,
    phase: 'playing',
    actions: [],
    answers: [],
    guesses: [],
    akiStep: Number(aki.step || 0),
    createdAt: now,
    updatedAt: now,
    lastActivity: now,
    expiresAt: new Date(now.getTime() + INACTIVITY_MS),
  };
  await saveGame(phone, gameDoc, aki);
  await sendText(chatJid,
    `🧠 *MINDORA — NEW GAME*\n\nThink of a character. Don't tell me who it is.\n\n*Question ${Math.max(1, Number(aki.step || 1))}:*\n${aki.question || 'I am preparing my first question...'}\n\nReply with: *YES, NO, IDK, PROBABLY,* or *PROBABLY NOT*.\n\n_Category: ${gameDoc.category}  •  Difficulty: ${difficulty}_`,
  );
}

async function recoverOrExplain(chatJid, phone, gameDoc, error) {
  await logError('Akinator session recovery', error);
  await sendText(chatJid,
    `⚠️ MINDORA couldn't reconnect to the guessing service just now. Your saved answers have not been deleted.\n\nPlease send your answer again in a moment. If the service session has expired, MINDORA will try to rebuild it from your saved answers.`,
  );
}

async function handleGameAnswer(phone, chatJid, text) {
  const mappedAnswer = ANSWERS.get(text.toLowerCase().trim());
  const gameDoc = await games.findOne({ phone });
  if (!gameDoc) {
    gamesInMemory.delete(phone);
    await sendText(chatJid, `No active game. Send *.mindora* to start one. Send *.help* to see how to play.`);
    return;
  }

  if (Date.now() - new Date(gameDoc.lastActivity || gameDoc.updatedAt).getTime() > INACTIVITY_MS) {
    await deleteGame(phone);
    await sendText(chatJid, `⌛ Your game expired after 15 minutes of inactivity. Send *.mindora* to start a fresh game.`);
    return;
  }

  let aki;
  try {
    aki = await getAkinatorSession(gameDoc);
  } catch (error) {
    await recoverOrExplain(chatJid, phone, gameDoc, error);
    return;
  }

  if (gameDoc.phase === 'guess_pending') {
    const feedback = text.toLowerCase().trim();
    if (feedback === 'yes' || feedback === 'y') {
      try {
        await aki.choice();
        await finishGame(phone, chatJid, gameDoc, true);
      } catch (error) {
        await recoverOrExplain(chatJid, phone, gameDoc, error);
      }
      return;
    }

    if (feedback === 'no' || feedback === 'n') {
      try {
        await aki.exclude();
        gameDoc.actions.push({ type: 'exclude' });
        gameDoc.phase = 'playing';
        gameDoc.pendingGuess = null;
        await saveGame(phone, gameDoc, aki);

        if (aki.guessed && aki.guess) {
          await presentGuess(chatJid, phone, gameDoc, aki);
          return;
        }

        await sendText(chatJid,
          `Okay, that wasn't your character. I'll keep thinking.\n\n*Question ${Math.max(1, Number(aki.step || gameDoc.akiStep || 1))}:*\n${aki.question || 'Let me narrow it down...' }\n\nReply YES, NO, IDK, PROBABLY, or PROBABLY NOT.`,
        );
      } catch (error) {
        await recoverOrExplain(chatJid, phone, gameDoc, error);
      }
      return;
    }

    await sendText(chatJid, `Is my guess correct? Please reply *YES* or *NO*.`);
    return;
  }

  if (!mappedAnswer) {
    await sendText(chatJid, `I need one of these answers: *YES, NO, IDK, PROBABLY,* or *PROBABLY NOT*. Send *.stop* to cancel.`);
    return;
  }

  try {
    await aki.answer(mappedAnswer);
    gameDoc.actions.push({ type: 'answer', value: mappedAnswer });
    gameDoc.answers.push(mappedAnswer);

    const questionLimit = MAX_QUESTIONS[gameDoc.difficulty] || MAX_QUESTIONS.normal;
    if (!aki.guessed && Number(aki.step || 0) >= questionLimit) {
      try {
        await aki.win();
        gameDoc.actions.push({ type: 'win' });
      } catch (error) {
        logger.warn({ error: shortError(error) }, 'Could not request an early guess');
      }
    }

    if (aki.guessed && aki.guess) {
      await presentGuess(chatJid, phone, gameDoc, aki);
      return;
    }

    await saveGame(phone, gameDoc, aki);
    const progress = String(aki.progression || '').trim();
    const progressLine = progress ? `\n_Progress: ${progress}%_` : '';
    await sendText(chatJid,
      `🧠 *MINDORA — QUESTION ${Math.max(1, Number(aki.step || 1))}*\n\n${aki.question || 'I am working out the next question...'}${progressLine}\n\nReply: *YES, NO, IDK, PROBABLY,* or *PROBABLY NOT*.`,
    );
  } catch (error) {
    // Rebuild once from the last persisted action list. The new answer is only
    // saved after the engine accepts it, so it will not be accidentally doubled.
    try {
      aki = await replayGame(gameDoc);
      await aki.answer(mappedAnswer);
      gameDoc.actions.push({ type: 'answer', value: mappedAnswer });
      gameDoc.answers.push(mappedAnswer);

      const questionLimit = MAX_QUESTIONS[gameDoc.difficulty] || MAX_QUESTIONS.normal;
      if (!aki.guessed && Number(aki.step || 0) >= questionLimit) {
        await aki.win();
        gameDoc.actions.push({ type: 'win' });
      }

      if (aki.guessed && aki.guess) {
        await presentGuess(chatJid, phone, gameDoc, aki);
      } else {
        await saveGame(phone, gameDoc, aki);
        await sendText(chatJid,
          `✅ I restored our game.\n\n*Question ${Math.max(1, Number(aki.step || 1))}:*\n${aki.question}\n\nReply YES, NO, IDK, PROBABLY, or PROBABLY NOT.`,
        );
      }
    } catch (recoveryError) {
      await recoverOrExplain(chatJid, phone, gameDoc, recoveryError);
    }
  }
}

async function userHelp(chatJid) {
  await sendText(chatJid,
    `🧠 *MINDORA — HOW TO PLAY*\n_The mind behind every mystery._\n\n*START A GAME*\n.mindora (or .play)\n\n*ANSWER OPTIONS*\nYES — yes\nNO — no\nIDK — I don't know\nPROBABLY — probably yes\nPROBABLY NOT — probably no\n\n*GAME COMMANDS*\n.mindora — start a game (.play also works)\n.stop — cancel your active game\n.rematch — start another round\n.category general — general characters\n.category animals — animals\n.category objects — objects\n.difficulty easy — up to 15 questions\n.difficulty normal — up to 28 questions\n.difficulty hard — up to 45 questions\n\n*YOUR ACCOUNT*\n.profile — your profile and scores\n.stats — your game statistics\n.history — recent games\n.rules — game instructions\n.about — developer and project information\n\nAfter MINDORA makes a guess, reply YES if correct or NO if it should keep guessing.\n\n_Developed by ${DEVELOPER}_`,
  );
}

async function adminHelp(chatJid) {
  await sendText(chatJid,
    `🔐 *MINDORA — ADMIN COMMANDS*\n\n*USER MANAGEMENT*\n.add 2348012345678 — allow a number\n.users [page] — list allowed users\n.user 2348012345678 — view a user\n.delete user 2348012345678 — remove a user\n.rename 2348012345678 Name — save a display name\n.ban 2348012345678 — block a user\n.unban 2348012345678 — remove a ban\n.count — count allowed users\n\n*ACCESS CONTROL*\n.lockdown on/off — block/unblock all non-admin users\n.maintenance on/off — pause/resume games\n\n*RUNTIME & MONITORING*\n.runtime — full runtime report\n.uptime — process uptime\n.ping — message processing latency\n.memory — RAM usage\n.cpu — process CPU usage estimate\n.database — MongoDB status\n.connection — WhatsApp status\n.health — system health\n.activegames — current games\n.gamestats — total game statistics\n.recovery — saved game recovery status\n.cache — image cache size\n.sessions — saved WhatsApp auth record count\n.logs — recent system errors\n\n*GENERAL*\n.helpadmin — this admin guide\n.restart — show safe Render restart steps\n.about — developer information\n.version — installed bot version\n\nOnly the configured admin number can use these commands.`,
  );
}

async function showProfile(chatJid, phone, user) {
  await sendText(chatJid,
    `👤 *MINDORA PLAYER PROFILE*\n\nName: ${userName(user)}\nNumber: ${phone}\nGames played: ${Number(user.gamesPlayed || 0)}\nCorrect guesses: ${Number(user.correctGuesses || 0)}\nCurrent streak: ${Number(user.currentStreak || 0)}\nBest streak: ${Number(user.bestStreak || 0)}\nCategory: ${user.preferredCategory || 'general'}\nDifficulty: ${user.difficulty || 'normal'}\nJoined: ${user.joinedAt ? new Date(user.joinedAt).toLocaleDateString('en-GB') : 'Unknown'}`,
  );
}

async function showHistory(chatJid, phone) {
  const rows = await history.find({ phone }).sort({ completedAt: -1 }).limit(5).toArray();
  if (!rows.length) {
    await sendText(chatJid, `You haven't completed a MINDORA game yet. Send *.mindora* to play.`);
    return;
  }
  const lines = rows.map((item, index) => {
    const name = item.finalGuess?.name || 'Unknown character';
    const result = item.result ? '✅ Correct' : '❌ Not guessed';
    const date = item.completedAt ? new Date(item.completedAt).toLocaleString('en-GB') : 'Unknown date';
    return `${index + 1}. *${name}* — ${result}\n   ${date} · ${item.step || 0} questions`;
  });
  await sendText(chatJid, `📚 *YOUR LAST 5 GAMES*\n\n${lines.join('\n\n')}`);
}

async function adminUsers(chatJid, args) {
  const page = Math.max(1, Math.min(1000, Number.parseInt(args, 10) || 1));
  const pageSize = 15;
  const total = await users.countDocuments({ allowed: true });
  const rows = await users.find({ allowed: true })
    .sort({ joinedAt: 1 })
    .skip((page - 1) * pageSize)
    .limit(pageSize)
    .toArray();

  if (!rows.length) {
    await sendText(chatJid, `No users found on page ${page}. Total allowed users: ${total}.`);
    return;
  }

  const lines = rows.map((row, index) => {
    const status = row.role === 'admin' ? 'ADMIN' : (row.banned ? 'BANNED' : 'ACTIVE');
    return `${(page - 1) * pageSize + index + 1}. *${userName(row)}*\n   ${row.phone} · ${status} · ${row.gamesPlayed || 0} games`;
  });
  await sendText(chatJid, `👥 *MINDORA USERS — PAGE ${page}*\nTotal allowed: ${total}\n\n${lines.join('\n\n')}\n\nNext page: *.users ${page + 1}*`);
}

async function adminRuntime(chatJid) {
  const memory = process.memoryUsage();
  const activeGames = await games.countDocuments({});
  const authRecords = await authCollection.countDocuments({});
  const uptime = formatDuration(process.uptime());
  const dbState = dbConnected ? 'Connected' : 'Disconnected';
  const waStatus = waState === 'connected' ? 'Connected' : waState;
  await sendText(chatJid,
    `🖥️ *MINDORA RUNTIME REPORT*\n\nStatus: ${waState === 'connected' && dbConnected ? 'ONLINE' : 'DEGRADED'}\nVersion: ${APP_VERSION}\nNode.js: ${process.version}\nPlatform: ${process.platform}\nUptime: ${uptime}\n\n*SERVICES*\nWhatsApp: ${waStatus}\nMongoDB: ${dbState}\nActive games: ${activeGames}\nSaved auth records: ${authRecords}\n\n*MEMORY*\nRSS: ${(memory.rss / 1024 / 1024).toFixed(1)} MB\nHeap used: ${(memory.heapUsed / 1024 / 1024).toFixed(1)} MB\nHeap total: ${(memory.heapTotal / 1024 / 1024).toFixed(1)} MB\n\n_Last process start: ${new Date(runtimeStartedAt).toLocaleString('en-GB')}_`,
  );
}

async function adminCommand(chatJid, phone, command, args, messageStartedAt) {
  const targetNumber = normalizePhone(args.split(/\s+/)[0] || '');

  if (command === '.helpadmin') return adminHelp(chatJid);
  if (command === '.restart') return sendText(chatJid, 'For a safe restart, open Render Dashboard → your MINDORA service → Manual Deploy or service controls → Restart. Remote self-restart is disabled to prevent an accidental lockout.');
  if (command === '.runtime' || command === '.health' || command === '.diagnostics') return adminRuntime(chatJid);
  if (command === '.uptime') return sendText(chatJid, `⏱️ MINDORA process uptime: *${formatDuration(process.uptime())}*`);
  if (command === '.ping') return sendText(chatJid, `🏓 MINDORA processing latency: *${Math.max(0, Date.now() - messageStartedAt)} ms*`);
  if (command === '.memory') {
    const m = process.memoryUsage();
    return sendText(chatJid, `🧠 *MEMORY USAGE*\nRSS: ${(m.rss / 1048576).toFixed(1)} MB\nHeap used: ${(m.heapUsed / 1048576).toFixed(1)} MB\nHeap total: ${(m.heapTotal / 1048576).toFixed(1)} MB\nExternal: ${(m.external / 1048576).toFixed(1)} MB`);
  }
  if (command === '.cpu') {
    const elapsedSeconds = Number(process.hrtime.bigint() - cpuStartedAt) / 1e9;
    const used = process.cpuUsage(cpuUsageStarted);
    const cpuSeconds = (used.user + used.system) / 1e6;
    const cpuPercent = elapsedSeconds > 0 ? (cpuSeconds / elapsedSeconds / os.cpus().length) * 100 : 0;
    return sendText(chatJid, `⚙️ Estimated process CPU use since startup: *${cpuPercent.toFixed(2)}%*\nCPU cores visible: ${os.cpus().length}`);
  }
  if (command === '.database') return sendText(chatJid, `🗄️ MongoDB: *${dbConnected ? 'CONNECTED' : 'DISCONNECTED'}*\nDatabase: ${DB_NAME}`);
  if (command === '.connection') return sendText(chatJid, `📡 WhatsApp connection: *${waState.toUpperCase()}*`);
  if (command === '.activegames') {
    const rows = await games.find({}).sort({ lastActivity: -1 }).limit(20).toArray();
    const lines = rows.map((row, i) => `${i + 1}. ${row.phone} — ${row.phase || 'playing'} — Q${row.akiStep || 0}`);
    return sendText(chatJid, `🎮 *ACTIVE GAMES*\nTotal: ${await games.countDocuments({})}\n\n${lines.length ? lines.join('\n') : 'No active games.'}`);
  }
  if (command === '.gamestats') {
    const [total, correct, allowed, banned] = await Promise.all([
      history.countDocuments({}),
      history.countDocuments({ result: true }),
      users.countDocuments({ allowed: true }),
      users.countDocuments({ allowed: true, banned: true }),
    ]);
    return sendText(chatJid, `📊 *MINDORA STATISTICS*\nCompleted games: ${total}\nCorrect guesses: ${correct}\nNot guessed: ${total - correct}\nAllowed users: ${allowed}\nBanned users: ${banned}`);
  }
  if (command === '.recovery') {
    const saved = await games.countDocuments({});
    return sendText(chatJid, `♻️ *GAME RECOVERY*\nSaved games in MongoDB: ${saved}\nIn-memory Akinator sessions: ${gamesInMemory.size}\nRecovery method: replay saved answer/action history\nInactive timeout: 15 minutes`);
  }
  if (command === '.cache') {
    const count = await imageCache.countDocuments({});
    return sendText(chatJid, `🖼️ *CHARACTER IMAGE CACHE*\nCached image URLs: ${count}\nImage binaries stored: 0`);
  }
  if (command === '.sessions') {
    const count = await authCollection.countDocuments({});
    return sendText(chatJid, `🔐 *WHATSAPP SESSION STORAGE*\nMongoDB auth records: ${count}\nConnection: ${waState}\nThe actual authentication keys are private and are never displayed.`);
  }
  if (command === '.logs') {
    const rows = await systemLogs.find({}).sort({ createdAt: -1 }).limit(10).toArray();
    const fallback = recentErrors.slice(0, 10);
    const source = rows.length ? rows : fallback;
    if (!source.length) return sendText(chatJid, '✅ No recent system errors have been recorded.');
    const lines = source.map((row, index) => `${index + 1}. [${row.scope || 'error'}] ${String(row.message || '').slice(0, 220)}\n   ${new Date(row.createdAt || row.at).toLocaleString('en-GB')}`);
    return sendText(chatJid, `🧾 *RECENT SYSTEM ERRORS*\n\n${lines.join('\n\n')}`);
  }
  if (command === '.count') {
    const [total, banned] = await Promise.all([
      users.countDocuments({ allowed: true }),
      users.countDocuments({ allowed: true, banned: true }),
    ]);
    return sendText(chatJid, `👥 Allowed users: *${total}*\nBanned users: *${banned}*`);
  }
  if (command === '.users') return adminUsers(chatJid, args);

  if (command === '.add') {
    if (!validPhone(targetNumber)) return sendText(chatJid, 'Usage: *.add 2348012345678* (country code included; digits only).');
    if (targetNumber === ADMIN_NUMBER) return sendText(chatJid, 'The admin number already has full access.');
    await users.updateOne(
      { phone: targetNumber },
      {
        $set: { allowed: true, banned: false, updatedAt: new Date(), addedBy: phone },
        $setOnInsert: {
          phone: targetNumber,
          displayName: 'Name not known yet',
          customName: false,
          joinedAt: new Date(),
          gamesPlayed: 0,
          correctGuesses: 0,
          currentStreak: 0,
          bestStreak: 0,
          preferredRegion: 'en',
          preferredCategory: 'general',
          difficulty: 'normal',
        },
      },
      { upsert: true },
    );
    await audit(phone, 'user_added', targetNumber);
    return sendText(chatJid, `✅ *User added*\n${targetNumber} can now use MINDORA in private chat.`);
  }

  if (command === '.user') {
    if (!validPhone(targetNumber)) return sendText(chatJid, 'Usage: *.user 2348012345678*');
    const target = await users.findOne({ phone: targetNumber });
    if (!target) return sendText(chatJid, 'That number is not in the user list.');
    return sendText(chatJid,
      `👤 *USER DETAILS*\nName: ${userName(target)}\nNumber: ${target.phone}\nAllowed: ${target.allowed ? 'Yes' : 'No'}\nBanned: ${target.banned ? 'Yes' : 'No'}\nRole: ${target.role || 'user'}\nGames played: ${target.gamesPlayed || 0}\nCorrect guesses: ${target.correctGuesses || 0}\nJoined: ${target.joinedAt ? new Date(target.joinedAt).toLocaleString('en-GB') : 'Unknown'}\nLast active: ${target.lastSeen ? new Date(target.lastSeen).toLocaleString('en-GB') : 'Never'}`,
    );
  }

  if (command === '.delete') {
    const match = args.match(/^user\s+([+\d\s()-]+)$/i);
    const number = normalizePhone(match?.[1] || '');
    if (!validPhone(number)) return sendText(chatJid, 'Usage: *.delete user 2348012345678*');
    if (number === ADMIN_NUMBER) return sendText(chatJid, '⛔ The admin account cannot be deleted.');
    const existing = await users.findOne({ phone: number });
    if (!existing) return sendText(chatJid, 'That user does not exist.');
    await Promise.all([
      users.deleteOne({ phone: number }),
      games.deleteOne({ phone: number }),
      history.deleteMany({ phone: number }),
    ]);
    gamesInMemory.delete(number);
    await audit(phone, 'user_deleted', number);
    return sendText(chatJid, `🗑️ User ${number} and their saved profile/game history have been deleted.`);
  }

  if (command === '.rename') {
    const match = args.match(/^([+\d\s()-]+)\s+(.+)$/);
    const number = normalizePhone(match?.[1] || '');
    const name = String(match?.[2] || '').trim().slice(0, 50);
    if (!validPhone(number) || !name) return sendText(chatJid, 'Usage: *.rename 2348012345678 Display Name*');
    if (number === ADMIN_NUMBER) return sendText(chatJid, 'The developer display name is fixed.');
    const result = await users.updateOne({ phone: number, allowed: true }, { $set: { displayName: name, customName: true, updatedAt: new Date() } });
    if (!result.matchedCount) return sendText(chatJid, 'User not found. Add the number first.');
    await audit(phone, 'user_renamed', number, { name });
    return sendText(chatJid, `✅ Saved display name *${name}* for ${number}.`);
  }

  if (command === '.ban' || command === '.unban') {
    if (!validPhone(targetNumber)) return sendText(chatJid, `Usage: *${command} 2348012345678*`);
    if (targetNumber === ADMIN_NUMBER) return sendText(chatJid, '⛔ The admin number cannot be banned.');
    const banned = command === '.ban';
    const result = await users.updateOne(
      { phone: targetNumber, allowed: true },
      { $set: { banned, updatedAt: new Date() } },
    );
    if (!result.matchedCount) return sendText(chatJid, 'User not found. Add the number first.');
    if (banned) {
      await deleteGame(targetNumber);
    }
    await audit(phone, banned ? 'user_banned' : 'user_unbanned', targetNumber);
    return sendText(chatJid, banned ? `🚫 ${targetNumber} is now blocked.` : `✅ ${targetNumber} can use MINDORA again.`);
  }

  if (command === '.maintenance' || command === '.lockdown') {
    const value = args.toLowerCase();
    if (!['on', 'off'].includes(value)) return sendText(chatJid, `Usage: *${command} on* or *${command} off*`);
    const setting = command === '.maintenance' ? 'maintenance' : 'lockdown';
    await setGlobalSetting(setting, value === 'on');
    await audit(phone, `${setting}_${value}`);
    return sendText(chatJid, value === 'on'
      ? `🔒 ${setting.toUpperCase()} is ON. Non-admin gameplay is paused.`
      : `✅ ${setting.toUpperCase()} is OFF. Normal access is restored.`);
  }

  return null;
}

async function handleCommand(chatJid, phone, user, text, messageStartedAt) {
  const parsed = commandParts(text);
  if (!parsed) return false;
  const { command, args } = parsed;
  const isAdmin = phone === ADMIN_NUMBER;

  if (command === '.about') {
    await sendText(chatJid,
      `🧠 *MINDORA*\n_The mind behind every mystery._\n\nMINDORA is a WhatsApp character-guessing game. Think of a character, answer its questions, and see whether MINDORA can identify it.\n\n*Developer:* ${DEVELOPER}\n*Version:* ${APP_VERSION}\n*Platform:* WhatsApp\n*Technology:* Node.js, Baileys and MongoDB\n*System:* Character-guessing intelligence\n\nCreated with creativity and technology by *${DEVELOPER}*.`,
    );
    return true;
  }
  if (command === '.help' || command === '.start' || command === '.commands') {
    await userHelp(chatJid);
    return true;
  }
  if (command === '.rules') {
    await sendText(chatJid, `📖 *MINDORA RULES*\n\n1. Think of one character and keep it secret.\n2. Answer each question as accurately as you can.\n3. Use only YES, NO, IDK, PROBABLY, or PROBABLY NOT.\n4. When MINDORA guesses, answer YES or NO.\n5. Games expire after 15 minutes without activity.\n6. Games are private; group chats are not supported.\n\nHave fun!`);
    return true;
  }
  if (command === '.version') {
    await sendText(chatJid, `🧠 MINDORA version *${APP_VERSION}*\nDeveloper: ${DEVELOPER}`);
    return true;
  }
  if (command === '.status') {
    await sendText(chatJid, `🧠 *MINDORA STATUS*\nBot: ${waState === 'connected' ? 'Online' : 'Reconnecting'}\nGame service: ${globalSettings.maintenance ? 'Maintenance' : 'Available'}\nYour access: Active`);
    return true;
  }
  if (command === '.stop') {
    await deleteGame(phone);
    await sendText(chatJid, `🛑 Your MINDORA game has been stopped. Send *.mindora* whenever you're ready to play again.`);
    return true;
  }
  if (command === '.akinator' || command === '.mindora' || command === '.play' || command === '.rematch') {
    if (globalSettings.maintenance && !isAdmin) {
      await sendText(chatJid, '🛠️ MINDORA is temporarily under maintenance. Please try again later.');
      return true;
    }
    await startGame(phone, chatJid, user, command === '.rematch');
    return true;
  }
  if (command === '.category') {
    const category = args.toLowerCase().trim();
    if (!Object.hasOwn(REGIONS, category)) {
      await sendText(chatJid, 'Available categories: *general*, *animals*, *objects*. Example: `.category animals`');
      return true;
    }
    await users.updateOne({ phone }, { $set: { preferredCategory: category, preferredRegion: REGIONS[category], updatedAt: new Date() } });
    await sendText(chatJid, `✅ Your preferred category is now *${category}*. It will apply to your next game.`);
    return true;
  }
  if (command === '.difficulty') {
    const difficulty = args.toLowerCase().trim();
    if (!Object.hasOwn(MAX_QUESTIONS, difficulty)) {
      await sendText(chatJid, 'Available difficulty settings: *easy* (15 questions), *normal* (28 questions), *hard* (45 questions).');
      return true;
    }
    await users.updateOne({ phone }, { $set: { difficulty, updatedAt: new Date() } });
    await sendText(chatJid, `✅ Difficulty set to *${difficulty}*. It applies to your next game.`);
    return true;
  }
  if (command === '.profile') {
    await showProfile(chatJid, phone, user);
    return true;
  }
  if (command === '.stats') {
    await sendText(chatJid, `📊 *YOUR MINDORA STATS*\nGames completed: ${Number(user.gamesPlayed || 0)}\nCorrect guesses: ${Number(user.correctGuesses || 0)}\nCurrent streak: ${Number(user.currentStreak || 0)}\nBest streak: ${Number(user.bestStreak || 0)}`);
    return true;
  }
  if (command === '.history') {
    await showHistory(chatJid, phone);
    return true;
  }

  if (isAdmin) {
    const result = await adminCommand(chatJid, phone, command, args, messageStartedAt);
    if (result !== null) return true;
  }

  if (command.startsWith('.')) {
    await sendText(chatJid, isAdmin
      ? `Unknown command. Send *.help* for player commands or *.helpadmin* for admin commands.`
      : `I don't recognize that command. Send *.help* to see what MINDORA can do.`);
    return true;
  }
  return false;
}

async function handleIncomingMessage(message) {
  const startedAt = Date.now();
  const key = message?.key || {};
  if (key.fromMe || !key.remoteJid || !isPrivateChat(key.remoteJid)) return;

  const messageId = key.id;
  if (messageId && seenMessageIds.has(messageId)) return;
  if (messageId) {
    seenMessageIds.set(messageId, Date.now());
    if (seenMessageIds.size > 1000) {
      const cutoff = Date.now() - 10 * 60 * 1000;
      for (const [id, timestamp] of seenMessageIds) {
        if (timestamp < cutoff) seenMessageIds.delete(id);
      }
    }
  }

  const text = getMessageText(message.message);
  if (!text) return;
  const phone = await resolveSenderPhone(message);
  if (!phone) return;

  return queueByUser(phone, async () => {
    let user = await users.findOne({ phone });
    const isAdmin = phone === ADMIN_NUMBER;

    // Unknown and unauthorized numbers receive no response and cannot create games.
    if (!isAdmin && (!user || !user.allowed || user.banned)) return;
    if (!isAdmin && globalSettings.lockdown) return;

    if (user && message.pushName && !user.customName) {
      await users.updateOne(
        { phone },
        { $set: { whatsappName: String(message.pushName).slice(0, 80), displayName: String(message.pushName).slice(0, 80), lastSeen: new Date() } },
      );
      user = { ...user, whatsappName: String(message.pushName).slice(0, 80), displayName: String(message.pushName).slice(0, 80), lastSeen: new Date() };
    } else if (user) {
      await users.updateOne({ phone }, { $set: { lastSeen: new Date() } });
    }

    if (isAdmin && !user) {
      user = await users.findOne({ phone: ADMIN_NUMBER });
    }

    if (globalSettings.maintenance && !isAdmin && !text.startsWith('.about') && !text.startsWith('.help')) {
      await sendText(key.remoteJid, '🛠️ MINDORA is temporarily under maintenance. Please try again later.');
      return;
    }

    const handled = await handleCommand(key.remoteJid, phone, user, text, startedAt);
    if (handled) return;

    await handleGameAnswer(phone, key.remoteJid, text);
  }).catch(async (error) => {
    await logError('incoming message handler', error);
    await sendText(key.remoteJid, '⚠️ MINDORA hit a temporary problem while processing that message. Please try again. Your saved game data has not been intentionally deleted.');
  });
}

async function connectWhatsApp() {
  if (connectInProgress || shuttingDown) return;
  connectInProgress = true;
  pairingCodeRequested = false;
  waState = 'connecting';

  try {
    const { state, saveCreds } = await useMongoAuthState(db);
    const auth = {
      creds: state.creds,
      keys: makeCacheableSignalKeyStore(state.keys, logger),
    };

    const sock = makeWASocket({
      auth,
      logger,
      markOnlineOnConnect: false,
      syncFullHistory: false,
      connectTimeoutMs: 60000,
      defaultQueryTimeoutMs: 60000,
    });

    socket = sock;
    sock.ev.on('creds.update', (update) => {
      saveCreds(update).catch((error) => logError('save WhatsApp credentials', error));
    });

    sock.ev.on('messages.upsert', async ({ messages, type }) => {
      if (type !== 'notify' || !Array.isArray(messages)) return;
      for (const message of messages) {
        try {
          await handleIncomingMessage(message);
        } catch (error) {
          await logError('WhatsApp message event', error);
        }
      }
    });

    sock.ev.on('connection.update', async (update) => {
      const { connection, lastDisconnect, qr } = update;

      if (qr && !state.creds.registered && !pairingCodeRequested) {
        pairingCodeRequested = true;
        try {
          const code = await sock.requestPairingCode(PHONE_NUMBER);
          console.log('\n========================================');
          console.log('MINDORA WHATSAPP PAIRING CODE:', code);
          console.log('WhatsApp > Linked Devices > Link a Device');
          console.log('Choose "Link with phone number instead".');
          console.log('========================================\n');
        } catch (error) {
          pairingCodeRequested = false;
          await logError('request WhatsApp pairing code', error);
        }
      }

      if (connection === 'open') {
        waState = 'connected';
        reconnectAttempt = 0;
        logger.info('MINDORA connected to WhatsApp');
      }

      if (connection === 'close') {
        const statusCode = Number(
          lastDisconnect?.error?.output?.statusCode
          || lastDisconnect?.error?.data?.statusCode
          || lastDisconnect?.error?.statusCode
          || 0,
        );
        socket = null;
        waState = statusCode === DisconnectReason.loggedOut ? 'logged_out' : 'disconnected';
        logger.warn({ statusCode, waState }, 'WhatsApp connection closed');

        if (statusCode === DisconnectReason.loggedOut) {
          logger.error('WhatsApp logged out. Restore the account by clearing the auth collection and pairing again.');
          return;
        }

        if (!shuttingDown && !reconnectTimer) {
          reconnectAttempt += 1;
          const delay = statusCode === DisconnectReason.restartRequired
            ? 1500
            : Math.min(30000, 2000 * (2 ** Math.min(reconnectAttempt - 1, 4)));
          reconnectTimer = setTimeout(() => {
            reconnectTimer = null;
            connectWhatsApp().catch((error) => logError('WhatsApp reconnect', error));
          }, delay);
        }
      }
    });
  } catch (error) {
    waState = 'disconnected';
    await logError('WhatsApp startup', error);
    if (!shuttingDown && !reconnectTimer) {
      reconnectAttempt += 1;
      const delay = Math.min(30000, 2000 * (2 ** Math.min(reconnectAttempt - 1, 4)));
      reconnectTimer = setTimeout(() => {
        reconnectTimer = null;
        connectWhatsApp().catch((nextError) => logError('WhatsApp reconnect', nextError));
      }, delay);
    }
  } finally {
    connectInProgress = false;
  }
}

app.get('/', (_req, res) => {
  res.status(200).type('text/plain').send('MINDORA bot alive');
});

app.get('/healthz', (_req, res) => {
  res.status(dbConnected ? 200 : 503).json({
    name: APP_NAME,
    version: APP_VERSION,
    database: dbConnected ? 'connected' : 'disconnected',
    whatsapp: waState,
    uptimeSeconds: Math.floor(process.uptime()),
  });
});

const server = app.listen(PORT, '0.0.0.0', () => {
  logger.info({ port: PORT }, 'MINDORA health server listening');
});

async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info({ signal }, 'Shutting down MINDORA');
  if (reconnectTimer) clearTimeout(reconnectTimer);
  server.close();

  try {
    if (socket?.end) socket.end(undefined);
  } catch (error) {
    logger.warn({ error: shortError(error) }, 'WhatsApp socket shutdown warning');
  }

  try {
    await mongoClient?.close();
  } catch (error) {
    logger.warn({ error: shortError(error) }, 'MongoDB shutdown warning');
  }
  process.exit(0);
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('unhandledRejection', (error) => {
  logError('unhandled promise rejection', error).catch(() => undefined);
});
process.on('uncaughtException', (error) => {
  logError('uncaught exception', error).finally(() => process.exit(1));
});

async function main() {
  try {
    await initializeDatabase();
    await connectWhatsApp();
    logger.info(`${APP_NAME} v${APP_VERSION} by ${DEVELOPER} is ready`);
  } catch (error) {
    await logError('startup', error);
    process.exit(1);
  }
}

main().catch((error) => {
  logger.fatal({ error: shortError(error) }, 'MINDORA could not start');
  process.exit(1);
});
