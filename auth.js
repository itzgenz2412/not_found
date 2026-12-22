import crypto from 'node:crypto';
import {
  BufferJSON,
  initAuthCreds,
  proto,
} from '@whiskeysockets/baileys';

const AUTH_COLLECTION = 'auth';

function getEncryptionKey() {
  const raw = process.env.AUTH_ENCRYPTION_KEY?.trim();
  if (!raw) return null;
  if (!/^[a-f0-9]{64}$/i.test(raw)) {
    throw new Error('AUTH_ENCRYPTION_KEY must be exactly 64 hexadecimal characters (32 bytes).');
  }
  return Buffer.from(raw, 'hex');
}

function pack(value, encryptionKey) {
  const json = JSON.stringify(value, BufferJSON.replacer);
  if (!encryptionKey) return { encrypted: false, data: json };

  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv('aes-256-gcm', encryptionKey, iv);
  const encrypted = Buffer.concat([cipher.update(json, 'utf8'), cipher.final()]);

  return {
    encrypted: true,
    iv: iv.toString('base64'),
    tag: cipher.getAuthTag().toString('base64'),
    data: encrypted.toString('base64'),
  };
}

function unpack(payload, encryptionKey) {
  if (!payload || typeof payload.data !== 'string') {
    throw new Error('A saved WhatsApp authentication record is damaged or incomplete.');
  }

  let json = payload.data;
  if (payload.encrypted) {
    if (!encryptionKey) {
      throw new Error('WhatsApp session is encrypted. Restore the original AUTH_ENCRYPTION_KEY in Render.');
    }

    const decipher = crypto.createDecipheriv(
      'aes-256-gcm',
      encryptionKey,
      Buffer.from(payload.iv, 'base64'),
    );
    decipher.setAuthTag(Buffer.from(payload.tag, 'base64'));
    json = Buffer.concat([
      decipher.update(Buffer.from(payload.data, 'base64')),
      decipher.final(),
    ]).toString('utf8');
  }

  return JSON.parse(json, BufferJSON.reviver);
}

/**
 * MongoDB-backed Baileys AuthenticationState.
 * Both credentials and Signal keys are persisted before write operations resolve.
 */
export async function useMongoAuthState(db) {
  const collection = db.collection(AUTH_COLLECTION);
  const encryptionKey = getEncryptionKey();
  const savedCreds = await collection.findOne({ _id: 'creds' });
  const creds = savedCreds?.payload
    ? unpack(savedCreds.payload, encryptionKey)
    : initAuthCreds();

  let credsWriteQueue = Promise.resolve();
  const saveCreds = (update = {}) => {
    if (update && typeof update === 'object') Object.assign(creds, update);

    credsWriteQueue = credsWriteQueue
      .catch(() => undefined)
      .then(() => collection.replaceOne(
        { _id: 'creds' },
        {
          _id: 'creds',
          payload: pack(creds, encryptionKey),
          updatedAt: new Date(),
        },
        { upsert: true },
      ));

    return credsWriteQueue;
  };

  const keys = {
    async get(type, ids) {
      if (!Array.isArray(ids) || ids.length === 0) return {};

      const documents = await collection.find({
        _id: { $in: ids.map((id) => `key:${type}:${id}`) },
      }).toArray();

      const result = {};
      for (const document of documents) {
        const id = document.keyId;
        let value = unpack(document.payload, encryptionKey);

        if (type === 'app-state-sync-key' && value) {
          value = proto.Message.AppStateSyncKeyData.fromObject(value);
        }

        result[id] = value;
      }

      return result;
    },

    async set(data) {
      const operations = [];

      for (const [type, entries] of Object.entries(data || {})) {
        for (const [id, value] of Object.entries(entries || {})) {
          const documentId = `key:${type}:${id}`;

          if (value === null || value === undefined) {
            operations.push({ deleteOne: { filter: { _id: documentId } } });
          } else {
            operations.push({
              replaceOne: {
                filter: { _id: documentId },
                replacement: {
                  _id: documentId,
                  type,
                  keyId: id,
                  payload: pack(value, encryptionKey),
                  updatedAt: new Date(),
                },
                upsert: true,
              },
            });
          }
        }
      }

      if (operations.length) {
        await collection.bulkWrite(operations, { ordered: false });
      }
    },

    async clear() {
      await collection.deleteMany({ _id: { $ne: 'creds' } });
    },
  };

  if (!savedCreds) await saveCreds();
  return { state: { creds, keys }, saveCreds };
}
