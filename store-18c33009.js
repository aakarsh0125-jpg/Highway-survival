/* ---------- one small store, so the storage can be swapped ----------
   Upstash Redis over its REST API when the two env vars exist, a local file
   when they do not, and memory as the last resort. Nothing else in the server
   knows where the data lives. */
'use strict';
const fs = require('fs');
const path = require('path');

const URL_ENV = process.env.UPSTASH_REDIS_REST_URL || '';
const TOKEN_ENV = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const LOCAL_FILE = process.env.HS_STORE_FILE || path.join(__dirname, 'store.local.json');

const upstash = !!(URL_ENV && TOKEN_ENV);

async function upstashCmd(args) {
  const res = await fetch(URL_ENV, {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + TOKEN_ENV, 'Content-Type': 'application/json' },
    body: JSON.stringify(args)
  });
  if (!res.ok) throw new Error('store said ' + res.status);
  const j = await res.json();
  if (j.error) throw new Error('store error: ' + j.error);
  return j.result;
}

/* the file store is only for running the server locally */
const file = { loaded: false, data: {} };
function fileLoad() {
  if (file.loaded) return;
  file.loaded = true;
  try { file.data = JSON.parse(fs.readFileSync(LOCAL_FILE, 'utf8')); } catch (e) { file.data = {}; }
}
function fileSave() {
  try { fs.writeFileSync(LOCAL_FILE, JSON.stringify(file.data)); } catch (e) { }
}

const Store = {
  kind: upstash ? 'upstash' : 'file',
  async get(key) {
    if (upstash) { const v = await upstashCmd(['GET', key]); return v === null ? null : v; }
    fileLoad(); return file.data[key] === undefined ? null : file.data[key];
  },
  async set(key, value) {
    if (upstash) { await upstashCmd(['SET', key, String(value)]); return true; }
    fileLoad(); file.data[key] = String(value); fileSave(); return true;
  },
  async del(key) {
    if (upstash) { await upstashCmd(['DEL', key]); return true; }
    fileLoad(); delete file.data[key]; fileSave(); return true;
  },
  async getJson(key, dflt) {
    const v = await this.get(key);
    if (v === null) return dflt;
    try { return JSON.parse(v); } catch (e) { return dflt; }
  },
  async setJson(key, obj) { return this.set(key, JSON.stringify(obj)); },
  async healthy() {
    try { await this.set('hs:ping', String(Date.now())); return true; } catch (e) { return false; }
  }
};

module.exports = { Store, upstash };
