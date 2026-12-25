#!/usr/bin/env node
// Side-by-side conformance harness comparing `rustash` against the official
// Upstash QStash Go dev binary (`@upstash/qstash-cli dev`).
//
// Usage:
//   node tools/oracle-conformance/run.mjs
//
// Environment:
//   QSTASH_BIN   Path to the official `qstash` binary (auto-detected if unset).
//   RUSTASH_BIN  Path to the `rustash` binary (default: target/release/rustash).
//
// Exit codes:
//   0  All strict conformance checks passed.
//   1  One or more conformance checks failed.
//   2  Harness error (missing binary or failed startup).

import http from 'node:http';
import crypto from 'node:crypto';
import net from 'node:net';
import { execSync, spawn } from 'node:child_process';
import { existsSync, readdirSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, '../..');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------------------------------------------------------------------------
// Binary discovery & ephemeral ports
// ---------------------------------------------------------------------------
function findQStashBin() {
  if (process.env.QSTASH_BIN) {
    if (existsSync(process.env.QSTASH_BIN)) return process.env.QSTASH_BIN;
    throw new Error(`QSTASH_BIN does not exist: ${process.env.QSTASH_BIN}`);
  }
  try {
    const p = execSync('command -v qstash', { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim();
    if (p && existsSync(p)) return p;
  } catch {}
  const npxDir = join(homedir(), '.npm', '_npx');
  if (existsSync(npxDir)) {
    const candidates = [];
    for (const entry of readdirSync(npxDir)) {
      const bin = join(npxDir, entry, 'node_modules', '@upstash', 'qstash-cli', 'bin', 'qstash');
      if (existsSync(bin)) {
        let ver = '0.0.0';
        try {
          ver = execSync(`"${bin}" version`, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim();
        } catch {}
        candidates.push({ bin, ver });
      }
    }
    if (candidates.length > 0) {
      candidates.sort((a, b) => b.ver.localeCompare(a.ver, undefined, { numeric: true }));
      return candidates[0].bin;
    }
  }
  const cacheDir = join(homedir(), '.cache', 'upstash', 'qstash-dev');
  if (existsSync(cacheDir)) {
    for (const entry of readdirSync(cacheDir)) {
      const bin = join(cacheDir, entry);
      if (entry.startsWith('qstash') && existsSync(bin)) return bin;
    }
  }
  throw new Error(
    'Official qstash binary not found. Fetch it with `npx -y @upstash/qstash-cli --version` or set QSTASH_BIN=/path/to/qstash.',
  );
}

function findRustashBin() {
  const bin = process.env.RUSTASH_BIN || join(REPO, 'target', 'release', 'rustash');
  if (!existsSync(bin)) {
    throw new Error(`rustash binary not found at ${bin}. Build with \`cargo build --release --locked\` or set RUSTASH_BIN.`);
  }
  return bin;
}

function freePort() {
  return new Promise((resolvePort, reject) => {
    const srv = net.createServer();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolvePort(port));
    });
  });
}

// ---------------------------------------------------------------------------
// Local HTTP sink
// ---------------------------------------------------------------------------
const sinkRecords = [];
let failOnceCount = {};

function startSink() {
  return new Promise((resolveSink) => {
    const server = http.createServer((req, res) => {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        const rawBody = Buffer.concat(chunks);
        sinkRecords.push({
          ts: Date.now(),
          method: req.method,
          url: req.url,
          headers: req.headers,
          bodyText: rawBody.toString('utf8'),
        });

        if (req.url.startsWith('/fail500')) {
          res.writeHead(500, { 'Content-Type': 'application/json', 'X-Sink-Err': 'boom' });
          res.end(JSON.stringify({ err: 'server_error' }));
          return;
        }
        if (req.url.startsWith('/nr-both')) {
          res.writeHead(489, { 'Upstash-NonRetryable-Error': 'true', 'Content-Type': 'text/plain' });
          res.end('stop');
          return;
        }
        if (req.url.startsWith('/nr-489-only')) {
          res.writeHead(489, { 'Content-Type': 'text/plain' });
          res.end('retry-489');
          return;
        }
        if (req.url.startsWith('/nr-hdr-only')) {
          res.writeHead(500, { 'Upstash-NonRetryable-Error': 'true', 'Content-Type': 'text/plain' });
          res.end('retry-hdr');
          return;
        }
        if (req.url.startsWith('/fail-once/')) {
          failOnceCount[req.url] = (failOnceCount[req.url] || 0) + 1;
          if (failOnceCount[req.url] === 1) {
            res.writeHead(503, { 'Retry-After': '1', 'Content-Type': 'text/plain' });
            res.end('try again');
            return;
          }
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ recovered: true }));
          return;
        }
        if (req.url.startsWith('/redirect302')) {
          res.writeHead(302, { Location: '/redirected-target' });
          res.end();
          return;
        }
        if (req.url.startsWith('/redirect307')) {
          res.writeHead(307, { Location: '/redirected-target-307' });
          res.end();
          return;
        }
        res.writeHead(200, { 'Content-Type': 'application/json', 'X-Sink-Reply': 'yes' });
        res.end(JSON.stringify({ ok: true, path: req.url, method: req.method }));
      });
    });
    server.listen(0, '127.0.0.1', () => {
      resolveSink({ server, baseUrl: `http://127.0.0.1:${server.address().port}` });
    });
  });
}

function clearSink() {
  sinkRecords.length = 0;
  failOnceCount = {};
}

async function waitForSink(pred, timeoutMs = 4000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const found = sinkRecords.find(pred);
    if (found) return found;
    await sleep(40);
  }
  return null;
}

// ---------------------------------------------------------------------------
// Servers
// ---------------------------------------------------------------------------
async function startQStash(bin, port, logPort) {
  const proc = spawn(bin, ['dev', '-port', String(port), '-log-port', String(logPort)], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let out = '';
  const creds = await new Promise((resolveCreds, reject) => {
    const timer = setTimeout(() => reject(new Error(`qstash startup timeout:\n${out}`)), 15000);
    const onData = (d) => {
      out += d.toString();
      const tok = out.match(/QSTASH_TOKEN=([^\s]+)/);
      const cur = out.match(/QSTASH_CURRENT_SIGNING_KEY=([^\s]+)/);
      const nxt = out.match(/QSTASH_NEXT_SIGNING_KEY=([^\s]+)/);
      if (tok && cur && nxt) {
        clearTimeout(timer);
        resolveCreds({ token: tok[1], currentKey: cur[1], nextKey: nxt[1] });
      }
    };
    proc.stdout.on('data', onData);
    proc.stderr.on('data', onData);
    proc.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`qstash exited early (${code}):\n${out}`));
    });
  });
  await sleep(300);
  return {
    name: 'qstash',
    proc,
    baseUrl: `http://127.0.0.1:${port}`,
    token: creds.token,
    currentKey: creds.currentKey,
    nextKey: creds.nextKey,
  };
}

async function startRustash(bin, port, creds) {
  const proc = spawn(bin, [], {
    env: {
      ...process.env,
      PORT: String(port),
      DATABASE_URL: ':memory:',
      QSTASH_TOKEN: creds.token,
      QSTASH_CURRENT_SIGNING_KEY: creds.currentKey,
      QSTASH_NEXT_SIGNING_KEY: creds.nextKey,
      ALLOW_PRIVATE_DESTINATIONS: 'true',
      DISPATCH_TICK_MS: '40',
      SCHEDULER_TICK_MS: '200',
      LOG_LEVEL: 'warn',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let out = '';
  proc.stdout.on('data', (d) => (out += d.toString()));
  proc.stderr.on('data', (d) => (out += d.toString()));
  const baseUrl = `http://127.0.0.1:${port}`;
  for (let i = 0; i < 80; i++) {
    try {
      if ((await fetch(`${baseUrl}/v2/health`)).ok) {
        return {
          name: 'rustash',
          proc,
          baseUrl,
          token: creds.token,
          currentKey: creds.currentKey,
          nextKey: creds.nextKey,
        };
      }
    } catch {}
    await sleep(50);
  }
  throw new Error(`rustash startup timeout:\n${out}`);
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
async function req(target, method, path, { headers = {}, body = undefined, noAuth = false } = {}) {
  const h = { ...headers };
  if (!noAuth && !Object.keys(h).some((k) => k.toLowerCase() === 'authorization')) {
    h.Authorization = `Bearer ${target.token}`;
  }
  const resp = await fetch(`${target.baseUrl}${path}`, { method, headers: h, body });
  const text = await resp.text();
  let json = null;
  try {
    json = JSON.parse(text);
  } catch {}
  return { status: resp.status, text, json };
}

function decodeJwt(jwt, key) {
  const parts = String(jwt || '').split('.');
  if (parts.length !== 3) return { error: 'malformed' };
  const b64u = (s) => Buffer.from(s.replace(/-/g, '+').replace(/_/g, '/'), 'base64').toString('utf8');
  const header = JSON.parse(b64u(parts[0]));
  const payload = JSON.parse(b64u(parts[1]));
  const mac = crypto.createHmac('sha256', key).update(`${parts[0]}.${parts[1]}`).digest('base64url');
  return { header, payload, sigValid: mac === parts[2], claimKeys: Object.keys(payload).sort() };
}

function sortedKeys(obj) {
  return obj && typeof obj === 'object' && !Array.isArray(obj) ? Object.keys(obj).sort() : null;
}

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

// Intentional supersets and known Oracle dev-binary quirks reported transparently.
const INTENTIONAL_NOTES = [
  'Legacy /v1/* mirror routes are preserved by rustash (removed in qstash-cli 2.44.2).',
  'GET /v2/health is unauthenticated in rustash (401 in qstash-cli dev) for container probes.',
  'URL credentials (http://user:pass@host) are rejected with 400 by rustash for safety.',
  'Idempotency-Key is accepted as an alias for Upstash-Deduplication-Id in rustash.',
  'Upstash-Redact-Fields accepts plural `headers` alongside official singular `header`.',
  'Upstash-Delay accepts bare integer seconds alongside Go durations (incl. `500ms`).',
  'GET /v2/dlq and POST /v2/dlq/retry include additive operational fields (`kind`, `retried`, `lastError`, `messageIds`, etc.).',
  'GET /v2/queues/{name} lag is always -2 in qstash-cli 2.44.2 dev mode; rustash reports real lag.',
  'POST /v2/notify/{eventId} puts workflowUrl in workflowRunId in qstash-cli 2.44.2 dev mode; rustash returns the real runId.',
];

// ---------------------------------------------------------------------------
// Suite
// ---------------------------------------------------------------------------
async function main() {
  const qstashBin = findQStashBin();
  const rustashBin = findRustashBin();
  const qPort = await freePort();
  const qLogPort = await freePort();
  const rPort = await freePort();
  const sink = await startSink();
  let qstash;
  let rustash;
  let passed = 0;
  let failed = 0;

  const check = async (name, fn) => {
    try {
      await fn();
      passed += 1;
      console.log(`[PASS] ${name}`);
    } catch (e) {
      failed += 1;
      console.error(`[FAIL] ${name}: ${e.message}`);
    }
  };

  const both = async (fn) => {
    clearSink();
    const q = await fn(qstash, 'qstash');
    clearSink();
    const r = await fn(rustash, 'rustash');
    return { q, r };
  };

  try {
    const ver = execSync(`"${qstashBin}" version`, { encoding: 'utf8' }).trim();
    qstash = await startQStash(qstashBin, qPort, qLogPort);
    rustash = await startRustash(rustashBin, rPort, qstash);
    assert(qstash.baseUrl !== rustash.baseUrl, 'Oracle and rustash must listen on distinct URLs');
    console.log(`Oracle: qstash ${ver} (${qstash.baseUrl}) | SUT: rustash (${rustash.baseUrl}) | Sink: ${sink.baseUrl}\n`);

    // 1. Auth
    await check('1. Auth (missing/invalid bearer 401 JSON, ?qstash_token=)', async () => {
      const { q, r } = await both(async (t) => ({
        miss: await req(t, 'GET', '/v2/schedules', { noAuth: true }),
        bad: await req(t, 'GET', '/v2/schedules', { headers: { Authorization: 'Bearer nope' } }),
        query: await req(t, 'GET', `/v2/schedules?qstash_token=${encodeURIComponent(t.token)}`, { noAuth: true }),
      }));
      assert(q.miss.status === 401 && r.miss.status === 401 && q.miss.json?.error && r.miss.json?.error, 'missing auth mismatch');
      assert(q.bad.status === 401 && r.bad.status === 401 && q.bad.json?.error && r.bad.json?.error, 'invalid auth mismatch');
      assert(q.query.status === 200 && r.query.status === 200, 'query token mismatch');
    });

    // 2. Malformed JSON -> 400
    await check('2. Malformed JSON returns 400 across endpoints', async () => {
      const paths = ['/v2/batch', '/v2/queues', '/v2/topics/tbad/endpoints', '/v2/wait/ebad'];
      const { q, r } = await both(async (t) => {
        const out = {};
        for (const p of paths) {
          out[p] = (await req(t, 'POST', p, { headers: { 'Content-Type': 'application/json' }, body: '{bad' })).status;
        }
        return out;
      });
      for (const p of paths) {
        assert(q[p] === 400 && r[p] === 400, `${p}: Q=${q[p]} R=${r[p]}`);
      }
    });

    // 3. Publish + wire delivery + JWT signature
    await check('3. Publish + wire delivery headers + JWT padded body claim', async () => {
      const { q, r } = await both(async (t, tag) => {
        const dest = `${sink.baseUrl}/echo/${tag}?foo=1`;
        const resp = await req(t, 'POST', `/v2/publish/${dest}`, {
          headers: {
            'Content-Type': 'application/json',
            'Upstash-Forward-X-Custom': 'val',
            'Upstash-Label': 'lbl-wire',
            'X-Unprefixed': 'drop',
          },
          body: '{"hello":"world"}',
        });
        const del = await waitForSink((s) => s.url === `/echo/${tag}?foo=1`);
        return { resp, del, jwt: del ? decodeJwt(del.headers['upstash-signature'], t.currentKey) : null };
      });
      assert(q.resp.status === 201 && r.resp.status === 201, `status Q=${q.resp.status} R=${r.resp.status}`);
      assert(q.jwt.sigValid && r.jwt.sigValid, 'JWT signature invalid');
      assert(JSON.stringify(q.jwt.claimKeys) === JSON.stringify(r.jwt.claimKeys), `JWT claims Q=${q.jwt.claimKeys} R=${r.jwt.claimKeys}`);
      assert(q.jwt.payload.body === r.jwt.payload.body, `JWT body claim Q=${q.jwt.payload.body} R=${r.jwt.payload.body}`);
      for (const h of ['upstash-message-id', 'upstash-retried', 'upstash-retries', 'upstash-label', 'user-agent', 'x-custom']) {
        assert(Boolean(q.del.headers[h]) && Boolean(r.del.headers[h]), `missing wire header ${h}`);
      }
      assert(!q.del.headers['x-unprefixed'] && !r.del.headers['x-unprefixed'], 'unprefixed header leaked');
    });

    // 4. Deduplication
    await check('4. Deduplication (explicit ID & content-based)', async () => {
      const { q, r } = await both(async (t, tag) => {
        const dest = `${sink.baseUrl}/dedup/${tag}`;
        const h1 = { 'Upstash-Deduplication-Id': `d-${tag}`, 'Upstash-Delay': '30s' };
        const a1 = await req(t, 'POST', `/v2/publish/${dest}`, { headers: h1, body: 'a' });
        const a2 = await req(t, 'POST', `/v2/publish/${dest}`, { headers: h1, body: 'a' });
        const h2 = { 'Upstash-Content-Based-Deduplication': 'true', 'Upstash-Delay': '30s' };
        const b1 = await req(t, 'POST', `/v2/publish/${dest}`, { headers: h2, body: 'same' });
        const b2 = await req(t, 'POST', `/v2/publish/${dest}`, { headers: h2, body: 'same' });
        return {
          aSame: a1.json?.messageId === a2.json?.messageId && a2.json?.deduplicated === true,
          bSame: b1.json?.messageId === b2.json?.messageId && b2.json?.deduplicated === true,
        };
      });
      assert(q.aSame && r.aSame && q.bSame && r.bSame, `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    // 5. Retry-delay expressions
    await check('5. Upstash-Retry-Delay expression validation', async () => {
      const cases = [
        ['pow(2, retried) * 1000', 201],
        ['max(1000, pow(2, retried) * 1000)', 201],
        ['pow(2, n) * 1000', 400],
        ['30s', 400],
      ];
      const { q, r } = await both(async (t, tag) => {
        const out = {};
        for (const [expr] of cases) {
          out[expr] = (await req(t, 'POST', `/v2/publish/${sink.baseUrl}/rd/${tag}`, {
            headers: { 'Upstash-Delay': '60s', 'Upstash-Retry-Delay': expr },
            body: 'x',
          })).status;
        }
        return out;
      });
      for (const [expr, expected] of cases) {
        assert(q[expr] === expected && r[expr] === expected, `${expr}: Q=${q[expr]} R=${r[expr]}`);
      }
    });

    // 6. Redaction
    await check('6. Upstash-Redact-Fields (`body`, `header`, `header[X-Secret]`) in Message & DLQ', async () => {
      const { q, r } = await both(async (t, tag) => {
        const dest = `${sink.baseUrl}/fail500?red=${tag}`;
        const hAll = await req(t, 'POST', `/v2/publish/${sink.baseUrl}/rh/${tag}`, {
          headers: { 'Upstash-Delay': '60s', 'Upstash-Redact-Fields': 'body, header' },
          body: 's',
        });
        const pMsg = await req(t, 'POST', `/v2/publish/${sink.baseUrl}/rm/${tag}`, {
          headers: {
            'Upstash-Delay': '60s',
            'Upstash-Redact-Fields': 'body, header[X-Secret]',
            'Upstash-Forward-X-Secret': 's3cr3t',
            'Upstash-Forward-X-Open': 'open',
          },
          body: 'secret-msg',
        });
        const msg = await req(t, 'GET', `/v2/messages/${pMsg.json?.messageId}`);
        const pFail = await req(t, 'POST', `/v2/publish/${dest}`, {
          headers: {
            'Upstash-Retries': '0',
            'Upstash-Redact-Fields': 'body, header[X-Secret]',
            'Upstash-Forward-X-Secret': 's3cr3t',
          },
          body: 'secret-fail',
        });
        const wire = await waitForSink((s) => s.url === `/fail500?red=${tag}`);
        await sleep(900);
        const dlq = await req(t, 'GET', `/v2/dlq?messageId=${pFail.json?.messageId}`);
        const item = dlq.json?.messages?.[0];
        return {
          hAllStatus: hAll.status,
          msgBody: msg.json?.body,
          msgSecret: Object.entries(msg.json?.header || {}).find(([k]) => k.toLowerCase() === 'x-secret')?.[1]?.[0],
          wireBody: wire?.bodyText,
          wireSecret: wire?.headers['x-secret'],
          dlqBody: item?.body,
          dlqSecret: Object.entries(item?.header || {}).find(([k]) => k.toLowerCase() === 'x-secret')?.[1]?.[0],
        };
      });
      assert(q.hAllStatus === 201 && r.hAllStatus === 201, `singular header Q=${q.hAllStatus} R=${r.hAllStatus}`);
      assert(q.msgBody === r.msgBody && r.msgBody.startsWith('REDACTED:'), `msgBody Q=${q.msgBody} R=${r.msgBody}`);
      assert(q.msgSecret === r.msgSecret && r.msgSecret.startsWith('REDACTED:'), `msgSecret Q=${q.msgSecret} R=${r.msgSecret}`);
      assert(q.wireBody === 'secret-fail' && r.wireBody === 'secret-fail', 'wire body must remain plaintext');
      assert(q.wireSecret === 's3cr3t' && r.wireSecret === 's3cr3t', 'wire header must remain plaintext');
      assert(q.dlqBody === r.dlqBody && r.dlqBody.startsWith('REDACTED:'), `dlqBody Q=${q.dlqBody} R=${r.dlqBody}`);
      assert(q.dlqSecret === r.dlqSecret && r.dlqSecret.startsWith('REDACTED:'), `dlqSecret Q=${q.dlqSecret} R=${r.dlqSecret}`);
    });

    // 7. Method, Header-Forward, 500ms delay, Not-Before, ftp:// -> 400
    await check('7. Upstash-Method, Header-Forward, Delay 500ms, Not-Before, ftp:// rejection', async () => {
      const { q, r } = await both(async (t, tag) => {
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/put/${tag}`, {
          headers: { 'Upstash-Method': 'PUT' },
          body: 'put-body',
        });
        const dPut = await waitForSink((s) => s.url === `/put/${tag}`);
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/hf/${tag}`, {
          headers: { 'Upstash-Header-Forward': 'true', 'X-Raw': 'rawval' },
          body: 'hf',
        });
        const dHf = await waitForSink((s) => s.url === `/hf/${tag}`);
        const d500 = await req(t, 'POST', `/v2/publish/${sink.baseUrl}/ms/${tag}`, {
          headers: { 'Upstash-Delay': '500ms' },
          body: 'ms',
        });
        const futureSec = Math.floor(Date.now() / 1000) + 120;
        const nb = await req(t, 'POST', `/v2/publish/${sink.baseUrl}/nb/${tag}`, {
          headers: { 'Upstash-Not-Before': String(futureSec) },
          body: 'nb',
        });
        const ftp = await req(t, 'POST', '/v2/publish/ftp://example.com/a', { body: 'x' });
        return {
          putMethod: dPut?.method,
          hfVal: dHf?.headers['x-raw'],
          d500: d500.status,
          nb: nb.status,
          ftp: ftp.status,
        };
      });
      assert(q.putMethod === 'PUT' && r.putMethod === 'PUT', 'PUT mismatch');
      assert(q.hfVal === 'rawval' && r.hfVal === 'rawval', 'Header-Forward mismatch');
      assert(q.d500 === 201 && r.d500 === 201, `500ms Q=${q.d500} R=${r.d500}`);
      assert(q.nb === 201 && r.nb === 201, `notBefore Q=${q.nb} R=${r.nb}`);
      assert(q.ftp === 400 && r.ftp === 400, `ftp Q=${q.ftp} R=${r.ftp}`);
    });

    // 8. Redirects
    await check('8. Delivery redirects (302 -> GET, 307 -> POST+body)', async () => {
      const { q, r } = await both(async (t, tag) => {
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/redirect302?t=${tag}`, { headers: { 'Upstash-Retries': '0' }, body: 'p302' });
        const d302 = await waitForSink((s) => s.url === '/redirected-target');
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/redirect307?t=${tag}`, { headers: { 'Upstash-Retries': '0' }, body: 'p307' });
        const d307 = await waitForSink((s) => s.url === '/redirected-target-307');
        return {
          r302: { method: d302?.method, body: d302?.bodyText },
          r307: { method: d307?.method, body: d307?.bodyText },
        };
      });
      assert(JSON.stringify(q) === JSON.stringify(r), `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    // 9. Callbacks
    await check('9. Success & Failure Callbacks schema (numeric timestamps, failureCallback, no retried)', async () => {
      const { q, r } = await both(async (t, tag) => {
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/cbs/${tag}`, {
          headers: { 'Upstash-Callback': `${sink.baseUrl}/cb-ok/${tag}`, 'Upstash-Retries': '0' },
          body: 'ok-src',
        });
        const ok = await waitForSink((s) => s.url === `/cb-ok/${tag}`);
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/fail500?cb=${tag}`, {
          headers: { 'Upstash-Failure-Callback': `${sink.baseUrl}/cb-fail/${tag}`, 'Upstash-Retries': '0' },
          body: 'fail-src',
        });
        const fail = await waitForSink((s) => s.url === `/cb-fail/${tag}`);
        return { ok: JSON.parse(ok.bodyText), fail: JSON.parse(fail.bodyText) };
      });
      assert(JSON.stringify(sortedKeys(q.ok)) === JSON.stringify(sortedKeys(r.ok)), `OK keys Q=${sortedKeys(q.ok)} R=${sortedKeys(r.ok)}`);
      assert(JSON.stringify(sortedKeys(q.fail)) === JSON.stringify(sortedKeys(r.fail)), `FAIL keys Q=${sortedKeys(q.fail)} R=${sortedKeys(r.fail)}`);
      assert(typeof r.ok.notBefore === 'number' && typeof r.ok.createdAt === 'number', 'callback timestamps must be numbers');
      assert(typeof r.fail.failureCallback === 'string' && !('retried' in r.fail), 'failure callback schema mismatch');
    });

    // 10. Non-retryable & Retry-After
    await check('10. Non-retryable requires 489 AND Upstash-NonRetryable-Error: true + Retry-After', async () => {
      const { q, r } = await both(async (t, tag) => {
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/nr-both?t=${tag}`, { headers: { 'Upstash-Retries': '2', 'Upstash-Retry-Delay': '100' }, body: 'x' });
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/nr-489-only?t=${tag}`, { headers: { 'Upstash-Retries': '2', 'Upstash-Retry-Delay': '100' }, body: 'x' });
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/nr-hdr-only?t=${tag}`, { headers: { 'Upstash-Retries': '2', 'Upstash-Retry-Delay': '100' }, body: 'x' });
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/fail-once/${tag}`, { headers: { 'Upstash-Retries': '2' }, body: 'x' });
        await sleep(2400);
        return {
          both: sinkRecords.filter((s) => s.url === `/nr-both?t=${tag}`).length,
          only489: sinkRecords.filter((s) => s.url === `/nr-489-only?t=${tag}`).length,
          onlyHdr: sinkRecords.filter((s) => s.url === `/nr-hdr-only?t=${tag}`).length,
          fo: sinkRecords.filter((s) => s.url === `/fail-once/${tag}`).length,
        };
      });
      assert(JSON.stringify(q) === JSON.stringify(r), `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
      assert(r.both === 1 && r.only489 === 3 && r.onlyHdr === 3 && r.fo === 2, `unexpected hit counts ${JSON.stringify(r)}`);
    });

    // 11. Batch
    await check('11. Batch (valid, non-string body 400, partial invalid ftp:// 400)', async () => {
      const { q, r } = await both(async (t, tag) => {
        const ok = await req(t, 'POST', '/v2/batch', {
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify([
            { destination: `${sink.baseUrl}/b1/${tag}`, body: 'hi', headers: { 'Upstash-Delay': '60s' } },
          ]),
        });
        const badBody = await req(t, 'POST', '/v2/batch', {
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify([{ destination: `${sink.baseUrl}/b2/${tag}`, body: { a: 1 } }]),
        });
        const partial = await req(t, 'POST', '/v2/batch', {
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify([
            { destination: `${sink.baseUrl}/b3/${tag}`, body: 'ok', headers: { 'Upstash-Delay': '60s' } },
            { destination: 'ftp://bad.example/x', body: 'bad' },
          ]),
        });
        return { ok: ok.status, badBody: badBody.status, partial: partial.status };
      });
      assert(q.ok === 201 && r.ok === 201 && q.badBody === 400 && r.badBody === 400 && q.partial === 400 && r.partial === 400,
        `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    // 12. Messages
    await check('12. Messages (GET metadata, DELETE {"cancelled":1}, bulk DELETE, 404 after delivery)', async () => {
      const { q, r } = await both(async (t, tag) => {
        const p = await req(t, 'POST', `/v2/publish/${sink.baseUrl}/m/${tag}`, {
          headers: { 'Upstash-Delay': '120s', 'Upstash-Retries': '2', 'Upstash-Label': 'mlbl', 'Upstash-Callback': `${sink.baseUrl}/cb` },
          body: 'mb',
        });
        const id = p.json.messageId;
        const g = await req(t, 'GET', `/v2/messages/${id}`);
        const d = await req(t, 'DELETE', `/v2/messages/${id}`);
        const p2 = await req(t, 'POST', `/v2/publish/${sink.baseUrl}/mdone/${tag}`, { body: 'x' });
        await waitForSink((s) => s.url === `/mdone/${tag}`);
        await sleep(250);
        const after = await req(t, 'GET', `/v2/messages/${p2.json.messageId}`);
        const pb1 = await req(t, 'POST', `/v2/publish/${sink.baseUrl}/mb1/${tag}`, { headers: { 'Upstash-Delay': '120s' }, body: '1' });
        const pb2 = await req(t, 'POST', `/v2/publish/${sink.baseUrl}/mb2/${tag}`, { headers: { 'Upstash-Delay': '120s' }, body: '2' });
        const bulk = await req(t, 'DELETE', '/v2/messages', {
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ messageIds: [pb1.json.messageId, pb2.json.messageId] }),
        });
        return {
          gStatus: g.status,
          gKeys: sortedKeys(g.json),
          dStatus: d.status,
          dJson: d.json,
          after: after.status,
          bulkStatus: bulk.status,
          bulkJson: bulk.json,
        };
      });
      assert(q.gStatus === 200 && r.gStatus === 200, 'GET status mismatch');
      for (const k of q.gKeys) {
        assert(r.gKeys.includes(k), `GET /v2/messages/{id} missing official key ${k}`);
      }
      assert(q.dStatus === 202 && r.dStatus === 202 && q.dJson?.cancelled === 1 && r.dJson?.cancelled === 1, 'DELETE body mismatch');
      assert(q.bulkStatus === 202 && r.bulkStatus === 202 && q.bulkJson?.cancelled === 2 && r.bulkJson?.cancelled === 2, 'bulk DELETE mismatch');
      assert(q.after === 404 && r.after === 404, 'after delivery must be 404');
    });

    // 13. Queues
    await check('13. Queues CRUD + pause/resume + enqueue', async () => {
      const { q, r } = await both(async (t, tag) => {
        const name = `q-${tag}`;
        const create = await req(t, 'POST', '/v2/queues', { headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ queueName: name, parallelism: 2 }) });
        const get = await req(t, 'GET', `/v2/queues/${name}`);
        const pause = await req(t, 'POST', `/v2/queues/${name}/pause`);
        const enq = await req(t, 'POST', `/v2/enqueue/${name}/${sink.baseUrl}/eq/${tag}`, { body: 'q' });
        const resume = await req(t, 'POST', `/v2/queues/${name}/resume`);
        const del = await req(t, 'DELETE', `/v2/queues/${name}`);
        return { create: create.status, keys: sortedKeys(get.json), pause: pause.status, enq: enq.status, resume: resume.status, del: del.status };
      });
      assert(JSON.stringify(q) === JSON.stringify(r), `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    // 14. URL Groups (Topics)
    await check('14. URL Groups (201 add, remove by name, fan-out publish)', async () => {
      const { q, r } = await both(async (t, tag) => {
        const name = `ug-${tag}`;
        const add = await req(t, 'POST', `/v2/topics/${name}/endpoints`, {
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ endpoints: [{ name: 'ep1', url: `${sink.baseUrl}/u1/${tag}` }, { name: 'ep2', url: `${sink.baseUrl}/u2/${tag}` }] }),
        });
        const pub = await req(t, 'POST', `/v2/publish/${name}`, { headers: { 'Upstash-Delay': '60s' }, body: 'f' });
        const rem = await req(t, 'DELETE', `/v2/topics/${name}/endpoints`, {
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ endpoints: [{ name: 'ep1' }] }),
        });
        const after = await req(t, 'GET', `/v2/topics/${name}`);
        const del = await req(t, 'DELETE', `/v2/topics/${name}`);
        return { add: add.status, pub: pub.status, pubLen: pub.json?.length, rem: rem.status, left: after.json?.endpoints?.length, del: del.status };
      });
      assert(JSON.stringify(q) === JSON.stringify(r), `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    // 15. Schedules
    await check('15. Schedules CRUD + metadata (label, labels, flowControlKey, period, parallelism)', async () => {
      const { q, r } = await both(async (t, tag) => {
        const c = await req(t, 'POST', `/v2/schedules/${sink.baseUrl}/sc/${tag}`, {
          headers: {
            'Upstash-Cron': 'CRON_TZ=UTC */5 * * * *',
            'Upstash-Label': 'sc-lbl',
            'Upstash-Flow-Control-Key': `sfc-${tag}`,
            'Upstash-Flow-Control-Value': 'parallelism=2, period=10s',
          },
          body: 'sb',
        });
        const sid = c.json.scheduleId;
        const g = await req(t, 'GET', `/v2/schedules/${sid}`);
        const p = await req(t, 'POST', `/v2/schedules/${sid}/pause`);
        const gp = await req(t, 'GET', `/v2/schedules/${sid}`);
        const res = await req(t, 'POST', `/v2/schedules/${sid}/resume`);
        const del = await req(t, 'DELETE', `/v2/schedules/${sid}`);
        return { c: c.status, keys: sortedKeys(g.json), pause: p.status, isPaused: gp.json?.isPaused, resume: res.status, del: del.status };
      });
      assert(JSON.stringify(q) === JSON.stringify(r), `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    // 16. DLQ
    await check('16. DLQ filters, single retry (201), bulk retry by ?label= (cursor + responses), delete single & bulk', async () => {
      const { q, r } = await both(async (t, tag) => {
        const p1 = await req(t, 'POST', `/v2/publish/${sink.baseUrl}/fail500?dlqa=${tag}`, { headers: { 'Upstash-Retries': '0', 'Upstash-Label': `dlqa-${tag}` }, body: '1' });
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/fail500?dlqb=${tag}`, { headers: { 'Upstash-Retries': '0', 'Upstash-Label': `dlqb-${tag}` }, body: '2' });
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/fail500?dlqc=${tag}`, { headers: { 'Upstash-Retries': '0', 'Upstash-Label': `dlqc-${tag}` }, body: '3' });
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/fail500?dlqd=${tag}`, { headers: { 'Upstash-Retries': '0', 'Upstash-Label': `dlqd-${tag}` }, body: '4' });
        await sleep(1000);
        const byLbl = await req(t, 'GET', `/v2/dlq?label=dlqa-${tag}`);
        const byMid = await req(t, 'GET', `/v2/dlq?messageId=${p1.json.messageId}`);
        const dlqId = byLbl.json?.messages?.[0]?.dlqId;
        const g1 = await req(t, 'GET', `/v2/dlq/${dlqId}`);
        const r1 = await req(t, 'POST', `/v2/dlq/retry/${dlqId}`);
        const rb = await req(t, 'POST', `/v2/dlq/retry?label=dlqb-${tag}`);
        const left = await req(t, 'GET', `/v2/dlq?label=dlqb-${tag}`);
        const dcId = (await req(t, 'GET', `/v2/dlq?label=dlqc-${tag}`)).json?.messages?.[0]?.dlqId;
        const ddId = (await req(t, 'GET', `/v2/dlq?label=dlqd-${tag}`)).json?.messages?.[0]?.dlqId;
        const delOne = await req(t, 'DELETE', `/v2/dlq/${dcId}`);
        const delBulk = await req(t, 'DELETE', '/v2/dlq', {
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ dlqIds: [ddId] }),
        });
        return {
          byLblLen: byLbl.json?.messages?.length,
          byMidLen: byMid.json?.messages?.length,
          g1: g1.status,
          r1: r1.status,
          rbStatus: rb.status,
          hasCursorAndResponses: typeof rb.json?.cursor === 'string' && Array.isArray(rb.json?.responses) && rb.json.responses.length === 1,
          leftLen: left.json?.messages?.length,
          delOne: delOne.status,
          delBulkStatus: delBulk.status,
          delBulkDeleted: delBulk.json?.deleted,
        };
      });
      assert(JSON.stringify(q) === JSON.stringify(r), `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    // 17. Events & Logs
    await check('17. Events & Logs (`events` key, CREATED->ACTIVE->DELIVERED, label & url filters)', async () => {
      const { q, r } = await both(async (t, tag) => {
        const dest = `${sink.baseUrl}/ev/${tag}`;
        const p = await req(t, 'POST', `/v2/publish/${dest}`, { headers: { 'Upstash-Label': `evl-${tag}`, 'Upstash-Retries': '0' }, body: 'eb' });
        await waitForSink((s) => s.url === `/ev/${tag}`);
        let ev;
        const deadline = Date.now() + 4000;
        do {
          ev = await req(t, 'GET', `/v2/events?messageId=${p.json.messageId}`);
          if ((ev.json?.events?.length || 0) >= 3) break;
          await sleep(100);
        } while (Date.now() < deadline);
        const lg = await req(t, 'GET', `/v2/logs?messageId=${p.json.messageId}`);
        const miss = await req(t, 'GET', '/v2/events?label=does-not-exist-xyz');
        const byUrl = await req(t, 'GET', `/v2/events?url=${encodeURIComponent(dest)}`);
        return {
          evKeys: sortedKeys(ev.json),
          lgKeys: sortedKeys(lg.json),
          states: ev.json?.events?.map((e) => e.state),
          hasHostPath: Boolean(ev.json?.events?.[0]?.host && ev.json?.events?.[0]?.path),
          missLen: miss.json?.events?.length,
          byUrlHit: (byUrl.json?.events?.length || 0) >= 1,
        };
      });
      assert(JSON.stringify(q) === JSON.stringify(r), `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    // 18. Keys
    await check('18. Signing Keys (`GET /v2/keys` & `POST /v2/keys/rotate`)', async () => {
      const { q, r } = await both(async (t) => ({
        g: await req(t, 'GET', '/v2/keys'),
        rot: await req(t, 'POST', '/v2/keys/rotate'),
      }));
      assert(q.g.status === 200 && r.g.status === 200 && JSON.stringify(sortedKeys(q.g.json)) === JSON.stringify(sortedKeys(r.g.json)), 'GET /keys mismatch');
      assert(q.rot.status === 200 && r.rot.status === 200 && JSON.stringify(sortedKeys(q.rot.json)) === JSON.stringify(sortedKeys(r.rot.json)), 'POST /keys/rotate mismatch');
    });

    // 19. Flow Control
    await check('19. Flow Control (list, unknown key 200 zeroed, pin 400 without params, controls)', async () => {
      const { q, r } = await both(async (t, tag) => {
        const key = `fc-${tag}`;
        const list = await req(t, 'GET', '/v2/flowControl');
        const unk = await req(t, 'GET', '/v2/flowControl/never-seen');
        const badPin = await req(t, 'POST', `/v2/flowControl/${key}/pin`);
        const pin = await req(t, 'POST', `/v2/flowControl/${key}/pin?parallelism=2&rate=5&period=10`);
        const get = await req(t, 'GET', `/v2/flowControl/${key}`);
        const pause = await req(t, 'POST', `/v2/flowControl/${key}/pause`);
        const resume = await req(t, 'POST', `/v2/flowControl/${key}/resume`);
        const unpin = await req(t, 'POST', `/v2/flowControl/${key}/unpin?parallelism=true&rate=true`);
        const resetRate = await req(t, 'POST', `/v2/flowControl/${key}/resetRate`);
        const gp = await req(t, 'GET', '/v2/globalParallelism');
        return {
          list: list.status,
          unkStatus: unk.status,
          unkKeys: sortedKeys(unk.json),
          badPin: badPin.status,
          pin: pin.status,
          getStatus: get.status,
          pause: pause.status,
          resume: resume.status,
          unpin: unpin.status,
          resetRate: resetRate.status,
          gp: gp.status,
        };
      });
      assert(JSON.stringify(q) === JSON.stringify(r), `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    // 20. Workflow
    await check('20. Workflow wait / missing-url 400 / waiters / notify (event & run-scoped) / runs / logs / cancel & bulk cancel', async () => {
      const { q, r } = await both(async (t, tag) => {
        const runId = `wfr_${tag}`;
        const evtId = `evt_${tag}`;
        const runId2 = `wfr2_${tag}`;
        const evtId2 = `evt2_${tag}`;
        const badWait = await req(t, 'POST', `/v2/wait/bad_${tag}`, {
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ timeout: '1h' }),
        });
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/wf/${tag}`, {
          headers: {
            'Upstash-Workflow-RunId': runId,
            'Upstash-Workflow-Init': 'true',
            'Upstash-Workflow-Url': `${sink.baseUrl}/wf/${tag}`,
            'Upstash-Delay': '60s',
          },
          body: '{"in":1}',
        });
        const w = await req(t, 'POST', `/v2/wait/${evtId}`, {
          headers: { 'Content-Type': 'application/json', 'Upstash-Workflow-RunId': runId, 'Upstash-Workflow-Url': `${sink.baseUrl}/wf/${tag}` },
          body: JSON.stringify({ url: `${sink.baseUrl}/wf/${tag}`, timeout: '60s', timeoutUrl: `${sink.baseUrl}/wf/${tag}`, step: { stepId: 1, stepName: 'w', stepType: 'Wait', concurrent: 1 } }),
        });
        const waiters = await req(t, 'GET', `/v2/waiters/${evtId}`);
        const notify = await req(t, 'POST', `/v2/notify/${evtId}`, { headers: { 'Content-Type': 'application/json' }, body: '{"ok":true}' });
        const run = await req(t, 'GET', `/v2/workflows/runs/${runId}`);
        const logs = await req(t, 'GET', `/v2/workflows/logs?workflowRunId=${runId}`);
        const cancel = await req(t, 'DELETE', `/v2/workflows/runs/${runId}`);

        // Run-scoped notify + missing run-scoped notify + bulk cancel
        await req(t, 'POST', `/v2/publish/${sink.baseUrl}/wf2/${tag}`, {
          headers: {
            'Upstash-Workflow-RunId': runId2,
            'Upstash-Workflow-Init': 'true',
            'Upstash-Workflow-Url': `${sink.baseUrl}/wf2/${tag}`,
            'Upstash-Delay': '60s',
          },
          body: '{"in":2}',
        });
        await req(t, 'POST', `/v2/wait/${evtId2}`, {
          headers: { 'Content-Type': 'application/json', 'Upstash-Workflow-RunId': runId2, 'Upstash-Workflow-Url': `${sink.baseUrl}/wf2/${tag}` },
          body: JSON.stringify({ url: `${sink.baseUrl}/wf2/${tag}`, timeout: '60s', timeoutUrl: `${sink.baseUrl}/wf2/${tag}`, step: { stepId: 1, stepName: 'w2', stepType: 'Wait', concurrent: 1 } }),
        });
        const notifyRun = await req(t, 'POST', `/v2/notify/${runId2}/${evtId2}`, { headers: { 'Content-Type': 'application/json' }, body: '{"ok":true}' });
        const notifyRunMissing = await req(t, 'POST', `/v2/notify/wfr_missing_${tag}/ev_missing`, { headers: { 'Content-Type': 'application/json' }, body: '{}' });
        const bulkCancel = await req(t, 'DELETE', '/v2/workflows/runs', {
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ workflowRunIds: [runId2] }),
        });
        return {
          badWait: badWait.status,
          wait: w.status,
          waiters: waiters.status,
          notify: notify.status,
          notifyRunStatus: notifyRun.status,
          notifyRunIsObject: notifyRun.json && !Array.isArray(notifyRun.json) && typeof notifyRun.json.messageId === 'string',
          notifyRunMissing: notifyRunMissing.status,
          run: run.status,
          runLen: run.json?.length,
          logs: logs.status,
          cancel: cancel.status,
          bulkCancelStatus: bulkCancel.status,
          bulkCancelCount: bulkCancel.json?.cancelled,
        };
      });
      assert(JSON.stringify(q) === JSON.stringify(r), `Q=${JSON.stringify(q)} R=${JSON.stringify(r)}`);
    });

    console.log('\n--- Intentional supersets / known Oracle dev quirks ---');
    for (const note of INTENTIONAL_NOTES) console.log(`  * ${note}`);
    console.log(`\nSummary: ${passed} passed, ${failed} failed.`);
    process.exitCode = failed > 0 ? 1 : 0;
  } finally {
    if (qstash) qstash.proc.kill('SIGKILL');
    if (rustash) rustash.proc.kill('SIGKILL');
    sink.server.closeAllConnections();
    sink.server.close();
  }
}

main().catch((e) => {
  console.error(e);
  process.exit(2);
});
