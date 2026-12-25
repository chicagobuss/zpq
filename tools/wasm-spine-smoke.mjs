// Usage:
//   node tools/wasm-spine-smoke.mjs --native zig-out/bin/zpq --serial /path/to/serial.wasm [--threaded /path/to/threaded.wasm] [--fixtures ci/fixtures/parquet]
//
// Runs filter, GROUP BY by text, JOIN, top-10, DECIMAL sum, and memory-limit refusal queries through the new spine
// engine under 32-bit wasm32-wasi (serial and shared-memory threaded) and verifies every answer byte-for-byte
// against the native `zpq query --spine` binary. Then the same for `zpq_run`, the call that pages make.
//
// A reactor of `zig build zpq-wasm` has only that call, so only the second part runs. With today's engine in it, it
// answers aggregates and refuses the rest.
import { readFile } from 'node:fs/promises';
import { writeSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { join } from 'node:path';
import { WASI } from 'node:wasi';
import { Worker, isMainThread, workerData } from 'node:worker_threads';
import assert from 'node:assert/strict';

const CTRL_STRIDE = 4; // [state, tid, arg, done] per pre-spawned worker slot
const POOL_SIZE = 16;

if (!isMainThread) {
  const { module, memory, ctrlSab, slot } = workerData;
  const ctrl = new Int32Array(ctrlSab);
  const wasi = new WASI({ version: 'preview1', args: [], env: {}, preopens: {} });
  const base = slot * CTRL_STRIDE;

  const spawn = (arg) => dispatchThread(ctrl, arg);
  const imports = {
    ...wasi.getImportObject(),
    env: { memory },
    wasi: { 'thread-spawn': spawn },
  };
  const instance = new WebAssembly.Instance(module, imports);
  // Bind WASI memory & mark started without re-running reactor `_initialize` on worker threads.
  wasi.initialize({ exports: { memory } });
  // Signal worker is instantiated and ready to receive thread-spawn jobs.
  Atomics.store(ctrl, base, 1);
  Atomics.notify(ctrl, base, 1);

  while (true) {
    const state = Atomics.load(ctrl, base);
    if (state === 1 || state === 4) {
      Atomics.wait(ctrl, base, state);
      continue;
    }
    if (state === 3) break; // shutdown
    if (state === 2) {
      const tid = Atomics.load(ctrl, base + 1);
      const arg = Atomics.load(ctrl, base + 2);
      try {
        instance.exports.wasi_thread_start(tid, arg);
      } catch (err) {
        writeSync(2, `worker[${slot}] tid=${tid} trapped: ${err?.stack || err}\n`);
        process.exit(1);
      }
      // Mark slot done and return to idle (state 1).
      Atomics.store(ctrl, base, 1);
      Atomics.notify(ctrl, base, 1);
    }
  }
  process.exit(0);
}

function dispatchThread(ctrl, arg) {
  // Header word at POOL_SIZE * CTRL_STRIDE holds monotonic tid counter.
  const tidSlot = POOL_SIZE * CTRL_STRIDE;
  const tid = Atomics.add(ctrl, tidSlot, 1) + 1;
  for (let i = 0; i < POOL_SIZE; i++) {
    const base = i * CTRL_STRIDE;
    if (Atomics.compareExchange(ctrl, base, 1, 4) === 1) {
      Atomics.store(ctrl, base + 1, tid);
      Atomics.store(ctrl, base + 2, arg);
      Atomics.store(ctrl, base, 2);
      Atomics.notify(ctrl, base, 1);
      return tid;
    }
  }
  return -1;
}

function parseArgs(argv) {
  const out = { fixtures: 'ci/fixtures/parquet' };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--native') out.native = argv[++i];
    else if (argv[i] === '--serial') out.serial = argv[++i];
    else if (argv[i] === '--threaded') out.threaded = argv[++i];
    else if (argv[i] === '--fixtures') out.fixtures = argv[++i];
    else throw new Error(`Unknown argument: ${argv[i]}`);
  }
  if (!out.native || !out.serial) {
    throw new Error('Usage: --native ZPQ_BIN --serial SERIAL.wasm [--threaded THREADED.wasm] [--fixtures DIR]');
  }
  return out;
}

async function createRuntime(wasmPath, threaded) {
  const bytes = await readFile(wasmPath);
  const module = await WebAssembly.compile(bytes);
  const wasi = new WASI({ version: 'preview1', args: [], env: {}, preopens: {} });

  if (!threaded) {
    const instance = await WebAssembly.instantiate(module, wasi.getImportObject());
    wasi.initialize(instance);
    return {
      api: instance.exports,
      memory: instance.exports.memory,
      async shutdown() {},
    };
  }

  const memory = new WebAssembly.Memory({ initial: 512, maximum: 16384, shared: true });
  const ctrlSab = new SharedArrayBuffer((POOL_SIZE * CTRL_STRIDE + 1) * 4);
  const ctrl = new Int32Array(ctrlSab);
  const workers = [];
  let shuttingDown = false;
  for (let slot = 0; slot < POOL_SIZE; slot++) {
    const w = new Worker(new URL(import.meta.url), {
      workerData: { module, memory, ctrlSab, slot },
    });
    w.on('error', (err) => {
      writeSync(2, `worker[${slot}] error: ${err?.stack || err}\n`);
      process.exit(1);
    });
    w.on('exit', (code) => {
      if (!shuttingDown && code !== 0) {
        writeSync(2, `worker[${slot}] exited unexpectedly with code ${code}\n`);
        process.exit(code || 1);
      }
    });
    w.unref();
    workers.push(w);
  }
  // Wait for every worker to instantiate the module before running queries.
  for (let slot = 0; slot < POOL_SIZE; slot++) {
    const base = slot * CTRL_STRIDE;
    while (Atomics.load(ctrl, base) === 0) {
      if (Atomics.wait(ctrl, base, 0, 30_000) === 'timed-out') {
        throw new Error(`Timed out waiting for WASI worker slot ${slot} to initialize`);
      }
    }
  }

  const imports = {
    ...wasi.getImportObject(),
    env: { memory },
    wasi: { 'thread-spawn': (arg) => dispatchThread(ctrl, arg) },
  };
  const instance = await WebAssembly.instantiate(module, imports);
  wasi.initialize(instance);
  return {
    api: instance.exports,
    memory,
    async shutdown() {
      shuttingDown = true;
      for (let slot = 0; slot < POOL_SIZE; slot++) {
        const base = slot * CTRL_STRIDE;
        Atomics.store(ctrl, base, 3);
        Atomics.notify(ctrl, base, 1);
      }
      await Promise.all(workers.map((w) => w.terminate()));
    },
  };
}

function runWasmQuery(rt, { sql, files, workers = 1, max_memory = 64 << 20, format = 'jsonl' }) {
  const { api, memory } = rt;
  const allocs = [];
  try {
    const fileSpecs = files.map(({ name, bytes }) => {
      const ptr = api.zpq_alloc(bytes.length);
      assert.notEqual(ptr, 0, `zpq_alloc failed for ${name}`);
      allocs.push([ptr, bytes.length]);
      new Uint8Array(memory.buffer, ptr, bytes.length).set(bytes);
      return { name, ptr, len: bytes.length };
    });
    const reqBuf = Buffer.from(JSON.stringify({ sql, files: fileSpecs, workers, max_memory, format }));
    const reqPtr = api.zpq_alloc(reqBuf.length);
    assert.notEqual(reqPtr, 0, 'zpq_alloc failed for request');
    allocs.push([reqPtr, reqBuf.length]);
    new Uint8Array(memory.buffer, reqPtr, reqBuf.length).set(reqBuf);

    const rc = api.zpq_spine_run(reqPtr, reqBuf.length);
    const respPtr = api.zpq_response_ptr();
    const respLen = api.zpq_response_len();
    const copy = Buffer.from(new Uint8Array(memory.buffer, respPtr, respLen));
    return { rc, body: JSON.parse(copy.toString('utf8')) };
  } finally {
    for (const [ptr, len] of allocs) api.zpq_free(ptr, len);
  }
}

/// What a page does: the file, and a request with the query over `input`.
function runPage(rt, bytes, request) {
  const { api, memory } = rt;
  const put = (data) => {
    const ptr = api.zpq_alloc(data.length);
    assert.notEqual(ptr, 0, 'zpq_alloc failed');
    new Uint8Array(memory.buffer, ptr, data.length).set(data);
    return ptr;
  };
  const asked = Buffer.from(JSON.stringify(request));
  const file = put(bytes);
  const ptr = put(asked);
  try {
    const rc = api.zpq_run(file, bytes.length, ptr, asked.length);
    const copy = Buffer.from(new Uint8Array(memory.buffer, api.zpq_response_ptr(), api.zpq_response_len()));
    return { rc, body: JSON.parse(copy.toString('utf8')) };
  } finally {
    api.zpq_free(ptr, asked.length);
    api.zpq_free(file, bytes.length);
  }
}

function runNative(zpqBin, sql) {
  return execFileSync(zpqBin, ['query', '--spine', '-q', sql, '--format', 'jsonl'], {
    encoding: 'utf8',
    maxBuffer: 16 << 20,
  });
}

const opts = parseArgs(process.argv.slice(2));
const fixtureNames = [
  'bloom_keys',
  'census_topk',
  'census_widefilter',
  'decimal_exact',
  'count_certificate_dict',
  'count_certificate_plain',
  'format_repeated',
  'float16_rows',
];
const fixtures = {};
for (const name of fixtureNames) {
  const path = join(opts.fixtures, `${name}.parquet`);
  fixtures[name] = { path, bytes: await readFile(path) };
}

const queries = [
  {
    label: 'filter',
    files: [{ name: 'bloom_keys', bytes: fixtures.bloom_keys.bytes }],
    wasmSql: "SELECT id, s, cat FROM 'bloom_keys' WHERE id >= 100 AND id < 200 ORDER BY id",
    nativeSql: `SELECT id, s, cat FROM '${fixtures.bloom_keys.path}' WHERE id >= 100 AND id < 200 ORDER BY id`,
  },
  {
    label: 'group-by-text',
    files: [{ name: 'bloom_keys', bytes: fixtures.bloom_keys.bytes }],
    wasmSql: "SELECT cat, count(*) AS n, sum(id) AS total FROM 'bloom_keys' GROUP BY cat ORDER BY cat",
    nativeSql: `SELECT cat, count(*) AS n, sum(id) AS total FROM '${fixtures.bloom_keys.path}' GROUP BY cat ORDER BY cat`,
  },
  {
    label: 'join',
    files: [
      { name: 'a', bytes: fixtures.bloom_keys.bytes },
      { name: 'b', bytes: fixtures.census_topk.bytes },
    ],
    wasmSql: "SELECT a.id, a.cat, b.u FROM 'a' a JOIN 'b' b ON a.id = b.u WHERE a.id < 50 ORDER BY a.id, b.u LIMIT 20",
    nativeSql: `SELECT a.id, a.cat, b.u FROM '${fixtures.bloom_keys.path}' a JOIN '${fixtures.census_topk.path}' b ON a.id = b.u WHERE a.id < 50 ORDER BY a.id, b.u LIMIT 20`,
  },
  {
    label: 'top-10',
    files: [{ name: 'census_topk', bytes: fixtures.census_topk.bytes }],
    wasmSql: "SELECT u, t, s, n FROM 'census_topk' ORDER BY n DESC, u ASC LIMIT 10",
    nativeSql: `SELECT u, t, s, n FROM '${fixtures.census_topk.path}' ORDER BY n DESC, u ASC LIMIT 10`,
  },
  {
    label: 'decimal-sum',
    files: [{ name: 'decimal_exact', bytes: fixtures.decimal_exact.bytes }],
    wasmSql: "SELECT sum(d9) AS s9, sum(d18) AS s18, sum(d38) AS s38, sum(dn) AS sdn FROM 'decimal_exact'",
    nativeSql: `SELECT sum(d9) AS s9, sum(d18) AS s18, sum(d38) AS s38, sum(dn) AS sdn FROM '${fixtures.decimal_exact.path}'`,
  },
  {
    // Both sides have 32,768 rows (> 16,384 threshold) across 16 row groups to exercise 8-worker join probing and
    // wasm32 32-bit half-word atomics in work/keys.zig and work/key_table.zig.
    label: 'join-large-int-8w',
    threadedWorkers: 8,
    files: [
      { name: 'a', bytes: fixtures.count_certificate_dict.bytes },
      { name: 'b', bytes: fixtures.count_certificate_plain.bytes },
    ],
    wasmSql: "SELECT count(*) AS n, sum(a.v + b.v) AS total FROM 'a' a JOIN 'b' b ON a.k = b.k",
    nativeSql: `SELECT count(*) AS n, sum(a.v + b.v) AS total FROM '${fixtures.count_certificate_dict.path}' a JOIN '${fixtures.count_certificate_plain.path}' b ON a.k = b.k`,
  },
  {
    label: 'join-large-text-8w',
    threadedWorkers: 8,
    files: [
      { name: 'a', bytes: fixtures.count_certificate_dict.bytes },
      { name: 'b', bytes: fixtures.count_certificate_plain.bytes },
    ],
    wasmSql: "SELECT count(*) AS n, sum(a.v + b.v) AS total FROM 'a' a JOIN 'b' b ON a.s = b.s",
    nativeSql: `SELECT count(*) AS n, sum(a.v + b.v) AS total FROM '${fixtures.count_certificate_dict.path}' a JOIN '${fixtures.count_certificate_plain.path}' b ON a.s = b.s`,
  },
];

// The presets of the Playground, and what else its visitors may type.
const pageQueries = [
  'SELECT count(*) AS n FROM input',
  'SELECT count(cat) AS present, count(*) AS all_rows FROM input',
  'SELECT sum(id) AS total FROM input',
  'SELECT min(id) AS lo, max(id) AS hi FROM input',
  'SELECT avg(id) AS mean FROM input',
  'SELECT count(*) AS n, sum(id) AS total FROM input WHERE id > 100',
  "SELECT count(*) AS n, sum(id) AS total FROM input WHERE cat = 'a-0'",
  'SELECT cat, count(*) AS n, sum(id) AS total FROM input GROUP BY cat ORDER BY cat NULLS LAST',
  'SELECT count(DISTINCT id) AS distinct_values FROM input',
  'SELECT cat, count(*) AS n FROM input WHERE cat IS NOT NULL GROUP BY cat ORDER BY n DESC, cat LIMIT 5',
];
const pageRows = [
  'SELECT * FROM input LIMIT 7',
  'SELECT id, s FROM input ORDER BY id DESC LIMIT 5',
  'SELECT a.id, b.cat FROM input a JOIN input b ON a.id = b.id WHERE a.id < 9 ORDER BY a.id',
  'SELECT id, rank() OVER (PARTITION BY cat ORDER BY id) AS r FROM input WHERE id < 50 ORDER BY id',
  "WITH w AS (SELECT cat, s || '\"\\é' AS t FROM input WHERE id < 5) SELECT * FROM w ORDER BY t",
];

const expected = new Map();
for (const sql of [...pageQueries, ...pageRows]) {
  expected.set(sql, runNative(opts.native, sql.replaceAll('FROM input', `FROM '${fixtures.bloom_keys.path}'`)
    .replaceAll('JOIN input', `JOIN '${fixtures.bloom_keys.path}'`)));
}
for (const q of queries) {
  expected.set(q.label, runNative(opts.native, q.nativeSql));
}

function checkPage(modeName, rt, threads) {
  const bytes = fixtures.bloom_keys.bytes;
  const today = runPage(rt, bytes, { sql: pageRows[0], threads }).body.error === 'AggregateSqlOnly';
  for (const sql of today ? pageQueries : [...pageQueries, ...pageRows]) {
    for (const max_memory of [undefined, 32 << 20]) {
      const { rc, body } = runPage(rt, bytes, { sql, threads, max_memory });
      assert.equal(rc, 0, `${modeName}/zpq_run failed: ${sql}: ${JSON.stringify(body)}`);
      assert.deepEqual(body, { ok: true, ndjson: expected.get(sql) }, `${modeName}/zpq_run: ${sql}`);
    }
  }
  const refused = [
    [bytes, { sql: 'SELECT count(*) AS n FROM other' }, 'ExpectedInputTable'],
    [Buffer.from('id\n1\n2\n3\n4\n5\n6\n'), { sql: 'SELECT count(*) AS n FROM input' }, 'NotParquet'],
    [Buffer.from('PAR1'), { sql: 'SELECT count(*) AS n FROM input' }, 'NotParquet'],
    [bytes, { sql: 'SELECT count(*) AS n FROM input', threads: 9 }, 'BadThreadCount'],
    [bytes, { sql: 'SELECT count(*) AS n FROM input', max_memory: 0 }, 'BadMaxMemory'],
    [bytes, { sql: 'SELECT count(DISTINCT s) AS n FROM input', max_memory: 100_000 }, 'ExceededMemoryBudget'],
  ];
  // Rows are read piece by piece, but a page gets them all at once.
  const pairs = 'SELECT a.s FROM input a CROSS JOIN input b';
  if (!today) refused.push([bytes, { sql: pairs, max_memory: 8 << 20 }, 'ResultTooLarge']);
  for (const [file, request, error] of refused) {
    const got = runPage(rt, file, { threads, ...request });
    assert.deepEqual(got, { rc: 1, body: { error } }, `${modeName}/zpq_run: ${JSON.stringify(request)}`);
    // Nothing of it is left.
    assert.equal(runPage(rt, bytes, { sql: pageQueries[0], threads }).body.ndjson, expected.get(pageQueries[0]));
  }
  const engine = today ? "today's engine, aggregates only" : 'the new engine';
  console.log(`PASS [${modeName}, threads=${threads}]: zpq_run, ${engine}`);
}

async function runMode(modeName, wasmPath, threaded, workerCount) {
  const rt = await createRuntime(wasmPath, threaded);
  try {
    for (const threads of threaded ? [1, 2, 4, 8] : [1]) checkPage(modeName, rt, threads);
    if (!rt.api.zpq_spine_run) return;
    for (const q of queries) {
      const w = threaded ? (q.threadedWorkers ?? workerCount) : 1;
      const res = runWasmQuery(rt, { sql: q.wasmSql, files: q.files, workers: w });
      assert.equal(res.rc, 0, `${modeName}/${q.label} failed: ${JSON.stringify(res.body)}`);
      assert.equal(res.body.ok, true);
      assert.equal(res.body.text, expected.get(q.label), `${modeName}/${q.label} mismatch vs native`);
      console.log(`PASS [${modeName}, workers=${w}]: ${q.label} (${res.body.text.trim().split('\n').length} rows)`);
    }

    // Types that only a copied chunk can keep: a repeated column that is no LIST, and FLOAT16.
    for (const name of ['format_repeated', 'float16_rows']) {
      const copy = runWasmQuery(rt, { sql: `SELECT * FROM '${name}'`, files: [{ name, bytes: fixtures[name].bytes }], format: 'parquet' });
      assert.equal(copy.rc, 0, `${modeName}/copy ${name} failed: ${JSON.stringify(copy.body)}`);
      assert.ok(copy.body.bytes > 0);
      console.log(`PASS [${modeName}]: copy ${name} (${copy.body.bytes} bytes)`);
    }

    // Memory limit refusal: tight budget over 2.5 MiB wide-filter sort must refuse cleanly.
    const oom = runWasmQuery(rt, {
      sql: "SELECT k, p FROM 'wide' ORDER BY p",
      files: [{ name: 'wide', bytes: fixtures.census_widefilter.bytes }],
      workers: workerCount,
      max_memory: 256 * 1024,
    });
    assert.equal(oom.rc, 1, `${modeName}/memory-limit unexpectedly succeeded`);
    assert.equal(oom.body.error, 'ExceededMemoryBudget', `${modeName}/memory-limit unexpected error: ${JSON.stringify(oom.body)}`);
    console.log(`PASS [${modeName}, workers=${workerCount}]: memory-limit refused with ${oom.body.error}`);

    if (threaded) {
      const poolThreads = rt.api.zpq_pool_threads();
      assert.ok(poolThreads >= 7, `Expected threaded pool to spawn workers for 8-worker join, got ${poolThreads}`);
      console.log(`PASS [${modeName}]: zpq_pool_threads=${poolThreads}`);
    }
  } finally {
    await rt.shutdown();
  }
}

await runMode('serial', opts.serial, false, 1);
if (opts.threaded) {
  await runMode('threaded', opts.threaded, true, 4);
}
console.log('ALL WASM SPINE CHECKS PASSED');
