#!/usr/bin/env node
// export-static.mjs -- Build a 100% self-contained static bundle deployable to
// Netlify, Cloudflare Pages (every file < 25 MiB), and GitHub Pages (with automatic
// COOP/COEP service worker fallback).
//
// Usage:
//   node testing/trino-embedded/web/export-static.mjs \
//     --runtime /path/to/openjdk-wasm \
//     --jar testing/trino-embedded/target/trino-embedded-boot.jar \
//     --out testing/trino-embedded/target/static-site

import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const require = createRequire(import.meta.url);

let runtimeDir = process.env.OPENJDK_WASM_DIR || '';
let wasmDir = '';
let jdkDir = '';
let bootJarPath = path.resolve(__dirname, '../target/trino-embedded-boot.jar');
let outDir = path.resolve(__dirname, '../target/static-site');
let jarParts = 4;

const argv = process.argv.slice(2);
for (let i = 0; i < argv.length; i++) {
  if (argv[i] === '--runtime') runtimeDir = path.resolve(argv[++i]);
  else if (argv[i] === '--wasm-dir') wasmDir = path.resolve(argv[++i]);
  else if (argv[i] === '--jdk-dir') jdkDir = path.resolve(argv[++i]);
  else if (argv[i] === '--jar') bootJarPath = path.resolve(argv[++i]);
  else if (argv[i] === '--out') outDir = path.resolve(argv[++i]);
  else if (argv[i] === '--jar-parts') jarParts = Math.max(1, Number(argv[++i]));
}

const resolvedWasmDir = wasmDir || path.join(runtimeDir, 'dist');
const resolvedJdkDir = jdkDir || path.join(runtimeDir, 'dist', 'jdk');

if (!runtimeDir || !fs.existsSync(path.join(resolvedWasmDir, 'openjdk25.wasm'))) {
  console.error('Error: pass --runtime /path/to/openjdk-wasm (containing dist/openjdk25.wasm)');
  process.exit(1);
}
if (!fs.existsSync(bootJarPath)) {
  console.error(`Error: boot jar not found at ${bootJarPath}`);
  process.exit(1);
}

const { buildManifest } = require(path.join(runtimeDir, 'runtime', 'http-range-vfs.js'));

function zstdCompressFile(srcPath, dstPath) {
  execFileSync('zstd', ['-19', '-f', '-q', srcPath, '-o', dstPath], { stdio: 'inherit' });
}

function copyRecursive(src, dst) {
  const stat = fs.statSync(src);
  if (stat.isDirectory()) {
    fs.mkdirSync(dst, { recursive: true });
    for (const entry of fs.readdirSync(src)) {
      copyRecursive(path.join(src, entry), path.join(dst, entry));
    }
  } else {
    fs.mkdirSync(path.dirname(dst), { recursive: true });
    fs.copyFileSync(src, dst);
  }
}

console.log(`Exporting static bundle to ${outDir} ...`);
// Preserve .git directory inside outDir if present (e.g. GitHub Pages repo checkout)
const gitBackup = fs.existsSync(path.join(outDir, '.git'))
  ? path.join(path.dirname(outDir), `.git-backup-${Date.now()}`)
  : null;
if (gitBackup) {
  fs.renameSync(path.join(outDir, '.git'), gitBackup);
}
fs.rmSync(outDir, { recursive: true, force: true });
fs.mkdirSync(outDir, { recursive: true });
if (gitBackup) {
  fs.renameSync(gitBackup, path.join(outDir, '.git'));
}

// 1. Copy frontend UI + worker + zstd decoder + GitHub Pages COOP/COEP service worker
for (const file of ['index.html', 'playground.css', 'playground.js', 'trino-worker.js', 'zstd-dec.js', 'coi-serviceworker.js']) {
  fs.copyFileSync(path.join(__dirname, file), path.join(outDir, file));
}

// 2. Copy OpenJDK 25 Wasm runtime (zstd-compressed .wasm + JS glue + JDK)
fs.mkdirSync(path.join(outDir, 'dist'), { recursive: true });
const rawWasmPath = path.join(resolvedWasmDir, 'openjdk25.wasm');
const zstWasmPath = path.join(outDir, 'dist', 'openjdk25.wasm.zst');
zstdCompressFile(rawWasmPath, zstWasmPath);
fs.copyFileSync(path.join(resolvedWasmDir, 'openjdk25.js'), path.join(outDir, 'dist', 'openjdk25.js'));
fs.mkdirSync(path.join(outDir, 'runtime'), { recursive: true });
fs.copyFileSync(
  path.join(runtimeDir, 'runtime', 'http-range-vfs.js'),
  path.join(outDir, 'runtime', 'http-range-vfs.js'),
);
copyRecursive(resolvedJdkDir, path.join(outDir, 'jdk'));

// Compress jdk/lib/modules with zstd -19 (cuts zip-0 46.7 MiB -> 9.34 MiB wire transfer!)
const jdkModulesRaw = path.join(outDir, 'jdk', 'lib', 'modules');
const jdkModulesSize = fs.statSync(jdkModulesRaw).size;
const jdkModulesZst = path.join(outDir, 'jdk', 'lib', 'modules.zst');
zstdCompressFile(jdkModulesRaw, jdkModulesZst);
fs.unlinkSync(jdkModulesRaw);

// 3. Split trino-embedded-boot.jar sorted by filename into ZIP_STORED parts and
//    compress each part with zstd -19 (cuts wire transfer from ~49 MiB -> ~23 MiB,
//    keeps every file < 10 MiB for parallel HTTP/2 + Cloudflare Pages, and eliminates
//    per-class zlib inflate overhead inside HotSpot Zero Wasm).
const appDir = path.join(outDir, 'app');
fs.mkdirSync(appDir, { recursive: true });

const splitScript = `
import json, os, subprocess, sys, zipfile
src, dst_dir, nparts = sys.argv[1], sys.argv[2], int(sys.argv[3])
with zipfile.ZipFile(src, 'r') as zin:
    entries = []
    seen = set()
    for item in zin.infolist():
        if item.is_dir() or item.filename in seen:
            continue
        seen.add(item.filename)
        entries.append((item.filename, item.date_time, zin.read(item.filename)))

entries.sort(key=lambda x: x[0])
total_raw = sum(len(d) for _, _, d in entries)
target = (total_raw + nparts - 1) // nparts

meta = {}
idx = 0
for p in range(1, nparts + 1):
    jar_name = f'trino-part-{p}.jar'
    raw_path = os.path.join(dst_dir, jar_name)
    zst_path = raw_path + '.zst'
    acc = 0
    with zipfile.ZipFile(raw_path, 'w', compression=zipfile.ZIP_STORED) as zout:
        while idx < len(entries) and (p == nparts or acc < target):
            name, dt, data = entries[idx]
            zi = zipfile.ZipInfo(name, dt)
            zi.compress_type = zipfile.ZIP_STORED
            zout.writestr(zi, data)
            acc += len(data)
            idx += 1
    raw_size = os.path.getsize(raw_path)
    subprocess.check_call(['zstd', '-19', '-f', '-q', raw_path, '-o', zst_path])
    wire_size = os.path.getsize(zst_path)
    mtime = int(os.path.getmtime(zst_path) * 1000)
    os.unlink(raw_path)
    meta[jar_name] = {
        'url': f'app/{jar_name}.zst',
        'encoding': 'zstd',
        'size': raw_size,
        'wireSize': wire_size,
        'mtime': mtime,
    }
print(json.dumps(meta))
`;

const appFilesMeta = JSON.parse(
  execFileSync('python3', ['-c', splitScript, bootJarPath, appDir, String(jarParts)], {
    encoding: 'utf8',
  }),
);

// 4. Write relative-URL static manifests with content-based version hash & wire sizes
const versionHash = crypto.createHash('sha256');
for (const rel of ['dist/openjdk25.wasm.zst', 'dist/openjdk25.js', 'jdk/lib/modules.zst', 'zstd-dec.js']) {
  versionHash.update(fs.readFileSync(path.join(outDir, rel)));
}
for (const jar of fs.readdirSync(appDir).sort()) {
  versionHash.update(fs.readFileSync(path.join(appDir, jar)));
}
const version = versionHash.digest('hex').slice(0, 12);

const manifestDir = path.join(outDir, 'manifest');
fs.mkdirSync(manifestDir, { recursive: true });

// Build jdk manifest (re-mapping lib/modules.zst -> virtual dest lib/modules with encoding: 'zstd')
const rawJdkManifest = buildManifest(path.join(outDir, 'jdk'), 'jdk');
const jdkFiles = {};
let jdkTotalRaw = 0;
let jdkTotalWire = 0;
for (const [rel, info] of Object.entries(rawJdkManifest.files)) {
  if (rel === 'lib/modules.zst') {
    jdkFiles['lib/modules'] = {
      url: 'jdk/lib/modules.zst',
      encoding: 'zstd',
      size: jdkModulesSize,
      wireSize: info.size,
      mtime: info.mtime,
    };
    jdkTotalRaw += jdkModulesSize;
    jdkTotalWire += info.size;
  } else {
    jdkFiles[rel] = { ...info, wireSize: info.size };
    jdkTotalRaw += info.size;
    jdkTotalWire += info.size;
  }
}
const jdkManifest = {
  version,
  files: jdkFiles,
  dirs: rawJdkManifest.dirs,
  totalBytes: jdkTotalRaw,
  totalWireBytes: jdkTotalWire,
};

let appTotalRaw = 0;
let appTotalWire = 0;
for (const info of Object.values(appFilesMeta)) {
  appTotalRaw += info.size;
  appTotalWire += info.wireSize;
}
const appManifest = {
  version,
  files: appFilesMeta,
  dirs: [],
  totalBytes: appTotalRaw,
  totalWireBytes: appTotalWire,
};

const jsRawSize = fs.statSync(path.join(outDir, 'dist', 'openjdk25.js')).size;
const jsGzipSize = execFileSync('gzip', ['-9', '-c', path.join(outDir, 'dist', 'openjdk25.js')]).length;
const distManifest = {
  version,
  files: {
    'openjdk25.wasm': {
      url: 'dist/openjdk25.wasm.zst',
      encoding: 'zstd',
      size: fs.statSync(rawWasmPath).size,
      wireSize: fs.statSync(zstWasmPath).size,
    },
    'openjdk25.js': {
      url: 'dist/openjdk25.js',
      size: jsRawSize,
      wireSize: jsGzipSize,
    },
  },
};

fs.writeFileSync(path.join(manifestDir, 'jdk.json'), JSON.stringify(jdkManifest));
fs.writeFileSync(path.join(manifestDir, 'app.json'), JSON.stringify(appManifest));
fs.writeFileSync(path.join(manifestDir, 'dist.json'), JSON.stringify(distManifest));

// 5. Write Netlify / Cloudflare Pages _headers + GitHub Pages .nojekyll
const headersContent = `/*
  Cross-Origin-Opener-Policy: same-origin
  Cross-Origin-Embedder-Policy: require-corp
  Cross-Origin-Resource-Policy: same-origin

/dist/*.wasm
  Content-Type: application/wasm
  Cache-Control: public, max-age=31536000, immutable

/dist/*.zst
  Content-Type: application/octet-stream
  Cache-Control: public, max-age=31536000, immutable

/app/*.zst
  Content-Type: application/octet-stream
  Cache-Control: public, max-age=31536000, immutable

/jdk/*
  Cache-Control: public, max-age=31536000, immutable
`;
fs.writeFileSync(path.join(outDir, '_headers'), headersContent);
fs.writeFileSync(path.join(outDir, '.nojekyll'), '');

// 6. Audit total size and largest single file (Cloudflare Pages hard limit = 25 MiB)
let totalBytes = 0;
let maxFile = { rel: '', size: 0 };
function audit(dir) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === '.git') continue;
    const abs = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      audit(abs);
    } else {
      const sz = fs.statSync(abs).size;
      totalBytes += sz;
      if (sz > maxFile.size) {
        maxFile = { rel: path.relative(outDir, abs), size: sz };
      }
    }
  }
}
audit(outDir);

const totalWire = distManifest.files['openjdk25.wasm'].wireSize + distManifest.files['openjdk25.js'].wireSize + jdkTotalWire + appTotalWire;
const cfLimit = 25 * 1024 * 1024;
console.log(`\nStatic bundle ready: ${outDir}`);
console.log(`  Total on-disk:   ${(totalBytes / 1048576).toFixed(2)} MiB`);
console.log(`  Real wire size:  ${(totalWire / 1048576).toFixed(2)} MiB (unpacked ${( (jdkTotalRaw + appTotalRaw + distManifest.files['openjdk25.wasm'].size) / 1048576 ).toFixed(2)} MiB)`);
console.log(`  Largest file:    ${maxFile.rel} (${(maxFile.size / 1048576).toFixed(2)} MiB) ${maxFile.size < cfLimit ? '✅ < 25 MiB (Cloudflare Pages OK)' : '❌ > 25 MiB'}`);
console.log('  App JARs (.zst):');
for (const [k, v] of Object.entries(appManifest.files)) {
  console.log(`    - ${v.url}: ${(v.wireSize / 1048576).toFixed(2)} MiB wire (${(v.size / 1048576).toFixed(2)} MiB stored)`);
}
if (maxFile.size >= cfLimit) {
  process.exit(1);
}
