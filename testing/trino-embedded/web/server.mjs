#!/usr/bin/env node
// server.mjs -- COOP/COEP + HTTP Range static server pairing the Trino + Iceberg
// Browser Playground UI with an OpenJDK 25 Zero WebAssembly runtime directory.
//
// Usage:
//   node testing/trino-embedded/web/server.mjs \
//     --runtime /path/to/openjdk-wasm \
//     --jar testing/trino-embedded/target/trino-embedded-boot.jar \
//     [--aot /path/to/trino.aot] \
//     --port 8766

import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath, pathToFileURL } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const require = createRequire(import.meta.url);

const ISOLATION_HEADERS = {
  'Cross-Origin-Opener-Policy': 'same-origin',
  'Cross-Origin-Embedder-Policy': 'require-corp',
  'Cross-Origin-Resource-Policy': 'same-origin',
};

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.wasm': 'application/wasm',
  '.jar': 'application/java-archive',
};

function safeResolve(baseDir, relPath) {
  const resolvedBase = path.resolve(baseDir);
  const candidate = path.resolve(resolvedBase, relPath.replace(/^\/+/, ''));
  if (candidate !== resolvedBase && !candidate.startsWith(resolvedBase + path.sep)) {
    return null;
  }
  return candidate;
}

function sendJson(req, res, payload) {
  const body = Buffer.from(JSON.stringify(payload), 'utf8');
  res.writeHead(200, {
    ...ISOLATION_HEADERS,
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': body.length,
    'Cache-Control': 'no-cache',
  });
  if (req.method === 'HEAD') res.end();
  else res.end(body);
}

function sendFile(req, res, filePath, onRangeRequest) {
  let stat;
  try {
    stat = fs.statSync(filePath);
  } catch {
    res.writeHead(404, ISOLATION_HEADERS);
    res.end('Not Found\n');
    return;
  }
  if (!stat.isFile()) {
    res.writeHead(404, ISOLATION_HEADERS);
    res.end('Not Found\n');
    return;
  }
  const size = stat.size;
  const contentType = MIME_TYPES[path.extname(filePath).toLowerCase()] || 'application/octet-stream';
  const range = req.headers.range;
  if (range) {
    const m = /^bytes=(\d*)-(\d*)$/i.exec(range.trim());
    if (m) {
      const start = m[1] === '' ? Math.max(0, size - Number(m[2])) : Number(m[1]);
      const end = m[2] === '' ? size - 1 : Math.min(Number(m[2]), size - 1);
      if (start >= 0 && end >= start && start < size) {
        const length = end - start + 1;
        if (onRangeRequest) {
          onRangeRequest({ path: req.url, start, end, length, totalSize: size });
        }
        res.writeHead(206, {
          ...ISOLATION_HEADERS,
          'Content-Type': contentType,
          'Content-Range': `bytes ${start}-${end}/${size}`,
          'Content-Length': length,
          'Accept-Ranges': 'bytes',
        });
        if (req.method === 'HEAD') res.end();
        else fs.createReadStream(filePath, { start, end }).pipe(res);
        return;
      }
    }
    res.writeHead(416, { ...ISOLATION_HEADERS, 'Content-Range': `bytes */${size}` });
    res.end();
    return;
  }
  res.writeHead(200, {
    ...ISOLATION_HEADERS,
    'Content-Type': contentType,
    'Content-Length': size,
    'Accept-Ranges': 'bytes',
  });
  if (req.method === 'HEAD') res.end();
  else fs.createReadStream(filePath).pipe(res);
}

export function startServer(options) {
  const runtimeDir = path.resolve(options.runtimeDir);
  const bootJarPath = path.resolve(options.bootJarPath || path.resolve(__dirname, '../target/trino-embedded-boot.jar'));
  const aotPath = options.aotPath ? path.resolve(options.aotPath) : null;
  const host = options.host || '127.0.0.1';
  const port = options.port !== undefined ? Number(options.port) : 8766;
  const onRangeRequest = options.onRangeRequest || null;

  if (!fs.existsSync(path.join(runtimeDir, 'dist', 'openjdk25.wasm'))) {
    throw new Error(`OpenJDK Wasm runtime not found under ${runtimeDir} (missing dist/openjdk25.wasm)`);
  }
  if (!fs.existsSync(bootJarPath)) {
    throw new Error(`Boot JAR not found at ${bootJarPath}`);
  }
  if (aotPath && !fs.existsSync(aotPath)) {
    throw new Error(`Leyden AOT cache not found at ${aotPath}`);
  }

  const { buildManifest } = require(path.join(runtimeDir, 'runtime', 'http-range-vfs.js'));
  const jdkManifest = buildManifest(path.join(runtimeDir, 'dist', 'jdk'), '/jdk');
  const jarStat = fs.statSync(bootJarPath);
  const appManifest = {
    dirs: [],
    totalBytes: jarStat.size,
    files: {
      'trino-embedded-boot.jar': {
        url: '/app/trino-embedded-boot.jar',
        size: jarStat.size,
        mtime: Math.floor(jarStat.mtimeMs),
      },
    },
  };
  let aotManifest = null;
  if (aotPath) {
    const aotStat = fs.statSync(aotPath);
    aotManifest = {
      dirs: [],
      totalBytes: aotStat.size,
      files: {
        'trino.aot': {
          url: '/aot/trino.aot',
          size: aotStat.size,
          mtime: Math.floor(aotStat.mtimeMs),
        },
      },
    };
  }

  const server = http.createServer((req, res) => {
    const urlPath = new URL(req.url, `http://${host}:${port || 80}`).pathname;
    if (urlPath === '/' || urlPath === '/index.html') {
      return sendFile(req, res, path.join(__dirname, 'index.html'), onRangeRequest);
    }
    if (urlPath === '/playground.css' || urlPath === '/playground.js' || urlPath === '/trino-worker.js' || urlPath === '/coi-serviceworker.js') {
      return sendFile(req, res, path.join(__dirname, urlPath.slice(1)), onRangeRequest);
    }
    if (urlPath === '/manifest/jdk.json') return sendJson(req, res, jdkManifest);
    if (urlPath === '/manifest/app.json') return sendJson(req, res, appManifest);
    if (urlPath === '/manifest/aot.json') {
      if (aotManifest) return sendJson(req, res, aotManifest);
      res.writeHead(404, ISOLATION_HEADERS);
      res.end('Not Found\n');
      return;
    }
    if (urlPath === '/app/trino-embedded-boot.jar') return sendFile(req, res, bootJarPath, onRangeRequest);
    if (urlPath === '/aot/trino.aot' && aotPath) return sendFile(req, res, aotPath, onRangeRequest);
    if (urlPath.startsWith('/dist/')) {
      const p = safeResolve(path.join(runtimeDir, 'dist'), urlPath.slice('/dist/'.length));
      return p ? sendFile(req, res, p, onRangeRequest) : res.writeHead(403, ISOLATION_HEADERS).end();
    }
    if (urlPath.startsWith('/runtime/')) {
      const p = safeResolve(path.join(runtimeDir, 'runtime'), urlPath.slice('/runtime/'.length));
      return p ? sendFile(req, res, p, onRangeRequest) : res.writeHead(403, ISOLATION_HEADERS).end();
    }
    if (urlPath.startsWith('/jdk/')) {
      const p = safeResolve(path.join(runtimeDir, 'dist', 'jdk'), urlPath.slice('/jdk/'.length));
      return p ? sendFile(req, res, p, onRangeRequest) : res.writeHead(403, ISOLATION_HEADERS).end();
    }
    res.writeHead(404, ISOLATION_HEADERS);
    res.end('Not Found\n');
  });

  return new Promise((resolve, reject) => {
    server.on('error', reject);
    server.listen(port, host, () => {
      const addr = server.address();
      const boundPort = typeof addr === 'object' && addr ? addr.port : port;
      resolve({
        server,
        host,
        port: boundPort,
        url: `http://${host}:${boundPort}`,
        close: () => new Promise((res) => server.close(() => res())),
      });
    });
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  let runtimeDir = process.env.OPENJDK_WASM_DIR || '';
  let bootJarPath = path.resolve(__dirname, '../target/trino-embedded-boot.jar');
  let aotPath = null;
  let port = 8766;
  let host = '127.0.0.1';

  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--runtime') runtimeDir = path.resolve(argv[++i]);
    else if (argv[i] === '--jar') bootJarPath = path.resolve(argv[++i]);
    else if (argv[i] === '--aot') aotPath = path.resolve(argv[++i]);
    else if (argv[i] === '--port') port = Number(argv[++i]);
    else if (argv[i] === '--host') host = argv[++i];
  }

  if (!runtimeDir) {
    console.error('Error: pass --runtime /path/to/openjdk-wasm (containing dist/openjdk25.wasm)');
    process.exit(1);
  }

  startServer({ runtimeDir, bootJarPath, aotPath, host, port })
    .then(({ url }) => {
      console.log(`Trino + Iceberg OpenJDK 25 Wasm Playground listening at ${url}/`);
      if (aotPath) {
        console.log(`Leyden AOT cache enabled: ${aotPath}`);
      }
    })
    .catch((err) => {
      console.error(`Error: ${err.message}`);
      process.exit(1);
    });
}
