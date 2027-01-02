// Interactive Trino 485 + Apache Iceberg Browser Playground UI
// Powered by OpenJDK 25 Zero WebAssembly + EmbeddedJsonBridge

const PRESETS = [
  {
    id: 'create_iceberg',
    label: 'Create table',
    sql: `-- Create a partitioned Iceberg table in your browser
CREATE TABLE IF NOT EXISTS iceberg.demo.orders (
    order_id BIGINT,
    region VARCHAR,
    amount DOUBLE
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['region']
);`,
  },
  {
    id: 'insert_rows',
    label: 'Insert',
    sql: `-- Write real Parquet data files + Avro manifest + snapshot metadata
INSERT INTO iceberg.demo.orders VALUES
    (1, 'us', 100.0),
    (2, 'us', 250.0),
    (3, 'eu', 175.0),
    (4, 'apac', 320.0);`,
  },
  {
    id: 'merge_v2',
    label: 'Merge',
    sql: `-- Iceberg v2 row-level upsert using positional deletes + new data files
MERGE INTO iceberg.demo.orders t
USING (VALUES (2, 'us', 300.0), (5, 'eu', 90.0)) AS s(order_id, region, amount)
ON (t.order_id = s.order_id)
WHEN MATCHED THEN UPDATE SET amount = s.amount
WHEN NOT MATCHED THEN INSERT (order_id, region, amount) VALUES (s.order_id, s.region, s.amount);`,
  },
  {
    id: 'snapshots',
    label: 'Snapshots',
    sql: `-- Inspect snapshots and query a previous version
SELECT
    snapshot_id,
    operation,
    committed_at,
    parent_id
FROM iceberg.demo."orders$snapshots"
ORDER BY committed_at;`,
  },
  {
    id: 'optimize',
    label: 'Optimize',
    sql: `-- Compact small Parquet files and apply Iceberg positional delete files
ALTER TABLE iceberg.demo.orders EXECUTE optimize;`,
  },
  {
    id: 'aggregate',
    label: 'Join',
    sql: `-- Aggregate compacted Iceberg Parquet partitions and join with inline region names
WITH regions(code, name) AS (
    VALUES ('us', 'United States'), ('eu', 'Europe'), ('apac', 'Asia-Pacific')
)
SELECT
    r.name AS region,
    count(*) AS order_count,
    round(sum(o.amount), 2) AS total_revenue,
    round(avg(o.amount), 2) AS avg_order
FROM iceberg.demo.orders o
JOIN regions r ON o.region = r.code
GROUP BY r.name
ORDER BY total_revenue DESC;`,
  },
];

// DOM elements
const app = document.getElementById('app');
const bootProgress = document.getElementById('boot-progress');
const bootBar = document.getElementById('boot-bar');
const bootElapsed = document.getElementById('boot-elapsed');
const bootSteps = [...document.querySelectorAll('.boot-step')];
const statusEl = document.getElementById('engine-status');
const statusText = document.getElementById('status-text');
const netStatEl = document.getElementById('net-stat');
const ctxBadgeEl = document.getElementById('context');
const catalogTreeEl = document.getElementById('catalog-tree');
const presetsListEl = document.getElementById('presets-list');
const sqlEditor = document.getElementById('sql-editor');
const lineNumbersEl = document.getElementById('line-numbers');
const btnRun = document.getElementById('btn-run');
const btnCancel = document.getElementById('btn-cancel');
const btnFormat = document.getElementById('btn-format');
const completions = document.getElementById('completions');
const btnExplain = document.getElementById('btn-explain');
const btnClear = document.getElementById('btn-clear');
const btnRefreshCatalogs = document.getElementById('btn-refresh-catalogs');
const btnUploadTop = document.getElementById('btn-upload-top');
const btnLoadUrl = document.getElementById('btn-load-url');
const fileInput = document.getElementById('file-input');
const dropzone = document.getElementById('dropzone');
const dropLabel = document.getElementById('drop-label');
const dragOverlay = document.getElementById('drag-overlay');
const historySelect = document.getElementById('history-select');
const queryStatsEl = document.getElementById('query-stats');
const queryProgress = document.getElementById('query-progress');
const queryState = document.getElementById('query-state');
const queryElapsed = document.getElementById('query-elapsed');
const queryStatement = document.getElementById('query-statement');
const queryBar = document.getElementById('query-bar');
const queryDrivers = document.getElementById('query-drivers');
const queryMetrics = document.getElementById('query-metrics');
const queryId = document.getElementById('query-id');
const resultFilterEl = document.getElementById('result-filter');
const btnExportCsv = document.getElementById('btn-export-csv');
const btnCopyJson = document.getElementById('btn-copy-json');
const resultsEmptyEl = document.getElementById('results-empty');
const resultsErrorEl = document.getElementById('results-error');
const resultsTableWrap = document.getElementById('results-table-wrap');
const resultsTableEl = document.getElementById('results-table');
const tabResultsBadge = document.getElementById('tab-results-badge');
const tabLogsBadge = document.getElementById('tab-logs-badge');
const planOutputEl = document.getElementById('plan-output');
const logsOutputEl = document.getElementById('logs-output');
const btnClearLogs = document.getElementById('btn-clear-logs');
const shellOutputEl = document.getElementById('shell-output');
const shellForm = document.getElementById('shell-form');
const shellInput = document.getElementById('shell-input');
const urlModal = document.getElementById('url-modal');
const urlInput = document.getElementById('url-input');
const urlTableInput = document.getElementById('url-table-input');
const btnUrlCancel = document.getElementById('btn-url-cancel');
const resultsMeta = document.getElementById('results-meta');
const gridActions = document.getElementById('grid-actions');
const confirmation = document.getElementById('confirmation');
const snapshotHint = document.getElementById('snapshot-hint');
const highlight = document.getElementById('highlight');
const planStats = document.getElementById('plan-stats');
const toastContainer = document.getElementById('toast-container');
const storagePanel = document.getElementById('panel-storage');
const storageStats = document.getElementById('storage-stats');
const storageEmpty = document.getElementById('storage-empty');
const storageBrowser = document.getElementById('storage-browser');
const storageFiles = document.getElementById('storage-files');
const storageViewer = document.getElementById('storage-viewer');
const storageHint = document.getElementById('storage-hint');
const storagePreview = document.getElementById('storage-preview');
const btnRefreshStorage = document.getElementById('btn-refresh-storage');
const btnDownloadFile = document.getElementById('btn-download-file');
const btnCopyFile = document.getElementById('btn-copy-file');

// State
const worker = new Worker('./trino-worker.js');
let reqCounter = 1;
const pendingWorkerReqs = new Map();
let engineReady = false;
let busy = false;
let catalogsData = [];
let lastResult = null;
let snapshotTable = null;
const completedSteps = new Set();
let sortState = { col: -1, asc: true };
let currentPlanMode = 'DISTRIBUTED';
let logLineCount = 0;
const queryHistory = [];
const shellHistory = [];
let shellHistIdx = -1;

// Debug handle
window.__playground = {
  isReady: () => engineReady,
  isBusy: () => busy,
  getCatalogs: () => catalogsData,
  getLastResult: () => lastResult,
  runSql: (sql) => {
    loadQuery(sql);
    return runEditorQuery();
  },
  runExplain: () => runExplainQuery(),
};

function callWorker(action, payload = {}) {
  const reqId = reqCounter++;
  return new Promise((resolve, reject) => {
    pendingWorkerReqs.set(reqId, { resolve, reject });
    worker.postMessage({ reqId, action, payload });
  });
}

function icon(name) {
  return `<svg class="icon" aria-hidden="true"><use href="#i-${name}"/></svg>`;
}

document.querySelectorAll('[data-icon]').forEach((element) => {
  element.insertAdjacentHTML('afterbegin', icon(element.dataset.icon));
});

const engineControls = [btnRun, btnExplain, btnFormat, shellInput, btnRefreshCatalogs, btnUploadTop, btnLoadUrl, dropzone];
const readyTitles = new Map(engineControls.map((control) => [control, control.title]));
const shellPrompt = shellInput.placeholder;

function setStatus(kind, text) {
  app.dataset.engine = kind;
  statusText.textContent = text;
  statusEl.title = text;

  const waiting = kind === 'booting';
  const reason = waiting ? 'Available when Trino finishes starting.' : text;
  for (const [control, title] of readyTitles) {
    control.disabled = kind !== 'ready';
    if (control.disabled) {
      control.title = reason;
      control.setAttribute('aria-describedby', 'status-text');
    } else {
      if (title) control.title = title;
      else control.removeAttribute('title');
      control.removeAttribute('aria-describedby');
    }
  }
  shellInput.placeholder = shellInput.disabled ? text : shellPrompt;
  if (waiting) dropLabel.textContent = 'Import when Trino is ready';
  else if (kind === 'error') dropLabel.textContent = 'Imports unavailable';
  else dropLabel.textContent = 'Drop files or browse';
  document.querySelectorAll('.preset-chip, .plan-mode, #quick-actions button').forEach((button) => {
    button.disabled = busy;
  });
}

function renderProgress(bar, completed, total) {
  if (!total) {
    bar.removeAttribute('aria-valuenow');
    bar.firstElementChild.style.width = '';
    return '';
  }
  const percent = Math.min(100, 100 * completed / total);
  bar.firstElementChild.style.width = `${percent}%`;
  bar.setAttribute('aria-valuenow', Math.floor(percent));
  return `${Math.floor(percent)}%`;
}

let bootStartedAt;
let bootTimerId;

function setEmptyTitle(text) {
  document.getElementById('empty-title-text').textContent = text;
}

function stopBootProgress() {
  clearInterval(bootTimerId);
  document.getElementById('boot-spinner').hidden = true;
  bootProgress.hidden = true;
  document.getElementById('status-percent').textContent = '';
}

function updateBootElapsed() {
  const seconds = ((performance.now() - bootStartedAt) / 1000).toFixed(1);
  bootElapsed.textContent = `${seconds}s elapsed`;
}

function updateStats(stats) {
  if (!stats) return;
  const { bytesFetched, bytesCached = 0, requests, totalBytes, unpackedBytes } = stats;
  const cached = bytesCached > 0 && requests === 0;
  const transferred = formatBytes(bytesFetched - bytesCached);
  netStatEl.textContent = cached ? `${formatBytes(bytesCached)} cached` : transferred;
  netStatEl.parentElement.querySelector('use').setAttribute('href', cached ? '#i-database' : '#i-download');
  netStatEl.parentElement.title = cached
    ? `Loaded ${formatBytes(bytesCached)} from browser cache (0 network requests)`
    : `${transferred} transferred` + (unpackedBytes ? ` (${formatBytes(unpackedBytes)} unpacked)` : '') +
      (bytesCached ? ` · ${formatBytes(bytesCached)} cached` : '');
  if (!bootProgress.hidden) {
    const percent = renderProgress(bootBar, bytesFetched, totalBytes);
    document.getElementById('boot-percent').textContent = percent;
    document.getElementById('status-percent').textContent = bytesFetched < totalBytes ? percent : '';
    bootBar.title = netStatEl.parentElement.title;
    const total = totalBytes ? ` / ${formatBytes(totalBytes)}` : '';
    let loaded = `${transferred}${total} transferred`;
    if (cached) loaded = `${formatBytes(bytesCached)}${total} cached`;
    else if (bytesCached) loaded = `${transferred} transferred · ${formatBytes(bytesCached)} cached`;
    document.getElementById('boot-bytes').textContent = loaded;
  }
}

function showBootError(message) {
  const wasReady = engineReady;
  engineReady = false;
  busy = false;
  stopBootProgress();
  setStatus('error', 'Engine offline');
  btnRefreshStorage.disabled = true;
  storageBrowser.hidden = true;
  storageEmpty.hidden = false;
  storageEmpty.textContent = 'Warehouse unavailable while Trino is offline.';
  setEmptyTitle(wasReady ? 'Trino stopped' : 'Trino failed to start');
  document.getElementById('empty-subtitle').textContent = message || 'Check Engine Logs for details.';
  document.getElementById('quick-actions').classList.add('hidden');
  catalogTreeEl.textContent = 'Catalogs unavailable';
  appendLog(message);
}

worker.onerror = (event) => {
  const message = event.message || 'Unable to load the Trino worker.';
  showBootError(message);
  for (const request of pendingWorkerReqs.values()) request.reject(new Error(message));
  pendingWorkerReqs.clear();
};

function updateBootStep(phase, detail) {
  const current = bootSteps.findIndex((step) => step.dataset.step === phase);
  bootSteps.forEach((step, index) => {
    step.classList.toggle('done', index < current);
    if (index === current) step.setAttribute('aria-current', 'step');
    else step.removeAttribute('aria-current');
  });
  statusEl.title = detail;
  bootProgress.title = detail;
}

function appendLog(msg) {
  logLineCount++;
  tabLogsBadge.textContent = String(logLineCount);
  // Strip ANSI color sequences from JVM log output.
  // eslint-disable-next-line no-control-regex
  const clean = String(msg).replace(/\u001b\[[0-9;]*m/g, '');
  logsOutputEl.textContent += clean.endsWith('\n') ? clean : clean + '\n';
  if (logsOutputEl.textContent.length > 180000) {
    logsOutputEl.textContent = logsOutputEl.textContent.slice(-140000);
  }
  logsOutputEl.scrollTop = logsOutputEl.scrollHeight;
}

function showToast(msg, isError = false) {
  const div = document.createElement('div');
  div.className = `toast${isError ? ' toast-error' : ''}`;
  div.innerHTML = icon(isError ? 'warning' : 'check');
  div.append(String(msg));
  toastContainer.appendChild(div);
  setTimeout(() => div.remove(), 4200);
}

// Worker messages
worker.onmessage = (ev) => {
  const msg = ev.data;
  if (!msg) return;
  if (msg.type === 'log') {
    appendLog(msg.message);
    return;
  }
  if (msg.type === 'telemetry') {
    updateStats(msg.stats);
    return;
  }
  if (msg.type === 'queryProgress') {
    if (!queryProgress.hidden) renderQueryProgress(msg.progress);
    return;
  }
  if (msg.type === 'status') {
    updateBootStep(msg.phase, msg.detail);
    return;
  }
  if (msg.type === 'ready') {
    if (!msg.ok) {
      showBootError(msg.error);
      return;
    }
    engineReady = true;
    btnRefreshStorage.disabled = false;
    if (storagePanel.classList.contains('active')) refreshStorage();
    stopBootProgress();
    const secs = (msg.totalBootMs / 1000).toFixed(1);
    updateStats(msg.stats);
    if (msg.catalog || msg.schema) {
      ctxBadgeEl.textContent = `${msg.catalog || 'iceberg'}.${msg.schema || 'demo'}`;
    }
    setBusy(false);
    statusEl.title = `Started in ${secs}s`;
    catalogsData = msg.catalogs || [];
    renderCatalogTree();
    setEmptyTitle('Ready to query');
    document.getElementById('empty-subtitle').textContent = 'Trino and Apache Iceberg are running locally in your browser.';
    document.getElementById('quick-actions').classList.remove('hidden');

    appendShellLine(
      `Trino 485-SNAPSHOT + Apache Iceberg (OpenJDK 25 Zero WebAssembly, booted in ${secs}s)\n` +
      `Loaded catalogs: ${catalogsData.map((c) => c.name).join(', ')}\n` +
      `Type any SQL statement or .help for dot-commands.\n`,
      'info'
    );
    return;
  }

  const p = pendingWorkerReqs.get(msg.reqId);
  if (p) {
    pendingWorkerReqs.delete(msg.reqId);
    if (msg.ok) p.resolve(msg.result);
    else p.reject(new Error(msg.error));
  }
};

// Tabs
function switchTab(tabName) {
  document.querySelectorAll('.tab').forEach((t) => {
    const active = t.dataset.tab === tabName;
    t.classList.toggle('active', active);
    t.setAttribute('aria-selected', String(active));
    t.tabIndex = active ? 0 : -1;
  });
  document.querySelectorAll('.panel').forEach((p) => {
    p.classList.toggle('active', p.id === `panel-${tabName}`);
  });
  if (tabName === 'shell' && engineReady) {
    shellInput.focus();
  }
  if (tabName === 'storage') refreshStorage();
}

const tabs = [...document.querySelectorAll('.tab')];
tabs.forEach((tab, index) => {
  tab.id = `tab-${tab.dataset.tab}`;
  const panel = document.getElementById(`panel-${tab.dataset.tab}`);
  tab.setAttribute('aria-controls', panel.id);
  panel.setAttribute('aria-labelledby', tab.id);
  tab.tabIndex = index === 0 ? 0 : -1;
  tab.addEventListener('click', () => switchTab(tab.dataset.tab));
  tab.addEventListener('keydown', (event) => {
    const next = {
      ArrowRight: (index + 1) % tabs.length,
      ArrowLeft: (index + tabs.length - 1) % tabs.length,
      Home: 0,
      End: tabs.length - 1,
    }[event.key];
    if (next === undefined) return;
    event.preventDefault();
    switchTab(tabs[next].dataset.tab);
    tabs[next].focus();
  });
});

// Iceberg warehouse
let selectedFile;
let storageRequest = 0;

function showStorageHint(message) {
  storageViewer.hidden = true;
  storageHint.hidden = false;
  storageHint.textContent = message;
  btnDownloadFile.onclick = btnCopyFile.onclick = null;
}

function clearFileSelection() {
  selectedFile = null;
  storageFiles.querySelector('[aria-pressed="true"]')?.setAttribute('aria-pressed', 'false');
}

function renderJson(text) {
  // Iceberg snapshot IDs are 64-bit integers. Preserve the original digits in previews and copies.
  let lossless = true;
  const data = JSON.parse(text, (key, value, context) => {
    if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
      if (context?.source && JSON.rawJSON) return JSON.rawJSON(context.source);
      lossless = false;
    }
    return value;
  });
  if (lossless) text = JSON.stringify(data, null, 2);

  // Tokenize before escaping so quotes and markup in strings remain data.
  const token = /"(?:\\.|[^"\\])*"|-?\d+(?:\.\d+)?(?:e[+-]?\d+)?|true|false|null/gi;
  let html = '';
  let start = 0;
  for (const match of text.matchAll(token)) {
    const value = match[0];
    const end = match.index + value.length;
    const kind = value.startsWith('"') ? (text[end] === ':' ? 'type' : 'string')
      : /^[-\d]/.test(value) ? 'number' : 'keyword';
    html += escapeHtml(text.slice(start, match.index)) + `<span class="sql-${kind}">${escapeHtml(value)}</span>`;
    start = end;
  }
  storagePreview.innerHTML = html + escapeHtml(text.slice(start));
}

async function openWarehouseFile(file) {
  selectedFile = file;
  for (const button of storageFiles.querySelectorAll('button')) {
    button.setAttribute('aria-pressed', String(button.dataset.path === file.path));
  }
  showStorageHint('Reading file…');
  try {
    const result = await callWorker('readWarehouseFile', { path: file.path });
    if (selectedFile !== file) return;
    if (!result.ok) throw new Error(result.error);
    const binary = result.encoding === 'binary';
    const json = !binary && result.name.toLowerCase().endsWith('.json');
    const path = document.getElementById('storage-path');
    path.textContent = path.title = result.path;
    document.getElementById('storage-size').textContent = formatBytes(result.size);
    document.getElementById('storage-format').textContent = binary ? result.magic || 'Binary' : json ? 'JSON' : 'UTF-8';
    if (json) {
      try {
        renderJson(result.text);
      } catch {
        storagePreview.textContent = result.text;
      }
    } else {
      storagePreview.textContent = binary ? result.previewHex : result.text;
    }
    btnCopyFile.hidden = binary;
    btnCopyFile.onclick = () => copyText(storagePreview.textContent, 'File contents copied');
    btnDownloadFile.onclick = () => downloadFile(result.name, binary ? result.bytes : result.text,
      binary ? 'application/octet-stream' : json ? 'application/json' : 'text/plain;charset=utf-8');
    storageHint.hidden = true;
    storageViewer.hidden = false;
    storagePreview.scrollTo(0, 0);
  } catch (error) {
    if (selectedFile !== file) return;
    clearFileSelection();
    showStorageHint(`Could not read ${file.name}. ${error.message}`);
  }
}

function renderStorageFiles(files) {
  const collapsed = new Set([...storageFiles.querySelectorAll('details')]
    .filter((group) => !group.open)
    .map((group) => group.dataset.directory));
  const groups = new Map();
  for (const file of files) {
    const directory = file.relPath.slice(0, -file.name.length) || '/';
    if (!groups.has(directory)) {
      const group = document.createElement('details');
      group.dataset.directory = directory;
      group.open = !collapsed.has(directory);
      group.innerHTML = `<summary>${icon('folder')}${escapeHtml(directory)}</summary>`;
      groups.set(directory, group);
    }
    const button = document.createElement('button');
    button.dataset.path = file.path;
    button.dataset.kind = file.kind;
    button.title = file.path;
    button.setAttribute('aria-pressed', String(file.path === selectedFile?.path));
    button.innerHTML = `<span class="file-badge">${escapeHtml(file.kind === 'metadata' ? 'metadata.json' : file.kind)}</span>
      <span class="file-name">${escapeHtml(file.name)}</span><span>${formatBytes(file.size)}</span>`;
    button.addEventListener('click', () => openWarehouseFile(file));
    groups.get(directory).appendChild(button);
  }
  storageFiles.replaceChildren(...groups.values());
}

async function refreshStorage() {
  if (!engineReady) return;
  const request = ++storageRequest;
  btnRefreshStorage.disabled = true;
  storageStats.textContent = 'Loading…';
  try {
    const result = await callWorker('listWarehouse');
    if (request !== storageRequest) return;
    if (!result.ok) throw new Error(result.error);
    const { files, fileCount, totalBytes } = result;
    storageStats.textContent = `${fileCount} file${fileCount === 1 ? '' : 's'} · ${formatBytes(totalBytes)}`;
    storageBrowser.hidden = !fileCount;
    storageEmpty.hidden = !!fileCount;
    storageEmpty.textContent = 'No files yet. Create an Iceberg table or import a file to inspect its storage.';
    renderStorageFiles(files);
    const current = files.find((file) => file.path === selectedFile?.path);
    if (!current) {
      clearFileSelection();
      showStorageHint(files.some((file) => file.kind === 'metadata')
        ? 'Select a file to preview its contents.'
        : 'Create an Iceberg table to see its metadata and data files.');
    } else if (storageViewer.hidden || current.size !== selectedFile.size || current.mtime !== selectedFile.mtime) {
      openWarehouseFile(current);
    }
  } catch (error) {
    if (request !== storageRequest) return;
    storageStats.textContent = '';
    storageBrowser.hidden = true;
    storageEmpty.hidden = false;
    storageEmpty.textContent = `Could not list warehouse files. ${error.message}`;
  } finally {
    if (request === storageRequest) btnRefreshStorage.disabled = !engineReady;
  }
}

btnRefreshStorage.addEventListener('click', refreshStorage);
document.getElementById('btn-files').addEventListener('click', () => {
  showStorageHint('Select a file to preview its contents.');
  storageFiles.querySelector('[aria-pressed="true"]')?.focus();
  clearFileSelection();
});

// The catalog becomes a drawer when the editor needs the full width.
const narrow = matchMedia('(max-width: 880px)');
const sidebar = document.getElementById('sidebar');
const sidebarButton = document.getElementById('btn-sidebar');
function showSidebar(visible) {
  sidebar.hidden = !visible;
  sidebarButton.setAttribute('aria-expanded', String(visible));
}
showSidebar(!narrow.matches);
narrow.addEventListener('change', () => showSidebar(!narrow.matches));
sidebarButton.addEventListener('click', () => showSidebar(sidebar.hidden));
document.addEventListener('pointerdown', (event) => {
  if (narrow.matches && !sidebar.contains(event.target) && !sidebarButton.contains(event.target)) showSidebar(false);
});
document.addEventListener('keydown', (event) => {
  if (event.key === 'Escape' && narrow.matches && !sidebar.hidden && !urlModal.open) {
    showSidebar(false);
    sidebarButton.focus();
  }
});

const split = document.getElementById('split');
const splitter = document.getElementById('splitter');
const editor = document.getElementById('editor');
let editorRatio = 0.45;
function sizeEditor() {
  const space = split.clientHeight - splitter.offsetHeight;
  if (space <= 0) return;
  const min = Math.min(140, space * 0.4);
  const max = space - Math.min(165, space * 0.45);
  const height = Math.min(max, Math.max(min, Math.round(space * editorRatio)));
  editor.style.height = `${height}px`;
  splitter.setAttribute('aria-valuemin', Math.round(100 * min / space));
  splitter.setAttribute('aria-valuemax', Math.round(100 * max / space));
  splitter.setAttribute('aria-valuenow', Math.round(100 * height / space));
}

new ResizeObserver(sizeEditor).observe(split);
let dragOffset;
splitter.addEventListener('pointerdown', (event) => {
  if (event.button !== 0 || !event.isPrimary) return;
  splitter.setPointerCapture(event.pointerId);
  dragOffset = event.clientY - splitter.getBoundingClientRect().top;
});
splitter.addEventListener('pointermove', (event) => {
  if (!splitter.hasPointerCapture(event.pointerId)) return;
  const height = event.clientY - split.getBoundingClientRect().top - dragOffset;
  editorRatio = Math.max(0, Math.min(1, height / (split.clientHeight - splitter.offsetHeight)));
  sizeEditor();
});
splitter.addEventListener('dblclick', () => {
  editorRatio = 0.45;
  sizeEditor();
});
splitter.addEventListener('keydown', (event) => {
  const current = Number(splitter.getAttribute('aria-valuenow'));
  const value = { ArrowUp: current - 5, ArrowDown: current + 5, Home: 0, End: 100 }[event.key];
  if (value === undefined) return;
  event.preventDefault();
  editorRatio = value / 100;
  sizeEditor();
});

// Keep editing native. Only the non-interactive layer renders SQL tokens.
const keywords = `SELECT DISTINCT FROM WHERE WITH AS BY ORDER GROUP ASC DESC HAVING LIMIT JOIN INNER LEFT RIGHT
  OUTER CROSS ON AND OR NOT IN IS LIKE CASE THEN ELSE END CREATE IF EXISTS TABLE VIEW SCHEMA DROP INSERT INTO
  VALUES MERGE USING WHEN MATCHED UPDATE SET DELETE ALTER EXECUTE SHOW DESCRIBE EXPLAIN USE FOR VERSION OF
  UNION ALL NULL TRUE FALSE CATALOGS SCHEMAS TABLES COLUMNS OFFSET BETWEEN OVER PARTITION UNNEST`.split(/\s+/);
const functions = 'count sum avg round min max coalesce cast try_cast lower upper date_trunc concat row_number'.split(' ');
const sqlLiteralToken = /(--[^\n]*|\/\*[\s\S]*?(?:\*\/|$))|('(?:''|[^'])*(?:'|$)|"(?:""|[^"])*(?:"|$))/g;
const sqlToken = new RegExp(sqlLiteralToken.source +
  /|(\b\d+(?:\.\d+)?\b)|(\b(?:bigint|integer|varchar|double|boolean|timestamp|date|decimal|array|row|map)\b)/.source +
  `|\\b(?:${[...keywords, ...functions].join('|')})\\b`, 'gi');

function syncScroll() {
  lineNumbersEl.scrollTop = sqlEditor.scrollTop;
  highlight.scrollTop = sqlEditor.scrollTop;
  highlight.scrollLeft = sqlEditor.scrollLeft;
}

function updateLineNumbers() {
  clearErrorLocation();
  hideCompletions();
  const sql = sqlEditor.value;
  const lines = sql.split('\n').length;
  lineNumbersEl.textContent = Array.from({ length: lines }, (_, i) => i + 1).join('\n');
  let html = '';
  let start = 0;
  for (const match of sql.matchAll(sqlToken)) {
    const kind = match[1] ? 'comment' : match[2] ? 'string' : match[3] ? 'number' : match[4] ? 'type' : 'keyword';
    html += escapeHtml(sql.slice(start, match.index)) + `<span class="sql-${kind}">${escapeHtml(match[0])}</span>`;
    start = match.index + match[0].length;
  }
  highlight.innerHTML = html + escapeHtml(sql.slice(start)) + '\n';
  syncScroll();
  updateTour();
}

// Keep suggestions inside the viewport, even when the editor is resized to just a few lines.
function positionCompletions() {
  const editorRect = sqlEditor.getBoundingClientRect();
  let left = editorRect.right - completions.offsetWidth;
  let top = editorRect.top;
  let bottom = top + 24;
  const nodes = document.createTreeWalker(highlight, NodeFilter.SHOW_TEXT);
  let offset = sqlEditor.selectionStart;
  while (nodes.nextNode()) {
    const node = nodes.currentNode;
    if (offset < node.length) {
      const range = document.createRange();
      range.setStart(node, offset);
      range.collapse(true);
      const rect = range.getBoundingClientRect();
      if (rect.height) ({ left, top, bottom } = rect);
      break;
    }
    offset -= node.length;
  }
  const above = window.innerHeight - bottom < completions.offsetHeight + 12 && top > window.innerHeight - bottom;
  const y = above ? top - completions.offsetHeight - 5 : bottom + 5;
  completions.style.left = `${Math.max(6, Math.min(left, window.innerWidth - completions.offsetWidth - 6))}px`;
  completions.style.top = `${Math.max(6, Math.min(y, window.innerHeight - completions.offsetHeight - 6))}px`;
}

function sqlSuggestions(qualifiers, prefix) {
  const matches = new Map();
  function add(name, kind) {
    const key = name.toLowerCase();
    if (key.startsWith(prefix) && !matches.has(key)) matches.set(key, { name, kind });
  }
  const [catalog, schema] = qualifiers;
  const fromCatalog = catalogsData.find((cat) => cat.name.toLowerCase() === catalog);
  if (fromCatalog && qualifiers.length === 1) {
    for (const item of fromCatalog.schemas) add(item.name, 'schema');
  } else if (fromCatalog && qualifiers.length === 2) {
    const source = fromCatalog.schemas.find((item) => item.name.toLowerCase() === schema);
    for (const table of source?.tables || []) add(table.name, 'table');
  } else {
    if (!qualifiers.length) {
      for (const cat of catalogsData) add(cat.name, 'catalog');
      for (const word of keywords) add(word, 'keyword');
      for (const name of functions) add(name, 'function');
    }
    for (const cat of catalogsData) {
      if (qualifiers.length === 3 && cat.name.toLowerCase() !== catalog) continue;
      for (const source of cat.schemas) {
        if (qualifiers.length >= 2 && source.name.toLowerCase() !== qualifiers.at(-2)) continue;
        for (const table of source.tables) {
          if (!qualifiers.length) add(table.name, 'table');
          else if (table.name.toLowerCase() !== qualifiers.at(-1)) continue;
          for (const column of table.columns || []) add(column.name, 'column');
        }
      }
    }
  }
  return [...matches.values()];
}

let completionIndex = 0;
function hideCompletions() {
  completions.hidden = true;
  sqlEditor.removeAttribute('aria-activedescendant');
}

function selectCompletion(index) {
  const options = completions.children;
  options[completionIndex].setAttribute('aria-selected', 'false');
  completionIndex = (index + options.length) % options.length;
  const active = options[completionIndex];
  active.setAttribute('aria-selected', 'true');
  sqlEditor.setAttribute('aria-activedescendant', active.id);
  active.scrollIntoView({ block: 'nearest' });
}

function showCompletions(manual) {
  hideCompletions();
  const cursor = sqlEditor.selectionStart;
  if (cursor !== sqlEditor.selectionEnd || sqlEditor.readOnly) return;
  const before = sqlEditor.value.slice(0, cursor);
  const prefix = before.match(/\w*$/)[0].toLowerCase();
  let qualifier = before.slice(0, cursor - prefix.length);
  if (!manual && ((!qualifier.endsWith('.') && prefix.length < 2) || /\w/.test(sqlEditor.value.charAt(cursor)))) return;
  if (/^\d/.test(prefix)) return;
  for (const token of before.matchAll(sqlLiteralToken)) {
    if (token.index + token[0].length === cursor) return;
  }
  const parts = [];
  while (qualifier.endsWith('.')) {
    if (parts.length === 3) return;
    const match = /(?:"((?:[^"]|"")+)"|(\w+))\.$/.exec(qualifier);
    if (!match) return;
    parts.unshift((match[1] || match[2]).replaceAll('""', '"').toLowerCase());
    qualifier = qualifier.slice(0, match.index);
  }
  const suggestions = sqlSuggestions(parts, prefix);
  if (!suggestions.length || (!manual && suggestions.some(({ name }) => name.toLowerCase() === prefix))) return;
  const end = cursor + sqlEditor.value.slice(cursor).match(/^\w*/)[0].length;
  completions.replaceChildren();
  suggestions.forEach(({ name, kind }, index) => {
    const option = document.createElement('div');
    option.id = `completion-${index}`;
    option.setAttribute('role', 'option');
    option.innerHTML = `<span>${escapeHtml(name)}</span><small>${kind}</small>`;
    option.onclick = () => {
      const value = /^[a-z_]\w*$/i.test(name) ? name : `"${name.replaceAll('"', '""')}"`;
      sqlEditor.setRangeText(value, cursor - prefix.length, end, 'end');
      updateLineNumbers();
      sqlEditor.focus();
    };
    completions.appendChild(option);
  });
  completions.hidden = false;
  positionCompletions();
  completionIndex = 0;
  selectCompletion(0);
}

completions.addEventListener('mousedown', (event) => event.preventDefault());
sqlEditor.addEventListener('blur', hideCompletions);
sqlEditor.addEventListener('pointerdown', hideCompletions);
window.addEventListener('resize', hideCompletions);
if (/Mac|iPhone|iPad/.test(navigator.platform)) document.getElementById('shortcut').textContent = '⌘↵';
sqlEditor.addEventListener('input', (event) => {
  updateLineNumbers();
  if (!event.isComposing && event.inputType === 'insertText' && /[\w.]$/.test(event.data)) showCompletions(false);
});
sqlEditor.addEventListener('scroll', syncScroll);
sqlEditor.addEventListener('keydown', (e) => {
  if (e.isComposing) return;
  if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
    e.preventDefault();
    hideCompletions();
    if (engineReady && !busy) runEditorQuery();
  } else if (e.ctrlKey && e.key === ' ') {
    e.preventDefault();
    showCompletions(true);
  } else if (!completions.hidden && ['ArrowUp', 'ArrowDown', 'Tab', 'Enter', 'Escape'].includes(e.key) && !e.shiftKey) {
    e.preventDefault();
    if (e.key === 'Escape') hideCompletions();
    else if (e.key === 'ArrowUp' || e.key === 'ArrowDown') selectCompletion(completionIndex + (e.key === 'ArrowUp' ? -1 : 1));
    else completions.children[completionIndex].click();
  } else if (e.key === 'Escape') {
    splitter.focus();
  } else if (e.key === 'Tab' && !e.shiftKey && !sqlEditor.readOnly) {
    e.preventDefault();
    sqlEditor.setRangeText('  ', sqlEditor.selectionStart, sqlEditor.selectionEnd, 'end');
    updateLineNumbers();
  } else {
    hideCompletions();
  }
});

function loadQuery(sql) {
  sqlEditor.value = sql;
  sqlEditor.scrollTop = sqlEditor.scrollLeft = 0;
  updateLineNumbers();
}

function loadTourStep(preset) {
  loadQuery(preset.sql);
  sqlEditor.focus();
}

function findTourStep(sql) {
  const normalize = (text) => text.trimStart().replace(/[;\s]+$/, '');
  const current = normalize(sql);
  return PRESETS.find((preset) => normalize(preset.sql) === current);
}

function updateTour() {
  const current = findTourStep(sqlEditor.value);
  PRESETS.forEach((preset, index) => {
    const button = presetsListEl.children[index];
    const done = completedSteps.has(preset.id);
    const active = preset === current;
    button.classList.toggle('active', active);
    button.classList.toggle('done', done);
    button.setAttribute('aria-current', active ? 'step' : 'false');
    button.setAttribute('aria-label', `Step ${index + 1}, ${preset.label}${done ? ', completed' : ''}`);
    button.firstElementChild.innerHTML = done ? icon('check') : String(index + 1);
  });
}

function renderPresets() {
  PRESETS.forEach((preset) => {
    const button = document.createElement('button');
    button.className = 'preset-chip';
    button.title = preset.sql.split('\n')[0].slice(3);
    button.innerHTML = `<span></span>${preset.label}`;
    button.addEventListener('click', () => loadTourStep(preset));
    presetsListEl.appendChild(button);
  });
  loadQuery(sharedSql() ?? PRESETS[0].sql);
}

document.getElementById('quick-tour').addEventListener('click', () => loadTourStep(PRESETS[0]));
document.getElementById('quick-file').addEventListener('click', () => fileInput.click());
document.getElementById('quick-tpcds').addEventListener('click', () => {
  loadQuery('SELECT i_category, count(*) AS items, round(avg(i_current_price), 2) AS avg_price\nFROM tpcds.tiny.item\nWHERE i_category IS NOT NULL\nGROUP BY i_category\nORDER BY items DESC\nLIMIT 10;');
  runEditorQuery();
});
document.getElementById('quick-catalogs').addEventListener('click', () => {
  loadQuery('SHOW CATALOGS;');
  runEditorQuery();
});

// Catalog Sidebar
const collapsedCatalogs = new Set(['tpcds', 'system']);
const expandedTables = new Set();

function renderCatalogTree() {
  catalogTreeEl.innerHTML = '';
  for (const cat of catalogsData) {
    const totalTables = cat.schemas.reduce((sum, s) => sum + s.tables.length, 0);
    const group = document.createElement('div');
    group.dataset.catalog = cat.name;
    group.className = `cat-group${collapsedCatalogs.has(cat.name) ? ' collapsed' : ''}`;

    const header = document.createElement('button');
    header.className = 'cat-header';
    header.title = cat.description || cat.name;
    header.innerHTML = `
      ${icon('chevron')}${icon(cat.name === 'iceberg' ? 'ice' : 'database')}
      ${escapeHtml(cat.name)}
      <span class="cat-count">${totalTables}</span>
    `;
    header.setAttribute('aria-expanded', String(!collapsedCatalogs.has(cat.name)));
    header.addEventListener('click', () => {
      const collapsed = group.classList.toggle('collapsed');
      if (collapsed) collapsedCatalogs.add(cat.name);
      else collapsedCatalogs.delete(cat.name);
      header.setAttribute('aria-expanded', String(!collapsed));
    });
    group.appendChild(header);

    const children = document.createElement('div');
    children.className = 'cat-children';

    for (const schema of cat.schemas) {
      const sLabel = document.createElement('div');
      sLabel.className = 'schema-label';
      sLabel.innerHTML = icon('folder') + escapeHtml(schema.name);
      children.appendChild(sLabel);

      if (schema.tables.length === 0) {
        const none = document.createElement('div');
        none.className = 'no-tables';
        none.textContent = 'No tables yet';
        children.appendChild(none);
      }

      for (const tbl of schema.tables) {
        const name = tbl.name.replaceAll('"', '""');
        const prefix = `${cat.name}.${schema.name}.`;
        const fqn = `${prefix}"${name}"`;
        const item = document.createElement('div');
        item.className = 'table-item';
        const row = document.createElement('div');
        row.className = 'table-row';
        row.innerHTML = `
          <button class="table-name" title="${escapeHtml(fqn)}">${icon('table')}<span>${escapeHtml(tbl.name)}</span></button>
          <span class="table-meta">${tbl.columns?.length ? `${tbl.columns.length} cols` : ''}</span>
          <span class="table-actions">
            <button data-act="preview" title="Preview 50 rows" aria-label="Preview 50 rows">${icon('play')}</button>
            ${tbl.isIceberg ? '<button data-act="snaps" title="Inspect $snapshots">$snap</button>' : ''}
            <button data-act="insert" title="Insert table name into editor" aria-label="Insert table name">${icon('plus')}</button>
          </span>
        `;
        const tableButton = row.querySelector('.table-name');
        if (tbl.columns?.length) {
          item.classList.toggle('expanded', expandedTables.has(fqn));
          tableButton.setAttribute('aria-expanded', String(expandedTables.has(fqn)));
        }
        row.addEventListener('click', (event) => {
          const action = event.target.closest('[data-act]')?.dataset.act;
          if (!action && tbl.columns?.length) {
            const expanded = item.classList.toggle('expanded');
            if (expanded) expandedTables.add(fqn);
            else expandedTables.delete(fqn);
            tableButton.setAttribute('aria-expanded', String(expanded));
            return;
          }
          if (busy) return;
          if (narrow.matches) showSidebar(false);
          if (action === 'insert') {
            sqlEditor.setRangeText(fqn, sqlEditor.selectionStart, sqlEditor.selectionEnd, 'end');
            sqlEditor.focus();
            updateLineNumbers();
            return;
          }
          loadQuery(action === 'snaps'
            ? `SELECT snapshot_id, operation, committed_at, parent_id\nFROM ${prefix}"${name}$snapshots"\nORDER BY committed_at;`
            : `SELECT * FROM ${fqn} LIMIT 50;`);
          runEditorQuery();
        });
        item.appendChild(row);

        if (tbl.columns && tbl.columns.length > 0) {
          const colsDiv = document.createElement('div');
          colsDiv.className = 'cols-list';
          for (const col of tbl.columns) {
            const cRow = document.createElement('div');
            cRow.className = 'col-row';
            cRow.innerHTML = `<span class="col-name">${escapeHtml(col.name)}</span><span class="col-type">${escapeHtml(col.type)}</span>`;
            colsDiv.appendChild(cRow);
          }
          item.appendChild(colsDiv);
        }

        children.appendChild(item);
      }
    }

    group.appendChild(children);
    catalogTreeEl.appendChild(group);
  }
}

async function refreshCatalogTree() {
  if (!engineReady) return;
  try {
    const res = await callWorker('catalogTree');
    if (res?.ok && res.catalogs) {
      catalogsData = res.catalogs;
      renderCatalogTree();
    }
  } catch (e) {
    showToast(`Failed to refresh catalogs: ${e.message}`, true);
  }
}

// Query Execution
function setBusy(isBusy, label) {
  if (!engineReady) return;
  busy = isBusy;
  if (busy) setStatus('busy', label || 'Running query…');
  else setStatus('ready', 'Ready');
}

async function runQuery(sql) {
  clearErrorLocation();
  btnCancel.hidden = false;
  btnRun.hidden = true;
  try {
    return await callWorker('query', { sql });
  } finally {
    btnRun.hidden = false;
    btnCancel.hidden = true;
    btnCancel.disabled = false;
    btnCancel.querySelector('span').textContent = 'Cancel';
  }
}

btnCancel.addEventListener('click', async () => {
  btnCancel.disabled = true;
  btnCancel.querySelector('span').textContent = 'Canceling…';
  try {
    await callWorker('cancel');
  } catch (error) {
    showToast(`Could not cancel query. ${error.message}`, true);
  }
});

function addHistory(sql) {
  const clean = sql.trim();
  if (!clean) return;
  const idx = queryHistory.indexOf(clean);
  if (idx >= 0) queryHistory.splice(idx, 1);
  queryHistory.unshift(clean);
  if (queryHistory.length > 30) queryHistory.pop();

  historySelect.innerHTML = `<option value="">History (${queryHistory.length})</option>`;
  queryHistory.forEach((q, i) => {
    const opt = document.createElement('option');
    opt.value = String(i);
    opt.textContent = q.replace(/\s+/g, ' ').slice(0, 68);
    historySelect.appendChild(opt);
  });
}

historySelect.addEventListener('change', () => {
  const idx = Number(historySelect.value);
  if (historySelect.value && queryHistory[idx]) loadQuery(queryHistory[idx]);
  historySelect.value = '';
});

function formatDuration(ms) {
  return ms >= 1000 ? `${(ms / 1000).toFixed(2)}s` : `${ms} ms`;
}

function queryDuration(res) {
  if (res.statementCount > 1) return `${res.statementCount} statements · ${formatDuration(res.elapsedMs)}`;
  return formatDuration(res.stats?.elapsedMs ?? res.elapsedMs ?? res.wallMs ?? 0);
}

const compactNumber = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });

function formatBytes(bytes) {
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let unit = 0;
  while (bytes >= 1024 && unit < units.length - 1) {
    bytes /= 1024;
    unit++;
  }
  return `${Math.round(bytes * 10) / 10} ${units[unit]}`;
}

function executionMetrics(stats) {
  const metrics = [];
  if (stats.processedRows) {
    metrics.push(`${compactNumber.format(stats.processedRows)} ${stats.processedRows === 1 ? 'row' : 'rows'}`);
    if (stats.elapsedMs) metrics.push(`${compactNumber.format(1000 * stats.processedRows / stats.elapsedMs)}/s`);
  }
  if (stats.processedBytes) metrics.push(`${formatBytes(stats.processedBytes)} read`);
  else if (stats.writtenBytes) metrics.push(`${formatBytes(stats.writtenBytes)} written`);
  if (stats.cpuTimeMs) metrics.push(`${formatDuration(stats.cpuTimeMs)} CPU`);
  if (stats.peakMemoryBytes) metrics.push(`${formatBytes(stats.peakMemoryBytes)} peak mem`);
  else if (stats.memoryBytes) metrics.push(`${formatBytes(stats.memoryBytes)} mem`);
  return metrics.join(' · ');
}

let queryStartedAt;

function updateQueryElapsed() {
  queryElapsed.textContent = `${((performance.now() - queryStartedAt) / 1000).toFixed(1)}s`;
}

function renderQueryProgress(stats) {
  if (queryProgress.dataset.state !== stats.state) {
    queryProgress.dataset.state = stats.state;
    queryState.textContent = stats.state;
  }
  // Keep ticking between worker messages without rewinding on a delayed sample.
  queryStartedAt = Math.min(queryStartedAt, performance.now() - stats.elapsedMs);
  updateQueryElapsed();
  const total = stats.state === 'RUNNING' ? stats.totalDrivers : 0;
  queryDrivers.textContent = total ? `Drivers ${stats.completedDrivers}/${total}` : '';
  renderProgress(queryBar, stats.completedDrivers, total);
  queryMetrics.textContent = executionMetrics(stats);
  queryId.textContent = stats.queryId || '';
  queryStatement.textContent = stats.statementCount > 1 ? `Statement ${stats.statementIndex}/${stats.statementCount}` : '';
}

async function executeEditorQuery(sql) {
  queryStartedAt = performance.now();
  queryProgress.hidden = false;
  renderQueryProgress({ state: 'PLANNING', elapsedMs: 0 });
  const timer = setInterval(updateQueryElapsed, 100);
  try {
    return await runQuery(sql);
  } finally {
    clearInterval(timer);
    queryProgress.hidden = true;
    resultsMeta.classList.remove('hidden');
  }
}

function changesCatalog(sql) {
  return /(?:^|;)\s*(?:CREATE|DROP|ALTER|USE)\b/i.test(sql.replace(sqlLiteralToken, ' '));
}

function changesStorage(sql) {
  return /(?:^|;)\s*(?:CREATE|DROP|ALTER|INSERT|UPDATE|MERGE|DELETE|TRUNCATE|CALL|REFRESH|COMMENT)\b/i.test(sql.replace(sqlLiteralToken, ' '));
}

function refreshOpenStorage() {
  if (storagePanel.classList.contains('active')) refreshStorage();
}

function clearErrorLocation() {
  document.getElementById('jump-error')?.remove();
  const marker = lineNumbersEl.querySelector('.error-line');
  if (marker) marker.replaceWith(marker.textContent);
}

function errorLocation(message, sql, index = 1) {
  const match = /line\s+(\d+):(\d+)/i.exec(message);
  if (!match) return;
  // The bridge trims each statement and skips empty and comment-only statements.
  const masked = sql.replace(sqlLiteralToken, (token, comment) => (comment ? ' ' : 'x').repeat(token.length));
  let start = 0;
  for (const part of masked.split(';')) {
    if (part.trim() && --index === 0) break;
    start += part.length + 1;
  }
  const statementLine = Number(match[1]);
  const statementColumn = Number(match[2]);
  if (index || !statementLine || !statementColumn) return;
  const statement = sql.slice(start).trimStart();
  const lines = statement.split('\n');
  if (statementLine > lines.length) return;
  const leading = sql.slice(0, sql.length - statement.length);
  const line = leading.split('\n').length - 1 + statementLine;
  const column = statementColumn + (statementLine === 1 ? leading.length - leading.lastIndexOf('\n') - 1 : 0);
  const lineStart = lines.slice(0, statementLine - 1).reduce((sum, text) => sum + text.length + 1, leading.length);
  const offset = lineStart + Math.min(statementColumn - 1, lines[statementLine - 1].length);
  return { line, column, offset };
}

function showQueryError(message, sql, res = {}) {
  switchTab('results');
  resultsErrorEl.classList.remove('hidden');
  resultsErrorEl.textContent = res.failedStatementIndex
    ? `Statement ${res.failedStatementIndex}/${res.statementCount}\n${message}` : message;
  queryStatsEl.textContent = 'Query failed';
  tabResultsBadge.textContent = '!';
  if (sqlEditor.value !== sql) return;
  const location = errorLocation(message, sql, res.failedStatementIndex);
  if (!location) return;
  const { line, column, offset } = location;
  const numbers = lineNumbersEl.textContent.split('\n');
  numbers[line - 1] = `<span class="error-line">${line}</span>`;
  lineNumbersEl.innerHTML = numbers.join('\n');
  syncScroll();
  const jump = document.createElement('button');
  jump.id = 'jump-error';
  jump.className = 'btn';
  jump.textContent = `Jump to line ${line}:${column}`;
  jump.addEventListener('click', () => {
    sqlEditor.focus();
    sqlEditor.setSelectionRange(offset, offset);
    const height = parseFloat(getComputedStyle(sqlEditor).lineHeight);
    sqlEditor.scrollTop = Math.max(0, line * height - sqlEditor.clientHeight / 2);
    syncScroll();
  });
  resultsErrorEl.appendChild(jump);
}

async function runEditorQuery() {
  const source = sqlEditor.value;
  const sql = source.trim();
  if (!sql || !engineReady || busy) return null;

  const writes = changesStorage(sql);
  addHistory(sql);
  setBusy(true, 'Running query');
  if (!writes || !storagePanel.classList.contains('active')) switchTab('results');
  for (const el of [resultsEmptyEl, resultsMeta, resultsTableWrap, resultsErrorEl, gridActions, confirmation, snapshotHint]) {
    el.classList.add('hidden');
  }
  queryStatsEl.textContent = '';
  queryStatsEl.removeAttribute('title');
  tabResultsBadge.textContent = '';
  resultFilterEl.value = '';

  try {
    const res = await executeEditorQuery(sql);
    lastResult = res;
    if (res.catalog || res.schema) {
      ctxBadgeEl.textContent = `${res.catalog || 'iceberg'}.${res.schema || 'demo'}`;
    }
    if (!res.ok) {
      showQueryError(`${res.errorType ? res.errorType + ': ' : ''}${res.error || 'Query failed'}`, source, res);
      if (res.failedStatementIndex > 1 && changesCatalog(sql)) await refreshCatalogTree();
      return res;
    }
    sortState = { col: -1, asc: true };
    snapshotTable = getSnapshotTable(sql);
    const preset = findTourStep(sql);
    if (preset) {
      completedSteps.add(preset.id);
      updateTour();
    }
    if (res.columns?.length === 1 && res.columns[0] === 'Query Plan' && res.rows?.length === 1) {
      renderPlan(res.rows[0][0]);
      planStats.textContent = queryDuration(res);
      switchTab('plan');
    }

    if (res.stats) {
      const { queryId, planningMs, processedRows, cpuTimeMs } = res.stats;
      queryStatsEl.title = [
        queryId,
        processedRows && `${processedRows.toLocaleString()} ${processedRows === 1 ? 'row' : 'rows'} processed`,
        planningMs && `${formatDuration(planningMs)} planning`,
        cpuTimeMs && `${formatDuration(cpuTimeMs)} CPU`,
      ].filter(Boolean).join('\n');
    }
    renderResultTable(res);
    resultsTableWrap.scrollTo(0, 0);
    if (changesCatalog(sql)) await refreshCatalogTree();
    return res;
  } catch (error) {
    lastResult = { ok: false, error: error.message };
    showQueryError(error.message, source);
    return lastResult;
  } finally {
    setBusy(false);
    if (writes) refreshOpenStorage();
  }
}

async function runExplainQuery(mode = currentPlanMode) {
  const raw = sqlEditor.value.trim().replace(/;+\s*$/, '');
  if (!raw || !engineReady || busy) return null;
  const sql = /^\s*explain\b/i.test(raw) ? raw : `EXPLAIN (TYPE ${mode}) ${raw}`;

  setBusy(true, `Planning (${mode})…`);
  switchTab('plan');
  planStats.textContent = '';
  planOutputEl.textContent = `Computing ${mode} plan…`;

  try {
    const res = await runQuery(sql);
    if (!res.ok) {
      planOutputEl.textContent = `EXPLAIN failed:\n${res.error}`;
      return res;
    }
    const planText = res.rows?.[0]?.[0] || '(empty plan)';
    renderPlan(planText);
    planStats.textContent = queryDuration(res);
    return res;
  } catch (e) {
    planOutputEl.textContent = `EXPLAIN error:\n${e.message}`;
    return { ok: false, error: String(e) };
  } finally {
    setBusy(false);
  }
}

function renderPlan(text) {
  const escaped = escapeHtml(String(text));
  const highlighted = escaped
    .replace(/^(Fragment \d+ \[[^\]]+\])/gm, '<span class="plan-frag">$1</span>')
    .replace(/([└├]─ )([A-Za-z][A-Za-z0-9_]*)/g, '$1<span class="plan-op">$2</span>')
    .replace(/(Estimates: \{[^\n]+\})/g, '<span class="plan-est">$1</span>')
    .replace(/(dynamicFilter[A-Za-z]*\s*=\s*\{[^}]+\})/g, '<span class="plan-df">$1</span>');
  planOutputEl.innerHTML = highlighted;
}

document.querySelectorAll('.plan-mode').forEach((btn) => {
  btn.addEventListener('click', () => {
    currentPlanMode = btn.dataset.planMode;
    document.querySelectorAll('.plan-mode').forEach((b) => b.classList.toggle('active', b === btn));
    if (engineReady && !busy && sqlEditor.value.trim()) {
      runExplainQuery(currentPlanMode);
    }
  });
});

// Results Table Rendering
function isNumericType(t = '') {
  return /^(tinyint|smallint|integer|bigint|real|double|decimal)/i.test(t);
}

// Recognize the quoted metadata table used by both the tour and catalog explorer.
// Keep identifier quoting and the exact decimal snapshot ID in the generated SQL.
function getSnapshotTable(sql) {
  const match = /\bfrom\s+((?:(?:"(?:[^"]|"")*"|\w+)\s*\.\s*){0,2})"((?:[^"]|"")+)\$snapshots"/i.exec(sql);
  return match ? `${match[1]}"${match[2]}"` : null;
}

function cellText(value) {
  if (value == null) return 'NULL';
  return typeof value === 'object' ? JSON.stringify(value) : String(value);
}

function renderResultTable(res) {
  if (!res.columns?.length) {
    queryStatsEl.textContent = queryDuration(res);
    confirmation.classList.remove('hidden');
    confirmation.querySelector('span').textContent = `${res.updateType || 'Statement'} completed successfully.`;
    tabResultsBadge.textContent = 'OK';
    return;
  }

  resultsTableWrap.classList.remove('hidden');
  gridActions.classList.remove('hidden');
  const filterText = resultFilterEl.value.trim().toLowerCase();
  let rows = res.rows || [];
  if (filterText) {
    rows = rows.filter((row) => row.some((cell) => cellText(cell).toLowerCase().includes(filterText)));
  }

  if (sortState.col >= 0) {
    const index = sortState.col;
    const type = res.types?.[index];
    const dir = sortState.asc ? 1 : -1;
    rows = [...rows].sort((a, b) => {
      const left = a[index];
      const right = b[index];
      if (left == null) return right == null ? 0 : 1;
      if (right == null) return -1;
      if (type === 'bigint') return Number(BigInt(left) - BigInt(right)) * dir;
      if (isNumericType(type)) return (Number(left) - Number(right)) * dir;
      return cellText(left).localeCompare(cellText(right)) * dir;
    });
  }

  const displayLimit = Math.min(rows.length, 1000);
  const count = filterText || rows.length > displayLimit ? `${displayLimit} of ${res.rowCount}` : res.rowCount;
  queryStatsEl.textContent = `${count} row${res.rowCount === 1 ? '' : 's'} · ${queryDuration(res)}`;
  tabResultsBadge.textContent = String(rows.length);
  const snapshotIndex = snapshotTable ? res.columns.findIndex((name) => name.toLowerCase() === 'snapshot_id') : -1;
  const timeTravel = snapshotIndex >= 0 && rows.some((row) => /^\d+$/.test(row[snapshotIndex]));
  snapshotHint.classList.toggle('hidden', !timeTravel);

  let html = '<thead><tr><th class="row-idx">#</th>';
  if (timeTravel) html += '<th>Time travel</th>';
  res.columns.forEach((col, i) => {
    const sort = sortState.col === i ? (sortState.asc ? 'ascending' : 'descending') : 'none';
    const type = res.types?.[i] || '';
    html += `<th data-col-idx="${i}" aria-sort="${sort}"><button>
      ${escapeHtml(col)}<span class="th-type">${escapeHtml(type)}</span>${icon('chevron')}
    </button></th>`;
  });
  html += '</tr></thead><tbody>';

  for (let r = 0; r < displayLimit; r++) {
    const row = rows[r];
    html += `<tr><td class="row-idx">${r + 1}</td>`;
    if (timeTravel) {
      const id = row[snapshotIndex];
      const action = /^\d+$/.test(id)
        ? `<button class="btn" data-version="${id}" title="Run FOR VERSION AS OF ${id}">${icon('history')}Query version</button>`
        : '';
      html += `<td>${action}</td>`;
    }
    for (let c = 0; c < res.columns.length; c++) {
      const value = row[c];
      const type = res.types?.[c];
      const display = escapeHtml(cellText(value));
      let kind = '';
      if (value == null) kind = 'null-val';
      else if (typeof value === 'object' || type === 'json') kind = 'json';
      else if (isNumericType(type)) kind = 'num';
      else if (type === 'boolean') kind = value ? 'bool-true' : 'bool-false';
      html += `<td class="value ${kind}" tabindex="${r === 0 && c === 0 ? 0 : -1}" title="Click to copy · ${display}">${display}</td>`;
    }
    html += '</tr>';
  }
  if (!rows.length) {
    html += `<tr><td colspan="${res.columns.length + 1}" class="no-rows">${filterText ? 'No rows match this filter.' : 'Query succeeded. No rows returned.'}</td></tr>`;
  }
  resultsTableEl.innerHTML = html + '</tbody>';
}

async function copyText(text, message) {
  try {
    await navigator.clipboard.writeText(text);
    showToast(message);
  } catch {
    showToast('Clipboard unavailable. Allow clipboard access and try again.', true);
  }
}

resultsTableEl.addEventListener('click', (event) => {
  const header = event.target.closest('th[data-col-idx]');
  const version = event.target.closest('[data-version]');
  const cell = event.target.closest('.value');
  if (header) {
    const col = Number(header.dataset.colIdx);
    sortState = { col, asc: sortState.col !== col || !sortState.asc };
    renderResultTable(lastResult);
    resultsTableEl.querySelector(`th[data-col-idx="${col}"] button`).focus({ preventScroll: true });
  } else if (version && !busy) {
    loadQuery(`SELECT *\nFROM ${snapshotTable} FOR VERSION AS OF ${version.dataset.version}\nLIMIT 50;`);
    runEditorQuery();
  } else if (cell && !window.getSelection().toString()) {
    copyText(cell.textContent, 'Cell copied');
  }
});

resultsTableEl.addEventListener('keydown', (event) => {
  const cell = event.target.closest('.value');
  if (!cell) return;
  const row = cell.parentElement;
  const next = {
    ArrowUp: row.previousElementSibling?.cells[cell.cellIndex],
    ArrowDown: row.nextElementSibling?.cells[cell.cellIndex],
    ArrowLeft: cell.previousElementSibling,
    ArrowRight: cell.nextElementSibling,
  }[event.key];
  if (next?.matches('.value')) {
    event.preventDefault();
    cell.tabIndex = -1;
    next.tabIndex = 0;
    next.focus();
  } else if (event.key === 'Enter' || event.key === ' ') {
    event.preventDefault();
    copyText(cell.textContent, 'Cell copied');
  }
});

resultFilterEl.addEventListener('input', () => {
  if (lastResult?.ok) renderResultTable(lastResult);
});

// Export CSV / Copy JSON
btnExportCsv.addEventListener('click', () => {
  if (!lastResult?.columns) return;
  const csvCell = (v) => {
    if (v == null) return '';
    const s = typeof v === 'object' ? JSON.stringify(v) : String(v);
    return /[",\r\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
  };
  const lines = [
    lastResult.columns.map(csvCell).join(','),
    ...(lastResult.rows || []).map((r) => r.map(csvCell).join(',')),
  ];
  downloadFile(`trino-result-${Date.now()}.csv`, lines.join('\n'), 'text/csv;charset=utf-8');
});

function downloadFile(name, contents, type) {
  const blob = new Blob([contents], { type });
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}

btnCopyJson.addEventListener('click', async () => {
  if (!lastResult?.columns) return;
  const objs = (lastResult.rows || []).map((r) => {
    const o = Object.create(null);
    lastResult.columns.forEach((c, i) => { o[c] = r[i]; });
    return o;
  });
  await copyText(JSON.stringify(objs, null, 2), `Copied ${objs.length} rows as JSON`);
});

// Client-side CSV/TSV/JSON/NDJSON parser -> Apache Iceberg Parquet Table importer
function sanitizeIdentifier(rawName) {
  const base = String(rawName || 'imported_table')
    .replace(/\.[^.]+$/, '')
    .toLowerCase()
    .replace(/[^a-z0-9_]+/g, '_')
    .replace(/^_+|_+$/g, '');
  return /^[a-z_]/.test(base) ? base : `t_${base || 'data'}`;
}

function parseDelimited(text, delimiter) {
  const rows = [];
  let row = [];
  let cur = '';
  let inQuotes = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (inQuotes) {
      if (ch === '"' && text[i + 1] === '"') {
        cur += '"';
        i++;
      } else if (ch === '"') {
        inQuotes = false;
      } else {
        cur += ch;
      }
    } else if (ch === '"') {
      inQuotes = true;
    } else if (ch === delimiter) {
      row.push(cur);
      cur = '';
    } else if (ch === '\n') {
      row.push(cur.replace(/\r$/, ''));
      if (row.some((cell) => cell !== '')) rows.push(row);
      row = [];
      cur = '';
    } else {
      cur += ch;
    }
  }
  row.push(cur.replace(/\r$/, ''));
  if (row.some((cell) => cell !== '')) rows.push(row);
  if (rows.length === 0) throw new Error('File is empty');
  const headers = rows[0].map((h, i) => sanitizeIdentifier(h || `col_${i + 1}`));
  const data = rows.slice(1).map((r) => headers.map((_, i) => (i < r.length && r[i] !== '' ? r[i] : null)));
  return { headers, data };
}

function parseStructuredFile(name, text) {
  const lower = name.toLowerCase();
  const trimmed = text.trim();
  if (lower.endsWith('.json') || (!lower.endsWith('.csv') && !lower.endsWith('.tsv') && trimmed.startsWith('['))) {
    const parsed = JSON.parse(trimmed);
    const arr = Array.isArray(parsed) ? parsed : [parsed];
    if (arr.length === 0) throw new Error('JSON array is empty');
    const keys = Array.from(new Set(arr.flatMap((o) => (o && typeof o === 'object' ? Object.keys(o) : []))));
    const headers = keys.map((k, i) => sanitizeIdentifier(k || `col_${i + 1}`));
    const data = arr.map((o) => keys.map((k) => (o && k in o ? o[k] : null)));
    return { format: 'JSON', headers, data };
  }
  if (lower.endsWith('.ndjson') || lower.endsWith('.jsonl') || trimmed.startsWith('{')) {
    const lines = trimmed.split(/\r?\n/).filter((l) => l.trim().length > 0);
    const arr = lines.map((l) => JSON.parse(l));
    const keys = Array.from(new Set(arr.flatMap((o) => (o && typeof o === 'object' ? Object.keys(o) : []))));
    const headers = keys.map((k, i) => sanitizeIdentifier(k || `col_${i + 1}`));
    const data = arr.map((o) => keys.map((k) => (o && k in o ? o[k] : null)));
    return { format: 'NDJSON', headers, data };
  }
  const delimiter = lower.endsWith('.tsv') ? '\t' : ',';
  const { headers, data } = parseDelimited(text, delimiter);
  return { format: delimiter === '\t' ? 'TSV' : 'CSV', headers, data };
}

function inferColumnTypes(headers, data) {
  return headers.map((_, colIdx) => {
    let seen = false;
    let allBool = true;
    let allInt = true;
    let allNum = true;
    for (const row of data) {
      const v = row[colIdx];
      if (v === null || v === undefined || v === '') continue;
      seen = true;
      const s = String(v).trim();
      if (typeof v !== 'boolean' && s.toLowerCase() !== 'true' && s.toLowerCase() !== 'false') allBool = false;
      if (!/^-?\d+$/.test(s)) allInt = false;
      if (!/^-?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/.test(s)) allNum = false;
    }
    if (!seen) return 'VARCHAR';
    if (allBool) return 'BOOLEAN';
    if (allInt) return 'BIGINT';
    if (allNum) return 'DOUBLE';
    return 'VARCHAR';
  });
}

function sqlLiteral(val, type) {
  if (val === null || val === undefined || val === '') return 'NULL';
  if (type === 'BOOLEAN') return String(val).toLowerCase() === 'true' ? 'TRUE' : 'FALSE';
  if (type === 'BIGINT') return `BIGINT '${String(val).trim()}'`;
  if (type === 'DOUBLE') return `DOUBLE '${String(val).trim()}'`;
  const str = typeof val === 'object' ? JSON.stringify(val) : String(val);
  return `'${str.replace(/'/g, "''")}'`;
}

async function importIntoIceberg(fileName, content, explicitTableName) {
  const { format, headers, data } = parseStructuredFile(fileName, content);
  const tableName = sanitizeIdentifier(explicitTableName || fileName);
  const types = inferColumnTypes(headers, data);
  const colDefs = headers.map((h, i) => `"${h}" ${types[i]}`).join(', ');
  const fqn = `iceberg.demo."${tableName}"`;

  const dropRes = await runQuery(`DROP TABLE IF EXISTS ${fqn}`);
  if (!dropRes.ok) throw new Error(dropRes.error);

  const createRes = await runQuery(`CREATE TABLE ${fqn} (${colDefs}) WITH (format = 'PARQUET')`);
  if (!createRes.ok) throw new Error(createRes.error);

  const batchSize = 200;
  for (let i = 0; i < data.length; i += batchSize) {
    const slice = data.slice(i, i + batchSize);
    const valuesSql = slice
      .map((row) => '(' + headers.map((_, c) => sqlLiteral(row[c], types[c])).join(', ') + ')')
      .join(', ');
    const insRes = await runQuery(`INSERT INTO ${fqn} VALUES ${valuesSql}`);
    if (!insRes.ok) throw new Error(insRes.error);
  }
  return { fullName: fqn, format, rowCount: data.length };
}

async function handleFiles(fileList) {
  if (!engineReady || busy) {
    showToast(dropzone.title, true);
    return;
  }
  for (const file of fileList) {
    try {
      setBusy(true, `Importing ${file.name}`);
      const content = await file.text();
      const res = await importIntoIceberg(file.name, content);
      showToast(`Created Iceberg Parquet table ${res.fullName} (${res.format}, ${res.rowCount} rows)`);
      await refreshCatalogTree();
      loadQuery(`SELECT * FROM ${res.fullName} LIMIT 50;`);
    } catch (e) {
      showToast(`Error importing ${file.name}: ${e.message}`, true);
    } finally {
      setBusy(false);
      refreshOpenStorage();
    }
  }
}

btnUploadTop.addEventListener('click', () => fileInput.click());
dropzone.addEventListener('click', () => fileInput.click());
fileInput.addEventListener('change', () => {
  if (fileInput.files?.length) {
    handleFiles([...fileInput.files]);
    fileInput.value = '';
  }
});

let dragDepth = 0;
window.addEventListener('dragenter', (e) => {
  if (!e.dataTransfer.types.includes('Files')) return;
  e.preventDefault();
  if (dropzone.disabled) return;
  dragDepth++;
  dragOverlay.classList.remove('hidden');
});
window.addEventListener('dragover', (e) => {
  e.preventDefault();
  if (dropzone.disabled && e.dataTransfer?.types.includes('Files')) e.dataTransfer.dropEffect = 'none';
});
window.addEventListener('dragleave', (e) => {
  e.preventDefault();
  dragDepth--;
  if (dragDepth <= 0) {
    dragDepth = 0;
    dragOverlay.classList.add('hidden');
  }
});
window.addEventListener('drop', (e) => {
  e.preventDefault();
  dragDepth = 0;
  dragOverlay.classList.add('hidden');
  if (e.dataTransfer?.files?.length) {
    handleFiles(e.dataTransfer.files);
  }
});

// Load URL modal
btnLoadUrl.addEventListener('click', () => urlModal.showModal());
btnUrlCancel.addEventListener('click', () => urlModal.close());
urlModal.addEventListener('click', (event) => {
  if (event.target === urlModal) urlModal.close();
});
document.getElementById('url-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  const url = urlInput.value.trim();
  const name = urlTableInput.value.trim();
  if (!url || !engineReady || busy) return;
  urlModal.close();
  setBusy(true, 'Fetching URL into Iceberg…');
  try {
    const resp = await fetch(url);
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const content = await resp.text();
    const fileName = new URL(url).pathname.split('/').pop() || 'remote_table.csv';
    const res = await importIntoIceberg(fileName, content, name || undefined);
    showToast(`Created Iceberg Parquet table ${res.fullName} (${res.format}, ${res.rowCount} rows)`);
    await refreshCatalogTree();
    loadQuery(`SELECT * FROM ${res.fullName} LIMIT 50;`);
  } catch (e) {
    showToast(`URL import failed: ${e.message}`, true);
  } finally {
    setBusy(false);
    refreshOpenStorage();
  }
});

// DuckDB-style SQL Shell REPL
function appendShellLine(text, kind = 'table') {
  const div = document.createElement('div');
  div.className = `shell-entry-${kind}`;
  div.textContent = text;
  shellOutputEl.appendChild(div);
  shellOutputEl.scrollTop = shellOutputEl.scrollHeight;
}

function formatAsciiTable(columns, rows) {
  const maxRows = 40;
  const shown = rows.slice(0, maxRows);
  const widths = columns.map((c, i) => {
    let w = c.length;
    for (const r of shown) {
      const len = String(r[i] ?? 'NULL').length;
      if (len > w) w = len;
    }
    return Math.min(w, 42);
  });
  const pad = (s, w) => {
    const str = String(s);
    return str.length > w ? str.slice(0, w - 1) + '…' : str.padEnd(w);
  };
  const sep = (l, m, r) => l + widths.map((w) => '─'.repeat(w + 2)).join(m) + r;
  const lines = [
    sep('┌', '┬', '┐'),
    '│ ' + columns.map((c, i) => pad(c, widths[i])).join(' │ ') + ' │',
    sep('├', '┼', '┤'),
    ...shown.map((row) => '│ ' + columns.map((_, i) => pad(row[i] ?? 'NULL', widths[i])).join(' │ ') + ' │'),
    sep('└', '┴', '┘'),
  ];
  if (rows.length > maxRows) {
    lines.push(`(${rows.length} rows total, showing first ${maxRows})`);
  }
  return lines.join('\n');
}

shellForm.addEventListener('submit', async (e) => {
  e.preventDefault();
  const cmd = shellInput.value.trim();
  if (!cmd || !engineReady || busy) return;
  shellInput.value = '';
  shellHistory.unshift(cmd);
  shellHistIdx = -1;
  appendShellLine(`trino> ${cmd}`, 'cmd');

  if (cmd === '.clear') {
    shellOutputEl.innerHTML = '';
    return;
  }
  if (cmd === '.help') {
    appendShellLine(
      'Dot-commands:\n' +
      '  .catalogs            List loaded Trino catalogs\n' +
      '  .tables              List tables across iceberg, tpcds and memory\n' +
      '  .snapshots <table>   Show Iceberg snapshot history for iceberg.demo.<table>\n' +
      '  .clear               Clear shell output\n' +
      'Or run any standard Trino SQL or Iceberg DDL/DML statement.',
      'info'
    );
    return;
  }
  if (cmd === '.catalogs') {
    appendShellLine(formatAsciiTable(['catalog', 'description'], catalogsData.map((c) => [c.name, c.description || ''])), 'table');
    return;
  }
  if (cmd === '.tables') {
    const rows = [];
    for (const c of catalogsData) {
      if (c.name === 'system') continue;
      for (const s of c.schemas) {
        for (const t of s.tables) rows.push([c.name, s.name, t.name]);
      }
    }
    appendShellLine(formatAsciiTable(['catalog', 'schema', 'table'], rows), 'table');
    return;
  }

  let sqlToRun = cmd;
  const snapMatch = /^\.snapshots\s+([A-Za-z0-9_".]+)$/.exec(cmd);
  if (snapMatch) {
    const tbl = snapMatch[1].replace(/"/g, '');
    sqlToRun = `SELECT snapshot_id, operation, committed_at FROM iceberg.demo."${tbl}$snapshots" ORDER BY committed_at`;
  }

  setBusy(true, 'Running shell SQL…');
  try {
    const res = await runQuery(sqlToRun);
    if (res.catalog && res.schema) ctxBadgeEl.textContent = `${res.catalog}.${res.schema}`;
    if (!res.ok) {
      appendShellLine(`Error: ${res.error}\n`, 'err');
    } else if (res.columns?.length) {
      appendShellLine(formatAsciiTable(res.columns, res.rows || []), 'table');
      appendShellLine(`(${res.rowCount} rows in ${res.elapsedMs} ms)\n`, 'info');
    } else {
      appendShellLine(`${res.updateType || 'OK'} (${res.elapsedMs} ms)\n`, 'info');
    }
    if ((res.ok || res.failedStatementIndex > 1) && changesCatalog(sqlToRun)) await refreshCatalogTree();
  } catch (err) {
    appendShellLine(`Error: ${err.message}\n`, 'err');
  } finally {
    setBusy(false);
    if (changesStorage(sqlToRun)) refreshOpenStorage();
    if (document.getElementById('panel-shell').classList.contains('active')) shellInput.focus();
  }
});

shellInput.addEventListener('keydown', (e) => {
  if (e.key === 'ArrowUp' && shellHistory.length > 0) {
    e.preventDefault();
    shellHistIdx = Math.min(shellHistIdx + 1, shellHistory.length - 1);
    shellInput.value = shellHistory[shellHistIdx];
  } else if (e.key === 'ArrowDown') {
    e.preventDefault();
    shellHistIdx = Math.max(shellHistIdx - 1, -1);
    shellInput.value = shellHistIdx >= 0 ? shellHistory[shellHistIdx] : '';
  }
});

// Wire toolbar buttons
function sharedSql() {
  const encoded = new URLSearchParams(window.location.hash.slice(1)).get('sql') ??
    new URLSearchParams(window.location.search).get('sql');
  if (encoded === null) return;
  try {
    const bytes = atob(encoded.replaceAll('-', '+').replaceAll('_', '/'));
    return new TextDecoder('utf-8', { fatal: true }).decode(Uint8Array.from(bytes, (char) => char.charCodeAt(0)));
  } catch {
    showToast('Could not decode the shared SQL link.', true);
  }
}

document.getElementById('btn-share').addEventListener('click', () => {
  try {
    let binary = '';
    for (const byte of new TextEncoder().encode(sqlEditor.value)) binary += String.fromCharCode(byte);
    const url = new URL(window.location.href);
    url.searchParams.delete('sql');
    url.hash = 'sql=' + btoa(binary).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '');
    history.replaceState(history.state, '', url);
    copyText(url.href, 'SQL link copied');
  } catch (error) {
    showToast(`Could not share SQL. ${error.message}`, true);
  }
});

btnFormat.addEventListener('click', async () => {
  const sql = sqlEditor.value;
  if (!engineReady || busy || !sql.trim()) return;
  setBusy(true, 'Formatting SQL…');
  try {
    const res = await callWorker('format', { sql });
    if (!res.ok) throw new Error(res.error);
    if (sqlEditor.value !== sql) return;
    loadQuery(res.sql);
    sqlEditor.focus();
  } catch (error) {
    showToast(`Could not format SQL. ${error.message}`, true);
  } finally {
    setBusy(false);
  }
});

btnRun.addEventListener('click', () => runEditorQuery());
btnExplain.addEventListener('click', () => runExplainQuery(currentPlanMode));
btnClear.addEventListener('click', () => {
  loadQuery('');
  sqlEditor.focus();
});
btnRefreshCatalogs.addEventListener('click', refreshCatalogTree);
btnClearLogs.addEventListener('click', () => {
  logsOutputEl.textContent = '';
  logLineCount = 0;
  tabLogsBadge.textContent = '0';
});

function escapeHtml(s) {
  return String(s)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

// Init
renderPresets();
setStatus('booting', 'Starting Trino…');
if (window.crossOriginIsolated || typeof SharedArrayBuffer !== 'undefined') {
  bootStartedAt = performance.now();
  bootProgress.hidden = false;
  bootTimerId = setInterval(updateBootElapsed, 100);
  callWorker('boot', { poolSize: 48, chunkSize: 65536 }).catch((e) => {
    if (app.dataset.engine !== 'error') showBootError(e.message);
  });
} else {
  setEmptyTitle('Enabling Cross-Origin Isolation…');
  document.getElementById('empty-subtitle').textContent =
    'Registering the local COOP/COEP service worker for WebAssembly threads and reloading once…';
}
