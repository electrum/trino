// trino-worker.js -- Dedicated Web Worker booting OpenJDK 25 Zero Wasm +
// Trino EmbeddedJsonBridge with parallel async prefetch into MEMFS (eliminating
// serial synchronous-XHR WAN/ServiceWorker stalls, especially on Safari) and
// ring-buffer stdin IPC + live Trino CLI-style query progress streaming.

'use strict';

const workerBase = new URL('./', self.location.href);
importScripts(new URL('dist/openjdk25.js', workerBase).href);
try {
  importScripts(new URL('zstd-dec.js', workerBase).href);
} catch (_) {
  // Optional when serving uncompressed assets via local server.mjs
}

const FRAME_PREFIX = '@@TRINO_JSON@@';
const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: false });

let mod = null;
let bootStartMs = 0;
let readySent = false;
let internalSeq = 1;
let activeUserBridgeId = null;
const pendingBridge = new Map();

const netStats = {
  bytesFetched: 0,
  bytesCached: 0,
  totalBytes: 0,
  unpackedBytes: 0,
  requests: 0,
  fromCache: false,
};

async function openRuntimeCache(version) {
  if (!version || typeof caches === 'undefined') return null;
  try {
    const cacheName = `trino-wasm-runtime-${version}`;
    const keys = await caches.keys();
    for (const k of keys) {
      if (k.startsWith('trino-wasm-runtime-') && k !== cacheName) {
        caches.delete(k).catch(() => {});
      }
    }
    return await caches.open(cacheName);
  } catch {
    return null;
  }
}

function mkdirp(FS, dir) {
  const parts = dir.split('/').filter(Boolean);
  let cur = '';
  for (const part of parts) {
    cur += '/' + part;
    try {
      FS.mkdir(cur);
    } catch (err) {
      if (err && err.errno !== 20 && err.code !== 'EEXIST') {
        throw err;
      }
    }
  }
}

async function fetchJson(relPath, optional = false) {
  const url = new URL(relPath, workerBase).href;
  const res = await fetch(url, { cache: 'no-cache' });
  if (optional && res.status === 404) {
    return null;
  }
  if (!res.ok) {
    throw new Error(`Failed to fetch ${relPath}: HTTP ${res.status}`);
  }
  return res.json();
}

async function fetchBinaryWithProgress(url, expectedWireSize, onChunk, cache, alreadyEncoded = false) {
  if (cache) {
    try {
      const cached = await cache.match(url);
      if (cached && cached.ok) {
        const buf = new Uint8Array(await cached.arrayBuffer());
        const wireLen = Number(cached.headers.get('x-wire-size')) || buf.byteLength;
        netStats.bytesFetched += wireLen;
        netStats.bytesCached += wireLen;
        netStats.fromCache = true;
        onChunk();
        return buf;
      }
    } catch (_) {
      // fall through to network fetch
    }
  }
  netStats.requests++;
  const res = await fetch(url);
  if (!res.ok) {
    throw new Error(`Failed to fetch ${url}: HTTP ${res.status}`);
  }
  const measureWireBytes = (rawLen) => {
    if (alreadyEncoded) {
      return rawLen;
    }
    try {
      const entries = performance.getEntriesByName(url);
      const last = entries && entries.length > 0 ? entries[entries.length - 1] : null;
      if (last) {
        if (last.encodedBodySize > 0) return last.encodedBodySize;
        if (last.transferSize > 0) return last.transferSize;
      }
    } catch (_) {}
    return expectedWireSize > 0 ? Math.min(expectedWireSize, rawLen) : rawLen;
  };
  const storeInCache = (bytes, wireLen) => {
    if (!cache) return;
    try {
      const headers = new Headers();
      headers.set('Content-Type', res.headers.get('content-type') || 'application/octet-stream');
      headers.set('Content-Length', String(bytes.byteLength));
      if (wireLen > 0) {
        headers.set('X-Wire-Size', String(wireLen));
      }
      cache.put(url, new Response(bytes, { status: 200, headers })).catch(() => {});
    } catch (_) {}
  };
  if (!res.body || typeof res.body.getReader !== 'function') {
    const buf = new Uint8Array(await res.arrayBuffer());
    const wireLen = measureWireBytes(buf.byteLength);
    netStats.bytesFetched += wireLen;
    storeInCache(buf, wireLen);
    onChunk();
    return buf;
  }
  const contentLen = Number(res.headers.get('content-length')) || 0;
  const serverEncoded = Boolean(res.headers.get('content-encoding')) && !alreadyEncoded;
  const reader = res.body.getReader();
  const chunks = [];
  let decodedTotal = 0;
  let streamedAdded = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    decodedTotal += value.byteLength;
    if (!serverEncoded) {
      netStats.bytesFetched += value.byteLength;
      streamedAdded += value.byteLength;
      onChunk();
    }
  }
  let merged;
  if (chunks.length === 1) {
    merged = chunks[0];
  } else {
    merged = new Uint8Array(decodedTotal);
    let pos = 0;
    for (const chunk of chunks) {
      merged.set(chunk, pos);
      pos += chunk.byteLength;
    }
  }
  const actualWire = serverEncoded ? measureWireBytes(merged.byteLength) : (contentLen > 0 && alreadyEncoded ? contentLen : merged.byteLength);
  if (actualWire !== streamedAdded) {
    netStats.bytesFetched += (actualWire - streamedAdded);
    onChunk();
  }
  storeInCache(merged, actualWire);
  return merged;
}

function createSerializedZstdDecompressor(zstdPromise) {
  let chain = Promise.resolve();
  return function decompressZstd(compressedBytes) {
    const job = chain.then(async () => {
      const z = await zstdPromise;
      const srcLen = compressedBytes.byteLength;
      const srcPtr = z._malloc(srcLen);
      let dstPtr = 0;
      try {
        z.HEAPU8.set(compressedBytes, srcPtr);
        const frameSize = Number(z._ZSTD_getFrameContentSize(srcPtr, srcLen));
        if (!Number.isFinite(frameSize) || frameSize <= 0) {
          throw new Error(`Invalid zstd frame content size: ${frameSize}`);
        }
        dstPtr = z._malloc(frameSize);
        if (!dstPtr) {
          throw new Error(`zstd decoder out of memory allocating ${frameSize} bytes`);
        }
        const rc = z._ZSTD_decompress(dstPtr, frameSize, srcPtr, srcLen);
        if (z._ZSTD_isError(rc)) {
          throw new Error(`zstd decompression failed (code ${rc})`);
        }
        return z.HEAPU8.slice(dstPtr, dstPtr + rc);
      } finally {
        if (dstPtr) z._free(dstPtr);
        if (srcPtr) z._free(srcPtr);
      }
    });
    chain = job.catch(() => {});
    return job;
  };
}

async function prefetchManifestFiles(manifest, mountRoot, concurrency = 6, onProgress, cache = null, decompressZstd = null) {
  const entries = Object.entries((manifest && manifest.files) || {});
  const results = new Array(entries.length);
  let cursor = 0;

  async function workerLoop() {
    while (true) {
      const idx = cursor++;
      if (idx >= entries.length) return;
      const [relPath, meta] = entries[idx];
      const rawUrl = meta.url || relPath;
      const url = new URL(rawUrl.replace(/^\/+/, ''), workerBase).href;
      const isZstd = meta.encoding === 'zstd' || rawUrl.endsWith('.zst');
      const wireExpected = Number(meta.wireSize || meta.size) || 0;
      let data = await fetchBinaryWithProgress(url, wireExpected, onProgress, cache, isZstd);
      if (isZstd) {
        if (!decompressZstd) {
          throw new Error(`Received zstd-compressed asset ${rawUrl} but zstd decoder is unavailable`);
        }
        data = await decompressZstd(data);
      }
      results[idx] = { destPath: `${mountRoot}/${relPath}`, data };
    }
  }

  const workers = [];
  const count = Math.min(concurrency, Math.max(1, entries.length));
  for (let i = 0; i < count; i++) {
    workers.push(workerLoop());
  }
  await Promise.all(workers);
  return results;
}

function writeFilesToMemfs(FS, files) {
  for (const { destPath, data } of files) {
    const slash = destPath.lastIndexOf('/');
    if (slash > 0) {
      mkdirp(FS, destPath.slice(0, slash));
    }
    FS.writeFile(destPath, data);
  }
}

function writeStdinLine(module, line) {
  const data = encoder.encode(line + '\n');
  const ptr = module._malloc(data.length);
  try {
    module.HEAPU8.set(data, ptr);
    let written = 0;
    while (written < data.length) {
      const n = module._jvm_stdin_write(ptr + written, data.length - written);
      if (n <= 0) {
        break;
      }
      written += n;
    }
  } finally {
    module._free(ptr);
  }
}

function runBridgeRequest(req, internal = false) {
  if (!mod || !readySent) {
    return Promise.reject(new Error('Trino engine is not ready yet'));
  }
  const id = `${internal ? 'internal' : 'w'}-${internalSeq++}`;
  if (!internal && req.type === 'query') {
    activeUserBridgeId = id;
  }
  return new Promise((resolve) => {
    pendingBridge.set(id, (payload) => {
      if (activeUserBridgeId === id) {
        activeUserBridgeId = null;
      }
      resolve(payload);
    });
    writeStdinLine(mod, JSON.stringify({ ...req, id }));
  });
}

function runBridgeQuery(sql, internal = false) {
  return runBridgeRequest({ type: 'query', sql }, internal);
}

function cancelActiveQuery() {
  if (!mod || !readySent || !activeUserBridgeId) {
    return { ok: true, signaled: false };
  }
  writeStdinLine(mod, JSON.stringify({ id: activeUserBridgeId, type: 'cancel' }));
  return { ok: true, signaled: true, id: activeUserBridgeId };
}

const TPCDS_TINY_SCHEMA = {
  "call_center": [["cc_call_center_sk","integer"],["cc_call_center_id","char(16)"],["cc_rec_start_date","date"],["cc_rec_end_date","date"],["cc_closed_date_sk","integer"],["cc_open_date_sk","integer"],["cc_name","varchar(50)"],["cc_class","varchar(50)"],["cc_employees","integer"],["cc_sq_ft","integer"],["cc_hours","char(20)"],["cc_manager","varchar(40)"],["cc_mkt_id","integer"],["cc_mkt_class","char(50)"],["cc_mkt_desc","varchar(100)"],["cc_market_manager","varchar(40)"],["cc_division","integer"],["cc_division_name","varchar(50)"],["cc_company","integer"],["cc_company_name","char(50)"],["cc_street_number","char(10)"],["cc_street_name","varchar(60)"],["cc_street_type","char(15)"],["cc_suite_number","char(10)"],["cc_city","varchar(60)"],["cc_county","varchar(30)"],["cc_state","char(2)"],["cc_zip","char(10)"],["cc_country","varchar(20)"],["cc_gmt_offset","decimal(5,2)"],["cc_tax_percentage","decimal(5,2)"]],
  "catalog_page": [["cp_catalog_page_sk","integer"],["cp_catalog_page_id","char(16)"],["cp_start_date_sk","integer"],["cp_end_date_sk","integer"],["cp_department","varchar(50)"],["cp_catalog_number","integer"],["cp_catalog_page_number","integer"],["cp_description","varchar(100)"],["cp_type","varchar(100)"]],
  "catalog_returns": [["cr_returned_date_sk","integer"],["cr_returned_time_sk","integer"],["cr_item_sk","integer"],["cr_refunded_customer_sk","integer"],["cr_refunded_cdemo_sk","integer"],["cr_refunded_hdemo_sk","integer"],["cr_refunded_addr_sk","integer"],["cr_returning_customer_sk","integer"],["cr_returning_cdemo_sk","integer"],["cr_returning_hdemo_sk","integer"],["cr_returning_addr_sk","integer"],["cr_call_center_sk","integer"],["cr_catalog_page_sk","integer"],["cr_ship_mode_sk","integer"],["cr_warehouse_sk","integer"],["cr_reason_sk","integer"],["cr_order_number","integer"],["cr_return_quantity","integer"],["cr_return_amount","decimal(7,2)"],["cr_return_tax","decimal(7,2)"],["cr_return_amt_inc_tax","decimal(7,2)"],["cr_fee","decimal(7,2)"],["cr_return_ship_cost","decimal(7,2)"],["cr_refunded_cash","decimal(7,2)"],["cr_reversed_charge","decimal(7,2)"],["cr_store_credit","decimal(7,2)"],["cr_net_loss","decimal(7,2)"]],
  "catalog_sales": [["cs_sold_date_sk","integer"],["cs_sold_time_sk","integer"],["cs_ship_date_sk","integer"],["cs_bill_customer_sk","integer"],["cs_bill_cdemo_sk","integer"],["cs_bill_hdemo_sk","integer"],["cs_bill_addr_sk","integer"],["cs_ship_customer_sk","integer"],["cs_ship_cdemo_sk","integer"],["cs_ship_hdemo_sk","integer"],["cs_ship_addr_sk","integer"],["cs_call_center_sk","integer"],["cs_catalog_page_sk","integer"],["cs_ship_mode_sk","integer"],["cs_warehouse_sk","integer"],["cs_item_sk","integer"],["cs_promo_sk","integer"],["cs_order_number","integer"],["cs_quantity","integer"],["cs_wholesale_cost","decimal(7,2)"],["cs_list_price","decimal(7,2)"],["cs_sales_price","decimal(7,2)"],["cs_ext_discount_amt","decimal(7,2)"],["cs_ext_sales_price","decimal(7,2)"],["cs_ext_wholesale_cost","decimal(7,2)"],["cs_ext_list_price","decimal(7,2)"],["cs_ext_tax","decimal(7,2)"],["cs_coupon_amt","decimal(7,2)"],["cs_ext_ship_cost","decimal(7,2)"],["cs_net_paid","decimal(7,2)"],["cs_net_paid_inc_tax","decimal(7,2)"],["cs_net_paid_inc_ship","decimal(7,2)"],["cs_net_paid_inc_ship_tax","decimal(7,2)"],["cs_net_profit","decimal(7,2)"]],
  "customer": [["c_customer_sk","integer"],["c_customer_id","char(16)"],["c_current_cdemo_sk","integer"],["c_current_hdemo_sk","integer"],["c_current_addr_sk","integer"],["c_first_shipto_date_sk","integer"],["c_first_sales_date_sk","integer"],["c_salutation","char(10)"],["c_first_name","char(20)"],["c_last_name","char(30)"],["c_preferred_cust_flag","char(1)"],["c_birth_day","integer"],["c_birth_month","integer"],["c_birth_year","integer"],["c_birth_country","varchar(20)"],["c_login","char(13)"],["c_email_address","char(50)"],["c_last_review_date_sk","integer"]],
  "customer_address": [["ca_address_sk","integer"],["ca_address_id","char(16)"],["ca_street_number","char(10)"],["ca_street_name","varchar(60)"],["ca_street_type","char(15)"],["ca_suite_number","char(10)"],["ca_city","varchar(60)"],["ca_county","varchar(30)"],["ca_state","char(2)"],["ca_zip","char(10)"],["ca_country","varchar(20)"],["ca_gmt_offset","decimal(5,2)"],["ca_location_type","char(20)"]],
  "customer_demographics": [["cd_demo_sk","integer"],["cd_gender","char(1)"],["cd_marital_status","char(1)"],["cd_education_status","char(20)"],["cd_purchase_estimate","integer"],["cd_credit_rating","char(10)"],["cd_dep_count","integer"],["cd_dep_employed_count","integer"],["cd_dep_college_count","integer"]],
  "date_dim": [["d_date_sk","integer"],["d_date_id","char(16)"],["d_date","date"],["d_month_seq","integer"],["d_week_seq","integer"],["d_quarter_seq","integer"],["d_year","integer"],["d_dow","integer"],["d_moy","integer"],["d_dom","integer"],["d_qoy","integer"],["d_fy_year","integer"],["d_fy_quarter_seq","integer"],["d_fy_week_seq","integer"],["d_day_name","char(9)"],["d_quarter_name","char(6)"],["d_holiday","char(1)"],["d_weekend","char(1)"],["d_following_holiday","char(1)"],["d_first_dom","integer"],["d_last_dom","integer"],["d_same_day_ly","integer"],["d_same_day_lq","integer"],["d_current_day","char(1)"],["d_current_week","char(1)"],["d_current_month","char(1)"],["d_current_quarter","char(1)"],["d_current_year","char(1)"]],
  "dbgen_version": [["dv_version","varchar(16)"],["dv_create_date","date"],["dv_create_time","time(3)"],["dv_cmdline_args","varchar(200)"]],
  "household_demographics": [["hd_demo_sk","integer"],["hd_income_band_sk","integer"],["hd_buy_potential","char(15)"],["hd_dep_count","integer"],["hd_vehicle_count","integer"]],
  "income_band": [["ib_income_band_sk","integer"],["ib_lower_bound","integer"],["ib_upper_bound","integer"]],
  "inventory": [["inv_date_sk","integer"],["inv_item_sk","integer"],["inv_warehouse_sk","integer"],["inv_quantity_on_hand","integer"]],
  "item": [["i_item_sk","integer"],["i_item_id","char(16)"],["i_rec_start_date","date"],["i_rec_end_date","date"],["i_item_desc","varchar(200)"],["i_current_price","decimal(7,2)"],["i_wholesale_cost","decimal(7,2)"],["i_brand_id","integer"],["i_brand","char(50)"],["i_class_id","integer"],["i_class","char(50)"],["i_category_id","integer"],["i_category","char(50)"],["i_manufact_id","integer"],["i_manufact","char(50)"],["i_size","char(20)"],["i_formulation","char(20)"],["i_color","char(20)"],["i_units","char(10)"],["i_container","char(10)"],["i_manager_id","integer"],["i_product_name","char(50)"]],
  "promotion": [["p_promo_sk","integer"],["p_promo_id","char(16)"],["p_start_date_sk","integer"],["p_end_date_sk","integer"],["p_item_sk","integer"],["p_cost","decimal(15,2)"],["p_response_targe","integer"],["p_promo_name","char(50)"],["p_channel_dmail","char(1)"],["p_channel_email","char(1)"],["p_channel_catalog","char(1)"],["p_channel_tv","char(1)"],["p_channel_radio","char(1)"],["p_channel_press","char(1)"],["p_channel_event","char(1)"],["p_channel_demo","char(1)"],["p_channel_details","varchar(100)"],["p_purpose","char(15)"],["p_discount_active","char(1)"]],
  "reason": [["r_reason_sk","integer"],["r_reason_id","char(16)"],["r_reason_desc","char(100)"]],
  "ship_mode": [["sm_ship_mode_sk","integer"],["sm_ship_mode_id","char(16)"],["sm_type","char(30)"],["sm_code","char(10)"],["sm_carrier","char(20)"],["sm_contract","char(20)"]],
  "store": [["s_store_sk","integer"],["s_store_id","char(16)"],["s_rec_start_date","date"],["s_rec_end_date","date"],["s_closed_date_sk","integer"],["s_store_name","varchar(50)"],["s_number_employees","integer"],["s_floor_space","integer"],["s_hours","char(20)"],["s_manager","varchar(40)"],["s_market_id","integer"],["s_geography_class","varchar(100)"],["s_market_desc","varchar(100)"],["s_market_manager","varchar(40)"],["s_division_id","integer"],["s_division_name","varchar(50)"],["s_company_id","integer"],["s_company_name","varchar(50)"],["s_street_number","varchar(10)"],["s_street_name","varchar(60)"],["s_street_type","char(15)"],["s_suite_number","char(10)"],["s_city","varchar(60)"],["s_county","varchar(30)"],["s_state","char(2)"],["s_zip","char(10)"],["s_country","varchar(20)"],["s_gmt_offset","decimal(5,2)"],["s_tax_precentage","decimal(5,2)"]],
  "store_returns": [["sr_returned_date_sk","integer"],["sr_return_time_sk","integer"],["sr_item_sk","integer"],["sr_customer_sk","integer"],["sr_cdemo_sk","integer"],["sr_hdemo_sk","integer"],["sr_addr_sk","integer"],["sr_store_sk","integer"],["sr_reason_sk","integer"],["sr_ticket_number","integer"],["sr_return_quantity","integer"],["sr_return_amt","decimal(7,2)"],["sr_return_tax","decimal(7,2)"],["sr_return_amt_inc_tax","decimal(7,2)"],["sr_fee","decimal(7,2)"],["sr_return_ship_cost","decimal(7,2)"],["sr_refunded_cash","decimal(7,2)"],["sr_reversed_charge","decimal(7,2)"],["sr_store_credit","decimal(7,2)"],["sr_net_loss","decimal(7,2)"]],
  "store_sales": [["ss_sold_date_sk","integer"],["ss_sold_time_sk","integer"],["ss_item_sk","integer"],["ss_customer_sk","integer"],["ss_cdemo_sk","integer"],["ss_hdemo_sk","integer"],["ss_addr_sk","integer"],["ss_store_sk","integer"],["ss_promo_sk","integer"],["ss_ticket_number","integer"],["ss_quantity","integer"],["ss_wholesale_cost","decimal(7,2)"],["ss_list_price","decimal(7,2)"],["ss_sales_price","decimal(7,2)"],["ss_ext_discount_amt","decimal(7,2)"],["ss_ext_sales_price","decimal(7,2)"],["ss_ext_wholesale_cost","decimal(7,2)"],["ss_ext_list_price","decimal(7,2)"],["ss_ext_tax","decimal(7,2)"],["ss_coupon_amt","decimal(7,2)"],["ss_net_paid","decimal(7,2)"],["ss_net_paid_inc_tax","decimal(7,2)"],["ss_net_profit","decimal(7,2)"]],
  "time_dim": [["t_time_sk","integer"],["t_time_id","char(16)"],["t_time","integer"],["t_hour","integer"],["t_minute","integer"],["t_second","integer"],["t_am_pm","char(2)"],["t_shift","char(20)"],["t_sub_shift","char(20)"],["t_meal_time","char(20)"]],
  "warehouse": [["w_warehouse_sk","integer"],["w_warehouse_id","char(16)"],["w_warehouse_name","varchar(20)"],["w_warehouse_sq_ft","integer"],["w_street_number","char(10)"],["w_street_name","varchar(60)"],["w_street_type","char(15)"],["w_suite_number","char(10)"],["w_city","varchar(60)"],["w_county","varchar(30)"],["w_state","char(2)"],["w_zip","char(10)"],["w_country","varchar(20)"],["w_gmt_offset","decimal(5,2)"]],
  "web_page": [["wp_web_page_sk","integer"],["wp_web_page_id","char(16)"],["wp_rec_start_date","date"],["wp_rec_end_date","date"],["wp_creation_date_sk","integer"],["wp_access_date_sk","integer"],["wp_autogen_flag","char(1)"],["wp_customer_sk","integer"],["wp_url","varchar(100)"],["wp_type","char(50)"],["wp_char_count","integer"],["wp_link_count","integer"],["wp_image_count","integer"],["wp_max_ad_count","integer"]],
  "web_returns": [["wr_returned_date_sk","integer"],["wr_returned_time_sk","integer"],["wr_item_sk","integer"],["wr_refunded_customer_sk","integer"],["wr_refunded_cdemo_sk","integer"],["wr_refunded_hdemo_sk","integer"],["wr_refunded_addr_sk","integer"],["wr_returning_customer_sk","integer"],["wr_returning_cdemo_sk","integer"],["wr_returning_hdemo_sk","integer"],["wr_returning_addr_sk","integer"],["wr_web_page_sk","integer"],["wr_reason_sk","integer"],["wr_order_number","integer"],["wr_return_quantity","integer"],["wr_return_amt","decimal(7,2)"],["wr_return_tax","decimal(7,2)"],["wr_return_amt_inc_tax","decimal(7,2)"],["wr_fee","decimal(7,2)"],["wr_return_ship_cost","decimal(7,2)"],["wr_refunded_cash","decimal(7,2)"],["wr_reversed_charge","decimal(7,2)"],["wr_account_credit","decimal(7,2)"],["wr_net_loss","decimal(7,2)"]],
  "web_sales": [["ws_sold_date_sk","integer"],["ws_sold_time_sk","integer"],["ws_ship_date_sk","integer"],["ws_item_sk","integer"],["ws_bill_customer_sk","integer"],["ws_bill_cdemo_sk","integer"],["ws_bill_hdemo_sk","integer"],["ws_bill_addr_sk","integer"],["ws_ship_customer_sk","integer"],["ws_ship_cdemo_sk","integer"],["ws_ship_hdemo_sk","integer"],["ws_ship_addr_sk","integer"],["ws_web_page_sk","integer"],["ws_web_site_sk","integer"],["ws_ship_mode_sk","integer"],["ws_warehouse_sk","integer"],["ws_promo_sk","integer"],["ws_order_number","integer"],["ws_quantity","integer"],["ws_wholesale_cost","decimal(7,2)"],["ws_list_price","decimal(7,2)"],["ws_sales_price","decimal(7,2)"],["ws_ext_discount_amt","decimal(7,2)"],["ws_ext_sales_price","decimal(7,2)"],["ws_ext_wholesale_cost","decimal(7,2)"],["ws_ext_list_price","decimal(7,2)"],["ws_ext_tax","decimal(7,2)"],["ws_coupon_amt","decimal(7,2)"],["ws_ext_ship_cost","decimal(7,2)"],["ws_net_paid","decimal(7,2)"],["ws_net_paid_inc_tax","decimal(7,2)"],["ws_net_paid_inc_ship","decimal(7,2)"],["ws_net_paid_inc_ship_tax","decimal(7,2)"],["ws_net_profit","decimal(7,2)"]],
  "web_site": [["web_site_sk","integer"],["web_site_id","char(16)"],["web_rec_start_date","date"],["web_rec_end_date","date"],["web_name","varchar(50)"],["web_open_date_sk","integer"],["web_close_date_sk","integer"],["web_class","varchar(50)"],["web_manager","varchar(40)"],["web_mkt_id","integer"],["web_mkt_class","varchar(50)"],["web_mkt_desc","varchar(100)"],["web_market_manager","varchar(40)"],["web_company_id","integer"],["web_company_name","char(50)"],["web_street_number","char(10)"],["web_street_name","varchar(60)"],["web_street_type","char(15)"],["web_suite_number","char(10)"],["web_city","varchar(60)"],["web_county","varchar(30)"],["web_state","char(2)"],["web_zip","char(10)"],["web_country","varchar(20)"],["web_gmt_offset","decimal(5,2)"],["web_tax_percentage","decimal(5,2)"]],
};

function tpcdsTinyTables() {
  return Object.entries(TPCDS_TINY_SCHEMA).map(([name, cols]) => ({
    name,
    format: 'TPCDS',
    columns: cols.map(([c, type]) => ({ name: c, type })),
  }));
}

function initialCatalogTree() {
  return [
    {
      name: 'iceberg',
      description: 'Apache Iceberg (Parquet + FileHiveMetastore in browser MEMFS)',
      schemas: [{ name: 'demo', tables: [] }],
    },
    {
      name: 'tpcds',
      description: 'TPC-DS benchmark datasets (25 tables ready to query)',
      schemas: [{ name: 'tiny', tables: tpcdsTinyTables() }],
    },
    {
      name: 'memory',
      description: 'In-memory tables (DDL / DML / CTAS)',
      schemas: [{ name: 'default', tables: [] }],
    },
    {
      name: 'system',
      description: 'Trino metadata system tables',
      schemas: [
        {
          name: 'metadata',
          tables: [
            { name: 'catalogs', columns: [] },
            { name: 'table_properties', columns: [] },
            { name: 'materialized_views', columns: [] },
          ],
        },
      ],
    },
  ];
}

async function fetchCatalogTree() {
  const catalogs = initialCatalogTree();
  const dynamicCatalogs = [
    { catObj: catalogs[0], defaultSchemas: ['demo'] },
    { catObj: catalogs[2], defaultSchemas: ['default'] },
  ];

  for (const { catObj, defaultSchemas } of dynamicCatalogs) {
    const schemaNames = [];
    const schemasRes = await runBridgeQuery(`SHOW SCHEMAS FROM "${catObj.name.replace(/"/g, '""')}"`, true);
    if (schemasRes.ok && Array.isArray(schemasRes.rows)) {
      for (const row of schemasRes.rows) {
        const s = String(row[0]);
        if (s !== 'information_schema') {
          schemaNames.push(s);
        }
      }
    }
    if (schemaNames.length === 0) {
      schemaNames.push(...defaultSchemas);
    }

    catObj.schemas = [];
    for (const schemaName of schemaNames) {
      const schemaObj = { name: schemaName, tables: [] };
      const qCat = `"${catObj.name.replace(/"/g, '""')}"`;
      const qSchema = `"${schemaName.replace(/"/g, '""')}"`;
      const showRes = await runBridgeQuery(`SHOW TABLES FROM ${qCat}.${qSchema}`, true);
      if (showRes.ok && Array.isArray(showRes.rows)) {
        for (const row of showRes.rows) {
          const tableName = String(row[0]);
          const qTable = `"${tableName.replace(/"/g, '""')}"`;
          const descRes = await runBridgeQuery(`DESCRIBE ${qCat}.${qSchema}.${qTable}`, true);
          const columns = (descRes.ok && Array.isArray(descRes.rows))
            ? descRes.rows.map((r) => ({ name: String(r[0]), type: String(r[1]) }))
            : [];
          schemaObj.tables.push({
            name: tableName,
            format: catObj.name === 'iceberg' ? 'ICEBERG' : 'MEMORY',
            isIceberg: catObj.name === 'iceberg',
            columns,
          });
        }
      }
      catObj.schemas.push(schemaObj);
    }
  }

  return catalogs;
}

function classifyWarehouseFile(relPath, name) {
  const lower = name.toLowerCase();
  if (lower.endsWith('.crc')) return 'crc';
  if (lower.endsWith('.metadata.json')) return 'metadata';
  if (lower.startsWith('snap-') && lower.endsWith('.avro')) return 'manifest-list';
  if (lower.endsWith('-m0.avro') || (lower.endsWith('.avro') && relPath.includes('/metadata/'))) return 'manifest';
  if (lower.endsWith('.parquet')) return 'parquet';
  if (lower.endsWith('.json')) return 'json';
  return 'other';
}

function listWarehouseFiles(includeCrc = false) {
  if (!mod || !mod.FS) {
    return { ok: false, error: 'Filesystem is not ready yet' };
  }
  const root = '/warehouse';
  const files = [];
  let totalBytes = 0;

  function walk(dir) {
    let entries;
    try {
      entries = mod.FS.readdir(dir);
    } catch (_) {
      return;
    }
    for (const name of entries) {
      if (name === '.' || name === '..') continue;
      const fullPath = `${dir}/${name}`;
      let stat;
      try {
        stat = mod.FS.stat(fullPath);
      } catch (_) {
        continue;
      }
      if (mod.FS.isDir(stat.mode)) {
        walk(fullPath);
      } else {
        const relPath = fullPath.slice(root.length + 1);
        const kind = classifyWarehouseFile(relPath, name);
        if (!includeCrc && kind === 'crc') continue;
        const size = Number(stat.size) || 0;
        totalBytes += size;
        files.push({
          path: fullPath,
          relPath,
          name,
          size,
          mtime: stat.mtime ? Number(stat.mtime) : 0,
          kind,
        });
      }
    }
  }

  walk(root);
  files.sort((a, b) => a.relPath.localeCompare(b.relPath));
  return { ok: true, root, totalBytes, fileCount: files.length, files };
}

function formatHexPreview(bytes, maxBytes = 256) {
  const len = Math.min(bytes.byteLength, maxBytes);
  const lines = [];
  for (let i = 0; i < len; i += 16) {
    const hex = [];
    let ascii = '';
    for (let j = 0; j < 16; j++) {
      if (i + j < len) {
        const b = bytes[i + j];
        hex.push(b.toString(16).padStart(2, '0'));
        ascii += b >= 32 && b <= 126 ? String.fromCharCode(b) : '.';
      } else {
        hex.push('  ');
        ascii += ' ';
      }
    }
    lines.push(`${i.toString(16).padStart(6, '0')}  ${hex.slice(0, 8).join(' ')}  ${hex.slice(8).join(' ')}  |${ascii}|`);
  }
  return lines.join('\n');
}

function detectMagic(bytes) {
  if (bytes.byteLength >= 4) {
    const head = String.fromCharCode(bytes[0], bytes[1], bytes[2], bytes[3]);
    if (head === 'PAR1') return 'Apache Parquet (PAR1)';
    if (bytes[0] === 0x4f && bytes[1] === 0x62 && bytes[2] === 0x6a && bytes[3] === 0x01) {
      return 'Apache Avro Container (Obj\\x01)';
    }
  }
  return null;
}

function readWarehouseFile(filePath) {
  if (!mod || !mod.FS) {
    return { ok: false, error: 'Filesystem is not ready yet' };
  }
  const normalized = String(filePath || '');
  if (!normalized.startsWith('/warehouse/') || normalized.includes('..')) {
    return { ok: false, error: 'Invalid warehouse file path' };
  }
  const raw = mod.FS.readFile(normalized);
  const name = normalized.slice(normalized.lastIndexOf('/') + 1);
  const lower = name.toLowerCase();
  const isText = (lower.endsWith('.json') || lower.endsWith('.txt') || lower.endsWith('.csv') || lower.endsWith('.sql')) && raw.byteLength <= 2 * 1024 * 1024;
  if (isText) {
    return {
      ok: true,
      path: normalized,
      name,
      size: raw.byteLength,
      encoding: 'utf8',
      text: decoder.decode(raw),
    };
  }
  const copy = new Uint8Array(raw.byteLength);
  copy.set(raw);
  return {
    ok: true,
    path: normalized,
    name,
    size: copy.byteLength,
    encoding: 'binary',
    magic: detectMagic(copy),
    previewHex: formatHexPreview(copy, 256),
    bytes: copy,
  };
}

function handleStdoutLine(line) {
  const text = String(line);
  const idx = text.indexOf(FRAME_PREFIX);
  if (idx >= 0) {
    const jsonText = text.slice(idx + FRAME_PREFIX.length);
    try {
      const payload = JSON.parse(jsonText);
      if (payload.ready) {
        readySent = true;
        // Fresh in-memory warehouse always starts with empty user schemas;
        // skip initial SHOW TABLES queries to unlock the playground immediately.
        postMessage({
          type: 'ready',
          ok: true,
          totalBootMs: Math.round(performance.now() - bootStartMs),
          catalog: payload.catalog,
          schema: payload.schema,
          catalogs: initialCatalogTree(),
          stats: { ...netStats },
        });
        return;
      }
      if (payload.type === 'progress') {
        if (payload.id && !String(payload.id).startsWith('internal-')) {
          postMessage({ type: 'queryProgress', progress: payload });
        }
        return;
      }
      if (payload.type === 'cancelAck') {
        return;
      }
      const resolver = pendingBridge.get(payload.id);
      if (resolver) {
        pendingBridge.delete(payload.id);
        resolver(payload);
        return;
      }
    } catch (_) {
      // fall through to log
    }
  }
  postMessage({ type: 'log', message: text });
}

async function bootTrino(config = {}) {
  bootStartMs = performance.now();
  const poolSize = Math.min(Number(config.poolSize) || 32, 32);

  postMessage({ type: 'status', phase: 'manifests', detail: 'Fetching runtime manifests…' });
  const [jdkManifest, appManifest, aotManifest, distManifest] = await Promise.all([
    fetchJson('manifest/jdk.json'),
    fetchJson('manifest/app.json'),
    fetchJson('manifest/aot.json', true),
    fetchJson('manifest/dist.json', true),
  ]);

  const appJars = Object.keys((appManifest && appManifest.files) || {})
    .filter((name) => name.endsWith('.jar'))
    .sort()
    .map((name) => `/app/${name}`);
  if (appJars.length === 0) {
    throw new Error('manifest/app.json contains no JAR entries');
  }

  const distBase = new URL('dist/', workerBase).href;
  const wasmMeta = distManifest?.files?.['openjdk25.wasm'] || null;
  const jsMeta = distManifest?.files?.['openjdk25.js'] || null;
  const wasmIsZstd = Boolean(wasmMeta && (wasmMeta.encoding === 'zstd' || String(wasmMeta.url || '').endsWith('.zst')));
  const wasmUrl = new URL(
    wasmMeta?.url ? String(wasmMeta.url).replace(/^\/+/, '') : 'dist/openjdk25.wasm?v=768m-v1',
    workerBase,
  ).href;
  const workerScriptUrl = new URL(
    jsMeta?.url ? String(jsMeta.url).replace(/^\/+/, '') : 'dist/openjdk25.js?v=768m-v1',
    workerBase,
  ).href;

  const wasmWireExpected = Number(wasmMeta?.wireSize || wasmMeta?.size) || 1250000;
  const jsWireExpected = Number(jsMeta?.wireSize || jsMeta?.size) || 38000;

  netStats.totalBytes =
    (jdkManifest?.totalWireBytes || jdkManifest?.totalBytes || 0) +
    (appManifest?.totalWireBytes || appManifest?.totalBytes || 0) +
    (aotManifest?.totalWireBytes || aotManifest?.totalBytes || 0) +
    wasmWireExpected +
    jsWireExpected;

  netStats.unpackedBytes =
    (jdkManifest?.totalBytes || 0) +
    (appManifest?.totalBytes || 0) +
    (aotManifest?.totalBytes || 0) +
    (Number(wasmMeta?.size) || 3406479) +
    (Number(jsMeta?.size) || 145000);

  let lastTelemetryAt = 0;
  const emitTelemetry = (force = false) => {
    const now = performance.now();
    if (force || now - lastTelemetryAt >= 120) {
      lastTelemetryAt = now;
      postMessage({ type: 'telemetry', stats: { ...netStats } });
    }
  };

  const cacheVersion = appManifest?.version || jdkManifest?.version || String(netStats.totalBytes);
  const runtimeCache = await openRuntimeCache(cacheVersion);

  const needsZstd =
    wasmIsZstd ||
    Object.values(jdkManifest?.files || {}).some((m) => m.encoding === 'zstd' || String(m.url || '').endsWith('.zst')) ||
    Object.values(appManifest?.files || {}).some((m) => m.encoding === 'zstd' || String(m.url || '').endsWith('.zst'));
  let zstdPromise = needsZstd && typeof createZstdDecoder === 'function' ? createZstdDecoder() : null;
  const decompressZstd = zstdPromise ? createSerializedZstdDecompressor(zstdPromise) : null;

  postMessage({
    type: 'status',
    phase: 'wasm_init',
    detail: 'Loading OpenJDK 25 & Trino runtime…',
  });

  // Fetch/cache compressed assets once in parallel, decompressing zstd streams on the fly,
  // then release the zstd decoder before instantiating OpenJDK's 768 MiB linear memory.
  const fetchWasm = async () => {
    let bytes = await fetchBinaryWithProgress(wasmUrl, wasmWireExpected, () => emitTelemetry(false), runtimeCache, wasmIsZstd);
    if (wasmIsZstd) {
      if (!decompressZstd) {
        throw new Error('zstd decoder is unavailable for openjdk25.wasm.zst');
      }
      bytes = await decompressZstd(bytes);
    }
    return bytes;
  };

  const [wasmBytes, workerScriptBytes, jdkFiles, appFiles, aotFiles] = await Promise.all([
    fetchWasm(),
    fetchBinaryWithProgress(workerScriptUrl, jsWireExpected, () => emitTelemetry(false), runtimeCache, false),
    prefetchManifestFiles(jdkManifest, '/opt/jdk', 6, () => emitTelemetry(false), runtimeCache, decompressZstd),
    prefetchManifestFiles(appManifest, '/app', 4, () => emitTelemetry(false), runtimeCache, decompressZstd),
    aotManifest ? prefetchManifestFiles(aotManifest, '/aot', 2, () => emitTelemetry(false), runtimeCache, decompressZstd) : Promise.resolve([]),
  ]);
  zstdPromise = null;

  emitTelemetry(true);
  postMessage({
    type: 'status',
    phase: 'wasm_init',
    detail: `Starting WebAssembly runtime (${poolSize} workers)…`,
  });

  const workerBlob = new Blob([workerScriptBytes], { type: 'application/javascript' });
  const workerBlobUrl = URL.createObjectURL(workerBlob);
  try {
    mod = await createOpenJDK25Module({
      pthreadPoolSize: poolSize,
      wasmBinary: wasmBytes,
      mainScriptUrlOrBlob: workerBlobUrl,
      locateFile(file) {
        return new URL(file, distBase).href;
      },
      print: handleStdoutLine,
      printErr(text) {
        postMessage({ type: 'log', message: String(text) });
      },
      onExit(code) {
        postMessage({ type: 'log', message: `[jvm exited with code ${code}]` });
      },
      preRun: [
        (m) => {
          mkdirp(m.FS, '/opt/jdk');
          mkdirp(m.FS, '/app');
          mkdirp(m.FS, '/warehouse');
          mkdirp(m.FS, '/tmp');
          m.ENV.JAVA_HOME = '/opt/jdk';
          m.ENV.TMPDIR = '/tmp';
          m.ENV.OPENJDK_WASM_JIT = '0';
        },
      ],
    });
  } finally {
    // Keep blob URL alive while runtime is running so any late on-demand pthread spawn still resolves
  }

  writeFilesToMemfs(mod.FS, jdkFiles);
  writeFilesToMemfs(mod.FS, appFiles);
  if (aotFiles.length > 0) {
    writeFilesToMemfs(mod.FS, aotFiles);
  }

  mod._jvm_enable_ring_buffer_stdin();

  const args = [
    '-Xmx384m',
    '-Xms128m',
    '-XX:ActiveProcessorCount=4',
    '-Dorg.xerial.snappy.purejava=true',
    '--add-modules', 'jdk.incubator.vector',
    '--add-opens=java.base/java.lang=ALL-UNNAMED',
    '--add-opens=java.base/java.util=ALL-UNNAMED',
    '--add-opens=java.base/java.nio=ALL-UNNAMED',
    '--add-opens=java.base/java.lang.invoke=ALL-UNNAMED',
  ];
  if (aotManifest) {
    args.push('-XX:AOTCache=/aot/trino.aot');
  }
  args.push(
    '-cp', appJars.join(':'),
    'io.trino.embedded.EmbeddedJsonBridge',
    '/warehouse',
  );

  postMessage({
    type: 'status',
    phase: 'trino_boot',
    detail: aotManifest ? 'Starting Trino 485 + Iceberg (Leyden AOT)…' : 'Starting Trino 485 + Iceberg…',
  });
  try {
    mod.callMain(args);
  } catch (err) {
    if (!err || err.name !== 'ExitStatus') {
      throw err;
    }
  }
}

self.onmessage = async (event) => {
  const { reqId, action, payload } = event.data || {};
  try {
    if (action === 'boot') {
      await bootTrino(payload);
      if (reqId) postMessage({ reqId, ok: true, result: { booted: true } });
      return;
    }
    if (action === 'query') {
      const t0 = performance.now();
      const sql = String(payload?.sql || '').trim().replace(/;+\s*$/, '');
      const res = await runBridgeQuery(sql);
      res.wallMs = Math.round(performance.now() - t0);
      res.rowCount = Array.isArray(res.rows) ? res.rows.length : 0;
      const st = res.stats || {};
      postMessage({
        type: 'log',
        message: `[timing] ${sql.replace(/\s+/g, ' ').slice(0, 64)} | wall=${res.wallMs}ms trino=${res.elapsedMs ?? '?'}ms plan=${st.planningMs ?? '?'}ms cpu=${st.cpuTimeMs ?? '?'}ms drv=${st.completedDrivers ?? '?'}/${st.totalDrivers ?? '?'}`,
      });
      postMessage({ reqId, ok: true, result: res });
      return;
    }
    if (action === 'catalogTree') {
      const catalogs = await fetchCatalogTree();
      postMessage({ reqId, ok: true, result: { ok: true, catalogs } });
      return;
    }
    if (action === 'cancel') {
      const result = cancelActiveQuery();
      postMessage({ reqId, ok: true, result });
      return;
    }
    if (action === 'format') {
      const sql = String(payload?.sql || '');
      const res = await runBridgeRequest({ type: 'format', sql }, true);
      postMessage({ reqId, ok: true, result: res });
      return;
    }
    if (action === 'listWarehouse') {
      const res = listWarehouseFiles(Boolean(payload?.includeCrc));
      postMessage({ reqId, ok: true, result: res });
      return;
    }
    if (action === 'readWarehouseFile') {
      const res = readWarehouseFile(payload?.path);
      if (res.ok && res.bytes instanceof Uint8Array) {
        postMessage({ reqId, ok: true, result: res }, [res.bytes.buffer]);
      } else {
        postMessage({ reqId, ok: true, result: res });
      }
      return;
    }
    postMessage({ reqId, ok: false, error: `Unknown worker action: ${action}` });
  } catch (err) {
    const msg = err && err.stack ? err.stack : String(err);
    if (action === 'boot') {
      postMessage({ type: 'ready', ok: false, error: msg });
    }
    if (reqId) {
      postMessage({ reqId, ok: false, error: msg });
    }
  }
};
