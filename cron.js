const axios = require("axios");
const { parseStringPromise } = require("xml2js");
const { Client } = require("pg");
require("dotenv").config();

const BASE_URL =
  process.env.CUSTOMS_API_URL ||
  "https://apis.data.go.kr/1220000/sidoitemtrade/getSidoitemtradeList";

const REGION_NAME_MAP = {
  "11": "서울",
  "26": "부산",
  "27": "대구",
  "28": "인천",
  "29": "광주",
  "30": "대전",
  "31": "울산",
  "36": "세종",
  "41": "경기",
  "42": "강원",
  "43": "충북",
  "44": "충남",
  "45": "전북",
  "46": "전남",
  "47": "경북",
  "48": "경남",
  "50": "제주"
};

const CORE_REGION_CODES = ["11", "28", "31", "41", "43", "44", "47", "48"];

const HS_LIST = [
  "190230",
  "190531",
  "284190",
  "284329",
  "300214",
  "300249",
  "300490",
  "330499",
  "300590",
  "370790",
  "381800",
  "382499",
  "390120",
  "392190",
  "611020",
  "681510",
  "702000",
  "720839",
  "721420",
  "841182",
  "842139",
  "845611",
  "847330",
  "847950",
  "848210",
  "848620",
  "848630",
  "848640",
  "850423",
  "850440",
  "851220",
  "852351",
  "852589",
  "852610",
  "852990",
  "853224",
  "853400",
  "853690",
  "854110",
  "854121",
  "854129",
  "854231",
  "854232",
  "854233",
  "854239",
  "854290",
  "854370",
  "870321",
  "870322",
  "870323",
  "870324",
  "871000",
  "883224",
  "901890",
  "901819",
  "903082",
  "930690",
  "940429"
];

const TRADE_HISTORY_MONTHS = Number(process.env.TRADE_HISTORY_MONTHS || 36);

const REQUEST_DELAY_MS = Number(process.env.REQUEST_DELAY_MS || 1000);
const HS_DELAY_MS = Number(process.env.HS_DELAY_MS || 2000);
const MAX_RETRIES = Number(process.env.MAX_RETRIES || 3);

const GROWTH_MIN_AMOUNT_USD = Number(process.env.GROWTH_MIN_AMOUNT_USD || 1000000);
const GROWTH_TOP_LIMIT = Number(process.env.GROWTH_TOP_LIMIT || 5);

function cleanNumber(value) {
  if (value === undefined || value === null || value === "") return 0;
  return Number(String(value).replace(/,/g, "").trim()) || 0;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchWithRetry(url, options, maxRetries = MAX_RETRIES) {
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      return await axios.get(url, options);
    } catch (err) {
      const status = err?.response?.status;

      if (status === 429 && attempt < maxRetries) {
        const waitMs = 15000 * (attempt + 1);
        console.warn(`[429] retry after ${waitMs}ms`);
        await sleep(waitMs);
        continue;
      }

      if (!status && attempt < maxRetries) {
        const waitMs = 1500 * (attempt + 1);
        console.warn(`[network] retry after ${waitMs}ms: ${err.message}`);
        await sleep(waitMs);
        continue;
      }

      throw err;
    }
  }
}

function asArray(v) {
  if (!v) return [];
  return Array.isArray(v) ? v : [v];
}

function getMonthRange(from, to) {
  const result = [];
  let y = Number(String(from).slice(0, 4));
  let m = Number(String(from).slice(4, 6));
  const endY = Number(String(to).slice(0, 4));
  const endM = Number(String(to).slice(4, 6));

  while (y < endY || (y === endY && m <= endM)) {
    result.push(`${y}${String(m).padStart(2, "0")}`);
    m += 1;
    if (m > 12) {
      m = 1;
      y += 1;
    }
  }

  return result;
}

function getRollingFromYymm(latestYymm, months = TRADE_HISTORY_MONTHS) {
  let y = Number(String(latestYymm).slice(0, 4));
  let m = Number(String(latestYymm).slice(4, 6));

  m -= months - 1;

  while (m <= 0) {
    m += 12;
    y -= 1;
  }

  return `${y}${String(m).padStart(2, "0")}`;
}

async function parseApiResponse(data) {
  try {
    return JSON.parse(data);
  } catch {
    return await parseStringPromise(data, { explicitArray: false });
  }
}

function extractItems(parsed) {
  return asArray(parsed?.response?.body?.items?.item);
}

function mapItem(item) {
  return {
    period: item.priodTitle || "",
    region_code: item.sidoCd || "",
    region_name: item.sidoNm || "",
    hs_code: item.hsSgn || "",
    product_name: item.korePrlstNm || "",
    export_usd: cleanNumber(item.expUsdAmt),
    import_usd: cleanNumber(item.impUsdAmt),
    trade_balance_usd: cleanNumber(item.cmtrBlncAmt),
    export_count: cleanNumber(item.expLnCnt),
    import_count: cleanNumber(item.impLnCnt)
  };
}

async function fetchTradeMonth({ yymm, hsSgn = "", sidoCd = "" }) {
  try {
    const serviceKey = process.env.CUSTOMS_SERVICE_KEY;

    const params = {
      serviceKey,
      strtYymm: yymm,
      endYymm: yymm,
      numOfRows: "1000",
      pageNo: "1"
    };

    if (hsSgn) params.hsSgn = hsSgn;
    if (sidoCd) params.sidoCd = sidoCd;

    await sleep(REQUEST_DELAY_MS);

    const response = await fetchWithRetry(BASE_URL, {
      params,
      timeout: 30000,
      responseType: "text"
    });

    const parsed = await parseApiResponse(response.data);
    return extractItems(parsed).map(mapItem);
  } catch (err) {
    console.error(
      `[fetchTradeMonth] failed yymm=${yymm} hsSgn=${hsSgn} sidoCd=${sidoCd}: ${err.message}`
    );
    return [];
  }
}

function getCurrentYymm() {
  const now = new Date();
  return `${now.getFullYear()}${String(now.getMonth() + 1).padStart(2, "0")}`;
}

function getPrevYymm(yymm) {
  let y = Number(String(yymm).slice(0, 4));
  let m = Number(String(yymm).slice(4, 6));

  m -= 1;

  if (m < 1) {
    m = 12;
    y -= 1;
  }

  return `${y}${String(m).padStart(2, "0")}`;
}

function getPrevYearYymm(yymm) {
  const y = Number(String(yymm).slice(0, 4)) - 1;
  const m = String(yymm).slice(4, 6);
  return `${y}${m}`;
}

function calcGrowthRate(current, base) {
  if (!base || base <= 0) return null;
  return Number((((current - base) / base) * 100).toFixed(2));
}

async function findLatestAvailableYymm({ hsSgn = "", maxLookback = 12 }) {
  if (process.env.TRADE_FIXED_LATEST_YYMM) {
    return process.env.TRADE_FIXED_LATEST_YYMM;
  }

  let current = getCurrentYymm();

  for (let i = 0; i < maxLookback; i++) {
    let hasUsefulData = false;

    for (const regionCode of CORE_REGION_CODES) {
      const items = await fetchTradeMonth({ yymm: current, hsSgn, sidoCd: regionCode });
      const target =
        items.find((item) => !item.hs_code) ||
        items[0] || {
          export_usd: 0,
          import_usd: 0,
          trade_balance_usd: 0,
          export_count: 0,
          import_count: 0
        };

      if (
        target.export_usd > 0 ||
        target.import_usd > 0 ||
        target.trade_balance_usd !== 0 ||
        target.export_count > 0 ||
        target.import_count > 0
      ) {
        hasUsefulData = true;
        break;
      }
    }

    if (hasUsefulData) return current;
    current = getPrevYymm(current);
  }

  return getPrevYymm(getCurrentYymm());
}

async function createTables(client) {
  await client.query(`
    CREATE TABLE IF NOT EXISTS trade_meta (
      key TEXT PRIMARY KEY,
      value JSONB NOT NULL,
      updated_at TIMESTAMP DEFAULT NOW()
    )
  `);

  await client.query(`
    CREATE TABLE IF NOT EXISTS trade_cache_detail (
      hs_code TEXT NOT NULL,
      region_code TEXT NOT NULL,
      latest_yymm TEXT NOT NULL,
      payload JSONB NOT NULL,
      updated_at TIMESTAMP DEFAULT NOW(),
      PRIMARY KEY (hs_code, region_code)
    )
  `);

  await client.query(`
    CREATE TABLE IF NOT EXISTS trade_cache_timeseries (
      hs_code TEXT NOT NULL,
      region_code TEXT NOT NULL,
      latest_yymm TEXT NOT NULL,
      payload JSONB NOT NULL,
      updated_at TIMESTAMP DEFAULT NOW(),
      PRIMARY KEY (hs_code, region_code)
    )
  `);

  await client.query(`
    CREATE TABLE IF NOT EXISTS trade_cache_region (
      hs_code TEXT PRIMARY KEY,
      latest_yymm TEXT NOT NULL,
      payload JSONB NOT NULL,
      updated_at TIMESTAMP DEFAULT NOW()
    )
  `);

  await client.query(`
    CREATE TABLE IF NOT EXISTS trade_cache_growth_ranking (
      ranking_key TEXT PRIMARY KEY,
      latest_yymm TEXT NOT NULL,
      payload JSONB NOT NULL,
      updated_at TIMESTAMP DEFAULT NOW()
    )
  `);
}

async function upsertMeta(client, key, value) {
  await client.query(
    `
    INSERT INTO trade_meta (key, value, updated_at)
    VALUES ($1, $2::jsonb, NOW())
    ON CONFLICT (key)
    DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
    `,
    [key, JSON.stringify(value)]
  );
}

async function upsertDetail(client, hsCode, regionCode, latestYymm, payload) {
  await client.query(
    `
    INSERT INTO trade_cache_detail (hs_code, region_code, latest_yymm, payload, updated_at)
    VALUES ($1, $2, $3, $4::jsonb, NOW())
    ON CONFLICT (hs_code, region_code)
    DO UPDATE SET latest_yymm = EXCLUDED.latest_yymm, payload = EXCLUDED.payload, updated_at = NOW()
    `,
    [hsCode, regionCode, latestYymm, JSON.stringify(payload)]
  );
}

async function upsertTimeseries(client, hsCode, regionCode, latestYymm, payload) {
  await client.query(
    `
    INSERT INTO trade_cache_timeseries (hs_code, region_code, latest_yymm, payload, updated_at)
    VALUES ($1, $2, $3, $4::jsonb, NOW())
    ON CONFLICT (hs_code, region_code)
    DO UPDATE SET latest_yymm = EXCLUDED.latest_yymm, payload = EXCLUDED.payload, updated_at = NOW()
    `,
    [hsCode, regionCode, latestYymm, JSON.stringify(payload)]
  );
}

async function upsertRegion(client, hsCode, latestYymm, payload) {
  await client.query(
    `
    INSERT INTO trade_cache_region (hs_code, latest_yymm, payload, updated_at)
    VALUES ($1, $2, $3::jsonb, NOW())
    ON CONFLICT (hs_code)
    DO UPDATE SET latest_yymm = EXCLUDED.latest_yymm, payload = EXCLUDED.payload, updated_at = NOW()
    `,
    [hsCode, latestYymm, JSON.stringify(payload)]
  );
}

async function upsertGrowthRanking(client, latestYymm, payload) {
  await client.query(
    `
    INSERT INTO trade_cache_growth_ranking (ranking_key, latest_yymm, payload, updated_at)
    VALUES ('main', $1, $2::jsonb, NOW())
    ON CONFLICT (ranking_key)
    DO UPDATE SET latest_yymm = EXCLUDED.latest_yymm, payload = EXCLUDED.payload, updated_at = NOW()
    `,
    [latestYymm, JSON.stringify(payload)]
  );
}

async function getExistingTimeseries(client, hsCode, regionCode) {
  const result = await client.query(
    `
    SELECT payload
    FROM trade_cache_timeseries
    WHERE hs_code = $1 AND region_code = $2
    LIMIT 1
    `,
    [hsCode, regionCode]
  );

  if (result.rows.length === 0) return [];

  const payload = result.rows[0].payload || {};
  return Array.isArray(payload.items) ? payload.items : [];
}

async function getExistingDetailItems(client, hsCode, regionCode) {
  const result = await client.query(
    `
    SELECT payload
    FROM trade_cache_detail
    WHERE hs_code = $1 AND region_code = $2
    LIMIT 1
    `,
    [hsCode, regionCode]
  );

  if (result.rows.length === 0) return [];

  const payload = result.rows[0].payload || {};
  return Array.isArray(payload.items) ? payload.items : [];
}

function pickTotalLikeRow(items) {
  return (
    items.find((item) => !item.hs_code) ||
    items[0] || {
      export_usd: 0,
      import_usd: 0,
      trade_balance_usd: 0,
      export_count: 0,
      import_count: 0,
      product_name: ""
    }
  );
}

function createEmptySummary(hsCode, regionCode, yymm, productName = "") {
  return {
    yymm,
    hs_code: hsCode,
    region_code: regionCode,
    region_name: regionCode === "ALL" ? "전체" : REGION_NAME_MAP[regionCode] || regionCode,
    product_name: productName,
    export_usd: 0,
    import_usd: 0,
    trade_balance_usd: 0,
    export_count: 0,
    import_count: 0
  };
}

async function collectHsMonthRegionData(client, hsSgn, months) {
  const matrix = {};
  let productNameFallback = "";
  let apiCallCount = 0;
  let reusedCount = 0;

  for (const yymm of months) {
    matrix[yymm] = {};
  }

  for (const regionCode of CORE_REGION_CODES) {
    const existingSeries = await getExistingTimeseries(client, hsSgn, regionCode);

    for (const row of existingSeries) {
      const yymm = String(row.yymm || "");
      if (!months.includes(yymm)) continue;

      if (!productNameFallback && row.product_name) {
        productNameFallback = row.product_name;
      }

      matrix[yymm][regionCode] = {
        summary: {
          yymm,
          hs_code: hsSgn,
          region_code: regionCode,
          region_name: REGION_NAME_MAP[regionCode] || regionCode,
          product_name: row.product_name || productNameFallback || "",
          export_usd: cleanNumber(row.export_usd),
          import_usd: cleanNumber(row.import_usd),
          trade_balance_usd: cleanNumber(row.trade_balance_usd),
          export_count: cleanNumber(row.export_count),
          import_count: cleanNumber(row.import_count)
        },
        detailItems: []
      };

      reusedCount += 1;
    }

    for (const yymm of months) {
      if (matrix[yymm][regionCode]?.summary) continue;

      const items = await fetchTradeMonth({ yymm, hsSgn, sidoCd: regionCode });
      apiCallCount += 1;

      const target = pickTotalLikeRow(items);

      if (!productNameFallback && target.product_name) {
        productNameFallback = target.product_name;
      }

      matrix[yymm][regionCode] = {
        summary: {
          yymm,
          hs_code: hsSgn,
          region_code: regionCode,
          region_name: REGION_NAME_MAP[regionCode] || regionCode,
          product_name: target.product_name || productNameFallback || "",
          export_usd: target.export_usd || 0,
          import_usd: target.import_usd || 0,
          trade_balance_usd: target.trade_balance_usd || 0,
          export_count: target.export_count || 0,
          import_count: target.import_count || 0
        },
        detailItems: items
      };
    }
  }

  console.log(
    `[${hsSgn}] reused=${reusedCount}, api_calls=${apiCallCount}, months=${months.length}, regions=${CORE_REGION_CODES.length}`
  );

  return {
    matrix,
    productNameFallback,
    apiCallCount,
    reusedCount
  };
}

async function buildOneHs(
  client,
  hsSgn,
  from = null,
  latestYymmOverride = null
) {
  const latestYymm =
    latestYymmOverride ||
    (await findLatestAvailableYymm({ hsSgn }));

  const effectiveFrom = from || getRollingFromYymm(latestYymm);
  const months = getMonthRange(effectiveFrom, latestYymm);

  const { matrix, productNameFallback } = await collectHsMonthRegionData(
    client,
    hsSgn,
    months
  );

  const latestRegionRows = CORE_REGION_CODES.map((regionCode) => {
    const row =
      matrix[latestYymm]?.[regionCode]?.summary ||
      createEmptySummary(hsSgn, regionCode, latestYymm, productNameFallback);

    return {
      region_code: regionCode,
      region_name: REGION_NAME_MAP[regionCode] || regionCode,
      hs_code: hsSgn,
      product_name: row.product_name || productNameFallback || "",
      export_usd: row.export_usd || 0
    };
  });

  const totalAllLatest = latestRegionRows.reduce(
    (sum, cur) => sum + (cur.export_usd || 0),
    0
  );

  const regionRows = [
    {
      region_code: "ALL",
      region_name: "전체",
      hs_code: hsSgn,
      product_name: productNameFallback || "",
      export_usd: totalAllLatest
    },
    ...latestRegionRows
  ];

  const regionFiltered = regionRows
    .filter((row) => row.export_usd > 0)
    .sort((a, b) => {
      if (a.region_code === "ALL") return -1;
      if (b.region_code === "ALL") return 1;
      return b.export_usd - a.export_usd;
    });

  const totalExportUsd = latestRegionRows.reduce(
    (sum, cur) => sum + (cur.export_usd || 0),
    0
  );

  const regionPayload = {
    success: true,
    latest_yymm: latestYymm,
    hsSgn,
    total_export_usd: totalExportUsd,
    count: regionFiltered.length,
    items: regionFiltered.map((row) => ({
      ...row,
      share_pct:
        row.region_code === "ALL"
          ? 100
          : totalExportUsd > 0
            ? Number(((row.export_usd / totalExportUsd) * 100).toFixed(2))
            : 0
    }))
  };

  await upsertRegion(client, hsSgn, latestYymm, regionPayload);

  for (const regionCode of CORE_REGION_CODES) {
    const timeseries = months.map((yymm) => {
      const row =
        matrix[yymm]?.[regionCode]?.summary ||
        createEmptySummary(hsSgn, regionCode, yymm, productNameFallback);

      return {
        ...row,
        product_name: row.product_name || productNameFallback || ""
      };
    });

    let latestDetailItems = matrix[latestYymm]?.[regionCode]?.detailItems || [];

    if (latestDetailItems.length === 0) {
      latestDetailItems = await getExistingDetailItems(client, hsSgn, regionCode);
    }

    const timeseriesPayload = {
      success: true,
      latest_yymm: latestYymm,
      hsSgn,
      sidoCd: regionCode,
      from: effectiveFrom,
      to: latestYymm,
      count: timeseries.length,
      items: timeseries
    };

    const detailPayload = {
      success: true,
      latest_yymm: latestYymm,
      hsSgn,
      sidoCd: regionCode,
      count: latestDetailItems.length,
      items: latestDetailItems
    };

    await upsertTimeseries(client, hsSgn, regionCode, latestYymm, timeseriesPayload);
    await upsertDetail(client, hsSgn, regionCode, latestYymm, detailPayload);
  }

  const allTimeseries = months.map((yymm) => {
    const summary = createEmptySummary(hsSgn, "ALL", yymm, productNameFallback);

    for (const regionCode of CORE_REGION_CODES) {
      const row =
        matrix[yymm]?.[regionCode]?.summary ||
        createEmptySummary(hsSgn, regionCode, yymm, productNameFallback);

      summary.export_usd += row.export_usd || 0;
      summary.import_usd += row.import_usd || 0;
      summary.trade_balance_usd += row.trade_balance_usd || 0;
      summary.export_count += row.export_count || 0;
      summary.import_count += row.import_count || 0;

      if (!summary.product_name && row.product_name) {
        summary.product_name = row.product_name;
      }
    }

    return summary;
  });

  const allLatestDetailItems = CORE_REGION_CODES.map((regionCode) => {
    const row =
      matrix[latestYymm]?.[regionCode]?.summary ||
      createEmptySummary(hsSgn, regionCode, latestYymm, productNameFallback);

    return {
      period: latestYymm,
      region_code: regionCode,
      region_name: REGION_NAME_MAP[regionCode] || regionCode,
      hs_code: hsSgn,
      product_name: row.product_name || productNameFallback || "",
      export_usd: row.export_usd || 0,
      import_usd: row.import_usd || 0,
      trade_balance_usd: row.trade_balance_usd || 0,
      export_count: row.export_count || 0,
      import_count: row.import_count || 0
    };
  });

  const allTimeseriesPayload = {
    success: true,
    latest_yymm: latestYymm,
    hsSgn,
    sidoCd: "ALL",
    from: effectiveFrom,
    to: latestYymm,
    count: allTimeseries.length,
    items: allTimeseries
  };

  const allDetailPayload = {
    success: true,
    latest_yymm: latestYymm,
    hsSgn,
    sidoCd: "ALL",
    count: allLatestDetailItems.length,
    items: allLatestDetailItems
  };

  await upsertTimeseries(client, hsSgn, "ALL", latestYymm, allTimeseriesPayload);
  await upsertDetail(client, hsSgn, "ALL", latestYymm, allDetailPayload);

  return {
    hsSgn,
    latest_yymm: latestYymm,
    from: effectiveFrom
  };
}

function findSeriesRow(items, yymm) {
  return items.find((item) => String(item.yymm) === String(yymm)) || null;
}

async function buildGrowthRanking(client) {
  console.log("Building growth ranking...");

  const result = await client.query(
    `
    SELECT hs_code, latest_yymm, payload
    FROM trade_cache_timeseries
    WHERE region_code = 'ALL'
    `
  );

  if (result.rows.length === 0) {
    console.warn("[growth-ranking] no ALL timeseries rows");
    return;
  }

  const latestYymm = result.rows
    .map((row) => row.latest_yymm)
    .filter(Boolean)
    .sort()
    .reverse()[0];

  const prevMonthYymm = getPrevYymm(latestYymm);
  const prevYearYymm = getPrevYearYymm(latestYymm);

  const rows = [];

  for (const row of result.rows) {
    const payload = row.payload || {};
    const items = Array.isArray(payload.items) ? payload.items : [];

    const current = findSeriesRow(items, latestYymm);
    const prevMonth = findSeriesRow(items, prevMonthYymm);
    const prevYear = findSeriesRow(items, prevYearYymm);

    if (!current) continue;

    const currentAmount = cleanNumber(current.export_usd);
    const prevMonthAmount = cleanNumber(prevMonth?.export_usd);
    const prevYearAmount = cleanNumber(prevYear?.export_usd);

    if (currentAmount < GROWTH_MIN_AMOUNT_USD) continue;

    const momRate = calcGrowthRate(currentAmount, prevMonthAmount);
    const yoyRate = calcGrowthRate(currentAmount, prevYearAmount);

    rows.push({
      hs_code: row.hs_code,
      hs_name: current.product_name || "",
      product_name: current.product_name || "",
      latest_yymm: latestYymm,
      current_amount_usd: currentAmount,
      prev_month_yymm: prevMonthYymm,
      prev_month_amount_usd: prevMonthAmount,
      prev_year_yymm: prevYearYymm,
      prev_year_amount_usd: prevYearAmount,
      mom_rate: momRate,
      yoy_rate: yoyRate
    });
  }

  const yoy_top5 = rows
    .filter((row) => row.yoy_rate !== null)
    .sort((a, b) => b.yoy_rate - a.yoy_rate)
    .slice(0, GROWTH_TOP_LIMIT);

  const mom_top5 = rows
    .filter((row) => row.mom_rate !== null)
    .sort((a, b) => b.mom_rate - a.mom_rate)
    .slice(0, GROWTH_TOP_LIMIT);

  const yoy_bottom5 = rows
    .filter((row) => row.yoy_rate !== null)
    .sort((a, b) => a.yoy_rate - b.yoy_rate)
    .slice(0, GROWTH_TOP_LIMIT);

  const mom_bottom5 = rows
    .filter((row) => row.mom_rate !== null)
    .sort((a, b) => a.mom_rate - b.mom_rate)
    .slice(0, GROWTH_TOP_LIMIT);

  const payload = {
    success: true,
    latest_yymm: latestYymm,
    prev_month_yymm: prevMonthYymm,
    prev_year_yymm: prevYearYymm,
    min_amount_usd: GROWTH_MIN_AMOUNT_USD,
    top_limit: GROWTH_TOP_LIMIT,
    generated_at: new Date().toISOString(),
    total_candidates: rows.length,
    yoy_top5,
    mom_top5,
    yoy_bottom5,
    mom_bottom5
  };

  await upsertGrowthRanking(client, latestYymm, payload);

  console.log("✅ Growth ranking completed.");
}

async function main() {
  const client = new Client({
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false }
  });

  try {
    await client.connect();
    await createTables(client);

    if (process.env.TRADE_FROM_YYMM) {
      console.warn(
        `[WARN] TRADE_FROM_YYMM=${process.env.TRADE_FROM_YYMM} is ignored. Using rolling ${TRADE_HISTORY_MONTHS} months instead.`
      );
    }

    const latestYymm = await findLatestAvailableYymm({ hsSgn: "" });
    const effectiveFrom = getRollingFromYymm(latestYymm);
    const months = getMonthRange(effectiveFrom, latestYymm);

    console.log(`[GLOBAL] latest_yymm=${latestYymm}`);
    console.log(`[GLOBAL] rolling_from=${effectiveFrom}, history_months=${TRADE_HISTORY_MONTHS}`);
    console.log(
      `[PLAN] hs=${HS_LIST.length}, regions=${CORE_REGION_CODES.length}, months=${months.length}, max_possible_calls=${HS_LIST.length * CORE_REGION_CODES.length * months.length}`
    );

    const results = [];

    for (const hs of HS_LIST) {
      console.log(`Building cache for ${hs}...`);

      try {
        const result = await buildOneHs(
          client,
          hs,
          effectiveFrom,
          latestYymm
        );
        results.push(result);
        console.log(`✅ Completed ${hs}`);
      } catch (err) {
        console.error(`❌ ERROR on HS ${hs}:`, err.message);
      }

      await sleep(HS_DELAY_MS);
    }

    await upsertMeta(client, "latest", {
      success: true,
      generated_at: new Date().toISOString(),
      latest_yymm: latestYymm,
      from: effectiveFrom,
      history_months: TRADE_HISTORY_MONTHS,
      items: results
    });

    await buildGrowthRanking(client);

    console.log("Cron build completed.");
  } finally {
    await client.end().catch(() => {});
  }
}

main()
  .then(() => process.exit(0))
  .catch((err) => {
    console.error("Cron build failed:", err);
    process.exit(1);
  });
