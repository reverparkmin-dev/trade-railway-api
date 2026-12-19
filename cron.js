const axios = require("axios");
const { parseStringPromise } = require("xml2js");
const { Client } = require("pg");
require("dotenv").config();

// =====================================================
// DataScanner HS153 v1.5
// 2026-12-17: bounded response-99 retry; isolate optional national collection
// 최신 기준월 탐색 빈 응답 처리 개선
// 기존 데이터 및 체크포인트 유지
// =====================================================

const BASE_URL =
  process.env.CUSTOMS_API_URL ||
  "https://apis.data.go.kr/1220000/sidoitemtrade/getSidoitemtradeList";

// =====================================================
// 지역 설정
// =====================================================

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

const CORE_REGION_CODES = [
  "11", "28", "31", "41",
  "43", "44", "47", "48"
];

// =====================================================
// HS코드 153개
// 기존 103개 + 신규 50개
// =====================================================

const HS_LIST = [

  // 기존 103개

  "121221",
  "190230",
  "190531",
  "190590",
  "210390",
  "220299",
  "271019",
  "282520",
  "283691",
  "284190",
  "284329",
  "300214",
  "300241",
  "300249",
  "300490",
  "300590",
  "330410",
  "330420",
  "330499",
  "330510",
  "330590",
  "370790",
  "381800",
  "382219",
  "382499",
  "390110",
  "390120",
  "390210",
  "390330",
  "392190",
  "401110",
  "401120",
  "611020",
  "681511",
  "681512",
  "681513",
  "681519",
  "702000",
  "720839",
  "721420",
  "741011",
  "840810",
  "841182",
  "842139",
  "845611",
  "847330",
  "847950",
  "848210",
  "848610",
  "848620",
  "848630",
  "848640",
  "848690",
  "850422",
  "850423",
  "850440",
  "850760",
  "850790",
  "851220",
  "851713",
  "852351",
  "852411",
  "852412",
  "852491",
  "852492",
  "852589",
  "852610",
  "852990",
  "853224",
  "853400",
  "853690",
  "853710",
  "853720",
  "854110",
  "854121",
  "854129",
  "854142",
  "854143",
  "854231",
  "854232",
  "854233",
  "854239",
  "854290",
  "854370",
  "854460",
  "870321",
  "870322",
  "870323",
  "870324",
  "870340",
  "870360",
  "870380",
  "870899",
  "871000",
  "890120",
  "890190",
  "901812",
  "901819",
  "901890",
  "902129",
  "903082",
  "930690",
  "940429",

  // 2차 확장 신규 50개

  // 섬유
  "590220",
  "540244",
  "540247",

  // 건설기계
  "842710",
  "842720",
  "842951",
  "842952",

  // 의료기기
  "900130",
  "902213",
  "901849",

  // 음식료
  "210500",
  "170490",
  "180632",
  "190532",
  "200899",
  "210111",
  "210112",
  "220300",

  // 화장품 및 생활용품
  "330300",
  "330610",
  "340111",
  "340130",

  // 조선 기자재 및 금속
  "730723",
  "730793",
  "790111",
  "740911",
  "721049",
  "740311",
  "741110",
  "760711",

  // 화학 소재
  "391990",
  "392062",
  "400219",
  "400220",

  // 가전 및 산업기계
  "841810",
  "841510",
  "845011",
  "845020",
  "841430",
  "841480",
  "842121",
  "842211",
  "851650",

  // 전력기기
  "850421",
  "853521",
  "853529",

  // 자동차 및 부품
  "870460",
  "870830",
  "870880",
  "870894"

];

// =====================================================
// 환경변수
// =====================================================

const TRADE_HISTORY_MONTHS = Number(
  process.env.TRADE_HISTORY_MONTHS || 36
);

const REQUEST_DELAY_MS = Number(
  process.env.REQUEST_DELAY_MS || 1000
);

const HS_DELAY_MS = Number(
  process.env.HS_DELAY_MS || 2000
);

const MAX_RETRIES = Number(
  process.env.MAX_RETRIES || 3
);

const GROWTH_MIN_AMOUNT_USD = Number(
  process.env.GROWTH_MIN_AMOUNT_USD || 1000000
);

const GROWTH_TOP_LIMIT = Number(
  process.env.GROWTH_TOP_LIMIT || 5
);

const CALL_LIMIT = Number(
  process.env.TRADE_MAX_CALLS_PER_RUN || 600
);

let calls = 0;
let emptyLogged = false;

class Pause extends Error {}
class Customs99 extends Pause {}

// =====================================================
// 기본 유틸리티
// =====================================================

function checkMonth(m) {

  if (!/^20[0-9]{2}(0[1-9]|1[0-2])$/.test(String(m))) {
    throw Error("Invalid YYYYMM");
  }

  return String(m);
}

function cleanNumber(value) {

  if (
    value === undefined ||
    value === null ||
    value === ""
  ) {
    return 0;
  }

  return Number(
    String(value).replace(/,/g, "").trim()
  ) || 0;
}

function sleep(ms) {

  return new Promise(
    resolve => setTimeout(resolve, ms)
  );
}

function asArray(v) {

  if (!v) return [];

  return Array.isArray(v) ? v : [v];
}

function getCurrentYymm() {

  const now = new Date();

  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone: "Asia/Seoul",
    year: "numeric",
    month: "2-digit"
  }).formatToParts(now);

  const year = parts.find(
    p => p.type === "year"
  ).value;

  const month = parts.find(
    p => p.type === "month"
  ).value;

  return year + month;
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

function getMonthRange(from, to) {

  const result = [];

  let y = Number(String(from).slice(0, 4));
  let m = Number(String(from).slice(4, 6));

  const endY = Number(String(to).slice(0, 4));
  const endM = Number(String(to).slice(4, 6));

  while (
    y < endY ||
    (y === endY && m <= endM)
  ) {

    result.push(
      `${y}${String(m).padStart(2, "0")}`
    );

    m += 1;

    if (m > 12) {
      m = 1;
      y += 1;
    }
  }

  return result;
}

function getRollingFromYymm(
  latestYymm,
  months = TRADE_HISTORY_MONTHS
) {

  let y = Number(String(latestYymm).slice(0, 4));
  let m = Number(String(latestYymm).slice(4, 6));

  m -= months - 1;

  while (m <= 0) {
    m += 12;
    y -= 1;
  }

  return `${y}${String(m).padStart(2, "0")}`;
}

function calcGrowthRate(current, base) {

  if (!base || base <= 0) return null;

  return Number(
    (((current - base) / base) * 100).toFixed(2)
  );
}

// =====================================================
// API 호출 및 재시도
// =====================================================

async function fetchWithRetry(
  url,
  options,
  maxRetries = MAX_RETRIES
) {

  for (
    let attempt = 0;
    attempt <= maxRetries;
    attempt++
  ) {

    if (calls >= CALL_LIMIT) {
      throw new Pause("request budget reached");
    }

    calls++;

    try {

      return await axios.get(url, options);

    } catch (err) {

      const status = err?.response?.status;

      if (status === 429 && attempt < maxRetries) {

        const waitMs = 15000 * (attempt + 1);

        console.warn(
          `[429] retry after ${waitMs}ms`
        );

        await sleep(waitMs);

        continue;
      }

      if (!status && attempt < maxRetries) {

        const waitMs = 1500 * (attempt + 1);

        console.warn(
          `[network] retry after ${waitMs}ms`
        );

        await sleep(waitMs);

        continue;
      }

      if (
        status === 429 ||
        status === 401 ||
        status === 403
      ) {
        throw new Pause("HTTP " + status);
      }

      throw Error(
        "Customs request failed: " +
        (status || "network")
      );
    }
  }
}

// =====================================================
// API 응답 파싱
// =====================================================

async function parseApiResponse(data) {

  if (data && typeof data === "object") {
    return data;
  }

  try {

    return JSON.parse(data);

  } catch {

    return await parseStringPromise(
      data,
      { explicitArray: false }
    );
  }
}

function extractItems(parsed) {

  return asArray(
    parsed?.response?.body?.items?.item
  );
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

// =====================================================
// 월별 수출입 데이터 조회
// 최신 기준월 탐색 시 빈 응답 처리 개선
// =====================================================

async function fetchTradeMonth({
  yymm,
  hsSgn = "",
  sidoCd = ""
}) {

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

    let parsed, header, rc;
    for (let attempt = 0; ; attempt++) {
    const response = await fetchWithRetry(
      BASE_URL,
      {
        params,
        timeout: 30000,
        responseType: "text"
      }
    );

    parsed = await parseApiResponse(response.data);
    header = parsed?.response?.header;
    rc = String(header?.resultCode ?? "").trim();
    if (rc !== "99") break;
    if (attempt >= Math.min(MAX_RETRIES, 2)) {
      throw new Customs99("Customs response code 99");
    }
    const waitMs = 15000 * (attempt + 1);
    console.warn(`[customs99] retry ${yymm} ${hsSgn} ${sidoCd} after ${waitMs}ms`);
    await sleep(waitMs);
    }

    const body = parsed?.response?.body;

    if (
      !["0", "00", "000", "0000"].includes(rc)
    ) {

      throw new Pause(
        "Customs response code " +
        (rc || "missing")
      );
    }

    if (!body || typeof body !== "object") {

      throw Error("Missing body");
    }

    const raw = extractItems(parsed);
    const explicitEmpty = v => v === null ||
      (typeof v === 'string' && v.trim() === '') ||
      (Array.isArray(v) && v.length === 0);
    const emptyList = explicitEmpty(body.items) ||
      (body.items && typeof body.items === 'object' &&
        !Array.isArray(body.items) &&
        (Object.keys(body.items).length === 0 ||
         (Object.keys(body.items).length === 1 && explicitEmpty(body.items.item))));
    const pagedEmpty = !Object.hasOwn(body,'items') &&
      Number(body.pageNo) === 1 && Number(body.numOfRows) > 0 &&
      Object.keys(body).every(k => ['pageNo','numOfRows','totalCount'].includes(k));

    const totalCount = String(
      body.totalCount ?? ""
    ).trim();

    // -----------------------------------------------
    // 최신 데이터 탐색 오류 수정
    // -----------------------------------------------

    if (!raw.length) {
      if (totalCount === "" && (emptyList || pagedEmpty)) {
        if (!emptyLogged) {
          console.log('[empty-list] success, fields='+Object.keys(body).join(','));
          emptyLogged = true;
        }
        return [];
      }

      if (totalCount === "0") {
        return [];
      }

      // 최신 기준월 탐색 중 건수 없는 빈 응답 허용

      if (!hsSgn && totalCount === "") {

        console.warn(
          `[probe] empty month=${yymm} region=${sidoCd}`
        );

        return [];
      }

      // 개별 품목은 불명확한 데이터를 저장하지 않음

      console.warn(
        `[empty] month=${yymm} hs=${hsSgn} region=${sidoCd} totalCount=${totalCount || "missing"} fields=${Object.keys(body).join(",")}`
      );

      throw Error("Ambiguous empty response");
    }

    // 응답 누락 확인

    if (
      hsSgn &&
      Number(body.totalCount) > raw.length
    ) {

      throw Error("Truncated response");
    }

    for (const item of raw) {

      if (
        !item ||
        typeof item !== "object" ||
        !["expUsdAmt", "impUsdAmt"].some(
          k =>
            item[k] != null &&
            String(item[k]).trim() !== ""
        )
      ) {

        throw Error("Missing amounts");
      }

      const numericFields = [
        "expUsdAmt",
        "impUsdAmt",
        "cmtrBlncAmt",
        "expLnCnt",
        "impLnCnt"
      ];

      for (const k of numericFields) {

        if (
          item[k] != null &&
          !Number.isFinite(
            Number(
              String(item[k]).replace(/,/g, "")
            )
          )
        ) {

          throw Error("Bad numeric field");
        }
      }
    }

    return raw.map(mapItem);

  } catch (err) {

    console.error(
      "[fetchTradeMonth]",
      yymm,
      hsSgn,
      sidoCd,
      err.message
    );

    throw err;
  }
}

// =====================================================
// 최신 데이터 기준월 탐색
// =====================================================

async function findLatestAvailableYymm({
  hsSgn = "",
  maxLookback = 12
} = {}) {

  if (process.env.TRADE_FIXED_LATEST_YYMM) {

    return checkMonth(
      process.env.TRADE_FIXED_LATEST_YYMM
    );
  }

  let current = getCurrentYymm();

  for (let i = 0; i < maxLookback; i++) {

    console.log(
      `[PROBE] checking ${current}`
    );

    let hasUsefulData = false;

    for (const regionCode of CORE_REGION_CODES) {

      const items = await fetchTradeMonth({

        yymm: current,

        hsSgn,

        sidoCd: regionCode

      });

      if (!items.length) continue;

      const target = pickTotalLikeRow(items);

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

    if (hasUsefulData) {

      console.log(
        `[PROBE] latest confirmed month=${current}`
      );

      return current;
    }

    current = getPrevYymm(current);
  }

  throw Error("No confirmed reporting month");
}

// =====================================================
// 데이터베이스 테이블
// =====================================================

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

// =====================================================
// 데이터 저장
// =====================================================

async function upsertMeta(client, key, value) {

  await client.query(
    `
    INSERT INTO trade_meta
      (key, value, updated_at)
    VALUES ($1, $2::jsonb, NOW())
    ON CONFLICT (key)
    DO UPDATE SET
      value = EXCLUDED.value,
      updated_at = NOW()
    `,
    [key, JSON.stringify(value)]
  );
}

async function upsertDetail(
  client,
  hsCode,
  regionCode,
  latestYymm,
  payload
) {

  await client.query(
    `
    INSERT INTO trade_cache_detail
      (hs_code, region_code, latest_yymm, payload, updated_at)
    VALUES ($1, $2, $3, $4::jsonb, NOW())
    ON CONFLICT (hs_code, region_code)
    DO UPDATE SET
      latest_yymm = EXCLUDED.latest_yymm,
      payload = EXCLUDED.payload,
      updated_at = NOW()
    `,
    [
      hsCode,
      regionCode,
      latestYymm,
      JSON.stringify(payload)
    ]
  );
}

async function upsertTimeseries(
  client,
  hsCode,
  regionCode,
  latestYymm,
  payload
) {

  await client.query(
    `
    INSERT INTO trade_cache_timeseries
      (hs_code, region_code, latest_yymm, payload, updated_at)
    VALUES ($1, $2, $3, $4::jsonb, NOW())
    ON CONFLICT (hs_code, region_code)
    DO UPDATE SET
      latest_yymm = EXCLUDED.latest_yymm,
      payload = EXCLUDED.payload,
      updated_at = NOW()
    `,
    [
      hsCode,
      regionCode,
      latestYymm,
      JSON.stringify(payload)
    ]
  );
}

async function upsertRegion(
  client,
  hsCode,
  latestYymm,
  payload
) {

  await client.query(
    `
    INSERT INTO trade_cache_region
      (hs_code, latest_yymm, payload, updated_at)
    VALUES ($1, $2, $3::jsonb, NOW())
    ON CONFLICT (hs_code)
    DO UPDATE SET
      latest_yymm = EXCLUDED.latest_yymm,
      payload = EXCLUDED.payload,
      updated_at = NOW()
    `,
    [
      hsCode,
      latestYymm,
      JSON.stringify(payload)
    ]
  );
}

async function upsertGrowthRanking(
  client,
  latestYymm,
  payload
) {

  await client.query(
    `
    INSERT INTO trade_cache_growth_ranking
      (ranking_key, latest_yymm, payload, updated_at)
    VALUES ('main', $1, $2::jsonb, NOW())
    ON CONFLICT (ranking_key)
    DO UPDATE SET
      latest_yymm = EXCLUDED.latest_yymm,
      payload = EXCLUDED.payload,
      updated_at = NOW()
    `,
    [
      latestYymm,
      JSON.stringify(payload)
    ]
  );
}

// =====================================================
// 기존 캐시 조회
// =====================================================

async function getExistingTimeseries(
  client,
  hsCode,
  regionCode
) {

  const result = await client.query(
    `
    SELECT payload
    FROM trade_cache_timeseries
    WHERE hs_code = $1
      AND region_code = $2
    LIMIT 1
    `,
    [hsCode, regionCode]
  );

  const payload = result.rows[0]?.payload || {};

  return Array.isArray(payload.items)
    ? payload.items
    : [];
}

async function getExistingDetailItems(
  client,
  hsCode,
  regionCode,
  latestYymm
) {

  const result = await client.query(
    `
    SELECT payload
    FROM trade_cache_detail
    WHERE hs_code = $1
      AND region_code = $2
      AND latest_yymm = $3
    LIMIT 1
    `,
    [hsCode, regionCode, latestYymm]
  );

  const payload = result.rows[0]?.payload || {};

  return Array.isArray(payload.items)
    ? payload.items
    : [];
}

// =====================================================
// 데이터 기본 구조
// =====================================================

function pickTotalLikeRow(items) {

  return (

    items.find(item => !item.hs_code) ||

    items[0] ||

    {
      export_usd: 0,
      import_usd: 0,
      trade_balance_usd: 0,
      export_count: 0,
      import_count: 0,
      product_name: ""
    }
  );
}

function createEmptySummary(
  hsCode,
  regionCode,
  yymm,
  productName = ""
) {

  return {

    yymm,

    hs_code: hsCode,

    region_code: regionCode,

    region_name:
      regionCode === "ALL"
        ? "전체"
        : REGION_NAME_MAP[regionCode] || regionCode,

    product_name: productName,

    export_usd: 0,

    import_usd: 0,

    trade_balance_usd: 0,

    export_count: 0,

    import_count: 0

  };
}

function makeSummary(
  hsSgn,
  regionCode,
  yymm,
  row,
  fallback
) {

  return {

    yymm,

    hs_code: hsSgn,

    region_code: regionCode,

    region_name:
      REGION_NAME_MAP[regionCode] || regionCode,

    product_name:
      row.product_name || fallback || "",

    export_usd:
      cleanNumber(row.export_usd),

    import_usd:
      cleanNumber(row.import_usd),

    trade_balance_usd:
      cleanNumber(row.trade_balance_usd),

    export_count:
      cleanNumber(row.export_count),

    import_count:
      cleanNumber(row.import_count)

  };
}

// =====================================================
// 품목별 월별 지역별 데이터 수집
// 기존 체크포인트 키 그대로 유지
// =====================================================

async function collectHsMonthRegionData(
  client,
  hsSgn,
  months
) {

  const matrix = {};

  const checkpointKey =
    "hs102:pending:" + hsSgn;

  const cp = await client.query(
    `
    SELECT value
    FROM trade_meta
    WHERE key = $1
    `,
    [checkpointKey]
  );

  const saved = cp.rows[0]?.value || {};

  let dirty = 0;

  async function flush() {

    if (dirty > 0) {

      await upsertMeta(
        client,
        checkpointKey,
        saved
      );

      dirty = 0;
    }
  }

  let productNameFallback = "";

  let apiCallCount = 0;

  let reusedCount = 0;

  let checkpointCount = 0;

  for (const yymm of months) {

    matrix[yymm] = {};
  }

  for (const regionCode of CORE_REGION_CODES) {

    const existingSeries =
      await getExistingTimeseries(
        client,
        hsSgn,
        regionCode
      );

    // 기존 데이터 재사용

    for (const row of existingSeries) {

      const yymm = String(row.yymm || "");

      if (!months.includes(yymm)) continue;

      if (
        !productNameFallback &&
        row.product_name
      ) {
        productNameFallback = row.product_name;
      }

      matrix[yymm][regionCode] = {

        summary: makeSummary(
          hsSgn,
          regionCode,
          yymm,
          row,
          productNameFallback
        ),

        noRows: row.no_rows === true,
        detailItems: [],

        fresh: false

      };

      reusedCount++;
    }

    // 누락 월 수집

    for (const yymm of months) {

      if (
        matrix[yymm][regionCode]?.summary
      ) {
        continue;
      }

      const cell = yymm + ":" + regionCode;

      let items = saved[cell];

      if (!Array.isArray(items)) {

        try {

          items = await fetchTradeMonth({

            yymm,

            hsSgn,

            sidoCd: regionCode

          });

        } catch (e) {

          await flush();

          throw e;
        }

        saved[cell] = items;

        apiCallCount++;

        dirty++;

        if (dirty >= 24) {

          await flush();
        }

      } else {

        checkpointCount++;
      }

      const target = pickTotalLikeRow(items);

      if (
        !productNameFallback &&
        target.product_name
      ) {
        productNameFallback = target.product_name;
      }

      matrix[yymm][regionCode] = {

        summary: makeSummary(
          hsSgn,
          regionCode,
          yymm,
          target,
          productNameFallback
        ),
        noRows: items.length === 0,

        fresh: true,

        detailItems: items

      };
    }
  }

  await flush();

  console.log(
    `[${hsSgn}] reused=${reusedCount}` +
    ` checkpoint=${checkpointCount}` +
    ` api_calls=${apiCallCount}` +
    ` months=${months.length}` +
    ` regions=${CORE_REGION_CODES.length}`
  );

  return {

    matrix,

    productNameFallback,

    apiCallCount,

    reusedCount

  };
}

// =====================================================
// 품목별 캐시 생성
// =====================================================

async function buildOneHs(
  client,
  hsSgn,
  from = null,
  latestYymmOverride = null
) {

  const latestYymm =
    latestYymmOverride ||
    await findLatestAvailableYymm({ hsSgn });

  const effectiveFrom =
    from || getRollingFromYymm(latestYymm);

  const months = getMonthRange(
    effectiveFrom,
    latestYymm
  );

  const {
    matrix,
    productNameFallback
  } = await collectHsMonthRegionData(
    client,
    hsSgn,
    months
  );

  await client.query("BEGIN");

  try {

    // 최신 지역별 데이터

    const latestRegionRows =
      CORE_REGION_CODES.map(regionCode => {

        const row =
          matrix[latestYymm][regionCode].summary;

        return {

          region_code: regionCode,

          region_name:
            REGION_NAME_MAP[regionCode] ||
            regionCode,

          hs_code: hsSgn,

          product_name:
            row.product_name ||
            productNameFallback ||
            "",

          export_usd:
            row.export_usd || 0

        };
      });

    const totalExportUsd =
      latestRegionRows.reduce(
        (sum, cur) =>
          sum + (cur.export_usd || 0),
        0
      );

    const regionRows = [

      {
        region_code: "ALL",
        region_name: "전체",
        hs_code: hsSgn,
        product_name: productNameFallback || "",
        export_usd: totalExportUsd
      },

      ...latestRegionRows

    ];

    const regionFiltered = regionRows

      .filter(row => row.export_usd > 0)

      .sort((a, b) => {

        if (a.region_code === "ALL") return -1;

        if (b.region_code === "ALL") return 1;

        return b.export_usd - a.export_usd;
      });

    const regionPayload = {

      success: true,

      latest_yymm: latestYymm,

      hsSgn,

      total_export_usd: totalExportUsd,

      count: regionFiltered.length,

      items: regionFiltered.map(row => ({

        ...row,

        share_pct:

          row.region_code === "ALL"

            ? 100

            : totalExportUsd > 0

              ? Number(
                  (
                    row.export_usd /
                    totalExportUsd *
                    100
                  ).toFixed(2)
                )

              : 0

      }))

    };

    await upsertRegion(
      client,
      hsSgn,
      latestYymm,
      regionPayload
    );

    // 지역별 시계열 및 상세 데이터 저장

    for (const regionCode of CORE_REGION_CODES) {

      const timeseries = months.map(yymm => {

        const row =
          matrix[yymm][regionCode].summary;

        return {

          ...row,
          no_rows: !!matrix[yymm][regionCode].noRows,

          product_name:
            row.product_name ||
            productNameFallback ||
            ""

        };
      });

      const latestCell =
        matrix[latestYymm][regionCode];

      let latestDetailItems =
        latestCell.detailItems || [];

      if (
        latestDetailItems.length === 0 &&
        !latestCell.fresh
      ) {

        latestDetailItems =
          await getExistingDetailItems(
            client,
            hsSgn,
            regionCode,
            latestYymm
          );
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

      await upsertTimeseries(
        client,
        hsSgn,
        regionCode,
        latestYymm,
        timeseriesPayload
      );

      await upsertDetail(
        client,
        hsSgn,
        regionCode,
        latestYymm,
        detailPayload
      );
    }

    // 전체 시계열
    // 기존 8개 수집 지역의 합산값 유지

    const allTimeseries = months.map(yymm => {

      const summary = createEmptySummary(
        hsSgn,
        "ALL",
        yymm,
        productNameFallback
      );

      for (const regionCode of CORE_REGION_CODES) {

        const row =
          matrix[yymm][regionCode].summary;

        summary.export_usd +=
          row.export_usd || 0;

        summary.import_usd +=
          row.import_usd || 0;

        summary.trade_balance_usd +=
          row.trade_balance_usd || 0;

        summary.export_count +=
          row.export_count || 0;

        summary.import_count +=
          row.import_count || 0;

        if (
          !summary.product_name &&
          row.product_name
        ) {

          summary.product_name =
            row.product_name;
        }
      }

      return summary;
    });

    // 전체 최신 상세 데이터

    const allLatestDetailItems =
      CORE_REGION_CODES.map(regionCode => {

        const row =
          matrix[latestYymm][regionCode].summary;

        return {

          period: latestYymm,

          region_code: regionCode,

          region_name:
            REGION_NAME_MAP[regionCode] ||
            regionCode,

          hs_code: hsSgn,

          product_name:
            row.product_name ||
            productNameFallback ||
            "",

          export_usd: row.export_usd || 0,

          import_usd: row.import_usd || 0,

          trade_balance_usd:
            row.trade_balance_usd || 0,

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

    await upsertTimeseries(
      client,
      hsSgn,
      "ALL",
      latestYymm,
      allTimeseriesPayload
    );

    await upsertDetail(
      client,
      hsSgn,
      "ALL",
      latestYymm,
      allDetailPayload
    );

    if(months.length===TRADE_HISTORY_MONTHS)
      await client.query("DELETE FROM trade_meta WHERE key=$1",["hs102:pending:"+hsSgn]);
    await client.query("COMMIT");

  } catch (e) {

    await client.query("ROLLBACK");

    throw e;
  }

  return {

    hsSgn,

    latest_yymm: latestYymm,

    from: effectiveFrom

  };
}

// =====================================================
// 수출 증가율 순위
// =====================================================

function findSeriesRow(items, yymm) {

  return items.find(
    item => String(item.yymm) === String(yymm)
  ) || null;
}

async function buildGrowthRanking(client) {

  console.log("Building growth ranking...");

  const result = await client.query(
    `
    SELECT hs_code, latest_yymm, payload
    FROM trade_cache_timeseries
    WHERE region_code = 'ALL'
      AND hs_code = ANY($1::text[])
    `,
    [HS_LIST]
  );

  if (!result.rows.length) {

    console.warn(
      "[growth-ranking] no ALL timeseries rows"
    );

    return;
  }

  const latestYymm = result.rows

    .map(row => row.latest_yymm)

    .filter(Boolean)

    .sort()

    .reverse()[0];

  const prevMonthYymm =
    getPrevYymm(latestYymm);

  const prevYearYymm =
    getPrevYearYymm(latestYymm);

  const rows = [];

  for (const row of result.rows) {

    const payload = row.payload || {};

    const items = Array.isArray(payload.items)
      ? payload.items
      : [];

    const current = findSeriesRow(
      items,
      latestYymm
    );

    const prevMonth = findSeriesRow(
      items,
      prevMonthYymm
    );

    const prevYear = findSeriesRow(
      items,
      prevYearYymm
    );

    if (!current) continue;

    const currentAmount =
      cleanNumber(current.export_usd);

    const prevMonthAmount =
      cleanNumber(prevMonth?.export_usd);

    const prevYearAmount =
      cleanNumber(prevYear?.export_usd);

    if (currentAmount < GROWTH_MIN_AMOUNT_USD) {
      continue;
    }

    const momRate = calcGrowthRate(
      currentAmount,
      prevMonthAmount
    );

    const yoyRate = calcGrowthRate(
      currentAmount,
      prevYearAmount
    );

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

    .filter(row => row.yoy_rate !== null)

    .sort((a, b) => b.yoy_rate - a.yoy_rate)

    .slice(0, GROWTH_TOP_LIMIT);

  const mom_top5 = rows

    .filter(row => row.mom_rate !== null)

    .sort((a, b) => b.mom_rate - a.mom_rate)

    .slice(0, GROWTH_TOP_LIMIT);

  const yoy_bottom5 = rows

    .filter(row => row.yoy_rate !== null)

    .sort((a, b) => a.yoy_rate - b.yoy_rate)

    .slice(0, GROWTH_TOP_LIMIT);

  const mom_bottom5 = rows

    .filter(row => row.mom_rate !== null)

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

  await upsertGrowthRanking(
    client,
    latestYymm,
    payload
  );

  console.log("Growth ranking completed.");
}

// =====================================================
// 메인 수집 작업
// =====================================================

// ALL stays compatible with the original 8 regions. NATIONAL contains only
// fully collected months. July 2026 changes 29+46 to 12 (KCS 15101641).
async function extendNational(client,latest,from,budget){
  const stop=Math.min(CALL_LIMIT,calls+budget);
  const fields=['export_usd','import_usd','trade_balance_usd','export_count','import_count'];
  const rows=(await client.query(`SELECT hs_code,region_code,payload FROM trade_cache_timeseries
    WHERE region_code IN ('ALL','NATIONAL') AND hs_code=ANY($1::text[])`,[HS_LIST])).rows;
  const index=new Map(rows.map(r=>[r.hs_code+r.region_code,r.payload.items]));
  let count=0;
  for(const yymm of getMonthRange(from,latest).reverse()){
    const extra=['26','27','30','36','42','45','50',...(yymm<'202607'?['29','46']:['12'])];
    for(const hs of HS_LIST){
      const base=index.get(hs+'ALL')?.find(r=>r.yymm===yymm);
      const series=index.get(hs+'NATIONAL')||[];
      if(!base || series.some(r=>r.yymm===yymm))continue;
      if(calls+extra.length>stop){console.log('[national] added='+count);return;}
      const total={...base,region_code:'NATIONAL',region_name:'전국 시도 합계',
        regions:[...CORE_REGION_CODES,...extra]};
      for(const sidoCd of extra){
        const items=await fetchTradeMonth({yymm,hsSgn:hs,sidoCd});
        if(items.length>1&&!items.some(r=>!r.hs_code))throw Error('Ambiguous regional total');
        const row=pickTotalLikeRow(items);
        for(const k of fields)total[k]+=row[k];
        if(!total.product_name)total.product_name=items.find(r=>r.product_name)?.product_name||'';
      }
      const items=[...series.filter(r=>r.yymm>=from),total].sort((a,b)=>a.yymm.localeCompare(b.yymm));
      const end=items[items.length-1].yymm;
      await upsertTimeseries(client,hs,'NATIONAL',end,{success:true,hsSgn:hs,sidoCd:'NATIONAL',
        latest_yymm:end,from:items[0].yymm,to:end,count:items.length,items});
      index.set(hs+'NATIONAL',items);
      count++;
    }
  }
  console.log('[national] added='+count);
}

async function main() {

  const client = new Client({

    connectionString: process.env.DATABASE_URL,

    ssl: {
      rejectUnauthorized: false
    }

  });

  try {

    console.log(
      "========================================"
    );

    console.log(
      "DataScanner HS153 v1.5 START"
    );

    console.log(
      "========================================"
    );

    // 필수 환경변수 확인

    if (!process.env.CUSTOMS_SERVICE_KEY) {

      throw Error("Missing CUSTOMS_SERVICE_KEY");
    }

    if (!process.env.DATABASE_URL) {

      throw Error("Missing DATABASE_URL");
    }

    if (
      !Number.isSafeInteger(CALL_LIMIT) ||
      CALL_LIMIT < 1 ||
      !Number.isSafeInteger(TRADE_HISTORY_MONTHS) ||
      TRADE_HISTORY_MONTHS < 1 ||
      TRADE_HISTORY_MONTHS > 120
    ) {

      throw Error("Check trade limits");
    }

    if (
      !Number.isSafeInteger(MAX_RETRIES) ||
      MAX_RETRIES < 0 ||
      !Number.isFinite(REQUEST_DELAY_MS) ||
      REQUEST_DELAY_MS < 0 ||
      !Number.isFinite(HS_DELAY_MS) ||
      HS_DELAY_MS < 0
    ) {

      throw Error("Check retry and delay settings");
    }

    // HS코드 중복 및 형식 확인

    if (
      new Set(HS_LIST).size !== HS_LIST.length
    ) {

      throw Error("Duplicate HS codes");
    }

    if (
      HS_LIST.some(h => !/^\d{6}$/.test(h))
    ) {

      throw Error("Invalid HS code format");
    }

    console.log(
      `[HS153] total_codes=${HS_LIST.length}`
    );

    console.log(
      `[HS153] call_limit=${CALL_LIMIT}`
    );

    await client.connect();

    console.log("Database connected.");

    // 중복 실행 방지
    // 기존 잠금 번호 유지

    const lock = await client.query(
      "SELECT pg_try_advisory_lock(10212026) AS ok"
    );

    if (!lock.rows[0].ok) {

      console.log(
        "Another collector is running"
      );

      return;
    }

    await createTables(client);

    if (process.env.TRADE_FROM_YYMM) {

      console.warn(
        "[WARN] TRADE_FROM_YYMM is ignored. " +
        `Using rolling ${TRADE_HISTORY_MONTHS} months.`
      );
    }

    // 최신 기준월 탐색

    const latestYymm =
      await findLatestAvailableYymm({
        hsSgn: ""
      });

    const effectiveFrom =
      getRollingFromYymm(latestYymm);

    const months = getMonthRange(
      effectiveFrom,
      latestYymm
    );

    console.log(
      `[GLOBAL] latest_yymm=${latestYymm}`
    );

    console.log(
      `[GLOBAL] rolling_from=${effectiveFrom}` +
      ` history_months=${TRADE_HISTORY_MONTHS}`
    );

    console.log(
      `[PLAN] hs=${HS_LIST.length}, ` +
      `regions=${CORE_REGION_CODES.length}, ` +
      `months=${months.length}, ` +
      `max_possible_calls=${
        HS_LIST.length *
        CORE_REGION_CODES.length *
        months.length
      }`
    );

    // 기존 수집 데이터 확인

    const existing = await client.query(
      `
      SELECT hs_code, latest_yymm, payload->>'from' AS start_month,
             jsonb_array_length(payload->'items') AS n
      FROM trade_cache_timeseries
      WHERE region_code = 'ALL'
        AND hs_code = ANY($1::text[])
      `,
      [HS_LIST]
    );

    const seen = new Map(

      existing.rows.map(r => [
        r.hs_code,
        r.latest_yymm
      ])

    );

    console.log(
      `[HS153] existing_codes=${seen.size}`
    );

    console.log(
      `[HS153] new_codes=${
        HS_LIST.length - seen.size
      }`
    );

    // 기존 데이터보다 과거 기준월로 덮어쓰기 방지

    if (
      [...seen.values()].some(
        m => m > latestYymm
      )
    ) {

      throw Error(
        "Refusing to roll back existing reporting month"
      );
    }

    const records = new Map(existing.rows.map(r=>[r.hs_code,r]));
    const prior = HS_LIST.filter(h=>seen.has(h));
    const incoming = HS_LIST.filter(h=>!seen.has(h))
      .sort((a,b)=>Number(HS_LIST.indexOf(b)>=103)-Number(HS_LIST.indexOf(a)>=103));
    // Refresh current month without truncating any previously published series.
    const refresh = prior.filter(h=>seen.get(h)!==latestYymm);
    const staged = [...refresh,...incoming].map(h=>[h,
      records.get(h)?.start_month && records.get(h).start_month < latestYymm
        ? (records.get(h).start_month < effectiveFrom ? effectiveFrom : records.get(h).start_month)
        : latestYymm]);
    const history = [...prior,...incoming].filter(h=>{
      const r=records.get(h);
      return !r || r.start_month>effectiveFrom || (r.latest_yymm===latestYymm &&
        (r.start_month!==effectiveFrom || Number(r.n)!==months.length));
    });
    // Static priority from the curated product list, not a live WP lookup.
    // The 8-region series is published only after every cell of a stage is ready.
    const priority = '853400 330499 900130 848620 842710 210500 590220 842952 902213 730723 401110 840810 903082 902129 382219 730793 841810 841510 845011 845020 330610 340130 842211 851650 190230 330410 330420 330510 390210 401120 741011 850760 852351 854460 870340 870360 870380 400219 400220 890120 890190 850422 850421 842720 842951 540244 790111 740911 870460 853529 220300 842121 870830 870880 870894 300241 390120 390330 681511 847950 851220 851713 853224 854142 854143 392062'.split(' ');
    const rank = h => priority.includes(h) ? priority.indexOf(h) : priority.length;
    history.sort((a,b)=>rank(a)-rank(b));
    const queue = [...staged, [null,null]];
    const levels = [...new Set([9,15,24,TRADE_HISTORY_MONTHS])]
      .filter(n=>n<=TRADE_HISTORY_MONTHS);
    for (const n of levels) {
      const target = getRollingFromYymm(latestYymm,n);
      for (const h of history) {
        const old = records.get(h);
        // Prior windows must never be shortened just to hit a milestone.
        if (n!==TRADE_HISTORY_MONTHS && old?.start_month && old.start_month<=target) continue;
        queue.push([h,target]);
      }
    }
    console.log('[coverage] windows='+levels.join(',')+' jobs='+queue.length);
    const failedCodes=new Set();
    let errors = 0;

    let processed = 0;

    let pausedReason = "";

    // 품목별 순차 수집

    for (const [hs,start] of queue) {
      if(failedCodes.has(hs)) continue;

      if (calls >= CALL_LIMIT) {

        pausedReason = "request budget reached";

        console.log(
          "[HS153] Request budget reached"
        );

        break;
      }

      try {

        console.log(
          `[HS153] Processing ${hs} ` +
          `(${processed + 1}/${queue.length})`
        );

        if (!hs) {
          try {
            await extendNational(client,latestYymm,effectiveFrom,history.length ? 100 : CALL_LIMIT);
          } catch (e) {
            if (!(e instanceof Customs99)) throw e;
            console.warn("[national] deferred after repeated Customs 99; preserving cache and continuing core collection");
            pausedReason = "national deferred: Customs response code 99";
          }
          continue;
        }
        await buildOneHs(client,hs,start,latestYymm);
        processed++;

        console.log(
          `[HS153] Completed ${hs} ` +
          `calls=${calls}/${CALL_LIMIT}`
        );

      } catch (e) {
        failedCodes.add(hs);
        if (e instanceof Pause) {

          pausedReason = e.message;

          console.warn(
            "Paused:",
            e.message
          );

          if (
            e.message !== "request budget reached"
          ) {

            process.exitCode = 1;
          }

          break;
        }

        errors++;

        console.error(
          "Preserving previous cache",
          hs,
          e.message
        );

        if (errors >= 3) {

          console.error(
            "[HS153] Too many errors. Stopping safely."
          );

          break;
        }
      }

      if (calls < CALL_LIMIT) {

        await sleep(HS_DELAY_MS);
      }
    }

    // 최종 수집 현황 확인

    const done = await client.query(
      `
      SELECT
        hs_code,
        latest_yymm,
        payload->>'from' AS start_month
      FROM trade_cache_timeseries
      WHERE region_code = 'ALL'
        AND hs_code = ANY($1::text[])
      ORDER BY hs_code
      `,
      [HS_LIST]
    );

    const results = done.rows.map(r => ({

      hsSgn: r.hs_code,

      latest_yymm: r.latest_yymm,

      from: r.start_month

    }));

    const pending = HS_LIST.filter(

      h => !results.some(

        r =>
          r.hsSgn === h &&
          r.latest_yymm === latestYymm &&
          r.from === effectiveFrom

      )
    );

    const completedCount =
      HS_LIST.length - pending.length;

    const progress = (
      completedCount /
      HS_LIST.length *
      100
    ).toFixed(1);

    console.log(
      "========================================"
    );

    console.log(
      `[HS153] latest=${latestYymm}`
    );

    console.log(
      `[HS153] calls=${calls}/${CALL_LIMIT}`
    );

    console.log(
      `[HS153] completed=${completedCount}/${HS_LIST.length}`
    );

    console.log(
      `[HS153] progress=${progress}%`
    );

    console.log(
      `[HS153] pending=${pending.length}`
    );

    console.log(
      `[HS153] errors=${errors}`
    );

    if (pausedReason) {

      console.log(
        `[HS153] pause_reason=${pausedReason}`
      );
    }

    console.log(
      "========================================"
    );

    if (errors) {

      process.exitCode = 1;
    }

    // 최신 데이터가 하나도 없으면 기존 메타 유지

    if (

      !results.some(
        r => r.latest_yymm === latestYymm
      )

    ) {

      console.warn(
        "[HS153] No current reporting month data. Previous metadata preserved."
      );

      return;
    }

    // 워드프레스 연동 메타데이터 저장

    await upsertMeta(
      client,
      "latest",
      {

        success: true,

        generated_at:
          new Date().toISOString(),

        latest_yymm: latestYymm,

        from: effectiveFrom,

        history_months:
          TRADE_HISTORY_MONTHS,

        items: results,
        coverage_by_months: Object.fromEntries(levels.map(n=>[n,results.filter(r=>
          r.latest_yymm===latestYymm && r.from && r.from<=getRollingFromYymm(latestYymm,n)).length])),
        latest_ready_hs: results.filter(r=>r.latest_yymm===latestYymm).map(r=>r.hsSgn),
        all_regions: CORE_REGION_CODES,
        national_region_key: 'NATIONAL',
        amount_unit: 'source_raw',

        pending_hs: pending,

        complete: pending.length === 0,

        calls_this_run: calls,

        total_hs: HS_LIST.length,

        completed_hs: completedCount,

        pending_count: pending.length,

        progress_pct: Number(progress),

        error_count: errors,

        pause_reason: pausedReason,

        collector_version: "HS153-v1.5"

      }
    );

    // 수출 증가율 순위 업데이트

    await buildGrowthRanking(client);

    console.log(
      "Cron build completed."
    );

  } finally {

    await client.end().catch(() => {});
  }
}

// =====================================================
// 실행
// =====================================================

main()

  .then(() => {

    process.exit(
      process.exitCode || 0
    );

  })

  .catch(err => {

    console.error(
      "Cron build failed:",
      err.message
    );

    process.exit(1);

  });


