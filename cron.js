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

// HS 2022 · 6자리 / 기존 56개 + 신규 47개.
// 681510은 681511, 681512, 681513, 681519로 세분화. 883224는 제외.
// 기존 캐시 삭제나 합산은 하지 않습니다. ALL은 위 수집 대상 8개 시도의 합계입니다.
const HS_LIST = [
  // =====================================================
// DataScanner HS153
// 기존 103개 + 신규 50개
// 기존 수집 데이터 및 체크포인트 유지
// =====================================================

const HS_LIST = [

  // 기존 HS코드 103개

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

  // =====================================================
  // 2차 확장 신규 HS코드 50개
  // =====================================================

  // 섬유 / 타이어코드
  "590220", // 폴리에스터 타이어코드
  "540244", // 합성 탄성 필라멘트사
  "540247", // 기타 폴리에스터 필라멘트사

  // 건설기계 / 산업차량
  "842710", // 전동 지게차
  "842720", // 기타 자주식 지게차
  "842951", // 프런트엔드 로더
  "842952", // 360도 회전식 굴착기 등

  // 의료기기
  "900130", // 콘택트렌즈
  "902213", // 치과용 엑스레이(CT 제외)
  "901849", // 기타 치과용 기기

  // 음식료
  "210500", // 아이스크림 및 빙과
  "170490", // 기타 설탕과자
  "180632", // 기타 초콜릿바
  "190532", // 와플 및 웨이퍼
  "200899", // 기타 조제 과실
  "210111", // 커피 추출물 및 농축물
  "210112", // 커피 기반 조제품
  "220300", // 맥주

  // 화장품 / 생활용품
  "330300", // 향수 및 화장수
  "330610", // 치약
  "340111", // 화장용 고형 비누
  "340130", // 피부 세정용 액상 및 크림 제품

  // 조선 기자재 / 금속
  "730723", // 스테인리스 맞대기용접 관이음쇠
  "730793", // 기타 철강 맞대기용접 관이음쇠
  "790111", // 고순도 비합금 아연
  "740911", // 정제구리판 및 대(코일형)
  "721049", // 기타 아연도금 평판압연강판
  "740311", // 정제구리 음극
  "741110", // 정제구리관
  "760711", // 압연 알루미늄박

  // 화학 / 소재
  "391990", // 기타 접착성 플라스틱판
  "392062", // PET 필름
  "400219", // 기타 스티렌부타디엔고무
  "400220", // 부타디엔고무

  // 가전 / 산업기계
  "841810", // 냉장냉동고
  "841510", // 고정형 에어컨
  "845011", // 전자동 세탁기 10kg 이하
  "845020", // 세탁기 10kg 초과
  "841430", // 냉동기기용 압축기
  "841480", // 기타 기체 압축기
  "842121", // 물 여과 및 정화기
  "842211", // 가정용 식기세척기
  "851650", // 전자레인지

  // 전력기기
  "850421", // 액체 유전체 변압기 650kVA 이하
  "853521", // 자동 차단기 1kV 초과 72.5kV 미만
  "853529", // 자동 차단기 72.5kV 이상

  // 자동차 / 자동차 부품
  "870460", // 전기화물차
  "870830", // 자동차 제동장치 및 부분품
  "870880", // 자동차 현가장치 및 부분품
  "870894"  // 자동차 조향장치 및 부분품

];

const TRADE_HISTORY_MONTHS = Number(process.env.TRADE_HISTORY_MONTHS || 36);

const REQUEST_DELAY_MS = Number(process.env.REQUEST_DELAY_MS || 1000);
const HS_DELAY_MS = Number(process.env.HS_DELAY_MS || 2000);
const MAX_RETRIES = Number(process.env.MAX_RETRIES || 3);

const GROWTH_MIN_AMOUNT_USD = Number(process.env.GROWTH_MIN_AMOUNT_USD || 1000000);
const GROWTH_TOP_LIMIT = Number(process.env.GROWTH_TOP_LIMIT || 5);

// 한 번 실행할 때의 한도입니다. 계정의 일일 한도와 실행 횟수에 맞춰 설정하세요.
const CALL_LIMIT = Number(process.env.TRADE_MAX_CALLS_PER_RUN || 600);
let calls = 0;
class Pause extends Error {}
function checkMonth(m) {
  if (!/^20[0-9]{2}(0[1-9]|1[0-2])$/.test(String(m))) throw Error('Invalid YYYYMM');
  return String(m);
}

function cleanNumber(value) {
  if (value === undefined || value === null || value === "") return 0;
  return Number(String(value).replace(/,/g, "").trim()) || 0;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchWithRetry(url, options, maxRetries = MAX_RETRIES) {
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    if (calls >= CALL_LIMIT) throw new Pause("request budget reached");
    calls++;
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

      if (status === 429 || status === 401 || status === 403) throw new Pause('HTTP '+status);
      throw Error('Customs request failed: '+(status || 'network'));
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
    const header = parsed?.response?.header;
    const rc = String(header?.resultCode ?? '').trim();
    const body = parsed?.response?.body;
    if (!['0','00','000','0000'].includes(rc)) {
      throw new Pause('Customs response code '+(rc || 'missing'));
    }
    if (!body || typeof body !== 'object') throw Error('Missing body');
    const raw = extractItems(parsed);
    if (!raw.length && String(body.totalCount) !== '0') throw Error('Ambiguous empty response');
    if (hsSgn && Number(body.totalCount)>raw.length) throw Error('Truncated response');
    for(const item of raw){
      if (!item || typeof item!=='object' || !['expUsdAmt','impUsdAmt'].some(k=>item[k]!=null&&String(item[k]).trim()!=='')) throw Error('Missing amounts');
      for(const k of ['expUsdAmt','impUsdAmt','cmtrBlncAmt','expLnCnt','impLnCnt']){
        if(item[k]!=null && !Number.isFinite(Number(String(item[k]).replace(/,/g,''))))throw Error('Bad numeric field');
      }
    }
    return raw.map(mapItem);
  } catch (err) {
    console.error('[fetchTradeMonth]',yymm,hsSgn,sidoCd,err.message);
    throw err;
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
    return checkMonth(process.env.TRADE_FIXED_LATEST_YYMM);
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

  throw Error("No confirmed reporting month");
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
  // 기존 trade_meta에 수집 중인 품목의 정상 응답만 임시 저장합니다.
  const checkpointKey = 'hs102:pending:' + hsSgn;
  const cp = await client.query('SELECT value FROM trade_meta WHERE key=$1',[checkpointKey]);
  const saved = cp.rows[0]?.value || {};
  let dirty = 0;
  async function flush() {
    if (dirty) await upsertMeta(client, checkpointKey, saved);
    dirty = 0;
  }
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

      const cell = yymm + ':' + regionCode;
      let items = saved[cell];
      if (!Array.isArray(items)) {
        try { items = await fetchTradeMonth({ yymm, hsSgn, sidoCd: regionCode }); }
        catch(e){ await flush(); throw e; }
        saved[cell]=items;
        apiCallCount++;
        if (++dirty>=24) await flush();
      }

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
        fresh: true, detailItems: items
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

  // DB 쓰기만 트랜잭션으로 묶고 API 대기 중에는 잠그지 않습니다.
  await client.query('BEGIN');
  try {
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

    if (latestDetailItems.length === 0 && !matrix[latestYymm][regionCode].fresh) {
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

  await client.query('DELETE FROM trade_meta WHERE key=$1', ['hs102:pending:'+hsSgn]);
  await client.query('COMMIT');
  } catch(e) { await client.query('ROLLBACK');throw e; }
  return {hsSgn,latest_yymm:latestYymm,from:effectiveFrom};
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
    WHERE region_code = 'ALL' AND hs_code=ANY($1::text[])
    `, [HS_LIST]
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
    if (!process.env.CUSTOMS_SERVICE_KEY) throw Error('Missing CUSTOMS_SERVICE_KEY');
    if (!Number.isSafeInteger(CALL_LIMIT)||CALL_LIMIT<1||!Number.isSafeInteger(TRADE_HISTORY_MONTHS)||TRADE_HISTORY_MONTHS<1||TRADE_HISTORY_MONTHS>120) throw Error('Check trade limits');
    await client.connect();
    const lock=await client.query("SELECT pg_try_advisory_lock(10212026) AS ok");
    if(!lock.rows[0].ok){ console.log('Another collector is running');return; }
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

    const existing=await client.query("SELECT hs_code,latest_yymm FROM trade_cache_timeseries WHERE region_code='ALL' AND hs_code=ANY($1::text[])",[HS_LIST]);
    const seen=new Map(existing.rows.map(r=>[r.hs_code,r.latest_yymm]));
    if ([...seen.values()].some(m=>m>latestYymm)) throw Error('Refusing to roll back an existing reporting month');
    const queue=[...HS_LIST].sort((a,b)=>Number(seen.has(b))-Number(seen.has(a)));
    let errors=0;
    for (const hs of queue) {
      if(calls>=CALL_LIMIT)break;
      try {
        await buildOneHs(client,hs,effectiveFrom,latestYymm);
        console.log('Completed',hs);
      } catch(e) {
        if(e instanceof Pause){
          console.warn('Paused:',e.message);
          if(e.message!=='request budget reached')process.exitCode=1;
          break;
        }
        errors++;
        console.error('Preserving previous cache',hs,e.message);
        if(errors>=3)break;
      }
      if(calls<CALL_LIMIT)await sleep(HS_DELAY_MS);
    }
    const done=await client.query("SELECT hs_code,latest_yymm,payload->>'from' AS start_month FROM trade_cache_timeseries WHERE region_code='ALL' AND hs_code=ANY($1::text[]) ORDER BY hs_code",[HS_LIST]);
    const results=done.rows.map(r=>({hsSgn:r.hs_code,latest_yymm:r.latest_yymm,from:r.start_month}));
    const pending=HS_LIST.filter(h=>!results.some(r=>r.hsSgn===h&&r.latest_yymm===latestYymm&&r.from===effectiveFrom));
    console.log('[HS102] calls='+calls+' pending='+pending.length+' errors='+errors);
    if(errors) process.exitCode=1;
    if(!results.some(r=>r.latest_yymm===latestYymm))return;
    await upsertMeta(client,'latest',{
      success:true,generated_at:new Date().toISOString(),latest_yymm:latestYymm,
      from:effectiveFrom,history_months:TRADE_HISTORY_MONTHS,items:results,
      pending_hs:pending,complete:pending.length===0,calls_this_run:calls
    });
    await buildGrowthRanking(client);

    console.log("Cron build completed.");
  } finally {
    await client.end().catch(() => {});
  }
}

main()
  .then(() => process.exit(process.exitCode || 0))
  .catch((err) => {
    console.error("Cron build failed:", err);
    process.exit(1);
  });

