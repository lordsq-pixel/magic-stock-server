/**
 * KIS Proxy Server (Mock Trading) - 안정형 (RateLimit 방어 + Name 매핑)
 *
 * ✅ 해결한 것
 * 1) 초당 제한(EGW00201) 방어:
 *    - KIS 호출은 순차(Queue)
 *    - 호출 최소 간격 800ms
 *    - 종목별 캐시 8초
 *    - 제한 걸리면 백오프(2.5초) + 캐시/대체값으로 UI 유지
 * 2) 종목명 UNKNOWN 해결:
 *    - code->name 매핑(추가 API 호출 없이)
 *
 * 실행:
 * 1) npm init -y
 * 2) npm i express cors dotenv
 * 3) node server.js
 *
 * .env:
 * KIS_BASE_URL=https://openapivts.koreainvestment.com:29443
 * KIS_APP_KEY=...
 * KIS_APP_SECRET=...
 * PORT=5000
 */

const express = require("express");
const cors = require("cors");
const dotenv = require("dotenv");

dotenv.config();

const app = express();
app.use(cors());
app.use(express.json());

const {
  KIS_BASE_URL = "https://openapivts.koreainvestment.com:29443",
  KIS_APP_KEY,
  KIS_APP_SECRET,
  PORT = 5000,
} = process.env;

if (!KIS_APP_KEY || !KIS_APP_SECRET) {
  console.warn("⚠️ KIS_APP_KEY / KIS_APP_SECRET 이(가) 없습니다. /api/stocks 는 더미로 동작합니다.");
}

/* ---------------------------
   Token Cache
--------------------------- */
let accessToken = null;
let tokenExpiredAt = 0;

async function getAccessToken() {
  const now = Date.now();
  if (accessToken && now < tokenExpiredAt - 30_000) return accessToken;

  if (!KIS_APP_KEY || !KIS_APP_SECRET) {
    accessToken = "DUMMY";
    tokenExpiredAt = now + 60_000;
    return accessToken;
  }

  const url = `${KIS_BASE_URL}/oauth2/tokenP`;
  const body = {
    grant_type: "client_credentials",
    appkey: KIS_APP_KEY,
    appsecret: KIS_APP_SECRET,
  };

  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });

  if (!res.ok) {
    const txt = await res.text();
    throw new Error(`TOKEN_FAIL ${res.status}: ${txt}`);
  }

  const data = await res.json();
  accessToken = data.access_token;

  const expiresInSec = Number(data.expires_in || 0);
  tokenExpiredAt = now + (expiresInSec ? expiresInSec * 1000 : 60 * 60 * 1000);

  return accessToken;
}

/* ---------------------------
   Name Map (UNKNOWN 방지)
--------------------------- */
const CODE_NAME = {
  "005930": "삼성전자",
  "000660": "SK하이닉스",
  "051910": "LG화학",
  "005380": "현대차",
  "035420": "NAVER",
  "035720": "카카오",
  "068270": "셀트리온",
  "105560": "KB금융",
  "055550": "신한지주",
  "096770": "SK이노베이션",
};

/* ---------------------------
   Rate Limit Guard
--------------------------- */
const MIN_KIS_INTERVAL_MS = 800; // ✅ 더 천천히 (초당 제한 방어)
const CACHE_TTL_MS = 8000;       // ✅ 캐시 8초 (프론트가 자주 호출해도 KIS 덜 호출)

let globalBackoffUntil = 0;

const cache = new Map(); // code -> { data, ts }

let queue = Promise.resolve();
let lastKisCallAt = 0;

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function isRateLimitError(errMsg) {
  const s = String(errMsg || "");
  return s.includes("EGW00201") || s.includes("초당 거래건수");
}

function enqueueKisCall(fn) {
  queue = queue.then(async () => {
    const now = Date.now();

    if (now < globalBackoffUntil) {
      await sleep(globalBackoffUntil - now);
    }

    const wait = Math.max(0, MIN_KIS_INTERVAL_MS - (Date.now() - lastKisCallAt));
    if (wait > 0) await sleep(wait);

    lastKisCallAt = Date.now();
    return fn();
  });

  return queue;
}

/* ---------------------------
   KIS Fetch
--------------------------- */
async function kisFetchQuoteRaw(stockCode) {
  // 키 없으면 더미
  if (!KIS_APP_KEY || !KIS_APP_SECRET) {
    const price = Math.floor(10000 + Math.random() * 300000);
    const prev = price - Math.floor((Math.random() - 0.5) * 5000);
    const change = price - prev;
    const changeRate = ((change / prev) * 100).toFixed(2);

    return {
      code: stockCode,
      name: CODE_NAME[stockCode] || "DUMMY",
      stck_prpr: String(price),
      prdy_vrss: String(change),
      prdy_ctrt: String(changeRate),
      pbr: (0.5 + Math.random() * 1.2).toFixed(2),
      bps: String(Math.floor(price * (1.0 + Math.random()))),
      stck_hgpr: String(price + 500),
      stck_lwpr: String(price - 500),
      acml_tr_pbmn: String(Math.floor(1e10 + Math.random() * 5e10)),
      hgpr_week52: String(Math.floor(price * 1.3)),
      lwpr_week52: String(Math.floor(price * 0.7)),
    };
  }

  const token = await getAccessToken();

  // 국내주식 현재가 조회 (VTS/실전 환경에 따라 TR_ID 등이 다를 수 있음)
  const url =
    `${KIS_BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-price` +
    `?FID_COND_MRKT_DIV_CODE=J&FID_INPUT_ISCD=${encodeURIComponent(stockCode)}`;

  const res = await fetch(url, {
    method: "GET",
    headers: {
      "Content-Type": "application/json",
      authorization: `Bearer ${token}`,
      appkey: KIS_APP_KEY,
      appsecret: KIS_APP_SECRET,
      tr_id: "FHKST01010100",
      custtype: "P",
    },
  });

  const data = await res.json();
  if (!res.ok) {
    throw new Error(`KIS_FAIL ${res.status}: ${JSON.stringify(data)}`);
  }

  const out = data.output || data.output1 || data;

  return {
    code: stockCode,
    // ✅ 종목명은 응답에 없을 수 있어도, 매핑으로 채움
    name: out?.hts_kor_isnm || out?.prdt_abrv_name || CODE_NAME[stockCode] || "UNKNOWN",
    stck_prpr: out?.stck_prpr,
    prdy_vrss: out?.prdy_vrss,
    prdy_ctrt: out?.prdy_ctrt,
    pbr: out?.pbr,
    bps: out?.bps,
    stck_hgpr: out?.stck_hgpr,
    stck_lwpr: out?.stck_lwpr,
    acml_tr_pbmn: out?.acml_tr_pbmn,
    hgpr_week52: out?.hgpr_week52,
    lwpr_week52: out?.lwpr_week52,
  };
}

async function kisFetchQuoteSafe(stockCode) {
  const now = Date.now();

  // 1) 캐시 우선
  const cached = cache.get(stockCode);
  if (cached && now - cached.ts < CACHE_TTL_MS) {
    return cached.data;
  }

  try {
    // 2) 실제 호출은 큐로 순차 실행
    const data = await enqueueKisCall(() => kisFetchQuoteRaw(stockCode));

    cache.set(stockCode, { data, ts: Date.now() });
    return data;

  } catch (e) {
    const msg = String(e?.message || e);

    // 3) 초당 제한이면: 더 강하게 쉬기 + 캐시 있으면 캐시로 응답
    if (isRateLimitError(msg)) {
      globalBackoffUntil = Date.now() + 2500; // ✅ 2.5초 백오프

      if (cached) return cached.data;

      // 캐시가 없으면 안전 대체값(종목명은 유지)
      const price = Math.floor(10000 + Math.random() * 300000);
      const fallback = {
        code: stockCode,
        name: CODE_NAME[stockCode] || "RATE_LIMIT_FALLBACK",
        stck_prpr: String(price),
        prdy_vrss: "0",
        prdy_ctrt: "0.00",
        pbr: "0.99",
        bps: String(Math.floor(price * 1.2)),
        stck_hgpr: String(price),
        stck_lwpr: String(price),
        acml_tr_pbmn: "0",
        hgpr_week52: String(Math.floor(price * 1.3)),
        lwpr_week52: String(Math.floor(price * 0.7)),
      };

      cache.set(stockCode, { data: fallback, ts: Date.now() });
      return fallback;
    }

    throw e;
  }
}

/* ---------------------------
   Routes
--------------------------- */
app.get("/api/health", (req, res) => {
  res.json({ ok: true, time: new Date().toISOString() });
});

const DEFAULT_CODES = [
  "005930",
  "000660",
  "051910",
  "005380",
  "035420",
  "035720",
  "068270",
  "105560",
  "055550",
  "096770",
];

app.get("/api/stocks", async (req, res) => {
  try {
    const codes = (req.query.codes ? String(req.query.codes).split(",") : DEFAULT_CODES)
      .map((s) => s.trim())
      .filter(Boolean)
      .slice(0, 20);

    // ✅ 절대 Promise.all(동시) 금지 — 순차로만
    const items = [];
    for (const code of codes) {
      const q = await kisFetchQuoteSafe(code);
      items.push(q);
    }

    res.json({ ok: true, items });
  } catch (e) {
    res.status(500).json({ ok: false, error: String(e?.message || e) });
  }
});

app.listen(Number(PORT), () => {
  console.log(`✅ Server running on http://localhost:${PORT}`);
});
