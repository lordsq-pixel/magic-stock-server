/**
 * KIS Proxy Server (Smart Polling Version)
 *
 * [최적화 변경점]
 * 1. 스마트 속도 조절 (Smart Rate Limiting):
 * - 무조건 0.65초를 쉬는 게 아니라, '초당 2회' 제한을 꽉 채워서 최대한 빠르게 수집합니다.
 * - API 호출이 빠르면 100개도 약 50초 -> 30~40초 정도로 단축 가능.
 * 2. 사이클 타임 로그:
 * - 한 바퀴 도는 데 몇 초가 걸렸는지 콘솔에 찍어줍니다.
 * - 이 시간이 "20초"를 넘어가면 종목을 줄이시는 게 좋습니다.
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

// ==========================================
// 1. 감시할 종목 리스트 (핵심 주도주 40개 엄선)
// * 너무 많으면 데이터가 늦게 갱신됩니다. (권장: 30~40개)
// ==========================================
const WATCH_LIST = [
  // [반도체 / AI 하드웨어]
  "005930", // 삼성전자
  "000660", // SK하이닉스
  "042700", // 한미반도체
  "007660", // 이수페타시스
  "403870", // HPSP
  "000990", // DB하이텍

  // [2차전지 / 에코프로 형제]
  "086520", // 에코프로
  "247540", // 에코프로비엠
  "005490", // POSCO홀딩스
  "003670", // 포스코퓨처엠
  "001570", // 금양
  "373220", // LG에너지솔루션
  "051910", // LG화학

  // [바이오 / 제약 대장]
  "068270", // 셀트리온
  "196170", // 알테오젠
  "028300", // HLB
  "000100", // 유한양행
  "328130", // 루닛

  // [로봇 / AI / 플랫폼]
  "277810", // 레인보우로보틱스
  "446360", // 두산로보틱스
  "035420", // NAVER
  "035720", // 카카오

  // [방산 / 전력 / 기계]
  "012450", // 한화에어로스페이스
  "042660", // 한화오션
  "010120", // LS ELECTRIC
  "034020", // 두산에너빌리티
  "005380", // 현대차

  // [엔터 / 게임 / 기타 급등끼]
  "041510", // 에스엠
  "035900", // JYP Ent.
  "259960", // 크래프톤
  "011200", // HMM
  "010130", // 고려아연
  "305720", // 현대오토에버
  "214150", // 클래시스
  "020150"  // 롯데에너지머티리얼즈
];

// 종목명 매핑 (API 실패/지연 시 비상용)
const NAME_MAP = {
  "005930": "삼성전자", "000660": "SK하이닉스", "086520": "에코프로", "005490": "POSCO홀딩스",
  "042700": "한미반도체", "028300": "HLB", "196170": "알테오젠", "277810": "레인보우로보틱스",
  "012450": "한화에어로스페이스", "001570": "금양"
};

// ==========================================
// 2. 인메모리 DB
// ==========================================
let stockStore = {};

/* ---------------------------
   토큰 관리
--------------------------- */
let accessToken = null;
let tokenExpiredAt = 0;

async function getAccessToken() {
  const now = Date.now();
  if (accessToken && now < tokenExpiredAt - 30_000) return accessToken;

  if (!KIS_APP_KEY || !KIS_APP_SECRET) return "DUMMY";

  try {
    const url = `${KIS_BASE_URL}/oauth2/tokenP`;
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        grant_type: "client_credentials",
        appkey: KIS_APP_KEY,
        appsecret: KIS_APP_SECRET,
      }),
    });
    if (!res.ok) throw new Error(`Token Error: ${res.status}`);
    const data = await res.json();
    accessToken = data.access_token;
    tokenExpiredAt = now + (data.expires_in * 1000);
    return accessToken;
  } catch (e) {
    console.error("Token Fetch Failed:", e.message);
    return "DUMMY";
  }
}

/* ---------------------------
   단일 종목 Fetch
--------------------------- */
async function fetchOneStock(code) {
  if (!KIS_APP_KEY || !KIS_APP_SECRET) {
    // 더미 모드: 변동성 시뮬레이션
    const p = Math.floor(10000 + Math.random() * 200000);
    const ch = Math.floor((Math.random() - 0.5) * 5000);
    return {
      code,
      name: NAME_MAP[code] || `종목_${code}`,
      stck_prpr: String(p),
      prdy_vrss: String(ch),
      prdy_ctrt: ((ch/p)*100).toFixed(2),
      acml_tr_pbmn: String(Math.floor(Math.random() * 100000000000)),
      stck_hgpr: String(p + Math.abs(ch) + 500),
      stck_lwpr: String(p - Math.abs(ch) - 500),
      isDummy: true
    };
  }

  const token = await getAccessToken();
  const url = `${KIS_BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-price?FID_COND_MRKT_DIV_CODE=J&FID_INPUT_ISCD=${code}`;
  
  const res = await fetch(url, {
    headers: {
      "Content-Type": "application/json",
      authorization: `Bearer ${token}`,
      appkey: KIS_APP_KEY,
      appsecret: KIS_APP_SECRET,
      tr_id: "FHKST01010100",
      custtype: "P",
    }
  });

  if (!res.ok) throw new Error(`KIS ${res.status}`);
  const json = await res.json();
  const out = json.output;
  if (!out) throw new Error("No Output");

  return {
    code,
    name: out.hts_kor_isnm || out.prdt_abrv_name || NAME_MAP[code] || "Unknown",
    stck_prpr: out.stck_prpr,
    prdy_vrss: out.prdy_vrss,
    prdy_ctrt: out.prdy_ctrt,
    acml_tr_pbmn: out.acml_tr_pbmn,
    stck_hgpr: out.stck_hgpr,
    stck_lwpr: out.stck_lwpr,
  };
}

/* ---------------------------
   백그라운드 워커 (스마트 타이머)
--------------------------- */
function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

// KIS API 제한: 초당 약 2회 (안전율 고려하여 500ms 간격 시도, 에러 시 백오프)
// 너무 빠르면 429나 EGW 에러 뜸 -> 그때 늘림
let REQUEST_INTERVAL = 500; 

async function backgroundLoop() {
  console.log(`🚀 Background Worker Started. Watching ${WATCH_LIST.length} stocks...`);
  
  let index = 0;
  let loopStart = Date.now();

  while (true) {
    // 사이클 시작 체크
    if (index === 0) {
      const now = Date.now();
      const duration = (now - loopStart) / 1000;
      if (duration > 1) {
        console.log(`[Cycle] ${WATCH_LIST.length}개 갱신 완료: ${duration.toFixed(1)}초 소요`);
        if (duration > 30) console.warn("⚠️ 경고: 한 바퀴 도는 데 30초 이상 걸림! 종목 수를 줄이세요.");
      }
      loopStart = now;
    }

    const code = WATCH_LIST[index];
    
    try {
      const data = await fetchOneStock(code);
      stockStore[code] = data;
      // 성공하면 속도 유지 또는 조금 빠르게
      if (REQUEST_INTERVAL > 400) REQUEST_INTERVAL -= 5; 
    } catch (e) {
      console.error(`[Fail] ${code}: ${e.message}`);
      // 실패(제한 걸림) 시 속도 늦춤
      if (String(e.message).includes("EGW") || String(e.message).includes("429")) {
        console.warn("⚠️ API Rate Limit Hit! Slowing down...");
        REQUEST_INTERVAL = 1000; // 1초로 확 늦춤
        await sleep(2000); // 2초 휴식
      }
    }

    index = (index + 1) % WATCH_LIST.length;
    
    // 스마트 딜레이
    await sleep(REQUEST_INTERVAL);
  }
}

backgroundLoop();

/* ---------------------------
   API Routes
--------------------------- */
app.get("/api/health", (req, res) => {
  res.json({ ok: true, count: Object.keys(stockStore).length });
});

app.get("/api/stocks", (req, res) => {
  const items = Object.values(stockStore);
  items.sort((a, b) => Number(b.acml_tr_pbmn || 0) - Number(a.acml_tr_pbmn || 0));
  res.json({ ok: true, total: items.length, items });
});

app.listen(Number(PORT), () => {
  console.log(`✅ Server running on http://localhost:${PORT}`);
});
