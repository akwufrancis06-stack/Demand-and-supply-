'use strict';

const path = require('path');
const express = require('express');
const WebSocket = require('ws');

const app = express();
app.use(express.json());

const PORT = Number(process.env.PORT || 3000);
const DERIV_WS_URL = 'wss://api.derivws.com/trading/v1/options/ws/public';
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN || '';
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID || '';
const TWELVE_DATA_API_KEY = process.env.TWELVE_DATA_API_KEY || '';
// Optional second Twelve Data key used ONLY for the Nasdaq stocks. It has its own daily and
// per-minute limits, so the stocks cannot use up the crypto allowance. If it is not set,
// stocks share TWELVE_DATA_API_KEY with crypto.
const TWELVE_DATA_API_KEY_STOCKS = process.env.TWELVE_DATA_API_KEY_STOCKS || '';
// Optional. If set, the dashboard and /api/status require this token.
const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || '';

const SCAN_INTERVAL_MS = Math.max(60_000, Number(process.env.SCAN_INTERVAL_MS || 300_000));
const REQUEST_TIMEOUT_MS = 25_000;
const REQUEST_GAP_MS = Math.max(100, Number(process.env.REQUEST_GAP_MS || 250));
const TICK_SUBSCRIBE_GAP_MS = 200;
// Twelve Data free plan allows 8 requests per minute. 8 seconds between requests stays under that.
const TD_GAP_MS = Math.max(1000, Number(process.env.TD_GAP_MS || 8000));
// The free Twelve Data plan also allows only 800 requests PER DAY. The bot stops at this
// budget (and shows "Paused") instead of running into errors. Raise it only if your plan
// has a higher daily limit.
const TD_DAILY_BUDGET = Math.max(10, Number(process.env.TD_DAILY_BUDGET || 750));
// Crypto candles come from Twelve Data, so crypto is scanned on a slower schedule than forex.
const CRYPTO_SCAN_INTERVAL_MS = Math.max(SCAN_INTERVAL_MS, Number(process.env.CRYPTO_SCAN_INTERVAL_MIN || 20) * 60_000);

// Nasdaq stocks: candles come from Twelve Data too. They are only scanned while the US market
// is open (see usMarketOpen), on their own schedule, so they use fewer requests.
// STOCK_SYMBOLS: comma-separated list of Nasdaq tickers. Set STOCK_SYMBOLS= (empty) to turn stocks off.
const STOCK_LIST = String(process.env.STOCK_SYMBOLS === undefined ? 'AAPL,TSLA,NVDA,AMZN' : process.env.STOCK_SYMBOLS)
  .split(',').map(s => s.trim().toUpperCase()).filter(Boolean);
// Default: every 5 minutes when the stocks have their own key (TWELVE_DATA_API_KEY_STOCKS),
// every 30 minutes when they share the crypto key, so they cannot use up its daily limit.
const STOCK_SCAN_INTERVAL_MS = Math.max(SCAN_INTERVAL_MS, Number(process.env.STOCK_SCAN_INTERVAL_MIN || (TWELVE_DATA_API_KEY_STOCKS ? 5 : 30)) * 60_000);
const STOCKS = STOCK_LIST;

const CONFIRMATION_MAX_AGE_MS = 30 * 60 * 1000;
const RR = 2;
const ATR_PERIOD = 14;

/* =========================================================
   TIMEFRAMES
========================================================= */

// Every timeframe a zone can be built from.
// seconds: Deriv granularity. tdInterval: Twelve Data interval name.
// maxAgeBars: how many bars old a structure break can be and still make a zone.
const ZONE_TIMEFRAMES = [
  { label: '5M',  seconds: 300,   tdInterval: '5min',  maxAgeBars: 288 }, // about 1 day
  { label: '15M', seconds: 900,   tdInterval: '15min', maxAgeBars: 120 }, // about 30 hours
  { label: '30M', seconds: 1800,  tdInterval: '30min', maxAgeBars: 96 },  // about 2 days
  { label: '1H',  seconds: 3600,  tdInterval: '1h',    maxAgeBars: 120 }, // about 5 days
  // 2H and 3H are built from the 1H candles (aligned to 00:00 UTC) and used for CRT only,
  // not for zones. They need no extra requests.
  { label: '2H',  seconds: 7200,  tdInterval: '2h',    maxAgeBars: 0, zones: false, derivedFrom: '1H' },
  { label: '3H',  seconds: 10800, tdInterval: '3h',    maxAgeBars: 0, zones: false, derivedFrom: '1H' },
  { label: '4H',  seconds: 14400, tdInterval: '4h',    maxAgeBars: 60 },  // about 10 days
  // 6H and 8H are also built from the 1H candles (aligned to 00:00 UTC: 6H opens at 00, 06, 12
  // and 18; 8H opens at 00, 08 and 16) and used for CRT only, not for zones. They need no
  // extra requests. They are kept in this position so CRT timeframes stay in ascending order.
  { label: '6H',  seconds: 21600, tdInterval: '6h',    maxAgeBars: 0, zones: false, derivedFrom: '1H' },
  { label: '8H',  seconds: 28800, tdInterval: '8h',    maxAgeBars: 0, zones: false, derivedFrom: '1H' },
  { label: '1D',  seconds: 86400, tdInterval: '1day',  maxAgeBars: 30 },  // about 30 days
  // 1W is built from the daily candles (Deriv has no weekly data) and is used for CRT only,
  // not for zones. It needs no extra requests.
  { label: '1W',  seconds: 604800, tdInterval: '1week', maxAgeBars: 0, zones: false, derivedFrom: '1D' },
  // MN (monthly) is also built from the daily candles (calendar months, UTC) and is CRT only.
  { label: 'MN',  seconds: 2592000, tdInterval: '1month', maxAgeBars: 0, zones: false, derivedFrom: '1D' }
];

// The 5M timeframe is also used for rejection confirmation.
const TF_5M = ZONE_TIMEFRAMES[0];

/* =========================================================
   CRT (CANDLE RANGE THEORY) SETTINGS
========================================================= */

// CRT_MODE:
//   off    = CRT is ignored (bot behaves exactly as before)
//   tag    = CRT info is added to messages, but signals are NOT blocked
//   filter = signals only fire when an aligned CRT exists (default)
const CRT_MODE = ['off', 'tag', 'filter'].includes(String(process.env.CRT_MODE || '').toLowerCase())
  ? String(process.env.CRT_MODE).toLowerCase()
  : 'filter';

// CRT_RULES: which CRT definition the bot uses.
//   marker = (default) exactly the rules of the "CRT Marker" TradingView indicator:
//            Bearish: a candle's high is above the previous candle's high AND it closes below
//                     that previous high.   Bullish: its low is below the previous low AND it
//                     closes above that previous low.
//            No colour rule, no "other side untouched" rule, no candle-3 rule. The stop is the
//            sweep candle's high/low and the target is the other end of the previous candle.
//            A CRT stays valid until a later wick touches the stop or the target.
//   strict = the earlier stricter rules (colour, other side untouched, candle 3). The
//            CRT_REQUIRE_COLOR, CRT_CONFIRM_MODE and CRT_VALID_BARS settings apply to strict only.
// CRT_LOOKBACK_DAYS: like the indicator's "last N days" filter. Higher timeframes always keep
// at least their last 4 candles, otherwise daily and weekly CRTs would never show.
const CRT_RULES = String(process.env.CRT_RULES || 'marker').toLowerCase() === 'strict' ? 'strict' : 'marker';
const CRT_LOOKBACK_DAYS = Math.max(1, Number(process.env.CRT_LOOKBACK_DAYS || 2));

// CRT_TIMEFRAMES: comma-separated list of timeframes checked for CRT.
// Any of 5M, 15M, 30M, 1H, 2H, 3H, 4H, 6H, 8H, 1D, 1W, MN, or ALL for every timeframe.
// Default: 15M,30M,1H,2H,3H,4H,6H,8H,1D,1W,MN (every timeframe except 5M, which is noisy).
// MN is the monthly timeframe.
// (The old single CRT_TIMEFRAME variable still works if CRT_TIMEFRAMES is not set.)
const CRT_TF_LABELS = String(process.env.CRT_TIMEFRAMES || process.env.CRT_TIMEFRAME || '15M,30M,1H,2H,3H,4H,6H,8H,1D,1W,MN')
  .split(',').map(x => x.trim().toUpperCase()).filter(Boolean);
const CRT_TFS = ZONE_TIMEFRAMES.filter(tf => CRT_TF_LABELS.includes('ALL') || CRT_TF_LABELS.includes(tf.label));
if (!CRT_TFS.length) CRT_TFS.push(ZONE_TIMEFRAMES.find(tf => tf.label === '4H'));

// CRT_VALID_BARS: how many closed CRT-timeframe candles back a sweep candle can be
// and still count. 1 = only the most recent closed candle, 2 = also the one before.
const CRT_VALID_BARS = Math.max(1, Math.min(5, Number(process.env.CRT_VALID_BARS || 2)));

// CRT_CONFIRM_MODE: when the bot treats a CRT as ready (candle 1 = range, candle 2 = sweep
// candle that closed back inside, candle 3 = the candle after it, on the same timeframe).
//   live  = (default) as soon as candle 2 has closed and candle 3, even though it is still
//           OPEN, is moving in the trade direction (green so far for a buy, red so far for
//           a sell) and is still inside candle 1's range. You get the signal early. Candle 3
//           can still turn around before it closes.
//   close = strict: wait for candle 3 to CLOSE in the trade direction and inside the range.
//           Alerts arrive one candle of that timeframe later.
//   none  = no candle-3 check: the sweep candle's close is enough.
// The older CRT_CONFIRM_CANDLE3=false still means none, and =true still means close.
// With live and close, CRT_VALID_BARS counts the closed candles back from candle 3.
const CRT_CONFIRM_MODE = (() => {
  const m = String(process.env.CRT_CONFIRM_MODE || '').toLowerCase();
  if (['live', 'close', 'none'].includes(m)) return m;
  const old = String(process.env.CRT_CONFIRM_CANDLE3 || '').toLowerCase();
  if (old === 'false') return 'none';
  if (old === 'true') return 'close';
  return 'live';
})();
const CRT_CONFIRM_CANDLE3 = CRT_CONFIRM_MODE !== 'none'; // true when a candle-3 check is used

// CRT_AT_ZONE: when true (default), the CRT sweep must happen AT the supply/demand zone.
// Bullish: the swept area (sweep low up to the range low) must overlap the demand zone.
// Bearish: the swept area (range high up to the sweep high) must overlap the supply zone.
// Set CRT_AT_ZONE=false to accept any CRT that points the same way as the zone.
const CRT_AT_ZONE = String(process.env.CRT_AT_ZONE || 'true').toLowerCase() !== 'false';

// CRT_ZONE_TOLERANCE: extra room around the swept area, as a fraction of the CRT range.
// 0.1 = 10% of the range. Raise it to be less strict.
const CRT_ZONE_TOLERANCE = Math.max(0, Number(process.env.CRT_ZONE_TOLERANCE || 0.1));

// CRT_REQUIRE_COLOR: when true (default), candle 2 (the sweep candle) must close in the
// trade direction: GREEN (close above open) for a buy CRT, RED (close below open) for a
// sell CRT. A CRT whose sweep candle has the wrong colour, or no body, is ignored
// everywhere: no CRT message, and it is not used to pass a zone alert.
// Set CRT_REQUIRE_COLOR=false to turn this rule off.
const CRT_REQUIRE_COLOR = String(process.env.CRT_REQUIRE_COLOR || 'true').toLowerCase() !== 'false';

// CRT_MANAGE_TRADE: when true (default) and a CRT backs an alert, the stop goes beyond the
// CRT sweep extreme (or the zone edge, if that is farther) and the take profit is the CRT
// target (the opposite end of candle 1's range). Alerts without a CRT keep the zone stop
// and the 1:2 target.
// CRT_MAX_SL_MULT: if the sweep stop is more than this many times wider than the zone stop,
// the zone stop is kept instead and the message says so. Default 3.
// CRT_MIN_RR: the CRT target is only used if it gives at least this reward-to-risk,
// otherwise the 1:2 target is used. Default 1.
const CRT_MANAGE_TRADE = String(process.env.CRT_MANAGE_TRADE || 'true').toLowerCase() !== 'false';
const CRT_MAX_SL_MULT = Math.max(1, Number(process.env.CRT_MAX_SL_MULT || 3));
const CRT_MIN_RR = Math.max(0.5, Number(process.env.CRT_MIN_RR || 1));

// CRT_ALERTS: when true (default), a standalone Telegram message is sent each time a
// NEW CRT forms on one of the CRT_ALERT_TIMEFRAMES, even if price is not at any zone.
// CRT_ALERT_TIMEFRAMES: default 1H,2H,3H,4H,6H,8H,1D,1W,MN. Remove 1H if it sends too many messages.
// CRT_ALERT_MAX_AGE_MIN: a CRT is only announced if its sweep candle closed within this
// many minutes, so restarting the bot does not replay old CRTs. Default 60.
const CRT_ALERTS = String(process.env.CRT_ALERTS || 'true').toLowerCase() !== 'false';
const CRT_ALERT_TFS = String(process.env.CRT_ALERT_TIMEFRAMES || '1H,2H,3H,4H,6H,8H,1D,1W,MN')
  .split(',').map(x => x.trim().toUpperCase()).filter(Boolean);
const CRT_ALERT_MAX_AGE_MS = Math.max(5, Number(process.env.CRT_ALERT_MAX_AGE_MIN || 60)) * 60 * 1000;

// CRT_WARNING: when true (default), an early WARNING is sent the moment a CRT forms on one of
// the CRT_ALERT_TIMEFRAMES: candle 2 has closed back inside candle 1's range (with the right
// colour). You do not wait for candle 3. The normal CRT message follows when candle 3 moves
// your way (see CRT_CONFIRM_MODE). Not sent when CRT_CONFIRM_MODE is none, because the normal
// message already arrives at the same moment.
const CRT_WARNING = String(process.env.CRT_WARNING || 'true').toLowerCase() !== 'false';

/* =========================================================
   DAILY CRT RESULTS (dashboard panel only; changes nothing about alerts or signals)
========================================================= */

// Every CRT from 4H down to 15M that finishes during the day is recorded as a WIN or a LOSS:
//   WIN  = price reached the CRT target before breaking the sweep extreme.
//   LOSS = price broke the sweep extreme first (or touched both in the same candle).
// The record is kept all day and starts fresh at 12:00 am in the time zone below.
// DAILY_TZ_OFFSET_MIN: minutes from UTC. Default 60 = UTC+1 (Nigeria). Uses the CRT Marker rules only.
const DAILY_TZ_OFFSET_MIN = (process.env.DAILY_TZ_OFFSET_MIN && Number.isFinite(Number(process.env.DAILY_TZ_OFFSET_MIN)))
  ? Number(process.env.DAILY_TZ_OFFSET_MIN)
  : 60;
const DAILY_CRT_TFS = ['15M', '30M', '1H', '2H', '3H', '4H'];
const crtDayResults = new Map();

function crtDayIndex(ms) { return Math.floor((ms + DAILY_TZ_OFFSET_MIN * 60000) / 86400000); }
function crtDayStartMs(ms) { return crtDayIndex(ms) * 86400000 - DAILY_TZ_OFFSET_MIN * 60000; }

// Keeps only today's finished CRTs. Results from earlier days are dropped, which is the 12 am wipe.
function recordCrtResults(pair, list) {
  const today = crtDayIndex(Date.now());
  for (const [k, r] of crtDayResults) {
    if (crtDayIndex(r.resolvedMs) !== today) crtDayResults.delete(k);
  }
  for (const r of list) {
    if (crtDayIndex(r.resolvedMs) !== today) continue;
    const key = `${pair}|${r.timeframe}|${r.direction}|${r.sweepEpoch}`;
    if (!crtDayResults.has(key)) crtDayResults.set(key, { pair, ...r });
  }
}

/* =========================================================
   ZONE SETTINGS
========================================================= */

const ZONE_SETTINGS = {
  PIVOT_LEFT: 3,               // bars on the left of a swing point
  PIVOT_RIGHT: 3,              // bars on the right; a swing is only confirmed after these close
  BREAK_LOOKBACK: 8,           // bars searched backwards for the last opposing candle
  DISPLACEMENT_BARS: 5,        // bars after the break used to measure the move away
  MIN_DISPLACEMENT_ATR: 2.5,   // the move away from the zone must be at least this many ATRs
  MAX_ZONE_HEIGHT_ATR: 2.0,    // wider zones are too loose to be useful
  MAX_ZONES_PER_TF: 3,         // keeps slower timeframes from being crowded out
  MAX_ZONES_PER_PAIR: 18       // 3 per timeframe across 6 timeframes
};

/* =========================================================
   ORDER BLOCK ZONE SETTINGS (JP7FX-style)
========================================================= */

// ZONE_MODE:
//   ob        = Order Block zones in the style of the "Supply & Demand / Orderblocks"
//               indicator (default): an opposite-colour origin candle, a strong candle
//               in the new direction, and a third candle that leaves an imbalance.
//   structure = the earlier method: a structure break plus a strong move away (2.5 ATR).
// NOTE: the TradingView script is closed source, so this follows its published
// description, not its code. Compare with your chart and tune the settings below.
const ZONE_MODE = String(process.env.ZONE_MODE || 'ob').toLowerCase() === 'structure' ? 'structure' : 'ob';

// OB_CREATE: where the imbalance is measured from on the origin candle.
//   open = from the origin candle's OPEN (easier, more zones)
//   wick = from the origin candle's WICK (stricter, fewer zones)
const OB_CREATE = String(process.env.OB_CREATE || 'open').toLowerCase() === 'wick' ? 'wick' : 'open';

// OB_DRAW: where the zone is drawn from on the origin candle.
//   open = from the OPEN to the far wick end   wick = the whole candle, wick to wick
const OB_DRAW = String(process.env.OB_DRAW || 'open').toLowerCase() === 'wick' ? 'wick' : 'open';

// OB_REMOVE: when a zone is removed after price goes through it.
//   close = a candle closes beyond the far side   wick = price touches beyond it
const OB_REMOVE = String(process.env.OB_REMOVE || 'close').toLowerCase() === 'wick' ? 'wick' : 'close';

// OB_MAX_PER_TF: zones kept per timeframe (strongest first). OB_MAX_HEIGHT_ATR: zones
// taller than this many ATRs are skipped, because their stop would be too wide.
const OB_MAX_PER_TF = Math.max(1, Number(process.env.OB_MAX_PER_TF || 8));
const OB_MAX_HEIGHT_ATR = Math.max(0.5, Number(process.env.OB_MAX_HEIGHT_ATR || 3));

const MAX_PER_TF = ZONE_MODE === 'ob' ? OB_MAX_PER_TF : ZONE_SETTINGS.MAX_ZONES_PER_TF;
const MAX_PER_PAIR = MAX_PER_TF * 6; // six zone timeframes, 5M to 1D

/* =========================================================
   MARKETS
========================================================= */

// Forex and gold: resolved from Deriv's active symbols.
const DERIV_PAIRS = [
  // Forex majors and crosses
  'EURUSD', 'GBPUSD', 'USDJPY', 'USDCHF', 'USDCAD',
  'AUDUSD', 'NZDUSD', 'EURGBP', 'EURJPY', 'EURCHF',
  'EURCAD', 'EURAUD', 'EURNZD', 'GBPJPY', 'GBPCHF',
  'GBPCAD', 'GBPAUD', 'GBPNZD', 'AUDJPY', 'AUDCHF',
  'AUDCAD', 'AUDNZD', 'NZDJPY', 'NZDCHF', 'NZDCAD',
  'CADJPY', 'CADCHF', 'CHFJPY',

  // Additional forex
  'USDSGD', 'USDHKD', 'EURSEK', 'EURNOK', 'EURPLN',
  'EURTRY', 'GBPSEK', 'GBPNOK', 'GBPSGD', 'CADSGD',
  'CHFSGD',

  // Gold
  'XAUUSD'
];

// Stock indices: US30 (Wall Street 30 / Dow) and USTEC (US Tech 100 / Nasdaq 100, also called NAS100).
// Deriv names these OTC_..., and the old OTC filter skipped them, so they never resolved.
// They are now matched by symbol or display name BEFORE the OTC filter.
// If the auto-match picks the wrong Deriv symbol, set the env var US30_SYMBOL or USTEC_SYMBOL
// to the exact Deriv symbol (the startup log lists the index-like symbols Deriv returned).
const INDEX_PAIRS = {
  US30: {
    symbols: ['OTCDJI', 'DJI', 'US30'],
    names: ['WALLSTREET30', 'WALLSTREETINDEX', 'US30', 'DOWJONES']
  },
  USTEC: {
    symbols: ['OTCNDX', 'NDX', 'USTEC', 'US100', 'NAS100'],
    names: ['USTECH100', 'USTECHINDEX', 'USTEC', 'NAS100', 'NASDAQ100']
  }
};
const INDEX_KEYS = Object.keys(INDEX_PAIRS);
const INDEX_LABELS = {
  US30: 'US30 (Wall Street 30)',
  USTEC: 'USTEC (US Tech 100 / NAS100)'
};

// Everything resolved from Deriv: forex, gold and the two indices.
const DERIV_ALL = [...DERIV_PAIRS, ...INDEX_KEYS];

// Twelve Data markets. Key is the bot's pair name, value is Twelve Data's symbol.
// Crypto trades all week. Stocks (Nasdaq) are only scanned while the US market is open.
const CRYPTO_PAIRS = {
  BTCUSD: 'BTC/USD',
  ETHUSD: 'ETH/USD',
  SOLUSD: 'SOL/USD'
};
const TWELVE_PAIRS = {
  ...CRYPTO_PAIRS,
  ...Object.fromEntries(STOCK_LIST.map(s => [s, s]))
};

const TARGET_PAIRS = [...DERIV_ALL, ...Object.keys(TWELVE_PAIRS)];

/* =========================================================
   STATE
========================================================= */

const state = {
  startedAt: new Date().toISOString(),
  connected: false,
  lastScan: null,
  lastError: '',
  activeSymbolsCount: 0,
  pairs: {},
  zones: [],
  signals: [],
  pendingConfirmations: [],
  logs: []
};

let scanning = false;

function log(message) {
  const entry = `${new Date().toISOString()} ${message}`;
  console.log(entry);
  state.logs.unshift(entry);
  state.logs = state.logs.slice(0, 80);
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

/* =========================================================
   PRICE FORMATTING
========================================================= */

function prettyPair(pair) {
  if (INDEX_LABELS[pair]) return INDEX_LABELS[pair];
  if (STOCKS.includes(pair)) return pair;
  return pair.length === 6 ? `${pair.slice(0, 3)}/${pair.slice(3)}` : pair;
}

function priceDigits(pair, price) {
  // Gold, crypto, stock indices and stocks all use two decimals.
  if (['XAUUSD', 'BTCUSD', 'ETHUSD', 'SOLUSD'].includes(pair)) return 2;
  if (INDEX_KEYS.includes(pair) || STOCKS.includes(pair)) return 2;
  if (pair.endsWith('JPY')) return 3;
  if (price >= 100) return 3;
  if (price >= 10) return 4;
  return 5;
}

function roundPrice(pair, value) {
  return Number(Number(value).toFixed(priceDigits(pair, Number(value))));
}

function fmtPrice(pair, value) {
  return Number(value).toFixed(priceDigits(pair, Number(value)));
}

/* =========================================================
   US MARKET HOURS (for Nasdaq stocks)
========================================================= */

// The regular US session is 14:30-21:00 UTC in winter and 13:30-20:00 UTC in summer.
// This window covers both, Monday to Friday, with a little margin. Outside it the stocks
// are not scanned, which saves Twelve Data requests.
function usMarketOpen(now = new Date()) {
  const day = now.getUTCDay(); // 0 = Sunday, 6 = Saturday
  if (day === 0 || day === 6) return false;
  const mins = now.getUTCHours() * 60 + now.getUTCMinutes();
  return mins >= 13 * 60 && mins < 21 * 60 + 30;
}

/* =========================================================
   INDICATORS
========================================================= */

function calcATR(candles, period = ATR_PERIOD) {
  if (!Array.isArray(candles) || candles.length < period + 2) return null;
  const trs = [];
  for (let i = 1; i < candles.length; i++) {
    const c = candles[i];
    const prev = candles[i - 1];
    trs.push(Math.max(
      c.high - c.low,
      Math.abs(c.high - prev.close),
      Math.abs(c.low - prev.close)
    ));
  }
  const slice = trs.slice(-period);
  return slice.reduce((sum, x) => sum + x, 0) / slice.length;
}

/* =========================================================
   CRT (CANDLE RANGE THEORY) DETECTION
========================================================= */

// Looks at the last few CLOSED candles of the CRT timeframe.
//   Reference candle = the range. Sweep candle = the next candle.
//   Bullish CRT: sweep candle takes out the reference LOW, closes back inside,
//                and does not take out the reference HIGH. Target = reference high.
//   Bearish CRT: sweep candle takes out the reference HIGH, closes back inside,
//                and does not take out the reference LOW. Target = reference low.
// A CRT is dropped once a later closed candle closes outside the range or
// the target has already been reached.
function detectCRT(candles, tf, modeOverride) {
  const mode = modeOverride || CRT_CONFIRM_MODE; // 'live' | 'close' | 'none'
  const useC3 = mode !== 'none';
  if (!Array.isArray(candles)) return null;
  const closed = candles.slice(0, -1); // the last candle is still forming
  if (closed.length < 5) return null;

  const last = closed.length - 1;

  // The candle that is still forming (its close is the latest price).
  const forming = candles[candles.length - 1];

  // k = how many closed candles ago the sweep candle (candle 2) was.
  //   live : k = 0 means candle 3 is the forming candle; k >= 1 means candle 3 is closed.
  //   close: candle 3 must be closed, so k starts at 1.
  //   none : no candle 3; k = 0 is the sweep candle that just closed.
  const firstK = mode === 'close' ? 1 : 0;
  const lastK = useC3 ? CRT_VALID_BARS : CRT_VALID_BARS - 1;

  for (let k = firstK; k <= lastK; k++) {
    const si = last - k;
    const ri = si - 1;
    if (ri < 0) break;

    const ref = closed[ri];
    const sw = closed[si];

    let direction = null;
    if (sw.low < ref.low && sw.high <= ref.high && sw.close > ref.low && sw.close < ref.high) {
      direction = 'BUY';
    } else if (sw.high > ref.high && sw.low >= ref.low && sw.close < ref.high && sw.close > ref.low) {
      direction = 'SELL';
    }
    if (!direction) continue;

    // Colour rule: the sweep candle must close in the trade direction.
    if (CRT_REQUIRE_COLOR) {
      if (direction === 'BUY' && !(sw.close > sw.open)) continue;
      if (direction === 'SELL' && !(sw.close < sw.open)) continue;
    }

    // Candle-3 rule: the candle after the sweep candle must be moving (live) or closed
    // (close) in the trade direction and inside candle 1's range. One chance only:
    // otherwise this CRT is dropped.
    let c3 = null;
    let c3Live = false;
    if (useC3) {
      c3Live = k === 0; // candle 3 is the forming candle
      c3 = c3Live ? forming : closed[si + 1];
      if (!c3) continue;
      const inside = c3.close > ref.low && c3.close < ref.high;
      const rightColour = direction === 'BUY' ? c3.close > c3.open : c3.close < c3.open;
      if (!inside || !rightColour) continue;
    }

    // Dropped once a later closed candle closes outside the range, or the target has
    // already been reached (including by the candle that is still forming).
    const later = closed.slice(si + 1);
    const spent = later.some(c => direction === 'BUY'
      ? (c.close < ref.low || c.high >= ref.high)
      : (c.close > ref.high || c.low <= ref.low));
    if (spent) continue;
    const targetHit = forming && (direction === 'BUY' ? forming.high >= ref.high : forming.low <= ref.low);
    if (targetHit) continue;

    return {
      direction,
      timeframe: tf.label,
      rangeHigh: ref.high,
      rangeLow: ref.low,
      mid: (ref.high + ref.low) / 2,
      target: direction === 'BUY' ? ref.high : ref.low,
      sweepExtreme: direction === 'BUY' ? sw.low : sw.high,
      sweepEpoch: sw.epoch,
      confirmed: !!c3,
      live: c3Live,
      confirmEpoch: c3 ? c3.epoch : null
    };
  }

  return null;
}

// CRT Marker rules, copied from the indicator's Pine Script (see CRT_RULES).
// Returns every CRT that is still valid on this timeframe, oldest first.
function detectCRTsMarker(candles, tf, resolvedOut) {
  if (!Array.isArray(candles) || candles.length < 3) return [];
  const closed = candles.slice(0, -1);        // the last candle is still forming
  const forming = candles[candles.length - 1]; // its wicks can already cancel a CRT
  const windowMs = Math.max(CRT_LOOKBACK_DAYS * 86400000, 4 * tf.seconds * 1000);
  const cutoffMs = Date.now() - windowMs;
  const out = [];

  for (let i = 1; i < closed.length; i++) {
    const ref = closed[i - 1];
    const sw = closed[i];
    if (sw.epoch * 1000 < cutoffMs) continue;

    const directions = [];
    if (sw.high > ref.high && sw.close < ref.high) directions.push('SELL'); // bearish CRT
    if (sw.low < ref.low && sw.close > ref.low) directions.push('BUY');     // bullish CRT

    for (const direction of directions) {
      const isBuy = direction === 'BUY';
      const sl = isBuy ? sw.low : sw.high;   // stop: the sweep extreme
      const tp = isBuy ? ref.high : ref.low; // target: the other end of the previous candle

      // Removed once any later wick touches the stop or the target, including the forming candle.
      const later = closed.slice(i + 1).concat(forming ? [forming] : []);
      const hit = later.some(c => isBuy
        ? (c.low <= sl || c.high >= tp)
        : (c.high >= sl || c.low <= tp));
      if (hit) {
        // Record how this CRT finished (dashboard only). Detection itself is unchanged.
        if (resolvedOut && DAILY_CRT_TFS.includes(tf.label)) {
          const idx = later.findIndex(c => isBuy
            ? (c.low <= sl || c.high >= tp)
            : (c.high >= sl || c.low <= tp));
          const hc = later[idx];
          const hitSl = isBuy ? hc.low <= sl : hc.high >= sl;
          const hitTp = isBuy ? hc.high >= tp : hc.low <= tp;
          resolvedOut.push({
            direction,
            timeframe: tf.label,
            rangeHigh: ref.high,
            rangeLow: ref.low,
            target: tp,
            sweepExtreme: sl,
            sweepEpoch: sw.epoch,
            result: hitTp && !hitSl ? 'WIN' : 'LOSS',
            sameCandle: hitTp && hitSl,
            resolvedMs: hc === forming ? Date.now() : (hc.epoch + tf.seconds) * 1000 - 1
          });
        }
        continue;
      }

      out.push({
        direction,
        timeframe: tf.label,
        rangeHigh: ref.high,
        rangeLow: ref.low,
        mid: (ref.high + ref.low) / 2,
        target: tp,
        sweepExtreme: sl,
        sweepEpoch: sw.epoch,
        confirmed: false,
        live: false,
        confirmEpoch: null,
        rules: 'marker'
      });
    }
  }

  return out;
}

// Every CRT on this timeframe under the chosen rules.
function detectCRTs(candles, tf, resolvedOut) {
  if (CRT_RULES === 'marker') return detectCRTsMarker(candles, tf, resolvedOut);
  const one = detectCRT(candles, tf);
  return one ? [one] : [];
}

// Returns the pair's CRT if it points the same way as the zone, otherwise null.
// With several CRT timeframes, the highest-timeframe match supplies the range and
// target, and `confluence` lists every timeframe that agrees.
function crtAtZone(c, zone) {
  const tol = (c.rangeHigh - c.rangeLow) * CRT_ZONE_TOLERANCE;
  const lo = (c.direction === 'BUY' ? c.sweepExtreme : c.rangeHigh) - tol;
  const hi = (c.direction === 'BUY' ? c.rangeLow : c.sweepExtreme) + tol;
  return zone.bottom <= hi && zone.top >= lo;
}

function alignedCRT(pairState, direction, zone) {
  if (CRT_MODE === 'off' || !pairState || !Array.isArray(pairState.crts)) return null;
  const matches = pairState.crts.filter(c =>
    c.direction === direction && (!CRT_AT_ZONE || !zone || crtAtZone(c, zone))
  );
  if (!matches.length) return null;
  const best = matches[matches.length - 1]; // crts are stored in ascending timeframe order
  return { ...best, confluence: [...new Set(matches.map(m => m.timeframe))] };
}

// Telegram lines describing the CRT that backs a signal.
function crtLines(pair, crt) {
  if (CRT_MODE === 'off') return [];
  if (!crt) return CRT_MODE === 'tag' ? ['CRT: none at this zone'] : [];
  return [
    `CRT (${(crt.confluence || [crt.timeframe]).join(' + ')}): ${crt.direction === 'BUY' ? 'bullish' : 'bearish'} sweep, closed back inside${crt.confirmed ? (crt.live ? ', candle 3 moving your way (still open)' : ', candle 3 confirmed') : ''}`,
    `CRT range (${crt.timeframe}): ${fmtPrice(pair, crt.rangeLow)} – ${fmtPrice(pair, crt.rangeHigh)}`,
    `CRT sweep extreme: ${fmtPrice(pair, crt.sweepExtreme)}`,
    `CRT target: ${fmtPrice(pair, crt.target)} (midpoint ${fmtPrice(pair, crt.mid)})`
  ];
}

/* =========================================================
   TRADE PLAN (stop loss and take profit)
========================================================= */

// Target for an alert. Default 1:RR. With a CRT behind the alert (CRT_MANAGE_TRADE),
// the target is the CRT target if it gives at least CRT_MIN_RR, otherwise 1:RR.
function planTargets(pair, direction, entry, sl, crt) {
  const isBuy = direction === 'BUY';
  const risk = Math.abs(entry - sl);
  let tp = isBuy ? entry + RR * risk : entry - RR * risk;
  let tpNote = `1:${RR}`;
  if (CRT_MANAGE_TRADE && crt && Number.isFinite(crt.target)) {
    const dist = isBuy ? crt.target - entry : entry - crt.target;
    if (dist >= risk * CRT_MIN_RR) {
      tp = crt.target;
      tpNote = 'CRT target';
    } else {
      tpNote = `1:${RR}, CRT target too close`;
    }
  }
  tp = roundPrice(pair, tp);
  return { tp, tpNote, rr: Math.abs(tp - entry) / risk };
}

// Stop and target for a zone touch. Without a CRT the stop sits just beyond the zone.
// With a CRT the stop goes beyond the sweep extreme when that is farther than the zone
// stop, unless it would be more than CRT_MAX_SL_MULT times wider.
function planTrade(pair, direction, entry, zone, crt, atr) {
  const isBuy = direction === 'BUY';
  const buffer = Math.max(atr * 0.15, entry * 0.00005);
  const zoneSl = isBuy ? zone.bottom - buffer : zone.top + buffer;
  let sl = zoneSl;
  let slNote = 'beyond zone';

  if (CRT_MANAGE_TRADE && crt && Number.isFinite(crt.sweepExtreme)) {
    const sweepSl = isBuy ? crt.sweepExtreme - buffer : crt.sweepExtreme + buffer;
    const farther = isBuy ? Math.min(zoneSl, sweepSl) : Math.max(zoneSl, sweepSl);
    const zoneRisk = Math.abs(entry - zoneSl);
    if (zoneRisk > 0 && Math.abs(entry - farther) > zoneRisk * CRT_MAX_SL_MULT) {
      slNote = 'CRT stop too wide, zone stop used';
    } else if (farther === sweepSl && sweepSl !== zoneSl) {
      sl = sweepSl;
      slNote = 'beyond CRT sweep';
    }
  }

  sl = roundPrice(pair, sl);
  const risk = Math.abs(entry - sl);
  if (!(risk > 0) || (isBuy ? entry <= sl : entry >= sl)) return null;
  return { sl, slNote, ...planTargets(pair, direction, entry, sl, crt) };
}

/* =========================================================
   ZONE DETECTION
========================================================= */

// Finds closes beyond the last confirmed swing high (bullish break) or
// swing low (bearish break). Only uses bars that had closed by that point.
function findStructureBreaks(closed) {
  const L = ZONE_SETTINGS.PIVOT_LEFT;
  const R = ZONE_SETTINGS.PIVOT_RIGHT;
  const breaks = [];

  let lastHigh = null;
  let lastLow = null;
  let highBroken = true;
  let lowBroken = true;

  for (let i = L + R; i < closed.length; i++) {
    // The pivot at p = i - R is confirmed now, because R bars have closed after it.
    const p = i - R;
    let isHigh = true;
    let isLow = true;
    for (let j = p - L; j <= p + R; j++) {
      if (j === p) continue;
      if (closed[j].high >= closed[p].high) isHigh = false;
      if (closed[j].low <= closed[p].low) isLow = false;
    }
    if (isHigh) { lastHigh = { price: closed[p].high }; highBroken = false; }
    if (isLow) { lastLow = { price: closed[p].low }; lowBroken = false; }

    const c = closed[i];
    if (lastHigh && !highBroken && c.close > lastHigh.price) {
      breaks.push({ direction: 'BUY', index: i });
      highBroken = true;
    }
    if (lastLow && !lowBroken && c.close < lastLow.price) {
      breaks.push({ direction: 'SELL', index: i });
      lowBroken = true;
    }
  }

  return breaks;
}

// Builds zones from structure breaks. Each zone is the last opposing candle
// before the break, kept only if price then moved strongly away from it.
function makeZones(pair, tf, candles) {
  if (ZONE_MODE === 'ob') return makeObZones(pair, tf, candles);

  const closed = candles.slice(0, -1); // the last candle is still forming
  if (closed.length < 40) return [];

  const atr = calcATR(closed);
  if (!atr) return [];

  const lastIdx = closed.length - 1;
  const zones = [];

  for (const b of findStructureBreaks(closed)) {
    if (lastIdx - b.index > tf.maxAgeBars) continue;

    const isBuy = b.direction === 'BUY';

    // Last opposing candle before the break.
    let srcIdx = -1;
    for (let j = b.index - 1; j >= Math.max(0, b.index - ZONE_SETTINGS.BREAK_LOOKBACK); j--) {
      const c = closed[j];
      const opposing = isBuy ? c.close < c.open : c.close > c.open;
      if (opposing) { srcIdx = j; break; }
    }
    if (srcIdx < 0) continue;

    const source = closed[srcIdx];
    const top = Math.max(source.open, source.close);
    const bottom = Math.min(source.open, source.close);
    const height = top - bottom;
    if (height < atr * 0.1 || height > atr * ZONE_SETTINGS.MAX_ZONE_HEIGHT_ATR) continue;

    // Strong move away: how far price travelled from the zone after the break.
    const end = Math.min(lastIdx, b.index + ZONE_SETTINGS.DISPLACEMENT_BARS);
    const windowBars = closed.slice(b.index, end + 1);
    const move = isBuy
      ? Math.max(...windowBars.map(c => c.high)) - bottom
      : top - Math.min(...windowBars.map(c => c.low));
    const displacement = move / atr;
    if (displacement < ZONE_SETTINGS.MIN_DISPLACEMENT_ATR) continue;

    // Invalidated if a later candle closed through the far side of the zone.
    const later = closed.slice(srcIdx + 1);
    const invalidated = later.some(c => isBuy ? c.close < bottom : c.close > top);
    if (invalidated) continue;

    zones.push({
      id: `${pair}-${tf.label}-${isBuy ? 'D' : 'S'}-${source.epoch}`,
      pair,
      timeframe: tf.label,
      direction: isBuy ? 'BUY' : 'SELL',
      top,
      bottom,
      createdAt: source.epoch,
      breakEpoch: closed[b.index].epoch,
      displacementATR: Number(displacement.toFixed(2)),
      score: Number(displacement.toFixed(2)),
      tested: false
    });
  }

  return zones;
}

// Order Block zones, in the style of the JP7FX indicator (built from its description).
//   Demand: a bearish origin candle, then a bullish candle that closes above the origin's
//           open, then a third candle whose LOW stays above the origin's open (OB_CREATE
//           open) or high (OB_CREATE wick). That gap is the imbalance.
//   Supply: the mirror image.
// The zone is drawn from the origin candle (see OB_DRAW). It is removed once price goes
// through it (see OB_REMOVE). Zones stay until then, with no age limit.
function makeObZones(pair, tf, candles) {
  const closed = candles.slice(0, -1); // the last candle is still forming
  if (closed.length < 20) return [];

  const atr = calcATR(closed);
  if (!atr) return [];

  const last = closed.length - 1;
  const zones = [];

  for (let i = 0; i + 2 <= last; i++) {
    const o = closed[i];
    const c2 = closed[i + 1];
    const c3 = closed[i + 2];

    let dir = null;
    if (o.close < o.open && c2.close > c2.open && c2.close > o.open) {
      const ref = OB_CREATE === 'wick' ? o.high : o.open;
      if (c3.low > ref) dir = 'BUY';
    } else if (o.close > o.open && c2.close < c2.open && c2.close < o.open) {
      const ref = OB_CREATE === 'wick' ? o.low : o.open;
      if (c3.high < ref) dir = 'SELL';
    }
    if (!dir) continue;

    const isBuy = dir === 'BUY';
    const top = isBuy ? (OB_DRAW === 'wick' ? o.high : o.open) : o.high;
    const bottom = isBuy ? o.low : (OB_DRAW === 'wick' ? o.low : o.open);
    const height = top - bottom;
    if (height < atr * 0.1 || height > atr * OB_MAX_HEIGHT_ATR) continue;

    // Removed once price has gone through the zone after the three-candle pattern.
    const later = closed.slice(i + 3);
    const gone = later.some(c => isBuy
      ? (OB_REMOVE === 'wick' ? c.low < bottom : c.close < bottom)
      : (OB_REMOVE === 'wick' ? c.high > top : c.close > top));
    if (gone) continue;

    // Strength for ranking only: how far price travelled away, in ATRs.
    const end = Math.min(last, i + 1 + ZONE_SETTINGS.DISPLACEMENT_BARS);
    const win = closed.slice(i + 1, end + 1);
    const move = isBuy
      ? Math.max(...win.map(c => c.high)) - bottom
      : top - Math.min(...win.map(c => c.low));
    const displacement = move / atr;

    zones.push({
      id: `${pair}-${tf.label}-${isBuy ? 'D' : 'S'}-${o.epoch}`,
      pair,
      timeframe: tf.label,
      direction: dir,
      top,
      bottom,
      createdAt: o.epoch,
      breakEpoch: c3.epoch,
      displacementATR: Number(displacement.toFixed(2)),
      score: Number(displacement.toFixed(2)),
      tested: false
    });
  }

  return zones;
}

// Keeps the strongest zones, limited per timeframe, and drops any zone that
// overlaps a stronger zone in the same direction.
function pruneZones(zones) {
  const sorted = [...zones].sort((a, b) => b.score - a.score);
  const kept = [];
  const countByTf = {};

  for (const z of sorted) {
    if ((countByTf[z.timeframe] || 0) >= MAX_PER_TF) continue;

    const overlapsStronger = kept.some(k =>
      k.direction === z.direction &&
      z.bottom <= k.top &&
      z.top >= k.bottom
    );
    if (overlapsStronger) continue;

    kept.push(z);
    countByTf[z.timeframe] = (countByTf[z.timeframe] || 0) + 1;
  }

  return kept.slice(0, MAX_PER_PAIR);
}

/* =========================================================
   DERIV SOCKET
========================================================= */

class DerivSocket {
  constructor() {
    this.ws = null;
    this.reqId = 0;
    this.pending = new Map();
    this.connecting = null;
    this.reconnectTimer = null;
    this.tickSymbols = [];
  }

  connect() {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) return Promise.resolve();
    if (this.connecting) return this.connecting;

    this.connecting = new Promise((resolve, reject) => {
      const ws = new WebSocket(DERIV_WS_URL);
      let settled = false;

      const timeout = setTimeout(() => {
        if (!settled) {
          settled = true;
          try { ws.terminate(); } catch (_) {}
          reject(new Error('Deriv WebSocket connection timed out'));
        }
      }, 15000);

      ws.on('open', () => {
        settled = true;
        clearTimeout(timeout);
        this.ws = ws;
        state.connected = true;
        state.lastError = '';
        log('Connected to Deriv public market-data WebSocket.');
        resolve();
        // Ticks are per-connection, so restore them after every reconnect.
        if (this.tickSymbols.length) this.subscribeTicks(this.tickSymbols);
      });

      ws.on('message', raw => {
        let data;
        try { data = JSON.parse(raw.toString()); } catch (_) { return; }

        if (data.req_id && this.pending.has(data.req_id)) {
          const pending = this.pending.get(data.req_id);
          this.pending.delete(data.req_id);
          clearTimeout(pending.timeout);
          if (data.error) pending.reject(new Error(data.error.message || 'Deriv API error'));
          else pending.resolve(data);
        }

        if (data.msg_type === 'tick' && data.tick) {
          this.handleTick(data.tick);
        }
      });

      ws.on('error', err => {
        state.lastError = `WebSocket: ${err.message}`;
        log(state.lastError);
        if (!settled) {
          settled = true;
          clearTimeout(timeout);
          reject(err);
        }
      });

      ws.on('close', () => {
        clearTimeout(timeout);
        if (!settled) {
          settled = true;
          reject(new Error('Deriv WebSocket closed before opening'));
        }
        // Only handle the close of the live socket. A failed attempt is retried by its caller.
        if (this.ws !== ws) return;

        state.connected = false;
        this.ws = null;
        for (const [id, pending] of this.pending) {
          clearTimeout(pending.timeout);
          pending.reject(new Error('Deriv WebSocket closed'));
          this.pending.delete(id);
        }
        log('Deriv WebSocket closed; reconnect scheduled.');
        this.scheduleReconnect();
      });
    }).finally(() => { this.connecting = null; });

    return this.connecting;
  }

  scheduleReconnect() {
    if (this.reconnectTimer) return;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect().catch(err => {
        state.lastError = err.message;
        log(`Reconnect failed: ${err.message}`);
        this.scheduleReconnect();
      });
    }, 5000);
  }

  async request(payload) {
    await this.connect();
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      throw new Error('Deriv socket is not open');
    }
    const req_id = ++this.reqId;
    const message = { ...payload, req_id };
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        this.pending.delete(req_id);
        reject(new Error(`Deriv request timed out: ${Object.keys(payload)[0]}`));
      }, REQUEST_TIMEOUT_MS);
      this.pending.set(req_id, { resolve, reject, timeout });
      this.ws.send(JSON.stringify(message), err => {
        if (err) {
          clearTimeout(timeout);
          this.pending.delete(req_id);
          reject(err);
        }
      });
    });
  }

  async history(symbol, granularity) {
    const data = await this.request({
      ticks_history: symbol,
      adjust_start_time: 1,
      count: 220,
      end: 'latest',
      granularity,
      style: 'candles'
    });
    return (data.candles || []).map(c => ({
      epoch: Number(c.epoch),
      open: Number(c.open),
      high: Number(c.high),
      low: Number(c.low),
      close: Number(c.close)
    })).filter(c => [c.epoch, c.open, c.high, c.low, c.close].every(Number.isFinite));
  }

  handleTick(tick) {
    const symbol = tick.symbol;
    const quote = Number(tick.quote);
    if (!symbol || !Number.isFinite(quote)) return;

    for (const pair of Object.keys(state.pairs)) {
      const p = state.pairs[pair];
      if (p.symbol !== symbol) continue;
      p.price = quote;
      p.priceTime = Number(tick.epoch || Math.floor(Date.now() / 1000));
      p.priceSource = 'tick';
      checkZoneTouches(pair, quote);
      break;
    }
  }

  // Subscribes one market at a time. A closed or invalid market only affects itself.
  subscribeTicks(symbols) {
    this.tickSymbols = [...symbols];
    if (!symbols.length) return;

    (async () => {
      let ok = 0, closed = 0, invalid = 0, other = 0;

      for (const symbol of symbols) {
        try {
          await this.request({ ticks: symbol, subscribe: 1 });
          ok++;
        } catch (e) {
          if (/presently closed/i.test(e.message)) closed++;
          else if (/invalid symbol/i.test(e.message)) {
            invalid++;
            log(`Invalid tick symbol sent: "${symbol}"`);
          } else {
            other++;
            log(`Tick error for "${symbol}": ${e.message}`);
          }
        }
        await sleep(TICK_SUBSCRIBE_GAP_MS);
      }

      log(`Live ticks: ${ok} subscribed, ${closed} closed, ${invalid} invalid, ${other} other.`);
    })();
  }
}

const deriv = new DerivSocket();

/* =========================================================
   TWELVE DATA (crypto and Nasdaq stock candles)
========================================================= */

// Free plan: 8 requests per minute AND 800 per day. To stay inside both, the bot
//  - spaces requests out (TD_GAP_MS),
//  - caches candles and only re-fetches a timeframe once a new candle has formed,
//  - scans crypto every CRYPTO_SCAN_INTERVAL_MS and stocks every STOCK_SCAN_INTERVAL_MS
//    (stocks only while the US market is open) instead of on every forex scan,
//  - stops at TD_DAILY_BUDGET and shows "Paused" instead of "Scan error".
class TdLimitError extends Error {
  constructor(message, resumeAtMs) {
    super(message);
    this.name = 'TdLimitError';
    this.resumeAtMs = resumeAtMs;
  }
}

// One "lane" per Twelve Data key. Each lane keeps its own request counter, pause state and
// request queue, so two keys do not slow each other down.
function makeTdLane(name, apiKey) {
  return { name, apiKey, day: '', used: 0, pausedUntil: 0, pauseReason: '', chain: Promise.resolve(), lastCall: 0 };
}
const tdMain = makeTdLane('crypto', TWELVE_DATA_API_KEY);
const tdStocks = TWELVE_DATA_API_KEY_STOCKS ? makeTdLane('stocks', TWELVE_DATA_API_KEY_STOCKS) : tdMain;
function tdLaneFor(p) { return p.kind === 'stock' ? tdStocks : tdMain; }
const tdCache = new Map();

function nextUtcResumeMs() {
  const d = new Date();
  return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + 1, 0, 1, 0);
}

// Throws TdLimitError if this key should not be called right now.
function tdCheckAllowed(lane, needed = 1) {
  const today = new Date().toISOString().slice(0, 10);
  if (lane.day !== today) { // new UTC day: the daily counter resets
    lane.day = today;
    lane.used = 0;
    if (lane.pauseReason === 'daily') { lane.pausedUntil = 0; lane.pauseReason = ''; }
  }
  if (lane.pausedUntil && Date.now() >= lane.pausedUntil) { lane.pausedUntil = 0; lane.pauseReason = ''; }
  if (lane.pausedUntil) {
    throw new TdLimitError(
      lane.pauseReason === 'daily'
        ? `Twelve Data daily limit reached (${lane.name} key), resumes 00:01 UTC`
        : `Twelve Data per-minute limit hit (${lane.name} key), waiting a minute`,
      lane.pausedUntil
    );
  }
  if (lane.used + needed > TD_DAILY_BUDGET) {
    lane.pausedUntil = nextUtcResumeMs();
    lane.pauseReason = 'daily';
    throw new TdLimitError(`Twelve Data daily budget used (${lane.name} key), resumes 00:01 UTC`, lane.pausedUntil);
  }
}

// Serialises requests of one key so they never exceed the per-minute limit,
// even when several scan workers run at once.
function tdRequest(url, lane) {
  const run = lane.chain.then(async () => {
    tdCheckAllowed(lane, 1);
    const wait = TD_GAP_MS - (Date.now() - lane.lastCall);
    if (wait > 0) await sleep(wait);
    tdCheckAllowed(lane, 1); // check again after waiting; a limit may have been hit meanwhile
    lane.lastCall = Date.now();
    lane.used++;
    const res = await fetch(url);
    const data = await res.json();
    const msg = String((data && data.message) || '');
    if (data && (data.code === 429 || /run out of API credits|too many requests/i.test(msg))) {
      if (/for the day/i.test(msg)) {
        lane.pausedUntil = nextUtcResumeMs();
        lane.pauseReason = 'daily';
        lane.used = Math.max(lane.used, TD_DAILY_BUDGET);
        throw new TdLimitError(`Twelve Data daily limit reached (${lane.name} key), resumes 00:01 UTC`, lane.pausedUntil);
      }
      lane.pausedUntil = Date.now() + 65_000;
      lane.pauseReason = 'minute';
      throw new TdLimitError(`Twelve Data per-minute limit hit (${lane.name} key), waiting a minute`, lane.pausedUntil);
    }
    return data;
  });
  lane.chain = run.catch(() => {});
  return run;
}

async function twelveHistory(tdSymbol, interval, lane) {
  if (!lane.apiKey) throw new Error('Twelve Data API key is not set');

  const params = new URLSearchParams({
    symbol: tdSymbol,
    interval,
    outputsize: '220',
    timezone: 'UTC',
    apikey: lane.apiKey
  });

  const data = await tdRequest(`https://api.twelvedata.com/time_series?${params}`, lane);

  if (data.status === 'error' || !Array.isArray(data.values)) {
    throw new Error(`Twelve Data: ${data.message || 'no values returned'}`);
  }

  // Twelve Data returns newest first. The bot expects oldest first.
  return data.values
    .map(v => ({
      epoch: Math.floor(Date.parse(String(v.datetime).replace(' ', 'T') + 'Z') / 1000),
      open: Number(v.open),
      high: Number(v.high),
      low: Number(v.low),
      close: Number(v.close)
    }))
    .filter(c => [c.epoch, c.open, c.high, c.low, c.close].every(Number.isFinite))
    .reverse();
}

// Re-fetches a timeframe only once a new candle has formed since the last fetch.
async function twelveCandles(tdSymbol, tf, lane) {
  const key = `${tdSymbol}|${tf.tdInterval}`;
  const cached = tdCache.get(key);
  if (cached && cached.length) {
    const last = cached[cached.length - 1];
    if (Date.now() / 1000 < last.epoch + tf.seconds + 15) return cached;
  }
  const candles = await twelveHistory(tdSymbol, tf.tdInterval, lane);
  tdCache.set(key, candles);
  return candles;
}

// Returns candles for a pair and timeframe, from whichever source the pair uses.
async function getCandles(p, tf) {
  if (p.source === 'twelvedata') {
    return twelveCandles(p.symbol, tf, tdLaneFor(p));
  }
  return deriv.history(p.symbol, tf.seconds);
}

// Builds weekly candles (weeks start Monday 00:00 UTC) from daily candles.
// shiftSec: forex and gold open on Sunday evening, so their Sunday daily candle belongs to
// the NEXT week (shift of one day). Crypto trades all weekend, so it uses no shift.
function weeklyFromDaily(daily, shiftSec) {
  const WEEK = 604800;
  const MONDAY0 = 345600; // 1970-01-05 00:00 UTC was a Monday
  const weeks = new Map();
  for (const c of daily) {
    const idx = Math.floor((c.epoch + shiftSec - MONDAY0) / WEEK);
    const w = weeks.get(idx);
    if (!w) {
      weeks.set(idx, { epoch: MONDAY0 + idx * WEEK, open: c.open, high: c.high, low: c.low, close: c.close });
    } else {
      w.high = Math.max(w.high, c.high);
      w.low = Math.min(w.low, c.low);
      w.close = c.close;
    }
  }
  return [...weeks.entries()].sort((a, b) => a[0] - b[0]).map(e => e[1]);
}

// Builds monthly candles (calendar months, UTC) from daily candles.
// sundayToMonday: forex and gold open on Sunday evening, so their Sunday daily candle is
// counted with the next day. Crypto trades all weekend, so it keeps its own date.
function monthlyFromDaily(daily, sundayToMonday) {
  const months = new Map();
  for (const c of daily) {
    let t = c.epoch;
    if (sundayToMonday && new Date(t * 1000).getUTCDay() === 0) t += 86400;
    const d = new Date(t * 1000);
    const key = d.getUTCFullYear() * 12 + d.getUTCMonth();
    const m = months.get(key);
    if (!m) {
      months.set(key, {
        epoch: Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1) / 1000,
        open: c.open, high: c.high, low: c.low, close: c.close
      });
    } else {
      m.high = Math.max(m.high, c.high);
      m.low = Math.min(m.low, c.low);
      m.close = c.close;
    }
  }
  return [...months.entries()].sort((a, b) => a[0] - b[0]).map(e => e[1]);
}

// When a candle of this timeframe closes (seconds since 1970). Months have different lengths.
function candleCloseEpoch(tf, epoch) {
  if (tf.label === 'MN') {
    const d = new Date(epoch * 1000);
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1) / 1000;
  }
  return epoch + tf.seconds;
}

// Builds candles of `bucketSec` seconds from smaller candles (2H and 3H from 1H).
// Buckets are aligned to 00:00 UTC.
function aggregateCandles(src, bucketSec) {
  const out = [];
  let cur = null;
  for (const c of src) {
    const start = Math.floor(c.epoch / bucketSec) * bucketSec;
    if (!cur || cur.epoch !== start) {
      cur = { epoch: start, open: c.open, high: c.high, low: c.low, close: c.close };
      out.push(cur);
    } else {
      cur.high = Math.max(cur.high, c.high);
      cur.low = Math.min(cur.low, c.low);
      cur.close = c.close;
    }
  }
  return out;
}

/* =========================================================
   TELEGRAM
========================================================= */

async function sendTelegram(text) {
  if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID) {
    log('Telegram not configured; signal logged but not sent.');
    return false;
  }
  const url = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`;
  const response = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      chat_id: TELEGRAM_CHAT_ID,
      text,
      disable_web_page_preview: true
    })
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok || !body.ok) throw new Error(body.description || `Telegram HTTP ${response.status}`);
  return true;
}

/* =========================================================
   STANDALONE CRT ALERT (4H / 1D by default)
========================================================= */

const crtAlerted = new Set();

// Announces a newly formed CRT, whether or not price is at a zone.
function sendCRTAlerts(pair, p, zones) {
  if (!CRT_ALERTS || CRT_MODE === 'off' || !Array.isArray(p.crts)) return;
  const now = Date.now();

  for (const c of p.crts) {
    if (!CRT_ALERT_TFS.includes(c.timeframe)) continue;
    const tf = ZONE_TIMEFRAMES.find(t => t.label === c.timeframe);
    if (!tf) continue;

    const key = `${pair}-${c.timeframe}-${c.direction}-${c.sweepEpoch}`;
    if (crtAlerted.has(key)) continue;
    crtAlerted.add(key);
    if (crtAlerted.size > 3000) crtAlerted.clear(); // old keys fail the age check anyway

    // Only announce fresh CRTs: the sweep candle must have closed recently.
    const closeMs = candleCloseEpoch(tf, c.confirmEpoch || c.sweepEpoch) * 1000;
    if (!c.fresh && now - closeMs > CRT_ALERT_MAX_AGE_MS) continue;

    const isBuy = c.direction === 'BUY';
    const atZones = [...new Set(
      (zones || [])
        .filter(z => z.direction === c.direction && crtAtZone(c, z))
        .map(z => `${z.timeframe} ${isBuy ? 'demand' : 'supply'}`)
    )];
    const source = p.source === 'twelvedata' ? 'Twelve Data' : 'Deriv';

    const message = [
      `🕯 CRT DETECTED — ${c.direction} ${prettyPair(pair)} (${c.timeframe})`,
      c.rules === 'marker'
        ? (isBuy
          ? `Bullish: the previous candle's low was swept, then the candle closed back above it. (Same rule as your CRT Marker.)`
          : `Bearish: the previous candle's high was swept, then the candle closed back below it. (Same rule as your CRT Marker.)`)
        : (isBuy
          ? `Bullish: the range low was swept, then price closed back inside.`
          : `Bearish: the range high was swept, then price closed back inside.`),
      c.confirmed
        ? (c.live
          ? `Candle 3 is still open and moving your way (${isBuy ? 'green' : 'red'} so far, inside the range). It can still turn around before it closes.`
          : `Candle 3 confirmed: closed ${isBuy ? 'green' : 'red'} inside the range.`)
        : null,
      `CRT range: ${fmtPrice(pair, c.rangeLow)} – ${fmtPrice(pair, c.rangeHigh)}`,
      `Sweep extreme: ${fmtPrice(pair, c.sweepExtreme)}`,
      `Target: ${fmtPrice(pair, c.target)} (midpoint ${fmtPrice(pair, c.mid)})`,
      atZones.length ? `Zone at the sweep: ${atZones.join(', ')}` : `Zone at the sweep: none found`,
      Number.isFinite(p.price) ? `Price now: ${fmtPrice(pair, p.price)}` : null,
      `Price source: ${source}`,
      `ℹ️ Informational only. No zone touch is needed for this message.`
    ].filter(Boolean).join('\n');

    state.signals.unshift({
      id: `${key}-crt`,
      time: new Date().toISOString(),
      pair,
      direction: c.direction,
      timeframe: c.timeframe,
      type: 'CRT',
      zoneTop: null,
      zoneBottom: null,
      crt: { ...c },
      note: 'Standalone CRT alert; no zone touch required.'
    });
    state.signals = state.signals.slice(0, 100);

    sendTelegram(message)
      .then(ok => log(`${ok ? 'Telegram sent' : 'Signal recorded'}: CRT ${c.direction} ${pair} ${c.timeframe}`))
      .catch(err => {
        log(`Telegram send failed: ${err.message}`);
        state.lastError = `Telegram: ${err.message}`;
      });
  }
}

// Early warning: a CRT has just formed (candle 2 closed back inside candle 1's range).
// Sent once per CRT, only while the sweep candle's close is recent.
function sendCRTWarnings(pair, p, zones) {
  if (!CRT_WARNING || CRT_RULES === 'marker' || CRT_CONFIRM_MODE === 'none' || CRT_MODE === 'off') return;
  if (!Array.isArray(p.crtWarnings)) return;
  const now = Date.now();

  for (const c of p.crtWarnings) {
    const tf = ZONE_TIMEFRAMES.find(t => t.label === c.timeframe);
    if (!tf) continue;

    const key = `W-${pair}-${c.timeframe}-${c.direction}-${c.sweepEpoch}`;
    if (crtAlerted.has(key)) continue;
    crtAlerted.add(key);

    // Only warn about a fresh CRT: the sweep candle must have closed recently.
    const closeMs = candleCloseEpoch(tf, c.sweepEpoch) * 1000;
    if (!c.fresh && now - closeMs > CRT_ALERT_MAX_AGE_MS) continue;

    const isBuy = c.direction === 'BUY';
    const atZones = [...new Set(
      (zones || [])
        .filter(z => z.direction === c.direction && crtAtZone(c, z))
        .map(z => `${z.timeframe} ${isBuy ? 'demand' : 'supply'}`)
    )];
    const source = p.source === 'twelvedata' ? 'Twelve Data' : 'Deriv';

    const message = [
      `⚠️ CRT WARNING — ${c.direction} ${prettyPair(pair)} (${c.timeframe})`,
      isBuy
        ? `A bullish CRT just formed: candle 2 swept the range low and closed back inside.`
        : `A bearish CRT just formed: candle 2 swept the range high and closed back inside.`,
      `CRT range: ${fmtPrice(pair, c.rangeLow)} – ${fmtPrice(pair, c.rangeHigh)}`,
      `Sweep extreme: ${fmtPrice(pair, c.sweepExtreme)}`,
      `Target: ${fmtPrice(pair, c.target)} (midpoint ${fmtPrice(pair, c.mid)})`,
      atZones.length ? `Zone at the sweep: ${atZones.join(', ')}` : `Zone at the sweep: none found`,
      Number.isFinite(p.price) ? `Price now: ${fmtPrice(pair, p.price)}` : null,
      `Candle 3 is not confirmed yet. You get the next message when it moves your way.`,
      `Price source: ${source}`,
      `ℹ️ Early warning only. This is not an entry.`
    ].filter(Boolean).join('\n');

    state.signals.unshift({
      id: `${key}`,
      time: new Date().toISOString(),
      pair,
      direction: c.direction,
      timeframe: c.timeframe,
      type: 'CRT_WARNING',
      zoneTop: null,
      zoneBottom: null,
      crt: { ...c },
      note: 'Early CRT warning; candle 3 not confirmed yet.'
    });
    state.signals = state.signals.slice(0, 100);

    sendTelegram(message)
      .then(ok => log(`${ok ? 'Telegram sent' : 'Signal recorded'}: CRT WARNING ${c.direction} ${pair} ${c.timeframe}`))
      .catch(err => {
        log(`Telegram send failed: ${err.message}`);
        state.lastError = `Telegram: ${err.message}`;
      });
  }
}

/* =========================================================
   ZONE TOUCH (immediate warning)
========================================================= */

// Alerts once per zone, on its first touch. Overlapping zones touched together
// produce a single alert for the strongest one.
// In CRT filter mode, a zone only counts as touched while an aligned CRT exists
// (and, with CRT_AT_ZONE on, only if that CRT's sweep happened at this zone).
// If price sits in the zone before the CRT forms, the zone stays untested and
// can still alert once the CRT appears.
function checkZoneTouches(pair, price) {
  const pairState = state.pairs[pair];
  if (!pairState || !Number.isFinite(price)) return;

  let touched = state.zones.filter(z =>
    z.pair === pair && !z.tested && price >= z.bottom && price <= z.top
  );

  // CRT filter: keep only zones that agree with the current CRT direction.
  if (CRT_MODE === 'filter') {
    touched = touched.filter(z => alignedCRT(pairState, z.direction, z));
  }
  if (!touched.length) return;

  // Every touched zone is now tested, so none of them can alert again.
  for (const z of touched) z.tested = true;
  touched.sort((a, b) => b.score - a.score);
  const zone = touched[0];

  // Do not stack a second warning while one is still waiting for its 5M confirmation.
  if (state.pendingConfirmations.some(item =>
    item.pair === pair && item.direction === zone.direction && !item.completed
  )) return;

  const isBuy = zone.direction === 'BUY';
  const crt = alignedCRT(pairState, zone.direction, zone);
  const atr = pairState.atr5m || (zone.top - zone.bottom) || price * 0.0005;
  const entry = roundPrice(pair, price);
  const plan = planTrade(pair, zone.direction, entry, zone, crt, atr);
  if (!plan) return;
  const { sl, tp } = plan;

  const now = Date.now();
  const pending = {
    id: `${now}-${pair}-${zone.direction}-touch`,
    zoneId: zone.id,
    pair,
    direction: zone.direction,
    timeframe: zone.timeframe,
    score: zone.score,
    touchedAt: now,
    zoneTop: zone.top,
    zoneBottom: zone.bottom,
    sl,
    slNote: plan.slNote,
    tp,
    crt: crt ? { ...crt } : null,
    completed: false
  };
  state.pendingConfirmations.push(pending);
  state.pendingConfirmations = state.pendingConfirmations
    .filter(item => now - item.touchedAt < CONFIRMATION_MAX_AGE_MS * 2)
    .slice(-200);

  state.signals.unshift({
    id: pending.id,
    time: new Date(now).toISOString(),
    pair,
    direction: zone.direction,
    timeframe: zone.timeframe,
    type: 'ZONE_TOUCH',
    entry,
    sl,
    tp,
    zoneTop: zone.top,
    zoneBottom: zone.bottom,
    crt: crt ? { ...crt } : null,
    note: 'First touch of a zone. Wait for a separate 5M rejection confirmation.'
  });
  state.signals = state.signals.slice(0, 100);

  const source = pairState.source === 'twelvedata' ? 'Twelve Data' : 'Deriv';
  const message = [
    `🔔 ZONE TOUCH — ${zone.direction} ${prettyPair(pair)}`,
    `Zone: ${zone.timeframe} ${isBuy ? 'DEMAND' : 'SUPPLY'} (strength ${zone.score} ATR)`,
    `Zone range: ${fmtPrice(pair, zone.bottom)} – ${fmtPrice(pair, zone.top)}`,
    ...crtLines(pair, crt),
    `Price at touch: ${fmtPrice(pair, entry)}`,
    `Reference SL: ${fmtPrice(pair, sl)} (${plan.slNote})`,
    `Reference TP: ${fmtPrice(pair, tp)} (${plan.tpNote}, R:R 1:${plan.rr.toFixed(1)})`,
    touched.length > 1 ? `Also touched: ${touched.length - 1} overlapping zone(s)` : null,
    `Next: waiting for a completed 5M rejection candle.`,
    `Price source: ${source}`,
    `⚠️ Warning only; this is not yet a confirmed entry.`
  ].filter(Boolean).join('\n');

  sendTelegram(message)
    .then(ok => log(`${ok ? 'Telegram sent' : 'Signal recorded'}: ZONE TOUCH ${zone.direction} ${pair}${crt ? ' + CRT' : ''}`))
    .catch(err => {
      log(`Telegram send failed: ${err.message}`);
      state.lastError = `Telegram: ${err.message}`;
    });
}

/* =========================================================
   5M REJECTION CONFIRMATION
========================================================= */

// Checks every closed 5M candle since the touch. Each pending touch fires at most once.
function confirmRejections(pair, candles) {
  if (!Array.isArray(candles) || candles.length < 3) return;
  const now = Date.now();
  const closed = candles.slice(0, -1); // the last candle may still be forming

  for (const pending of state.pendingConfirmations) {
    if (pending.completed || pending.pair !== pair) continue;
    if (now - pending.touchedAt > CONFIRMATION_MAX_AGE_MS) {
      pending.completed = true;
      continue;
    }

    for (const candle of closed) {
      const candleEnd = (candle.epoch + 300) * 1000;
      if (candleEnd <= pending.touchedAt) continue; // closed before the touch

      const overlapsZone = candle.low <= pending.zoneTop && candle.high >= pending.zoneBottom;
      if (!overlapsZone) continue;

      const range = Math.max(candle.high - candle.low, 1e-12);
      const lowerWick = Math.min(candle.open, candle.close) - candle.low;
      const upperWick = candle.high - Math.max(candle.open, candle.close);
      const bullishReject = pending.direction === 'BUY' && candle.close > candle.open && lowerWick / range >= 0.25 && candle.close >= pending.zoneBottom;
      const bearishReject = pending.direction === 'SELL' && candle.close < candle.open && upperWick / range >= 0.25 && candle.close <= pending.zoneTop;
      if (!bullishReject && !bearishReject) continue;

      const entry = roundPrice(pair, candle.close);
      const risk = pending.direction === 'BUY' ? entry - pending.sl : pending.sl - entry;
      if (risk <= 0) {
        log(`Confirmation skipped: invalid risk for ${pair}`);
        continue;
      }
      const plan = planTargets(pair, pending.direction, entry, pending.sl, pending.crt);
      const tp = plan.tp;

      pending.completed = true;

      state.signals.unshift({
        id: `${pending.id}-confirmed`,
        time: new Date().toISOString(),
        pair,
        direction: pending.direction,
        timeframe: '5M',
        type: 'CONFIRMED_ENTRY',
        entry,
        sl: pending.sl,
        tp,
        zoneTop: pending.zoneTop,
        zoneBottom: pending.zoneBottom,
        crt: pending.crt || null,
        note: 'Completed 5M rejection candle detected. Confirm execution conditions.'
      });
      state.signals = state.signals.slice(0, 100);

      const source = state.pairs[pair] && state.pairs[pair].source === 'twelvedata' ? 'Twelve Data' : 'Deriv';
      const message = [
        `✅ 5M REJECTION CONFIRMED — ${pending.direction} ${prettyPair(pair)}`,
        `Zone: ${pending.timeframe} (strength ${pending.score} ATR)`,
        ...crtLines(pair, pending.crt),
        `Reference entry (5M close): ${fmtPrice(pair, entry)}`,
        `Stop Loss: ${fmtPrice(pair, pending.sl)}${pending.slNote ? ` (${pending.slNote})` : ''}`,
        `Take Profit: ${fmtPrice(pair, tp)} (${plan.tpNote}, R:R 1:${plan.rr.toFixed(1)})`,
        `Zone range: ${fmtPrice(pair, pending.zoneBottom)} – ${fmtPrice(pair, pending.zoneTop)}`,
        `Confirmation candle: ${new Date(candle.epoch * 1000).toISOString()}`,
        `Price source: ${source}`,
        `⚠️ Confirmation is rule-based, not a guarantee of reversal.`
      ].join('\n');

      sendTelegram(message)
        .then(ok => log(`${ok ? 'Telegram sent' : 'Signal recorded'}: CONFIRMED ${pending.direction} ${pair}`))
        .catch(err => {
          log(`Telegram send failed: ${err.message}`);
          state.lastError = `Telegram: ${err.message}`;
        });
      break; // one confirmation per pending touch
    }
  }
}

/* =========================================================
   SYMBOL RESOLUTION
========================================================= */

async function resolveSymbols() {
  // Crypto and Nasdaq stocks use Twelve Data and need no Deriv lookup.
  for (const [pair, tdSymbol] of Object.entries(TWELVE_PAIRS)) {
    state.pairs[pair] = {
      pair,
      display: prettyPair(pair),
      source: 'twelvedata',
      kind: STOCK_LIST.includes(pair) ? 'stock' : 'crypto',
      symbol: tdSymbol,
      status: (STOCK_LIST.includes(pair) ? tdStocks : tdMain).apiKey ? 'Waiting for first scan' : 'Missing TWELVE_DATA_API_KEY',
      price: null,
      priceTime: null,
      priceSource: null,
      lastScan: null,
      crt: null,
      error: ''
    };
  }

  // Forex, gold and the stock indices use Deriv.
  const response = await deriv.request({ active_symbols: 'brief' });
  const symbols = response.active_symbols || [];
  state.activeSymbolsCount = symbols.length;
  log(`Deriv returned ${symbols.length} active symbols.`);

  const available = new Map();
  const indexCandidates = [];
  const normalize = value => String(value || '').replace(/[^A-Z0-9]/gi, '').toUpperCase();

  for (const item of symbols) {
    // Keep the original case. Deriv symbols are case-sensitive (e.g. frxUSDCAD).
    const symbol = String(item.symbol || item.underlying_symbol || '');
    const display = String(
      item.display_name || item.underlying_symbol_name || item.name || ''
    ).toUpperCase();
    const submarket = String(item.submarket || '').toLowerCase();

    // Stock indices (US30, USTEC) are named OTC_... on Deriv, so they are matched BEFORE
    // the OTC skip below. Index-like symbols are also logged, to help if a match fails.
    const rawKey = normalize(symbol);
    const dispKey = normalize(display);
    if (/DJI|NDX|WALLST|USTECH|US30|US100|NAS/.test(`${rawKey} ${dispKey}`)) {
      indexCandidates.push(`${symbol} (${display})`);
    }
    let indexHit = false;
    for (const [idxPair, spec] of Object.entries(INDEX_PAIRS)) {
      const forced = String(process.env[`${idxPair}_SYMBOL`] || '');
      const hit = forced
        ? symbol === forced
        : (spec.symbols.includes(rawKey) || spec.names.includes(dispKey));
      if (hit && !available.has(idxPair)) {
        available.set(idxPair, symbol);
        indexHit = true;
      }
    }
    if (indexHit) continue;

    // Skip OTC markets.
    if (`${symbol} ${display}`.toUpperCase().includes('OTC') || submarket.includes('otc')) continue;

    // Normalise first (removes non-letters and uppercases), then strip the FRX prefix.
    const symbolKey = normalize(symbol).replace(/^FRX/, '');
    const displayKey = normalize(display);

    for (const target of DERIV_PAIRS) {
      if (symbolKey === target || displayKey === target) {
        if (!available.has(target)) available.set(target, symbol);
      }
    }
  }

  if (indexCandidates.length) {
    log(`Index-like Deriv symbols: ${indexCandidates.join(', ')}`);
  } else {
    log('No index-like symbols were returned by Deriv.');
  }

  for (const pair of DERIV_ALL) {
    const resolvedSymbol = available.get(pair);
    state.pairs[pair] = {
      pair,
      display: prettyPair(pair),
      source: 'deriv',
      symbol: resolvedSymbol || null,
      status: resolvedSymbol ? 'Waiting for first scan' : 'Unavailable on Deriv',
      price: null,
      priceTime: null,
      priceSource: null,
      lastScan: null,
      crt: null,
      error: ''
    };
  }

  const resolvedDeriv = DERIV_ALL.filter(pair => state.pairs[pair].symbol);
  const missing = DERIV_ALL.filter(pair => !state.pairs[pair].symbol);

  log(`Deriv resolved ${resolvedDeriv.length}/${DERIV_ALL.length} forex/gold/index markets.`);
  if (missing.length) {
    log(`Unavailable on Deriv: ${missing.map(prettyPair).join(', ')}`);
  }
  for (const idx of INDEX_KEYS) {
    if (state.pairs[idx].symbol) log(`${idx} uses Deriv symbol ${state.pairs[idx].symbol}`);
  }

  if (resolvedDeriv.length) {
    deriv.subscribeTicks(resolvedDeriv.map(pair => state.pairs[pair].symbol));
  }
}

/* =========================================================
   SCANNING
========================================================= */

async function scanPair(pair) {
  const p = state.pairs[pair];
  if (!p || !p.symbol) return;

  if (p.source === 'twelvedata' && !tdLaneFor(p).apiKey) {
    p.status = p.kind === 'stock' && TWELVE_DATA_API_KEY_STOCKS === '' ? 'Missing TWELVE_DATA_API_KEY' : 'Missing Twelve Data key';
    return;
  }

  if (p.source === 'twelvedata') {
    try {
      tdCheckAllowed(tdLaneFor(p), 6); // a full scan of one pair needs up to 6 requests
    } catch (e) {
      if (e instanceof TdLimitError) {
        p.status = `Paused: ${e.message}`;
        p.error = '';
        return;
      }
      throw e;
    }
    // The next scan of this market is due after its own interval (crypto or stock);
    // runScan skips it until then.
    const everyMs = p.kind === 'stock' ? STOCK_SCAN_INTERVAL_MS : CRYPTO_SCAN_INTERVAL_MS;
    p.nextDueMs = Date.now() + everyMs - 60_000;
  }

  try {
    // 1. Fetch candles for every timeframe. The 5M set is also used for confirmation,
    //    and the CRT timeframe's candles are used for CRT detection (no extra requests).
    const newZones = [];
    let candles5m = null;
    const crtFound = [];
    const warnFound = [];
    const resolvedFound = [];

    const fetched = {};
    for (const tf of ZONE_TIMEFRAMES) {
      let candles;
      if (tf.derivedFrom) {
        // Built from candles fetched earlier in this loop: 2H and 3H from 1H, 1W from 1D.
        const src = fetched[tf.derivedFrom];
        if (!src) continue;
        if (tf.label === '1W') candles = weeklyFromDaily(src, p.source === 'deriv' ? 86400 : 0);
        else if (tf.label === 'MN') candles = monthlyFromDaily(src, p.source === 'deriv');
        else candles = aggregateCandles(src, tf.seconds);
      } else {
        candles = await getCandles(p, tf);
        await sleep(REQUEST_GAP_MS);
        fetched[tf.label] = candles;
      }
      if (tf === TF_5M) candles5m = candles;

      // A CRT is "fresh" when it formed on a candle that closed since the previous scan.
      // This keeps weekend and month-end gaps from hiding new CRTs, and the first scan after
      // a restart (nothing to compare with) never counts, so old CRTs are not replayed.
      const lastClosedEpoch = candles.length >= 2 ? candles[candles.length - 2].epoch : null;
      p.lastClosed = p.lastClosed || {};
      const prevClosedEpoch = p.lastClosed[tf.label];
      const newCandle = prevClosedEpoch !== undefined && lastClosedEpoch !== null && lastClosedEpoch !== prevClosedEpoch;
      p.lastClosed[tf.label] = lastClosedEpoch;
      const markFresh = list => {
        for (const c of list) {
          if (newCandle && (c.sweepEpoch === lastClosedEpoch || c.confirmEpoch === lastClosedEpoch)) c.fresh = true;
        }
        return list;
      };

      if (CRT_TFS.some(t => t.label === tf.label)) {
        crtFound.push(...markFresh(detectCRTs(candles, tf, resolvedFound)));
      }
      // Early warning: a CRT whose sweep candle has just closed, before candle 3 confirms.
      if (CRT_WARNING && CRT_RULES === 'strict' && CRT_ALERT_TFS.includes(tf.label)) {
        const early = detectCRT(candles, tf, 'none');
        if (early) warnFound.push(...markFresh([early]));
      }
      if (tf.zones !== false) newZones.push(...makeZones(pair, tf, candles));
    }

    if (!candles5m || candles5m.length < 3) throw new Error('Not enough 5M candles');

    // Daily CRT results for the dashboard.
    recordCrtResults(pair, resolvedFound);

    // Update CRT before any touch check so the filter sees the latest setup.
    const crtKey = c => `${c.timeframe}-${c.direction}-${c.sweepEpoch}`;
    const prevKeys = new Set((p.crts || []).map(crtKey));
    p.crts = CRT_MODE === 'off' ? [] : crtFound;
    p.crt = p.crts.length ? p.crts[p.crts.length - 1] : null; // highest timeframe, for the dashboard
    p.crtWarnings = CRT_MODE === 'off' ? [] : warnFound;
    for (const c of p.crts) {
      if (!prevKeys.has(crtKey(c))) {
        log(`CRT ${c.direction} on ${pair} (${c.timeframe}), target ${fmtPrice(pair, c.target)}`);
      }
    }

    const last5 = candles5m[candles5m.length - 1];
    const atr5m = calcATR(candles5m.slice(0, -1));
    if (atr5m) p.atr5m = atr5m;
    confirmRejections(pair, candles5m);

    // 2. Decide which price to use for touch checks.
    const nowSec = Date.now() / 1000;
    const hasFreshTick = p.priceSource === 'tick' && p.priceTime && nowSec - p.priceTime < 600;
    const refPrice = hasFreshTick ? p.price : last5.close;

    // 3. Keep the strongest zones across all timeframes, then carry over tested state.
    const previous = new Map(
      state.zones.filter(z => z.pair === pair).map(z => [z.id, z])
    );
    const pruned = pruneZones(newZones);

    for (const z of pruned) {
      const old = previous.get(z.id);
      if (old) {
        z.tested = old.tested;
      } else if (refPrice >= z.bottom && refPrice <= z.top) {
        // Already inside when first found: mark silently so it does not alert.
        z.tested = true;
      }
    }

    state.zones = state.zones.filter(z => z.pair !== pair).concat(pruned);

    // Standalone CRT announcement (4H / 1D by default), independent of zone touches.
    sendCRTAlerts(pair, p, pruned);
    sendCRTWarnings(pair, p, pruned);

    // 4. Fallback touch check when no live tick is available (e.g. Twelve Data crypto and stocks).
    if (!hasFreshTick) {
      p.price = last5.close;
      p.priceTime = last5.epoch;
      p.priceSource = 'candle';
      checkZoneTouches(pair, last5.close);
    }

    p.status = 'Scanning';
    p.zoneCount = pruned.length;
    p.lastScan = new Date().toISOString();
    p.error = '';
    p.tdPauseLogged = false;
  } catch (err) {
    if (err instanceof TdLimitError) {
      // Not a real error: Twelve Data's free limit was reached. Wait it out quietly.
      p.status = `Paused: ${err.message}`;
      p.error = '';
      p.nextDueMs = err.resumeAtMs || 0;
      if (!p.tdPauseLogged) {
        log(`${pair}: ${err.message}`);
        p.tdPauseLogged = true;
      }
      return;
    }
    p.status = 'Scan error';
    p.error = err.message;
    state.lastError = `${pair}: ${err.message}`;
    log(`Scan failed for ${pair}: ${err.message}`);
  }
}

async function runScan() {
  // Prevent overlapping scans if one runs longer than the interval.
  if (scanning) {
    log('Previous scan still running; skipping this interval.');
    return;
  }
  scanning = true;
  try {
    if (!state.connected) {
      await deriv.connect();
    }
    const nowMs = Date.now();
    const marketOpen = usMarketOpen();
    const pairs = TARGET_PAIRS.filter(pair => {
      const p = state.pairs[pair];
      if (!p || !p.symbol) return false;
      // Nasdaq stocks are only scanned while the US market is open.
      if (p.kind === 'stock' && !marketOpen) {
        if (tdStocks.apiKey) p.status = 'US market closed';
        return false;
      }
      // Crypto and stocks (Twelve Data) run on their own, slower schedules.
      if (p.source === 'twelvedata' && p.nextDueMs && nowMs < p.nextDueMs) return false;
      return true;
    });
    // Three workers. Twelve Data calls are serialised separately inside tdRequest.
    let cursor = 0;
    const workers = Array.from({ length: 3 }, async () => {
      while (cursor < pairs.length) {
        const pair = pairs[cursor++];
        await scanPair(pair);
      }
    });
    await Promise.all(workers);
    state.lastScan = new Date().toISOString();
    log(`Scan completed. Active configured markets: ${pairs.length}. Zones tracked: ${state.zones.length}.`);
  } catch (err) {
    state.lastError = err.message;
    log(`Scan aborted: ${err.message}`);
  } finally {
    scanning = false;
  }
}

async function startUp() {
  log(`Zone mode: ${ZONE_MODE}${ZONE_MODE === 'ob' ? ` | create ${OB_CREATE} | draw ${OB_DRAW} | remove ${OB_REMOVE} | max ${OB_MAX_PER_TF}/timeframe` : ''}`);
  log(`Twelve Data: ${TD_DAILY_BUDGET}/day budget per key, crypto scanned every ${Math.round(CRYPTO_SCAN_INTERVAL_MS / 60000)} min, stocks ${tdStocks !== tdMain ? 'use their own separate key' : 'share the crypto key'}`);
  log(`Indices: ${INDEX_KEYS.join(', ')} | Nasdaq stocks: ${STOCK_LIST.length ? STOCK_LIST.join(', ') : 'none'} (scanned every ${Math.round(STOCK_SCAN_INTERVAL_MS / 60000)} min while the US market is open)`);
  log(`CRT mode: ${CRT_MODE}${CRT_MODE === 'off' ? '' : ` | rules ${CRT_RULES} | timeframes ${CRT_TFS.map(t => t.label).join(',')} | valid bars ${CRT_VALID_BARS} | at-zone ${CRT_AT_ZONE} | color rule ${CRT_REQUIRE_COLOR} | candle-3 rule ${CRT_CONFIRM_MODE} | early warning ${CRT_WARNING} | trade plan ${CRT_MANAGE_TRADE} | CRT alerts ${CRT_ALERTS ? CRT_ALERT_TFS.join(',') : 'off'}`}`);

  while (true) {
    try {
      await deriv.connect();
      if (!Object.values(state.pairs).some(p => p.symbol)) await resolveSymbols();
      break;
    } catch (err) {
      state.lastError = err.message;
      log(`Startup failed, retrying in 30s: ${err.message}`);
      await sleep(30_000);
    }
  }

  await runScan();
  setInterval(() => {
    runScan().catch(err => {
      state.lastError = err.message;
      log(`Scheduled scan error: ${err.message}`);
    });
  }, SCAN_INTERVAL_MS);
}

/* =========================================================
   WEB SERVER
========================================================= */

function requireDashboardAuth(req, res, next) {
  if (!DASHBOARD_TOKEN) return next();
  const header = req.headers.authorization || '';
  const provided = header.startsWith('Bearer ') ? header.slice(7) : String(req.query.token || '');
  if (provided === DASHBOARD_TOKEN) return next();
  res.status(401).json({ error: 'Unauthorized' });
}

app.get('/', requireDashboardAuth, (_req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.get('/api/status', requireDashboardAuth, (_req, res) => {
  res.json({
    startedAt: state.startedAt,
    connected: state.connected,
    lastScan: state.lastScan,
    lastError: state.lastError,
    activeSymbolsCount: state.activeSymbolsCount,
    targetPairCount: TARGET_PAIRS.length,
    timeframes: ZONE_TIMEFRAMES.map(tf => tf.label),
    indices: INDEX_KEYS,
    stocks: STOCK_LIST,
    usMarketOpen: usMarketOpen(),
    zoneMode: { mode: ZONE_MODE, create: OB_CREATE, draw: OB_DRAW, remove: OB_REMOVE, maxPerTimeframe: MAX_PER_TF },
    crt: { mode: CRT_MODE, rules: CRT_RULES, timeframes: CRT_TFS.map(t => t.label), validBars: CRT_VALID_BARS, atZone: CRT_AT_ZONE, requireColor: CRT_REQUIRE_COLOR, manageTrade: CRT_MANAGE_TRADE, confirmCandle3: CRT_CONFIRM_CANDLE3, confirmMode: CRT_CONFIRM_MODE, earlyWarning: CRT_WARNING, zoneTolerance: CRT_ZONE_TOLERANCE, alerts: CRT_ALERTS ? CRT_ALERT_TFS : [] },
    twelveData: {
      dailyBudgetPerKey: TD_DAILY_BUDGET,
      separateStockKey: tdStocks !== tdMain,
      crypto: {
        usedToday: tdMain.used,
        pausedUntil: tdMain.pausedUntil ? new Date(tdMain.pausedUntil).toISOString() : null
      },
      stocks: {
        usedToday: tdStocks.used,
        pausedUntil: tdStocks.pausedUntil ? new Date(tdStocks.pausedUntil).toISOString() : null
      },
      // kept for the older dashboard: totals across both keys
      usedToday: tdMain.used + (tdStocks !== tdMain ? tdStocks.used : 0),
      dailyBudget: TD_DAILY_BUDGET,
      pausedUntil: tdMain.pausedUntil ? new Date(tdMain.pausedUntil).toISOString() : null,
      cryptoScanEveryMin: Math.round(CRYPTO_SCAN_INTERVAL_MS / 60000),
      stockScanEveryMin: Math.round(STOCK_SCAN_INTERVAL_MS / 60000)
    },
    dailyCrt: (CRT_RULES === 'marker' && CRT_MODE !== 'off')
      ? {
          enabled: true,
          dayStartMs: crtDayStartMs(Date.now()),
          dayEndMs: crtDayStartMs(Date.now()) + 86400000,
          tzOffsetMin: DAILY_TZ_OFFSET_MIN,
          timeframes: DAILY_CRT_TFS,
          results: [...crtDayResults.values()].sort((a, b) => b.resolvedMs - a.resolvedMs)
        }
      : { enabled: false },
    pairs: Object.values(state.pairs),
    zones: state.zones.slice().sort((a, b) => b.createdAt - a.createdAt),
    signals: state.signals,
    logs: state.logs
  });
});

// Health check stays open so hosting platforms can probe it.
app.get('/health', (_req, res) => res.json({ ok: true, connected: state.connected }));

app.listen(PORT, () => {
  log(`Dashboard listening on port ${PORT}`);
  startUp();
});
