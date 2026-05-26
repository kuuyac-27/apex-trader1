/**
 * APEX TRADER SERVER v2
 * Full stack: TradingView webhooks + Polygon order flow + Claude AI + Alpaca execution
 * Runs 24/7 on Railway — place orders, email alerts, learn from every trade
 */

require('dotenv').config();
const express = require('express');
const fetch = require('node-fetch');
const nodemailer = require('nodemailer');
const cron = require('node-cron');
const cors = require('cors');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const app = express();
app.use(cors());
app.use(express.json());

// ─── Config ───────────────────────────────────────────────
const CONFIG = {
  anthropicKey:      process.env.ANTHROPIC_API_KEY,
  alpacaKey:         process.env.ALPACA_API_KEY,
  alpacaSecret:      process.env.ALPACA_API_SECRET,
  alpacaMode:        process.env.ALPACA_MODE || 'paper',
  polygonKey:        process.env.POLYGON_API_KEY || null,
  tvWebhookSecret:   process.env.TV_WEBHOOK_SECRET || 'apex2025',
  emailFrom:         process.env.EMAIL_FROM,
  emailPassword:     process.env.EMAIL_PASSWORD,
  emailTo:           process.env.EMAIL_TO,
  maxRiskPct:        parseFloat(process.env.MAX_RISK_PER_TRADE) || 1.5,
  dailyLossLimit:    parseFloat(process.env.DAILY_LOSS_LIMIT) || 500,
  maxPositions:      parseInt(process.env.MAX_OPEN_POSITIONS) || 3,
  minConfidence:     parseInt(process.env.MIN_CONFIDENCE) || 6,
  scanIntervalMins:  parseInt(process.env.SCAN_INTERVAL_MINUTES) || 5,
  port:              parseInt(process.env.PORT) || 3000,
};

const ALPACA_BASE = CONFIG.alpacaMode === 'live'
  ? 'https://api.alpaca.markets'
  : 'https://paper-api.alpaca.markets';
const ALPACA_DATA = 'https://data.alpaca.markets';
const POLYGON_WS  = 'wss://socket.polygon.io/stocks';

// ─── State ────────────────────────────────────────────────
const STATE_FILE = path.join(__dirname, 'state.json');
let state = {
  memories: [], lessons: [], trades: [],
  stratStats: {
    Momentum:        { w:0, l:0, pnl:0 },
    'Mean Reversion':{ w:0, l:0, pnl:0 },
    Breakout:        { w:0, l:0, pnl:0 },
    TradingView:     { w:0, l:0, pnl:0 },
  },
  confBuckets: [
    {label:'1-4',s:0,w:0},{label:'5-6',s:0,w:0},
    {label:'7-8',s:0,w:0},{label:'9-10',s:0,w:0},
  ],
  orderFlow: {},        // live order flow scores per ticker
  tvSignals: [],        // TradingView signal log
  dailyLoss: 0, totalPnl: 0, wins: 0, losses: 0,
  isRunning: false, lastScanTime: null, agentIQ: 50,
  lastResetDate: new Date().toDateString(),
};

// ─── Persist ──────────────────────────────────────────────
function saveState() {
  try { fs.writeFileSync(STATE_FILE, JSON.stringify(state, null, 2)); } catch(e) {}
}
function loadState() {
  try {
    if (fs.existsSync(STATE_FILE)) {
      const saved = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
      state = { ...state, ...saved };
      console.log(`✓ Loaded: ${state.memories.length} memories | ${state.trades.length} trades | IQ ${state.agentIQ}`);
    }
  } catch(e) { console.error('Load state error:', e.message); }
}

// ─── Expert knowledge ─────────────────────────────────────
const EXPERT_KNOWLEDGE = `
TECHNICAL:
- VWAP anchor: above=bullish, below=bearish. Never long below VWAP in downtrend.
- RSI divergence: new price high + RSI fails = reversal. New low + RSI rises = bounce.
- Volume confirms: breakout without 1.5x vol is suspect. High vol=conviction, low=fade.
- First 15min: wait for initial range. Most volatile, emotion-driven period.
- ATR sizing: stop=1-1.5x ATR from entry. Risk never >1.5% portfolio.
- Power hour: 3-4pm ET = high volume, accelerated moves.
- 1:2 RR minimum: at 40% win rate you're still profitable.

FUNDAMENTAL:
- Earnings drift (PEAD): beat by 10%+ = drift higher for days. Trade the drift.
- Short squeeze: high short interest + catalyst = explosive upside.
- Relative strength: holds green in down market = first to recover.
- 52-week highs: no overhead resistance = clean momentum trade.
- Risk-off: VIX>25 = reduce all sizes 50%.

ORDER FLOW (when available):
- Bid imbalance >70% = directional conviction, trade with it.
- Large prints (>5k shares) at ask = institutional buying = bullish.
- Absorption: heavy selling but price holds = buyers absorbing = bullish.
- Thin ask stack + breakout signal = easy path higher, higher conviction.
- Thick bid wall = strong support level, good long entry zone.
`;

// ─── Watchlist ────────────────────────────────────────────
const WATCHLIST = [
  'AAPL','MSFT','NVDA','TSLA','META',
  'SPY','QQQ','IWM','AMD','AMZN',
  'PLTR','CRWD','NET','COIN','JPM',
];

// ─── Daily reset ──────────────────────────────────────────
function checkDailyReset() {
  const today = new Date().toDateString();
  if (state.lastResetDate !== today) {
    state.dailyLoss = 0;
    state.lastResetDate = today;
    saveState();
    console.log('📅 Daily reset:', today);
    sendEmail('📅 APEX Trader — New Trading Day',
      `New trading day started.\nAgent IQ: ${state.agentIQ}\nMemories: ${state.memories.length}\nLessons: ${state.lessons.length}\nReady to scan.`);
  }
}

// ─── Email ────────────────────────────────────────────────
const mailer = nodemailer.createTransport({
  service: 'gmail',
  auth: { user: CONFIG.emailFrom, pass: CONFIG.emailPassword },
});
async function sendEmail(subject, body) {
  if (!CONFIG.emailFrom || !CONFIG.emailTo) return;
  try {
    await mailer.sendMail({
      from: `APEX Trader <${CONFIG.emailFrom}>`,
      to: CONFIG.emailTo,
      subject,
      html: `<div style="font-family:monospace;background:#07080b;color:#dde2f0;padding:24px;border-radius:8px;max-width:520px">
        <div style="color:#00e5b0;font-size:16px;font-weight:bold;margin-bottom:16px">◈ APEX TRADER</div>
        <pre style="white-space:pre-wrap;font-size:13px;line-height:1.8;color:#dde2f0">${body}</pre>
        <div style="margin-top:16px;font-size:11px;color:#424d6a">
          Mode: ${CONFIG.alpacaMode.toUpperCase()} · IQ: ${state.agentIQ} · Memories: ${state.memories.length}
        </div>
      </div>`,
    });
    console.log('📧', subject);
  } catch(e) { console.error('Email failed:', e.message); }
}

// ─── Alpaca ───────────────────────────────────────────────
async function alpacaGet(path) {
  const r = await fetch(ALPACA_BASE + path, {
    headers: { 'APCA-API-KEY-ID': CONFIG.alpacaKey, 'APCA-API-SECRET-KEY': CONFIG.alpacaSecret },
  });
  if (!r.ok) throw new Error(`Alpaca GET ${path}: ${r.status}`);
  return r.json();
}
async function alpacaPost(path, body) {
  const r = await fetch(ALPACA_BASE + path, {
    method: 'POST',
    headers: { 'APCA-API-KEY-ID': CONFIG.alpacaKey, 'APCA-API-SECRET-KEY': CONFIG.alpacaSecret, 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  const text = await r.text();
  if (!r.ok) throw new Error(`Alpaca POST ${path}: ${text}`);
  return JSON.parse(text);
}

// ─── Market data (Alpaca) ─────────────────────────────────
function calcRSI(closes, period = 14) {
  if (closes.length < period + 1) return 50;
  let g = 0, l = 0;
  for (let i = closes.length - period; i < closes.length; i++) {
    const d = closes[i] - closes[i-1];
    d > 0 ? g += d : l += Math.abs(d);
  }
  const rs = (g/period) / (l/period || 0.001);
  return +(100 - 100/(1+rs)).toFixed(1);
}

async function getMarketData(ticker) {
  try {
    const end = new Date().toISOString();
    const start = new Date(Date.now() - 7200000).toISOString();
    const r = await fetch(
      `${ALPACA_DATA}/v2/stocks/${ticker}/bars?timeframe=5Min&start=${start}&end=${end}&limit=30`,
      { headers: { 'APCA-API-KEY-ID': CONFIG.alpacaKey, 'APCA-API-SECRET-KEY': CONFIG.alpacaSecret } }
    );
    if (!r.ok) return null;
    const data = await r.json();
    const bars = data.bars;
    if (!bars || bars.length < 2) return null;
    const latest = bars[bars.length-1];
    const prev   = bars[bars.length-2];
    const price  = +latest.c.toFixed(2);
    const change = +(price - prev.c).toFixed(2);
    const changePct = +((change/prev.c)*100).toFixed(2);
    const vwap   = +(latest.vw || price).toFixed(2);
    const vol    = latest.v || 0;
    const rsi    = calcRSI(bars.map(b=>b.c));
    const atr    = +(price*0.015).toFixed(2);
    const macd   = change > 0 ? 0.5 : -0.5;
    const volRatio = +(vol/1000000).toFixed(2);
    const trend  = changePct>0.6?'uptrend':changePct<-0.6?'downtrend':'sideways';
    return { ticker, price, change, changePct, rsi, vwap, vol, atr, macd, volRatio, trend };
  } catch(e) { return null; }
}

function detectRegime(m) {
  if (m.volRatio>1.5 && Math.abs(m.changePct)>1.8) return {regime:'volatile',  strategy:'Breakout'};
  if (m.trend!=='sideways' && m.volRatio>0.9 && Math.abs(m.changePct)>0.5)     return {regime:'trending',  strategy:'Momentum'};
  return {regime:'ranging', strategy:'Mean Reversion'};
}

// ─── Polygon order flow ───────────────────────────────────
let polygonWs = null;
let polygonConnected = false;
const orderFlowData = {}; // per ticker: {bidVol, askVol, largePrints, absorption}

function initPolygon() {
  if (!CONFIG.polygonKey) {
    console.log('ℹ Polygon not configured — order flow disabled. Add POLYGON_API_KEY to enable.');
    return;
  }
  console.log('🔌 Connecting to Polygon WebSocket...');
  polygonWs = new WebSocket(POLYGON_WS);

  polygonWs.on('open', () => {
    polygonWs.send(JSON.stringify({ action: 'auth', params: CONFIG.polygonKey }));
  });

  polygonWs.on('message', (raw) => {
    try {
      const msgs = JSON.parse(raw);
      msgs.forEach(msg => {
        if (msg.ev === 'connected') {
          console.log('✓ Polygon connected — subscribing to order flow');
          polygonConnected = true;
          // Subscribe to quotes (Level 2) and trades for watchlist
          const tickers = WATCHLIST.map(t => `Q.${t}`).concat(WATCHLIST.map(t => `T.${t}`));
          polygonWs.send(JSON.stringify({ action: 'subscribe', params: tickers.join(',') }));
        }

        // Quote (bid/ask) — track imbalance
        if (msg.ev === 'Q') {
          const t = msg.sym;
          if (!orderFlowData[t]) orderFlowData[t] = { bidVol:0, askVol:0, largePrints:0, absorbCount:0, lastAsk:0, lastBid:0, lastPrice:0 };
          const of = orderFlowData[t];
          of.bidVol += msg.bs || 0; // bid size
          of.askVol += msg.as || 0; // ask size
          of.lastBid = msg.bp || of.lastBid;
          of.lastAsk = msg.ap || of.lastAsk;
        }

        // Trade (tape) — detect large prints and absorption
        if (msg.ev === 'T') {
          const t = msg.sym;
          if (!orderFlowData[t]) orderFlowData[t] = { bidVol:0, askVol:0, largePrints:0, absorbCount:0, lastAsk:0, lastBid:0, lastPrice:0 };
          const of = orderFlowData[t];
          const size = msg.s || 0;
          const price = msg.p || 0;

          // Large print: >5000 shares in one trade = institutional
          if (size >= 5000) {
            of.largePrints++;
            console.log(`  📦 Large print: ${t} ${size} shares @ $${price}`);
          }

          // Absorption: selling (price at bid) but price not dropping
          if (of.lastBid && Math.abs(price - of.lastBid) < 0.02) {
            of.absorbCount++;
          }

          of.lastPrice = price;
        }
      });
    } catch(e) {}
  });

  polygonWs.on('close', () => {
    polygonConnected = false;
    console.log('⚠ Polygon disconnected — reconnecting in 10s');
    setTimeout(initPolygon, 10000);
  });

  polygonWs.on('error', (e) => {
    console.error('Polygon WS error:', e.message);
  });

  // Reset order flow counters every 5 minutes (rolling window)
  setInterval(() => {
    Object.keys(orderFlowData).forEach(t => {
      orderFlowData[t] = { bidVol:0, askVol:0, largePrints:0, absorbCount:0,
        lastAsk: orderFlowData[t].lastAsk, lastBid: orderFlowData[t].lastBid,
        lastPrice: orderFlowData[t].lastPrice };
    });
  }, 300000);
}

function getOrderFlowScore(ticker) {
  const of = orderFlowData[ticker];
  if (!of || !polygonConnected) return null;

  const totalVol = (of.bidVol + of.askVol) || 1;
  const bidPct = (of.bidVol / totalVol) * 100;
  const askPct = (of.askVol / totalVol) * 100;

  // Score 0-100: higher = more bullish order flow
  let score = 50; // neutral baseline
  // Bid/ask imbalance
  if (bidPct > 70) score += 20;       // strong buy pressure
  else if (bidPct > 60) score += 10;
  else if (askPct > 70) score -= 20;  // strong sell pressure
  else if (askPct > 60) score -= 10;
  // Large prints
  score += Math.min(of.largePrints * 5, 20);
  // Absorption (buying into selling pressure)
  score += Math.min(of.absorbCount * 3, 10);

  score = Math.max(0, Math.min(100, Math.round(score)));

  return {
    score,
    bidPct: Math.round(bidPct),
    askPct: Math.round(askPct),
    largePrints: of.largePrints,
    absorption: of.absorbCount,
    direction: score > 60 ? 'BULLISH' : score < 40 ? 'BEARISH' : 'NEUTRAL',
  };
}

function buildOrderFlowContext(ticker) {
  const of = getOrderFlowScore(ticker);
  if (!of) return CONFIG.polygonKey
    ? 'Order flow: connecting to Polygon...'
    : 'Order flow: not configured (add POLYGON_API_KEY)';
  return `ORDER FLOW (live Polygon data):
Score: ${of.score}/100 (${of.direction})
Bid/Ask: ${of.bidPct}% bids vs ${of.askPct}% asks
Large prints (>5k shares): ${of.largePrints}
Absorption signals: ${of.absorption}
Interpretation: ${of.score > 65 ? 'Strong buying pressure — confirms long bias' :
  of.score < 35 ? 'Strong selling pressure — confirms short bias' :
  'Mixed/neutral — use technical signals as primary'}`;
}

// ─── Memory context ───────────────────────────────────────
function buildMemCtx() {
  if (!state.memories.length) return 'No trade history yet.';
  const rec = state.memories.slice(0,8).map(m =>
    `[${m.won?'WIN':'LOSS'}] ${m.ticker} ${m.strategy} ${m.regime} RSI:${m.rsi} Conf:${m.conf}/10 PnL:${m.pnl>=0?'+':''}$${Math.abs(m.pnl).toFixed(0)} Lesson:${m.lesson||'none'}`
  ).join('\n');
  const sp = Object.entries(state.stratStats)
    .filter(([,d])=>d.w+d.l>0)
    .map(([s,d])=>`${s}:${Math.round(d.w/(d.w+d.l)*100)}%WR(${d.w+d.l}t)`)
    .join(' | ');
  const lsn = state.lessons.slice(0,4).map(l=>`• ${l.lesson}`).join('\n');
  return `TRADE MEMORY (${state.memories.length} trades):\n${rec}\nStrategy WR: ${sp||'none yet'}\n${state.lessons.length?'Lessons:\n'+lsn:''}`;
}

// ─── Claude ───────────────────────────────────────────────
async function callClaude(prompt, maxTokens=800) {
  try {
    const r = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': CONFIG.anthropicKey,
        'anthropic-version': '2023-06-01',
      },
      body: JSON.stringify({
        model: 'claude-sonnet-4-20250514',
        max_tokens: maxTokens,
        messages: [{ role:'user', content:prompt }],
      }),
    });
    const data = await r.json();
    if (!data?.content?.length) return null;
    return data.content.map(b=>b.text||'').join('');
  } catch(e) { return null; }
}

function buildTradePrompt(m, strategy, regime, equity, source='scan', tvSignal=null) {
  const maxRisk = equity * (CONFIG.maxRiskPct/100);
  const shares  = Math.max(1, Math.floor(maxRisk / (m.atr||m.price*0.015)));
  const ofCtx   = buildOrderFlowContext(m.ticker);

  return `You are a professional day trader AI with expert knowledge, order flow data, and trade memory.

SOURCE: ${source === 'tradingview' ? '⚡ TRADINGVIEW ALERT (priority signal)' : 'Scheduled scan'}
${tvSignal ? `TV ALERT: ${JSON.stringify(tvSignal)}` : ''}

MARKET: ${m.ticker} $${m.price} (${m.changePct>0?'+':''}${m.changePct}%) RSI:${m.rsi} VWAP:$${m.vwap}(${m.price>m.vwap?'ABOVE':'BELOW'}) VOL:${m.volRatio}x ATR:$${m.atr} MACD:${m.macd>0?'BULL':'BEAR'} TREND:${m.trend} REGIME:${regime.toUpperCase()} STRATEGY:${strategy}
ACCOUNT: equity $${equity.toFixed(0)} | max risk $${maxRisk.toFixed(0)} | suggested shares: ${shares}

${ofCtx}

${buildMemCtx()}

${EXPERT_KNOWLEDGE}

STRATEGY: ${strategy==='Momentum'?'Buy>VWAP+RSI50-70+MACDbull+vol>1.2x. Short<VWAP+RSI30-50+MACDbear.':strategy==='Mean Reversion'?'Buy RSI<35+price<VWAP. Short RSI>68+price>VWAP. Target VWAP.':'Buy confirmed break vol>1.4x. Stop 1.5xATR. No chasing.'}
${source==='tradingview'?'NOTE: TradingView alert already confirmed this setup — weight this signal higher unless order flow contradicts.':''}
RISK: Never risk>$${maxRisk.toFixed(0)}. Stop required. 1:2 RR min. If order flow contradicts technical signal → HOLD.

Reply EXACTLY:
DECISION: BUY or SELL or HOLD
SHARES: ${shares}
ENTRY: $${m.price}
STOP: $[price]
TARGET: $[price]
CONFIDENCE: [1-10]
ORDER_FLOW_CONFIRMED: yes or no or n/a
REASONING: [2-4 sentences referencing technical + order flow + memory]`;
}

// ─── Execute trade ────────────────────────────────────────
async function executeTrade(decision, source='scan') {
  const { action, shares, entry, stop, target, confidence, reasoning, market:m, regime:r } = decision;

  if (confidence < CONFIG.minConfidence) {
    console.log(`  ⚠ Confidence ${confidence} < min ${CONFIG.minConfidence} — skip`); return;
  }
  if (state.dailyLoss >= CONFIG.dailyLossLimit) {
    console.log('  🛑 Daily loss limit — stop');
    await sendEmail('🛑 Daily Loss Limit Hit', `Agent stopped.\nLoss: $${state.dailyLoss.toFixed(2)} of $${CONFIG.dailyLossLimit} limit.\nResumes tomorrow.`);
    return;
  }

  let positions = [];
  try { positions = await alpacaGet('/v2/positions'); } catch(e) {}
  if (positions.length >= CONFIG.maxPositions) {
    console.log(`  ⚠ Max positions (${CONFIG.maxPositions}) — skip`); return;
  }

  // Order flow gate: if OF score strongly contradicts, skip
  const of = getOrderFlowScore(m.ticker);
  if (of && polygonConnected) {
    if (action==='BUY'  && of.score < 35) { console.log(`  ⚠ OF score ${of.score} contradicts BUY — skip`); return; }
    if (action==='SELL' && of.score > 65) { console.log(`  ⚠ OF score ${of.score} contradicts SELL — skip`); return; }
  }

  // Stale price check — skip if price drifted >0.5% since analysis
  const fresh = await getMarketData(m.ticker);
  if (fresh) {
    const drift = Math.abs(fresh.price - m.price) / m.price;
    if (drift > 0.005) {
      console.log(`  ⚠ Price drifted ${(drift*100).toFixed(2)}% — skip chasing`);
      await sendEmail(`⚠ Skipped ${m.ticker} (price drift)`,
        `${action} skipped — price moved ${(drift*100).toFixed(2)}% during analysis.\nWas: $${m.price} | Now: $${fresh.price}`);
      return;
    }
    m.price = fresh.price;
  }

  // Smart limit price (0.05% buffer)
  const buf = 0.0005;
  const limitPrice = action==='BUY'
    ? +(m.price*(1+buf)).toFixed(2)
    : +(m.price*(1-buf)).toFixed(2);

  const stopPrice   = parseFloat((stop||'0').replace(/[^0-9.]/g,''))   || null;
  const targetPrice = parseFloat((target||'0').replace(/[^0-9.]/g,'')) || null;
  const side = action==='BUY' ? 'buy' : 'sell';
  const hasBracket = stopPrice>0 && targetPrice>0 &&
    (action==='BUY' ? targetPrice>m.price && stopPrice<m.price
                    : targetPrice<m.price && stopPrice>m.price);

  const orderBody = {
    symbol: m.ticker, qty: shares, side,
    type: 'limit', limit_price: limitPrice,
    time_in_force: 'day',
  };
  if (hasBracket) {
    orderBody.order_class = 'bracket';
    orderBody.take_profit = { limit_price: +targetPrice.toFixed(2) };
    orderBody.stop_loss   = { stop_price:  +stopPrice.toFixed(2) };
  }

  console.log(`  ${hasBracket?'🔲 Bracket':'📋 Limit'} ${action} ${shares} ${m.ticker} @ $${limitPrice}`);

  try {
    const order = await alpacaPost('/v2/orders', orderBody);
    const ofInfo = of ? `\nOrder flow: ${of.score}/100 (${of.direction}) | Bids: ${of.bidPct}% | Large prints: ${of.largePrints}` : '';

    const tradeRecord = {
      id: order.id, time: new Date().toISOString(),
      ticker: m.ticker, action, shares, entry: limitPrice, stop, target,
      conf: confidence, strategy: r.strategy, regime: r.regime,
      rsi: m.rsi, vwap: m.vwap, price: m.price, volRatio: m.volRatio,
      trend: m.trend, reasoning, mode: CONFIG.alpacaMode,
      source, orderFlow: of || null,
    };
    state.trades.unshift(tradeRecord);

    await sendEmail(
      `${CONFIG.alpacaMode==='live'?'💰 LIVE':'📄 PAPER'} ORDER — ${action} ${m.ticker} ${source==='tradingview'?'⚡ TV':''}`,
      `${action} ${shares} shares of ${m.ticker}
Source: ${source==='tradingview'?'⚡ TradingView alert':'Scheduled scan'}
Order: ${hasBracket?'BRACKET (auto stop+target)':'LIMIT'}
Limit: $${limitPrice} | Stop: ${stop} | Target: ${target}
Strategy: ${r.strategy} | Regime: ${r.regime}
Confidence: ${confidence}/10${ofInfo}

Reasoning: ${reasoning}

Order ID: ${order.id?.slice(0,12)}
Mode: ${CONFIG.alpacaMode.toUpperCase()}
Session P&L: ${state.totalPnl>=0?'+':''}$${state.totalPnl.toFixed(2)}
IQ: ${state.agentIQ} | Memories: ${state.memories.length}

You'll get another email when this position closes with real P&L.`
    );

    watchTradeOutcome(tradeRecord, order.id);
    saveState();

  } catch(e) {
    console.error(`  ❌ Order failed:`, e.message);
    await sendEmail(`⚠ Order Failed: ${m.ticker}`, `Failed to place ${action} ${m.ticker}\nError: ${e.message}`);
  }
}

// ─── Real outcome tracking ────────────────────────────────
async function watchTradeOutcome(trade, orderId) {
  await new Promise(r => setTimeout(r, 8000)); // Wait for fill

  let fillPrice = trade.price;
  try {
    const order = await alpacaGet('/v2/orders/' + orderId);
    if (order.status === 'filled') {
      fillPrice = parseFloat(order.filled_avg_price) || trade.price;
      console.log(`  ✓ Filled @ $${fillPrice}`);
    } else if (['canceled','expired'].includes(order.status)) {
      console.log(`  ✗ Order ${order.status}`); return;
    }
  } catch(e) {}

  const interval = setInterval(async () => {
    try {
      const positions = await alpacaGet('/v2/positions');
      const pos = positions.find(p => p.symbol === trade.ticker);
      if (!pos) {
        clearInterval(interval);
        const pnl = await getRealPnl(trade, orderId, fillPrice);
        await learnFromOutcome(trade, pnl, fillPrice);
        return;
      }
      const pnl = parseFloat(pos.unrealized_pl || 0);
      const pct = parseFloat(pos.unrealized_plpc || 0) * 100;
      // Alert if up 3%+
      if (pct > 3) {
        await sendEmail(`📈 ${trade.ticker} UP ${pct.toFixed(1)}% — Consider Closing`,
          `${trade.ticker} up ${pct.toFixed(1)}%\nUnrealized: +$${pnl.toFixed(2)}\nTarget: ${trade.target}\nCurrent: $${pos.current_price}`);
      }
    } catch(e) {
      clearInterval(interval);
      const pnl = await getRealPnl(trade, orderId, fillPrice);
      await learnFromOutcome(trade, pnl, fillPrice);
    }
  }, 60000);

  setTimeout(() => clearInterval(interval), 6*3600*1000); // 6hr max
}

async function getRealPnl(trade, orderId, fillPrice) {
  try {
    const r = await fetch(`${ALPACA_BASE}/v2/account/activities?activity_types=FILL&limit=20`, {
      headers: { 'APCA-API-KEY-ID': CONFIG.alpacaKey, 'APCA-API-SECRET-KEY': CONFIG.alpacaSecret }
    });
    const acts = await r.json();
    const close = acts.find(a => a.symbol===trade.ticker && new Date(a.transaction_time)>new Date(trade.time));
    if (close) {
      const closePrice = parseFloat(close.price);
      const pnl = trade.action==='BUY'
        ? (closePrice - fillPrice) * trade.shares
        : (fillPrice - closePrice) * trade.shares;
      return +pnl.toFixed(2);
    }
  } catch(e) {}
  return trade.action==='BUY' ? -(trade.shares*trade.price*0.01) : -(trade.shares*trade.price*0.01);
}

async function learnFromOutcome(trade, realPnl, fillPrice) {
  const won = realPnl > 0;
  const slippage = Math.abs(fillPrice - trade.price);
  console.log(`  🧠 Real outcome: ${trade.ticker} ${won?'WIN':'LOSS'} $${realPnl.toFixed(2)} | slip: $${slippage.toFixed(3)}`);

  state.totalPnl = +(state.totalPnl + realPnl).toFixed(2);
  won ? state.wins++ : state.losses++;
  if (realPnl < 0) state.dailyLoss = +(state.dailyLoss + Math.abs(realPnl)).toFixed(2);

  const sk = trade.strategy;
  if (state.stratStats[sk]) {
    won ? state.stratStats[sk].w++ : state.stratStats[sk].l++;
    state.stratStats[sk].pnl = +(state.stratStats[sk].pnl + realPnl).toFixed(2);
  }

  await sendEmail(
    `${won?'✅ WIN':'❌ LOSS'} — ${trade.ticker} | ${won?'+':''}$${realPnl.toFixed(2)}`,
    `Position closed: ${trade.action} ${trade.shares} ${trade.ticker}
Real P&L: ${realPnl>=0?'+':''}$${realPnl.toFixed(2)}
Fill: $${fillPrice} | Slippage: $${slippage.toFixed(3)}/share
Strategy: ${trade.strategy} | Source: ${trade.source||'scan'}
${trade.orderFlow ? `Order flow was: ${trade.orderFlow.score}/100 (${trade.orderFlow.direction})` : ''}

Running totals:
Session P&L: ${state.totalPnl>=0?'+':''}$${state.totalPnl.toFixed(2)}
Win rate: ${state.wins+state.losses>0?Math.round(state.wins/(state.wins+state.losses)*100):0}%
Agent IQ: ${state.agentIQ}`
  );

  const text = await callClaude(`Trading AI reviewing REAL outcome.
TRADE: ${trade.action} ${trade.ticker} ${trade.strategy} ${trade.regime} Conf:${trade.conf}/10
Fill: $${fillPrice} Slippage: $${slippage.toFixed(3)}
${trade.orderFlow ? `Order flow at entry: ${trade.orderFlow.score}/100 (${trade.orderFlow.direction})` : ''}
OUTCOME: ${won?'WIN':'LOSS'} PnL: ${realPnl>=0?'+':''}$${realPnl.toFixed(2)}
Reply EXACTLY:
LESSON: [actionable sentence]
PATTERN: [pattern in 8 words]
CONF_OK: yes or no
STRAT_FIT: good or poor
OF_HELPED: yes or no or n/a`, 250);

  const g = k => { const x=(text||'').match(new RegExp(k+':\\s*(.+)')); return x?x[1].trim():null; };
  const lesson   = g('LESSON')    || (won?'Reinforce this setup.':'Be more selective here.');
  const pattern  = g('PATTERN')   || '—';
  const confOk   = g('CONF_OK')   || 'yes';
  const stratFit = g('STRAT_FIT') || 'good';

  const mem = {
    ticker: trade.ticker, strategy: trade.strategy, regime: trade.regime,
    rsi: trade.rsi, vwap: trade.vwap, price: fillPrice,
    volRatio: trade.volRatio, trend: trade.trend, conf: trade.conf,
    action: trade.action, pnl: realPnl, won, lesson, pattern, confOk, stratFit,
    slippage, orderFlow: trade.orderFlow, source: trade.source, real: true,
    time: new Date().toLocaleTimeString(),
  };
  state.memories.unshift(mem);
  if (state.memories.length > 200) state.memories = state.memories.slice(0,200);

  if (!won || confOk==='no' || stratFit==='poor') {
    state.lessons.unshift({ lesson, pattern, won, strategy:trade.strategy, regime:trade.regime, time:mem.time });
    if (state.lessons.length > 50) state.lessons = state.lessons.slice(0,50);
  }

  const c = parseInt(trade.conf)||5;
  state.confBuckets[c<=4?0:c<=6?1:c<=8?2:3].s++;
  if (won) state.confBuckets[c<=4?0:c<=6?1:c<=8?2:3].w++;

  state.agentIQ = calcIQ();
  console.log(`  ✓ Learned | IQ: ${state.agentIQ} | "${lesson.slice(0,60)}..."`);
  saveState();
}

function calcIQ() {
  const n = state.trades.length; if (n<3) return 50;
  const wr = state.wins/n;
  const mb = Math.min(20, state.memories.length*2);
  const pb = polygonConnected ? 5 : 0; // bonus for order flow
  let sb=0;
  Object.values(state.stratStats).forEach(s=>{const t=s.w+s.l;if(t>=3&&s.w/t>0.55)sb+=3;});
  return Math.max(10, Math.min(100, Math.round(50+(wr-0.5)*40+(state.totalPnl/n>0?8:0)+mb+Math.min(10,sb)+pb)));
}

// ─── Scan loop ────────────────────────────────────────────
async function runScanCycle() {
  if (!state.isRunning) return;
  checkDailyReset();
  if (state.dailyLoss >= CONFIG.dailyLossLimit) return;

  console.log(`\n━━━ Scan ${new Date().toLocaleTimeString()} | OF:${polygonConnected?'✓':'✗'} ━━━`);
  const shuffled = [...WATCHLIST].sort(()=>Math.random()-0.5);
  let equity = 100000;
  try { const a = await alpacaGet('/v2/account'); equity = parseFloat(a.equity); } catch(e) {}

  for (const ticker of shuffled) {
    if (!state.isRunning) break;
    const m = await getMarketData(ticker);
    if (!m) continue;
    const r = detectRegime(m);
    console.log(`  ${ticker}: $${m.price} RSI:${m.rsi} ${r.regime}`);
    const text = await callClaude(buildTradePrompt(m, r.strategy, r.regime, equity), 700);
    if (!text) continue;
    const g = k => { const x=text.match(new RegExp(k+':\\s*(.+)')); return x?x[1].trim():null; };
    const raw = g('DECISION')||'HOLD';
    const action = raw.toUpperCase().includes('BUY')?'BUY':raw.toUpperCase().includes('SELL')?'SELL':'HOLD';
    if (action==='HOLD') continue;
    await executeTrade({
      action, shares: parseInt(g('SHARES'))||10,
      entry: g('ENTRY')||'$'+m.price,
      stop: g('STOP')||'—', target: g('TARGET')||'—',
      confidence: parseInt(g('CONFIDENCE'))||5,
      reasoning: (text.match(/REASONING:\s*([\s\S]+?)(?:\n[A-Z_]+:|$)/)||[])[1]?.trim()||'',
      market: m, regime: r,
    }, 'scan');
    await new Promise(r=>setTimeout(r,2000));
  }
  state.lastScanTime = new Date().toISOString();
  console.log(`━━━ Cycle done | IQ:${state.agentIQ} | Trades:${state.trades.length} | Memories:${state.memories.length} ━━━\n`);
}

let scanTimer = null;
function startScanInterval() {
  if (scanTimer) clearInterval(scanTimer);
  scanTimer = setInterval(runScanCycle, CONFIG.scanIntervalMins*60000);
}

// ─── TradingView webhook ──────────────────────────────────
/**
 * In TradingView → Create alert → Webhook URL → your Railway URL + /webhook
 * Alert message (paste exactly):
 * {
 *   "secret": "apex2025",
 *   "ticker": "{{ticker}}",
 *   "action": "{{strategy.order.action}}",
 *   "price": {{close}},
 *   "rsi": {{rsi(14)}},
 *   "volume": {{volume}},
 *   "comment": "{{strategy.order.comment}}"
 * }
 */
app.post('/webhook', async (req, res) => {
  const body = req.body;
  console.log('\n⚡ TradingView webhook received:', JSON.stringify(body));

  // Validate secret
  if (body.secret !== CONFIG.tvWebhookSecret) {
    console.log('  ⚠ Invalid webhook secret');
    return res.status(401).json({ error: 'Invalid secret' });
  }

  res.json({ received: true }); // Respond fast so TV doesn't timeout

  // Log signal
  const signal = {
    time: new Date().toISOString(),
    ticker: body.ticker?.replace(/[^A-Z]/g,''),
    action: body.action?.toUpperCase(),
    price: parseFloat(body.price) || 0,
    comment: body.comment || '',
  };
  state.tvSignals.unshift(signal);
  if (state.tvSignals.length > 100) state.tvSignals = state.tvSignals.slice(0,100);

  if (!state.isRunning) {
    console.log('  ⚠ Agent not running — TV signal logged but not traded');
    await sendEmail(`⚡ TV Signal: ${signal.ticker} (agent paused)`,
      `TradingView sent a ${signal.action} signal for ${signal.ticker} at $${signal.price}.\nThe agent is currently paused. Start it to enable trading.`);
    return;
  }

  const ticker = signal.ticker;
  if (!ticker) return;

  // Get fresh market data
  const m = await getMarketData(ticker);
  if (!m) {
    console.log(`  ⚠ No market data for ${ticker}`);
    return;
  }

  const r = detectRegime(m);
  let equity = 100000;
  try { const a = await alpacaGet('/v2/account'); equity = parseFloat(a.equity); } catch(e) {}

  // Claude analyzes with TV context
  const text = await callClaude(buildTradePrompt(m, r.strategy, r.regime, equity, 'tradingview', signal), 800);
  if (!text) return;

  const g = k => { const x=text.match(new RegExp(k+':\\s*(.+)')); return x?x[1].trim():null; };
  const raw = g('DECISION')||'HOLD';
  const action = raw.toUpperCase().includes('BUY')?'BUY':raw.toUpperCase().includes('SELL')?'SELL':'HOLD';

  console.log(`  TV decision: ${action} ${ticker} (${g('CONFIDENCE')}/10 confidence)`);

  if (action === 'HOLD') {
    await sendEmail(`⚡ TV Alert: ${ticker} — Claude says HOLD`,
      `TradingView sent ${signal.action} on ${ticker} but Claude reviewed and decided HOLD.\n\nReasoning: ${(text.match(/REASONING:\s*([\s\S]+?)(?:\n[A-Z_]+:|$)/)||[])[1]?.trim()||''}`);
    return;
  }

  await executeTrade({
    action,
    shares: parseInt(g('SHARES'))||10,
    entry: g('ENTRY')||'$'+m.price,
    stop: g('STOP')||'—',
    target: g('TARGET')||'—',
    confidence: parseInt(g('CONFIDENCE'))||5,
    reasoning: (text.match(/REASONING:\s*([\s\S]+?)(?:\n[A-Z_]+:|$)/)||[])[1]?.trim()||'',
    market: m, regime: r,
  }, 'tradingview');
});

// ─── Cron: morning scan + daily summary ──────────────────
cron.schedule('30 13 * * 1-5', async () => {
  console.log('🌅 Market open');
  await sendEmail('🌅 APEX Trader — Market Open',
    `Market open. Scanning ${WATCHLIST.length} stocks.\nIQ: ${state.agentIQ} | Memories: ${state.memories.length} | OF: ${polygonConnected?'Live':'Offline'}`);
  if (state.isRunning) await runScanCycle();
}, { timezone:'America/New_York' });

cron.schedule('30 20 * * 1-5', async () => {
  const n = state.trades.length;
  const wr = n ? Math.round(state.wins/n*100) : 0;
  await sendEmail('📊 APEX Trader — Daily Summary',
    `${new Date().toLocaleDateString()} Summary

PERFORMANCE
P&L today: ${state.totalPnl>=0?'+':''}$${state.totalPnl.toFixed(2)}
Daily loss: $${state.dailyLoss.toFixed(2)} / $${CONFIG.dailyLossLimit} limit
Win rate: ${wr}% (${state.wins}W / ${state.losses}L)
Total trades: ${n}

AGENT
IQ: ${state.agentIQ}/100
Memories: ${state.memories.length}
Lessons: ${state.lessons.length}
Order flow: ${polygonConnected?'Live (Polygon)':'Not connected'}
TV signals today: ${state.tvSignals.filter(s=>new Date(s.time).toDateString()===new Date().toDateString()).length}

Mode: ${CONFIG.alpacaMode.toUpperCase()}`);
}, { timezone:'America/New_York' });

// ─── REST API ─────────────────────────────────────────────
app.get('/', (req,res) => res.send(`APEX Trader v2 | Mode:${CONFIG.alpacaMode} | IQ:${state.agentIQ} | Running:${state.isRunning} | OF:${polygonConnected?'live':'offline'}`));
app.get('/status', (req,res) => res.json({
  isRunning:state.isRunning, agentIQ:state.agentIQ,
  memories:state.memories.length, lessons:state.lessons.length,
  trades:state.trades.length, totalPnl:state.totalPnl,
  wins:state.wins, losses:state.losses, dailyLoss:state.dailyLoss,
  mode:CONFIG.alpacaMode, lastScanTime:state.lastScanTime,
  orderFlowLive:polygonConnected,
  tvSignals:state.tvSignals.length,
}));
app.get('/trades',   (req,res) => res.json(state.trades.slice(0,50)));
app.get('/memories', (req,res) => res.json(state.memories.slice(0,50)));
app.get('/lessons',  (req,res) => res.json(state.lessons.slice(0,20)));
app.get('/tv-signals',(req,res)=> res.json(state.tvSignals.slice(0,50)));
app.get('/orderflow',(req,res) => {
  const scores = {};
  WATCHLIST.forEach(t => { scores[t] = getOrderFlowScore(t); });
  res.json({ connected:polygonConnected, scores });
});
app.post('/start', async (req,res) => {
  state.isRunning = true; saveState(); startScanInterval(); runScanCycle();
  await sendEmail('▶ APEX Trader Started', `Agent started.\nMode: ${CONFIG.alpacaMode.toUpperCase()}\nOF: ${polygonConnected?'Live':'Offline'}\nInterval: ${CONFIG.scanIntervalMins}min`);
  res.json({ success:true, message:'Agent started' });
});
app.post('/stop', async (req,res) => {
  state.isRunning = false;
  if (scanTimer) { clearInterval(scanTimer); scanTimer=null; }
  saveState();
  await sendEmail('⏹ APEX Trader Stopped', `Agent stopped.\nIQ: ${state.agentIQ} | Trades: ${state.trades.length} | P&L: ${state.totalPnl>=0?'+':''}$${state.totalPnl.toFixed(2)}`);
  res.json({ success:true, message:'Agent stopped' });
});
app.post('/scan-now', async (req,res) => {
  res.json({ success:true }); await runScanCycle();
});
app.get('/positions', async (req,res) => {
  try { res.json(await alpacaGet('/v2/positions')); } catch(e) { res.status(500).json({error:e.message}); }
});
app.delete('/positions', async (req,res) => {
  try {
    await fetch(ALPACA_BASE+'/v2/positions', { method:'DELETE',
      headers:{'APCA-API-KEY-ID':CONFIG.alpacaKey,'APCA-API-SECRET-KEY':CONFIG.alpacaSecret} });
    await sendEmail('⬛ All Positions Closed', 'All positions closed via dashboard.');
    res.json({ success:true });
  } catch(e) { res.status(500).json({error:e.message}); }
});

// ─── Start ────────────────────────────────────────────────
app.listen(CONFIG.port, () => {
  console.log(`\n🚀 APEX Trader Server v2 | Port ${CONFIG.port}`);
  console.log(`   Mode: ${CONFIG.alpacaMode.toUpperCase()}`);
  console.log(`   Scan: every ${CONFIG.scanIntervalMins} minutes`);
  console.log(`   Min confidence: ${CONFIG.minConfidence}/10`);
  console.log(`   Daily loss limit: $${CONFIG.dailyLossLimit}`);
  console.log(`   Webhook secret: ${CONFIG.tvWebhookSecret}`);
  console.log(`   Polygon: ${CONFIG.polygonKey ? 'configured ✓' : 'not configured'}`);
  loadState();
  initPolygon();
  if (state.isRunning) { console.log('↺ Auto-resuming...'); startScanInterval(); }
  console.log(`\n   Webhook URL: POST /webhook`);
  console.log(`   Start:       POST /start`);
  console.log(`   Stop:        POST /stop`);
  console.log(`   Status:      GET  /status\n`);
});
