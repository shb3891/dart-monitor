/**
 * Telegram Bot Webhook Handler for Cloudflare Workers
 * 
 * 기능:
 * - 텔레그램 메시지 즉시 응답
 * - Google Sheets에서 종목 정보 검색
 * - 명령어 처리 (/list, /total, /upcoming 등)
 * - 종목명/ISIN 자유 검색
 * 
 * 환경변수 (Worker Secrets):
 * - TELEGRAM_BOT_TOKEN: 텔레그램 봇 토큰
 * - GCP_SERVICE_ACCOUNT_KEY: Google Service Account JSON (문자열)
 * - SHEET_ID: Google Sheet ID
 * - WEBHOOK_SECRET: Webhook 검증용 시크릿 (보안)
 */

// ============================================================
// [상수]
// ============================================================
const SHEET_PORTFOLIO_IDX = 0;
const SHEET_SCHEDULE = '풋콜스케줄';
const SHEET_CAPITAL = '자본변동이력';
const SHEET_MATCH = '주식코드매칭';
const SHEET_ALIAS = '별칭사전';
const SHEET_HEDGE = '주식·헤지현황';
const SHEET_FUNDS = '펀드별보유';

const EVENT_EMOJI = {
  '전환청구시작': '🟦',
  '전환청구종료': '🟦',
  '만기': '🟥',
  '리픽싱': '🟨',
  '풋옵션': '🟢',
  '콜옵션': '🟣',
};

// 한국 시간 기준 오늘(UTC 자정 ms). Worker는 UTC로 돌아서 new Date()를 그대로 쓰면 아침 9시 전엔 하루 어긋남
function kstTodayMs() {
  const k = new Date(Date.now() + 9 * 60 * 60 * 1000);
  return Date.UTC(k.getUTCFullYear(), k.getUTCMonth(), k.getUTCDate());
}

// 'YYYY-MM-DD' → 오늘과의 날짜 차이(일). 날짜가 아니면 null
function dayDiff(dateStr, todayMs) {
  const t = Date.parse(String(dateStr || '').trim());
  return isNaN(t) ? null : Math.round((t - todayMs) / 86400000);
}

// 풋·콜 청구(통지)기간 상태: s=시작일까지, en=종료일까지 남은 날, ongoing=오늘이 기간 안
function eventWindow(e, todayMs) {
  const s = dayDiff(e.start_date, todayMs);
  if (s === null) return null;
  const hasWin = (e.event_type === '풋옵션' || e.event_type === '콜옵션')
    && !!e.end_date && e.end_date > e.start_date;
  const en = hasWin ? dayDiff(e.end_date, todayMs) : null;
  return { s, en, hasWin, ongoing: hasWin && s <= 0 && en !== null && en >= 0 };
}

const dLabelOf = d => (d === 0 ? 'D-DAY' : `D-${d}`);
// 진행 중인 기간의 꼬리표: 오늘 시작이면 같이 알려 줌
const endLabelOf = (en, s) => `${s === 0 ? '오늘 시작, ' : ''}${en === 0 ? '오늘 마감' : `마감 D-${en}`}`;
// 2026-11-26~2026-12-26 → 2026-11-26~12-26 (같은 해면 종료일 연도 생략)
const rangeOf = e => (e.end_date && e.end_date.slice(0, 4) === e.start_date.slice(0, 4)
  ? `${e.start_date}~${e.end_date.slice(5)}` : `${e.start_date}~${e.end_date}`);


// ============================================================
// [메인 핸들러]
// ============================================================
export default {
  // Cron Trigger: 시간대별로 다른 작업 실행
  async scheduled(event, env, ctx) {
    const now = new Date();
    const kstHour = (now.getUTCHours() + 9) % 24;
    const kstMin = now.getUTCMinutes();
    const dayOfWeek = (now.getUTCDay() + (now.getUTCHours() + 9 >= 24 ? 1 : 0)) % 7;
    // dayOfWeek: 0=일, 1=월, ..., 6=토
    const isWeekday = dayOfWeek >= 1 && dayOfWeek <= 5;
    
    console.log(`Cron triggered at KST ${kstHour}:${String(kstMin).padStart(2, '0')} (day=${dayOfWeek}, weekday=${isWeekday})`);
    
    // 공시 알림: 평일 07:00 ~ 20:00 매 실행
    if (isWeekday && kstHour >= 7 && kstHour < 20) {
      ctx.waitUntil(checkNewDisclosures(env));
    }
    
    // 주가 10% 변동: 평일 장중 (09:00 ~ 15:30) 매 3분
    if (isWeekday && (kstHour === 9 && kstMin >= 0 || 
                       kstHour >= 10 && kstHour < 15 ||
                       kstHour === 15 && kstMin <= 30)) {
      // 3분마다 실행 (0, 3, 6, 9, ..., 57분)
      if (kstMin % 3 === 0) {
        ctx.waitUntil(checkPriceChanges(env));
      }
    }
  },
  
  async fetch(request, env, ctx) {
    // 1. 기본 GET 요청 (헬스 체크용)
    if (request.method !== 'POST') {
      return new Response('Susung Mezzanine Bot - OK', { status: 200 });
    }

    // 2. Webhook 시크릿 검증 (보안)
    const secret = request.headers.get('X-Telegram-Bot-Api-Secret-Token');
    if (env.WEBHOOK_SECRET && secret !== env.WEBHOOK_SECRET) {
      return new Response('Unauthorized', { status: 401 });
    }

    // 3. JSON 파싱
    let update;
    try {
      update = await request.json();
    } catch (e) {
      return new Response('Invalid JSON', { status: 400 });
    }

    // 4. 메시지 추출
    const message = update.message || update.edited_message;
    if (!message || !message.text) {
      return new Response('OK', { status: 200 });
    }

    const chatId = message.chat.id;
    const messageId = message.message_id;
    const text = message.text.trim();

    // 5. 비동기 처리 (Telegram에는 즉시 200 응답)
    ctx.waitUntil(handleMessage(text, chatId, messageId, env));

    return new Response('OK', { status: 200 });
  },
};


// ============================================================
// [메시지 처리 디스패처]
// ============================================================
async function handleMessage(text, chatId, messageId, env) {
  try {
    if (text.startsWith('/')) {
      // 명령어 처리
      const parts = text.split(/\s+/);
      let cmd = parts[0].toLowerCase();
      if (cmd.includes('@')) cmd = cmd.split('@')[0];
      const args = parts.slice(1).join(' ');

      switch (cmd) {
        case '/help':
        case '/start':
          return await handleHelp(chatId, messageId, env);
        case '/list':
          return await handlePortfolioList(chatId, messageId, env);
        case '/total':
          return await handleTotal(chatId, messageId, env);
        case '/upcoming':
          return await handleUpcoming(chatId, messageId, env, 7);
        case '/upcoming30':
          return await handleUpcoming(chatId, messageId, env, 30);
        case '/capital':
          return await handleCapital(chatId, messageId, env);
        case '/hedge':
        case '/short':
          return await handleHedge(chatId, messageId, env);
        default:
          await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
            `❓ 알 수 없는 명령어: <code>${escapeHtml(cmd)}</code>\n/help 를 입력해보세요.`,
            messageId);
      }
    } else {
      // 종목 검색 (2자 이상)
      if (text.length >= 2) {
        return await handleSearch(text, chatId, messageId, env);
      }
    }
  } catch (err) {
    console.error('handleMessage error:', err);
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
      `❌ 처리 중 오류:\n<code>${escapeHtml(String(err).slice(0, 200))}</code>`,
      messageId);
  }
}


// ============================================================
// [/help 핸들러]
// ============================================================
async function handleHelp(chatId, messageId, env) {
  const msg = `🤖 <b>메자닌 모니터링 봇 명령어</b>

🔍 <b>종목 정보 검색</b>
  종목명 또는 ISIN 입력
  예: <code>천보</code>, <code>디앤디파마텍</code>
  구 사명도 됩니다: <code>탑코</code> → 엔키홀딩스
       <code>KR6278282EB9</code>

📊 <b>보유 현황</b>
/list        - 보유 종목 전체 목록
/total       - 보유 통계 요약 (총액, 손익)
/upcoming    - 7일 내 다가오는 이벤트
/upcoming30  - 30일 내 다가오는 이벤트
/capital     - 최근 30일 자본변동
/hedge       - 주식·차입매도·선물 현황 (메자닌별 헤지)

📌 <b>매칭 관리</b> (susung-alert에서만)
/match, /status, /aliases 등
  └ 자세한 매칭 관리는 GitHub Actions 봇 사용

💡 /help - 이 도움말

⚡ <i>Webhook 봇 — 즉시 응답</i>`;
  await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId, msg, messageId);
}


// ============================================================
// [/list 핸들러]
// ============================================================
async function handlePortfolioList(chatId, messageId, env) {
  const portfolio = await loadPortfolio(env);
  if (!portfolio.length) {
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId, '⚠ 포트폴리오 데이터 없음', messageId);
    return;
  }

  const holdings = portfolio
    .map(p => ({ ...p, amt: parseFloat(String(p.amount || '0').replace(/,/g, '')) || 0 }))
    .filter(p => p.amt > 0)
    .sort((a, b) => b.amt - a.amt);

  const lines = [`📊 <b>보유 종목 목록</b> (${holdings.length}개)\n`];
  holdings.slice(0, 50).forEach((p, i) => {
    const ret = p.return ? ` (${fmtPct(p.return)})` : '';
    // 회차+종류 표시 (예: "6CB", "1EB", "5BW")
    const hosuType = (p.hosu && p.bond_type) ? `${p.hosu}${p.bond_type}` : 
                     (p.bond_type ? p.bond_type : '');
    const suffix = hosuType ? hosuType : '';
    lines.push(`${i + 1}. ${escapeHtml(p.name)}${suffix}: ${p.amt.toFixed(0)}억${ret}`);
  });

  if (holdings.length > 50) {
    lines.push(`\n... 외 ${holdings.length - 50}개`);
  }
  lines.push(`\n💡 종목명 입력으로 상세 보기`);

  await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId, lines.join('\n'), messageId);
}


// ============================================================
// [/total 핸들러]
// ============================================================
async function handleTotal(chatId, messageId, env) {
  const portfolio = await loadPortfolio(env);
  if (!portfolio.length) {
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId, '⚠ 포트폴리오 데이터 없음', messageId);
    return;
  }

  let totalAmt = 0, totalAcq = 0, totalEval = 0;
  const typeCount = { 'CB': 0, 'EB': 0, 'BW': 0 };
  const holdings = [];

  for (const p of portfolio) {
    const amt = parseFloat(String(p.amount || '0').replace(/,/g, '')) || 0;
    if (amt > 0) {
      holdings.push({ ...p, amt });
      totalAmt += amt;
      totalAcq += parseFloat(String(p.acq || '0').replace(/,/g, '')) || 0;
      totalEval += parseFloat(String(p.eval || '0').replace(/,/g, '')) || 0;
      const bt = p.bond_type;
      if (typeCount[bt] !== undefined) typeCount[bt]++;
    }
  }

  holdings.sort((a, b) => b.amt - a.amt);

  const pnl = totalEval - totalAcq;
  const pnlPct = totalAcq > 0 ? (pnl / totalAcq * 100) : 0;
  const pnlEmoji = pnl > 0 ? '📈' : (pnl < 0 ? '📉' : '➖');

  const lines = [
    `📊 <b>보유 현황 요약</b>\n`,
    `📌 총 종목: <b>${holdings.length}개</b>`,
    `💰 총 보유: <b>${totalAmt.toFixed(0)}억원</b>`,
    `💵 취득가 총액: ${totalAcq.toFixed(0)}억원`,
    `📊 시가평가 총액: ${totalEval.toFixed(0)}억원`,
    `${pnlEmoji} 평가손익: <b>${pnl >= 0 ? '+' : ''}${pnl.toFixed(1)}억원</b> (${pnlPct >= 0 ? '+' : ''}${pnlPct.toFixed(2)}%)\n`,
    `📊 <b>종류별</b>`,
  ];
  for (const [bt, cnt] of Object.entries(typeCount)) {
    if (cnt > 0) lines.push(`   • ${bt}: ${cnt}개`);
  }
  lines.push(`\n🏆 <b>보유 상위 5개</b>`);
  holdings.slice(0, 5).forEach(p => {
    const ret = p.return ? ` (${fmtPct(p.return)})` : '';
    const hosuType = (p.hosu && p.bond_type) ? `${p.hosu}${p.bond_type}` : 
                     (p.bond_type ? p.bond_type : '');
    const suffix = hosuType ? hosuType : '';
    lines.push(`   • ${escapeHtml(p.name)}${suffix}: ${p.amt.toFixed(0)}억${ret}`);
  });

  await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId, lines.join('\n'), messageId);
}


// ============================================================
// [/upcoming 핸들러]
// ============================================================
async function handleUpcoming(chatId, messageId, env, days) {
  const [portfolio, schedule] = await Promise.all([
    loadPortfolio(env),
    loadSchedule(env),
  ]);

  const holdingsMap = {};
  portfolio.forEach(p => {
    holdingsMap[p.isin] = p;
  });

  const todayMs = kstTodayMs();

  const upcoming = [];
  for (const event of schedule) {
    const holding = holdingsMap[event.isin];
    if (!holding) continue;
    const amt = parseFloat(String(holding.amount || '0').replace(/,/g, '')) || 0;
    if (amt <= 0) continue;

    const w = eventWindow(event, todayMs);
    if (!w) continue;
    // 시작일이 기간 안이거나, 풋·콜 청구(통지)기간이 지금 진행 중이면 포함
    if ((w.s >= 0 && w.s <= days) || w.ongoing) {
      // 종목의 발행 회차+종류 (예: "2CB", "1EB") — 포트폴리오에서 가져옴
      const hosuType = (holding.hosu && holding.bond_type)
        ? `${holding.hosu}${holding.bond_type}`
        : (holding.bond_type || '');
      upcoming.push({ ...event, diff: w.s, endDiff: w.en, hasWin: w.hasWin, ongoing: w.ongoing,
                      amount: amt, hosuType });
    }
  }

  if (!upcoming.length) {
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
      `📅 <b>${days}일 내 다가오는 이벤트</b>\n\n해당 기간에 보유 종목 이벤트 없음 ✨`,
      messageId);
    return;
  }

  // 유형별 그룹화
  const byType = {};
  upcoming.forEach(e => {
    if (!byType[e.event_type]) byType[e.event_type] = [];
    byType[e.event_type].push(e);
  });

  const nOngoing = upcoming.filter(e => e.ongoing).length;
  const lines = [`📅 <b>${days}일 내 다가오는 이벤트</b> (${upcoming.length}건`
    + `${nOngoing ? `, 진행중 ${nOngoing}건` : ''})\n`];
  const typeOrder = ['만기', '전환청구종료', '전환청구시작', '풋옵션', '콜옵션', '리픽싱'];

  for (const type of typeOrder) {
    const items = byType[type];
    if (!items) continue;
    // 진행 중인 기간 먼저(마감 가까운 순), 그다음 시작일 가까운 순
    items.sort((a, b) => (a.ongoing === b.ongoing
      ? (a.ongoing ? a.endDiff - b.endDiff : a.diff - b.diff)
      : (a.ongoing ? -1 : 1)));
    const emoji = EVENT_EMOJI[type] || '📌';
    const nOn = items.filter(e => e.ongoing).length;
    lines.push(`\n${emoji} <b>${type}</b> (${items.length}건${nOn ? `, 진행중 ${nOn}건` : ''})`);
    // 전부 보여 준다(예전엔 유형별 10건까지라 진행중이 많으면 시작 전 일정이 잘렸음). 길면 나눠 보냄
    items.forEach(e => {
      const chasuStr = e.chasu ? ` ${e.chasu}` : '';
      const nameFull = `${escapeHtml(e.name)}${e.hosuType || ''}`;
      const payStr = e.hasWin && e.pay_date && e.pay_date !== e.end_date ? ` · 지급 ${e.pay_date}` : '';
      const tail = ` · ${e.amount.toFixed(0)}억${payStr}`;
      if (e.ongoing) {
        lines.push(`   • <b>진행중</b> ${rangeOf(e)} (${endLabelOf(e.endDiff, e.diff)}): ${nameFull}${chasuStr}${tail}`);
      } else if (e.hasWin) {
        lines.push(`   • ${rangeOf(e)} (${dLabelOf(e.diff)}): ${nameFull}${chasuStr}${tail}`);
      } else {
        lines.push(`   • ${e.start_date} (${dLabelOf(e.diff)}): ${nameFull}${chasuStr}${tail}`);
      }
    });
  }

  await sendTelegramLines(env.TELEGRAM_BOT_TOKEN, chatId, lines, messageId);
}


// ============================================================
// [/capital 핸들러]
// ============================================================
async function handleCapital(chatId, messageId, env) {
  const actions = await loadCapital(env);
  if (!actions.length) {
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
      '⚠️ <b>자본변동 이력</b>\n\n자본변동 내역 없음 ✨', messageId);
    return;
  }

  // 최근 30일
  const todayDt = new Date();
  const cutoff = new Date(todayDt.getTime() - 30 * 24 * 60 * 60 * 1000);

  const recent = actions.filter(a => {
    if (!a.disclosure_date) return false;
    return new Date(a.disclosure_date) >= cutoff;
  });

  if (!recent.length) {
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
      '⚠️ <b>최근 30일 자본변동</b>\n\n자본변동 없음', messageId);
    return;
  }

  recent.sort((a, b) => b.disclosure_date.localeCompare(a.disclosure_date));

  const typeEmoji = {
    '주식병합': '⚠️📉', '액면병합': '⚠️📉',
    '주식분할': '📈', '액면분할': '📈',
    '무상증자': '🆕', '유상증자': '💰',
    '감자': '⚠️', '주식배당': '🎁',
  };

  const byStock = {};
  recent.forEach(a => {
    if (!byStock[a.stock_name]) byStock[a.stock_name] = [];
    byStock[a.stock_name].push(a);
  });

  const lines = [`⚠️ <b>최근 30일 자본변동</b> (${recent.length}건)\n`];
  for (const [stockName, items] of Object.entries(byStock)) {
    lines.push(`\n🏢 <b>${escapeHtml(stockName)}</b>`);
    items.slice(0, 3).forEach(a => {
      const emoji = typeEmoji[a.action_type] || '🔔';
      lines.push(`   ${emoji} ${a.action_type} (${a.disclosure_date})`);
    });
  }

  await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId, lines.join('\n'), messageId);
}


// ============================================================
// [종목 검색 핸들러]
// ============================================================
async function handleSearch(query, chatId, messageId, env) {
  const portfolio = await loadPortfolio(env);
  if (!portfolio.length) {
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
      '⚠ 포트폴리오 데이터를 불러올 수 없습니다.', messageId);
    return;
  }

  const [aliases, hedgeRows, fundRows] = await Promise.all([loadAliases(env), loadHedge(env), loadFunds(env)]);
  const matches = searchPortfolio(query, portfolio, aliases);

  if (!matches.length) {
    // 메자닌은 없지만 주식·차입매도만 있는 종목 (전환 후 보유 주식 등)
    const terms = expandNames(query, aliases);
    const hs = hedgeRows.filter(h => h.code === query.trim() || terms.some(t => h.name.includes(t) || t.includes(h.name)));
    if (hs.length) {
      for (const h of hs.slice(0, 3)) {
        await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
          `🔹 <b>${escapeHtml(h.name)}</b> (<code>${h.code}</code>) — 보유 메자닌 없음\n\n` + formatHedgeSection(h), messageId);
      }
      return;
    }
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
      `🔍 "<b>${escapeHtml(query)}</b>" 검색 결과: <b>0개</b>\n\n` +
      `💡 팁:\n• 종목명 일부: 천보, 디앤디파마텍\n• ISIN 직접: KR6278282EB9\n• 전체 목록: /list`,
      messageId);
    return;
  }

  // 보유금액 큰 순
  matches.sort((a, b) => {
    const ax = parseFloat(String(a.amount || '0').replace(/,/g, '')) || 0;
    const bx = parseFloat(String(b.amount || '0').replace(/,/g, '')) || 0;
    return bx - ax;
  });

  const [schedule, capital] = await Promise.all([
    loadSchedule(env),
    loadCapital(env),
  ]);

  if (matches.length === 1) {
    // 단일 매칭: 주가도 조회해서 추가
    const stock = matches[0];
    const primaryCode = stock.target_code || stock.issuer_code;
    if (primaryCode) {
      try {
        stock.current_price = await getNaverStockPrice(primaryCode);
      } catch (e) {
        console.error('Price fetch error:', e);
      }
    }
    const msg = formatStockDetail(stock, schedule, capital, { aliases, hedgeRows, fundRows });
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId, msg, messageId);
  } else {
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
      `🔍 "<b>${escapeHtml(query)}</b>" 검색 결과: <b>${matches.length}개</b>\n보유금액 순으로 표시합니다.`,
      messageId);

    for (const stock of matches.slice(0, 5)) {
      // 각 종목 주가 조회
      const primaryCode = stock.target_code || stock.issuer_code;
      if (primaryCode) {
        try {
          stock.current_price = await getNaverStockPrice(primaryCode);
        } catch (e) {
          console.error('Price fetch error:', e);
        }
      }
      const msg = formatStockDetail(stock, schedule, capital, { aliases, hedgeRows, fundRows });
      await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId, msg, messageId);
      await sleep(500);
    }

    if (matches.length > 5) {
      await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
        `... 외 ${matches.length - 5}개 더 있음\n정확한 종목명으로 다시 검색해주세요.`,
        messageId);
    }
  }
}


// ============================================================
// [종목 검색 로직]
// ============================================================
function searchPortfolio(query, portfolio, aliases) {
  query = query.trim();
  const queryUpper = query.toUpperCase();

  // ISIN 직접 매칭
  if (/^KR\d[A-Z0-9]{9}$/.test(queryUpper)) {
    return portfolio.filter(p => p.isin.toUpperCase() === queryUpper);
  }
  // 주식코드(6자리) 매칭: 발행사·교환대상
  if (/^[0-9A-Z]{6}$/.test(queryUpper) && /\d/.test(queryUpper)) {
    const byCode = portfolio.filter(p => p.issuer_code === queryUpper || p.target_code === queryUpper);
    if (byCode.length) return byCode;
  }

  // 구 사명·현 사명·다른 표기 (별칭사전)
  const terms = expandNames(query, aliases || []);
  const U = s => String(s || '').toUpperCase();

  // 정확 종목명
  const exact = portfolio.filter(p => terms.some(t => U(p.name) === U(t)));
  if (exact.length) return exact;

  // 부분 매칭 (종목명·교환대상 회사명)
  return portfolio.filter(p => terms.some(t =>
    U(p.name).includes(U(t)) || (p.target_name && U(p.target_name).includes(U(t)))
  ));
}


// 별칭사전으로 이어진 이름 모두 (질의 자체 포함). 구 사명·현 사명·정식명칭·종목명(예: NEW ↔ 넥스트엔터테인먼트월드)
function normName(s) {
  return String(s || '').replace(/\s+|\(주\)|㈜|주식회사/g, '').toUpperCase();
}

function expandNames(query, aliases) {
  const q = normName(query);
  const names = new Set([String(query).trim()]);
  const group = new Set([q]);
  let changed = true;
  while (changed) {
    changed = false;
    for (const [a, b] of aliases || []) {
      const na = normName(a), nb = normName(b);
      // 3글자 이상이면 별칭의 일부만 입력해도 연결 (예: '넥스트엔터' → 넥스트엔터테인먼트월드 ↔ NEW)
      const hit = group.has(na) || group.has(nb) || (q.length >= 2 && (na === q || nb === q)) ||
        (q.length >= 3 && (na.includes(q) || nb.includes(q)));
      if (hit && !(group.has(na) && group.has(nb))) {
        group.add(na); group.add(nb); names.add(a); names.add(b);
        changed = true;
      }
    }
  }
  return [...names].filter(Boolean);
}


function aliasLine(names, aliases) {
  // 이 종목 이름(발행사·교환대상)에 걸린 사명 변경을 '구 → 현'으로 보여준다
  const out = [];
  for (const [a, b] of aliases || []) {
    if (names.some(n => n && (normName(n).includes(normName(b)) || normName(n).includes(normName(a))))) {
      const s = `${a} → ${b}`;
      if (!out.includes(s)) out.push(s);
    }
  }
  return out.slice(0, 3);
}


// ============================================================
// [종목 상세 포맷]
// ============================================================
function formatStockDetail(stock, schedule, capitalActions, extras) {
  extras = extras || {};
  const lines = [];

  // 헤더
  const bondType = stock.bond_type || '-';
  const hosu = stock.hosu || '-';
  lines.push(`🔹 <b>${escapeHtml(stock.name)}</b> (${bondType} ${hosu}회)`);
  lines.push(`🆔 <code>${stock.isin}</code>`);
  lines.push(`📅 발행: ${stock.issue_date || '-'} / 만기: ${stock.maturity || '-'}`);
  const renames = aliasLine([stock.name.replace(/\s*\d+(CB|EB|BW).*$/, ''), stock.target_name], extras.aliases);
  if (renames.length) lines.push(`🔁 사명: ${renames.map(escapeHtml).join(' / ')}`);
  lines.push('');

  // 보유 정보
  const amt = parseFloat(String(stock.amount || '0').replace(/,/g, '')) || 0;
  if (amt > 0) {
    lines.push(`💰 <b>보유 정보</b>`);
    // 요청4: 보유금액 자리에 시가평가액 우선 표시 (없으면 취득가 대용값)
    const evalNum = parseFloat(String(stock.eval || '0').replace(/,/g, '')) || 0;
    if (evalNum > 0) {
      lines.push(`   • 보유금액(시가평가액): <b>${stock.eval}억원</b>`);
    } else {
      lines.push(`   • 보유금액: <b>${stock.amount}억원</b>`);
    }
    if (stock.acq) lines.push(`   • 취득가: ${stock.acq}억원`);
    if (stock.eval) lines.push(`   • 평가액: ${stock.eval}억원`);
    if (stock.return) lines.push(`   • 수익률: <b>${fmtPct(stock.return)}</b>`);
    lines.push('');
  }

  // 펀드별 보유 ('펀드별보유' 탭, 펀드별 보유내역 파일 기준)
  const isinU = String(stock.isin || '').toUpperCase();
  const funds = (extras.fundRows || []).filter(f => f.isin === isinU || (f.dep && f.dep === isinU));
  if (funds.length) {
    const total = funds.reduce((a, f) => a + f.face, 0);
    lines.push(`🏦 <b>펀드별 보유</b> (${funds[0].date} 기준 · 액면, ${funds.length}개 펀드 ${fmtEok(total)}억)`);
    for (const f of funds.slice(0, 25)) {
      lines.push(`   • ${escapeHtml(f.short || f.fund)}: <b>${fmtEok(f.face)}억</b>` + (f.ev ? ` (평가 ${fmtEok(f.ev)}억)` : ''));
    }
    if (funds.length > 25) lines.push(`   … 외 ${funds.length - 25}개 펀드`);
    lines.push('');
  }

  // 발행 조건
  lines.push(`📊 <b>발행 조건</b>`);
  if (stock.coupon) lines.push(`   • Coupon: ${stock.coupon}% / YTM: ${stock.ytm || '-'}%`);
  if (stock.ytc && stock.ytc !== '-') lines.push(`   • YTC: ${stock.ytc}%`);
  if (stock.exercise_price) lines.push(`   • 행사가액: ${stock.exercise_price}원`);
  if (stock.refix_floor) lines.push(`   • 리픽싱플로어: ${stock.refix_floor}원`);
  if (stock.call_ratio && stock.call_ratio !== '-' && stock.call_ratio !== '') {
    // 숫자면 %로 표시, 이미 %면 그대로
    const cr = String(stock.call_ratio).replace('%', '').trim();
    if (cr && !isNaN(parseFloat(cr))) {
      lines.push(`   • CALL 비율: ${cr}%`);
    } else if (stock.call_ratio) {
      lines.push(`   • CALL 비율: ${stock.call_ratio}`);
    }
  }
  
  // 패리티 계산 (현재가 / 행사가액 × 100)
  if (stock.current_price && stock.exercise_price) {
    const exPrice = parseFloat(String(stock.exercise_price).replace(/,/g, ''));
    if (exPrice > 0) {
      const parity = (stock.current_price.current / exPrice) * 100;
      const parityEmoji = parity >= 100 ? '🟢' : (parity >= 80 ? '🟡' : '🔴');
      lines.push(`   • 패리티: <b>${parity.toFixed(2)}%</b> ${parityEmoji} (${stock.current_price.current.toLocaleString()}/${stock.exercise_price})`);
    }
  }
  lines.push('');

  // 전환청구기간
  if (stock.xrc_begin || stock.xrc_end) {
    lines.push(`🔄 <b>전환청구기간</b>`);
    lines.push(`   ${stock.xrc_begin || '-'} ~ ${stock.xrc_end || '-'}`);
    lines.push('');
  }

  // 다가오는 이벤트 (90일 내)
  const todayMs = kstTodayMs();

  const upcoming = [];
  const futurePC = [];
  for (const e of schedule) {
    if (e.isin !== stock.isin) continue;
    const w = eventWindow(e, todayMs);
    if (!w) continue;
    const diff = w.s;
    if ((diff >= 0 && diff <= 90) || w.ongoing) {
      upcoming.push({ ...e, diff, endDiff: w.en, hasWin: w.hasWin, ongoing: w.ongoing });
    }
    if ((e.event_type === '풋옵션' || e.event_type === '콜옵션') && diff > 0) {
      futurePC.push({ ...e, diff });
    }
  }

  if (upcoming.length) {
    // 진행 중인 기간 먼저, 그다음 날짜순
    upcoming.sort((a, b) => (a.ongoing === b.ongoing
      ? (a.ongoing ? a.endDiff - b.endDiff : a.diff - b.diff)
      : (a.ongoing ? -1 : 1)));
    lines.push(`📅 <b>다가오는 이벤트 (90일 내)</b>`);
    upcoming.slice(0, 10).forEach(e => {
      const emoji = EVENT_EMOJI[e.event_type] || '📌';
      const chasuStr = e.chasu ? ` ${e.chasu}` : '';
      const estStr = (e.note && e.note.includes('추정')) ? ' ⚠️추정' : '';
      const payStr = e.hasWin && e.pay_date && e.pay_date !== e.end_date ? `, 지급 ${e.pay_date}` : '';
      if (e.ongoing) {
        lines.push(`   ${emoji} ${e.event_type}${chasuStr}: <b>진행중</b> ${rangeOf(e)} `
          + `(${endLabelOf(e.endDiff, e.diff)}${payStr})${estStr}`);
      } else if (e.hasWin) {
        lines.push(`   ${emoji} ${e.event_type}${chasuStr}: ${rangeOf(e)} (${dLabelOf(e.diff)}${payStr})${estStr}`);
      } else {
        lines.push(`   ${emoji} ${e.event_type}${chasuStr}: ${e.start_date} (${dLabelOf(e.diff)})${estStr}`);
      }
    });
    lines.push('');
  }

  // 이후 PUT/CALL 5건 (차수 오름차순 + 첫 발생일 기준으로 정렬)
  if (futurePC.length) {
    // 차수(chasu) 숫자로 파싱해서 정렬 → 시간 순서 보장
    // 그리고 종목의 첫 발행일 이전(=이상 데이터)은 제외
    const issueDate = stock.issue_date ? new Date(stock.issue_date) : null;
    
    const validPC = futurePC.filter(e => {
      // 발행일 이전 데이터는 이상함
      if (issueDate) {
        const evDt = new Date(e.start_date);
        if (evDt < issueDate) return false;
      }
      return true;
    });
    
    // 차수를 숫자로 파싱해서 정렬 (1차, 2차, ..., 12차)
    validPC.sort((a, b) => {
      // 이벤트 타입이 같으면 차수 순, 다르면 타입 순
      if (a.event_type !== b.event_type) {
        return a.event_type.localeCompare(b.event_type);
      }
      const aChasu = parseInt(String(a.chasu).replace(/[^0-9]/g, '')) || 0;
      const bChasu = parseInt(String(b.chasu).replace(/[^0-9]/g, '')) || 0;
      return aChasu - bChasu;
    });
    
    // 오늘 이후이면서 90일 이후인 것만
    const next5 = validPC.filter(e => e.diff > 90).slice(0, 5);
    if (next5.length) {
      lines.push(`⏭ <b>이후 PUT/CALL (다음 5건)</b>`);
      next5.forEach(e => {
        const emoji = EVENT_EMOJI[e.event_type] || '📌';
        const chasuStr = e.chasu ? ` ${e.chasu}` : '';
        const rateStr = e.rate ? ` [${e.rate}]` : '';
        const estStr = (e.note && e.note.includes('추정')) ? ' ⚠️추정' : '';
        lines.push(`   ${emoji} ${e.event_type}${chasuStr}: ${e.start_date}${rateStr}${estStr}`);
      });
      lines.push('');
    }
  }

  // 발행사 / 교환대상 (현재가는 stock.current_price에서 가져옴)
  if (stock.issuer_code || stock.target_name) {
    lines.push(`🏢 <b>발행사 / 교환대상</b>`);
    if (stock.issuer_code) lines.push(`   • 발행사 주식코드: <code>${stock.issuer_code}</code>`);
    if (stock.target_name && stock.target_name !== stock.name) {
      lines.push(`   • 교환대상: ${escapeHtml(stock.target_name)} (${stock.target_code || ''})`);
    }
    // 현재가 표시 (미리 조회한 경우)
    if (stock.current_price) {
      const p = stock.current_price;
      const arrow = p.change_pct > 0 ? '📈' : (p.change_pct < 0 ? '📉' : '➖');
      const sign = p.change_pct >= 0 ? '+' : '';
      lines.push(`   • 현재가: <b>${p.current.toLocaleString()}원</b> ${arrow} ${sign}${p.change_pct.toFixed(2)}%`);
      // 시가총액 (값 있을 때만)
      if (p.market_cap && p.market_cap > 0) {
        const eok = p.market_cap / 100000000;
        const mcapStr = eok >= 10000 ? `${(eok / 10000).toFixed(2)}조원` : `${Math.round(eok).toLocaleString()}억원`;
        lines.push(`   • 시가총액: ${mcapStr}`);
      }
    }
    lines.push('');
  }

  // 주식·차입매도·선물 (보유내역 기준)
  const hcode = stock.target_code || stock.issuer_code;
  const h = (extras.hedgeRows || []).find(x => hcode && x.code === hcode);
  if (h) {
    lines.push(formatHedgeSection(h));
    lines.push('');
  }

  // 자본변동 이력
  const nameClean = stock.name.replace(/\s*\d+(CB|EB|BW).*$/, '').trim();
  const related = capitalActions.filter(a =>
    a.stock_name === nameClean || nameClean.includes(a.stock_name) || a.stock_name.includes(nameClean)
  );
  if (related.length) {
    lines.push(`⚠️ <b>자본변동 이력</b>`);
    related.slice(0, 5).forEach(a => {
      lines.push(`   • ${a.disclosure_date}: ${a.action_type}`);
    });
  }

  return lines.join('\n');
}


// ============================================================
// [별칭사전 · 주식·헤지현황 (없으면 빈 목록)]
// ============================================================
let cachedOptional = {};

async function loadOptionalRange(env, range) {
  const hit = cachedOptional[range];
  if (hit && (Date.now() - hit.t) < CACHE_TTL) return hit.v;
  let values = [];
  try {
    const accessToken = await getGoogleAccessToken(env);
    const url = `https://sheets.googleapis.com/v4/spreadsheets/${env.SHEET_ID}/values/${encodeURIComponent(range)}`;
    const resp = await fetch(url, { headers: { Authorization: `Bearer ${accessToken}` } });
    if (resp.ok) values = (await resp.json()).values || [];
  } catch (e) {
    console.error('optional range error', range, e);
  }
  cachedOptional[range] = { t: Date.now(), v: values };
  return values;
}

async function loadAliases(env) {
  const raw = await loadOptionalRange(env, `'${SHEET_ALIAS}'!A1:D500`);
  return raw.slice(1).filter(r => r && r[0] && r[1]).map(r => [String(r[0]).trim(), String(r[1]).trim()]);
}

async function loadHedge(env) {
  const raw = await loadOptionalRange(env, `'${SHEET_HEDGE}'!A1:R300`);
  const n = v => parseFloat(String(v || '').replace(/,/g, '')) || 0;
  return raw.slice(1).filter(r => r && r[2] && r[2] !== '합계').map(r => ({
    date: r[0] || '', code: (r[1] || '').trim(), name: (r[2] || '').trim(), bonds: r[3] || '',
    face: n(r[4]), conv: n(r[5]), hold: n(r[6]), newShares: n(r[7]), short: n(r[8]), fut: n(r[9]),
    net: n(r[10]), ratio: r[11] || '', price: n(r[12]), holdEval: n(r[13]), shortEval: n(r[14]),
    shortAvg: n(r[15]), closed: r[16] || '', note: r[17] || '',
  }));
}

async function loadFunds(env) {
  const raw = await loadOptionalRange(env, `'${SHEET_FUNDS}'!A1:J2000`);
  const n = v => parseFloat(String(v || '').replace(/,/g, '')) || 0;
  return raw.slice(1).filter(r => r && r[1] && r[5]).map(r => ({
    date: r[0] || '', isin: String(r[1]).trim().toUpperCase(), dep: String(r[2] || '').trim().toUpperCase(),
    name: r[3] || '', code: r[4] || '', fund: String(r[5]).trim(), short: String(r[6] || '').trim(),
    face: n(r[7]), acq: n(r[8]), ev: n(r[9]),
  }));
}

function fmtEok(v) {
  return (Math.round(v * 100) / 100).toLocaleString('ko-KR', { maximumFractionDigits: 2 });
}

function fmtN(v) {
  return Math.round(v).toLocaleString();
}

function formatHedgeSection(h) {
  const L = [`📦 <b>주식·헤지</b> (보유내역 ${h.date})`];
  if (h.bonds) L.push(`   • 메자닌: ${escapeHtml(h.bonds)}`);
  if (h.conv) L.push(`   • 전환가능주식: ${fmtN(h.conv)}주`);
  if (h.hold) L.push(`   • 보유주식: ${fmtN(h.hold)}주` + (h.holdEval ? ` (${h.holdEval}억)` : ''));
  if (h.newShares) L.push(`   • 전환신주(상장 대기): ${fmtN(h.newShares)}주`);
  if (h.short) L.push(`   • 차입매도: <b>${fmtN(h.short)}주</b>` + (h.shortEval ? ` (${h.shortEval}억` : '') +
    (h.shortAvg ? `, 평균 ${fmtN(h.shortAvg)}원)` : (h.shortEval ? ')' : '')));
  if (h.fut) L.push(`   • 선물매도: ${fmtN(h.fut)}주`);
  if (h.short || h.fut || h.hold || h.newShares) L.push(`   • 순주식(사채 제외): ${fmtN(h.net)}주`);
  if (h.ratio !== '') L.push(`   • 헤지비율: <b>${h.ratio}%</b>`);
  if (h.closed) L.push(`   • 종료 메자닌: ${escapeHtml(h.closed)}`);
  if (h.note) L.push(`   • ${escapeHtml(h.note)}`);
  return L.join('\n');
}

async function handleHedge(chatId, messageId, env) {
  const rows = await loadHedge(env);
  if (!rows.length) {
    await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId,
      '⚠ 주식·헤지현황 데이터가 없습니다 (보유내역에 주식·차입매도 줄이 있어야 합니다).', messageId);
    return;
  }
  const shorts = rows.filter(r => r.short || r.fut);
  const longs = rows.filter(r => !(r.short || r.fut) && (r.hold || r.newShares));
  const sum = (a, k) => a.reduce((s, r) => s + (r[k] || 0), 0);
  const L = [`📦 <b>주식·차입매도 현황</b> (보유내역 ${rows[0].date})`, ''];
  L.push(`🔻 <b>차입·선물 매도 ${shorts.length}종목</b> (차입매도 평가 ${sum(shorts, 'shortEval').toFixed(1)}억)`);
  shorts.forEach(r => {
    const parts = [];
    if (r.short) parts.push(`차입 ${fmtN(r.short)}`);
    if (r.fut) parts.push(`선물 ${fmtN(r.fut)}`);
    if (r.hold) parts.push(`보유 ${fmtN(r.hold)}`);
    if (r.newShares) parts.push(`전환신주 ${fmtN(r.newShares)}`);
    if (r.conv) parts.push(`전환가능 ${fmtN(r.conv)}`);
    L.push(`• ${escapeHtml(r.name)}: ${parts.join(' / ')}주` + (r.ratio !== '' ? ` → 헤지 <b>${r.ratio}%</b>` : ''));
  });
  L.push('');
  L.push(`🔹 <b>보유 주식 ${longs.length}종목</b> (평가 ${sum(longs, 'holdEval').toFixed(1)}억)`);
  longs.slice(0, 25).forEach(r => {
    const tag = r.bonds ? ' · 메자닌 보유' : (r.closed ? ' · 전환/종료 메자닌' : '');
    L.push(`• ${escapeHtml(r.name)}: ${fmtN(r.hold + r.newShares)}주` + (r.holdEval ? ` (${r.holdEval}억)` : '') + tag);
  });
  L.push('\n💡 종목명을 입력하면 메자닌과 함께 상세 표시');
  await sendTelegram(env.TELEGRAM_BOT_TOKEN, chatId, L.join('\n'), messageId);
}


// ============================================================
// [Google Sheets API 호출]
// ============================================================
let cachedSheetsData = null;
let cacheTime = 0;
const CACHE_TTL = 60 * 1000;  // 1분 캐시

async function loadAllSheets(env) {
  // 캐시 체크
  if (cachedSheetsData && (Date.now() - cacheTime) < CACHE_TTL) {
    return cachedSheetsData;
  }

  const accessToken = await getGoogleAccessToken(env);
  const sheetId = env.SHEET_ID;

  // 모든 시트 데이터 한 번에 가져오기 (효율)
  const ranges = [
    `'포트폴리오'!A1:AB200`,  // 시트1 (포트폴리오)
    `${SHEET_SCHEDULE}!A1:I5000`,
    `${SHEET_CAPITAL}!A1:F500`,
  ];

  // 첫 시트는 이름이 다를 수 있으니 sheets API로 확인
  const metaResp = await fetch(
    `https://sheets.googleapis.com/v4/spreadsheets/${sheetId}?fields=sheets.properties`,
    { headers: { Authorization: `Bearer ${accessToken}` } }
  );
  const meta = await metaResp.json();
  const firstSheetName = meta.sheets?.[0]?.properties?.title || '포트폴리오';
  ranges[0] = `'${firstSheetName}'!A1:AB200`;

  const url = `https://sheets.googleapis.com/v4/spreadsheets/${sheetId}/values:batchGet?` +
    ranges.map(r => `ranges=${encodeURIComponent(r)}`).join('&');

  const resp = await fetch(url, {
    headers: { Authorization: `Bearer ${accessToken}` }
  });

  if (!resp.ok) {
    const errText = await resp.text();
    throw new Error(`Sheets API failed: ${resp.status} ${errText.slice(0, 200)}`);
  }

  const data = await resp.json();
  const portfolioRaw = data.valueRanges[0]?.values || [];
  const scheduleRaw = data.valueRanges[1]?.values || [];
  const capitalRaw = data.valueRanges[2]?.values || [];

  cachedSheetsData = {
    portfolioRaw,
    scheduleRaw,
    capitalRaw,
  };
  cacheTime = Date.now();
  return cachedSheetsData;
}


async function loadPortfolio(env) {
  const { portfolioRaw } = await loadAllSheets(env);
  if (!portfolioRaw.length) return [];

  const headers = portfolioRaw[0];
  const colIdx = {};
  headers.forEach((h, i) => {
    const hc = (h || '').trim();
    if (hc === '종목명' && colIdx.name === undefined) colIdx.name = i;
    else if (['ISIN', '채권ISIN', '종목코드', '예탁원 종목코드'].includes(hc) && colIdx.isin === undefined) colIdx.isin = i;
    else if (hc === '회차') colIdx.hosu = i;
    else if (hc === '종류') colIdx.bond_type = i;
    else if (hc.includes('발행일') && colIdx.issue_date === undefined) colIdx.issue_date = i;
    else if (hc.includes('만기일')) colIdx.maturity = i;
    else if (hc.toLowerCase() === 'coupon' || hc === '쿠폰') colIdx.coupon = i;
    else if (hc.toUpperCase() === 'YTM') colIdx.ytm = i;
    else if (hc.toUpperCase() === 'YTC') colIdx.ytc = i;
    else if (hc.includes('행사가액')) colIdx.exercise_price = i;
    else if (hc.includes('리픽싱플로어') || hc.includes('플로어')) colIdx.refix_floor = i;
    else if (hc.replace(/\s/g, '').toLowerCase() === 'call비율' || 
             hc.replace(/\s/g, '').toLowerCase() === '콜비율' ||
             hc.toLowerCase().includes('call 비율') || 
             hc.toLowerCase().includes('call비율')) {
      // "CALL 비율(수동)"(X열)이 아니라 순수 "CALL 비율"(Q열)만 잡는다
      if (!hc.includes('수동') && colIdx.call_ratio === undefined) colIdx.call_ratio = i;
    }
    else if (hc.includes('전환청구시작') || hc.includes('권리청구 시작') || hc.includes('권리청구시작')) colIdx.xrc_begin = i;
    else if (hc.includes('전환청구종료') || hc.includes('권리청구 종료') || hc.includes('권리청구종료')) colIdx.xrc_end = i;
    else if (hc.includes('발행사 주식코드') || hc.includes('발행사주식코드')) colIdx.issuer_code = i;
    else if (hc.includes('교환대상 회사명') || hc.includes('교환대상회사명')) colIdx.target_name = i;
    else if (hc.includes('교환대상 주식코드') || hc.includes('교환대상주식코드')) colIdx.target_code = i;
    else if (hc.includes('보유금액') || hc.includes('보유수량')) colIdx.amount = i;
    else if (hc.includes('취득가')) colIdx.acq = i;   // "취득가(억원)" 매칭
    else if (hc.includes('시가평가액') || hc.includes('평가액')) colIdx.eval = i;
    else if (hc.includes('수익률')) colIdx.return = i;
  });

  if (colIdx.name === undefined) colIdx.name = 0;
  if (colIdx.isin === undefined) colIdx.isin = 1;

  const portfolio = [];
  for (let i = 1; i < portfolioRaw.length; i++) {
    const row = portfolioRaw[i];
    if (!row || row.length <= colIdx.isin) continue;
    const isin = (row[colIdx.isin] || '').trim();
    if (!isin.startsWith('KR')) continue;

    const g = (key) => {
      const idx = colIdx[key];
      if (idx === undefined || idx >= row.length) return '';
      return (row[idx] || '').toString().trim();
    };

    // [방법A] 보유금액 컬럼이 시트에 없으면 취득가(억원)를 보유금액 대용으로 사용
    const _amtRaw = g('amount');
    const _acqRaw = g('acq');
    const _amtFinal = (_amtRaw && parseFloat(_amtRaw.replace(/,/g, '')) > 0)
      ? _amtRaw : _acqRaw;

    portfolio.push({
      name: g('name'),
      isin: isin,
      hosu: g('hosu'),
      bond_type: g('bond_type'),
      issue_date: g('issue_date'),
      maturity: g('maturity'),
      coupon: g('coupon'),
      ytm: g('ytm'),
      ytc: g('ytc'),
      exercise_price: g('exercise_price'),
      refix_floor: g('refix_floor'),
      call_ratio: g('call_ratio'),
      xrc_begin: g('xrc_begin'),
      xrc_end: g('xrc_end'),
      issuer_code: g('issuer_code'),
      target_name: g('target_name'),
      target_code: g('target_code'),
      amount: _amtFinal,
      acq: _acqRaw,
      eval: g('eval'),
      return: g('return'),
    });
  }

  return portfolio;
}


async function loadSchedule(env) {
  const { scheduleRaw } = await loadAllSheets(env);
  const schedule = [];
  for (let i = 1; i < scheduleRaw.length; i++) {
    const row = scheduleRaw[i];
    if (!row || row.length < 5) continue;
    const isin = (row[0] || '').trim();
    if (!isin.startsWith('KR')) continue;
    schedule.push({
      isin: isin,
      name: (row[1] || '').trim(),
      event_type: (row[2] || '').trim(),
      chasu: (row[3] || '').trim(),
      start_date: (row[4] || '').trim(),
      end_date: (row[5] || '').trim(),
      pay_date: (row[6] || '').trim(),
      rate: (row[7] || '').trim(),
      note: (row[8] || '').trim(),
    });
  }
  return schedule;
}


async function loadCapital(env) {
  const { capitalRaw } = await loadAllSheets(env);
  const actions = [];
  for (let i = 1; i < capitalRaw.length; i++) {
    const row = capitalRaw[i];
    if (!row || row.length < 6) continue;
    actions.push({
      detected_date: (row[0] || '').trim(),
      stock_name: (row[1] || '').trim(),
      action_type: (row[2] || '').trim(),
      disclosure_date: (row[3] || '').trim(),
      report_name: (row[4] || '').trim(),
      link: (row[5] || '').trim(),
    });
  }
  return actions;
}


// ============================================================
// [Google JWT 인증 (Service Account)]
// ============================================================
let cachedToken = null;
let tokenExpiry = 0;

async function getGoogleAccessToken(env) {
  // 캐시된 토큰이 유효하면 재사용 (5분 여유)
  if (cachedToken && (Date.now() < tokenExpiry - 5 * 60 * 1000)) {
    return cachedToken;
  }

  const saKey = JSON.parse(env.GCP_SERVICE_ACCOUNT_KEY);
  
  // JWT 헤더
  const header = {
    alg: 'RS256',
    typ: 'JWT',
    kid: saKey.private_key_id,
  };

  const now = Math.floor(Date.now() / 1000);
  const claim = {
    iss: saKey.client_email,
    scope: 'https://www.googleapis.com/auth/spreadsheets.readonly',
    aud: 'https://oauth2.googleapis.com/token',
    exp: now + 3600,
    iat: now,
  };

  const encodedHeader = base64UrlEncode(JSON.stringify(header));
  const encodedClaim = base64UrlEncode(JSON.stringify(claim));
  const signInput = `${encodedHeader}.${encodedClaim}`;

  // PEM 키를 CryptoKey로 변환
  const pemKey = saKey.private_key
    .replace('-----BEGIN PRIVATE KEY-----', '')
    .replace('-----END PRIVATE KEY-----', '')
    .replace(/\s/g, '');
  const binaryKey = Uint8Array.from(atob(pemKey), c => c.charCodeAt(0));
  const cryptoKey = await crypto.subtle.importKey(
    'pkcs8',
    binaryKey.buffer,
    { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' },
    false,
    ['sign']
  );

  // 서명
  const signature = await crypto.subtle.sign(
    'RSASSA-PKCS1-v1_5',
    cryptoKey,
    new TextEncoder().encode(signInput)
  );
  const encodedSig = base64UrlEncode(new Uint8Array(signature));
  const jwt = `${signInput}.${encodedSig}`;

  // 토큰 교환
  const tokenResp = await fetch('https://oauth2.googleapis.com/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({
      grant_type: 'urn:ietf:params:oauth:grant-type:jwt-bearer',
      assertion: jwt,
    }),
  });
  
  if (!tokenResp.ok) {
    const err = await tokenResp.text();
    throw new Error(`Token exchange failed: ${err.slice(0, 200)}`);
  }
  
  const tokenData = await tokenResp.json();
  cachedToken = tokenData.access_token;
  tokenExpiry = Date.now() + (tokenData.expires_in * 1000);
  return cachedToken;
}


// ============================================================
// [텔레그램 전송]
// ============================================================
// 텔레그램 한 메시지는 4,096자까지 → 줄 단위로 나눠 여러 통으로 보냄(태그가 줄을 넘지 않으니 줄 경계에서 자르면 안전).
// 유형 머리줄('\n'으로 시작하는 줄)에서 끊는 걸 우선하고, 유형 중간에서 끊기면 다음 통에 '(계속)' 머리줄을 붙임.
// 첫 통만 원래 메시지에 답장.
async function sendTelegramLines(token, chatId, lines, replyTo, limit = 3900) {
  const chunks = [];
  let cur = [];
  let header = '';
  const size = arr => arr.join('\n').length;
  for (const line of lines) {
    if (cur.length && size(cur) + 1 + line.length > limit) {
      let cut = -1;
      for (let i = cur.length - 1; i > 0; i--) {
        if (cur[i].startsWith('\n')) { cut = i; break; }
      }
      if (cut > 0 && size(cur.slice(0, cut)) >= limit / 2) {
        chunks.push(cur.slice(0, cut).join('\n'));
        cur = cur.slice(cut);
      } else {
        chunks.push(cur.join('\n'));
        cur = header && !line.startsWith('\n') ? [`${header} (계속)`] : [];
      }
    }
    if (line.startsWith('\n')) header = line;
    cur.push(line);
  }
  if (cur.length) chunks.push(cur.join('\n'));
  let ok = true;
  for (let i = 0; i < chunks.length; i++) {
    const text = chunks[i].replace(/^\n+/, '');
    ok = (await sendTelegram(token, chatId, text, i === 0 ? replyTo : undefined)) && ok;
  }
  return ok;
}

async function sendTelegram(token, chatId, text, replyTo) {
  const body = {
    chat_id: chatId,
    text: text,
    parse_mode: 'HTML',
    disable_web_page_preview: true,
  };
  if (replyTo) body.reply_to_message_id = replyTo;

  const resp = await fetch(`https://api.telegram.org/bot${token}/sendMessage`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  return resp.ok;
}


// ============================================================
// [유틸]
// ============================================================
function base64UrlEncode(data) {
  let str;
  if (typeof data === 'string') {
    str = btoa(unescape(encodeURIComponent(data)));
  } else {
    str = btoa(String.fromCharCode(...data));
  }
  return str.replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

function fmtPct(val) {
  const v = parseFloat(String(val).replace(/,/g, '').replace('%', ''));
  if (isNaN(v)) return String(val || '-');
  return `${v >= 0 ? '+' : ''}${v.toFixed(2)}%`;
}

function escapeHtml(text) {
  if (!text) return '';
  return String(text)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}


// ============================================================
// [공시 알림 - Cron으로 1분마다 실행]
// ============================================================

// KV Storage 키 prefix
const KV_PREFIX_SENT = 'sent:';
const KV_PREFIX_CACHE = 'cache:';

// DART API 키 (env로부터)
async function checkNewDisclosures(env) {
  try {
    if (!env.DART_API_KEY) {
      console.error('DART_API_KEY not configured');
      return;
    }
    if (!env.SENT_KV) {
      console.error('SENT_KV not configured');
      return;
    }
    
    // 디버그: DART_API_KEY 앞 4자리 + 뒤 4자리만 확인 (보안)
    const keyPrefix = env.DART_API_KEY.substring(0, 4);
    const keySuffix = env.DART_API_KEY.substring(env.DART_API_KEY.length - 4);
    const keyLen = env.DART_API_KEY.length;
    console.log(`DART key check: ${keyPrefix}...${keySuffix} (length=${keyLen})`);
    
    // 1. 보유 종목 corp_code 목록 로드 (캐시 사용, 5분)
    const holdings = await getHoldingsCorpCodes(env);
    if (!holdings || holdings.length === 0) {
      console.log('No holdings to check');
      return;
    }
    
    // 2. DART 최신 공시 조회 (당일)
    const today = getKstDateStr();
    const dartUrl = `https://opendart.fss.or.kr/api/list.json?crtfc_key=${env.DART_API_KEY}&bgn_de=${today}&end_de=${today}&page_no=1&page_count=100`;
    
    const resp = await fetch(dartUrl, {
      redirect: 'manual',
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Accept': 'application/json, text/plain, */*',
        'Accept-Language': 'ko-KR,ko;q=0.9,en;q=0.8',
      },
    });
    
    // 디버그: 응답 상태 로그
    console.log(`DART API response: status=${resp.status}, ok=${resp.ok}`);
    
    if (!resp.ok && resp.status !== 0) {
      // 302면 응답 헤더에서 Location 확인
      if (resp.status === 302) {
        const location = resp.headers.get('location') || '(no location header)';
        console.error(`DART API 302 redirect to: ${location}`);
      } else {
        console.error(`DART API failed: ${resp.status}`);
      }
      return;
    }
    // 리다이렉트 감지 (error1.html로 튕겨나가는 경우)
    if (resp.status >= 300 && resp.status < 400) {
      const location = resp.headers.get('location') || '(no location header)';
      console.error(`DART API redirect (auth failed?): ${resp.status} → ${location}`);
      return;
    }
    let data;
    try {
      data = await resp.json();
    } catch (e) {
      const text = await resp.text().catch(() => '');
      console.error(`DART API JSON parse failed: ${e.message}, response: ${text.slice(0, 200)}`);
      return;
    }
    if (data.status !== '000' || !data.list) {
      console.log(`DART API status: ${data.status}, message: ${data.message}`);
      return;
    }
    
    // 3. 보유 종목 corp_code에 해당하는 공시만 필터
    const holdingCorps = new Set(holdings.map(h => h.dart_corp_code).filter(Boolean));
    const myDisclosures = data.list.filter(d => holdingCorps.has(d.corp_code));
    
    if (myDisclosures.length === 0) {
      console.log('No new disclosures for holdings');
      return;
    }
    
    console.log(`Found ${myDisclosures.length} potential disclosures`);
    
    // 4. KV에서 이미 발송한 rcept_no 확인 후 새 것만 알림
    let sentCount = 0;
    for (const disc of myDisclosures) {
      const rceptNo = disc.rcept_no;
      const kvKey = `${KV_PREFIX_SENT}${rceptNo}`;
      
      // 이미 발송했는지 체크
      const existing = await env.SENT_KV.get(kvKey);
      if (existing) {
        continue;  // 이미 보냄
      }
      
      // 보유 종목 정보 찾기
      const holding = holdings.find(h => h.dart_corp_code === disc.corp_code);
      
      // 알림 전송
      const msg = formatDisclosureAlert(disc, holding);
      const sent = await sendTelegram(env.TELEGRAM_BOT_TOKEN, env.TELEGRAM_CHAT_ID, msg);
      
      if (sent) {
        // KV에 7일간 저장
        await env.SENT_KV.put(kvKey, '1', { expirationTtl: 7 * 24 * 60 * 60 });
        sentCount++;
        await sleep(300);  // Telegram rate limit 방지
      }
    }
    
    console.log(`Sent ${sentCount} disclosure alerts`);
  } catch (err) {
    console.error('checkNewDisclosures error:', err.message, err.stack);
  }
}


// 보유 종목 corp_code 목록 가져오기 (캐시)
async function getHoldingsCorpCodes(env) {
  // KV 캐시 체크 (5분)
  const cacheKey = `${KV_PREFIX_CACHE}holdings`;
  try {
    const cached = await env.SENT_KV.get(cacheKey, { type: 'json' });
    if (cached) {
      return cached;
    }
  } catch (e) {
    // 캐시 miss는 정상
  }
  
  // 시트에서 로드
  try {
    const accessToken = await getGoogleAccessToken(env);
    const matchUrl = `https://sheets.googleapis.com/v4/spreadsheets/${env.SHEET_ID}/values/${encodeURIComponent('주식코드매칭')}!A1:M500`;
    const resp = await fetch(matchUrl, {
      headers: { Authorization: `Bearer ${accessToken}` }
    });
    if (!resp.ok) return [];
    
    const data = await resp.json();
    const rows = data.values || [];
    
    // 컬럼 A=ISIN, B=채권명, F=공시대상종목명, G=공시대상주식코드, H=DARTcorp_code
    const holdings = [];
    for (let i = 1; i < rows.length; i++) {
      const row = rows[i];
      if (!row || row.length < 8) continue;
      const isin = (row[0] || '').trim();
      if (!isin.startsWith('KR')) continue;
      const dartCode = (row[7] || '').trim();
      if (!dartCode) continue;
      
      holdings.push({
        isin: isin,
        bond_name: (row[1] || '').trim(),
        target_name: (row[5] || '').trim(),
        target_stock_code: (row[6] || '').trim(),
        dart_corp_code: dartCode,
      });
    }
    
    // KV에 5분 캐시
    await env.SENT_KV.put(cacheKey, JSON.stringify(holdings), { expirationTtl: 300 });
    return holdings;
  } catch (err) {
    console.error('getHoldingsCorpCodes error:', err.message);
    return [];
  }
}


// 공시 알림 메시지 포맷
function formatDisclosureAlert(disc, holding) {
  const corpName = disc.corp_name || '?';
  const reportName = (disc.report_nm || '?').trim();
  const rceptDt = disc.rcept_dt || '';
  const rceptNo = disc.rcept_no || '';
  const dartUrl = `https://dart.fss.or.kr/dsaf001/main.do?rcpNo=${rceptNo}`;
  
  let bondInfo = '';
  if (holding) {
    bondInfo = `\n🔹 보유 채권: ${escapeHtml(holding.bond_name)}`;
  }
  
  return `📢 <b>보유종목 신규 공시</b> ⚡
🏢 ${escapeHtml(corpName)}${bondInfo}
📄 ${escapeHtml(reportName)}
📅 ${rceptDt}
🔗 <a href="${dartUrl}">DART 바로가기</a>`;
}



// ============================================================
// [주가 10% 변동 알림 - Cron으로 3분마다 (장중)]
// ============================================================
const PRICE_CHANGE_THRESHOLD = 10.0;  // 변동률 기준 (%) — 5% → 10% (2026-12, 알림 과다)

async function checkPriceChanges(env) {
  try {
    if (!env.SENT_KV) {
      console.error('SENT_KV not configured');
      return;
    }
    
    // 1. 보유 종목의 주식코드 목록 가져오기 (5분 캐시)
    const allStocks = await getHoldingStockCodes(env);
    if (!allStocks || allStocks.length === 0) {
      console.log('No stock codes to check');
      return;
    }
    
    // Cloudflare Worker 무료 플랜: 요청 1회당 subrequest 50개 제한
    // → 매 실행마다 다른 종목 그룹을 순환하며 체크 (5개 그룹)
    // → 전체 종목을 15분(3분 x 5회)에 한번씩 스캔
    const BATCH_SIZE = 30;  // 매 실행 30개 (여유있게, DART/Telegram/KV 요청 포함)
    
    // 현재 시각의 분(minute)으로 어느 배치 실행할지 결정
    const now = new Date();
    const kstMin = (now.getUTCMinutes());
    // 3분 단위 순환 (0/15/30/45 등 배치 시작 지점)
    const batchIndex = Math.floor((kstMin / 3)) % Math.ceil(allStocks.length / BATCH_SIZE);
    const startIdx = batchIndex * BATCH_SIZE;
    const stockCodes = allStocks.slice(startIdx, startIdx + BATCH_SIZE);
    
    console.log(`Checking prices for batch ${batchIndex + 1}: ${stockCodes.length} stocks (of ${allStocks.length} total)`);
    
    // 2. 각 주식별로 주가 조회 및 변동 확인
    let alertCount = 0;
    let checkedCount = 0;
    const today = getKstDateStr();  // YYYYMMDD
    
    for (const stock of stockCodes) {
      try {
        // KV에서 오늘 이미 알림 보냈는지 먼저 체크 (subrequest 절약)
        const kvKey = `price_alert:${today}:${stock.stock_code}`;
        const existing = await env.SENT_KV.get(kvKey);
        if (existing) continue;
        
        // 주가 조회
        const price = await getNaverStockPrice(stock.stock_code);
        checkedCount++;
        if (!price || !price.change_pct) continue;
        
        // 기준(PRICE_CHANGE_THRESHOLD) 이상 변동?
        if (Math.abs(price.change_pct) < PRICE_CHANGE_THRESHOLD) continue;
        
        // 알림 메시지 생성 및 전송
        const msg = formatPriceAlert(stock, price);
        const sent = await sendTelegram(env.TELEGRAM_BOT_TOKEN, env.TELEGRAM_CHAT_ID, msg);
        
        if (sent) {
          // 오늘 자정까지 유효 (같은 종목 하루 1회만)
          await env.SENT_KV.put(kvKey, '1', { expirationTtl: 24 * 60 * 60 });
          alertCount++;
          await sleep(500);  // Telegram rate limit
        }
      } catch (err) {
        console.error(`Price check error for ${stock.stock_code}:`, err.message);
      }
    }
    
    console.log(`Batch ${batchIndex + 1} done: ${checkedCount} checked, ${alertCount} alerts`);
  } catch (err) {
    console.error('checkPriceChanges error:', err.message, err.stack);
  }
}


// 보유 종목의 주식코드 목록 (5분 캐시)
async function getHoldingStockCodes(env) {
  const cacheKey = `${KV_PREFIX_CACHE}stock_codes`;
  try {
    const cached = await env.SENT_KV.get(cacheKey, { type: 'json' });
    if (cached) return cached;
  } catch (e) {}
  
  try {
    const portfolio = await loadPortfolio(env);
    const stocks = [];
    const seen = new Set();
    
    for (const p of portfolio) {
      // 보유금액 있는 것만
      const amt = parseFloat(String(p.amount || '0').replace(/,/g, '')) || 0;
      if (amt <= 0) continue;
      
      // 발행사 주식코드 우선, 없으면 교환대상
      const stockCode = p.target_code || p.issuer_code;
      if (!stockCode || stockCode.length !== 6) continue;
      if (seen.has(stockCode)) continue;
      seen.add(stockCode);
      
      stocks.push({
        stock_code: stockCode,
        bond_name: p.name,
        target_name: p.target_name || p.name,
        amount: amt,
      });
    }
    
    // 5분 캐시
    await env.SENT_KV.put(cacheKey, JSON.stringify(stocks), { expirationTtl: 300 });
    return stocks;
  } catch (err) {
    console.error('getHoldingStockCodes error:', err.message);
    return [];
  }
}


// 주가 변동 알림 메시지 포맷
function formatPriceAlert(stock, price) {
  const arrow = price.change_pct > 0 ? '📈' : '📉';
  const sign = price.change_pct >= 0 ? '+' : '';

  // 시가총액: 원 단위 → 조/억 보기 좋게. 값 없으면(0) 줄 생략.
  let mcapLine = '';
  if (price.market_cap && price.market_cap > 0) {
    const eok = price.market_cap / 100000000;  // 억원
    let mcapStr;
    if (eok >= 10000) {
      mcapStr = `${(eok / 10000).toFixed(2)}조원`;   // 1조 = 10,000억
    } else {
      mcapStr = `${Math.round(eok).toLocaleString()}억원`;
    }
    mcapLine = `\n🏦 시가총액: ${mcapStr}`;
  }

  return `${arrow} <b>주가 급변동 알림</b> ⚡
🔹 채권: ${escapeHtml(stock.bond_name)}
🏢 주식: ${escapeHtml(stock.target_name)} (${stock.stock_code})
💵 현재가: <b>${price.current.toLocaleString()}원</b>
📊 전일 대비: <b>${sign}${price.change_pct.toFixed(2)}%</b>${mcapLine}
💰 보유: ${stock.amount.toFixed(0)}억원`;
}


// KST 날짜 문자열 (YYYYMMDD)
function getKstDateStr() {
  const now = new Date();
  const kst = new Date(now.getTime() + 9 * 60 * 60 * 1000);
  const y = kst.getUTCFullYear();
  const m = String(kst.getUTCMonth() + 1).padStart(2, '0');
  const d = String(kst.getUTCDate()).padStart(2, '0');
  return `${y}${m}${d}`;
}


// ============================================================
// [네이버 금융 실시간 주가 조회]
// 네이버 polling API 사용 (JSON, UTF-8)
// ============================================================
async function getNaverStockPrice(stockCode) {
  if (!stockCode || stockCode.length !== 6) return null;
  
  try {
    // 네이버 polling API (JSON 형식, 안정적)
    const url = `https://polling.finance.naver.com/api/realtime/domestic/stock/${stockCode}`;
    const resp = await fetch(url, {
      headers: {
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36',
        'Referer': 'https://finance.naver.com/',
      },
    });
    
    if (!resp.ok) {
      console.error(`Naver API failed: ${resp.status}`);
      return null;
    }
    
    const data = await resp.json();
    const stock = data?.datas?.[0];
    if (!stock) return null;
    
    const current = parseInt(String(stock.closePrice || '0').replace(/,/g, ''));
    const change = parseFloat(String(stock.compareToPreviousClosePrice || '0').replace(/,/g, ''));
    const pct = parseFloat(String(stock.fluctuationsRatio || '0'));

    // 시가총액: 네이버 polling 응답의 실제 필드는 marketValueFullRaw(원 단위 숫자).
    //   예: "94228996950" = 942.29억. marketValueFull(콤마 문자열)을 폴백으로 시도.
    const mcapRaw = stock.marketValueFullRaw ?? stock.marketValueFull ?? '';
    let marketCap = 0;
    if (mcapRaw !== '' && mcapRaw != null) {
      const n = parseFloat(String(mcapRaw).replace(/,/g, ''));
      if (!isNaN(n) && n > 0) marketCap = n;  // 원 단위
    }

    if (!current || isNaN(current)) return null;
    
    return {
      current: current,
      change: change,
      change_pct: pct,
      stock_name: stock.stockName || '',
      market_cap: marketCap,  // 원 단위 (0이면 미확인)
    };
  } catch (err) {
    console.error(`getNaverStockPrice error (${stockCode}):`, err.message);
    return null;
  }
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}
