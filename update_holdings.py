"""
update_holdings.py - 보유내역 자동 업데이트 (v3.1)
─────────────────────────────────────────────────────────────
- holdings/ 폴더에서 파일명 날짜(YYMMDD)가 가장 최근인 xlsx 사용
- 종목코드(ISIN) 기준으로 포트폴리오 시트의 취득가·시가평가액·수익률·최근업데이트 갱신
- 신규 종목은 맨 아래 추가 (발행조건은 다음 main.py 실행 때 채워짐)
- 보유내역에서 사라진 종목은 '종료종목' 탭에 기록하고 포트폴리오에서 삭제
- 변동 사항은 '보유내역_변동이력' 탭과 텔레그램으로 알림

v3.0 변경점 (2026-12)
 1) [쓰기] 열 단위로 첫 행~끝 행을 통째로 쓰던 방식 → 종목 행의 칸만 정확히 쓴다.
    예전에는 그 사이에 낀 다른 행(보유내역에 없는 행)의 취득가가 빈칸으로 지워졌고,
    그 행은 '취득가 0'이라 종료 처리에서도 빠져 시트에 계속 남았다.
 2) [종료 처리] 보유내역에 없는 모든 행(취득가 빈칸 포함)을 종료종목으로 옮긴다.
    단, 보유내역 파일이 비정상적으로 작으면(10종목 미만 또는 현재 시트의 절반 미만) 삭제하지 않는다.
 3) [보유 0] 수량·취득가가 0인 줄은 보유하지 않은 것으로 본다.
 4) [중복 행] 같은 종목코드 행이 여러 개면 발행조건이 더 많이 채워진 행 하나만 남긴다.
 5) [삭제 안전] 행을 지우기 직전에 종목코드를 다시 확인해, 다른 행을 지우는 일이 없게 한다.
 6) [이력] 변동이력·종료종목 탭은 맨 위(2행)에 끼워 넣는다 (500행 제한·전체 지우기 없음).
 7) [변동 비교] 시트 취득가와 보유내역 취득가를 비교 (예전: 취득가 vs 액면 → 매번 '큰 변동' 오탐).

v3.1 (2026-12-11): 펀드 전체 보유내역 파일(자산·종류 열 있음)이면 사모회사채·CB/EB/BW 줄만 쓴다.
─────────────────────────────────────────────────────────────
"""

import os
import re
import json
import glob
import time
import requests
import gspread
import pandas as pd
from datetime import datetime, timedelta, timezone
from google.oauth2.service_account import Credentials


# ============================================================
# [설정]
# ============================================================
SHEET_ID = os.environ.get('SHEET_ID', '1s73BDNtCPe5mOs9EjBE5npEfcaNtYRyWJxRBUmJI-WA')
TELEGRAM_TOKEN = os.environ.get('TELEGRAM_BOT_TOKEN', '')
TELEGRAM_CHAT = os.environ.get('TELEGRAM_CHAT_ID', '')

NOW = datetime.now(timezone(timedelta(hours=9))).replace(tzinfo=None)  # KST
TODAY = NOW.strftime('%Y-%m-%d')

HOLDINGS_DIR = 'holdings'

SHEET_PORTFOLIO = 0
SHEET_HOLDING_HISTORY = '보유내역_변동이력'
SHEET_CLOSED = '종료종목'

# 종료 처리 안전장치: 보유내역 파일 종목 수가 이보다 작으면 행을 지우지 않는다
MIN_HOLDINGS_FOR_DELETE = 10
MIN_HOLDINGS_RATIO = 0.5

# 발행조건 칸(C~W): 중복 행 중 어느 쪽을 남길지 고를 때 채워진 칸 수를 센다
TERM_COLS = list(range(2, 23))


def col_letter(idx0):
    """0부터 세는 열 번호 → A, B, …, AA"""
    n = idx0 + 1
    s = ''
    while n:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def _cell(row, idx):
    if row is None or idx is None or len(row) <= idx or row[idx] is None:
        return ''
    return str(row[idx]).strip()


def _to_float(s):
    try:
        return float(str(s).replace(',', '').strip())
    except Exception:
        return 0.0


# ============================================================
# [텔레그램 전송]
# ============================================================
def send_telegram(message: str):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT:
        print("⚠ 텔레그램 설정 없음")
        return False
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={'chat_id': TELEGRAM_CHAT, 'text': message,
                  'parse_mode': 'HTML', 'disable_web_page_preview': True},
            timeout=10)
        return r.status_code == 200
    except Exception as e:
        print(f"⚠ 텔레그램 전송 오류 ({type(e).__name__})")   # 예외 문구에 봇 주소(토큰)가 섞일 수 있음
        return False


# ============================================================
# [최신 보유내역 파일 찾기]
# ============================================================
def _date_key_from_name(path):
    """파일명 앞 6자리 YYMMDD를 정렬키로 (git checkout은 수정시각이 다 비슷해서 못 믿음)."""
    m = re.match(r'(\d{6})', os.path.basename(path))
    return int(m.group(1)) if m else -1


def find_latest_holdings_file():
    if not os.path.isdir(HOLDINGS_DIR):
        print(f"⚠ {HOLDINGS_DIR}/ 폴더가 없음")
        return None
    files = []
    for p in ('*.xlsx', '*.xls'):
        files.extend(glob.glob(os.path.join(HOLDINGS_DIR, p)))
    files = [f for f in files if not os.path.basename(f).startswith('~$')]
    if not files:
        print(f"⚠ {HOLDINGS_DIR}/ 폴더에 xlsx 파일 없음")
        return None
    files.sort(key=lambda f: (_date_key_from_name(f), os.path.getmtime(f)), reverse=True)
    print(f"📁 선택된 파일: {files[0]} (파일명 날짜 기준 최신)")
    print("   후보: " + ", ".join(os.path.basename(f) for f in files))
    return files[0]


# ============================================================
# [펀드별 보유내역 → '펀드별보유' 탭]
#   holdings/funds/YYMMDD_*.xlsx (펀드코드·펀드명 열이 있는 보유내역)에서 메자닌 채권 줄만 펀드별로 정리.
#   봇 종목 조회의 '펀드별 보유'가 이 탭을 읽는다. 로그에는 건수만 남긴다(공개 레포).
# ============================================================
FUNDS_DIR = os.path.join(HOLDINGS_DIR, 'funds')
SHEET_FUNDS = '펀드별보유'
FUNDS_HEADER = ['기준일', 'ISIN', '예탁원종목코드', '종목명', '펀드코드', '펀드명', '약칭',
                '액면(억)', '취득가(억)', '평가액(억)']
_FUND_PREFIX = (('국민성장코스닥벤처', '국민성장코벤'), ('코스닥벤처', '코벤 '), ('공모주메자닌', '공모주메자닌 '),
                ('메자닌코벤', '메자닌코벤 '), ('멀티메자닌', '멀티메자닌 '), ('하이일드채권', '하이일드 '))


def fund_short_name(name):
    """'수성코스닥벤처D5' → '코벤 D5', '수성메자닌코벤SN5' → '메자닌코벤 SN5' (권리현황 표기와 같게)"""
    s = re.sub(r'^수성', '', str(name or '').strip())
    for a, b in _FUND_PREFIX:
        if s.startswith(a):
            return (b + s[len(a):]).strip()
    return s


def find_latest_fund_file():
    files = [f for p in ('*.xlsx', '*.xls') for f in glob.glob(os.path.join(FUNDS_DIR, p))
             if not os.path.basename(f).startswith('~$')]
    if not files:
        return None
    files.sort(key=lambda f: (_date_key_from_name(f), os.path.getmtime(f)), reverse=True)
    return files[0]


def build_fund_rows(df, base_date=''):
    """펀드별 보유내역 DataFrame → 탭 줄 목록 (ISIN 순, 같은 ISIN 안에서는 액면 큰 순)"""
    need = [c for c in ('펀드명', '종목코드', '종목명', '수량') if c not in df.columns]
    if need:
        raise ValueError(f"필수 열 없음: {need}")
    df = df[df['종목코드'].notna()].copy()
    df['종목코드'] = df['종목코드'].astype(str).str.strip().str.upper()
    df = df[df['종목코드'].str.startswith('KR')]
    if '자산' in df.columns:
        is_bond = df['자산'].astype(str).str.strip().eq('채권')
        mezz = df['종목명'].astype(str).str.contains(r'\d+\s*(?:CB|EB|BW)', regex=True)
        kind = df['종류'].astype(str).str.strip().eq('사모회사채') if '종류' in df.columns else False
        df = df[is_bond & (kind | mezz)]
    for c in ('수량', '취득가', '시가평가액', '평가액'):
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors='coerce').fillna(0)
    df = df[df['수량'] > 0]
    if not base_date and '일자' in df.columns:
        d = pd.to_datetime(df['일자'], errors='coerce').dropna()
        base_date = d.max().strftime('%Y-%m-%d') if len(d) else ''
    ev_col = '시가평가액' if '시가평가액' in df.columns else ('평가액' if '평가액' in df.columns else None)
    keys = ['종목코드', '펀드코드' if '펀드코드' in df.columns else '펀드명']
    out = []
    for (isin, _), g in df.groupby(keys, sort=False):
        f = g.iloc[0]
        dep = str(f.get('예탁원종목코드', '') or '').strip()
        dep = '' if dep.lower() == 'nan' else dep.upper()
        out.append([base_date, isin, dep, str(f['종목명']).strip(),
                    str(f.get('펀드코드', '') or '').strip(), str(f['펀드명']).strip(), fund_short_name(f['펀드명']),
                    float(round(g['수량'].sum() / 1e8, 2)),
                    float(round(g['취득가'].sum() / 1e8, 2)) if '취득가' in g.columns else '',
                    float(round(g[ev_col].sum() / 1e8, 2)) if ev_col else ''])
    out.sort(key=lambda r: (r[1], -r[7], r[6]))
    return out


def update_fund_sheet(sh, agg_file=None):
    path = find_latest_fund_file()
    if not path:
        return
    print(f"\n🏦 펀드별 보유: {os.path.basename(path)}")
    if agg_file and _date_key_from_name(path) != _date_key_from_name(agg_file):
        print("  ⚠ 펀드별 파일과 합계 보유내역 파일의 날짜가 다름 (그대로 진행)")
    try:
        rows = build_fund_rows(pd.read_excel(path))
    except Exception as e:
        print(f"  ⚠ 펀드별 보유내역 읽기 실패 ({type(e).__name__}) → 탭 그대로 둠")
        return
    if not rows:
        print("  ⚠ 메자닌 줄이 없음 → 탭 그대로 둠")
        return
    try:
        ws = sh.worksheet(SHEET_FUNDS)
    except Exception:
        ws = sh.add_worksheet(title=SHEET_FUNDS, rows=len(rows) + 50, cols=len(FUNDS_HEADER))
    values = [FUNDS_HEADER] + rows
    if ws.row_count < len(values) + 5:
        ws.add_rows(len(values) + 50 - ws.row_count)
    if ws.col_count < len(FUNDS_HEADER):
        ws.add_cols(len(FUNDS_HEADER) - ws.col_count)
    ws.batch_clear([f'A2:J{ws.row_count}'])
    ws.update(values, range_name=f'A1:J{len(values)}', value_input_option='RAW')
    try:
        ws.freeze(rows=1)
        ws.format('A1:J1', {'textFormat': {'bold': True}, 'horizontalAlignment': 'CENTER',
                            'backgroundColor': {'red': 0.85, 'green': 0.9, 'blue': 0.95}})
    except Exception:
        pass
    print(f"  ✅ {len({r[1] for r in rows})}종목 · {len({r[4] or r[5] for r in rows})}개 펀드 · {len(rows)}줄")


# ============================================================
# [보유내역 xlsx 파싱]
# ============================================================
def parse_holdings_xlsx(filepath):
    """ISIN별 집계. 수량·취득가가 0 이하인 종목(전량 상환·매도 후 남은 줄)은 제외."""
    print(f"\n📊 파일 파싱 중: {filepath}")
    try:
        df = pd.read_excel(filepath)
    except Exception as e:
        print(f"⚠ 파일 읽기 실패: {e}")
        return {}
    missing = [c for c in ['종목코드', '종목명', '수량'] if c not in df.columns]
    if missing:
        print(f"⚠ 필수 컬럼 누락: {missing}")
        return {}

    df = df[df['종목코드'].notna()].copy()
    df['종목코드'] = df['종목코드'].astype(str).str.strip()
    df = df[df['종목코드'].str.startswith('KR')]
    if '자산' in df.columns:
        # 펀드 전체 보유내역(주식·선물·REPO·MMF·예금·공모사채 포함)이면 메자닌 채권 줄만 쓴다.
        # 주식·차입매도·선물 줄은 main.py가 '주식·헤지현황' 탭에 따로 정리한다.
        is_bond = df['자산'].astype(str).str.strip().eq('채권')
        kind = df['종류'].astype(str).str.strip() if '종류' in df.columns else ''
        mezz = df['종목명'].astype(str).str.contains(r'\d+\s*(?:CB|EB|BW)', regex=True)
        keep = is_bond & ((kind == '사모회사채') | mezz) if '종류' in df.columns else is_bond
        dropped = df[~keep]
        if len(dropped):
            print(f"  ℹ 메자닌 채권이 아닌 줄 {len(dropped)}개 제외: "
                  + ', '.join(sorted(set(dropped['자산'].astype(str) + '/' + dropped.get('종류', '').astype(str)))))
        df = df[keep]
    print(f"  📋 총 {len(df)}행 (ISIN 유효)")

    def col_sum(group, col):
        if col not in group.columns:
            return 0.0
        return float(pd.to_numeric(group[col], errors='coerce').fillna(0).sum())

    def first_str(row, col, n=None):
        v = row.get(col, '')
        if v is None or (not isinstance(v, str) and pd.isna(v)):
            return ''
        s = str(v).strip()
        return s[:n] if n else s

    holdings, skipped = {}, []
    for isin, group in df.groupby('종목코드'):
        first = group.iloc[0]
        qty = col_sum(group, '수량')
        acq = col_sum(group, '취득가')
        ev = col_sum(group, '시가평가액')
        name = first_str(first, '종목명')
        if qty <= 0 or ('취득가' in df.columns and acq <= 0):
            skipped.append(f"{name}({isin})")
            continue
        ret = 0.0
        if '수익률' in group.columns:
            r = pd.to_numeric(group['수익률'], errors='coerce')
            w = pd.to_numeric(group['취득가'], errors='coerce') if '취득가' in group.columns else None
            if w is not None and w.fillna(0).sum() > 0 and r.notna().any():
                ret = float((r.fillna(0) * w.fillna(0)).sum() / w.fillna(0).sum())
            elif r.notna().any():
                ret = float(r.mean())
        holdings[isin] = {
            'isin': isin,
            'name': name,
            'amount': int(qty),
            'amount_billion': round(qty / 1e8, 2),
            'acq_price': int(acq),
            'acq_billion': round(acq / 1e8, 2),
            'eval_price': int(ev),
            'eval_billion': round(ev / 1e8, 2),
            'return_pct': round(ret, 2),
            'issuer': first_str(first, '발행기관명'),
            'rating': first_str(first, '신용등급'),
            'issue_date': first_str(first, '발행일자', 10),
            'maturity_date': first_str(first, '상환일자', 10),
            'row_count': len(group),
        }
    if skipped:
        print(f"  ℹ 수량/취득가 0 → 보유 아님으로 제외: {', '.join(skipped)}")
    print(f"  ✅ {len(holdings)}개 종목 집계, 총 취득가 {sum(h['acq_billion'] for h in holdings.values()):.0f}억원")
    return holdings


# ============================================================
# [포트폴리오 시트 로드 + 컬럼 인덱스 찾기]
# ============================================================
def load_portfolio(ws_portfolio):
    all_values = ws_portfolio.get_all_values()
    if not all_values:
        return [], {}, []
    headers = all_values[0]
    header_map = {}
    for i, h in enumerate(headers):
        h = h.strip()
        if h == '종목명' and 'name_col' not in header_map:
            header_map['name_col'] = i
        elif h in ('ISIN', '채권ISIN', '종목코드', '예탁원 종목코드', '예탁원종목코드') and 'isin_col' not in header_map:
            header_map['isin_col'] = i
        elif ('보유금액' in h or '보유수량' in h) and 'amount_col' not in header_map:
            header_map['amount_col'] = i
        elif '취득가' in h and 'acq_col' not in header_map:
            header_map['acq_col'] = i
        elif ('평가액' in h or '시가평가' in h) and 'eval_col' not in header_map:
            header_map['eval_col'] = i
        elif '수익률' in h and 'return_col' not in header_map:
            header_map['return_col'] = i
        elif ('최근업데이트' in h or '최근 업데이트' in h) and 'updated_col' not in header_map:
            header_map['updated_col'] = i
    header_map.setdefault('isin_col', 1)
    header_map.setdefault('name_col', 0)
    rows = all_values[1:]
    print(f"📋 포트폴리오 시트 로드: {len(rows)}행 / 컬럼 매핑: {header_map}")
    return rows, header_map, headers


def ensure_holding_columns(ws_portfolio, headers, header_map):
    """취득가(AB)·최근업데이트(AA)는 기존, 시가평가액(AC)·수익률(AD)이 없으면 만든다."""
    AB_IDX, AC_IDX, AD_IDX = 27, 28, 29
    if ws_portfolio.col_count < AD_IDX + 1:
        ws_portfolio.add_cols(AD_IDX + 1 - ws_portfolio.col_count + 2)
        time.sleep(1.0)
    created = []
    if 'acq_col' not in header_map:
        ws_portfolio.update([['취득가(억원)']], range_name=f'{col_letter(AB_IDX)}1')
        header_map['acq_col'] = AB_IDX
        created.append('AB1=취득가(억원)')
    if 'eval_col' not in header_map:
        ws_portfolio.update([['시가평가액(억원)']], range_name=f'{col_letter(AC_IDX)}1')
        header_map['eval_col'] = AC_IDX
        created.append('AC1=시가평가액(억원)')
    if 'return_col' not in header_map:
        ws_portfolio.update([['수익률(%)']], range_name=f'{col_letter(AD_IDX)}1')
        header_map['return_col'] = AD_IDX
        created.append('AD1=수익률(%)')
    header_map.setdefault('updated_col', 26)
    if created:
        print(f"  🆕 컬럼 생성: {created}")
    return header_map


# ============================================================
# [기존 vs 새 보유 비교]
# ============================================================
def _filled_terms(row):
    return sum(1 for i in TERM_COLS if _cell(row, i) not in ('', '-'))


def compare_holdings(portfolio_rows, header_map, new_holdings):
    """
    반환 dict:
      matched  : 보유내역과 같은 ISIN 행 [{row_idx, isin, name, old_acq, new}]
      renamed  : 끝자리만 바뀐 ISIN(콜 부분행사 등) [{row_idx, old_isin, new_isin, name, old_acq, new}]
      new_isins: 보유내역에만 있는 ISIN
      gone     : 보유내역에 없는 행(취득가 빈칸 포함) [{row_idx, isin, name, old_acq}]
      dups     : 같은 ISIN의 남는 중복 행 [{row_idx, isin, name, old_acq}]
    """
    isin_col = header_map.get('isin_col', 1)
    name_col = header_map.get('name_col', 0)
    acq_col = header_map.get('acq_col')

    by_isin = {}
    for i, row in enumerate(portfolio_rows):
        isin = _cell(row, isin_col)
        if not isin.startswith('KR'):
            continue
        by_isin.setdefault(isin, []).append({
            'row_idx': i + 2, 'isin': isin, 'name': _cell(row, name_col),
            'old_acq': _to_float(_cell(row, acq_col)) if acq_col is not None else 0.0,
            'filled': _filled_terms(row),
        })

    keep, dups = {}, []
    for isin, entries in by_isin.items():
        # 발행조건이 가장 많이 채워진 행을 남기고(동률이면 위쪽 행), 나머지는 중복으로 정리
        best = max(entries, key=lambda e: (e['filled'], -e['row_idx']))
        keep[isin] = best
        for e in entries:
            if e is not best:
                dups.append(e)

    matched, new_isins, gone = [], [], []
    for isin, new in new_holdings.items():
        if isin in keep:
            k = keep[isin]
            matched.append({'row_idx': k['row_idx'], 'isin': isin, 'name': k['name'],
                            'old_acq': k['old_acq'], 'new': new})
        else:
            new_isins.append(isin)
    for isin, k in keep.items():
        if isin not in new_holdings:
            gone.append(dict(k))

    # ISIN 끝자리 변경(앞 11자리 동일) = 같은 채권 → 종료/신규가 아니라 '변경'
    renamed, still_gone = [], []
    new_set = set(new_isins)
    for g in gone:
        cand = next((n for n in sorted(new_set) if n[:11] == g['isin'][:11]), None)
        if cand:
            new_set.discard(cand)
            renamed.append({'row_idx': g['row_idx'], 'old_isin': g['isin'], 'new_isin': cand,
                            'name': g['name'], 'old_acq': g['old_acq'], 'new': new_holdings[cand]})
        else:
            still_gone.append(g)
    renamed_new = {r['new_isin'] for r in renamed}
    new_isins = [n for n in new_isins if n not in renamed_new]

    print("\n📊 비교 결과:")
    print(f"  ✅ 매칭 {len(matched)} / 🔁 ISIN 변경 {len(renamed)} / 🆕 신규 {len(new_isins)} / "
          f"⚠️ 사라짐 {len(still_gone)} / 중복 행 {len(dups)}")
    for r in renamed:
        print(f"     🔁 {r['name']}: {r['old_isin']} → {r['new_isin']}")
    for g in still_gone:
        print(f"     ⚠️ {g['name']} ({g['isin']}) 행 {g['row_idx']} 취득가 {g['old_acq'] or '빈칸'}")
    for d in dups:
        print(f"     ♊ 중복 {d['name']} ({d['isin']}) 행 {d['row_idx']}")
    return {'matched': matched, 'renamed': renamed, 'new_isins': new_isins,
            'gone': still_gone, 'dups': dups}


def deletion_allowed(new_holdings, portfolio_count):
    """보유내역 파일이 잘렸거나 다른 파일이면 대량 삭제 사고가 나므로 막는다."""
    n = len(new_holdings)
    if n < MIN_HOLDINGS_FOR_DELETE:
        return False, f"보유내역 종목 수 {n}개 < {MIN_HOLDINGS_FOR_DELETE}개"
    if portfolio_count and n < portfolio_count * MIN_HOLDINGS_RATIO:
        return False, f"보유내역 종목 수 {n}개가 시트 종목 {portfolio_count}개의 절반 미만"
    return True, ''


# ============================================================
# [포트폴리오 시트 쓰기]
# ============================================================
def _holding_cells(header_map, row_idx, new):
    data = []
    for key, val in [('amount_col', new['amount_billion']), ('acq_col', new['acq_billion']),
                     ('eval_col', new['eval_billion']), ('return_col', new['return_pct']),
                     ('updated_col', TODAY)]:
        c = header_map.get(key)
        if c is not None:
            data.append({'range': f'{col_letter(c)}{row_idx}', 'values': [[val]]})
    return data


def write_matched_and_renamed(ws_portfolio, header_map, matched, renamed):
    """매칭·ISIN변경 종목의 칸만 정확히 쓴다 (다른 행은 건드리지 않음)."""
    data = []
    for m in matched:
        data += _holding_cells(header_map, m['row_idx'], m['new'])
    isin_col = header_map.get('isin_col', 1)
    for r in renamed:
        data.append({'range': f'{col_letter(isin_col)}{r["row_idx"]}', 'values': [[r['new_isin']]]})
        data += _holding_cells(header_map, r['row_idx'], r['new'])
    for i in range(0, len(data), 300):
        ws_portfolio.batch_update(data[i:i + 300])
        time.sleep(1.0)
    print(f"\n📝 보유정보 갱신: 매칭 {len(matched)}개, ISIN 변경 {len(renamed)}개 ({len(data)}칸)")


def _ensure_sheet(sh, title, headers, color):
    try:
        return sh.worksheet(title)
    except gspread.exceptions.WorksheetNotFound:
        ws = sh.add_worksheet(title=title, rows=1000, cols=len(headers))
        ws.update([headers], range_name=f'A1:{col_letter(len(headers) - 1)}1')
        try:
            ws.format(f'A1:{col_letter(len(headers) - 1)}1', {
                'textFormat': {'bold': True, 'foregroundColor': {'red': 1, 'green': 1, 'blue': 1}},
                'backgroundColor': color, 'horizontalAlignment': 'CENTER'})
        except Exception:
            pass
        time.sleep(1.0)
        print(f"  ✅ '{title}' 시트 새로 생성")
        return ws


def _insert_top(ws, rows):
    """2행에 끼워 넣기 (최신이 위로). 기존 기록은 지우지 않는다."""
    if rows:
        ws.insert_rows(rows, row=2, value_input_option='RAW')
        time.sleep(1.0)


def remove_rows(sh, ws_portfolio, header_map, gone, dups):
    """종료(보유내역에 없음)·중복 행: 종료종목 탭 기록 → 포트폴리오에서 삭제 (아래 행부터)."""
    targets = [dict(g, reason='매도/상환') for g in gone] + [dict(d, reason='중복 행 정리') for d in dups]
    if not targets:
        return []
    print(f"\n🗑 행 정리 {len(targets)}개 (종료 {len(gone)}, 중복 {len(dups)})...")
    try:
        ws_closed = _ensure_sheet(sh, SHEET_CLOSED, ['종료일', '종목명', 'ISIN', '취득가(억원)', '비고'],
                                  {'red': 0.5, 'green': 0.3, 'blue': 0.3})
        _insert_top(ws_closed, [[TODAY, t['name'], t['isin'], t['old_acq'] or '', t['reason']]
                                for t in targets])
        print(f"  📁 종료종목 탭에 {len(targets)}건 기록")
    except Exception as e:
        print(f"  ⚠ 종료종목 탭 기록 실패 → 안전을 위해 삭제하지 않음: {e}")
        return []

    # 삭제 직전 종목코드 열을 다시 읽어 행 번호를 확인 (그 사이 행이 바뀌었을 수 있음)
    isin_col = header_map.get('isin_col', 1)
    col_vals = ws_portfolio.col_values(isin_col + 1)
    deleted = []
    for t in sorted(targets, key=lambda x: x['row_idx'], reverse=True):
        rn = t['row_idx']
        if rn - 1 >= len(col_vals) or col_vals[rn - 1].strip() != t['isin']:
            print(f"  ⚠ 행 {rn}의 종목코드가 {t['isin']}가 아님 → 삭제 건너뜀")
            continue
        try:
            ws_portfolio.delete_rows(rn)
            del col_vals[rn - 1]
            deleted.append(t)
            print(f"  🗑 {t['reason']}: {t['name']} ({t['isin']}) — 행 {rn}")
            time.sleep(0.5)
        except Exception as e:
            print(f"  ⚠ {t['name']} 행 삭제 실패: {e}")
    print(f"  ✅ {len(deleted)}개 행 정리 완료")
    return deleted


def add_new_isins_to_portfolio(ws_portfolio, header_map, new_isins, new_holdings):
    if not new_isins:
        return
    print(f"\n🆕 신규 종목 {len(new_isins)}개 추가 중...")
    all_values = ws_portfolio.get_all_values()
    next_row = len(all_values) + 1
    total_cols = max(len(all_values[0]) if all_values else 0,
                     max(v for v in header_map.values()) + 1)
    rows = []
    for isin in new_isins:
        new = new_holdings[isin]
        row = [''] * total_cols
        row[header_map.get('name_col', 0)] = new['name']
        row[header_map.get('isin_col', 1)] = isin
        for key, val in [('amount_col', new['amount_billion']), ('acq_col', new['acq_billion']),
                         ('eval_col', new['eval_billion']), ('return_col', new['return_pct']),
                         ('updated_col', TODAY)]:
            c = header_map.get(key)
            if c is not None:
                row[c] = val
        rows.append(row)
    if ws_portfolio.row_count < next_row + len(rows):
        ws_portfolio.add_rows(next_row + len(rows) - ws_portfolio.row_count + 20)
    rng = f'A{next_row}:{col_letter(total_cols - 1)}{next_row + len(rows) - 1}'
    ws_portfolio.update(rows, range_name=rng)
    time.sleep(1.0)
    try:
        ws_portfolio.format(f'A{next_row}:B{next_row + len(rows) - 1}',
                            {'backgroundColor': {'red': 1, 'green': 0.95, 'blue': 0.8}})
    except Exception:
        pass
    print(f"  ✅ {len(rows)}개 추가 (A·B열 노란색 = 신규, 발행조건은 다음 시트 갱신 때 채워짐)")


# ============================================================
# [변동 이력 기록]
# ============================================================
def big_changes(matched):
    out = []
    for m in matched:
        old, new_amt = m['old_acq'], m['new']['acq_billion']
        if old <= 0:
            continue
        diff = round(new_amt - old, 2)
        if abs(diff) >= 1 and abs(diff) / old >= 0.10:
            out.append((m, diff))
    return out


def record_change_history(sh, matched, new_isins, gone_deleted, new_holdings):
    ws = _ensure_sheet(sh, SHEET_HOLDING_HISTORY,
                       ['기록일자', '종목명', 'ISIN', '변동유형', '이전 취득가(억)', '현재 취득가(억)', '차이(억)'],
                       {'red': 0.4, 'green': 0.3, 'blue': 0.5})
    rows = []
    for isin in new_isins:
        new = new_holdings[isin]
        rows.append([TODAY, new['name'], isin, '🆕 신규', 0, new['acq_billion'], new['acq_billion']])
    for g in gone_deleted:
        if g.get('reason') == '중복 행 정리':
            continue
        rows.append([TODAY, g['name'], g['isin'], '⚠️ 매도/상환', g['old_acq'], 0, -g['old_acq']])
    for m, diff in big_changes(matched):
        rows.append([TODAY, m['name'], m['isin'], '📈 증가' if diff > 0 else '📉 감소',
                     m['old_acq'], m['new']['acq_billion'], diff])
    if not rows:
        print("  ℹ 기록할 변동 없음")
        return
    _insert_top(ws, rows)
    print(f"  ✅ 변동이력 {len(rows)}건 기록")


# ============================================================
# [텔레그램 알림]
# ============================================================
def send_alerts(matched, renamed, new_isins, gone_deleted, new_holdings, blocked_reason=''):
    for isin in new_isins:
        new = new_holdings[isin]
        send_telegram(
            f"🆕 <b>신규 보유 종목 추가</b>\n\n"
            f"🔹 <b>{new['name']}</b>\n🆔 <code>{isin}</code>\n"
            f"💵 취득가: {new['acq_billion']}억원 / 평가액: {new['eval_billion']}억원 ({new['return_pct']}%)\n"
            + (f"📅 발행: {new['issue_date']} ~ {new['maturity_date']}\n" if new['issue_date'] else '')
            + "\n포트폴리오 시트에 추가됨 (발행조건은 다음 갱신 때 자동 입력)")
        time.sleep(0.5)
    gone_only = [g for g in gone_deleted if g.get('reason') != '중복 행 정리']
    if gone_only:
        lines = '\n'.join(f"• {g['name']} <code>{g['isin']}</code>"
                          + (f" (취득가 {g['old_acq']}억)" if g['old_acq'] else '') for g in gone_only[:30])
        send_telegram(f"⚠️ <b>보유내역에서 빠진 종목 {len(gone_only)}개</b> → 종료종목 탭으로 이동\n\n{lines}")
        time.sleep(0.5)
    total_acq = sum(h['acq_billion'] for h in new_holdings.values())
    msg = (f"📊 <b>보유내역 업데이트 완료</b>\n\n📅 기준일: {TODAY}\n"
           f"📌 보유: <b>{len(new_holdings)}개 종목 / 취득가 {total_acq:.0f}억원</b>\n\n"
           f"✅ 매칭 {len(matched)} · 🔁 ISIN 변경 {len(renamed)} · 🆕 신규 {len(new_isins)} · "
           f"⚠️ 종료 {len(gone_only)}\n📈📉 취득가 큰 변동(±10%·1억 이상): {len(big_changes(matched))}개")
    if blocked_reason:
        msg += f"\n\n⛔ 종료 처리 건너뜀: {blocked_reason}\n(보유내역 파일을 확인해 주세요)"
    send_telegram(msg)
    print("\n📨 알림 전송 완료")


# ============================================================
# [메인]
# ============================================================
def connect():
    key = os.environ.get('GCP_SERVICE_ACCOUNT_KEY')
    if not key:
        raise RuntimeError("GCP_SERVICE_ACCOUNT_KEY 환경변수(GitHub Secret)가 없습니다")
    creds = Credentials.from_service_account_info(json.loads(key), scopes=[
        'https://www.googleapis.com/auth/spreadsheets',
        'https://www.googleapis.com/auth/drive'])
    return gspread.authorize(creds).open_by_key(SHEET_ID)


def main():
    print(f"🤖 보유내역 자동 업데이트 시작 ({TODAY})")
    filepath = find_latest_holdings_file()
    if not filepath:
        return
    new_holdings = parse_holdings_xlsx(filepath)
    if not new_holdings:
        print("⚠ 파싱 실패 또는 보유 종목 없음 → 시트를 건드리지 않고 종료.")
        send_telegram(f"⛔ 보유내역 파일을 읽지 못해 업데이트를 건너뜀: {os.path.basename(filepath)}")
        raise SystemExit(1)

    sh = connect()
    ws_portfolio = sh.get_worksheet(SHEET_PORTFOLIO)
    portfolio_rows, header_map, headers = load_portfolio(ws_portfolio)
    header_map = ensure_holding_columns(ws_portfolio, headers, header_map)
    cmp_ = compare_holdings(portfolio_rows, header_map, new_holdings)

    portfolio_count = len({_cell(r, header_map['isin_col']) for r in portfolio_rows
                           if _cell(r, header_map['isin_col']).startswith('KR')})
    ok, blocked_reason = deletion_allowed(new_holdings, portfolio_count)
    if not ok:
        print(f"⛔ 종료 처리 건너뜀: {blocked_reason}")

    # 순서: 칸 갱신(행 번호 그대로) → 행 삭제(아래부터) → 신규 추가(맨 아래)
    write_matched_and_renamed(ws_portfolio, header_map, cmp_['matched'], cmp_['renamed'])
    deleted = remove_rows(sh, ws_portfolio, header_map,
                          cmp_['gone'] if ok else [], cmp_['dups']) if (ok or cmp_['dups']) else []
    add_new_isins_to_portfolio(ws_portfolio, header_map, cmp_['new_isins'], new_holdings)
    try:
        record_change_history(sh, cmp_['matched'], cmp_['new_isins'], deleted, new_holdings)
    except Exception as e:
        print(f"  ⚠ 변동이력 기록 실패 (계속 진행): {e}")
    send_alerts(cmp_['matched'], cmp_['renamed'], cmp_['new_isins'], deleted, new_holdings,
                blocked_reason=blocked_reason)
    try:
        update_fund_sheet(sh, filepath)
    except Exception as e:
        print(f"  ⚠ 펀드별보유 탭 갱신 실패 ({type(e).__name__}) → 다음 업로드 때 다시 시도")
    print("\n🏁 완료!")


if __name__ == '__main__':
    main()
