"""
hedge.py — 보유내역의 주식·차입매도·주식선물 포지션을 메자닌과 묶어 '주식·헤지현황' 탭 행을 만든다.

보유내역 한 줄(dict) 기준:
  자산='주식'  : 등록·시장·비상장·공모신주 → 보유주식, 종류='전환신주' → 전환신주(상장 대기),
                 구분/포지션구분='차입' 또는 수량<0 → 차입매도
  자산='파생', 종류에 '주식선물' : 종목명 '알테오젠   F 202701 (  10)' → 기초자산·만기월·승수
  자산='채권'  : 종목코드(ISIN)별 액면(수량)

메자닌과의 연결: 포트폴리오 시트의 발행사 주식코드(U) / 교환대상 주식코드(W, EB),
코드가 비어 있으면 채권 ISIN 4~8번째 자리(발행사 주식코드 앞 5자리)로 찾는다.
판다스 없이 동작하도록 dict 목록만 받는다 (테스트·재사용 쉬움).
"""
import math
import re
from datetime import datetime

SHEET_HEDGE = '주식·헤지현황'
SHEET_HEDGE_HISTORY = '주식·헤지_변동이력'
HEDGE_HEADER = ['기준일', '주식코드', '종목명', '관련 메자닌(보유)', '메자닌 액면(억)', '전환가능주식(주)',
                '보유주식(주)', '전환신주(주)', '차입매도(주)', '선물매도(주)', '순주식(주)', '헤지비율(%)',
                '종가(원)', '보유주식 평가(억)', '차입매도 평가(억)', '차입 평균매도가(원)', '종료 메자닌', '비고']
HISTORY_HEADER = ['기준일', '이전 기준일', '주식코드', '종목명', '항목', '이전(주)', '현재(주)', '증감(주)']
FUT_RE = re.compile(r'^\s*(.+?)\s+F\s+(\d{6})\s*\(\s*(\d+)\s*\)')


def _num(v):
    try:
        f = float(str(v).replace(',', '').strip())
        return 0.0 if math.isnan(f) else f
    except Exception:
        return 0.0


def _str(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return ''
    return str(v).strip()


def stock_code(v):
    s = _str(v)
    if re.fullmatch(r'\d+(\.0+)?', s):
        s = s.split('.')[0].zfill(6)
    return s.upper()


def _date(v):
    if isinstance(v, datetime):
        try:
            return v.strftime('%Y-%m-%d')
        except Exception:      # pandas NaT
            return ''
    s = _str(v)
    m = re.match(r'(\d{4})[-./]?(\d{2})[-./]?(\d{2})', s)
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else ''


def _norm(name):
    return re.sub(r'\s+|\(주\)|㈜|주식회사', '', _str(name))


def parse_positions(records, name_to_code=None):
    """보유내역 줄 목록 → (주식 포지션 {코드: dict}, 채권 액면 {ISIN: 수량}, 기준일)"""
    name_to_code = dict(name_to_code or {})
    eq, face, futures, dates = {}, {}, [], []

    def slot(code, name, issuer):
        e = eq.setdefault(code, {'code': code, 'name': '', 'issuer': '', 'long': 0.0, 'long_eval': 0.0,
                                 'new': 0.0, 'new_eval': 0.0, 'short': 0.0, 'short_acq': 0.0,
                                 'short_eval': 0.0, 'fut': 0.0, 'fut_long': 0.0, 'fut_notes': [],
                                 'price': 0.0, 'unlisted': False})
        if name and not e['name']:
            e['name'] = name
        if issuer and not e['issuer']:
            e['issuer'] = issuer
        return e

    for r in records:
        asset, kind = _str(r.get('자산')), _str(r.get('종류'))
        code, name = _str(r.get('종목코드')), _str(r.get('종목명'))
        qty = _num(r.get('수량'))
        d = _date(r.get('일자'))
        if d:
            dates.append(d)
        if asset == '채권' and code.upper().startswith('KR'):
            face[code.upper()] = face.get(code.upper(), 0.0) + qty
        elif asset == '주식':
            sc = stock_code(code)
            issuer = _str(r.get('발행기관명'))
            short = '차입' in (_str(r.get('구분')) + _str(r.get('포지션구분'))) or qty < 0
            new = '전환신주' in kind
            e = slot(sc, '' if new else name, issuer)
            ev = abs(_num(r.get('평가액')) or _num(r.get('시가평가액')))
            if short:
                e['short'] += abs(qty)
                e['short_acq'] += abs(_num(r.get('취득가')))
                e['short_eval'] += ev
            elif new:
                e['new'] += qty
                e['new_eval'] += ev
            else:
                e['long'] += qty
                e['long_eval'] += ev
            if '비상장' in kind:
                e['unlisted'] = True
            px = _num(r.get('행사가격/종가'))
            if px > 0:
                e['price'] = px
            for n in (name, issuer):
                if n and not new:
                    name_to_code.setdefault(_norm(n), sc)
        elif asset == '파생' and '주식선물' in kind:
            m = FUT_RE.match(name)
            if not m:
                continue
            futures.append((m.group(1).strip(), m.group(2), int(m.group(3)), qty, _num(r.get('행사가격/종가'))))
    for e in eq.values():
        if not e['name']:
            e['name'] = e['issuer'] or e['code']
    agg = {}
    for und, ym, mult, qty, px in futures:
        sc = name_to_code.get(_norm(und)) or f"F:{und}"
        e = slot(sc, und, und)
        shares = qty * mult
        if shares < 0:
            e['fut'] += -shares
        else:
            e['fut_long'] += shares
        if px > 0 and not e['price']:
            e['price'] = px
        k = (sc, ym, qty < 0)        # 같은 월물이 증권사별로 나뉘어 있으면 계약수를 합친다
        agg[k] = agg.get(k, 0) + abs(qty)
    for (sc, ym, sell), n in sorted(agg.items()):
        eq[sc]['fut_notes'].append(f"{ym[:4]}-{ym[4:]}물 {int(n):,}계약({'매도' if sell else '매수'})")
    return eq, face, (max(dates) if dates else '')


def _bond_code(row):
    typ, u, w = _str(row[3]), stock_code(row[20]), stock_code(row[22])
    return w if (typ == 'EB' and w) else u


def build_hedge_rows(eq, face, sheet_rows, closed_rows=(), base_date='', today=''):
    """주식 포지션마다 한 줄. sheet_rows: 포트폴리오 행(헤더 제외, A~W), closed_rows: 종료종목 행(헤더 제외)."""
    today = today or datetime.now().strftime('%Y-%m-%d')
    by_code = {}
    seen = set()
    for row in sheet_rows:
        row = list(row) + [''] * (23 - len(row))
        isin = _str(row[1]).upper()
        if not isin.startswith('KR') or isin in seen or face.get(isin, 0) <= 0:
            continue
        seen.add(isin)
        code = _bond_code(row)
        if not code and _str(row[3]) in ('CB', 'BW'):
            code = next((c for c in eq if re.fullmatch(r'\d{6}', c) and c[:5] == isin[3:8]), '')
        if code:
            by_code.setdefault(code, []).append(row)
    closed = {}
    for row in closed_rows:
        row = list(row) + [''] * 5
        isin = _str(row[2]).upper()
        if isin.startswith('KR6'):
            closed.setdefault(isin[3:8], []).append(f"{_str(row[1])}({_str(row[0])})")

    out = []
    for code, e in eq.items():
        bonds = by_code.get(code, [])
        conv, face_sum, labels, notes = 0, 0.0, [], []
        for b in bonds:
            f = face.get(_str(b[1]).upper(), 0.0)
            px = _num(b[8])
            face_sum += f
            if px > 0:
                conv += int(f // px)
            start = _str(b[10])
            pre = ' 전환청구 전' if re.fullmatch(r'\d{4}-\d{2}-\d{2}', start) and start > today else ''
            labels.append(f"{_str(b[0])} {_str(b[2])}{_str(b[3])} {f / 1e8:,.1f}억{pre}")
        hold = e['long'] + e['new']
        hedge = e['short'] + e['fut']
        base = conv + hold
        ratio = round(hedge / base * 100, 1) if base > 0 and hedge > 0 else ''
        if e['new']:
            notes.append('전환신주 상장 대기')
        notes += [f"주식선물 {n}" for n in e['fut_notes']]
        if e['fut_long']:
            notes.append(f"선물매수 {int(e['fut_long']):,}주")
        if hedge and not bonds:
            notes.append('보유 메자닌 없음')
        if ratio != '' and ratio > 100:
            notes.append('헤지 100% 초과')
        if e['unlisted']:
            notes.append('비상장')
        old = closed.get(code[:5], []) if re.fullmatch(r'\d{6}', code) else []
        out.append([
            base_date, code if not code.startswith('F:') else '', e['name'], ', '.join(labels),
            round(face_sum / 1e8, 2) if face_sum else '', conv or '', int(e['long']) or '', int(e['new']) or '',
            int(e['short']) or '', int(e['fut']) or '', int(hold - hedge) if (hold or hedge) else '',
            ratio, int(e['price']) if e['price'] else '',
            round((e['long_eval'] + e['new_eval']) / 1e8, 2) if (e['long_eval'] or e['new_eval']) else '',
            round(e['short_eval'] / 1e8, 2) if e['short_eval'] else '',
            int(round(e['short_acq'] / e['short'])) if e['short'] else '',
            ', '.join(dict.fromkeys(old))[:200], ' / '.join(notes)])
    # 차입·선물 매도가 있는 종목 먼저(매도 평가 큰 순), 그다음 보유 평가 큰 순
    out.sort(key=lambda r: (-(1 if (r[8] or r[9]) else 0), -(_num(r[14]) or 0), -(_num(r[13]) or 0)))
    return out


def summary_row(rows, base_date):
    s = lambda i: round(sum(_num(r[i]) for r in rows), 2)
    return [base_date, '', '합계', f"{len(rows)}종목", s(4), '', '', '', '', '', '', '', '', s(13), s(14), '', '', '']


def diff_rows(prev, cur, base_date, prev_date):
    """이전 스냅샷과 비교해 수량이 바뀐 항목 (보유·전환신주·차입매도·선물매도)."""
    key = lambda r: (r[1] or r[2])
    p = {key(r): r for r in prev if _str(r[2]) != '합계'}
    c = {key(r): r for r in cur if _str(r[2]) != '합계'}
    out = []
    for k in sorted(set(p) | set(c)):
        a, b = p.get(k), c.get(k)
        for idx, label in ((6, '보유주식'), (7, '전환신주'), (8, '차입매도'), (9, '선물매도')):
            x = int(_num(a[idx])) if a else 0
            y = int(_num(b[idx])) if b else 0
            if x != y:
                name = (b or a)[2]
                out.append([base_date, prev_date, (b or a)[1], name, label, x, y, y - x])
    return out
