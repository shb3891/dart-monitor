"""
rights_report.py — 직원 수기 '보유 채권 및 신주인수권증권 권리현황' 엑셀을 같은 카드 양식으로 자동 생성

- 양식(서식·라벨만): templates/권리현황_양식.xlsx 의 'proto' 시트
    1~17행  : 머리말 + 권리행사 청구현황(5행짜리 작은 카드, 4장씩)
    18~36행 : 채권 카드 띠(19행, 카드 4장 D:E F:G H:I J:K)
    38~56행 : 우선주(RCPS·CPS) 카드 띠
    57~59행 : 비상장주식 카드 띠
- 채권 카드 값은 main.py가 시트·공시·보유내역으로 채우고, 보유고객·주간사/실무자·특이사항 같은 수기 칸은
  구글시트 '권리현황_메모' 탭에서, 청구현황은 '권리현황_청구', 펀드 밖 채권·우선주·비상장은 '권리현황_기타' 탭에서 읽는다.
- 이 모듈은 시트·네트워크를 모른다(입력 dict → xlsx). 개인정보가 들어가므로 결과 파일은 레포·로그에 남기지 않는다.
"""
import copy
import math
import re

import openpyxl
from openpyxl.styles import PatternFill

TEMPLATE = 'templates/권리현황_양식.xlsx'
SHEET_MEMO = '권리현황_메모'
SHEET_CLAIMS = '권리현황_청구'
SHEET_OTHERS = '권리현황_기타'
MEMO_HEADER = ['순서', 'ISIN', '종목명(참고)', '표시명(선택)', '총 보유(억)', '발행총액(억)', '신용등급', '보유고객',
               '주간사/소싱&실무자', '특이사항/보유비율']
CLAIMS_HEADER = ['순서', '종목·구분', '신용등급', '보유고객', '금리', '예정일']
OTHERS_HEADER = ['순서', '카드유형', '종목명', '신용등급', '보유고객', '발행일 / 만기일', '표면 이율', '만기 이율', '배당이율',
                 '전환비율', '행사가액', '권리청구 시작일', '권리청구 종료일', 'Refixing 한도', '조기상환 시작일',
                 '조기상환 시작일(오른쪽)', '조기상환 ~', '조기상환 종료일', '조기상환 종료일(오른쪽)', 'CALL 비율',
                 'CALL 시작일', 'CALL 시작일(오른쪽)', 'CALL ~', 'CALL 종료일', 'CALL 종료일(오른쪽)', '주간사/소싱&실무자',
                 '특이사항/보유비율', '오른쪽 메모']
DEFAULT_GRADE = '무등급 - 예탁원등록발행 O'
CARD_COLS = (4, 6, 8, 10)              # D, F, H, J (각 카드는 2칸: D:E …)
GREEN, YELLOW = 'FFC7FDCC', 'FFFFFF00'  # 전환청구 가능 / 아직 전 (11월 수기 파일 규칙)
P_HEAD, P_BOND, P_PREF, P_UNLISTED = (1, 17), (18, 19), (38, 19), (57, 3)

# 채권 카드 19행의 값 키 (행 순서 그대로). 'R' 붙은 것은 오른쪽 칸(지급일).
BOND_KEYS = ['title', 'grade', 'holders', 'issue_mat', 'coupon', 'ytm', 'xb', 'xe', 'price', 'refix',
             'put_start', 'put_mid', 'put_end', 'call_ratio', 'call_start', 'call_mid', 'call_end', 'manager', 'note']
PREF_KEYS = ['title', 'grade', 'holders', 'issue_mat', 'dividend', 'conv_ratio', 'price', 'xb', 'xe', 'refix',
             'put_start', 'put_mid', 'put_end', 'call_ratio', 'call_start', 'call_mid', 'call_end', 'manager', 'note']
UNLISTED_KEYS = ['title', 'holders', 'manager']


def dot(d):
    """'2026-12-11' → '2026.12.11' (이미 다른 형식이면 그대로)"""
    s = str(d or '').strip()
    m = re.fullmatch(r'(\d{4})-(\d{2})-(\d{2})', s)
    return f"{m.group(1)}.{m.group(2)}.{m.group(3)}" if m else s


_DATE_RE = re.compile(r'(?<!\d)(\d{4})\s*[.\-/]\s*(\d{1,2})\s*[.\-/]\s*(\d{1,2})(?!\d)\.?')


def norm_dates(s):
    """구글시트가 날짜로 바꿔 보여주는 '2026. 1. 10' · '2026-01-10' → '2026.01.10' (카드 표기 통일)"""
    if not isinstance(s, str) or not s:
        return s
    return _DATE_RE.sub(lambda m: f"{m.group(1)}.{int(m.group(2)):02d}.{int(m.group(3)):02d}", s)


def eok(x):
    """원 → '12.5' 억 표기 (소수 둘째 자리까지, 0 제거)"""
    try:
        v = float(str(x).replace(',', '')) / 1e8
    except Exception:
        return ''
    s = f"{v:,.2f}".rstrip('0').rstrip('.')
    return s


def _num(v):
    try:
        f = float(str(v).replace(',', '').replace('%', '').strip())
        return None if math.isnan(f) else f
    except Exception:
        return None


def _pct_value(v):
    """'2.0'(%) → 0.02, '0.03'(이미 비율) → 0.03, 숫자 아닌 글자는 그대로"""
    s = str(v or '').strip()
    if s in ('', '-'):
        return s
    n = _num(s)
    if n is None:
        return s
    if '%' in s or n >= 1 or s in ('0', '0.0'):
        return n / 100
    return n


# ──────────────────────────────────────────────────────────────
# 채권 카드 값 만들기 (main.py가 넘겨주는 행·결과 dict에서)
# ──────────────────────────────────────────────────────────────
def _window(p):
    f, t, pay = p.get('from_date') or '', p.get('to_date') or '', p.get('pay_date') or ''
    if f and t and f != t:
        left = f"{dot(f)} ~ {dot(t)}"
    else:
        left = dot(f or t or pay)
    right = f" → {dot(pay)}" if pay and pay not in (f, t) else ''
    return left, right


def _period_months(sched):
    pays = [p.get('pay_date') or p.get('from_date') for p in sched if (p.get('pay_date') or p.get('from_date'))]
    if len(pays) < 2:
        return None
    a, b = pays[0], pays[1]
    try:
        m = (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])
        return m if m > 0 else None
    except Exception:
        return None


def schedule_text(sched, base_date, ended_text):
    """(시작칸, 시작 오른쪽, 주기 몇 개월, 종료칸, 종료 오른쪽). 시작칸 = 기준일에 아직 안 끝난 첫 차수."""
    sched = sorted([p for p in sched or [] if p.get('pay_date') or p.get('from_date')],
                   key=lambda p: p.get('pay_date') or p.get('from_date'))
    if not sched:
        return None
    upcoming = [p for p in sched if (p.get('to_date') or p.get('pay_date') or p.get('from_date')) >= base_date]
    if not upcoming:
        return (ended_text, '', None, '', '')
    s_l, s_r = _window(upcoming[0])
    e_l, e_r = _window(sched[-1])
    if upcoming[0] is sched[-1]:
        e_l, e_r = '', ''
    return (s_l, s_r, _period_months(sched), e_l, e_r)


def bond_card(v, r, memo, base_date, fund_face=0.0):
    """v: 포트폴리오 행(0~29 인덱스 dict 또는 list), r: main.py 조회 결과, memo: '권리현황_메모' 한 줄(dict)"""
    g = (lambda i: str(v.get(i, '') if isinstance(v, dict) else (v[i] if i < len(v) else '')).strip())
    name = memo.get('표시명(선택)') or g(0)
    hosu, typ = g(2), g(3)
    held = memo.get('총 보유(억)') or (eok(fund_face) if fund_face else '')
    issue = memo.get('발행총액(억)') or eok(r.get('issue_amount') or '')
    title = f"{name} {hosu}{typ}"
    if held or issue:
        title += f" - {held}억" if held else ' -'
        if issue:
            title += f" / {issue}억"
    c = {'title': title, 'grade': memo.get('신용등급') or DEFAULT_GRADE, 'holders': memo.get('보유고객', ''),
         'issue_mat': f"{dot(g(4))} / {dot(g(5))}", 'coupon': _pct_value(g(6)), 'ytm': _pct_value(g(7)),
         'xb': dot(g(10)), 'xe': dot(g(11)), 'manager': memo.get('주간사/소싱&실무자', ''),
         'convertible': bool(re.fullmatch(r'\d{4}-\d{2}-\d{2}', g(10))) and g(10) <= base_date}
    # 행사가액 (최근 조정일, 다음 리픽싱 예정일)
    price = g(8)
    ptxt = f"{price}원" if price and price != '-' else ''
    if ptxt and r.get('adj_last_date'):
        ptxt += f" ({dot(r['adj_last_date'])} 변경)"
    if ptxt and r.get('next_refix_date'):
        ptxt += f" → {dot(r['next_refix_date'])} 변경예정"
    c['price'] = ptxt
    # Refixing 한도
    floor, cyc, pct = _num(g(9)), r.get('refix_cycle_months'), r.get('refix_pct')
    if r.get('rfxg_none') or (not cyc and (not floor or (_num(price) and floor >= _num(price)))):
        c['refix'] = '없음'
    elif floor:
        init = _num(r.get('init_price'))
        if pct:
            base = init if (init and math.ceil(init * pct - 1e-6) == floor) else round(floor / pct)
            c['refix'] = f"{round(pct * 100):g}% ({base:,.0f}원 → {floor:,.0f}원)"
        else:
            c['refix'] = f"플로어 {floor:,.0f}원"
        if cyc:
            c['refix'] += f", {cyc}개월 단위"
    else:
        c['refix'] = ''
    # 조기상환(PUT)
    put = schedule_text(r.get('put_schedule'), base_date, '풋 종료')
    if put is None and g(12) and g(12) != '-':
        put = schedule_text([{'from_date': g(12), 'to_date': g(13), 'pay_date': g(14)}], base_date, '풋 종료')
    ytp = g(15) or g(7)
    if put is None:
        c.update(put_start='없음' if g(12) == '-' or not g(12) else '', put_startR='', put_mid='', put_end='', put_endR='')
    else:
        mid = [f"{put[2]}개월 단위"] if put[2] else []
        if ytp not in ('', '-') and put[0] != '풋 종료':
            mid.append(f"YTP {_num(ytp):g}%" if _num(ytp) is not None else f"YTP {ytp}")
        c.update(put_start=put[0], put_startR=put[1], put_mid=', '.join(mid), put_end=put[3], put_endR=put[4])
    # CALL
    ratio = g(23) if _num(g(23)) is not None else g(16)
    call = schedule_text(r.get('call_schedule'), base_date, '콜 종료')
    if call is None and g(17) and g(17) != '-':
        call = schedule_text([{'from_date': g(17), 'to_date': g(17), 'pay_date': ''},
                              {'from_date': g(18), 'to_date': g(18), 'pay_date': ''}], base_date, '콜 종료')
    if ratio in ('', '-') and call is None:
        c.update(call_ratio='없음', call_none=True)
    elif call is not None and call[0] == '콜 종료':
        c.update(call_ratio='콜 종료', call_none=True)
    else:
        rt = f"{_num(ratio):g}%" if _num(ratio) is not None else ratio
        ytc = g(19)
        if rt and ytc not in ('', '-') and _num(ytc) is not None:
            rt += f" (연 {_num(ytc):g}%)"
        c['call_ratio'] = rt
        if call:
            c.update(call_start=call[0], call_startR=call[1], call_mid=f"{call[2]}개월 단위" if call[2] else '',
                     call_end=call[3], call_endR=call[4])
    # 특이사항: 메모 + EB 교환대상
    note = memo.get('특이사항/보유비율', '')
    if typ == 'EB' and g(21) and g(21) not in note:
        note = (note + '\n' if note else '') + f"교환대상: {g(21)}"
    c['note'] = note
    return c


def other_card(row, base_date=None):
    """'권리현황_기타' 한 줄 → (카드유형, 값 dict)"""
    row = {h: norm_dates(v) for h, v in row.items()}
    k = (row.get('카드유형') or '').strip()
    kind = 'bond' if k.startswith('채권') else ('unlisted' if k.startswith('비상장') else 'pref')
    c = {'title': row.get('종목명', ''), 'grade': row.get('신용등급', ''), 'holders': row.get('보유고객', ''),
         'issue_mat': row.get('발행일 / 만기일', ''), 'coupon': _pct_value(row.get('표면 이율', '')),
         'ytm': _pct_value(row.get('만기 이율', '')), 'dividend': _pct_value(row.get('배당이율', '')),
         'conv_ratio': row.get('전환비율', ''), 'price': row.get('행사가액', ''),
         'xb': row.get('권리청구 시작일', ''), 'xe': row.get('권리청구 종료일', ''), 'refix': row.get('Refixing 한도', ''),
         'put_start': row.get('조기상환 시작일', ''), 'put_startR': row.get('조기상환 시작일(오른쪽)', ''),
         'put_mid': row.get('조기상환 ~', ''), 'put_end': row.get('조기상환 종료일', ''),
         'put_endR': row.get('조기상환 종료일(오른쪽)', ''), 'call_ratio': row.get('CALL 비율', ''),
         'call_start': row.get('CALL 시작일', ''), 'call_startR': row.get('CALL 시작일(오른쪽)', ''),
         'call_mid': row.get('CALL ~', ''), 'call_end': row.get('CALL 종료일', ''),
         'call_endR': row.get('CALL 종료일(오른쪽)', ''), 'manager': row.get('주간사/소싱&실무자', ''),
         'note': row.get('특이사항/보유비율', ''), 'right_memo': row.get('오른쪽 메모', '')}
    if kind == 'unlisted':
        c['manager'] = '\n'.join(x for x in (c['manager'], c['note']) if x)
    c['call_none'] = kind == 'bond' and not any(c.get(x) for x in ('call_start', 'call_mid', 'call_end'))
    started = re.match(r'(\d{4})[.\-](\d{2})[.\-](\d{2})', str(c['xb']))
    c['convertible'] = bool(started) and (not base_date or '-'.join(started.groups()) <= base_date)
    return kind, c


# ──────────────────────────────────────────────────────────────
# 엑셀 쓰기
# ──────────────────────────────────────────────────────────────
class _Writer:
    def __init__(self, template, title):
        self.wb = openpyxl.load_workbook(template)
        self.proto = self.wb['proto']
        self.ws = self.wb.create_sheet(title)
        for k, d in self.proto.column_dimensions.items():
            if d.width:
                self.ws.column_dimensions[k].width = d.width
        self.ws.sheet_properties.pageSetUpPr = copy.copy(self.proto.sheet_properties.pageSetUpPr)
        self.ws.page_setup.orientation = self.proto.page_setup.orientation or 'portrait'
        self.ws.page_setup.paperSize = self.ws.PAPERSIZE_A4
        self.ws.page_setup.fitToWidth = 1
        self.ws.page_setup.fitToHeight = 0
        self.ws.print_options.horizontalCentered = True
        self.row = 1

    def copy_rows(self, src_top, n, dst_top, merges=True, labels=True):
        for i in range(n):
            sr, dr = src_top + i, dst_top + i
            h = self.proto.row_dimensions[sr].height
            if h:
                self.ws.row_dimensions[dr].height = h
            for c in range(1, 13):
                a = self.proto.cell(sr, c)
                b = self.ws.cell(dr, c)
                b._style = copy.copy(a._style)
                if labels and c in (2, 3) and a.value is not None:
                    b.value = a.value
        if merges:
            for m in self.proto.merged_cells.ranges:
                if src_top <= m.min_row and m.max_row < src_top + n:
                    off = dst_top - src_top
                    self.ws.merge_cells(start_row=m.min_row + off, start_column=m.min_col,
                                        end_row=m.max_row + off, end_column=m.max_col)

    def put(self, r, c, val):
        cell = self.ws.cell(r, c)
        if isinstance(cell, openpyxl.cell.cell.MergedCell):
            return False
        if val is None or val == '':
            return True
        cell.value = val
        return True

    def put_lr(self, r, c, left, right):
        """왼쪽(기간)·오른쪽(지급일). 오른쪽 칸이 병합돼 있으면 한 칸에 이어 쓴다."""
        if not self.put(r, c + 1, right):
            left = f"{left}{right}" if right else left
        self.put(r, c, left)

    def unmerge_card(self, r1, r2, c):
        for m in list(self.ws.merged_cells.ranges):
            if m.min_col >= c and m.max_col <= c + 1 and m.min_row >= r1 and m.max_row <= r2:
                self.ws.unmerge_cells(str(m))

    def _height(self, top, off, texts, base, per_line=11.5, cap=400):
        lines = max([len(str(t).split('\n')) + sum(len(x) // 30 for x in str(t).split('\n')) for t in texts if t] or [0])
        if lines:
            self.ws.row_dimensions[top + off].height = min(cap, max(base or 13.5, lines * per_line + 6))

    # --- 머리말 + 청구현황
    def header(self, base_date, claims):
        self.copy_rows(1, 2, 1)
        self.ws['B1'] = f"<보유 채권 및 신주인수권증권 권리현황>                {dot(base_date)} 기준"
        n_bands = max(1, math.ceil(len(claims) / 4))
        top = 3
        for b in range(n_bands):
            src = 3 if b == 0 else 8
            self.copy_rows(src, 5, top + b * 5, merges=False, labels=False)
            for c in CARD_COLS:
                for i in range(5):
                    self.ws.merge_cells(start_row=top + b * 5 + i, start_column=c, end_row=top + b * 5 + i, end_column=c + 1)
            band = claims[b * 4:(b + 1) * 4]
            for k, cl in enumerate(band):
                c = CARD_COLS[k]
                for i, key in enumerate(('종목·구분', '신용등급', '보유고객', '금리', '예정일')):
                    self.put(top + b * 5 + i, c, norm_dates(cl.get(key, '')))
            self._height(top + b * 5, 2, [cl.get('보유고객') for cl in band], 40)
        end = top + n_bands * 5 - 1
        self.ws.cell(3, 2)._style = copy.copy(self.proto.cell(3, 2)._style)
        self.ws.cell(3, 2).value = self.proto.cell(3, 2).value
        for rr in range(3, end + 1):
            for cc in (2, 3):
                if (rr, cc) != (3, 2):
                    self.ws.cell(rr, cc)._style = copy.copy(self.proto.cell(min(rr, 17), cc)._style)
        self.ws.merge_cells(start_row=3, start_column=2, end_row=end, end_column=3)
        self.row = end + 1

    # --- 채권 카드 띠
    def bond_band(self, cards):
        top = self.row
        self.copy_rows(P_BOND[0], P_BOND[1], top)
        for k, c in enumerate(cards):
            col = CARD_COLS[k]
            fill = GREEN if c.get('convertible') else YELLOW
            for off in (0, 1):
                self.ws.cell(top + off, col).fill = PatternFill('solid', fgColor=fill)
            if not c.get('convertible'):
                self.ws.cell(top + 6, col).fill = PatternFill(fill_type=None)
            if c.get('call_none'):
                self.unmerge_card(top + 13, top + 16, col)
                self.ws.merge_cells(start_row=top + 13, start_column=col, end_row=top + 16, end_column=col + 1)
            for off, key in enumerate(BOND_KEYS):
                if key in ('put_start', 'put_end', 'call_start', 'call_end'):
                    self.put_lr(top + off, col, c.get(key, ''), c.get(key + 'R', ''))
                else:
                    self.put(top + off, col, c.get(key, ''))
        self._height(top, 2, [c.get('holders') for c in cards], 40)
        self._height(top, 18, [c.get('note') for c in cards], 39.75)
        self.row = top + P_BOND[1]

    def pref_band(self, cards):
        top = self.row
        self.copy_rows(P_PREF[0], P_PREF[1], top)
        for k, c in enumerate(cards):
            col = CARD_COLS[k]
            for off, key in enumerate(PREF_KEYS):
                if key in ('put_start', 'put_end', 'call_start', 'call_end'):
                    self.put_lr(top + off, col, c.get(key, ''), c.get(key + 'R', ''))
                else:
                    self.put(top + off, col, c.get(key, ''))
            if c.get('right_memo') and k == 3:
                self.put(top + 2, 12, c['right_memo'])
        self._height(top, 2, [c.get('holders') for c in cards], 40)
        self.row = top + P_PREF[1]

    def unlisted_band(self, cards):
        top = self.row
        self.copy_rows(P_UNLISTED[0], P_UNLISTED[1], top)
        for k, c in enumerate(cards):
            col = CARD_COLS[k]
            for off, key in enumerate(UNLISTED_KEYS):
                self.put(top + off, col, c.get(key, ''))
            if c.get('right_memo') and k == 3:
                self.put(top + 1, 12, c['right_memo'])
        self._height(top, 1, [c.get('holders') for c in cards], 60)
        self._height(top, 2, [c.get('manager') for c in cards], 20)
        self.row = top + P_UNLISTED[1]

    def save(self, path):
        self.ws.print_area = f"B1:K{self.row - 1}"
        self.wb.remove(self.proto)
        self.wb.save(path)


def build_report(path, base_date, bond_cards, claims=(), others=(), template=TEMPLATE):
    """bond_cards: bond_card() 결과 목록(순서대로), claims: 청구현황 dict 목록, others: '권리현황_기타' 줄 목록."""
    w = _Writer(template, f"권리현황 {base_date.replace('-', '')}")
    w.header(base_date, list(claims))
    for i in range(0, len(bond_cards), 4):
        w.bond_band(bond_cards[i:i + 4])
    groups = {'bond': [], 'pref': [], 'unlisted': []}
    for row in others:
        kind, c = other_card(row, base_date)
        groups[kind].append(c)
    for i in range(0, len(groups['bond']), 4):
        w.bond_band(groups['bond'][i:i + 4])
    for i in range(0, len(groups['pref']), 4):
        w.pref_band(groups['pref'][i:i + 4])
    for i in range(0, len(groups['unlisted']), 4):
        w.unlisted_band(groups['unlisted'][i:i + 4])
    w.save(path)
    return {'bond': len(bond_cards), 'other_bond': len(groups['bond']), 'pref': len(groups['pref']),
            'unlisted': len(groups['unlisted']), 'claims': len(claims)}
