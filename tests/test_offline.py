"""
오프라인 전체 흐름 테스트 (네트워크·구글 시트 없이).
실행:  python tests/test_offline.py     (또는 pytest tests/)

확인하는 것
  - main.py: 종목코드 기준 쓰기(실행 중 행 삭제·추가에도 밀리지 않음), 임시코드 ISIN 조회,
             공시 회차 검증, 빈값 보존, 수동 열(P·X·Z·AB~AD) 보존, Y열 자동점검, 풋콜스케줄 유지
  - update_holdings.py: 지정 칸만 쓰기, 종료/중복/ISIN변경/신규 처리, 대량 삭제 안전장치
"""
import asyncio
import contextlib
import io
import json
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.dirname(HERE))
os.environ.setdefault('SEIBRO_KEY', 'test')
os.environ.setdefault('DART_API_KEY', 'test')
os.environ.setdefault('GCP_SERVICE_ACCOUNT_KEY', '{}')

import pandas as pd  # noqa: E402
import main as M  # noqa: E402
import hedge as hedge_mod  # noqa: E402
import update_holdings as U  # noqa: E402
from fake_sheets import FakeWorksheet, FakeSpreadsheet  # noqa: E402
from fake_network import World  # noqa: E402

M.time.sleep = lambda *_: None
U.time.sleep = lambda *_: None


async def _nosleep(*_):
    return None


M.asyncio.sleep = _nosleep

HEADER = ['종목명', '예탁원종목코드', '회차', '종류', '발행일', '만기일', 'Coupon', 'YTM', '행사가액',
          '리픽싱플로어', '권리청구시작', '권리청구종료', 'PUT시작', 'PUT종료', 'PUT상환지급', 'YTP',
          'CALL비율', 'CALL시작', 'CALL종료', 'YTC', '발행사 주식코드', '교환대상 회사명', '교환대상 주식코드',
          'CALL 비율(수동)', '', '', '최근업데이트', '취득가(억원)', '시가평가액(억원)', '수익률(%)']


def row(**kw):
    r = [''] * 30
    keys = {'name': 0, 'isin': 1, 'hosu': 2, 'type': 3, 'issu': 4, 'xpir': 5, 'coupon': 6, 'ytm': 7,
            'price': 8, 'floor': 9, 'xb': 10, 'xe': 11, 'pb': 12, 'pe': 13, 'pp': 14, 'ytp': 15,
            'cr': 16, 'cb': 17, 'ce': 18, 'ytc': 19, 'u': 20, 'v': 21, 'w': 22, 'x': 23, 'y': 24, 'z': 25,
            'aa': 26, 'ab': 27, 'ac': 28, 'ad': 29}
    for k, v in kw.items():
        r[keys[k]] = v
    return r


def base_spec(isin, name, hosu, corp, stock, **kw):
    s = dict(isin=isin, name=name, hosu=str(hosu), type='CB', issu='2025-04-18', xpir='2030-04-18',
             coupon='0.0', ytm='3.0', price='7,000', floor='4,900', xb='2026-04-18', xe='2030-03-18',
             puts=[('2026-09-18', '2026-10-18', '2026-10-18', '103.0301'),
                   ('2027-01-18', '2027-02-18', '2027-04-18', '104.0604')],
             calls=[('2026-04-18', '2026-05-18', '2026-05-18', '103.0301')], call_ratio='30',
             corp_code=corp, stock_code=stock)
    s.update(kw)
    return s


def run_main(ws, world, during=None):
    M.NET_STATS.update({'seibro_ok': 0, 'seibro_fail': 0, 'dart_ok': 0, 'dart_fail': 0})
    M.DART_CORP_DICT.clear()
    M.DART_CORP_NAME_DICT.clear()
    M.http_get_retry = world.http_get_retry(M.NET_STATS)
    M._save_corp_cache = lambda: None
    sh = FakeSpreadsheet(ws)

    def connect():
        M.sh, M.worksheet = sh, ws
    M.connect_sheets = connect
    orig = M.get_mezzanine_data
    count = {'n': 0}

    def wrapped(isin, existing):
        count['n'] += 1
        if during:
            during(count['n'], ws)
        return orig(isin, existing)
    M.get_mezzanine_data = wrapped
    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out):
            asyncio.run(M.main())
    finally:
        M.get_mezzanine_data = orig
    return sh, out.getvalue()


def find(ws, isin):
    return [r for r in ws.get_all_values() if len(r) > 1 and r[1] == isin]


# ─────────────────────────────────────────────────────────────
def build_main_case():
    tmp_base = 'KR6123451B1'
    tmp_isin = tmp_base + 'Z'
    canon = M.canonical_isin(tmp_isin)
    specs = [
        base_spec('KR6111111A11', '가나전자', 3, '00000001', '111110'),
        base_spec(canon, '임시코드제약', 16, '00000002', '123450', issu='2025-08-14', xpir='2030-08-14',
                  xb='2026-08-14', xe='2030-07-14'),
        base_spec('KR6234561C43', '오염전자', 6, '00000003', '234560'),
        base_spec('KR6222221B22', '다른회차', 3, '00000004', '222220', doc_hosu='4'),     # 다른 회차 공시만
        base_spec('KR6333331C33', '실패전자', 2, '00000005', '333330', seibro_fail=True),
        base_spec('KR6444441D44', '본문실패', 5, '00000006', '444440', doc_fail=True),
        base_spec('KR6555551E55', '교환홀딩스', 1, '00000007', '555550', type='EB',
                  target_code='005930', target_name='삼성전자'),
        base_spec('KR6666661F66', '중복산업', 7, '00000008', '666660'),
        base_spec('KR6777771G77', '수동콜', 2, '00000009', '777770'),
        base_spec('KR6999991J99', '보유참고', 4, '00000010', '999990', seibro_fail=True),   # SEIBRO 없음 → 보유내역
        # SEIBRO는 최초가(10,000) 그대로인데, 시가하락 리픽싱(8,000) 뒤 5:1 주식병합(40,000) 공시가 있음
        base_spec('KR6121212K12', '리픽싱전자', 9, '00000011', '121210', price='10,000', floor='7,000',
                  adjust=[('2025-10-20', '10,000', '8,000', '시가하락에 따른 전환가액의 조정', '2025-10-18'),
                          ('2026-03-02', '8,000', '40,000', '주식병합에 따른 전환가액 조정', '2026-03-02')]),
        # 무상증자로 낮아진 플로어(시트 9,178)인데 이번엔 조정·자본변동 공시 목록이 비어 옴
        # (SEIBRO 행사가 10,797 ≠ 최초가 15,552 → 근거 공시가 빠진 실행) → 기존 플로어 유지
        base_spec('KR6141414M14', '병합기어', 6, '00000013', '141410', price='15,552', seibro_price='10,797',
                  floor='13,220', issu='2025-10-24'),
        # 5:1 액면병합(효력 2026-08-25) 뒤에도 SEIBRO 행사가가 최초가 1,911 그대로 → 공시 비율로 9,555, 플로어 8,122
        base_spec('KR6191919S19', '병합전자', 2, '00000018', '191910', price='1,911', floor='1,625', issu='2026-04-14'),
        # 교환사채: 발행사의 액면분할은 교환가액과 무관(교환대상이 다른 회사) → 그대로
        base_spec('KR6202020T20', '분할홀딩스', 1, '00000019', '202020', type='EB', price='3,793', floor='',
                  issu='2026-01-27', target_code='025550', target_name='한국선재'),
        # 정보가 다 있는 실행(행사가=최초가, 조정 공시 없음): 시트 플로어가 달라도 공시 값으로 고친다
        base_spec('KR6181818R18', '정상기어', 2, '00000017', '181810', price='10,000', floor='7,000'),
        # SEIBRO가 행사가를 빈 값으로 줌: 무상증자 공시가 보이면 시트 행사가로 플로어 계산, 안 보이면 기존 플로어 유지
        base_spec('KR6151515N15', '빈값기어', 6, '00000014', '151510', price='15,552', floor='13,220',
                  issu='2025-10-24', no_xrc_price=True),
        base_spec('KR6161616P16', '빈값기어둘', 6, '00000015', '161610', price='15,552', floor='13,220',
                  issu='2025-10-24', no_xrc_price=True),
        # 발행사 공시 목록 조회 자체가 실패(SEIBRO 행사가는 정상) → 기존 플로어 유지
        base_spec('KR6171717Q17', '목록실패기어', 6, '00000016', '171710', price='15,552', seibro_price='10,797',
                  floor='13,220', issu='2025-10-24', adj_list_fail=True),
        # 비상장 발행사 EB: 발행결정 공시 없음 → manual_terms.json
        base_spec('KR6131313L13', '비상장홀딩스', 1, '00000012', '', type='EB', no_doc=True,
                  target_code='005930', target_name='삼성전자'),
    ]
    merge_doc = ("주식병합 결정 1. 주식병합 내용 구분 병합전 병합후 1주당 가액 (원) 100 500 발행주식총수 보통주식(주) "
                 "17,968,911 3,593,782 2. 주식병합 일정 신주의 효력발생일 2026-08-25 4. 이사회결의일 2026-06-29")
    split_doc = ("주식분할 결정 1. 주식분할 내용 구분 분할 전 분할 후 1주당 가액(원) 1,000 100 2. 주식분할 일정 "
                 "신주의 효력발생일 2026-02-24 4. 이사회결의일(결정일) 2025-12-26")
    world = World(specs, capital={'00000014': [{'report_nm': '권리락(무상증자)', 'rcept_dt': '20260731'}],
                                  '00000018': [{'report_nm': '주식병합결정', 'rcept_dt': '20260629', 'text': merge_doc}],
                                  '00000019': [{'report_nm': '주식분할결정', 'rcept_dt': '20251226', 'text': split_doc}]})
    # 보유내역 참고 파일 (SEIBRO가 기본정보를 안 주는 종목의 대체값)
    hd = tempfile.mkdtemp()
    # 펀드 전체 보유내역 형식(자산·종류 열): 채권 + 주식·차입매도·주식선물 + 현금(무시)
    pd.DataFrame([
        {'일자': '2026-12-08', '자산': '채권', '종류': '사모회사채', '종목코드': 'KR6999991J99',
         '종목명': '보유참고4CB(콜100%)', '수량': 1e9, '취득가': 1e9, '발행일자': '2025-04-18', '상환일자': '2030-04-18'},
        {'일자': '2026-12-08', '자산': '채권', '종류': '사모회사채', '종목코드': 'KR6121212K12',
         '종목명': '리픽싱전자9CB', '수량': 9e8, '취득가': 9e8},
        {'일자': '2026-12-08', '자산': '주식', '종류': '등록주식', '구분': '차입', '포지션구분': '차입',
         '종목코드': '121210', '종목명': '리픽싱전자', '수량': -10000, '취득가': -4.2e8, '평가액': -4e8,
         '행사가격/종가': 40000, '발행기관명': '리픽싱전자'},
        {'일자': '2026-12-08', '자산': '주식', '종류': '전환신주', '종목코드': '121210', '종목명': '리픽싱전자9전환(보)',
         '수량': 5000, '취득가': 2e8, '평가액': 2e8, '행사가격/종가': 40000, '발행기관명': '리픽싱전자'},
        {'일자': '2026-12-08', '자산': '파생', '종류': '개별주식선물', '구분': '매도', '종목코드': 'KR4AFP710003',
         '종목명': '리픽싱전자   F 202701 (  10)', '수량': -100, '취득가': -4e7, '평가액': -4e7, '행사가격/종가': 40100},
        {'일자': '2026-12-08', '자산': '현금', '종류': 'REPO매입', '종목코드': 'KR6064311G49',
         '종목명': '한국남부발전84-1', '수량': 1e10, '취득가': 9e9},
    ]).to_excel(os.path.join(hd, '261208_보유메자닌.xlsx'), index=False)
    M.HOLDINGS_DIR = hd
    mt = os.path.join(hd, 'manual_terms.json')
    with open(mt, 'w', encoding='utf-8') as fp:
        json.dump({'KR6131313L13': {
            'corp_name': '새이름홀딩스', 'xrc_begin': '2026-02-26', 'xrc_end': '2030-12-26', 'coupon': '0', 'ytm': '0',
            'no_refix': True, 'call': '-',
            'put_schedule': [{'chasu': 1, 'from_date': '2025-11-27', 'to_date': '2025-12-29', 'pay_date': '2026-01-26',
                              'rate': '100'},
                             {'chasu': 2, 'from_date': '2027-11-27', 'to_date': '2027-12-28', 'pay_date': '2028-01-26',
                              'rate': '100'}]}}, fp, ensure_ascii=False)
    M.MANUAL_TERMS_FILE = mt
    M.ADJ_CACHE_FILE = os.path.join(hd, 'adjust_cache.json')
    values = [HEADER,
              row(name='가나전자', isin='KR6111111A11', hosu='3', type='CB', floor='7,000', ytp='5.5',
                  z='메모', ab='10', ac='9.5', ad='-5'),
              row(name='임시코드제약16CB(콜 44.56%)', isin=tmp_isin, ab='87.76'),
              row(name='합계'),     # 비KR 행 (건드리면 안 됨)
              row(name='오염전자', isin='KR6234561C43', hosu='3', type='CB', issu='2026-03-20',
                  xpir='2031-03-20', v='남의교환대상', w='999990', ab='10.7'),
              row(name='다른회차', isin='KR6222221B22', hosu='3', type='CB', pb='2027-01-01', pe='2027-02-01',
                  pp='2027-03-01', ytm='4.0', ab='5'),
              row(name='실패전자', isin='KR6333331C33', hosu='2', type='CB', issu='2024-01-01',
                  xpir='2029-01-01', ab='3'),
              row(name='본문실패', isin='KR6444441D44', hosu='5', type='CB', pb='2026-12-01', pe='2026-12-31',
                  pp='2027-01-15', cr='20', cb='2026-06-01', ce='2027-06-01', ab='4'),
              row(name='교환홀딩스', isin='KR6555551E55', ab='6'),
              row(name='중복산업', isin='KR6666661F66', ab='2'),
              row(name='중복산업', isin='KR6666661F66', ab='2'),
              row(name='수동콜', isin='KR6777771G77', x='50', ab='1'),
              row(name='보유참고', isin='KR6999991J99', hosu='3', type='EB', issu='2025-11-19',
                  xpir='2030-11-19', v='남의교환대상', w='251270', ab='4'),
              row(name='구리픽싱전자', isin='KR6121212K12', u='121210', ab='3'),     # 사명 변경 전 이름
              row(name='비상장홀딩스', isin='KR6131313L13', ab='3'),
              row(name='병합기어', isin='KR6141414M14', hosu='6', type='CB', price='10,797', floor='9,178', ab='2'),
              row(name='빈값기어', isin='KR6151515N15', hosu='6', type='CB', price='10,797', floor='13,220', ab='2'),
              row(name='빈값기어둘', isin='KR6161616P16', hosu='6', type='CB', price='10,797', floor='9,178', ab='2'),
              row(name='목록실패기어', isin='KR6171717Q17', hosu='6', type='CB', price='9,999', floor='9,178', ab='2'),
              row(name='정상기어', isin='KR6181818R18', hosu='2', type='CB', price='10,000', floor='6,500', ab='2'),
              row(name='병합전자', isin='KR6191919S19', hosu='2', type='CB', price='1,911', floor='1,625', ab='2'),
              row(name='분할홀딩스', isin='KR6202020T20', hosu='1', type='EB', price='3,793', floor='3,793', ab='2'),
              ]
    ws = FakeWorksheet('포트폴리오', values, rows=200, cols=30)
    return ws, world, tmp_isin


def test_main_full_flow():
    ws, world, tmp_isin = build_main_case()
    # 기존 풋콜스케줄 (본문실패 종목은 유지돼야 함)
    sched = FakeWorksheet('풋콜스케줄', [M.SCHEDULE_HEADERS,
                                         ['KR6444441D44', '본문실패', '풋옵션', '1차', '2026-12-01', '2026-12-31',
                                          '2027-01-15', '101%', ''],
                                         ['KR9999999Z99', '없어진종목', '만기', '', '2028-01-01', '', '', '', '']],
                          rows=50, cols=10)

    # 실행 중(3번째 종목 처리 때) 다른 워크플로가 '가나전자' 위에 행을 끼우고 '합계' 행을 지운 상황
    def during(n, w):
        if n == 3:
            w.grid.insert(1, row(name='새로추가', isin='KR6888881H88', ab='1'))
            idx = [i for i, r in enumerate(w.grid) if r[0] == '합계'][0]
            del w.grid[idx]
            w.grid.append([''] * w.col_count)

    sh, log = None, None
    orig_ss = FakeSpreadsheet.__init__

    def ss_init(self, portfolio):
        orig_ss(self, portfolio)
        self.sheets.append(sched)
    FakeSpreadsheet.__init__ = ss_init
    try:
        sh, log = run_main(ws, world, during=during)
    finally:
        FakeSpreadsheet.__init__ = orig_ss

    g = find(ws, 'KR6111111A11')[0]
    assert g[2] == '3' and g[4] == '2025-04-18' and g[5] == '2030-04-18', g
    assert g[9] == '4,900', f"플로어 갱신 안 됨: {g[9]}"
    assert g[12] == '2027-01-18' and g[14] == '2027-04-18', g[12:15]   # 지난 1차 다음의 2차
    assert g[15] == '5.5' and g[25] == '메모' and g[27] == '10' and g[28] == '9.5', "수동 칸(P/Z/AB/AC)이 바뀜"
    assert g[26] == M.TODAY

    c = find(ws, tmp_isin)[0]
    assert c[2] == '16' and c[4] == '2025-08-14', f"임시코드 조회 실패: {c[:6]}"
    assert c[27] == '87.76'

    d = find(ws, 'KR6234561C43')[0]
    assert d[2] == '6' and d[4] == '2025-04-18' and d[5] == '2030-04-18', f"오염값 교정 실패: {d[:6]}"
    assert d[21] == '' and d[22] == '', "CB인데 교환대상 남음"

    p = find(ws, 'KR6222221B22')[0]
    assert p[12] == '2027-01-01' and p[7] == '4.0', "회차 불일치인데 공시값으로 덮어씀"
    assert '회차' in p[24], p[24]

    f = find(ws, 'KR6333331C33')[0]
    assert f[2] == '2' and f[4] == '2024-01-01', "SEIBRO 실패 시 기존값 유지 안 됨"
    assert 'SEIBRO' in f[24]

    h = find(ws, 'KR6999991J99')[0]
    assert (h[2], h[3], h[4], h[5]) == ('4', 'CB', '2025-04-18', '2030-04-18'), f"보유내역 대체 실패: {h[2:6]}"
    assert h[21] == '' and h[22] == '', "CB인데 교환대상 남음"
    assert h[12] == '2027-01-18', f"보유내역 날짜로 공시를 못 찾음: {h[12:15]}"
    assert '보유내역' in h[24], h[24]

    b = find(ws, 'KR6444441D44')[0]
    assert b[12] == '2026-12-01' and b[16] == '20', f"본문 실패인데 PUT/CALL 지워짐: {b[12:19]}"

    e = find(ws, 'KR6555551E55')[0]
    assert e[3] == 'EB' and e[21] == '삼성전자' and e[22] == '005930', e[20:23]

    dups = find(ws, 'KR6666661F66')
    assert len(dups) == 2 and all('중복' in r[24] for r in dups)

    m = find(ws, 'KR6777771G77')[0]
    assert m[16] == '50', f"X열 수동 CALL 비율 미적용: {m[16]}"

    new = find(ws, 'KR6888881H88')[0]
    assert new[2] == '' and new[27] == '1', "실행 중 추가된 행을 건드림"
    assert not any(r[0] == '합계' for r in ws.get_all_values())
    assert ws.get_all_values()[0][23:25] == ['CALL 비율(수동)', '자동점검']

    a = find(ws, 'KR6121212K12')[0]
    assert (a[8], a[9]) == ('40,000', '35,000'), f"가액조정 공시 반영 실패: 행사가 {a[8]} 플로어 {a[9]}"
    assert '미갱신' in a[24] and '자본변동 추정' not in a[24], a[24]

    u = find(ws, 'KR6131313L13')[0]
    assert u[0] == '새이름홀딩스' and (u[12], u[13], u[14]) == ('2027-11-27', '2027-12-28', '2028-01-26'), u[:15]
    assert u[16] == '-' and u[9] == u[8] and u[7] == '0', u[7:19]
    assert 'manual_terms' in u[24] and '공시 못 찾음' not in u[24], u[24]

    gm = find(ws, 'KR6141414M14')[0]
    assert gm[9] == '9,178', f"조정 공시 목록이 비어 왔는데 플로어가 되돌아감: {gm[8]} / {gm[9]}"
    e1 = find(ws, 'KR6151515N15')[0]
    assert (e1[8], e1[9]) == ('10,797', '9,178'), f"SEIBRO 행사가 빈 값 + 무상증자: {e1[8]} / {e1[9]}"
    e2 = find(ws, 'KR6161616P16')[0]
    assert (e2[8], e2[9]) == ('10,797', '9,178'), f"SEIBRO 행사가 빈 값인데 플로어가 되돌아감: {e2[8]} / {e2[9]}"
    e3 = find(ws, 'KR6171717Q17')[0]
    assert (e3[8], e3[9]) == ('9,999', '9,178'), f"공시 목록 조회 실패인데 시트 값이 바뀜: {e3[8]} / {e3[9]}"
    assert '목록 조회 실패' in e3[24] and '기존 플로어 9,178' in e3[24] and '행사가 9,999' in e3[24], e3[24]
    mg = find(ws, 'KR6191919S19')[0]
    # 플로어 = 조정된 최초가 9,555 × 85% = 8,121.75 → 원단위 절상 8,122 (공시 플로어 1,625×5가 아님)
    assert (mg[8], mg[9]) == ('9,555', '8,122'), f"병합 뒤 SEIBRO 최초가 그대로인데 공시 비율로 안 고침: {mg[8]} / {mg[9]}"
    assert '반영 전 값' in mg[24] and '9,555' in mg[24], mg[24]
    eb = find(ws, 'KR6202020T20')[0]
    assert eb[8] == '3,793', f"교환사채에 발행사 액면분할을 반영함: {eb[8]}"
    ok = find(ws, 'KR6181818R18')[0]
    assert (ok[8], ok[9]) == ('10,000', '7,000'), f"정보가 다 있는데 공시 플로어로 안 고침: {ok[8]} / {ok[9]}"
    assert '유지' not in ok[24], ok[24]

    s_rows = sched.get_all_values()[1:]
    assert any(r[0] == 'KR6131313L13' and r[2] == '풋옵션' for r in s_rows), "수동 PUT 일정이 풋콜스케줄에 없음"

    # 별칭사전: 알려진 사명변경 + 주식코드 같은데 이름이 바뀐 행
    al = [r[:2] for r in sh.worksheet('별칭사전').get_all_values()[1:]]
    assert ['탑코', '엔키홀딩스'] in al and ['구리픽싱전자', '리픽싱전자'] in al, al
    assert '엔키홀딩스' in M.name_variants('탑코') and '구리픽싱전자' in M.name_variants('리픽싱전자')
    # 주식·헤지현황: 차입매도 1만주 + 선물 100계약×10 / 전환가능 9억÷40,000 = 22,500주, 전환신주 5,000주
    hv = sh.worksheet('주식·헤지현황').get_all_values()
    hr = next(r for r in hv[1:] if r[1] == '121210')
    assert (hr[5], hr[7], hr[8], hr[9]) == ('22500', '5000', '10000', '1000'), hr
    assert hr[11] == str(round(11000 / 27500 * 100, 1)) and '2027-01물 100계약(매도)' in hr[17], hr
    assert not any(r[1] == '' and r[2] == '한국남부발전84-1' for r in hv), "현금·REPO 줄이 헤지 탭에 들어감"


    kept = [r for r in s_rows if r[0] == 'KR6444441D44']
    assert kept and kept[0][3] == '1차' and kept[0][7] == '101%', "본문 실패 종목의 기존 일정이 사라짐"
    assert not any(r[0] == 'KR9999999Z99' for r in s_rows), "시트에 없는 종목 일정이 남음"
    put_rows = [r for r in s_rows if r[0] == 'KR6111111A11' and r[2] == '풋옵션']
    assert len(put_rows) == 2, put_rows
    print("  ✓ main.py 전체 흐름")


def test_main_network_down():
    ws, world, _ = build_main_case()
    before = [r[:] for r in ws.grid]

    def down(net_stats):
        def f(url, params=None, timeout=15, kind='generic'):
            net_stats['seibro_fail' if 'seibro' in url else 'dart_fail'] += 1
            return None
        return f
    world.http_get_retry = down
    M._load_corp_cache = lambda: False
    try:
        run_main(ws, world)
        raise AssertionError("네트워크 전면 실패인데 중단되지 않음")
    except SystemExit:
        pass
    changed = [(i, j) for i, r in enumerate(ws.grid) for j, v in enumerate(r)
               if v != before[i][j] and i > 0]
    assert not changed, f"네트워크 실패인데 시트가 바뀜: {changed[:5]}"
    print("  ✓ 네트워크 전면 실패 시 시트 보호")


def test_helpers():
    # 체크디지트(공개 ISIN으로 검증): 애플 US0378331005, 삼성전자 보통주 KR7005930003
    assert M.isin_check_digit('US037833100') == '5'
    assert M.isin_check_digit('KR700593000') == '3'
    assert M.canonical_isin('KR700593000Z') == 'KR7005930003'   # 끝자리 문자 → 원래 ISIN
    assert M.canonical_isin('KR6111111A11') == 'KR6111111A11'   # 정상 코드는 그대로
    assert M.doc_hosu('1. 사채의 종류 회차 10 종류 무기명식') == '10'
    assert M.doc_hosu('제 3 회 무기명식 이권부 무보증 사모 전환사채') == '3'
    assert M.doc_payment_date('16. 납입일 2025년 04월 18일') == '2025-04-18'
    texts = {'a': '사채의 종류 회차 4 납입일 2025년 04월 18일', 'b': '사채의 종류 회차 3 납입일 2025년 04월 18일'}
    c, o, st = M.choose_disclosures([('original', 'a', 'x'), ('original', 'b', 'y')], '3', '2025-04-18',
                                    texts.get)
    assert (o, st) == ('b', 'verified'), (o, st)
    _, _, st = M.choose_disclosures([('original', 'a', 'x')], '3', '2025-04-18', texts.get)
    assert st == 'mismatch'
    assert M.option_absent(['[조기상환청구권(Put Option)에 관한 사항] 해당사항 없음'], M.PUT_KWS, M.PUT_NONE_RE)
    assert not M.option_absent(['[조기상환청구권(Put Option)에 관한 사항] 1차 2026-01-01'], M.PUT_KWS,
                               M.PUT_NONE_RE)
    assert not M.option_absent([], M.PUT_KWS, M.PUT_NONE_RE)
    txt = ('12. 납입일 2025년 08월 06일 9. 사채만기일 2030년 08월 06일 [조기상환청구권(Put Option)에 관한 사항] '
           '본 사채의 사채권자는 본 사채의 발행일로부터 30개월이 되는 2028년 02월 06일 및 이후 매 3개월에 해당되는 '
           '날에 전자등록금액의 전부 또는 일부에 대하여 만기 전 조기상환을 청구할 수 있다.')
    est = M.put_dates_from_narrative(txt)
    assert len(est) == 10 and est[0]['pay_date'] == '2028-02-06' and est[-1]['pay_date'] == '2030-05-06', est
    assert est[0]['from_date'] == ''          # 청구기간 규칙이 없으면 지급일만
    est2 = M.put_dates_from_narrative(txt + ' 사채권자는 조기상환지급일의 60일 전부터 30일 전까지 청구한다.')
    assert (est2[0]['from_date'], est2[0]['to_date']) == ('2027-12-08', '2028-01-07'), est2[0]
    assert M.put_dates_from_narrative('조기상환을 청구할 수 있다') == []
    v = {i: '' for i in range(23)}
    v.update({4: '2025-01-01', 5: '2030-01-01', 12: '2027-02-01', 13: '2027-01-01', 8: '5,000', 9: '6,000'})
    errors, checks = M.check_row(v, {'basic_ok': True, 'doc_status': 'verified'})
    assert 'PUT 시작>종료' in errors and any('플로어' in c for c in checks), (errors, checks)
    # 영업일: 2027-12-26(일) → 27일(성탄절 대체공휴일) → 28일
    assert M.next_business_day(M.datetime(2027, 12, 26)).strftime('%Y-%m-%d') == '2027-12-28'
    # 가액조정 공시 파싱 (안내공시 서식 + '한도 : 상향 / 하향')
    doc = ('1. 구분 전환가액의 조정 3. 조정에 관한 사항 회차 조정전 가액(원) 조정후 가액(원) 3 10,170 9,795 '
           '4. 전환ㆍ행사ㆍ교환가능 주식수 변동 5. 조정사유 시가하락에 따른 전환가액 조정 6. 조정근거 및 방법 '
           '(F) 전환가액 한도 : 상향 10,170원 / 하향 : 8,645원 7. 조정가액 적용일 2026-10-26')
    pd_ = M.parse_adjust_doc(doc)
    assert pd_['rows'] == [['3', 10170.0, 9795.0]] and pd_['floor'] == 8645.0 and pd_['date'] == '2026-10-26', pd_
    # 할인발행(비시가) 조정 → 플로어 같은 비율, 그 뒤 공시에 적힌 한도가 우선
    evs = M.adjust_events_from_docs([
        ('r1', '2026-10-16', M.parse_adjust_doc(doc.replace('10,170 9,795', '11,858 10,170').replace(
            '시가하락에 따른 전환가액 조정', '직전 전환가액을 하회하는 전환가액으로 신규 전환사채 발행').replace(
            '(F) 전환가액 한도 : 상향 10,170원 / 하향 : 8,645원', '').replace('2026-10-26', '2026-10-16'))),
        ('r2', '2026-10-26', pd_)], '3', '13,950')
    out = M.apply_adjustments('9,795', '11,858', False, evs, [], '2026-12-11', '13,950', '2024-11-08')
    assert (out['price'], out['floor']) == ('9,795', '8,645'), out
    # SEIBRO가 조정공시보다 늦으면 공시값, 공시 뒤 병합(조정공시 없음)이면 SEIBRO 값 + 플로어도 같은 비율
    evs = [{'date': '2025-08-22', 'pre': 3528.0, 'post': 2586.0, 'reason': '시가하락', 'floor': None,
            'market': True, 'rcept_no': 'w'},
           {'date': '2026-03-23', 'pre': 2384.0, 'post': 2278.0, 'reason': '시가하락', 'floor': None,
            'market': True, 'rcept_no': 'x'}]     # 두 공시 사이 2,586→2,384는 유상증자(공시 없음)
    out = M.apply_adjustments('11,390', '2,470', False, evs, ['2026-07-22'], '2026-12-11', '3,528', '2025-01-22')
    assert (out['price'], out['floor']) == ('11,390', '11,390') and out['capital'], out
    out = M.apply_adjustments('2,384', '2,470', False, evs, [], '2026-12-11', '3,528', '2025-01-22')
    assert out['price'] == '2,278' and '미갱신' in out['notes'][0], out
    # 서술형 CALL
    c1 = ('※ 발행회사의 매도청구권(Call Option) 가. 발행회사는 본 사채의 발행일로부터 12 개월이 되는 날 (2025 년 6 월 28 일 ) '
          '부터 1 년이 되는 날 (2026 년 6 월 28 일 ) 까지 의 기간 사이의 특정일에 매도를 청구할 수 있다.')
    assert M._call_narrative(c1)[:2] == ('2025-06-28', '2026-06-28')
    c2 = ('나. 콜옵션(Call option)에 관한 사항 : 콜옵션 행사기간: (ㄱ) 개시일은 본건 사채 발행일로부터 1년이 되는 날, '
          '(ㄴ) 종료일은 본건 사채 발행일로부터 22개월이 되는 날의 일(1)영업일 전 날')
    assert M._call_narrative(c2, '2024-04-05')[:2] == ('2025-04-05', '2026-02-04')
    c3 = ('[중도상환청구권(Call Option)에 관한 사항] 본 사채의 발행일 이후 36 개월이 되는 날 (2027 년 7 월 5 일 ) 부터 '
          '만기 15 일 전일 (2029 년 6 월 19 일 ) 까지의 기간 중')
    assert M._call_narrative(c3)[:2] == ('2027-07-05', '2029-06-19')
    sched, _, ratio, _ = M._call_all('나. 매도청구권(Call Option)에 관한 사항 전자등록총액의 100% 구분 매도청구권 통지 기간 '
                                     '매도청구권 매매일 매매가액 상환율 1차 2026-12-24 까지 2027-02-01 107.7383% '
                                     '(3) 대금지급')
    assert sched and (sched[0]['from_date'], sched[0]['pay_date']) == ('2026-12-24', '2027-02-01'), sched
    # 주식·헤지: 증권사별로 나뉜 선물, EB 교환대상 연결, ISIN으로 발행사 찾기, 종료 메자닌
    recs = [
        {'자산': '주식', '종류': '등록주식', '종목코드': 32820, '종목명': '우리기술', '수량': -100, '구분': '차입',
         '취득가': -1000000, '평가액': -900000, '행사가격/종가': 9000},
        {'자산': '주식', '종류': '등록주식', '종목코드': '196170', '종목명': '알테오젠', '수량': 50},
        {'자산': '파생', '종류': '개별주식선물', '종목명': '알테오젠   F 202701 (  10)', '수량': -3},
        {'자산': '파생', '종류': '개별주식선물', '종목명': '알테오젠   F 202701 (  10)', '수량': -2},
        {'자산': '주식', '종류': '등록주식', '종목코드': '131970', '종목명': '두산테스나', '수량': 10},
        {'자산': '채권', '종목코드': 'KR6032821FBZ', '수량': 1e8},
        {'자산': '채권', '종목코드': 'KR6990001A11', '수량': 2e8},
    ]
    eq, face, _ = hedge_mod.parse_positions(recs)
    assert eq['032820']['short'] == 100 and eq['196170']['fut'] == 50
    assert eq['196170']['fut_notes'] == ['2027-01물 5계약(매도)'], eq['196170']['fut_notes']
    srows = [['우리기술', 'KR6032821FBZ', '19', 'CB', '', '', '', '', '10,000'] + [''] * 14,
             ['PS일렉', 'KR6990001A11', '5', 'EB', '', '', '', '', '100,000'] + [''] * 11 + ['', '두산테스나', '131970']]
    hr = {r[1]: r for r in hedge_mod.build_hedge_rows(
        eq, face, srows, [['2026-12-11', '우리기술12CB', 'KR6032821E11', '', '']], '2026-12-10', '2026-12-11')}
    assert hr['032820'][5] == 10000 and hr['032820'][11] == 1.0 and '우리기술12CB' in hr['032820'][16]
    assert hr['131970'][3].startswith('PS일렉 5EB') and hr['131970'][5] == 2000
    assert hr['196170'][11] == 100.0 and '보유 메자닌 없음' in hr['196170'][17]
    d = hedge_mod.diff_rows([['2026-11-08', '032820', '우리기술', '', '', '', '', '', 80, '']],
                           list(hr.values()), '2026-12-10', '2026-11-08')
    assert ['2026-12-10', '2026-11-08', '032820', '우리기술', '차입매도', 80, 100, 20] in d, d
    # 상호변경안내 본문
    doc = ('20260910 엔키AX 상호변경안내 탑코미디어/상호변경안내/(2026.09.10)상호변경안내 상호변경안내 1. 변경내용 '
           '가. 변경전 국문 주식회사 탑코미디어 영문 Topco Media Co.,Ltd. 나. 변경후 국문 주식회사 엔키에이엑스(엔키AX) '
           '영문 ANKEY AX Co.,Ltd. 2. 변경사유 기업 이미지 제고 … 상호 약명(종목명)을 아래와 같이 사용할 예정입니다. '
           '. 국문 : 엔키AX . 영문 : ANKEY AX')
    assert M.parse_rename_doc(doc) == [('탑코미디어', '엔키에이엑스'), ('엔키에이엑스', '엔키AX')], M.parse_rename_doc(doc)
    doc2 = ('DB금융스팩6호/상호변경안내/(2019.12.24)상호변경안내 1. 변경내용 가. 변경전 국문 디비금융제6호기업인수목적 '
            '주식회사 영문 DB Finance 나. 변경후 국문 주식회사 네온테크 영문 Neontech Co., Ltd. 2. 변경사유 합병')
    assert ('디비금융제6호기업인수목적', '네온테크') in M.parse_rename_doc(doc2)
    assert ('DB금융스팩6호', '디비금융제6호기업인수목적') in M.parse_rename_doc(doc2)
    # 정식명칭 ↔ 종목명: DART 기업개황 + 보유내역 표기
    saved = (list(M.ALIAS_PAIRS), list(M.NEW_ALIASES), dict(M._ADJ_CACHE), list(M.HOLD_RECORDS), M.http_get_retry)

    class _R:
        def json(self):
            return {'status': '000', 'corp_name': '주식회사 넥스트엔터테인먼트월드', 'stock_name': 'NEW'}
    M.http_get_retry = lambda *a, **k: _R()
    M.ALIAS_PAIRS.clear()
    with contextlib.redirect_stdout(io.StringIO()):
        assert M.collect_official_names(['00000099']) == 1
    assert 'NEW' in M.name_variants('넥스트엔터테인먼트월드') and '넥스트엔터테인먼트월드' in M.name_variants('new')
    M.HOLD_RECORDS[:] = [
        {'자산': '주식', '종목명': 'SK하이닉스', '발행기관명': '에스케이하이닉스'},
        {'자산': '주식', '종목명': '우리기술12전환(보)', '발행기관명': '우리기술'},
        {'자산': '채권', '종목명': '케이지모빌리티125CB', '발행기관명': 'KG모빌리티'},
        {'자산': '채권', '종목명': '한진124-1', '발행기관명': '한진'}]
    assert M.holdings_name_pairs() == 2
    assert 'KG모빌리티' in M.name_variants('케이지모빌리티') and 'SK하이닉스' in M.name_variants('에스케이하이닉스')
    M.ALIAS_PAIRS[:], M.NEW_ALIASES[:] = saved[0], saved[1]
    M._ADJ_CACHE.clear(); M._ADJ_CACHE.update(saved[2])
    M.HOLD_RECORDS[:], M.http_get_retry = saved[3], saved[4]
    print("  ✓ 헬퍼 함수")


# ─────────────────────────────────────────────────────────────
def run_holdings(ws, holdings_rows, sent):
    d = tempfile.mkdtemp()
    os.makedirs(os.path.join(d, 'holdings'))
    pd.DataFrame(holdings_rows).to_excel(os.path.join(d, 'holdings', '261208_보유메자닌.xlsx'), index=False)
    pd.DataFrame(holdings_rows[:1]).to_excel(os.path.join(d, 'holdings', '261108_보유메자닌.xlsx'), index=False)
    U.HOLDINGS_DIR = os.path.join(d, 'holdings')
    sh = FakeSpreadsheet(ws)
    U.connect = lambda: sh
    U.send_telegram = lambda m: sent.append(m) or True
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        U.main()
    return sh, out.getvalue()


def _h(isin, name, qty, acq, ev, ret):
    return {'종목코드': isin, '종목명': name, '수량': qty, '취득가': acq, '시가평가액': ev, '수익률': ret}


def test_holdings_flow():
    values = [HEADER]
    for i in range(12):
        values.append(row(name=f'종목{i}', isin=f'KR6{i:06d}A1{i % 10}', hosu='1', type='CB',
                          issu='2025-01-01', ab='5', ac='5', ad='0', aa='2026-11-08'))
    values.insert(3, row(name='합계'))
    values.append(row(name='보유없음', isin='KR6900000Z99', hosu='1', type='CB'))           # 취득가 빈칸
    values.append(row(name='임시코드전', isin='KR6123451B10', hosu='16', type='CB', issu='2025-08-14',
                      pb='2027-01-01', ab='80'))
    values.append(row(name='중복', isin='KR6000003A13', ab='5'))                            # 종목3 중복(덜 채워짐)
    values.append(row(name='전량상환', isin='KR6500000B11', hosu='2', type='CB', ab='3'))
    ws = FakeWorksheet('포트폴리오', values, rows=100, cols=30)
    before = {}
    for r in ws.get_all_values()[1:]:
        if r[1]:
            before.setdefault(r[1], r[:])
    holdings = [_h(f'KR6{i:06d}A1{i % 10}', f'종목{i}', 1e9, 1.1e9 if i == 0 else 5e8, 5e8, 1.5)
                for i in range(12)]
    holdings.append(_h('KR6123451B1Z', '임시코드제약16CB(콜 44.56%)', 8.1e9, 8.77e9, 9e9, 2.6))
    holdings.append(_h('KR6600000C11', '신규종목3CB', 1e9, 1e9, 1e9, 0))
    holdings.append(_h('KR6500000B11', '전량상환2CB', 0, 0, 0, 0))
    sent = []
    sh, log = run_holdings(ws, holdings, sent)
    rows = ws.get_all_values()
    by = {}
    for r in rows[1:]:
        by.setdefault(r[1], []).append(r)
    assert 'KR6900000Z99' not in by, "취득가 빈칸인 보유없음 행이 남음"
    assert 'KR6500000B11' not in by, "수량 0 종목이 남음"
    assert len(by['KR6000003A13']) == 1 and by['KR6000003A13'][0][2] == '1', "중복 정리 실패(채워진 행을 남겨야 함)"
    assert 'KR6123451B1Z' in by and by['KR6123451B1Z'][0][12] == '2027-01-01', "ISIN 변경 시 발행조건 보존 실패"
    assert 'KR6600000C11' in by and by['KR6600000C11'][0][27] == '10.0'
    assert any(r[0] == '합계' for r in rows), "비KR 행이 지워짐"
    g0 = by['KR6000000A10'][0]
    assert g0[27] == '11.0' and g0[26] == U.TODAY
    for isin, old in before.items():
        if isin in by and isin.startswith('KR6') and isin != 'KR6123451B1Z':
            new = by[isin][0]
            assert new[:26] == old[:26], f"{isin} 발행조건 칸이 바뀜"
    closed = sh.worksheet('종료종목').get_all_values()
    assert {r[2] for r in closed[1:]} == {'KR6900000Z99', 'KR6500000B11', 'KR6000003A13'}, closed
    hist = sh.worksheet('보유내역_변동이력').get_all_values()
    assert any(r[3] == '📈 증가' and r[2] == 'KR6000000A10' for r in hist), hist
    assert any('빠진 종목 2개' in m for m in sent), sent
    print("  ✓ update_holdings.py 전체 흐름")


def test_holdings_full_format():
    """펀드 전체 보유내역(자산·종류 열): 메자닌 채권만 포트폴리오 대상"""
    d = tempfile.mkdtemp()
    f = os.path.join(d, 'x.xlsx')
    pd.DataFrame([
        {'자산': '채권', '종류': '사모회사채', '종목코드': 'KR6000001A11', '종목명': '가나1CB', '수량': 1e9, '취득가': 1e9},
        {'자산': '채권', '종류': '공모회사채', '종목코드': 'KR6000002A11', '종목명': '한진124-1', '수량': 1e9, '취득가': 1e9},
        {'자산': '채권', '종류': '공모회사채', '종목코드': 'KR6000003A11', '종목명': '다라3CB', '수량': 1e9, '취득가': 1e9},
        {'자산': '현금', '종류': 'REPO매입', '종목코드': 'KR6000004A11', '종목명': '카드1', '수량': 1e9, '취득가': 1e9},
        {'자산': '파생', '종류': '개별주식선물', '종목코드': 'KR4AFP710003', '종목명': '알테오젠 F', '수량': -5,
         '취득가': -1e8},
        {'자산': '기타자산', '종류': '외부수익증권', '종목코드': 'KRZ501001841', '종목명': 'MMF', '수량': 1e9, '취득가': 1e9},
    ]).to_excel(f, index=False)
    with contextlib.redirect_stdout(io.StringIO()):
        h = U.parse_holdings_xlsx(f)
    assert set(h) == {'KR6000001A11', 'KR6000003A11'}, set(h)
    print("  ✓ 보유내역 전체 형식: 메자닌 채권만")


def test_holdings_safety():
    values = [HEADER] + [row(name=f'종목{i}', isin=f'KR6{i:06d}A1{i % 10}', ab='5') for i in range(20)]
    ws = FakeWorksheet('포트폴리오', values, rows=100, cols=30)
    holdings = [_h(f'KR6{i:06d}A1{i % 10}', f'종목{i}', 1e9, 5e8, 5e8, 0) for i in range(3)]
    sent = []
    run_holdings(ws, holdings, sent)
    assert len([r for r in ws.get_all_values()[1:] if r[1]]) == 20, "안전장치 무시하고 삭제함"
    assert any('종료 처리 건너뜀' in m for m in sent)
    print("  ✓ 보유내역 파일이 비정상일 때 삭제 안 함")


def test_rights_report():
    """권리현황 엑셀: 월말 발송 시점, 메모 탭 새 종목 추가, 카드 값·색, 발송 표시"""
    import shutil
    from datetime import datetime
    import openpyxl
    import rights_report as RR
    K = M.KST
    f = M.rights_report_base
    assert f(datetime(2026, 12, 31, 16, 5, tzinfo=K), '') == '2026-12-31'
    assert f(datetime(2026, 12, 31, 15, 59, tzinfo=K), '') is None
    assert f(datetime(2026, 12, 31, 18, 0, tzinfo=K), '2026-12-31') is None
    assert f(datetime(2027, 1, 3, 9, 0, tzinfo=K), '2026-11-30') == '2026-12-31'    # 말일에 못 보냄 → 따라잡기
    assert f(datetime(2027, 1, 3, 9, 0, tzinfo=K), '2026-12-31') is None
    assert f(datetime(2027, 1, 6, 9, 0, tzinfo=K), '') is None
    assert f(datetime(2027, 2, 28, 16, 0, tzinfo=K), '2027-01-31') == '2027-02-28'
    assert f(datetime(2026, 12, 11, 20, 0, tzinfo=K), '') is None

    sh = FakeSpreadsheet(FakeWorksheet('포트폴리오', [HEADER], rows=10, cols=30))
    sh.sheets.append(FakeWorksheet(RR.SHEET_MEMO, [
        RR.MEMO_HEADER,
        ['2', 'KR6111111A11', '가나전자 3CB', '', '45', '100', '', '고객갑 10억', '주간: 가증권', '비고1'],
        ['1', 'KR6999999Z99', '없어짐 1CB', '', '10', '50', '', '', '', ''],
    ], rows=5, cols=12))
    sh.sheets.append(FakeWorksheet(RR.SHEET_CLAIMS, [
        RR.CLAIMS_HEADER, ['1', '가나전자 3CB / PUT', '무등급', '고객갑', '3.0%', '2027.01.18']], rows=10, cols=8))
    oth = [''] * len(RR.OTHERS_HEADER)
    o1, o2, o3 = oth[:], oth[:], oth[:]
    o1[:5] = ['1', '우선주', '라마바 RCPS', '무등급', '고객을']
    o2[:5] = ['2', '비상장', '사아자 보통주', '', '고객병']
    o3[:5] = ['3', '채권', '차카 1CB - 5억 / 20억', '무등급', '일임']
    o3[11] = '2026. 1. 10'     # 구글시트가 날짜로 바꿔 보여주는 형식
    sh.sheets.append(FakeWorksheet(RR.SHEET_OTHERS, [RR.OTHERS_HEADER, o1, o2, o3], rows=10, cols=30))
    merged = {
        'KR6111111A11': {0: '가나전자', 2: '3', 3: 'CB', 4: '2025-04-18', 5: '2030-04-18', 6: '0.0', 7: '3.0',
                         8: '5,000', 9: '4,900', 10: '2026-04-18', 11: '2030-03-18', 12: '2027-01-18',
                         13: '2027-02-18', 14: '2027-04-18', 15: '', 16: '20', 17: '2026-04-18', 18: '2027-04-18',
                         19: '3.0', 20: '111110', 21: '', 22: ''},
        'KR6555551E55': {0: '다라', 2: '1', 3: 'EB', 4: '2026-06-01', 5: '2031-06-01', 6: '1.0', 7: '2.0',
                         8: '50,000', 9: '50,000', 10: '2027-06-01', 11: '2031-05-01', 12: '-', 13: '-', 14: '-',
                         16: '-', 21: '삼성전자', 22: '005930'},
        'KR6000001A01': {0: '일반사채', 2: '84', 3: '', 4: '2024-01-01', 5: '2027-01-01'},
    }
    results = {
        'KR6111111A11': {'refix_cycle_months': 3, 'init_price': '7,000', 'refix_pct': 0.7,
                         'issue_amount': '10000000000', 'adj_last_date': '2026-10-18',
                         'put_schedule': [{'from_date': '2027-01-18', 'to_date': '2027-02-18', 'pay_date': '2027-04-18'},
                                          {'from_date': '2027-04-18', 'to_date': '2027-05-18', 'pay_date': '2027-07-18'}],
                         'call_schedule': [{'from_date': '2026-04-18', 'to_date': '2026-04-18', 'pay_date': ''},
                                           {'from_date': '2027-04-18', 'to_date': '2027-04-18', 'pay_date': ''}]},
        'KR6555551E55': {'issue_amount': '5000000000', 'rfxg_none': True},
    }
    saved = (M.sh, M.now_kst, M.RIGHTS_FORCE, M.send_telegram_document, list(M.HOLD_RECORDS))
    out_dir = tempfile.mkdtemp()
    sent = []

    def fake_send(path, fname, caption):
        shutil.copy(path, os.path.join(out_dir, fname))
        sent.append((fname, caption))
        return True
    try:
        M.sh = sh
        M.send_telegram_document = fake_send
        M.HOLD_RECORDS[:] = [{'자산': '채권', '종목코드': 'KR6555551E55', '종목명': '다라1EB', '수량': 3e9}]
        M.RIGHTS_FORCE = False
        M.now_kst = lambda: datetime(2026, 12, 11, 20, 0, tzinfo=K)
        with contextlib.redirect_stdout(io.StringIO()):
            asyncio.run(M.maybe_send_rights_report(merged, results))
        assert not sent, "월중인데 보냄"
        M.now_kst = lambda: datetime(2026, 12, 31, 17, 0, tzinfo=K)
        log = io.StringIO()
        with contextlib.redirect_stdout(log):
            asyncio.run(M.maybe_send_rights_report(merged, results))
            asyncio.run(M.maybe_send_rights_report(merged, results))     # 같은 날 두 번째 → 안 보냄
        assert len(sent) == 1 and sent[0][0] == '12월말_채권권리현황.xlsx', sent
        assert '고객갑' not in log.getvalue() and '가나전자' not in log.getvalue(), "로그에 종목·고객이 찍힘"
        mv = sh.worksheet(RR.SHEET_MEMO).get_all_values()
        assert mv[0][11] == '마지막 자동발송' and mv[1][11] == '2026-12-31', [r[11:] for r in mv[:2]]
        new = [r for r in mv if len(r) > 1 and r[1] == 'KR6555551E55']
        assert new and new[0][0] == '3' and new[0][2] == '다라 1EB' and new[0][5] == '50' and new[0][7] == '', new
        assert not any(len(r) > 1 and r[1] == 'KR6000001A01' for r in mv), "일반사채가 메모에 들어감"

        wb = openpyxl.load_workbook(os.path.join(out_dir, sent[0][0]))
        assert wb.sheetnames == ['권리현황 20261231'], wb.sheetnames
        ws = wb.active
        assert '2026.12.31 기준' in ws['B1'].value
        assert ws['D3'].value == '가나전자 3CB / PUT' and ws['D6'].value == '3.0%'
        top = 8      # 머리말 2행 + 청구현황 1띠(5행)
        assert ws.cell(top, 4).value == '가나전자 3CB - 45억 / 100억', ws.cell(top, 4).value
        assert ws.cell(top, 6).value == '다라 1EB - 30억 / 50억', ws.cell(top, 6).value
        assert ws.cell(top, 4).fill.fgColor.rgb == RR.GREEN and ws.cell(top, 6).fill.fgColor.rgb == RR.YELLOW
        assert ws.cell(top + 2, 4).value == '고객갑 10억' and ws.cell(top + 17, 4).value == '주간: 가증권'
        assert ws.cell(top + 8, 4).value == '5,000원 (2026.10.18 변경) → 2027.01.18 변경예정', ws.cell(top + 8, 4).value
        assert ws.cell(top + 9, 4).value == '70% (7,000원 → 4,900원), 3개월 단위', ws.cell(top + 9, 4).value
        assert ws.cell(top + 10, 4).value == '2027.01.18 ~ 2027.02.18', ws.cell(top + 10, 4).value
        assert ws.cell(top + 13, 4).value == '20% (연 3%)', ws.cell(top + 13, 4).value
        assert ws.cell(top + 14, 4).value.startswith('2027.04.18'), ws.cell(top + 14, 4).value
        assert ws.cell(top + 9, 6).value == '없음' and ws.cell(top + 13, 6).value == '없음'
        assert '교환대상: 삼성전자' in ws.cell(top + 18, 6).value
        assert ws.cell(top + 19, 4).value == '차카 1CB - 5억 / 20억'          # 기타 탭 채권 카드
        assert ws.cell(top + 25, 4).value == '2026.01.10' and ws.cell(top + 19, 4).fill.fgColor.rgb == RR.GREEN
        assert ws.cell(top + 38, 4).value == '라마바 RCPS' and ws.cell(top + 57, 4).value == '사아자 보통주'

        M.RIGHTS_FORCE = True
        with contextlib.redirect_stdout(io.StringIO()):
            asyncio.run(M.maybe_send_rights_report(merged, results))
        assert len(sent) == 2 and sent[1][0].startswith('샘플_'), sent
        assert sh.worksheet(RR.SHEET_MEMO).get_all_values()[1][11] == '2026-12-31', "샘플이 발송 표시를 바꿈"
    finally:
        M.sh, M.now_kst, M.RIGHTS_FORCE, M.send_telegram_document = saved[:4]
        M.HOLD_RECORDS[:] = saved[4]
        shutil.rmtree(out_dir, ignore_errors=True)
    print("  ✓ 권리현황 엑셀 (월말 발송·메모 탭·카드 값)")


def test_fund_holdings():
    """펀드별 보유내역 → '펀드별보유' 탭 (메자닌만, 펀드별 합산, 약칭, 로그에 종목명 없음)"""
    assert U.fund_short_name('수성코스닥벤처D5') == '코벤 D5'
    assert U.fund_short_name('수성국민성장코스닥벤처') == '국민성장코벤'
    assert U.fund_short_name('수성메자닌코벤SN5') == '메자닌코벤 SN5'
    assert U.fund_short_name('수성멀티메자닌H1') == '멀티메자닌 H1'
    base = {'일자': '2026-12-13', '자산': '채권', '종류': '사모회사채', '발행일자': '', '상환일자': ''}
    recs = [
        dict(base, 펀드코드='S108M', 펀드명='수성코스닥벤처D5', 종목코드='KR6111111A11', 종목명='가나전자3CB',
             수량=6e8, 취득가=6e8, 시가평가액=6.2e8, 예탁원종목코드='KR6111111A11'),
        dict(base, 펀드코드='S108M', 펀드명='수성코스닥벤처D5', 종목코드='KR6111111A11', 종목명='가나전자3CB',
             수량=4e8, 취득가=4e8, 시가평가액=4.1e8, 예탁원종목코드='KR6111111A11'),
        dict(base, 펀드코드='S145M', 펀드명='수성국민성장코스닥벤처', 종목코드='KR6111111A11', 종목명='가나전자3CB',
             수량=15e8, 취득가=15e8, 시가평가액=15.5e8, 예탁원종목코드='KR6111111A11'),
        dict(base, 펀드코드='S108M', 펀드명='수성코스닥벤처D5', 종목코드='KR6222221B22', 종목명='라마바1EB',
             수량=0, 취득가=0, 시가평가액=1e5, 예탁원종목코드=''),                       # 상환 후 남은 줄
        dict(base, 자산='주식', 종류='등록주식', 펀드코드='S108M', 펀드명='수성코스닥벤처D5', 종목코드='A111110',
             종목명='가나전자', 수량=100, 취득가=1e6, 시가평가액=1e6, 예탁원종목코드=''),
        dict(base, 종류='공모회사채', 펀드코드='S137M', 펀드명='수성하이일드채권H1', 종목코드='KR6333331C33',
             종목명='공모사채84', 수량=5e8, 취득가=5e8, 시가평가액=5e8, 예탁원종목코드=''),
    ]
    rows = U.build_fund_rows(pd.DataFrame(recs))
    assert [(r[1], r[6], r[7]) for r in rows] == [('KR6111111A11', '국민성장코벤', 15.0), ('KR6111111A11', '코벤 D5', 10.0)], rows
    assert rows[1][9] == 10.3 and rows[0][0] == '2026-12-13'

    tmp = tempfile.mkdtemp()
    os.makedirs(os.path.join(tmp, 'funds'))
    pd.DataFrame(recs).to_excel(os.path.join(tmp, 'funds', '261212_펀드별보유내역.xlsx'), index=False)
    pd.DataFrame(recs[:1]).to_excel(os.path.join(tmp, 'funds', '261213_펀드별보유내역.xlsx'), index=False)
    saved = U.FUNDS_DIR
    try:
        U.FUNDS_DIR = os.path.join(tmp, 'funds')
        sh = FakeSpreadsheet(FakeWorksheet('포트폴리오', [HEADER], rows=5, cols=30))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            U.update_fund_sheet(sh, os.path.join(tmp, '261213_보유내역.xlsx'))
        v = sh.worksheet(U.SHEET_FUNDS).get_all_values()
        assert v[0] == U.FUNDS_HEADER and len(v) == 2 and v[1][6] == '코벤 D5' and v[1][7] == '6.0', v   # 최신(261213) 파일
        assert '가나전자' not in out.getvalue() and '다름' not in out.getvalue(), out.getvalue()
        # 다시 실행하면 이전 줄이 남지 않는다
        os.remove(os.path.join(tmp, 'funds', '261213_펀드별보유내역.xlsx'))
        with contextlib.redirect_stdout(io.StringIO()):
            U.update_fund_sheet(sh, os.path.join(tmp, '261213_보유내역.xlsx'))
        v = sh.worksheet(U.SHEET_FUNDS).get_all_values()
        assert len(v) == 3, v
    finally:
        U.FUNDS_DIR = saved
    print("  ✓ 펀드별 보유내역 → 펀드별보유 탭")


def test_put_table_formats():
    """PUT 표 날짜가 '2027년 01월 04일' 형식이거나 차수 열이 없어도 표로 읽고 '추정'으로 만들지 않는다"""
    head = ('1. 사채의 종류 회차 5 종류 무기명식 이권부 무보증 사모 전환사채 사채만기일 2030년 03월 05일 '
            '[조기상환청구권(Put Option)에 관한 사항] 본 사채의 사채권자는 본 사채의 발행일로부터 2년 되는 날인 '
            '2027년 03월 05일 및 그 이후 매3개월에 해당되는 날에 조기상환을 청구할 수 있다. ')
    texts = {
        'ko_chasu': head + '조기상환 청구기간 구분 FROM TO 조기상환기일 조기상환수익률 '
                    '1차 2027년 01월 04일 2027년 02월 03일 2027년 03월 05일 106.0900% '
                    '2차 2027년 04월 06일 2027년 05월 06일 2027년 06월 05일 107.0267% ',
        'ko_number': head + '조기상환청구기간 구분 From To 조기 상환일 조기 상환율 60일 전 30일전 '
                     '1 2026년 08월 26일 2026년 09월 25일 2026년 10월 25일 110.4486% '
                     '2 2026년 11월 26일 2026년 12월 26일 2027년 01월 25일 111.8292% ',
        'no_chasu': head + '라. 조기상환 수익율 및 조기상환청구기간: 조기상환지급일 청구기간(From) 청구기간(To) 조기상환율 '
                    '2027 년 10월 14일 2027년 08월 15일 2027년 09월 17일 100.0000% '
                    '2028 년 01월 14일 2027년 11월 15일 2027년 12월 15일 100.0000% ',
    }
    want = {'ko_chasu': ('2027-01-04', '2027-02-03', '2027-03-05'),
            'ko_number': ('2026-08-26', '2026-09-25', '2026-10-25'),
            'no_chasu': ('2027-08-15', '2027-09-17', '2027-10-14')}
    orig = M._parse_document_text
    try:
        for k, t in texts.items():
            M._parse_document_text = lambda r, t=t: t
            with contextlib.redirect_stdout(io.StringIO()):
                r = M.dart_parse_disclosure('X', None)
            ps = r['put_schedule']
            assert len(ps) == 2 and not any(p.get('estimated') for p in ps), (k, ps)
            assert (ps[0]['from_date'], ps[0]['to_date'], ps[0]['pay_date']) == want[k], (k, ps[0])
    finally:
        M._parse_document_text = orig
    assert M._iso_dates('2027. 1. 4 / 2027-13-01 / 연 3.0%') == '2027-01-04 / 2027-13-01 / 연 3.0%'
    print("  ✓ PUT 표 날짜 형식(한글 날짜·차수 없음)")


def test_refix_rules():
    """리픽싱 조항: 여러 문장 형식 → 주기·첫 조정일, 발행일 기준 계산(월말 밀림 없음), 이자지급일 오탐 없음"""
    pre = '조정한다. 라. 위 가목 내지 다목과는 별도로 '
    tail = ' 각 전환가액 조정일 전일을 기산일로 하여'
    cases = [
        # (조항, 발행일, 만기, 전환종료, 기대 앞 3개)
        (pre + '본 사채 발행 후 매 7개월이 경과한 날을 전환가액 조정일로 하고,' + tail,
         '2025-03-05', '2030-03-05', '2030-02-05', ['2025-10-05', '2026-05-05', '2026-12-05']),
        (pre + '본 사채 발행 후 1년이 경과한 날(2025년 11월 29일) 및 이후 매 7개월이 되는 날(해당일이 영업일이 아닌 경우 그 익영업일)을 전환가액 조정일로 하고,' + tail,
         '2024-11-29', '2029-11-29', '2029-10-29', ['2025-11-29', '2026-06-29', '2027-01-29']),
        (pre + '본 사채 발행후 7개월이 경과한 날(해당일이 영업일이 아닌 경우 그 익영업일)마다 전환가액 조정일로 하고,' + tail,
         '2026-08-13', '2031-08-13', '2031-07-13', ['2027-03-13', '2027-10-13', '2028-05-13']),
        (pre + '"본 사채" 발행일로부터 7개월 18일이 경과한 날인 2027년 6월 30일을 최초 전환가격 조정일로 하고, 이후 최초 전환가격 조정일로부터 매 6개월이 되는 날을 전환가격 조정일로 한다.',
         '2026-11-12', '2031-11-12', '2031-10-12', ['2027-06-30', '2027-12-30', '2028-06-30']),
        (pre + '본 사채 발행 후 7개월이 되는 날인 2025년 02월 28일 및 이후 매 7개월이 되는 날을 전환가액 조정일로 하고,' + tail,
         '2024-07-31', '2029-07-31', '2029-06-30', ['2025-02-28', '2025-09-30', '2026-04-30']),
        (pre + '본건 사채 발행 후 매 7개월이 경과한 날(2027년 4월 29일, 2027년 11월 29일, 2028년 6월 29일)을 전환가액 조정일로 하고,' + tail,
         '2026-09-29', '2029-09-29', '2029-08-29', ['2027-04-29', '2027-11-29', '2028-06-29']),
    ]
    for clause, issu, xpir, xe, want in cases:
        rule = M.parse_refix_rule('전환가액 조정에 관한 사항 ' + clause)
        got = M.refix_schedule_from_rule(rule, issu, xpir, xe)
        assert got[:3] == want, (clause[:60], rule, got[:4])
        assert all(d <= xe for d in got)
    # 이자지급일 문구는 리픽싱이 아니다
    assert M.parse_refix_rule('6. 이자지급방법 본 사채의 발행일로부터 매 3개월이 되는 날(이하 "이자지급일")에 지급') is None
    # 예전 주기 계산도 월말 밀림 없이 (1/31 → 2/28 → 3/31)
    assert [e['date'] for e in M.calculate_refix_schedule('2025-01-31', '2025-06-01', 1)] == \
        ['2025-02-28', '2025-03-31', '2025-04-30', '2025-05-31']
    # 2자리 연도 표 날짜
    assert M._iso_dates("1차 '28.12.29 '29.01.29 '29.02.12") == '1차 2028-12-29 2029-01-29 2029-02-12'
    # 서술형 CALL '매월의 20일마다' → 매 1개월
    sec = ('[매도청구권(Call Option)에 관한 사항] 매수인은 본 사채의 발행일로부터 1년이 되는 날(2027년 10월 20일)로부터 '
           '본 사채의 발행일로부터 2년 6개월이 되는 날(2029년 04월 20일)까지 매월의 20일(이하 "매매일")마다 청구할 수 있다.')
    assert M._call_narrative(sec, '2026-10-20') == ('2027-10-20', '2029-04-20', 1), M._call_narrative(sec, '2026-10-20')
    # 정정본에서 최저조정가액이 '-'로 바뀌고 리픽싱 조항도 없으면 원본 숫자를 쓰지 않는다 (리픽싱 없음)
    corr = '전환가액 (원/주) 3,397 시가하락에 따른 전환가액 조정 최저 조정가액 (원) - 최저 조정가액 근거 -'
    orig = ('전환가액 (원/주) 3,397 ' + cases[0][0] + ' 시가하락에 따른 전환가액 조정 최저 조정가액 (원) 2,378')
    docs = {'C': corr, 'O': orig}
    saved = M._parse_document_text
    try:
        M._parse_document_text = lambda r: docs.get(r, '')
        with contextlib.redirect_stdout(io.StringIO()):
            r = M.dart_parse_disclosure('C', 'O', '3,397')
        assert r['rfxg_none'] and r['rfxg_floor'] == '3,397' and not r.get('refix_rule'), r
    finally:
        M._parse_document_text = saved
    # Y열 리픽싱 점검: 한도는 있는데 조항 못 읽음 / 실제 조정일이 일정과 다름
    v = {3: 'CB', 4: '2025-03-05', 5: '2030-03-05', 8: '2,280', 9: '1,596', 11: '2030-02-05'}
    base = {'doc_status': 'verified', 'rfxg_none': False}
    assert any('조항을 못 읽음' in c for c in M.refix_checks(v, dict(base), 2280, 1596))
    rule = M.parse_refix_rule('전환가액 조정에 관한 사항 ' + cases[0][0])
    ok = dict(base, refix_rule=rule, adj_market_dates=['2026-05-05', '2026-12-07'])   # 12/5(토) → 12/7 공시
    assert M.refix_checks(v, ok, 2280, 1596) == []
    bad = dict(base, refix_rule=rule, adj_market_dates=['2026-08-20'])
    assert any('2026-08-20' in c for c in M.refix_checks(v, bad, 2280, 1596))
    assert M.refix_checks(v, dict(base, rfxg_none=True), 2280, 2280) == []
    # 가액조정·자본변동 공시 목록 누적: 두 번째 조회에서 목록이 비어 와도 앞서 본 무상증자 공시를 쓴다
    saved = (M.dart_list_since, dict(M._ADJ_CACHE))
    try:
        M._ADJ_CACHE.clear()
        lists = [[{'rcept_no': '20260731901116', 'rcept_dt': '20260731', 'report_nm': '권리락(무상증자)'}], []]
        M.dart_list_since = lambda *a, **k: lists.pop(0)
        first = M.fetch_adjust_history('00000099', '2025-10-24', '6')
        second = M.fetch_adjust_history('00000099', '2025-10-24', '6')
        assert first[1] == ['2026-07-31'] and second[1] == ['2026-07-31'], (first, second)
    finally:
        M.dart_list_since = saved[0]
        M._ADJ_CACHE.clear()
        M._ADJ_CACHE.update(saved[1])
    print("  ✓ 리픽싱 조항·일정 (형식 6종, 월말, 이자지급일 오탐, 정정으로 리픽싱 삭제, Y열 점검, 공시 목록 누적)")


def test_floor_above_price():
    """플로어가 행사가보다 높게 나와도 깎지 않고 Y열 확인으로만 알린다(계약상 한도가 그대로일 수 있음)."""
    # 할인발행으로 행사가 10,000→7,500(공시 하한 8,000은 그대로)
    ev = [{'date': '2026-03-02', 'pre': 10000.0, 'post': 7500.0, 'market': False, 'floor': 8000.0}]
    a = M.apply_adjustments('7,500', '7,000', False, ev, [], '2026-12-14', '10,000', '2025-04-18')
    assert (a['price'], a['floor']) == ('7,500', '8,000'), a
    assert not any('행사가로 맞춤' in c for c in a['checks']), a['checks']
    v = [''] * 30
    v[3], v[4], v[5], v[8], v[9] = 'CB', '2025-04-18', '2030-04-18', '7,500', '8,000'
    _, checks = M.check_row(v, {'adj_capital': True, 'init_price': '10,000', 'doc_status': 'verified'})
    assert any('플로어>행사가' in c for c in checks), checks
    # 플로어 조항에 '이미 조정한 경우 그 가액 기준' 문구가 없는데 병합·증자 비율로 플로어를 조정했으면 확인 요청
    v[8], v[9] = '7,500', '5,250'
    base = {'adj_capital': True, 'init_price': '10,000', 'doc_status': 'verified'}
    _, c1 = M.check_row(v, dict(base, rfxg_restate=False))
    _, c2 = M.check_row(v, dict(base, rfxg_restate=True))
    assert any('문구가 없는데' in c for c in c1) and not any('문구가 없는데' in c for c in c2), (c1, c2)
    lim = ("최저 조정가액 (원) 7,000 최저 조정가액 근거 [인수계약서] 새로운 전환가액은 발행 당시 전환가액"
           "(조정일 전에 신주의 할인발행 등의 사유로 전환가액을 이미 조정한 경우에는 이를 감안하여 산정한 가격)의 70% 이상")
    assert M.RFXG_RESTATE_RE.search(lim.split('근거')[1])
    assert not M.RFXG_RESTATE_RE.search("새로운 전환가액은 발행 당시 전환가액의 70% 이상으로 한다.")
    assert M.RFXG_RESTATE_RE.search("전환가격의 최저조정한도는 발행 시점의 전환가격(조정일 전에 본 목 외의 다른 사유로 "
                                    "전환가격이 이미 조정된 경우에는 그 조정된 전환가격)의 85%")
    # '시가하락에 따른 교환가액 조정 : 없음' → 리픽싱 없음(플로어=행사가), 최저조정가액 칸이 없어도
    doc = ("교환가액 (원/주) 8,839 교환가액 조정에 관한 사항 가. 무상증자 등 … 다. 시가하락에 따른 교환가액 조정 : 없음"
           "라. 최저 교환가격 조정 단위교환가격 조정으로 인하여 조정하여야 할 금액이 1원 미만인 경우에는 절상한다.")
    orig = M._parse_document_text
    M._parse_document_text = lambda r: doc
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            x = M.dart_parse_disclosure('', '20251121000372', '8,839', '2025-12-01')
    finally:
        M._parse_document_text = orig
    assert (x['rfxg_floor'], x['rfxg_none']) == ('8,839', True), (x['rfxg_floor'], x['rfxg_none'])
    print("  ✓ 플로어>행사가는 값 그대로 두고 확인만, 플로어 조정 근거 문구 점검, '시가하락 조정 없음' 인식")


def test_price_crosscheck():
    """자본변동 결정 공시 비율 계산 + SEIBRO 행사가와 대조해 값 고르기"""
    P = M.parse_capital_doc
    m = P("1. 주식병합 내용 구분 병합전 병합후 1주당 가액 (원) 500 2,500 신주의 효력발생일 2026-09-16 "
          "4. 이사회결의일 2026-07-22", '[기재정정]주식병합결정')
    assert (m['kind'], m['ratio'], m['date'], m['exact']) == ('병합', 5.0, '2026-09-16', True), m
    sp = P("구분 분할 전 분할 후 1주당 가액(원) 1,000 500 신주의 효력발생일 2026-04-14", '주식분할결정')
    assert sp['ratio'] == 0.5, sp
    mu = P("무상증자 결정 1. 신주의 종류와 수 보통주식 (주) 25,477,446 기타주식 (주) - 2. 1주당 액면가액 (원) 500 "
           "3. 증자전 발행주식총수 보통주식 (주) 8,494,865 기타주식 (주) 7,903 4. 신주배정기준일 2025.07.01",
           '주요사항보고서(무상증자결정)')
    assert mu['date'] == '2025-07-01' and M.math.ceil(8282 * mu['ratio']) == 2073, mu   # SCL사이언스 3CB
    yu = P("유무상증자 결정 Ⅰ. 유상증자 1. 신주의 종류와 수 보통주식 (주) 5,767,800 기타주식 (주) - "
           "3. 증자전 발행주식총수 (주) 보통주식 (주) 8,987,520 기타주식 (주) - 6. 신주 발행가액 확정발행가 보통주식 (원) 6,980 "
           "12. 납입일 2026년 07월 28일 Ⅱ. 무상증자 1. 신주의 종류와 수 보통주식 (주) 4,426,596 기타주식 (주) - "
           "3. 증자전 발행주식총수 보통주식 (주) 14,755,320 기타주식 (주) - 4. 신주배정기준일 2026년 08월 04일 "
           "기준주가로 하여 할인율 25%를 적용", '[기재정정]주요사항보고서(유무상증자결정)')
    assert yu['date'] == '2026-08-04' and not yu['exact'] and abs(15552 * yu['ratio'] - 10797) < 10, yu   # 대동기어 6CB
    assert P("7. 감자방법 자기주식 소각 8. 감자사유 …", '주요사항보고서(감자결정)') is None
    assert P("감자 …", '주요사항보고서(감자결정)(자회사의 주요경영사항)') is None
    caps = M.dedupe_cap_events([('20260722900460', m), ('20260930900497', dict(m, date='2026-09-16'))])
    assert len(caps) == 1
    ev = [{'date': '2026-03-23', 'pre': 2470.0, 'post': 2278.0, 'market': False}]
    R = lambda cur: M.reconcile_price(cur, 'SEIBRO', '3,528', '2025-01-22', ev, caps, '2026-12-14')
    assert R('11,390') is None                                    # 아이씨에이치 3CB: 공시 계산값과 같음
    assert R('2,278')['price'] == '11,390' and '반영 전 값' in R('2,278')['note']   # SEIBRO가 병합 전 값
    assert R('')['price'] == '11,390'                             # 행사가 없음
    k = R('9,999')                                                # 공시에 없는 조정까지 반영된 SEIBRO 값
    assert k['price'] == '9,999' and 'SEIBRO 값 9,999 사용' in k['note'], k
    assert M.reconcile_price('11,390', 'SEIBRO', '3,528', '2025-01-22', ev, caps, '2026-09-01') is None   # 효력 전
    # 병합 조정 공시를 효력일 하루 전 적용일로 냈으면(2,278→11,390) 병합을 또 곱하지 않는다
    ev2 = ev + [{'date': '2026-09-15', 'pre': 2278.0, 'post': 11390.0, 'market': False}]
    assert M.reconcile_price('11,390', 'SEIBRO', '3,528', '2025-01-22', ev2, caps, '2026-12-14') is None
    assert M.expected_price('3,528', '2025-01-22', ev2, caps, '2026-12-14') is None
    print("  ✓ 자본변동 비율 계산(병합·분할·무상·유무상·감자) + SEIBRO 행사가 대조")


if __name__ == '__main__':
    test_helpers()
    test_main_full_flow()
    test_main_network_down()
    test_holdings_flow()
    test_holdings_full_format()
    test_holdings_safety()
    test_rights_report()
    test_fund_holdings()
    test_put_table_formats()
    test_refix_rules()
    test_floor_above_price()
    test_price_crosscheck()
    print("ALL OK")
