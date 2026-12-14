"""
dart-monitor main.py (v3.2)
─────────────────────────────────────────────────────────────
v3.2 변경점 (2026-12-11)
 1) [주식·헤지] 최신 보유내역의 주식·차입매도·주식선물 줄 → '주식·헤지현황' 탭 (hedge.py).
 2) [사명 변경] '별칭사전' 탭을 읽어 DART 회사명 찾기에 구·현 사명을 모두 쓰고, 상호변경안내 공시·시트 이름 변경을
    자동 등록한다.
v3.1 변경점 (2026-12-11)
 1) [가액조정] 발행일 이후 '전환가액/교환가액/행사가액의 조정' 공시를 모두 읽어 회차별 조정 이력을 만든다.
    - SEIBRO 행사가액이 옛 값이면(공시 후 미갱신) 최신 공시값으로 바꾸고 Y열에 '참고'로 남긴다.
    - 주식병합·분할·무상증자·할인발행 등 비시가 조정은 플로어도 같은 비율로 조정
      (약관: 발행 당시 가액(…이미 조정한 경우 이를 감안한 가격)의 70% 등). 공시에 한도가 적혀 있으면 그 값.
    - 조정공시 없이 SEIBRO 값만 바뀐 경우(병합·합병 등)는 그 뒤 자본변동 공시가 있을 때 같은 비율 적용.
    - 공시 본문은 adjust_cache.json에 보관(Actions 캐시) → 새 공시만 받는다.
 2) [CALL] 표가 계약서 뒤쪽에 있는 공시, '1차 날짜 까지 날짜' 표, 차수 없는 '날짜 전자등록금액의 N%' 나열,
    '…되는 시점인 날짜', '만기 15일 전일(날짜)까지', 날짜 없이 '발행일로부터 N개월이 되는 날' 서술도 읽는다.
 3) [PUT] 서술형 공시로 계산한 청구 종료일이 휴일이면 다음 영업일(한국 공휴일·대체공휴일 반영).
 4) [수동 조건] 발행결정 공시가 없는 비상장 발행사 종목은 manual_terms.json(ISIN 기준) 값으로 빈칸을 채운다.
 5) [자동점검] Y열에 '참고:'(색 없음) 메모 추가. 일반사채·보유내역 대체·서술형 일정은 참고로만 표시.

v3.0 변경점 (2026-12, 시트 전수점검 결과 반영)
 1) [ISIN] 예탁원 임시코드(끝자리 문자, 콜 부분행사 후 생김: KR6041961F8Z)는
    체크디지트로 원래 ISIN(KR6041961F82)을 복원해 SEIBRO·DART를 조회.
    시트 B열에는 보유내역과 같은 코드를 그대로 둔다.
 2) [공시 선택] 같은 발행사의 다른 회차 공시를 읽던 문제 수정:
    채권 종류(CB/EB/BW)가 맞는 공시만 후보로 두고, 본문의 회차·납입일로 검증.
    회차가 다른 공시밖에 없으면 그 공시 값은 쓰지 않는다.
 3) [쓰기] 행 번호 위치로 쓰던 방식 → 쓰기 직전에 B열(ISIN)을 다시 읽어
    ISIN이 있는 행에만 쓴다. 실행 중 행이 지워지거나 추가돼도 값이 밀리지 않는다.
 4) [보존] 이번 실행에서 못 가져온 칸(빈값)은 기존 값을 지우지 않고 유지.
    '-'(없음 확인)는 그대로 반영.
 5) [자동점검] Y열 '자동점검'에 날짜 순서 오류·플로어>행사가·공시 회차 불일치 등
    이상 징후를 적고 연한 빨간색으로 표시. 문제가 없으면 비운다.
 6) [스케줄] 공시 조회가 네트워크 문제로 실패한 종목은 기존 풋콜스케줄 행을 유지.
 7) [정정공시] 기재정정 공시를 먼저 읽되, 맨 앞 '정정사항' 표(정정전 값 섞임)는 빼고 본문만 읽는다.
    최저조정가액은 정정본·원본 중 숫자로 적힌 값을 우선.
 8) [PUT] '9-1 요약'과 '22. 기타 투자판단' 상세에 표가 나뉘어 있는 공시도 읽도록 모든 위치를 시도.
    표 열 순서가 달라도(지급일이 앞) 날짜를 정렬해 청구시작≤청구종료≤지급일로 맞춘다.
    표 없이 서술만 있는 공시('발행일로부터 N개월 … 이후 매 K개월')는 지급일만 추정(⚠️추정 표시).
 9) ['-' 판단] 표를 못 읽었다고 'PUT/CALL 없음(-)'으로 덮어쓰지 않는다.
    공시에 옵션 문구가 아예 없거나 '해당사항 없음/존재하지 않음'일 때만 '-'.
10) [실행 주기] 장중 10분 → 평일 하루 6회 + 주말 1회 (워크플로 파일 참고). KST 기준 날짜 사용.

v2.4 변경점 (v2.2 → v2.4)
 1) [네트워크] DART 기업코드 다운로드 재시도(backoff) + 로컬 캐시(corp_code_cache.json)
    → GitHub Actions 러너 IP 차단/일시 장애 시에도 캐시로 동작 지속
 2) [네트워크] SEIBRO/requests 공통 재시도(backoff) 래퍼
 3) [네트워크] 전면 실패 감지(SEIBRO/DART 응답률 0%) → 시트 쓰기 전면 스킵
    → 오염된 값이 정상 데이터를 덮어쓰는 사고 방지 (안전장치)
 4) [파싱] _call_all 전면 강화:
    - 서술문 전용(표 없음): "12개월이 되는 날(2027-04-30)~18개월" 시작/종료 추출
    - 상세가 뒷 섹션("기타 투자판단")에 위치 → 마지막 상세 앵커부터 스캔
    - 2자리 연도 표('26.07.17), 2날짜+가액 표, 소수점 비율(20.57%), 괄호변형
 5) [정합성] X/Y/Z 수동 override 로직 완전 폐기
    → 원문 파싱값(Q/R/S)이 항상 정답. X/Y/Z는 더 이상 읽지 않음.
    → 원문에 CALL이 실제로 없는 종목만 별도 처리(에르코스: is_fallback flag)
─────────────────────────────────────────────────────────────
"""

import asyncio
import os
import json
import time
import gspread
import requests
import xml.etree.ElementTree as ET
import re
import zipfile
import io
import builtins
import math
import threading
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict, Counter
from datetime import datetime, timedelta, timezone
from dateutil.relativedelta import relativedelta
from google.oauth2.service_account import Credentials

import hedge
import rights_report


# ============================================================
# [설정]
# ============================================================
SEIBRO_KEY = os.environ.get('SEIBRO_KEY', '')
SHEET_ID = os.environ.get('SHEET_ID', '1s73BDNtCPe5mOs9EjBE5npEfcaNtYRyWJxRBUmJI-WA')
DART_KEY = (
    os.environ.get('DART_API_KEY') or
    os.environ.get('DART_KEY') or
    os.environ.get('DART_API') or
    ''
)

KST = timezone(timedelta(hours=9))


def now_kst():
    """한국 시간 기준 현재 시각 (GitHub Actions 러너는 UTC라 datetime.now()를 쓰면 하루 밀림)"""
    return datetime.now(KST).replace(tzinfo=None)


TODAY = now_kst().strftime('%Y-%m-%d')

try:    # 한국 공휴일(대체공휴일 포함). 패키지가 없으면 주말만 본다.
    import holidays as _holidays
    _KR_HOLIDAYS = _holidays.country_holidays('KR', years=range(2020, 2041))
except Exception:
    _KR_HOLIDAYS = None


def is_business_day(d):
    d = d.date() if isinstance(d, datetime) else d
    return d.weekday() < 5 and not (_KR_HOLIDAYS is not None and d in _KR_HOLIDAYS)


def next_business_day(d):
    """d가 주말·공휴일이면 다음 영업일 (datetime 그대로 반환)"""
    while not is_business_day(d):
        d += timedelta(days=1)
    return d


def prev_business_day(d):
    while not is_business_day(d):
        d -= timedelta(days=1)
    return d

# DART 기업코드 로컬 캐시 파일 (레포에 커밋되어 재사용됨)
CORP_CODE_CACHE = os.environ.get('CORP_CODE_CACHE', 'corp_code_cache.json')

# ============================================================
# [API 승인 플래그]
# ============================================================
API_BOND_APPROVED = True
API_STOCK_APPROVED = True
API_DART = True

# ============================================================
# [테스트 / 디버그 모드]
# ============================================================
TEST_MODE = False
TEST_COUNT = 5
DEBUG_MODE = False
DEBUG_ISINS = ["KR6177831E26", "KR6214271E32", "KR6222421DC0"]

# 네트워크 재시도 설정
RETRY_MAX = 3            # 총 시도 횟수
RETRY_BACKOFF = 2.0     # 지수 백오프 기준(초): 2, 4, 8...

# ============================================================
# [시트 이름 상수]
# ============================================================
SHEET_PORTFOLIO = 0
SHEET_SCHEDULE = '풋콜스케줄'
SHEET_STOCK_CODE = '주식코드'
SHEET_STOCK_MATCH = '주식코드매칭'
SHEET_ALIAS = '별칭사전'
SHEET_CAPITAL_ACTION = '자본변동이력'

# ============================================================
# [Google Sheets 연결] — main()에서 연결 (import만으로는 연결하지 않음: 테스트 용이)
# ============================================================
gc = None
sh = None
worksheet = None


def check_env():
    missing = [n for n, v in [('SEIBRO_KEY', SEIBRO_KEY), ('DART_API_KEY', DART_KEY),
                              ('GCP_SERVICE_ACCOUNT_KEY', os.environ.get('GCP_SERVICE_ACCOUNT_KEY', ''))]
               if not v]
    if missing:
        raise RuntimeError(f"환경변수(GitHub Secrets) 누락: {', '.join(missing)}")


def connect_sheets():
    global gc, sh, worksheet
    creds_json = json.loads(os.environ.get('GCP_SERVICE_ACCOUNT_KEY'))
    scopes = [
        'https://www.googleapis.com/auth/spreadsheets',
        'https://www.googleapis.com/auth/drive'
    ]
    creds = Credentials.from_service_account_info(creds_json, scopes=scopes)
    gc = gspread.authorize(creds)
    sh = gc.open_by_key(SHEET_ID)
    worksheet = sh.get_worksheet(SHEET_PORTFOLIO)

SEIBRO_BASE = "https://seibro.or.kr/OpenPlatform/callOpenAPI.jsp"
DART_BASE = "https://opendart.fss.or.kr/api"

# ============================================================
# [네트워크 상태 추적 - 전면 실패 감지용]
# ============================================================
NET_STATS = {'seibro_ok': 0, 'seibro_fail': 0, 'dart_ok': 0, 'dart_fail': 0}
_STATS_LOCK = threading.Lock()

# 종목 조회를 여러 개 동시에 돌린다 (SEIBRO·DART 응답 대기 시간이 대부분이라 순서대로 하면 12분 넘게 걸림).
# 너무 많이 동시에 부르면 API가 막을 수 있어 4개로 제한. 환경변수 MAX_WORKERS로 조정.
MAX_WORKERS = max(1, int(os.environ.get('MAX_WORKERS', '4') or 4))

# 동시 실행 중 로그가 뒤섞이지 않도록, 종목별로 출력을 모았다가 순서대로 찍는다.
_TLS = threading.local()


def print(*args, **kwargs):  # noqa: A001 — 모듈 안의 print는 이 함수를 쓴다
    buf = getattr(_TLS, 'buf', None)
    if buf is not None and 'file' not in kwargs:
        kwargs['file'] = buf
    builtins.print(*args, **kwargs)


def _count(key):
    with _STATS_LOCK:
        NET_STATS[key] += 1


def http_get_retry(url, params=None, timeout=15, kind='generic'):
    """공통 재시도 래퍼 (지수 백오프). 성공 시 Response, 실패 시 None."""
    last_err = None
    for attempt in range(1, RETRY_MAX + 1):
        try:
            r = requests.get(url, params=params, timeout=timeout)
            r.raise_for_status()
            if kind == 'seibro':
                _count('seibro_ok')
            elif kind == 'dart':
                _count('dart_ok')
            return r
        except Exception as e:
            last_err = e
            if attempt < RETRY_MAX:
                wait = RETRY_BACKOFF ** attempt
                time.sleep(wait)
    if kind == 'seibro':
        _count('seibro_fail')
    elif kind == 'dart':
        _count('dart_fail')
    print(f"  ⚠ HTTP 실패({kind}, {RETRY_MAX}회 재시도 후): {last_err}")
    return None


# ============================================================
# [DART 기업코드 딕셔너리]
# ============================================================
DART_CORP_DICT = {}
DART_CORP_NAME_DICT = {}
DART_NAME_DICT = {}


def _save_corp_cache():
    try:
        with open(CORP_CODE_CACHE, 'w', encoding='utf-8') as f:
            json.dump({
                'corp': DART_CORP_DICT,
                'corp_name': DART_CORP_NAME_DICT,
                'name': DART_NAME_DICT,
                'saved_at': TODAY,
            }, f, ensure_ascii=False)
        print(f"  💾 DART 기업코드 캐시 저장: {CORP_CODE_CACHE}")
    except Exception as e:
        print(f"  ⚠ 캐시 저장 실패: {e}")


def _load_corp_cache():
    """로컬 캐시에서 기업코드 로드. 성공 시 True."""
    global DART_CORP_DICT, DART_CORP_NAME_DICT, DART_NAME_DICT
    try:
        if not os.path.exists(CORP_CODE_CACHE):
            return False
        with open(CORP_CODE_CACHE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        DART_CORP_DICT = data.get('corp', {})
        DART_CORP_NAME_DICT = data.get('corp_name', {})
        DART_NAME_DICT = data.get('name', {})
        if DART_CORP_DICT:
            print(f"  ♻ DART 기업코드 캐시 사용: {len(DART_CORP_DICT):,}개 "
                  f"(저장일: {data.get('saved_at', '?')})")
            return True
    except Exception as e:
        print(f"  ⚠ 캐시 로드 실패: {e}")
    return False


def _cache_age_days():
    try:
        with open(CORP_CODE_CACHE, 'r', encoding='utf-8') as f:
            saved = json.load(f).get('saved_at', '')
        return (now_kst() - datetime.strptime(saved, '%Y-%m-%d')).days
    except Exception:
        return None


def load_dart_corp_codes(max_cache_days=None):
    """DART 전체 기업코드. 최근 캐시(기본 2일 이내, GitHub Actions 캐시로 실행 간 유지)가 있으면 그걸 쓰고,
    없거나 오래됐으면 다운로드(3.6MB — DART가 느릴 땐 3분 넘게 걸림). 다운로드 실패 시 캐시로 폴백."""
    global DART_CORP_DICT, DART_CORP_NAME_DICT, DART_NAME_DICT
    if max_cache_days is None:
        max_cache_days = int(os.environ.get('CORP_CACHE_MAX_DAYS', '2') or 2)
    age = _cache_age_days()
    if age is not None and age <= max_cache_days and _load_corp_cache():
        return
    print("  📥 DART 기업코드 전체 다운로드 중...")
    r = http_get_retry(f"{DART_BASE}/corpCode.xml",
                       params={'crtfc_key': DART_KEY}, timeout=30, kind='dart')
    if r is None:
        print("  ⚠ DART 기업코드 다운로드 실패 → 로컬 캐시 폴백 시도")
        if _load_corp_cache():
            return
        print("  ❌ 캐시도 없음 → DART 파싱 불가 상태로 진행")
        return
    try:
        print(f"  📥 응답코드: {r.status_code} / 크기: {len(r.content):,} bytes")
        z = zipfile.ZipFile(io.BytesIO(r.content))
        root = ET.fromstring(z.read('CORPCODE.xml'))
        count = 0
        for item in root.findall('.//list'):
            corp_code = item.findtext('corp_code', '').strip()
            stock_code = item.findtext('stock_code', '').strip()
            corp_name = item.findtext('corp_name', '').strip()
            if stock_code and len(stock_code) == 6:
                DART_CORP_DICT[stock_code] = corp_code
                DART_CORP_NAME_DICT[stock_code] = corp_name
                count += 1
            if corp_name and corp_code:
                DART_NAME_DICT[corp_name] = corp_code
        print(f"  ✅ DART 기업코드 로드 완료: {count:,}개 (상장사), "
              f"이름사전 {len(DART_NAME_DICT):,}개")
        _save_corp_cache()
    except Exception as e:
        print(f"  ⚠ DART 기업코드 파싱 실패: {e} → 캐시 폴백")
        _load_corp_cache()


# ============================================================
# [ISIN → 발행사 주식코드 변환]
# ============================================================
def isin_to_issuer_stock_code(isin):
    if not isin or len(isin) < 9 or not isin.startswith('KR6'):
        return ''
    bond_code = isin[3:9]
    if not bond_code.isdigit():
        return ''
    return bond_code[:5] + '0'


def stock_isin_to_code(stock_isin):
    if not stock_isin or len(stock_isin) < 9:
        return ''
    code = stock_isin[3:9]
    return code if code.isdigit() else ''


def isin_check_digit(base11):
    """ISIN 앞 11자리로 마지막 체크디지트(Luhn)를 계산."""
    digits = ''.join(str(int(c, 36)) for c in base11.upper())
    total = 0
    for i, d in enumerate(reversed(digits)):
        n = int(d)
        if i % 2 == 0:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return str((10 - total % 10) % 10)


def canonical_isin(isin):
    """조회용 ISIN.
    예탁원 임시코드(끝자리가 숫자가 아님: 콜 부분행사 후 잔여분 등, 예 KR6041961F8Z)는
    SEIBRO·DART에서 조회되지 않으므로 앞 11자리 + 체크디지트로 원래 ISIN을 복원한다.
    정상 ISIN은 그대로 돌려준다."""
    isin = (isin or '').strip().upper()
    if len(isin) != 12 or not isin.startswith('KR'):
        return isin
    if isin[-1].isdigit():
        return isin
    try:
        return isin[:11] + isin_check_digit(isin[:11])
    except ValueError:
        return isin


# ============================================================
# [공통 유틸]
# ============================================================
def seibro_api(api_id, params_dict):
    params_str = ','.join([f"{k}:{v}" for k, v in params_dict.items()])
    full_url = f"{SEIBRO_BASE}?key={SEIBRO_KEY}&apiId={api_id}&params={params_str}"
    r = http_get_retry(full_url, timeout=10, kind='seibro')
    if r is None:
        print(f"  ⚠ SEIBRO 호출 실패 [{api_id}]")
        return None
    try:
        for encoding in ['utf-8', 'euc-kr']:
            try:
                decoded = r.content.decode(encoding, errors='strict')
                break
            except UnicodeDecodeError:
                continue
        else:
            decoded = r.content.decode('utf-8', errors='replace')
        cleaned = re.sub(r'<\?xml[^?]*\?>', '', decoded).strip()
        if not cleaned:
            return None
        root = ET.fromstring(cleaned.encode('utf-8'))
        error = root.find('.//error')
        if error is not None:
            code = error.find('code')
            if code is not None and code.get('value') not in ('000', '00', ''):
                return None
        vector = root.find('.//vector')
        if vector is None:
            return None
        if vector.get('result', '0') == '0':
            return None
        return root
    except Exception as e:
        print(f"  ⚠ SEIBRO 파싱 실패 [{api_id}]: {e}")
        return None


def get_attr(element, tag):
    el = element.find(f'.//{tag}')
    if el is not None:
        return el.get('value', '')
    return ''


def format_date(raw):
    raw = str(raw).strip() if raw else ''
    if len(raw) == 8 and raw.isdigit():
        return f"{raw[:4]}-{raw[4:6]}-{raw[6:]}"
    return raw or '-'


def fmt_number(val):
    if not val or val == '0':
        return ''
    try:
        return f"{int(float(val)):,}"
    except Exception:
        return val


def parse_korean_date(text):
    text = str(text).strip()
    m = re.search(r'(\d{4})년\s*(\d{1,2})월\s*(\d{1,2})일', text)
    if m:
        return f"{m.group(1)}-{m.group(2).zfill(2)}-{m.group(3).zfill(2)}"
    m = re.match(r'(\d{4})\.(\d{1,2})\.(\d{1,2})', text)
    if m:
        return f"{m.group(1)}-{m.group(2).zfill(2)}-{m.group(3).zfill(2)}"
    m = re.match(r'(\d{4})-(\d{2})-(\d{2})', text)
    if m:
        return text[:10]
    return ''


def extract_hosu(nm):
    m = re.search(r'제\s*(\d+)\s*회', nm or '')
    if m:
        return m.group(1)
    m = re.search(r'[가-힣a-zA-Z\s]+\s*(\d+)\s*(?:CB|EB|BW)', nm or '')
    if m:
        return m.group(1)
    m = re.search(r'(\d+)회', nm or '')
    if m:
        return m.group(1)
    return '-'


def determine_bond_type(secn_nm):
    nm = secn_nm or ''
    if 'EB' in nm or '교환' in nm:
        return 'EB'
    if 'CB' in nm or '전환' in nm:
        return 'CB'
    if 'BW' in nm or '신주인수권' in nm:
        return 'BW'
    return '-'


def _kr_to_iso(s):
    m = re.match(r'(\d{4})\s*년?\s*(\d{1,2})\s*월?\s*(\d{1,2})\s*일?', s)
    return f"{int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}" if m else None


def _yy_to_iso(s):
    """'26.07.17 → 2026-07-17 (2자리 연도)"""
    m = re.match(r"'?(\d{2})\.(\d{1,2})\.(\d{1,2})", s.strip())
    if not m:
        return None
    return f"{2000 + int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
# ============================================================
# [리픽싱 일정 계산 유틸]
# ============================================================
def calculate_refix_schedule(issue_date_str, maturity_date_str, cycle_months):
    """발행일 + 주기×k (만기 전까지). 매번 발행일 기준으로 더해 월말 밀림이 없다(1/31 → 2/28 → 3/31)."""
    if not (issue_date_str and maturity_date_str and cycle_months):
        return []
    try:
        issue_dt = datetime.strptime(issue_date_str, '%Y-%m-%d')
        maturity_dt = datetime.strptime(maturity_date_str, '%Y-%m-%d')
    except Exception:
        return []
    schedules = []
    for chasu in range(1, 51):
        current = issue_dt + relativedelta(months=cycle_months * chasu)
        if current >= maturity_dt:
            break
        schedules.append({'chasu': chasu, 'date': current.strftime('%Y-%m-%d')})
    return schedules


# 시가하락 리픽싱 조항: '…와는 별도로 본 사채 발행 후 매 7개월이 경과한 날을 전환가액 조정일로 하고 …'
#   형식이 공시마다 달라 조항 문장을 찾은 뒤 주기·첫 조정일·나열된 날짜·영업일 보정 여부를 따로 읽는다.
#   '조정일' 문구가 있는 문장만 보므로 이자지급일('발행일로부터 매 3개월이 되는 날(이자지급일)') 같은 오탐이 없다.
_RFX_D = r'(\d{4})\s*년\s*(\d{1,2})\s*월\s*(\d{1,2})\s*일'
_RFX_ANCHOR = re.compile(r'(?:전환|교환|행사)\s*가\s*(?:액|격)\s*(?:의\s*)?조정\s*일\s*로'
                         r'|조정\s*일\s*로\s*(?:한다|하고|하며|정한다|정하고)'
                         r'|개월\s*마다\s*(?:전환|교환|행사)\s*가\s*(?:액|격)\s*(?:을|를)?\s*조정')


def parse_refix_rule(text):
    """→ {'cycle': 개월, 'first': 'YYYY-MM-DD'|'', 'offset': 개월|None, 'listed': [날짜…], 'bizday': bool, 'snippet'}
    또는 None(정기 리픽싱 조항 없음)"""
    if not text:
        return None
    for a in _RFX_ANCHOR.finditer(text[:80000]):
        win = text[max(0, a.start() - 420): a.end() + 80]
        head = win[: a.start() - max(0, a.start() - 420)]
        # 조항 시작: '별도로/별개로' 뒤, 없으면 마지막 마침표·항목번호 뒤
        cut = max(head.rfind('별도로'), head.rfind('별개로'))
        if cut < 0:
            cut = max(head.rfind('. '), head.rfind('다.'))
        sent = win[cut + 1 if cut >= 0 else 0:]
        if not re.search(r'개월|매월|1년|년이', sent):
            continue
        cyc = re.findall(r'매\s*(\d{1,2})\s*개월', sent)
        cycle = int(cyc[-1]) if cyc else None
        if cycle is None:
            m = (re.search(r'(\d{1,2})\s*개월\s*(?:이|가)?\s*(?:경과한|되는|경과하는|해당하는)\s*날\s*(?:\([^)]{0,60}\))?\s*마다', sent)
                 or re.search(r'(\d{1,2})\s*개월\s*마다', sent))
            cycle = int(m.group(1)) if m else (1 if re.search(r'매\s*월', sent) else None)
        if not cycle or not 1 <= cycle <= 12:
            continue
        # 첫 조정일 (명시 날짜), 발행 후 N개월/년 (매 없이)
        fm = re.search(r'(?:되는|경과한|경과하는|해당하는|해당되는)\s*날\s*(?:인|\(|로부터)?\s*' + _RFX_D, sent)
        first = f"{int(fm.group(1)):04d}-{int(fm.group(2)):02d}-{int(fm.group(3)):02d}" if fm else ''
        om = re.search(r'발\s*행\s*(?:일\s*로?\s*부\s*터|\s*후|\s*이\s*후|일\s*이\s*후|일\s*후)\s*(?<!매)(\d{1,2})\s*(개월|년)\s*(?:이|가)?\s*'
                       r'(?:되는|경과한|경과하는|해당하는)', sent)
        offset = None
        if om and not re.search(r'매\s*$', sent[:om.start(1)]):
            offset = int(om.group(1)) * (12 if om.group(2) == '년' else 1)
        # 괄호 안에 조정일을 모두 나열한 공시: '(2027년 4월 29일, 2027년 11월 29일, …)'
        listed = []
        lm = re.search(r'날\s*\(((?:[^()]|\([^()]*\)){0,400})\)', sent)
        if lm:
            ds = re.findall(_RFX_D, lm.group(1))
            if len(ds) >= 2:
                listed = [f"{int(y):04d}-{int(mo):02d}-{int(d):02d}" for y, mo, d in ds]
        bizday = bool(re.search(r'영업일이\s*아닌\s*경우[^)]{0,20}(?:익\s*영업일|다음\s*영업일)', sent))
        return {'cycle': cycle, 'first': first, 'offset': offset, 'listed': listed, 'bizday': bizday,
                'snippet': sent.strip()[-220:]}
    return None


def refix_schedule_from_rule(rule, issue_date_str, maturity_date_str, end_date_str=''):
    """리픽싱 조항 → 조정일 목록 ['YYYY-MM-DD', …]. 전환청구 종료일(end)이 있으면 그날까지만."""
    if not rule or not issue_date_str or not maturity_date_str:
        return []
    try:
        issu = datetime.strptime(issue_date_str, '%Y-%m-%d')
        last = datetime.strptime(maturity_date_str, '%Y-%m-%d') - timedelta(days=1)
        if end_date_str and re.fullmatch(r'\d{4}-\d{2}-\d{2}', end_date_str):
            last = min(last, datetime.strptime(end_date_str, '%Y-%m-%d'))
    except Exception:
        return []
    cyc = rule['cycle']
    if rule.get('listed'):
        dates = [datetime.strptime(d, '%Y-%m-%d') for d in rule['listed']]
    else:
        # 첫 조정일: 명시 날짜 > 발행 후 N개월 > 발행 후 주기. 발행일 기준으로 더해 월말 밀림 방지.
        first_m = rule.get('offset') or cyc
        anchor, start_m = issu, first_m
        if rule.get('first'):
            f = datetime.strptime(rule['first'], '%Y-%m-%d')
            m = (f.year - issu.year) * 12 + f.month - issu.month
            if m > 0 and (issu + relativedelta(months=m)).date() == f.date():
                start_m = m
            elif m > 0 and abs((issu + relativedelta(months=m) - f).days) <= 4:
                start_m = m              # 공시 날짜가 영업일로 미뤄 적힌 경우
            else:
                anchor, start_m = f, 0   # 발행일과 무관한 날짜 → 그 날짜 기준
        dates = []
        for k in range(0, 80):
            d = anchor + relativedelta(months=start_m + cyc * k)
            if d > last:
                break
            dates.append(d)
    # 날짜는 공시 문구 그대로(명목일). 주말·공휴일이면 실제 조정 공시는 다음 영업일로 나오는 경우가 많다
    #   (영업일 보정 문구가 있어도 명목일로 공시한 사례가 있어 일괄 보정하지 않는다).
    return [d.strftime('%Y-%m-%d') for d in dates if d <= last]


def parse_refix_cycle_from_dart(dart_text):
    """(예전 호환) 리픽싱 주기(개월)만"""
    rule = parse_refix_rule(dart_text)
    return rule['cycle'] if rule else None


# ============================================================
# [자본변동 감지]
# ============================================================
def detect_capital_actions(corp_code, days_back=30):
    if not corp_code:
        return []
    actions = []
    capital_keywords = {
        '주식병합': '주식병합', '액면병합': '액면병합', '주식분할': '주식분할',
        '액면분할': '액면분할', '무상증자': '무상증자', '유상증자': '유상증자',
        '무상감자': '감자', '유상감자': '감자', '주식배당': '주식배당', '액면가변경': '액면가변경',
    }
    try:
        bgn_de = (now_kst() - timedelta(days=days_back)).strftime('%Y%m%d')
        end_de = now_kst().strftime('%Y%m%d')
        r = http_get_retry(f"{DART_BASE}/list.json", params={
            'crtfc_key': DART_KEY, 'corp_code': corp_code,
            'bgn_de': bgn_de, 'end_de': end_de, 'page_count': 40,
        }, timeout=10, kind='dart')
        if r is None:
            return []
        data = r.json()
        if data.get('status') not in ('000', '013'):
            return []
        for item in data.get('list', []):
            rpt = item.get('report_nm', '')
            if '[첨부정정]' in rpt or '[첨부추가]' in rpt:
                continue
            matched_type = None
            for kw, action_type in capital_keywords.items():
                if kw in rpt:
                    matched_type = action_type
                    break
            if not matched_type:
                continue
            rcept_no = item.get('rcept_no', '')
            rcept_dt = item.get('rcept_dt', '')
            fmt_dt = f"{rcept_dt[:4]}-{rcept_dt[4:6]}-{rcept_dt[6:]}" if len(rcept_dt) == 8 else rcept_dt
            actions.append({
                'date': fmt_dt, 'type': matched_type, 'report_name': rpt,
                'rcept_no': rcept_no,
                'link': f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcept_no}",
            })
    except Exception as e:
        print(f"  ⚠ 자본변동 감지 실패 (corp_code={corp_code}): {e}")
    return actions


def detect_all_capital_actions(holdings_with_corp_code, days_back=30):
    print(f"\n🔍 자본변동 감지 시작 ({days_back}일 전부터)...")
    unique_corps = {}
    for name, corp_code, isin in holdings_with_corp_code:
        if corp_code and corp_code not in unique_corps:
            unique_corps[corp_code] = (name, isin)
    all_actions = {}
    detected_count = 0
    items = list(unique_corps.items())
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        found = list(pool.map(lambda kv: detect_capital_actions(kv[0], days_back), items))
    for (corp_code, (name, isin)), actions in zip(items, found):
        if actions:
            all_actions[name] = actions
            detected_count += len(actions)
            for a in actions:
                print(f"  📢 {name}: {a['type']} ({a['date']}) - {a['report_name']}")
    print(f"  → 총 {detected_count}건 감지 (대상 {len(unique_corps)}개 발행사)")
    return all_actions


# ============================================================
# [DART 파싱]
# ============================================================
def get_dart_info_by_stock_code(stock_code):
    return DART_CORP_DICT.get(stock_code, ''), DART_CORP_NAME_DICT.get(stock_code, '')


ISSUE_KWS_BY_TYPE = {
    'CB': ['전환사채권발행결정'],
    'EB': ['교환사채권발행결정'],
    'BW': ['신주인수권부사채권발행결정'],
}
ALL_ISSUE_KWS = ['전환사채권발행결정', '교환사채권발행결정', '신주인수권부사채권발행결정']


def doc_hosu(text):
    """발행결정 공시 본문의 회차. 예: '1. 사채의 종류 회차 10 종류 무기명식 ...' → '10'.
    못 찾으면 ''."""
    if not text:
        return ''
    for pat in [
        r'사채의\s*종류\s*\(?\s*회\s*차\s*\)?\s*[:：]?\s*(?:제\s*)?(\d{1,3})(?!\d)',
        r'제\s*(\d{1,3})\s*회\s*(?:차\s*)?(?:무기명|기명|무보증|사모|공모|이권부|분리|비분리)',
    ]:
        m = re.search(pat, text)
        if m:
            return str(int(m.group(1)))
    return ''


def doc_payment_date(text):
    """발행결정 공시 본문의 납입일(YYYY-MM-DD). 못 찾으면 ''."""
    if not text:
        return ''
    m = re.search(r'납\s*입\s*일\s*[:：]?\s*(\d{4})\s*[년.\-]\s*(\d{1,2})\s*[월.\-]\s*(\d{1,2})', text)
    if not m:
        return ''
    return f"{int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"


def _days_apart(a, b):
    try:
        return abs((datetime.strptime(a, '%Y-%m-%d') - datetime.strptime(b, '%Y-%m-%d')).days)
    except Exception:
        return 9999


def choose_disclosures(candidates, want_hosu, issu_dt_str, text_of):
    """후보 공시 중 이 채권의 것을 고른다.
    candidates: [(kind, rcept_no, report_nm)], kind = 'correction' | 'original' | 'attach'
    text_of: rcept_no → 본문 텍스트
    반환: (correction_no, original_no, status)
      status: verified(회차 또는 납입일 확인) / unverified(확인 못 함) / mismatch(다른 회차뿐)"""
    checked = []
    for kind, rno, rpt in candidates:
        text = text_of(rno)
        checked.append((kind, rno, rpt, doc_hosu(text), doc_payment_date(text)))
    pay_ok = [c for c in checked if c[4] and _days_apart(c[4], issu_dt_str) <= 7]
    if want_hosu:
        match = [c for c in checked if c[3] == want_hosu]
        unknown = [c for c in checked if not c[3]]
        if match:
            pool, status = match, 'verified'
        elif unknown:
            unknown_pay = [c for c in unknown if c in pay_ok]
            pool, status = (unknown_pay, 'verified') if unknown_pay else (unknown, 'unverified')
        else:
            found = sorted({c[3] for c in checked})
            print(f"  ⛔ 공시 회차 불일치: 이 채권 {want_hosu}회, 공시 {', '.join(found)}회 → DART 값 사용 안 함")
            return '', '', 'mismatch'
    else:
        pool, status = (pay_ok, 'verified') if pay_ok else (checked, 'unverified')
    correction = next((c[1] for c in pool if c[0] == 'correction'), '')
    original = (next((c[1] for c in pool if c[0] == 'original'), '')
                or next((c[1] for c in pool if c[0] == 'attach'), ''))
    for c in pool:
        if c[1] in (correction, original):
            label = {'correction': '기재정정', 'original': '원본', 'attach': '첨부추가'}[c[0]]
            print(f"  📄 {label}: {c[2]} ({c[1]}) 회차={c[3] or '?'} 납입일={c[4] or '?'}")
    return correction, original, status


def dart_search_cb_disclosure(corp_code, issu_dt_str, bond_type='', hosu=''):
    """반환: (correction_no, original_no, status)
    status: verified / unverified / mismatch / none(공시 없음) / http_fail(조회 실패)"""
    want_hosu = str(int(hosu)) if hosu and str(hosu).isdigit() else ''
    kws = ISSUE_KWS_BY_TYPE.get(bond_type, ALL_ISSUE_KWS)
    any_ok = False
    try:
        issu_date = datetime.strptime(issu_dt_str, '%Y-%m-%d')
        bgn_de = (issu_date - timedelta(days=90)).strftime('%Y%m%d')
        end_de = (issu_date + timedelta(days=30)).strftime('%Y%m%d')
        for pblntf_ty in ['B', '']:
            params = {'crtfc_key': DART_KEY, 'corp_code': corp_code,
                      'bgn_de': bgn_de, 'end_de': end_de, 'page_count': 40}
            if pblntf_ty:
                params['pblntf_ty'] = pblntf_ty
            r = http_get_retry(f"{DART_BASE}/list.json", params=params, timeout=10, kind='dart')
            if r is None:
                continue
            data = r.json()
            label = "B타입" if pblntf_ty else "전체타입"
            print(f"  🌐 DART list({label}): {data.get('status')} ({bgn_de}~{end_de})")
            if data.get('status') not in ('000', '013'):
                continue
            any_ok = True
            items = data.get('list', [])
            candidates = []
            for item in items:
                rpt = item.get('report_nm', '')
                rcept_no = item.get('rcept_no', '')
                if '[첨부정정]' in rpt or not any(kw in rpt for kw in kws):
                    continue
                if '[기재정정]' in rpt:
                    kind = 'correction'
                elif '[첨부추가]' in rpt:
                    kind = 'attach'
                else:
                    kind = 'original'
                candidates.append((kind, rcept_no, rpt))
            print(f"  📋 공시 {len(items)}건 중 {bond_type or '메자닌'} 발행결정 {len(candidates)}건 ({label})")
            if not candidates:
                continue
            return choose_disclosures(candidates, want_hosu, issu_dt_str, _parse_document_text)
        print("  ℹ 발행결정 공시 없음")
    except Exception as e:
        print(f"  ⚠ DART 공시검색 실패: {e}")
    return '', '', ('none' if any_ok else 'http_fail')


def _doc_cache():
    """공시 본문 캐시 — 종목 조회를 동시에 돌리므로 스레드마다 따로 둔다."""
    c = getattr(_TLS, 'doc_cache', None)
    if c is None:
        c = _TLS.doc_cache = {}
    return c


def strip_correction_table(text):
    """기재정정 공시는 맨 앞에 '정정사항' 표(정정전/정정후 값이 섞여 있음)가 있고 그 뒤에 정정된 본문 전체가 온다.
    표의 정정전 값(예: 최저 조정가액 '-' 또는 옛 값)을 읽지 않도록 본문 시작('1. 사채의 종류')부터만 쓴다."""
    if not text or not re.search(r'정\s*정\s*사\s*항', text[:5000]):
        return text
    pos = [m.start() for m in re.finditer(r'1\s*\.\s*사\s*채\s*의\s*종\s*류', text)]
    return text[pos[-1]:] if pos else text


def _parse_document_text(rcept_no):
    """공시 본문 텍스트(기재정정이면 정정사항 표를 뺀 본문). 같은 공시를 다시 받지 않도록 캐시."""
    if not rcept_no:
        return ''
    cache = _doc_cache()
    if rcept_no in cache:
        return cache[rcept_no]
    text = strip_correction_table(_fetch_document_text(rcept_no))
    if len(cache) > 40:
        cache.clear()
    cache[rcept_no] = text
    return text


def _fetch_document_text(rcept_no):
    r = http_get_retry(f"{DART_BASE}/document.xml",
                       params={'crtfc_key': DART_KEY, 'rcept_no': rcept_no},
                       timeout=30, kind='dart')
    if r is None:
        return ''
    try:
        z = zipfile.ZipFile(io.BytesIO(r.content))
        for fname in z.namelist():
            if not any(fname.endswith(ext) for ext in ['.xml', '.html', '.htm']):
                continue
            raw = z.read(fname)
            for enc in ['utf-8', 'euc-kr', 'cp949']:
                try:
                    text = raw.decode(enc)
                    break
                except Exception:
                    continue
            else:
                continue
            clean = re.sub(r'<[^>]+>', ' ', text)
            clean = re.sub(r'&nbsp;', ' ', clean)
            clean = re.sub(r'\s+', ' ', clean)
            return clean
    except Exception as e:
        print(f"  ⚠ 문서 로드 실패 ({rcept_no}): {e}")
    return ''


# ============================================================
# [v3.1 가액조정 공시 반영 — 리픽싱·주식병합·분할·무상증자·할인발행]
# ============================================================
# SEIBRO 행사가액은 늦게 바뀌는 일이 잦다(공시 후 몇 달째 예전 값). 반대로 주식병합·합병처럼 가액조정 공시 없이
# 바뀌는 경우는 SEIBRO가 먼저 반영한다. 그래서
#   ① 발행일 이후 발행사의 '전환가액의조정/교환가액의조정/행사가액의조정' 공시에서 이 회차의 조정 이력을 모은다.
#   ② SEIBRO 값이 이력의 옛 값이면(미갱신) 최신 공시값을 쓰고, 이력에 없는 값인데 그 뒤 자본변동 공시가 있으면
#      SEIBRO 값을 쓴다.
#   ③ 플로어(최저조정가액)는 시가 하락·상승 조정으로는 안 바뀌고, 병합·분할·무상증자·할인발행 등으로 가액이
#      조정되면 같은 비율로 조정된다(표준 약관: '발행 당시 전환가액(…이미 조정한 경우 이를 감안한 가격)의 70%').
#      공시에 조정 한도가 적혀 있으면 그 값이 우선이고, 시가하락 조정이 한도에 닿았으면 그 값이 곧 한도다.
ADJ_NUM = r'([0-9][0-9,]*(?:\.[0-9]+)?)'
CAP_RATIO_TITLE_RE = re.compile(r'주식병합결정|주식분할결정|무상증자결정|유무상증자결정|감자결정')
_CAP_D = r'(\d{4})\s*(?:-|\.|년)\s*(\d{1,2})\s*(?:-|\.|월)\s*(\d{1,2})\s*일?'


def _cap_last_date(t, label):
    """'<label> 날짜' 중 마지막(정정 공시는 정정표 뒤 본문이 마지막) → YYYY-MM-DD"""
    out = ''
    for m in re.finditer(label + r'\s*' + _CAP_D, t or ''):
        out = f"{m.group(1)}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    return out


def _cap_shares(sec, label):
    """'<label> 보통주식 (주) X 기타주식 (주) Y' → X+Y (종류주식 포함 발행주식총수)"""
    m = re.search(label + r'\s*(?:\(\s*주\s*\))?\s*보통\s*주식\s*\(?\s*주\s*\)?\s*([0-9,]+)\s*'
                  r'(?:(?:기타|종류)\s*주식\s*\(?\s*주\s*\)?\s*([0-9,]+|-))?', sec)
    if not m:
        return None
    return (_adj_n(m.group(1)) or 0) + (_adj_n(m.group(2)) or 0)


def parse_capital_doc(text, title=''):
    """자본변동 결정 공시 → {'kind', 'ratio'(가액에 곱할 비율), 'date'(효력·기준일), 'decided', 'exact'} 또는 None.
    병합·분할: 1주당 가액 변경 비율 / 무상증자: A/(A+B) / 유무상증자: 유상(할인율로 시가 역산, 근사)×무상 /
    감자: 감자 전/후 주식수 (자기주식 소각·유상감자는 주당 가치 그대로라 None)."""
    title = re.sub(r'\s+', '', title or '')
    if not text or re.search(r'자회사|종속회사', title):
        return None
    t = re.sub(r'\s+', ' ', text)
    decided = _cap_last_date(t, r'이사회\s*결의일\s*(?:\(\s*결정일\s*\))?')
    if re.search(r'주식병합결정|주식분할결정', title):
        m = None
        for m in re.finditer(r'(?:병합|분할)\s*전\s*(?:병합|분할)\s*후\s*1\s*주당\s*가액\s*\(\s*원\s*\)\s*([0-9,]+)\s+([0-9,]+)', t):
            pass
        a, b = (_adj_n(m.group(1)), _adj_n(m.group(2))) if m else (None, None)
        if not a or not b:
            return None
        return {'kind': '병합' if '병합' in title else '분할', 'ratio': b / a,
                'date': _cap_last_date(t, r'신주의\s*효력\s*발생일'), 'decided': decided, 'exact': True}
    if '감자결정' in title:
        if re.search(r'감자\s*방법\s*[^0-9]{0,30}(?:소각|유상)|이익\s*소각|자기\s*주식\s*(?:\(\s*보통주\s*\)\s*)?[^.]{0,40}소각', t):
            return None
        m = None
        for m in re.finditer(r'감자\s*전후\s*발행\s*주식수\s*구\s*분\s*감자\s*전\s*\(\s*주\s*\)\s*감자\s*후\s*\(\s*주\s*\)\s*'
                             r'보통\s*주식\s*\(\s*주\s*\)\s*([0-9,]+)\s+([0-9,]+)', t):
            pass
        a, b = (_adj_n(m.group(1)), _adj_n(m.group(2))) if m else (None, None)
        if not a or not b:
            return None
        return {'kind': '감자', 'ratio': a / b, 'date': _cap_last_date(t, r'감자\s*기준일'), 'decided': decided, 'exact': True}
    if '유무상증자결정' in title:
        i = t.rfind('유무상증자 결정')
        body = t[i:] if i >= 0 else t
        j = body.find('무상증자 1. 신주의 종류와 수')
        up, mu = (body[:j], body[j:]) if j >= 0 else (body, '')
        r_mu = None
        if mu:
            b2, a2 = _cap_shares(mu, r'1\.\s*신주의\s*종류와\s*수'), _cap_shares(mu, r'3\.\s*증자전\s*발행주식총수')
            r_mu = a2 / (a2 + b2) if a2 and b2 else None
        b1, a1 = _cap_shares(up, r'1\.\s*신주의\s*종류와\s*수'), _cap_shares(up, r'3\.\s*증자전\s*발행주식총수')
        disc = re.search(r'할인율\s*(?:을|은|는|:)?\s*([0-9]{1,2}(?:\.[0-9]+)?)\s*%', t)
        # 조정 산식 {A + B×(발행가/시가)}/(A+B): 시가는 '발행가 = 기준주가×(1-할인율)'로 역산(근사)
        r_up = (a1 + b1 * (1 - float(disc.group(1)) / 100)) / (a1 + b1) if a1 and b1 and disc else None
        return {'kind': '유무상', 'ratio': r_up * r_mu if r_up and r_mu else None,
                'date': (_cap_last_date(mu, r'신주배정기준일') if mu else '') or _cap_last_date(up, r'납입일'),
                'decided': decided, 'exact': False}
    if '무상증자결정' in title:
        i = t.rfind('결정 1. 신주의 종류와 수')
        body = t[i:] if i >= 0 else t
        b, a = _cap_shares(body, r'1\.\s*신주의\s*종류와\s*수'), _cap_shares(body, r'3\.\s*증자전\s*발행주식총수')
        return {'kind': '무상', 'ratio': a / (a + b) if a and b else None,
                'date': _cap_last_date(body, r'신주배정기준일'), 'decided': decided, 'exact': True}
    return None


def dedupe_cap_events(evs):
    """같은 결정(종류·이사회결의일)의 원본·정정 공시 → 마지막(정정) 것만. evs: [(접수번호, 결과)]"""
    best = {}
    for rno, ev in sorted(evs, key=lambda x: x[0]):
        if ev:
            best[(ev['kind'], ev.get('decided') or ev.get('date'))] = ev
    return sorted(best.values(), key=lambda e: e.get('date') or '')


def expected_price(init, issu_dt, events, cap_events, today):
    """마지막 조정 공시 가액(없으면 발행 당시 가액) × 그 뒤 효력이 생긴 자본변동 비율 → 공시로 계산한 현재 가액.
    반환 (가액, 반영한 자본변동, 모두 정확한 비율인지) 또는 None"""
    past = [e for e in events if e['date'] <= today]
    base, bdate = (past[-1]['post'], past[-1]['date']) if past else (_adj_n(init), issu_dt)

    def _already(c):
        # 회사가 이 자본변동에 따른 조정 공시를 따로 냈으면(같은 비율, 한 달 안) 이미 반영된 것
        for e in past:
            if e.get('market') or not e.get('pre') or not c.get('ratio'):
                continue
            try:
                gap = abs((datetime.strptime(e['date'], '%Y-%m-%d') - datetime.strptime(c['date'], '%Y-%m-%d')).days)
            except Exception:
                continue
            if gap <= 31 and abs(e['post'] / e['pre'] / c['ratio'] - 1) <= 0.02:
                return True
        return False
    caps = [c for c in cap_events if c.get('date') and bdate < c['date'] <= today and not _already(c)]
    if not base or not caps or any(not c.get('ratio') for c in caps):
        return None
    v = float(base)
    for c in caps:
        v = math.ceil(v * c['ratio'] - 1e-6)      # 조정 후 가액 원단위 미만 절상
    return v, caps, all(c.get('exact') for c in caps)


def reconcile_price(cur, src, init_price, issu_dt, events, cap_events, today):
    """SEIBRO(없으면 시트) 행사가와 공시로 계산한 가액을 맞춰 본다.
    - 1% 이내로 같음 → 그대로(SEIBRO가 공식 값)
    - 행사가가 없거나 자본변동 반영 전 값(직전 공시 가액 그대로) → 공시 비율로 계산한 값
    - 둘 다 아님 → SEIBRO 값(할인발행 등 공시에 없는 조정까지 반영된 것으로 봄)
    반환 {'price', 'note'} 또는 None(바꿀 것 없음)"""
    r = expected_price(init_price, issu_dt, events, cap_events, today)
    if not r:
        return None
    E, used, exact = r
    S = _adj_n(cur)
    past = [e for e in events if e['date'] <= today]
    base = past[-1]['post'] if past else _adj_n(init_price)
    what = ', '.join(f"{c['kind']}({c['date']})" for c in used)
    if S and abs(S - E) <= E * 0.01:
        return None
    if not S or (base and abs(S - base) <= max(1.0, base * 0.0006)):
        why = f"{src} 행사가 {cur}는 {what} 반영 전 값" if S else "행사가 없음"
        return {'price': _won(E), 'note': f"{why} → 공시 비율로 계산 {_won(E)}{'' if exact else '(근사)'}"}
    return {'price': cur, 'note': f"공시로 계산한 값 {_won(E)}({what})과 다름 → {src} 값 {cur} 사용(공시에 없는 조정 반영 추정)"}


RFXG_RESTATE_RE = re.compile(r'감안|조정된\s*(?:전환|행사|교환)?\s*가(?:액|격)|이미\s*(?:하향|상향)?\s*(?:또는\s*상향\s*)?조정'
                             r'|5\s*-\s*23\s*조')
ADJ_TITLE_RE = re.compile(r'(?:전환|교환|행사)가액[가-힣ㆍ]*조정')
ADJ_CAPITAL_RE = re.compile(r'주식병합|액면병합|주식분할|액면분할|무상증자|감자|합병|권리락|주식배당')
ADJ_MARKET_RE = re.compile(r'시가|주가\s*(?:하락|상승)|리픽싱|하향\s*조정|상향\s*조정|평균\s*주가')
ADJ_NONMARKET_RE = re.compile(r'병합|분할|무상|감자|합병|주식\s*배당|액면')   # '시가하락(주식병합 비율 반영)' 같은 혼합 사유
ADJ_PARSER_VER = 'a1'
_FLOOR_LABEL = (r'(?:최저\s*조정\s*(?:한도|가액|가격)|조정\s*최저\s*한도|최저\s*한도\s*액?'
                r'|리픽싱\s*(?:하한|한도)\s*(?:가격|가액)?|조정\s*하한\s*(?:가격|가액)?'
                r'|최초\s*(?:전환|교환|행사)\s*가액의\s*한도|(?<!최고)(?<!최고 )조정\s*한도)')
ADJ_FLOOR_RE = re.compile(_FLOOR_LABEL + r'\s*(?:\([^)]{0,40}\))?\s*(?:"?\s*라\s*한다\s*\)?)?\s*[:：]?\s*'
                          + ADJ_NUM + r'\s*원')
ADJ_FLOOR_DOWN_RE = re.compile(r'한도\s*[:：]?\s*상향\s*[0-9,]+\s*원\s*/\s*하향\s*[:：]?\s*' + ADJ_NUM + r'\s*원')
ADJ_FLOOR_HOSU_RE = re.compile(r'(\d{1,3})\s*회차?\s*[:：]?\s*(?:[0-9,]+\s*원\s*)?\(?\s*리픽싱\s*상한\s*[0-9,]+\s*원\s*/\s*'
                               r'리픽싱\s*하한\s*' + ADJ_NUM)


def _adj_n(s):
    try:
        return float(str(s).replace(',', ''))
    except Exception:
        return None


def parse_adjust_doc(text):
    """가액조정 공시 본문 → {'rows': [[회차, 조정전, 조정후]], 'reason', 'date', 'floor', 'floors': {회차: 한도}}"""
    out = {'rows': [], 'reason': '', 'date': '', 'floor': None, 'floors': {}}
    if not text:
        return out
    t = re.sub(r'\s+', ' ', text)
    m = re.search(r'조정에\s*관한\s*사항\s*회차\s*(?:상장\s*여부\s*)?조정\s*전\s*[가-힣ㆍ\s]*가액\s*\(\s*원\s*\)\s*'
                  r'조정\s*후\s*[가-힣ㆍ\s]*가액\s*\(\s*원\s*\)(.{0,800}?)'
                  r'(?:\d\s*\.\s*[가-힣ㆍ\s]{0,20}가능|\d\s*\.\s*조정\s*사유)', t)
    if m:
        for r in re.finditer(r'(?:제\s*)?(\d{1,3})\s*(?:회차?)?\s*(?:비상장|상장|-)?\s*' + ADJ_NUM + r'\s+' + ADJ_NUM,
                             m.group(1)):
            pre, post = _adj_n(r.group(2)), _adj_n(r.group(3))
            if pre and post and pre > 10 and post > 10:
                out['rows'].append([str(int(r.group(1))), pre, post])
    m = re.search(r'조정\s*사유\s*(.{2,160}?)\s*\d\s*\.\s*조정\s*근거', t)
    if m:
        out['reason'] = m.group(1).strip()
    m = re.search(r'조정\s*가액\s*적용일\s*(\d{4})\s*[-.년]\s*(\d{1,2})\s*[-.월]\s*(\d{1,2})', t)
    if m:
        out['date'] = f"{int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    for mm in ADJ_FLOOR_HOSU_RE.finditer(t):
        v = _adj_n(mm.group(2))
        if v and v > 10:
            out['floors'][str(int(mm.group(1)))] = v      # 같은 회차가 또 나오면 뒤(조정 후) 값
    mm = ADJ_FLOOR_DOWN_RE.search(t) or ADJ_FLOOR_RE.search(t)
    if mm and _adj_n(mm.group(1)) and _adj_n(mm.group(1)) > 10:
        out['floor'] = _adj_n(mm.group(1))
    if re.search(r'조정\s*후\s*[가-힣]*가액은\s*리픽싱\s*하한', t) and out['rows']:
        out['floor'] = out['rows'][0][2]
    return out


def adjust_events_from_docs(docs, hosu, init_price=''):
    """docs: [(rcept_no, 접수일 'YYYY-MM-DD', parse_adjust_doc 결과)] → 이 회차의 조정 이력(적용일 순).
    같은 적용일 공시가 여럿이면(정정공시) 접수번호가 큰 것. 공시 회차 번호가 SEIBRO 회차와 다르게 적힌 경우
    (예: 사모 '제1회'), 회차가 하나뿐인 공시의 조정 전 가액이 직전 가액과 같으면 같은 사채로 본다."""
    want = str(int(hosu)) if str(hosu).isdigit() else ''
    if not want:
        return []
    cur = _adj_n(init_price)
    by_date = {}
    # 회차 번호로 찾을 수 있는 공시가 하나라도 있으면 번호로만 매칭(같은 최초가의 다른 회차와 섞이지 않게)
    can_guess = not any(r[0] == want for _, _, p in docs for r in p.get('rows', []))
    for rcept_no, rdt, p in sorted(docs, key=lambda d: ((d[2].get('date') or d[1]), d[0])):
        allrows = p.get('rows', [])
        rows = [r for r in allrows if r[0] == want]
        guessed = False
        if not rows and can_guess and cur and len(allrows) == 1 \
                and abs(allrows[0][1] - cur) <= max(1.0, cur * 0.0006):
            rows, guessed = allrows, True
        if not rows:
            continue
        hosus = {r[0] for r in allrows}
        floor = p.get('floors', {}).get(rows[-1][0]) or (p.get('floor') if len(hosus) == 1 else None)
        _, pre, post = rows[-1]
        if floor and floor > post * 1.002:
            floor = None          # 한도가 조정 후 가액보다 높을 수 없다 → 다른 값을 읽은 것
        date = p.get('date') or rdt
        ev = {'date': date, 'pre': pre, 'post': post, 'reason': p.get('reason', ''), 'floor': floor,
              'market': bool(ADJ_MARKET_RE.search(p.get('reason', ''))
                             and not ADJ_NONMARKET_RE.search(p.get('reason', ''))),
              'rcept_no': rcept_no, 'guessed': guessed}
        if date not in by_date or rcept_no > by_date[date]['rcept_no']:
            by_date[date] = ev
        cur = post
    return [by_date[d] for d in sorted(by_date)]


def _refix_pct(floor0, init, none=False):
    """발행 당시 플로어 ÷ 최초 가액 → 0.70 같은 비율 (5% 단위로 맞춤). 모르면 None."""
    f, i = _adj_n(floor0), _adj_n(init)
    if none or not f or not i:
        return None
    for k in range(10, 21):
        if abs(i * k * 0.05 - f) <= 1.0:
            return round(k * 0.05, 2)
    return round(f / i, 3) if 0.3 < f / i <= 1 else None


def _won(x):
    return f"{int(math.ceil(round(x, 6) - 1e-9)):,}"


def _snap_ratio(r):
    """병합·분할·무상증자 비율은 보통 간단한 분수(1/2, 5, 4/5 …) — 반올림된 가액으로 구한 비율을 바로잡는다."""
    for q in range(1, 11):
        p = round(r * q)
        if p and abs(p / q - r) <= r * 0.0005:
            return p / q
    return r


def apply_adjustments(seibro_price, base_floor, no_floor, events, capital_dates, today, init_price='', issu_dt=''):
    """조정 이력으로 현재 행사가액·플로어 계산.
    반환: {'price', 'floor', 'notes'(참고), 'checks'(확인필요), 'capital'(자본변동 비율 반영 여부)}"""
    out = {'price': seibro_price, 'floor': base_floor, 'notes': [], 'checks': [], 'capital': False}
    S = _adj_n(seibro_price)
    init = _adj_n(init_price)
    floor0 = None if no_floor else _adj_n(base_floor)
    near = lambda a, b: abs(a - b) <= max(1.0, b * 0.0006)
    # 플로어 = (발행 당시 가액 × 자본변동 비율 누계) × 비율(70% 등). 비율을 못 구하면 플로어 × 누계.
    pct = None
    if floor0 and init:
        for k in range(10, 21):
            if abs(init * k * 0.05 - floor0) <= 1.0:
                pct = k * 0.05
                break
    base = ('init', init, pct) if pct else ('floor', floor0, 1.0)
    R = 1.0

    def cur_floor():
        if not base[1]:
            return None
        return base[1] * R * base[2]

    def scale(r):
        nonlocal R
        R *= _snap_ratio(r)
        out['capital'] = True

    past = [e for e in events if e['date'] <= today]
    if not past:
        caps = [d for d in capital_dates if issu_dt and issu_dt <= d <= today]
        if S and init and caps and floor0 and (S > init * 1.001 or S < floor0 * 0.999):
            # 조정 공시 없이 가액만 바뀜(병합·분할·무상증자 등) → 플로어도 같은 비율
            scale(S / init)
            out['floor'] = _won(cur_floor())
            out['notes'].append(f"조정공시 없이 행사가 {seibro_price}(최초 {init_price}) — 자본변동({caps[0]}) 비율로 "
                                f"플로어 {base_floor}→{out['floor']}")
        elif no_floor and S:
            out['floor'] = seibro_price
        return out
    prev = init if init else None
    for e in past:
        if prev is not None and not near(e['pre'], prev):
            scale(e['pre'] / prev)        # 공시 사이에 가액이 바뀜(이 회차 공시가 따로 없던 할인발행·무상증자 등)
        if not e['market']:
            scale(e['post'] / e['pre'])
        f = cur_floor()
        if e.get('floor'):
            base, R = ('floor', e['floor'], 1.0), 1.0
        elif e['market'] and f and e['post'] < e['pre'] and e['post'] <= f * 1.003:
            base, R = ('floor', e['post'], 1.0), 1.0     # 시가하락 조정이 한도에 닿음 → 그 값이 실제 한도
        prev = e['post']
    last = past[-1]
    out['last_date'] = last['date']
    vals = [v for e in past for v in (e['pre'], e['post'])]
    if any(e.get('guessed') for e in past):
        print('  ↳ 조정공시 회차 번호가 달라 가액 연속성으로 매칭')
    if not S:
        price = last['post']
        out['notes'].append(f"행사가 SEIBRO 없음 → {last['date']} 조정공시 {_won(price)}")
    elif near(S, last['post']):
        price = S
    elif any(near(S, v) for v in vals) or (init and near(S, init)):
        price = last['post']
        out['notes'].append(f"행사가 SEIBRO {seibro_price} 미갱신 → {last['date']} 조정공시 {_won(price)}")
    else:
        price = S
        caps = sorted(d for d in capital_dates if last['date'] <= d <= today)
        if caps:
            scale(S / last['post'])
            out['notes'].append(f"{last['date']} 조정공시({_won(last['post'])}) 뒤 자본변동({caps[0]}) → "
                                f"현재 행사가 {seibro_price} 사용")
        else:
            out['checks'].append(f"행사가 SEIBRO {seibro_price} ≠ 최근 조정공시 {_won(last['post'])}({last['date']})")
    floor = price if no_floor else cur_floor()
    # 플로어가 행사가보다 높게 나와도 깎지 않는다: 계약에 따라 할인발행·무상증자로 행사가가 리픽싱 한도 밑으로
    # 내려가도 한도는 그대로일 수 있다. 값은 계산대로 두고 Y열 '플로어>행사가' 확인으로 알린다.
    out['price'] = _won(price)
    out['floor'] = _won(floor) if floor else base_floor
    if out['capital'] and not no_floor and out['floor'] != base_floor:
        out['notes'].append(f"플로어 {base_floor or '?'}→{out['floor']} (병합·분할·증자 등 가액조정 비율 반영)")
    return out


ADJ_CACHE_FILE = os.environ.get('ADJ_CACHE_FILE', 'adjust_cache.json')
_ADJ_CACHE = {}           # '파서버전:접수번호' → parse_adjust_doc 결과 (공시는 바뀌지 않으므로 실행 간 재사용)
_ADJ_LIST = {}            # (corp_code, 시작일) → 공시 목록 (같은 발행사 여러 회차가 같이 씀)
_ADJ_LOCK = threading.Lock()


def load_adjust_cache():
    global _ADJ_CACHE
    try:
        with open(ADJ_CACHE_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        _ADJ_CACHE = {k: v for k, v in data.items() if k.startswith(ADJ_PARSER_VER + ':')}
        print(f"  ♻ 가액조정 공시 캐시 {len(_ADJ_CACHE)}건")
    except Exception:
        _ADJ_CACHE = {}


def save_adjust_cache():
    try:
        with _ADJ_LOCK:
            data = dict(_ADJ_CACHE)
        with open(ADJ_CACHE_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False)
    except Exception as e:
        print(f"  ⚠ 가액조정 캐시 저장 실패: {e}")


def dart_list_since(corp_code, bgn_de, max_pages=6, pblntf_ty=''):
    """발행사의 bgn_de 이후 전체 공시 목록(최신순). 실패면 None. pblntf_ty='I' 면 거래소 공시만."""
    key = (corp_code, bgn_de, pblntf_ty)
    with _ADJ_LOCK:
        if key in _ADJ_LIST:
            return _ADJ_LIST[key]
    items, page = [], 1
    while page <= max_pages:
        r = http_get_retry(f"{DART_BASE}/list.json", params={
            'crtfc_key': DART_KEY, 'corp_code': corp_code, 'bgn_de': bgn_de,
            'end_de': now_kst().strftime('%Y%m%d'), 'page_no': page, 'page_count': 100,
            **({'pblntf_ty': pblntf_ty} if pblntf_ty else {}),
        }, timeout=15, kind='dart')
        if r is None:
            return None
        try:
            data = r.json()
        except Exception:
            return None
        if data.get('status') == '013':
            break
        if data.get('status') != '000':
            return None
        items += data.get('list', [])
        if page >= int(data.get('total_page', 1) or 1):
            break
        page += 1
    with _ADJ_LOCK:
        _ADJ_LIST[key] = items
    return items


def _listed_with_cache(corp_code, bgn):
    """발행사의 bgn 이후 공시 목록 + 실행 사이에 누적 보관한 가액조정·자본변동 공시. 목록 조회 실패면 None.
    DART 목록이 일시적으로 비거나 일부만 와도 전에 본 공시를 놓치지 않는다(놓치면 낮아진 플로어·행사가가 되돌아감)."""
    items = dart_list_since(corp_code, bgn)
    if items is None:
        return None
    note_rename_items(items)
    ck_list = f"{ADJ_PARSER_VER}:list:{corp_code}"
    rel = [{'rcept_no': it.get('rcept_no', ''), 'rcept_dt': it.get('rcept_dt', ''), 'report_nm': it.get('report_nm', '')}
           for it in items if ADJ_TITLE_RE.search(it.get('report_nm', '')) or ADJ_CAPITAL_RE.search(it.get('report_nm', ''))]
    with _ADJ_LOCK:
        kept = list(_ADJ_CACHE.get(ck_list) or [])
        have = {x['rcept_no'] for x in rel}
        merged = rel + [x for x in kept if x.get('rcept_no') not in have]
        _ADJ_CACHE[ck_list] = merged
    seen = {it.get('rcept_no') for it in items}
    return list(items) + [x for x in merged if x['rcept_no'] not in seen and x.get('rcept_dt', '') >= bgn]


def _cached_doc(prefix, rno, parse):
    ck = f"{ADJ_PARSER_VER}:{prefix}{rno}"
    with _ADJ_LOCK:
        parsed = _ADJ_CACHE.get(ck)
    if parsed is None:
        text = _fetch_document_text(rno)
        if not text:
            return None
        parsed = parse(text)
        with _ADJ_LOCK:
            _ADJ_CACHE[ck] = parsed
    return parsed


def fetch_adjust_history(corp_code, issu_dt, hosu, init_price='', cap_corp=''):
    """발행일 이후 가액조정 공시 → (이 회차 조정 이력, 자본변동 공시일 목록, 자본변동 비율 이벤트). 목록 조회 실패면 None.
    cap_corp: 자본변동을 볼 회사(교환사채는 교환대상 회사). '' = 발행사, 'NONE' = 모름(자본변동 반영 안 함)."""
    if not corp_code or not _is_date(issu_dt) or not str(hosu).isdigit():
        return None
    bgn = issu_dt.replace('-', '')
    items = _listed_with_cache(corp_code, bgn)
    if items is None:
        return None
    if cap_corp in ('', corp_code):
        cap_items = items
    elif cap_corp == 'NONE':
        cap_items = []
    else:
        cap_items = _listed_with_cache(cap_corp, bgn)
        if cap_items is None:
            return None
    docs = []
    for it in items:
        nm = it.get('report_nm', '')
        if not ADJ_TITLE_RE.search(nm) or '전환주식' in nm:
            continue
        rdt = it.get('rcept_dt', '')
        rdt = f"{rdt[:4]}-{rdt[4:6]}-{rdt[6:]}" if len(rdt) == 8 else rdt
        rno = it.get('rcept_no', '')
        parsed = _cached_doc('', rno, parse_adjust_doc)
        if parsed is not None:
            docs.append((rno, rdt, parsed))
    caps, cap_docs = set(), []
    for it in cap_items:
        nm = it.get('report_nm', '')
        if not ADJ_CAPITAL_RE.search(nm) or '[첨부정정]' in nm:
            continue
        rdt = it.get('rcept_dt', '')
        caps.add(f"{rdt[:4]}-{rdt[4:6]}-{rdt[6:]}" if len(rdt) == 8 else rdt)
        if CAP_RATIO_TITLE_RE.search(re.sub(r'\s+', '', nm)):
            rno = it.get('rcept_no', '')
            cap_docs.append((rno, _cached_doc('cap1:', rno, lambda text, nm=nm: parse_capital_doc(text, nm) or {})))
    return adjust_events_from_docs(docs, hosu, init_price), sorted(caps), dedupe_cap_events(cap_docs)


# ============================================================
# [v2.4 강화된 CALL 파싱]
# ============================================================
def _call_all(clean):
    """
    v2.4 CALL 파싱. 반환: (schedule, ytc, ratio, is_fallback)
    - 표: ISO3날짜 / 2자리연도3날짜 / 한국어3날짜 / 2날짜+가액(통지·지급기일) 대응
    - 비율: 소수점/괄호변형/한도표현, 여러 값이면 최솟값(사용자 방침)
    """
    text = re.sub(r'([가-힣])\n([가-힣])', r'\1\2', clean)
    if '매도청구권' not in text and 'Call Option' not in text \
            and 'Call option' not in text and 'CALL OPTION' not in text:
        return [], '', '', False

    # --- 상세 앵커 수집 ---
    detail_anchors = [
        r'매도청구권\s*\(?\s*Call\s*[Oo]ption\s*\)?\s*(?:에\s*관한|\])',
        r'\[\s*매도청구권',
        r'매도청구권\s*통지\s*기간',
        r'매도청구\s*통지기일',
        r'구분\s+매도청구권?\s*통지',
        r'\d\.\s*매도청구권\s*[:：]',
        r'콜옵션\s*청구\s*기간', r'매도청구권?\s*(?:행사|청구)\s*기간', r'콜옵션\s*행사일',
        r'매매대금\s*지급\s*기일\s*매도청구권',
    ]
    anchor_pos = []
    for pat in detail_anchors:
        anchor_pos += [m.start() for m in re.finditer(pat, text, re.IGNORECASE)]
    if not anchor_pos:
        for m in re.finditer(r'매도청구권|Call\s*[Oo]ption', text, re.IGNORECASE):
            tail = text[m.start():m.start() + 1500]
            rm = re.search(r'\d\s*차\s+[\'\d]', tail)
            pm = re.search(r'조기상환\s*청구', tail)
            if rm and (pm is None or rm.start() < pm.start()):
                anchor_pos.append(m.start())

    # --- 표 파싱 ---
    schedule = []
    end_markers = [
        r'조기상환\s*청구권', r'조기상환\s*청구기간', r'전환에\s*관한\s*사항',
        r'주식으로의\s*전환청구', r'합병', r'청약일', r'제\s*6\s*조', r'제\s*7\s*조',
        r'\(3\)\s*대금지급', r'\(4\)\s*매도청구권\s*행사\s*범위', r'사채권자의\s*본\s*사채\s*의무보유',
    ]
    emr = [re.compile(p) for p in end_markers]
    windows = []
    for pos in sorted(set(anchor_pos)):
        seg = text[pos:pos + 9000]   # 월 단위 콜 표는 60차가 넘기도 한다 (예전 3500자에서 잘림)
        cut = len(seg)
        for rgx in emr:
            mm = rgx.search(seg, 30)
            if mm and mm.start() < cut:
                cut = mm.start()
        windows.append(seg[:cut])
    region = '\n'.join(windows) if windows else ''

    def _dedup_add(rows):
        seen = set()
        for chasu, frm, to, pay, rate in rows:
            if chasu in seen:
                continue
            seen.add(chasu)
            schedule.append({'chasu': chasu, 'from_date': frm, 'to_date': to,
                             'pay_date': pay, 'rate': rate or ''})

    if region:
        rows = re.findall(
            r'(\d{1,2})\s*차\s+(\d{4}-\d{2}-\d{2})\s+(\d{4}-\d{2}-\d{2})\s+(\d{4}-\d{2}-\d{2})'
            r'(?:\s+(?:전자등록금액의\s*)?(\d{1,3}(?:\.\d{1,6})?)\s*%?)?', region)
        if rows:
            _dedup_add([(int(r[0]), r[1], r[2], r[3], r[4]) for r in rows])
        if not schedule:
            rows = re.findall(
                r"(\d{1,2})\s*차\s+('?\d{2}\.\d{1,2}\.\d{1,2})\s+('?\d{2}\.\d{1,2}\.\d{1,2})\s+"
                r"('?\d{2}\.\d{1,2}\.\d{1,2})(?:\s+(\d{1,3}(?:\.\d{1,6})?)\s*%?)?", region)
            if rows:
                _dedup_add([(int(r[0]), _yy_to_iso(r[1]), _yy_to_iso(r[2]),
                             _yy_to_iso(r[3]), r[4]) for r in rows])
        if not schedule:
            rows = re.findall(
                r'(\d{1,2})\s*차\s+(\d{4}\s*년\s*\d{1,2}\s*월\s*\d{1,2}\s*일)\s+'
                r'(\d{4}\s*년\s*\d{1,2}\s*월\s*\d{1,2}\s*일)\s+'
                r'(\d{4}\s*년\s*\d{1,2}\s*월\s*\d{1,2}\s*일)', region)
            if rows:
                _dedup_add([(int(r[0]), _kr_to_iso(r[1]), _kr_to_iso(r[2]),
                             _kr_to_iso(r[3]), '') for r in rows])
        if not schedule:  # 2날짜+가액 ISO
            rows = re.findall(
                r'(\d{1,2})\s*차\s+(\d{4}-\d{2}-\d{2})\s+(\d{4}-\d{2}-\d{2})'
                r'\s+(\d{1,3}(?:\.\d{1,6})?)\s*%', region)
            if rows:
                _dedup_add([(int(r[0]), r[1], r[2], r[2], r[3]) for r in rows])
        if not schedule:  # 2날짜+가액 2자리연도
            rows = re.findall(
                r"(\d{1,2})\s*차\s+('?\d{2}\.\d{1,2}\.\d{1,2})\s+('?\d{2}\.\d{1,2}\.\d{1,2})"
                r"\s+(\d{1,3}(?:\.\d{1,6})?)\s*%", region)
            if rows:
                _dedup_add([(int(r[0]), _yy_to_iso(r[1]), _yy_to_iso(r[2]),
                             _yy_to_iso(r[2]), r[3]) for r in rows])
        if not schedule:  # 'N차 통지기한 까지 매매일 가액' — 예: 성호전자 "1차 2026-12-24 까지 2027-02-01 107.7383%"
            rows = re.findall(
                r'(\d{1,2})\s*차\s+(\d{4}-\d{2}-\d{2})\s*까지\s+(\d{4}-\d{2}-\d{2})'
                r'\s+(?:전자등록금액의\s*)?(\d{1,3}(?:\.\d{1,6})?)\s*%', region)
            if rows:
                _dedup_add([(int(r[0]), r[1], r[1], r[2], r[3]) for r in rows])
        if not schedule:  # 1날짜(지급기일만)+가액 ISO — 예: 삼보모터스 "1차 2026-05-29 전자등록금액의104.06%"
            rows = re.findall(
                r'(\d{1,2})\s*차\s+(\d{4}-\d{2}-\d{2})\s+'
                r'(?:전자등록금액의\s*)?(\d{1,3}(?:\.\d{1,6})?)\s*%', region)
            if rows:
                # 날짜가 지급기일 1개뿐 → from/to/pay 모두 그 날짜로
                _dedup_add([(int(r[0]), r[1], r[1], r[1], r[2]) for r in rows])
        if not schedule:  # 1날짜(지급기일만)+가액 한국어날짜
            rows = re.findall(
                r'(\d{1,2})\s*차\s+(\d{4}\s*년\s*\d{1,2}\s*월\s*\d{1,2}\s*일)\s+'
                r'(?:전자등록금액의\s*)?(\d{1,3}(?:\.\d{1,6})?)\s*%', region)
            if rows:
                _dedup_add([(int(r[0]), _kr_to_iso(r[1]), _kr_to_iso(r[1]),
                             _kr_to_iso(r[1]), r[2]) for r in rows])

        if not schedule:  # 차수 없이 '날짜 + 전자등록금액(권면금액)의 N%' 나열 — 예: 오에스피, 파인디앤씨 13CB
            rows = re.findall(
                r'(\d{4}-\d{2}-\d{2}|\d{4}\s*년\s*\d{1,2}\s*월\s*\d{1,2}\s*일)\s*[:：]?\s*'
                r'(?:전자등록금액|권면금액|사채원금|권면총액)\s*의\s*(\d{1,3}(?:\.\d{1,6})?)\s*%', region)
            if rows:
                ds = []
                for r in rows:      # 같은 표가 요약·본문에 반복돼도 날짜 기준으로 한 번만
                    d = r[0] if '-' in r[0] else _kr_to_iso(r[0])
                    if d not in [x[0] for x in ds]:
                        ds.append((d, r[1]))
                ds.sort()
                _dedup_add([(i, d, d, d, rt) for i, (d, rt) in enumerate(ds, 1)])

    schedule.sort(key=lambda x: x['chasu'])

    # --- 비율 ---
    positions = [m.start() for m in re.finditer(r'매도청구권|Call\s*[Oo]ption|CALL\s*OPTION', text)]
    ctx = ''
    if positions:
        ctx = text[positions[0]:positions[0] + 20000]
        if len(positions) > 10:
            for pos in positions[-3:]:
                if pos > positions[0] + 20000:
                    ctx += '\n' + text[pos:pos + 4000]

    candidate_ratios = []
    strong = [
        r'\(\s*Call\s*Option\s*(\d+(?:\.\d+)?)\s*%\s*\)',
        r'전자등록총액\s*\)?\s*의\s*(\d+(?:\.\d+)?)\s*%',
        r'발행가액\s*총액\s*\(?\s*전자등록총액\s*\)?\s*의\s*(\d+(?:\.\d+)?)\s*%',
        r'발행가액의\s*(\d+(?:\.\d+)?)\s*%\s*를?\s*(?:총\s*한도|초과|이내|한도)',
        r'인수금액의\s*(\d+(?:\.\d+)?)\s*%',
        r'권면금액\s*합계액의\s*(\d+(?:\.\d+)?)\s*%',
        r'콜옵션\s*(\d+(?:\.\d+)?)\s*%',
        r'권면\s*(?:금액|총액)의\s*(\d+(?:\.\d+)?)\s*%\s*(?:를|을)?\s*(?:초과|총\s*한도|한도|이내|범위)',
    ]
    for m in re.finditer(strong[0], text, re.IGNORECASE):
        try:
            v = float(m.group(1))
            if 0 < v <= 100:
                candidate_ratios.append(v)
        except Exception:
            pass
    if ctx:
        for p in strong[1:]:
            for m in re.finditer(p, ctx):
                try:
                    v = float(m.group(1))
                    if 0 < v <= 100:
                        candidate_ratios.append(v)
                except Exception:
                    pass

    ratio = ''
    is_fallback = False
    if candidate_ratios:
        best = min(candidate_ratios)  # 사용자 방침: 보수적(최솟값)
        ratio = str(int(best)) if best == int(best) else str(best)

    if not ratio and ctx and ('전자등록금액의 전부' in ctx or '전부 또는 일부' in ctx):
        explicit = re.search(
            r'(?:취득\s*규모|Call\s*Option|전자등록총액|권면총액|사채권|발행가액|인수금액).{0,50}?\d+(?:\.\d+)?\s*%',
            ctx, re.IGNORECASE)
        if not explicit:
            ratio = '100'
            is_fallback = True

    # --- YTC ---
    ytc = ''
    m = re.search(r'(?:매매대금|매도청구권|콜옵션)[^조]{0,200}?(?:연복리|복리\s*연|연\s*복리)\s*(\d+(?:\.\d+)?)', text)
    if m:
        ytc = m.group(1)

    return schedule, ytc, ratio, is_fallback


_KDATE = r'(\d{4})\s*[년\-.]\s*(\d{1,2})\s*[월\-.]\s*(\d{1,2})\s*일?'
_CALL_SEC_RE = re.compile(r'매도\s*청구\s*권|Call\s*Option|콜\s*옵션|중도\s*상환\s*청구\s*권', re.I)
_CALL_POINT_RE = re.compile(r'(\d+)\s*(?:개월|년)\s*(?:\([^)]*\))?\s*(?:이|가|에)?\s*'
                            r'(?:경과한|되는|해당하는|해당되는)\s*(?:날|시점|일)\s*(?:인|로)?\s*(?:의\s*전일)?\s*\(?\s*'
                            + _KDATE)
_CALL_UNTIL_RE = re.compile(r'전일\s*\(?\s*' + _KDATE + r'\s*\)?\s*까지|까지\s*\(\s*' + _KDATE)
_CALL_REL_RE = re.compile(r'발행일\s*(?:로부터|이후)\s*(\d+)\s*(개월|년)\s*(?:이|가)?\s*(?:경과한|되는)\s*날'
                          r'(?!\s*(?:인|\()?\s*\d{4})'
                          r'(\s*의\s*(?:일\s*\(?\s*1\s*\)?\s*영업일\s*)?전\s*날|\s*의\s*전일)?')
_CALL_SEC_END_RE = re.compile(r'조기\s*상환\s*(?:청구|지급)|전환에\s*관한\s*사항|10\s*\.\s*합병')


def _call_sections(clean):
    """매도청구권·Call Option·콜옵션·중도상환청구권이 나오는 자리마다 그 뒤 구간(조기상환 청구 문단 전까지)."""
    text = re.sub(r'\s+', ' ', clean or '')
    for m in _CALL_SEC_RE.finditer(text):
        sec = text[m.start():m.start() + 2500]
        e = _CALL_SEC_END_RE.search(sec, 30)
        yield sec[:e.start()] if e else sec


def _iso(y, mo, d):
    return f"{int(y):04d}-{int(mo):02d}-{int(d):02d}"


def _call_narrative(clean, issu_dt=''):
    """표 없는 서술형 CALL → (시작, 종료, 매 N개월). 못 찾으면 ('', '', None).
    예) '발행일로부터 12개월이 되는 날(2025년 6월 28일)부터 1년이 되는 날(2026년 6월 28일)까지'
        '1년이 경과한 날(2027년 04월 03일), 1회' / '발행 후 1년이 되는 시점인 2026년 07월 04일부터 …'
        '36개월이 되는 날(2027년 7월 5일)부터 만기 15일 전일(2029년 6월 19일)까지'
        날짜 없이 '개시일은 발행일로부터 1년이 되는 날, 종료일은 22개월이 되는 날의 일(1)영업일 전 날' → 발행일로 계산"""
    for sec in _call_sections(clean):
        pts = [(m.start(), _iso(m.group(2), m.group(3), m.group(4))) for m in _CALL_POINT_RE.finditer(sec)]
        until = [(m.start(), _iso(*(m.group(1, 2, 3) if m.group(1) else m.group(4, 5, 6))))
                 for m in _CALL_UNTIL_RE.finditer(sec)]
        dates = [d for _, d in sorted(pts + until)]
        if not dates and _is_date(issu_dt):
            base = datetime.strptime(issu_dt, '%Y-%m-%d')
            for m in _CALL_REL_RE.finditer(sec):
                d = base + relativedelta(months=_months_or_years(m.group(1), m.group(2)))
                if m.group(3):
                    d = prev_business_day(d - timedelta(days=1))
                dates.append(d.strftime('%Y-%m-%d'))
        dates = [d for d in dates if _is_date(d)]
        if not dates:
            continue
        pm = re.search(r'매\s*(\d{1,2})\s*개월', sec)
        period = int(pm.group(1)) if pm and 1 <= int(pm.group(1)) <= 12 else None
        if period is None and re.search(r'매\s*월\s*(?:의\s*)?\d{1,2}\s*일', sec):
            period = 1     # '…까지 매월의 20일마다' (티엑스알로보틱스 1CB 등)
        return dates[0], (dates[-1] if len(dates) > 1 else dates[0]), period
    return '', '', None


def _call_period_months(clean, issu_dt=''):
    return _call_narrative(clean, issu_dt)[2]


def _call_dates_from_narrative(clean, issu_dt=''):
    """표 없을 때 서술문에서 CALL 시작/종료"""
    b, e, _ = _call_narrative(clean, issu_dt)
    return b, e


PUT_KWS = ['조기상환청구', '조기상환 청구', 'Put Option', 'PUT OPTION', 'put option']
CALL_KWS = ['매도청구', '매수청구', 'Call Option', 'CALL OPTION', 'call option', '콜옵션']
PUT_NONE_RE = (r'조기\s*상환\s*청구권?\s*(?:\(\s*Put\s*Option\s*\))?\s*(?:에\s*관한\s*사항)?'
               r'\s*[\]】)]?\s*[:：]?\s*(?:-|해당\s*사항\s*없|없음)')
CALL_NONE_RE = (r'(?:매도\s*청구권?\s*(?:\(\s*Call\s*Option\s*\))?\s*(?:에\s*관한\s*사항)?'
                r'\s*[\]】)]?\s*[:：]?\s*(?:-|해당\s*사항\s*없|없음))'
                r'|(?:(?:매도\s*청구권|Call\s*Option)[^.]{0,40}?(?:존재하지\s*않|해당\s*사항\s*없))')


def option_absent(texts, kws, none_re):
    """공시에 해당 옵션이 '없다'고 볼 수 있는지.
    키워드가 아예 없거나, '해당사항 없음'이라고 적힌 경우만 True.
    (표를 못 읽은 것과 옵션이 없는 것을 구분해, 못 읽었을 때 '-'로 덮어쓰지 않기 위함)"""
    texts = [t for t in texts if t]
    if not texts:
        return False
    if not any(kw in t for t in texts for kw in kws):
        return True
    return any(re.search(none_re, t, re.IGNORECASE) for t in texts)


def _months_or_years(n, unit):
    return int(n) * (12 if unit.startswith('년') else 1)


_KO_DATE_RE = re.compile(r'(?<!\d)(\d{4})\s*(?:년\s*(\d{1,2})\s*월\s*(\d{1,2})\s*일|[.\-/]\s*(\d{1,2})\s*[.\-/]\s*(\d{1,2})(?!\d))')


_YY_DATE_RE = re.compile(r"[‘'’`]\s*(\d{2})\s*\.\s*(\d{1,2})\s*\.\s*(\d{1,2})(?!\d)")


def _iso_dates(text):
    """'2027년 01월 04일', '2027. 1. 4', '2027.01.04', '2027-1-4', "'27.01.04" → '2027-01-04' (월·일 범위가 맞을 때만)"""
    def rep(m):
        y, mo, d = m.group(1), m.group(2) or m.group(4), m.group(3) or m.group(5)
        if not (1 <= int(mo) <= 12 and 1 <= int(d) <= 31):
            return m.group(0)
        return f"{y}-{int(mo):02d}-{int(d):02d}"

    def rep_yy(m):
        yy, mo, d = m.groups()
        if not (1 <= int(mo) <= 12 and 1 <= int(d) <= 31):
            return m.group(0)
        return f"20{yy}-{int(mo):02d}-{int(d):02d}"
    return _KO_DATE_RE.sub(rep, _YY_DATE_RE.sub(rep_yy, text or ''))


def put_dates_from_narrative(clean):
    """서술형 PUT: '발행일로부터 N개월(년)이 되는 [날짜] 및 (그) 이후 매 K개월에 해당되는 날'
    → 조기상환 지급기일 목록(만기 전까지). 청구기간은 알 수 없어 빈칸, 'estimated' 표시.
    표에 날짜·비율이 따로 나열돼 있으면(예: '2026년 12월 14일 : 전자등록금액의 105.35%') 비율을 붙인다."""
    if not clean:
        return []
    issu = doc_payment_date(clean)
    m_mat = re.search(r'사채\s*만기일\s*[:：]?\s*(\d{4})\s*[년.\-]\s*(\d{1,2})\s*[월.\-]\s*(\d{1,2})', clean)
    if not issu or not m_mat:
        return []
    xpir = datetime(int(m_mat.group(1)), int(m_mat.group(2)), int(m_mat.group(3)))
    pat = re.compile(
        r'발\s*행\s*일\s*로\s*부\s*터\s*(\d{1,3})\s*(개\s*월|년)\s*이?\s*되\s*는\s*'
        r'(?:날\s*)?(?:\(?\s*(\d{4})\s*년\s*(\d{1,2})\s*월\s*(\d{1,2})\s*일\s*\)?\s*)?'
        r'(?:및|부터)\s*(?:만\s*기\s*일\s*전\s*까\s*지\s*)?(?:그\s*)?이\s*후\s*매\s*(\d{1,2})\s*개\s*월')
    for anchor in re.finditer(r'조\s*기\s*상\s*환\s*(?:을\s*청\s*구|지\s*급\s*기\s*일\s*로)', clean):
        window = clean[max(0, anchor.start() - 500): anchor.start()]
        found = list(pat.finditer(window))
        if not found:
            continue
        m = found[-1]
        base = datetime.strptime(issu, '%Y-%m-%d')
        if m.group(3):
            first = datetime(int(m.group(3)), int(m.group(4)), int(m.group(5)))
        else:
            first = base + relativedelta(months=_months_or_years(m.group(1), m.group(2).replace(' ', '')))
        step = int(m.group(6))
        if step <= 0:
            continue
        rates = {}
        for r in re.finditer(r'(\d{4})\s*년\s*(\d{1,2})\s*월\s*(\d{1,2})\s*일\s*[:：]\s*전자등록금액의\s*'
                             r'(\d{2,3}(?:\.\d+)?)\s*%', clean):
            rates[f"{int(r.group(1)):04d}-{int(r.group(2)):02d}-{int(r.group(3)):02d}"] = r.group(4)
        # 청구기간 규칙: '조기상환지급일(기일)의 60일 전부터 30일 전까지' (매도청구 '매매대금 지급기일' 문구는 제외)
        win = re.search(r'조\s*기\s*상\s*환\s*(?:지\s*급\s*기?\s*일|기\s*일)[^.]{0,25}?(\d{1,3})\s*일\s*전\s*부\s*터'
                        r'\s*(\d{1,3})\s*일\s*(?:전|이\s*전)\s*까\s*지', clean)
        before_from, before_to = (int(win.group(1)), int(win.group(2))) if win else (None, None)
        if before_from is not None and not (before_from > before_to >= 0):
            before_from = before_to = None
        out, k = [], 0
        while k < 60:
            d = first + relativedelta(months=step * k)
            if d >= xpir:
                break
            ds = d.strftime('%Y-%m-%d')
            fr = (d - timedelta(days=before_from)).strftime('%Y-%m-%d') if before_from is not None else ''
            # 청구기간 종료일이 영업일이 아니면 다음 영업일까지 (공시 공통 문구, 직원 수기파일도 같은 방식)
            to = next_business_day(d - timedelta(days=before_to)).strftime('%Y-%m-%d') \
                if before_to is not None else ''
            out.append({'chasu': k + 1, 'from_date': fr, 'to_date': to, 'pay_date': ds,
                        'rate': rates.get(ds, ''), 'estimated': True})
            k += 1
        if out:
            return out
    return []


def dart_parse_disclosure(correction_rcept_no, original_rcept_no, xrc_price='', issu_dt=''):
    result = {
        'ytm': '', 'rfxg_floor': '', 'xrc_begin_dart': '', 'xrc_end_dart': '',
        'put_begin': '', 'put_end': '', 'put_date': '',
        'call_ratio': '', 'call_begin': '', 'call_end': '', 'call_fallback': False,
        'ytc': '', 'refix_cycle_months': None, 'put_schedule': [], 'call_schedule': [],
    }
    correction_text = _parse_document_text(correction_rcept_no) if correction_rcept_no else ''
    original_text = _parse_document_text(original_rcept_no) if original_rcept_no else ''
    print(f"  🌐 document API: 기재정정={bool(correction_text)}, 원본={bool(original_text)}")
    if not correction_text and not original_text:
        # 본문을 못 받았으면 아무것도 판단하지 않는다 (예전: 'PUT 없음(-)'으로 덮어써 기존값이 지워졌음)
        print("  ⚠ 공시 본문을 받지 못함 → 공시값 없음 처리")
        result['no_text'] = True
        return result

    # v3.0: 정정본(최신 조건)을 먼저 읽고, 못 찾은 항목만 원본에서 찾는다.
    #   (예전에는 원본 우선이라 기재정정으로 바뀐 플로어·풋 일정이 반영되지 않았음)
    texts_primary = [t for t in [correction_text, original_text] if t]
    texts_correction = texts_primary

    def parse_from_texts(texts, parse_fn):
        for text in texts:
            val = parse_fn(text)
            if val:
                return val
        return ''

    # YTM
    def _ytm(clean):
        for pat in [
            r'만기이자율[^0-9\n]*([0-9]+(?:\.[0-9]+)?)',
            r'만기\s*이자율[^0-9\n]*([0-9]+(?:\.[0-9]+)?)',
            r'만기보장수익률[^0-9\n]*([0-9]+(?:\.[0-9]+)?)',
            r'만기\s*보장\s*수익률[^0-9\n]*([0-9]+(?:\.[0-9]+)?)',
            r'만기\s*상환\s*이율[^0-9\n]*([0-9]+(?:\.[0-9]+)?)',
            r'표면이자율[^0-9\n]*([0-9]+(?:\.[0-9]+)?)',
            r'권면이자율[^0-9\n]*([0-9]+(?:\.[0-9]+)?)',
        ]:
            m = re.search(pat, clean)
            if m:
                try:
                    if float(m.group(1)) < 100:
                        return m.group(1)
                except Exception:
                    pass
        return ''
    result['ytm'] = parse_from_texts(texts_primary, _ytm)
    if result['ytm']:
        print(f"  ✅ YTM: {result['ytm']}%")

    # 리픽싱플로어
    def _rfxg(clean):
        """숫자로 적힌 최저조정가액(100원 초과) → 그 값, '-'만 있으면 'DASH', 없으면 ''."""
        dash = False
        for m in re.finditer(r'최저\s*(?:조정|전환|행사)\s*가액[^0-9\n]*?(-|–|[0-9][0-9,]+)', clean):
            val = m.group(1).strip()
            if val in ('-', '–'):
                dash = True
                continue
            try:
                n = int(float(val.replace(',', '')))
                if n > 100:
                    return f"{n:,}"
            except Exception:
                pass
        if not dash and re.search(r'시가\s*하락에\s*따른\s*(?:전환|교환|행사)\s*가(?:액|격)\s*(?:의\s*)?조정\s*[:：]?\s*'
                                  r'(?:없음|해당\s*(?:사항\s*)?없음)', clean):
            dash = True     # '다. 시가하락에 따른 교환가액 조정 : 없음' (해성산업 2EB) → 리픽싱 없음
        return 'DASH' if dash else ''
    # 사채 발행총액 (권리현황 카드 '보유 / 발행총액')
    for t in texts_primary:
        am = re.search(r'사채의\s*권면\s*(?:\(\s*전자등록\s*\)\s*)?총액\s*\(\s*원\s*\)\s*[:：]?\s*([0-9][0-9,]{6,})', t)
        if am:
            result['issue_amount'] = am.group(1).replace(',', '')
            break
    # 발행 당시 전환·교환·행사가액 (자본변동 추정 점검용)
    for t in texts_primary:
        im = re.search(r'(?:전환|교환|행사)\s*가\s*액\s*\(\s*원\s*/\s*주\s*\)\s*[:：]?\s*([0-9][0-9,]+)', t)
        if im:
            result['init_price'] = im.group(1)
            break
    # 정정본·원본 중 숫자로 적힌 값을 우선 (정정본에 '-'로 바뀌고 근거만 문장으로 적힌 경우 원본 숫자 사용).
    # 어디에도 숫자가 없고 '-'만 있으면 리픽싱 없음 → 행사가액 (예전 방식).
    _floors = [_rfxg(t) for t in texts_primary]
    if correction_text and _floors and _floors[0] == 'DASH' and not parse_refix_rule(correction_text):
        # 정정본에서 최저조정가액이 '-'로 바뀌고 정기 리픽싱 조항도 없음 → 원본 숫자 대신 '리픽싱 없음'
        _floors = ['DASH']
    result['rfxg_floor'] = (next((f for f in _floors if f and f != 'DASH'), '')
                            or (xrc_price if 'DASH' in _floors else ''))
    # 리픽싱 없음('-') → 플로어는 행사가액을 따라간다 (가액조정 반영 때 같이 움직이도록 표시)
    result['rfxg_none'] = 'DASH' in _floors and not any(f and f != 'DASH' for f in _floors)
    # 플로어 조항에 '조정일 전에 할인발행·감자 등으로 이미 조정했으면 그 조정된 가액 기준'(감안) 문구가 있는지.
    # 있어야 병합·분할·증자 때 플로어도 같은 비율로 움직인다. 없으면 Y열에서 확인 요청 (None=근거 문장 못 찾음)
    result['rfxg_restate'] = None
    if result['rfxg_floor'] and not result['rfxg_none']:
        for t in texts_primary:
            g = re.search(r'최저\s*조정가액\s*근거(.{0,700})', re.sub(r'\s+', ' ', t))
            if g:
                result['rfxg_restate'] = bool(RFXG_RESTATE_RE.search(g.group(1)))
                break
    # v3.0: 공시에 최저조정가액이 '-'(리픽싱 없음)일 때만 행사가액을 플로어로 쓴다.
    #   예전에는 '못 찾음'도 행사가액으로 채워, 리픽싱 후 낮아진 현재 행사가가 플로어로 잘못 들어갔다.
    if result['rfxg_floor']:
        print(f"  ✅ 리픽싱플로어: {result['rfxg_floor']}")
    else:
        print("  ℹ 리픽싱플로어: 공시에서 못 찾음 (빈칸)")

    for text in ([] if result['rfxg_none'] else texts_primary):
        rule = parse_refix_rule(text)
        if rule:
            result['refix_cycle_months'] = rule['cycle']
            result['refix_rule'] = rule
            how = (f"조정일 {len(rule['listed'])}개 나열" if rule['listed'] else
                   f"첫 조정일 {rule['first']}" if rule['first'] else
                   f"발행 후 {rule['offset']}개월부터" if rule['offset'] else '발행일 기준')
            print(f"  ✅ 리픽싱 주기: 매 {rule['cycle']}개월 ({how}{', 영업일 보정' if rule['bizday'] else ''})")
            break

    # 전환청구기간
    def _xrc_dates(clean):
        begin, end = '', ''
        for kw in ['전환청구기간', '교환청구기간', '행사청구기간', '권리행사기간',
                   '전환권 행사', '전환권행사', '권리행사기 간']:
            idx = clean.find(kw)
            if idx < 0:
                continue
            section = clean[idx: idx + 800]
            m_b = (re.search(r'시작일[^0-9\n]*(\d{4}년\s*\d{1,2}월\s*\d{1,2}일)', section) or
                   re.search(r'시작일[^0-9\n]*(\d{4}-\d{2}-\d{2})', section) or
                   re.search(r'시작일[^0-9\n]*(\d{4}\.\d{1,2}\.\d{1,2})', section) or
                   re.search(r'(\d{4}년\s*\d{1,2}월\s*\d{1,2}일)\s*부터', section) or
                   re.search(r'부터[^0-9\n]*(\d{4}년\s*\d{1,2}월\s*\d{1,2}일)', section))
            m_e = (re.search(r'종료일[^0-9\n]*(\d{4}년\s*\d{1,2}월\s*\d{1,2}일)', section) or
                   re.search(r'종료일[^0-9\n]*(\d{4}-\d{2}-\d{2})', section) or
                   re.search(r'종료일[^0-9\n]*(\d{4}\.\d{1,2}\.\d{1,2})', section) or
                   re.search(r'(\d{4}년\s*\d{1,2}월\s*\d{1,2}일)\s*까지', section) or
                   re.search(r'까지[^0-9\n]*(\d{4}년\s*\d{1,2}월\s*\d{1,2}일)', section))
            if not m_b and not m_e:
                range_m = re.search(
                    r'(\d{4}년\s*\d{1,2}월\s*\d{1,2}일|\d{4}-\d{2}-\d{2}|\d{4}\.\d{2}\.\d{2})'
                    r'\s*[~∼]\s*'
                    r'(\d{4}년\s*\d{1,2}월\s*\d{1,2}일|\d{4}-\d{2}-\d{2}|\d{4}\.\d{2}\.\d{2})', section)
                if range_m:
                    begin = parse_korean_date(range_m.group(1))
                    end = parse_korean_date(range_m.group(2))
            if m_b:
                begin = parse_korean_date(m_b.group(1))
            if m_e:
                end = parse_korean_date(m_e.group(1))
            if begin or end:
                break
        return begin, end

    for text in texts_primary:
        b, e = _xrc_dates(text)
        if b:
            result['xrc_begin_dart'] = b
            break
    for text in texts_correction:
        b, e = _xrc_dates(text)
        if e:
            result['xrc_end_dart'] = e
            break
    if result['xrc_begin_dart']:
        print(f"  ✅ 전환청구시작: {result['xrc_begin_dart']}")
    if result['xrc_end_dart']:
        print(f"  ✅ 전환청구종료: {result['xrc_end_dart']}")

    # PUT (차수 기반)
    PUT_ANCHORS = ['조기상환 청구기간', '조기상환청구기간', '[조기상환청구권', '조기상환청구권(Put',
                   '조기상환청구권 (Put', '조기상환청구권(put']
    PUT_END_MARKERS = ['매도청구권(Call', '매도청구권(call', '[매도청구권', '매도 청구권',
                       '매수청구권', 'Call Option', 'call option', '주식으로의 전환청구',
                       '전환에 관한 사항', '가) 사채의 종류', '나) 사채의 종류',
                       '기타 투자판단', '기타 특약사항', '기타사항', '제6조', '제7조']
    PUT_ROW = re.compile(
        r'(?<![\d.\-])(\d{1,2})\s*(?:회\s*)?차?\s+(\d{4}-\d{2}-\d{2})\s+(\d{4}-\d{2}-\d{2})\s+(\d{4}-\d{2}-\d{2})'
        r'(?:\s+(\d{2,3}\.\d{1,6}))?')
    # 차수 열이 없는 표: '지급일 청구시작 청구종료 조기상환율%' (예: 2027-10-14 2027-08-15 2027-09-17 100.0000%)
    PUT_ROW_NOCHASU = re.compile(
        r'(\d{4}-\d{2}-\d{2})\s+(\d{4}-\d{2}-\d{2})\s+(\d{4}-\d{2}-\d{2})\s+(\d{2,3}\.\d{1,6})\s*%')

    def _put_section(clean, put_idx):
        put_end = put_idx + 8000
        for marker in PUT_END_MARKERS:
            m_idx = clean.find(marker, put_idx + 100)
            if 0 < m_idx < put_end:
                put_end = m_idx
        return clean[put_idx: put_end]

    def _put_all(clean):
        """v3.0: 키워드가 여러 번 나오면(9-1 요약 + 22. 기타 투자판단 상세) 모든 위치를 시도.
        1순위 '1차 날짜 날짜 날짜' 표, 2순위 날짜 3개씩 묶기."""
        starts = sorted({m.start() for kw in PUT_ANCHORS for m in re.finditer(re.escape(kw), clean)})
        for put_idx in starts:
            schedule, seen_chasu = [], set()
            # 표 날짜가 '2027년 01월 04일'·'2027.01.04' 형식인 공시도 있다 → 'YYYY-MM-DD'로 맞춘 뒤 '1차 날짜 날짜 날짜' 행을 찾는다
            #   (아래 2순위 '날짜 3개씩 묶기'는 표가 아닌 문장 날짜까지 묶을 수 있어 원래 형식 그대로 둔다)
            for m in PUT_ROW.findall(_iso_dates(_put_section(clean, put_idx))):
                chasu = int(m[0])
                if chasu in seen_chasu:
                    continue
                seen_chasu.add(chasu)
                # 표 열 순서가 '지급일, 청구시작, 청구종료'인 공시도 있어 날짜를 정렬(청구시작≤청구종료≤지급일)
                d1, d2, d3 = sorted([m[1], m[2], m[3]])
                schedule.append({'chasu': chasu, 'from_date': d1, 'to_date': d2,
                                 'pay_date': d3, 'rate': m[4] if m[4] else ''})
            if schedule:
                schedule.sort(key=lambda x: x['chasu'])
                return schedule
        for put_idx in starts:
            rows = PUT_ROW_NOCHASU.findall(_iso_dates(_put_section(clean, put_idx)))
            if len(rows) >= 2:
                schedule, seen = [], set()
                for m in rows:
                    d1, d2, d3 = sorted(m[:3])
                    if d3 in seen:
                        continue
                    seen.add(d3)
                    schedule.append({'from_date': d1, 'to_date': d2, 'pay_date': d3, 'rate': m[3]})
                schedule.sort(key=lambda x: x['pay_date'])
                for i, p in enumerate(schedule, start=1):
                    p['chasu'] = i
                return schedule
        for put_idx in starts:
            put_section = _put_section(clean, put_idx)
            dates = re.findall(r'\d{4}-\d{2}-\d{2}', put_section)
            rates = re.findall(r'(\d{2,3}\.\d{2,6})\s*%', put_section)
            schedule = []
            for i in range(len(dates) // 3):
                d1, d2, d3 = sorted(dates[i*3:i*3+3])
                schedule.append({'chasu': i + 1, 'from_date': d1, 'to_date': d2, 'pay_date': d3,
                                 'rate': rates[i] if i < len(rates) else ''})
            if schedule:
                return schedule
        return []

    for text in texts_primary:
        put_schedule = _put_all(text)
        if put_schedule:
            result['put_schedule'] = put_schedule
            today = TODAY
            for p in put_schedule:
                if p['to_date'] >= today:
                    result['put_begin'] = p['from_date']
                    result['put_end'] = p['to_date']
                    result['put_date'] = p['pay_date']
                    break
            else:
                last = put_schedule[-1]
                result['put_begin'] = last['from_date']
                result['put_end'] = last['to_date']
                result['put_date'] = last['pay_date']
            print(f"  ✅ PUT 스케줄: {len(put_schedule)}개 차수")
            break
    if not result['put_schedule']:
        # v3.0: 표 없이 서술만 있는 공시 → 조기상환 지급기일만 추정 생성 (청구기간은 공시에 없음)
        for text in texts_primary:
            est = put_dates_from_narrative(text)
            if est:
                result['put_schedule'] = est
                result['put_estimated'] = 'window' if est[0]['from_date'] else 'pay_only'
                nxt = next((p for p in est if (p['to_date'] or p['pay_date']) >= TODAY), est[-1])
                result['put_begin'] = nxt['from_date']
                result['put_end'] = nxt['to_date']
                result['put_date'] = nxt['pay_date']
                print(f"  🔸 서술문 PUT 일정 계산: {len(est)}개 차수 ({est[0]['pay_date']}~{est[-1]['pay_date']})"
                      + ('' if est[0]['from_date'] else ' ⚠️청구기간 규칙 없음 → 지급일만'))
                break
    if not result['put_schedule']:
        if option_absent(texts_primary, PUT_KWS, PUT_NONE_RE):
            result['put_begin'] = '-'
            result['put_end'] = '-'
            result['put_date'] = '-'
            print("  ℹ PUT 없음(-) — 공시에 조기상환청구권 없음")
        else:
            print("  ⚠ PUT 일정 표를 못 읽음 (빈칸 → 기존값 유지)")

    # CALL (v2.4 강화 파싱)
    for text in texts_primary:
        call_schedule, ytc, ratio, is_fb = _call_all(text)
        if call_schedule:
            result['call_schedule'] = call_schedule
            result['ytc'] = ytc
            result['call_ratio'] = ratio
            result['call_fallback'] = is_fb
            if len(call_schedule) >= 2:
                result['call_begin'] = call_schedule[0]['from_date']
                result['call_end'] = call_schedule[-1]['from_date']
            elif len(call_schedule) == 1:
                result['call_begin'] = call_schedule[0]['from_date']
                result['call_end'] = call_schedule[0]['from_date']
            if ytc:
                print(f"  ✅ YTC: {ytc}%")
            if ratio:
                print(f"  ✅ CALL비율: {ratio}%{'  ⚠️ (fallback-확인필요)' if is_fb else ''}")
            print(f"  ✅ CALL 스케줄: {len(call_schedule)}개 차수")
            break
        if ratio and not result['call_ratio']:
            result['call_ratio'] = ratio
            result['call_fallback'] = is_fb
        if ytc and not result['ytc']:
            result['ytc'] = ytc

    # 표 없고 비율만 있으면 서술문에서 날짜
    if not result['call_schedule'] and result['call_ratio']:
        for text in texts_primary:
            cb, ce, period = _call_narrative(text, issu_dt)
            if cb:
                result['call_begin'] = cb
                result['call_end'] = ce
                result['call_estimated'] = True
                # 주기(매 N개월)도 함께 → 차수별 날짜 자동생성. 한 번뿐(시작=종료)이면 그 하루.
                result['call_period_months'] = period or (12 if cb == ce else None)
                break

    # 서술문 콜에 시작·종료·주기가 모두 있으면 call_schedule을 '추정'으로 자동생성
    #   표 파싱이 실패한 종목(발행사마다 표 양식이 달라 못 읽는 경우)의 콜 누락 방지.
    #   relativedelta가 월말(2/29 등)을 자동 보정하므로 공시 표와 대체로 일치하나,
    #   영업일 조정까지는 반영 못 해 하루이틀 오차 가능 → is_estimated 플래그로 표시.
    if (not result['call_schedule'] and result['call_ratio']
            and result['call_begin'] not in ('', '-', None)
            and result['call_end'] not in ('', '-', None)
            and result.get('call_period_months')):
        try:
            cb_dt = datetime.strptime(result['call_begin'], '%Y-%m-%d')
            ce_dt = datetime.strptime(result['call_end'], '%Y-%m-%d')
            pm = int(result['call_period_months'])
            gen = []
            n = 0
            cur = cb_dt
            while cur <= ce_dt and n < 60:
                gen.append(cur)
                n += 1
                cur = cb_dt + relativedelta(months=pm * n)
            if len(gen) >= 1:
                result['call_schedule'] = [{
                    'chasu': i + 1,
                    'from_date': d.strftime('%Y-%m-%d'),
                    'to_date': d.strftime('%Y-%m-%d'),
                    'pay_date': d.strftime('%Y-%m-%d'),
                    'rate': '',
                    'estimated': True,   # 추정 생성 플래그
                } for i, d in enumerate(gen)]
                print(f"  🔸 서술문 CALL 추정 스케줄 생성: {len(gen)}개 차수 "
                      f"(매 {pm}개월, {result['call_begin']}~{result['call_end']}) ⚠️추정")
        except Exception as e:
            print(f"  ⚠ 서술문 CALL 추정 생성 실패: {e}")

    if not result['call_schedule'] and not result['call_ratio']:
        if option_absent(texts_primary, CALL_KWS, CALL_NONE_RE):
            result['call_begin'] = '-'
            result['call_end'] = '-'
            result['call_ratio'] = '-'
            print("  ℹ CALL 없음(-) — 공시에 매도청구권 없음")
        else:
            print("  ⚠ CALL 내용을 못 읽음 (빈칸 → 기존값 유지)")
    elif not result['call_schedule']:
        print(f"  ✅ 서술문 CALL: 비율={result['call_ratio']}%, "
              f"시작={result['call_begin']}, 종료={result['call_end']}")

    return result


def empty_dart_data(status='skipped'):
    return {
        'ytm': '', 'rfxg_floor': '', 'xrc_begin_dart': '', 'xrc_end_dart': '',
        'put_begin': '', 'put_end': '', 'put_date': '',
        'call_ratio': '', 'call_begin': '', 'call_end': '', 'call_fallback': False,
        'ytc': '', 'refix_cycle_months': None, 'put_schedule': [], 'call_schedule': [],
        'doc_status': status,
    }


def parse_dart_for_bond(issuer_corp_code, issu_dt_str, xrc_price='', bond_type='', hosu=''):
    if not API_DART or not issuer_corp_code:
        return empty_dart_data('skipped')
    correction_no, original_no, status = dart_search_cb_disclosure(
        issuer_corp_code, issu_dt_str, bond_type=bond_type, hosu=hosu)
    if not correction_no and not original_no:
        return empty_dart_data(status)
    try:
        data = dart_parse_disclosure(correction_no, original_no, xrc_price=xrc_price, issu_dt=issu_dt_str)
    except Exception as e:
        print(f"  ⚠ 공시 본문 파싱 오류: {e}")
        return empty_dart_data('parse_error')
    if data.get('no_text'):
        return empty_dart_data('http_fail')
    data['doc_status'] = status
    return data


# ============================================================
# [SEIBRO 파싱]
# ============================================================
def parse_bond_basic(isin):
    root = seibro_api('getBondStatInfo', {'ISIN': isin})
    if root is None:
        return None
    el = root.find('.//result')
    if el is None:
        return None
    secn_nm = get_attr(el, 'KOR_SECN_NM')
    return {
        'secn_nm': secn_nm, 'hosu': extract_hosu(secn_nm),
        'bond_type': determine_bond_type(secn_nm),
        'issu_dt': format_date(get_attr(el, 'ISSU_DT')),
        'xpir_dt': format_date(get_attr(el, 'XPIR_DT')),
        'coupon': get_attr(el, 'COUPON_RATE'),
    }


def parse_put_call_seibro(isin):
    root = seibro_api('getBondOptionXrcInfo', {'ISIN': isin})
    r = {'put_begin': '', 'put_end': '', 'put_date': '',
         'call_ratio': '', 'call_begin': '', 'call_end': ''}
    if root is None:
        return r
    for el in root.findall('.//result'):
        tpcd = get_attr(el, 'OPTION_TPCD')
        begin = format_date(get_attr(el, 'XRC_BEGIN_DT'))
        end = format_date(get_attr(el, 'XRC_EXPRY_DT'))
        pay = format_date(get_attr(el, 'ERLY_RED_DT'))
        ratio = get_attr(el, 'XRC_RATIO')
        if tpcd in ('9402', '9403'):
            r['put_begin'] = r['put_begin'] or begin
            r['put_end'] = r['put_end'] or end
            r['put_date'] = r['put_date'] or pay
        if tpcd in ('9401', '9403'):
            r['call_begin'] = r['call_begin'] or begin
            r['call_end'] = r['call_end'] or end
            r['call_ratio'] = r['call_ratio'] or ratio
    return r


def parse_exercise_info(isin):
    r = {'xrc_price': '', 'xrc_begin': '', 'xrc_end': '', 'xrc_stk_isin': '', 'xrc_stk_name': ''}
    root = seibro_api('getXrcStkStatInfo', {'BOND_ISIN': isin})
    if root is not None:
        el = root.find('.//result')
        if el is not None:
            r['xrc_price'] = fmt_number(get_attr(el, 'XRC_PRICE'))
            r['xrc_stk_isin'] = get_attr(el, 'XRC_STK_ISIN')
            r['xrc_stk_name'] = get_attr(el, 'STK_SECN_NM')
    root2 = seibro_api('getXrcStkOptionXrcInfo', {'BOND_ISIN': isin})
    if root2 is not None:
        begins, ends = [], []
        for el in root2.findall('.//result'):
            b = get_attr(el, 'XRC_POSS_BEGIN_DT')
            e = get_attr(el, 'XRC_POSS_EXPRY_DT')
            if b:
                begins.append(b)
            if e:
                ends.append(e)
        if begins:
            r['xrc_begin'] = format_date(min(begins))
        if ends:
            r['xrc_end'] = format_date(max(ends))
    return r


# ============================================================
# [오케스트레이터]
# ============================================================
# ============================================================
# [보유내역 파일 참고값] — SEIBRO가 기본정보를 안 주는 종목의 대체 + 교차검증
# ============================================================
HOLDINGS_DIR = os.environ.get('HOLDINGS_DIR', 'holdings')
HOLD_REF = {}
HOLD_RECORDS = []      # 최신 보유내역 전체 줄 (주식·차입매도·선물 → 주식·헤지현황 탭)


def load_holdings_reference():
    """holdings/ 폴더의 최신 보유내역(파일명 YYMMDD 기준)에서 ISIN → 회차·종류·발행일·만기.
    종목코드와 예탁원종목코드 둘 다로 찾을 수 있게 한다. 실패해도 조용히 빈 사전."""
    import glob
    HOLD_REF.clear()
    HOLD_RECORDS.clear()
    try:
        import pandas as pd
        files = [f for p_ in ('*.xlsx', '*.xls') for f in glob.glob(os.path.join(HOLDINGS_DIR, p_))
                 if not os.path.basename(f).startswith('~$')]
        if not files:
            return
        key = lambda f: (int(re.match(r'(\d{6})', os.path.basename(f)).group(1))
                         if re.match(r'(\d{6})', os.path.basename(f)) else -1)
        latest = max(files, key=key)
        df = pd.read_excel(latest)
        HOLD_RECORDS.extend(df.to_dict('records'))
        for _, row in df.iterrows():
            if '자산' in df.columns and str(row.get('자산', '') or '').strip() not in ('채권', ''):
                continue    # 주식·선물·현금 줄은 채권 참고값에서 뺀다
            name = str(row.get('종목명', '') or '')
            m = re.search(r'(\d+)\s*(CB|EB|BW)', name)
            def d(v):
                if v is None or (not isinstance(v, str) and pd.isna(v)):
                    return ''
                return str(v).strip()[:10]
            rec = {'name': name, 'hosu': m.group(1) if m else '', 'type': m.group(2) if m else '',
                   'issu': d(row.get('발행일자')), 'xpir': d(row.get('상환일자'))}
            for col in ('종목코드', '예탁원종목코드'):
                code = str(row.get(col, '') or '').strip()
                if code.startswith('KR'):
                    HOLD_REF.setdefault(code, rec)
        print(f"  📁 보유내역 참고값: {os.path.basename(latest)} ({len(HOLD_REF)}개 코드)")
    except Exception as e:
        print(f"  ⚠ 보유내역 참고값 읽기 실패 (무시): {e}")


def holdings_ref(isin, lookup=''):
    return HOLD_REF.get(isin) or (HOLD_REF.get(lookup) if lookup else None)


def _is_date(s):
    return bool(re.fullmatch(r'\d{4}-\d{2}-\d{2}', str(s or '')))


# ============================================================
# [사명 변경·표기 차이 — 별칭사전 탭]
# ============================================================
# A: 원본표기·구 사명, B: DART표기·현 사명. 봇 검색과 DART 회사명 찾기가 양쪽 이름을 다 알아보게 한다.
# 새 별칭은 ① 상호변경안내 공시 ② 시트 종목명·교환대상 회사명이 바뀌었는데 주식코드는 그대로인 경우
# ③ 아래 KNOWN_RENAMES 에서 자동으로 추가한다(이미 있는 쌍은 건너뜀).
KNOWN_RENAMES = [
    ('탑코', '엔키홀딩스', '수동', '비상장 EB 발행사 사명변경 (2EB)'),
    ('탑코미디어', '엔키AX', '수동', '사명변경 (탑코 2EB 교환대상)'),
]
ALIAS_PAIRS = []
NEW_ALIASES = []
RENAME_DOCS = {}      # 접수번호 → (접수일, 회사명) : 상호변경안내 공시
_ALIAS_LOCK = threading.Lock()


def _norm_name(name):
    return re.sub(r'\s+|\(주\)|㈜|주식회사|\(유\)', '', str(name or '')).upper()


def load_aliases():
    ALIAS_PAIRS.clear()
    try:
        vals = sh.worksheet(SHEET_ALIAS).get_all_values()[1:]
    except Exception:
        vals = []
    for r in vals:
        r = list(r) + ['', '']
        if r[0].strip() and r[1].strip():
            ALIAS_PAIRS.append((r[0].strip(), r[1].strip()))
    for a, b, *_ in KNOWN_RENAMES:
        add_alias(a, b, *_)
    print(f"  🔁 별칭사전 {len(ALIAS_PAIRS)}쌍")


def add_alias(old, new, method='자동', note=''):
    old, new = str(old or '').strip(), str(new or '').strip()
    if not old or not new or _norm_name(old) == _norm_name(new):
        return False
    with _ALIAS_LOCK:
        key = {_norm_name(old), _norm_name(new)}
        if any({_norm_name(a), _norm_name(b)} == key for a, b in ALIAS_PAIRS):
            return False
        ALIAS_PAIRS.append((old, new))
        NEW_ALIASES.append([old, new, method, note])
    return True


def name_variants(name):
    """별칭사전으로 이어진 모든 이름 (구 사명·현 사명·다른 표기). 자기 자신 포함."""
    group, names = {_norm_name(name)}, {str(name or '').strip()}
    changed = True
    while changed:
        changed = False
        for a, b in ALIAS_PAIRS:
            na, nb = _norm_name(a), _norm_name(b)
            if (na in group) != (nb in group):
                group |= {na, nb}
                names |= {a, b}
                changed = True
    return [n for n in names if n]


def _corp_clean(n):
    n = re.sub(r'주식회사|\(주\)|㈜|유한회사', '', n or '')
    return re.sub(r'\s+', '', n).strip(' -:：.')


def parse_rename_doc(text):
    """상호변경안내 공시 → 이름 쌍 목록 [(이전, 이후), …]. 서식:
    '탑코미디어/상호변경안내/… 1. 변경내용 가. 변경전 국문 주식회사 탑코미디어 영문 … 나. 변경후 국문 주식회사
     엔키에이엑스(엔키AX) 영문 … 2. 변경사유 … 상호 약명(종목명)을 … 국문 : 엔키AX'"""
    t = re.sub(r'\s+', ' ', text or '')
    m = re.search(r'변경\s*전\s*국문\s*(.+?)\s*영문.*?변경\s*후\s*국문\s*(.+?)\s*(?:영문|2\s*\.\s*변경)', t)
    if not m:
        return []
    old_full, new_raw = _corp_clean(m.group(1)), m.group(2)
    paren = re.search(r'\(([^)]+)\)', new_raw)
    new_full = _corp_clean(re.sub(r'\([^)]*\)', '', new_raw))
    pairs = [(old_full, new_full)]
    if paren and _corp_clean(paren.group(1)) not in ('', new_full):
        pairs.append((new_full, _corp_clean(paren.group(1))))
    ab = re.search(r'약명\s*\(?\s*종목명\s*\)?.{0,60}?국문\s*[:：]\s*([^\s.]+)', t)
    if ab and _corp_clean(ab.group(1)) not in ('', new_full):
        pairs.append((new_full, _corp_clean(ab.group(1))))
    hd = re.match(r'\s*(?:\d{8}\s+\S+\s+\S+\s+)?(\S+?)/상호변경안내/', t)
    if hd and _corp_clean(hd.group(1)) not in ('', old_full):
        pairs.append((_corp_clean(hd.group(1)), old_full))     # 변경 전 종목 약명
    return list(dict.fromkeys((a, b) for a, b in pairs
                              if a and b and a != b and 2 <= len(a) <= 30 and 2 <= len(b) <= 30))


def note_rename_items(items):
    """공시 목록에서 상호변경안내를 모아 둔다 (본문은 실행 끝에 한 번에 읽음)."""
    for it in items or []:
        if '상호변경' in it.get('report_nm', '') and '[첨부' not in it.get('report_nm', ''):
            with _ALIAS_LOCK:
                RENAME_DOCS[it.get('rcept_no', '')] = (it.get('rcept_dt', ''), it.get('corp_name', ''))


def scan_rename_history(corp_codes):
    """회사마다 한 번만: 2015년 이후 거래소 공시에서 상호변경안내를 찾는다 (결과는 adjust_cache에 기록)."""
    todo = []
    for cc in sorted({c for c in corp_codes if c}):
        with _ADJ_LOCK:
            done = _ADJ_CACHE.get(f"{ADJ_PARSER_VER}:renscan1:{cc}")
        if not done:
            todo.append(cc)
    if not todo:
        return

    def one(cc):
        items = dart_list_since(cc, '20150101', max_pages=10, pblntf_ty='I')
        if items is not None:
            note_rename_items(items)
            with _ADJ_LOCK:
                _ADJ_CACHE[f"{ADJ_PARSER_VER}:renscan1:{cc}"] = TODAY
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        list(pool.map(one, todo))
    print(f"  🔎 사명 변경 이력 첫 확인: {len(todo)}개 회사")


def collect_official_names(corp_codes):
    """DART 기업개황: 정식 회사명 ↔ 종목명(약칭)이 다르면 별칭사전에 (예: 넥스트엔터테인먼트월드 ↔ NEW).
    회사마다 30일에 한 번만 조회 (adjust_cache)."""
    todo, n = [], 0
    for cc in sorted({c for c in corp_codes if c}):
        with _ADJ_LOCK:
            hit = _ADJ_CACHE.get(f"{ADJ_PARSER_VER}:coinfo1:{cc}")
        if hit and _is_date(hit[2]) and \
                (datetime.strptime(TODAY, '%Y-%m-%d') - datetime.strptime(hit[2], '%Y-%m-%d')).days < 30:
            continue
        todo.append(cc)

    def one(cc):
        r = http_get_retry(f"{DART_BASE}/company.json", params={'crtfc_key': DART_KEY, 'corp_code': cc},
                           timeout=15, kind='dart')
        try:
            d = r.json() if r is not None else {}
        except Exception:
            d = {}
        if d.get('status') == '000':
            with _ADJ_LOCK:
                _ADJ_CACHE[f"{ADJ_PARSER_VER}:coinfo1:{cc}"] = [d.get('corp_name', ''), d.get('stock_name', ''), TODAY]
    if todo:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            list(pool.map(one, todo))
        print(f"  🔎 기업개황(정식명칭·종목명) 조회: {len(todo)}개 회사")
    for cc in sorted({c for c in corp_codes if c}):
        with _ADJ_LOCK:
            hit = _ADJ_CACHE.get(f"{ADJ_PARSER_VER}:coinfo1:{cc}")
        if not hit:
            continue
        full, short = _corp_clean(hit[0]), _corp_clean(hit[1])
        if full and short and add_alias(full, short, '자동(정식명칭↔종목명)', f"DART 기업개황 {cc}"):
            n += 1
    return n


def holdings_name_pairs():
    """보유내역의 종목명(약칭) ↔ 발행기관명(정식명칭). 예: SK하이닉스 ↔ 에스케이하이닉스, 케이지모빌리티 ↔ KG모빌리티"""
    n = 0
    for x in HOLD_RECORDS:
        asset = str(x.get('자산', '') or '').strip()
        name, issuer = str(x.get('종목명', '') or '').strip(), str(x.get('발행기관명', '') or '').strip()
        if issuer in ('', 'nan') or name in ('', 'nan'):
            continue
        if asset == '주식':
            if re.search(r'\(보\)|우선주|RCPS|공모주|전환|신주', name):
                continue       # 전환신주·공모주 등 임시 종목명
        elif asset == '채권':
            name = re.sub(r'\s*\d+\s*(CB|EB|BW).*$', '', name)
            if not re.search(r'\d+\s*(CB|EB|BW)', str(x.get('종목명', ''))):
                continue
        else:
            continue
        if add_alias(_corp_clean(issuer), _corp_clean(name), '자동(보유내역 표기)', '발행기관명 ↔ 종목명'):
            n += 1
    return n


def collect_dart_renames():
    n, latest = 0, {}
    for rno, (rdt, corp) in sorted(RENAME_DOCS.items()):
        ck = f"{ADJ_PARSER_VER}:name2:{rno}"
        with _ADJ_LOCK:
            pairs = _ADJ_CACHE.get(ck)
        if pairs is None:
            pairs = [list(x) for x in parse_rename_doc(_fetch_document_text(rno))]
            with _ADJ_LOCK:
                _ADJ_CACHE[ck] = pairs
        for a, b in pairs:
            if add_alias(a, b, '자동(상호변경 공시)', f"{rdt[:4]}-{rdt[4:6]}-{rdt[6:]} {corp} {rno}"):
                n += 1
                print(f"  🔁 상호변경 공시: {a} → {b} ({corp}, {rdt})")
        latest[corp] = max(latest.get(corp, ('', '')), (rdt, pairs[0][1] if pairs else ''))
    for corp, (rdt, full) in latest.items():
        # 가장 최근 변경 후 정식 상호 ↔ DART 종목 약명 (예: 에프에스엔 ↔ FSN, 피에스일렉트로닉스 ↔ PS일렉트로닉스)
        if full and corp and add_alias(full, corp, '자동(상호변경 공시)', f"정식 상호 ↔ 종목 약명 ({rdt})"):
            n += 1
    return n


def save_new_aliases():
    if not NEW_ALIASES:
        return
    try:
        try:
            ws = sh.worksheet(SHEET_ALIAS)
        except Exception:
            ws = sh.add_worksheet(title=SHEET_ALIAS, rows=200, cols=4)
        ws.update([['원본표기·구 사명', 'DART표기·현 사명', '등록방법', '비고']], range_name='A1:D1')
        n = len(ws.col_values(1))
        rows = list(NEW_ALIASES)
        if ws.row_count < n + len(rows) + 1:
            ws.add_rows(n + len(rows) - ws.row_count + 50)
        ws.update(rows, range_name=f'A{n + 1}:D{n + len(rows)}')
        print(f"  ✅ 별칭사전에 {len(rows)}쌍 추가: " + ', '.join(f"{a}→{b}" for a, b, *_ in rows))
    except Exception as e:
        print(f"  ⚠ 별칭사전 저장 실패: {e}")


MANUAL_TERMS_FILE = os.environ.get('MANUAL_TERMS_FILE', 'manual_terms.json')
MANUAL_TERMS = {}


def load_manual_terms():
    """비상장 발행사처럼 발행결정 공시가 없는 종목의 발행조건(manual_terms.json, ISIN 기준)"""
    global MANUAL_TERMS
    try:
        with open(MANUAL_TERMS_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        MANUAL_TERMS = {k: v for k, v in data.items() if k.startswith('KR') and isinstance(v, dict)}
        print(f"📒 수동 발행조건 {len(MANUAL_TERMS)}종목 ({MANUAL_TERMS_FILE})")
    except FileNotFoundError:
        MANUAL_TERMS = {}
    except Exception as e:
        MANUAL_TERMS = {}
        print(f"  ⚠ {MANUAL_TERMS_FILE} 읽기 실패: {e}")


def _pick_next(schedule):
    nxt = next((p for p in schedule if (p.get('to_date') or p.get('pay_date')) >= TODAY), schedule[-1])
    return nxt


def apply_manual_terms(res, man):
    """SEIBRO·DART에서 못 가져온 칸만 수동 조건으로 채운다(이름은 수동 값이 우선 — 사명 변경 반영)."""
    used = []

    def fill(key, val):
        if val not in (None, '') and _s(res.get(key)) in (('', '-') if key == 'xrc_price' else ('',)):
            res[key] = val
            used.append(key)
    if man.get('corp_name'):
        res['corp_name'] = man['corp_name']
    if man.get('issuer_corp_code') and not res.get('issuer_corp_code'):
        res['issuer_corp_code'] = man['issuer_corp_code']
    for k in ('target_corp_name', 'target_stock_code', 'xrc_price', 'xrc_begin', 'xrc_end', 'coupon', 'ytm'):
        fill(k, man.get(k))
    if man.get('no_refix'):
        res['refix_rule'], res['refix_cycle_months'] = None, None
    if man.get('no_refix') and not _s(res.get('rfxg_floor')):
        res['rfxg_floor'] = res.get('xrc_price', '')
        used.append('rfxg_floor')
    elif man.get('rfxg_floor'):
        fill('rfxg_floor', man['rfxg_floor'])
    br = res.get('basic_row') or []
    if len(br) == 4 and man.get('issu_dt') and br[2] in ('', '-'):
        br[2] = man['issu_dt']
    if len(br) == 4 and man.get('xpir_dt') and br[3] in ('', '-'):
        br[3] = man['xpir_dt']
    put = res.get('put') or {}
    if man.get('put_schedule') and not res.get('put_schedule') and _s(put.get('put_date')) in ('', '-'):
        sch = man['put_schedule']
        nxt = _pick_next(sch)
        res['put_schedule'] = sch
        res['put'] = {'put_begin': nxt['from_date'], 'put_end': nxt['to_date'], 'put_date': nxt['pay_date']}
        used.append('PUT')
    call = res.get('call') or {}
    if _s(call.get('call_ratio')) in ('', '-') and not res.get('call_schedule'):
        if man.get('call') == '-':
            res['call'] = {'call_ratio': '-', 'call_begin': '-', 'call_end': '-', 'fallback': False}
            used.append('CALL(없음)')
        elif man.get('call_schedule'):
            sch = man['call_schedule']
            res['call_schedule'] = sch
            res['call'] = {'call_ratio': man.get('call_ratio', ''), 'call_begin': sch[0]['from_date'],
                           'call_end': sch[-1]['from_date'], 'fallback': False}
            if man.get('ytc'):
                res['ytc'] = man['ytc']
            used.append('CALL')
    if used:
        if res.get('doc_status') not in DART_TRUSTED:
            res['doc_status'] = 'manual'
        res.setdefault('manual_notes', []).append(
            f"발행결정 공시 없음(비상장 발행사) → {MANUAL_TERMS_FILE} 조건 사용: {','.join(used)}")
        print(f"  📒 수동 발행조건 적용: {', '.join(used)}")
    return res


def get_mezzanine_data(isin, existing_row):
    _doc_cache().clear()
    lookup = canonical_isin(isin)
    if lookup != isin:
        print(f"  🔍 {isin} (임시코드 → 원래 ISIN {lookup}로 조회)", end=' ')
    else:
        print(f"  🔍 {isin}", end=' ')
    basic = parse_bond_basic(lookup)
    issuer_stock_code = isin_to_issuer_stock_code(lookup)
    issuer_corp_code = ''
    issuer_corp_name = ''
    if issuer_stock_code:
        issuer_corp_code, issuer_corp_name = get_dart_info_by_stock_code(issuer_stock_code)
        if issuer_corp_code:
            print(f" [발행사: {issuer_corp_name} / 주식코드: {issuer_stock_code}]")
        else:
            print(f" [발행사 stock_code={issuer_stock_code}, DART 매칭 실패]")
    else:
        print(" [발행사 stock_code 추출 실패]")
    if not issuer_corp_code:
        # 비상장·코넥스 등 주식코드로 못 찾으면 시트의 회사명으로 DART 기업코드를 찾는다 (정확히 같은 이름만)
        nm0 = re.sub(r'\(.*?\)|\d+\s*(CB|EB|BW).*$', '', _cell(existing_row, 0)).strip()
        for nm in ([nm0] + [x for x in name_variants(nm0) if x != nm0]) if nm0 else []:
            if DART_NAME_DICT.get(nm):      # 구 사명·현 사명 어느 쪽이든 (별칭사전)
                issuer_corp_code, issuer_corp_name = DART_NAME_DICT[nm], nm
                print(f"  ↳ 회사명 '{nm}'으로 DART 기업코드 찾음: {issuer_corp_code}")
                break

    ref = holdings_ref(isin, lookup)
    basic_source = 'seibro' if basic else ''
    if not basic and ref and ref.get('issu') and ref.get('xpir') and ref.get('type'):
        # SEIBRO가 기본정보를 안 주는 종목: 보유내역 파일의 회차·종류·발행일·만기로 대신한다
        basic = {'secn_nm': ref['name'], 'hosu': ref['hosu'] or '-', 'bond_type': ref['type'],
                 'issu_dt': ref['issu'], 'xpir_dt': ref['xpir'], 'coupon': ''}
        basic_source = 'holdings'
        print(f"   ↳ SEIBRO 기본정보 없음 → 보유내역 파일 값 사용 ({ref['name']})")

    if basic:
        bond_type = basic['bond_type']
        if issuer_corp_name:
            corp_name = issuer_corp_name
        else:
            m = re.match(r'([가-힣a-zA-Z\s]+?)\s*\d+\s*(?:CB|EB|BW)', basic['secn_nm'])
            corp_name = m.group(1).strip() if m else (basic['secn_nm'].split('(')[0].strip())
        basic_row = [basic['hosu'], basic['bond_type'], basic['issu_dt'], basic['xpir_dt']]
        coupon = basic['coupon']
        issu_dt = basic['issu_dt']
        print(f"   → {corp_name} {basic['hosu']}회 {basic['bond_type']}")
    else:
        print("   → ⚠ getBondStatInfo 실패 (기존값 유지)")
        corp_name = issuer_corp_name or (existing_row[0].strip() if existing_row else '-')
        bond_type = existing_row[3].strip() if len(existing_row) > 3 else '-'
        basic_row = [
            existing_row[2].strip() if len(existing_row) > 2 else '-',
            existing_row[3].strip() if len(existing_row) > 3 else '-',
            existing_row[4].strip() if len(existing_row) > 4 else '-',
            existing_row[5].strip() if len(existing_row) > 5 else '-',
        ]
        coupon = existing_row[6].strip() if len(existing_row) > 6 else ''
        issu_dt = existing_row[4].strip() if len(existing_row) > 4 else ''

    exercise = parse_exercise_info(lookup) if API_STOCK_APPROVED else {
        'xrc_price': '', 'xrc_begin': '', 'xrc_end': '', 'xrc_stk_isin': '', 'xrc_stk_name': ''}
    seibro_has_price = bool(exercise.get('xrc_price'))
    if not exercise.get('xrc_price') and _adj_n(_cell(existing_row or [], 8)):
        # SEIBRO가 행사가를 일시적으로 빈 값으로 주면 가액조정·플로어 계산의 기준이 사라져
        # 낮아진 플로어가 발행 당시 값으로 되돌아간다(대동기어 6CB) → 시트의 현재 행사가로 계산
        exercise['xrc_price'] = _cell(existing_row, 8)
        print(f"  ↳ SEIBRO 행사가 없음 → 시트 행사가 {exercise['xrc_price']} 기준으로 계산")

    target_stock_code = ''
    target_corp_name = ''
    if bond_type == 'EB' and exercise.get('xrc_stk_isin'):
        target_stock_code = stock_isin_to_code(exercise['xrc_stk_isin'])
        if target_stock_code:
            _, target_corp_name = get_dart_info_by_stock_code(target_stock_code)
        if not target_corp_name:
            target_corp_name = exercise.get('xrc_stk_name', '')
        print(f"  🎯 교환대상: {target_corp_name} ({target_stock_code})")

    seibro_pc = parse_put_call_seibro(lookup) if API_BOND_APPROVED else {
        'put_begin': '', 'put_end': '', 'put_date': '',
        'call_ratio': '', 'call_begin': '', 'call_end': ''}

    hosu = basic_row[0] if basic_row and basic_row[0] not in ('', '-') else ''
    dart_data = empty_dart_data('skipped')
    if API_DART and issu_dt and issu_dt != '-' and issuer_corp_code:
        print(f"  🌐 DART 조회 중... (발행일: {issu_dt}, {hosu}회 {bond_type}, corp_code: {issuer_corp_code})")
        dart_data = parse_dart_for_bond(issuer_corp_code, issu_dt,
                                        xrc_price=exercise.get('xrc_price', ''),
                                        bond_type=bond_type, hosu=hosu)
        print(f"  📄 공시 검증: {dart_data.get('doc_status')}")
    else:
        print(f"  ℹ DART 스킵 (issu_dt={issu_dt}, corp_code={issuer_corp_code})")

    # v3.1 가액조정 공시(리픽싱·병합·분할·무상증자·할인발행) 반영 → 현재 행사가액·플로어
    xrc_price, rfxg_floor = exercise.get('xrc_price', ''), dart_data['rfxg_floor']
    adj = {'notes': [], 'checks': [], 'capital': False, 'n': 0}
    blind = ''      # 이번 실행에 가액조정 정보가 빠졌으면 그 이유 (→ 시트의 기존 값을 건드리지 않는다)
    if API_DART and issuer_corp_code and hosu and _is_date(issu_dt):
        try:
            # 자본변동(병합·분할·증자)은 교환사채면 교환대상 회사 것을 본다 (발행사 것을 보면 안 됨: MH머트리얼즈 1EB→한국선재)
            cap_corp = ''
            if bond_type == 'EB':
                tcode = target_stock_code or _cell(existing_row or [], 22)
                if not tcode:
                    cap_corp = 'NONE'
                elif tcode != issuer_stock_code:
                    cap_corp = DART_CORP_DICT.get(tcode) or 'NONE'
            hist = fetch_adjust_history(issuer_corp_code, issu_dt, hosu, dart_data.get('init_price', ''), cap_corp)
        except Exception as e:
            hist = None
            print(f"  ⚠ 가액조정 공시 조회 오류: {e}")
        if hist is not None:
            events, caps, cap_events = hist
            # SEIBRO(없으면 시트) 행사가를 공시로 계산한 값과 맞춰 본다: 자본변동 반영 전 값이면 공시 계산값으로
            rec = reconcile_price(xrc_price, 'SEIBRO' if seibro_has_price else '시트', dart_data.get('init_price', ''),
                                  issu_dt, events, cap_events, TODAY)
            if rec:
                print(f"  ⚖ {rec['note']}")
                rec_note = rec['note']
                xrc_price = rec['price']
            else:
                rec_note = ''
            S0, I0 = _adj_n(xrc_price), _adj_n(dart_data.get('init_price', ''))
            if not events and not caps and S0 and I0 and abs(S0 - I0) > I0 * 0.001:
                # 행사가는 최초가에서 바뀌었는데(리픽싱·증자·병합 등) 그 근거 공시가 이번 목록에 없다
                blind = f"행사가 {xrc_price}≠최초가 {dart_data.get('init_price')}인데 조정·자본변동 공시를 못 찾음"
            a = apply_adjustments(xrc_price, rfxg_floor, dart_data.get('rfxg_none', False), events, caps,
                                  TODAY, dart_data.get('init_price', ''), issu_dt)
            adj.update(notes=([rec_note] if rec_note else []) + a['notes'], checks=a['checks'], capital=a['capital'],
                       n=len(events),
                       last_date=a.get('last_date', ''),
                       market_dates=[e['date'] for e in events if e.get('market') and e['date'] <= TODAY])
            if (a['price'], a['floor']) != (xrc_price, rfxg_floor) or events:
                print(f"  🔧 가액조정 공시 {len(events)}건 → 행사가 {xrc_price or '?'}→{a['price']}, "
                      f"플로어 {rfxg_floor or '?'}→{a['floor']}")
            xrc_price, rfxg_floor = a['price'], a['floor']
        else:
            blind = '가액조정 공시 목록 조회 실패'
            print("  ℹ 가액조정 공시 목록 조회 실패")
    # 정보가 빠진 실행(공시 목록 조회 실패, 또는 행사가가 바뀐 근거 공시가 이번엔 안 보임)에서는
    # 병합·증자·할인발행으로 조정해 둔 시트 값이 발행 당시 값으로 되돌아갈 수 있다 → 시트의 기존 값 유지.
    # (플로어와 행사가의 크기 비교로 판단하지 않는다: 계약에 따라 플로어가 행사가보다 높을 수도 있음)
    if blind:
        old_p, old_f = _cell(existing_row or [], 8), _cell(existing_row or [], 9)
        kept = []
        if old_f and old_f != rfxg_floor:
            kept.append(f"플로어 {old_f}(계산값 {rfxg_floor or '빈칸'})")
            rfxg_floor = old_f
        if hist is None and old_p and old_p != xrc_price:
            kept.append(f"행사가 {old_p}(SEIBRO {xrc_price or '빈칸'})")
            xrc_price = old_p
        if kept:
            print(f"  ↺ {blind} → 기존 {', '.join(kept)} 유지")
            adj['notes'] = list(adj['notes']) + [f"{blind} → 기존 {', '.join(kept)} 유지"]

    final_xrc_begin = dart_data.get('xrc_begin_dart') or exercise['xrc_begin']
    final_xrc_end = dart_data.get('xrc_end_dart') or exercise['xrc_end']

    if dart_data['put_begin'] == '-':
        final_put = {'put_begin': '-', 'put_end': '-', 'put_date': '-'}
    else:
        final_put = {
            'put_begin': dart_data['put_begin'] or seibro_pc['put_begin'],
            'put_end': dart_data['put_end'] or seibro_pc['put_end'],
            'put_date': dart_data['put_date'] or seibro_pc['put_date'],
        }

    if dart_data['call_ratio'] == '-':
        final_call = {'call_ratio': '-', 'call_begin': '-', 'call_end': '-', 'fallback': False}
    else:
        final_call = {
            'call_ratio': dart_data['call_ratio'] or seibro_pc['call_ratio'],
            'call_begin': dart_data['call_begin'] or seibro_pc['call_begin'],
            'call_end': dart_data['call_end'] or seibro_pc['call_end'],
            'fallback': dart_data.get('call_fallback', False),
        }

    # 날짜가 뒤바뀐 채로 읽힌 경우 바로잡기 (시작≤종료)
    if _is_date(final_call['call_begin']) and _is_date(final_call['call_end']) \
            and final_call['call_begin'] > final_call['call_end']:
        final_call['call_begin'], final_call['call_end'] = final_call['call_end'], final_call['call_begin']
    if _is_date(final_xrc_begin) and _is_date(final_xrc_end) and final_xrc_begin > final_xrc_end:
        final_xrc_begin, final_xrc_end = final_xrc_end, final_xrc_begin

    if API_DART and target_stock_code and DART_CORP_DICT.get(target_stock_code) and _is_date(issu_dt):
        try:    # 교환대상 회사의 상호변경 공시도 별칭사전에 (예: 탑코미디어 → 엔키AX)
            note_rename_items(dart_list_since(DART_CORP_DICT[target_stock_code], issu_dt.replace('-', '')))
        except Exception:
            pass

    result = {
        'isin': isin, 'lookup_isin': lookup, 'basic_ok': bool(basic), 'basic_source': basic_source,
        'hold_ref': ref or {},
        'secn_nm': basic['secn_nm'] if basic else '',
        'doc_status': dart_data.get('doc_status', ''),
        'corp_name': corp_name, 'basic_row': basic_row, 'coupon': coupon,
        'ytm': dart_data['ytm'], 'xrc_price': xrc_price,
        'rfxg_floor': rfxg_floor, 'xrc_begin': final_xrc_begin, 'xrc_end': final_xrc_end,
        'adj_notes': adj['notes'], 'adj_checks': adj['checks'], 'adj_capital': adj['capital'],
        'call_estimated': bool(dart_data.get('call_estimated')),
        # 권리현황 카드용
        'issue_amount': dart_data.get('issue_amount', ''), 'adj_last_date': adj.get('last_date', ''),
        'adj_market_dates': adj.get('market_dates', []),
        'refix_pct': _refix_pct(dart_data.get('rfxg_floor'), dart_data.get('init_price'), dart_data.get('rfxg_none')),
        'rfxg_none': bool(dart_data.get('rfxg_none')),
        'put': final_put, 'call': final_call, 'ytc': dart_data.get('ytc', ''),
        'issuer_stock_code': issuer_stock_code, 'issuer_corp_code': issuer_corp_code,
        'target_corp_name': target_corp_name, 'target_stock_code': target_stock_code,
        'refix_cycle_months': dart_data.get('refix_cycle_months'),
        'refix_rule': dart_data.get('refix_rule'),
        'put_schedule': dart_data.get('put_schedule', []),
        'call_schedule': dart_data.get('call_schedule', []),
        'put_estimated': dart_data.get('put_estimated') or '',
        'init_price': dart_data.get('init_price', ''),
        'rfxg_restate': dart_data.get('rfxg_restate'),
        'issu_dt': issu_dt, 'xpir_dt': basic_row[3] if len(basic_row) > 3 else '',
    }
    man = MANUAL_TERMS.get(isin) or MANUAL_TERMS.get(lookup)
    if man:
        apply_manual_terms(result, man)
    return result


# ============================================================
# [풋콜스케줄 시트 빌드]
# ============================================================
def build_schedule_rows(data, capital_actions=None):
    rows = []
    isin = data['isin']
    name = data['corp_name']
    capital_note = ''
    if capital_actions:
        capital_note = ' / '.join([f"{a['type']}({a['date']})" for a in capital_actions])
    if data['xrc_begin'] and data['xrc_begin'] != '-':
        rows.append([isin, name, '전환청구시작', '', data['xrc_begin'], '', '', '', capital_note])
    if data['xrc_end'] and data['xrc_end'] != '-':
        rows.append([isin, name, '전환청구종료', '', data['xrc_end'], '', '', '', capital_note])
    if data['xpir_dt'] and data['xpir_dt'] != '-':
        rows.append([isin, name, '만기', '', data['xpir_dt'], '', '', '', capital_note])
    floor_str = f"{data['rfxg_floor']}" if data.get('rfxg_floor') else ''
    for i, d in enumerate(refix_dates(data), start=1):
        rows.append([isin, name, '리픽싱', f"{i}차", d, '', '', floor_str, capital_note])
    for put in data.get('put_schedule', []):
        rate_str = f"{put['rate']}%" if put.get('rate') else ''
        if put.get('estimated'):
            # 서술형 공시에서 계산한 일정 (영업일 보정 없음) → 비고 '추정'
            if put.get('from_date'):
                note = '추정(서술형 공시 계산)' if not capital_note else f"{capital_note} / 추정(서술형 공시 계산)"
                rows.append([isin, name, '풋옵션', f"{put['chasu']}차", put['from_date'], put.get('to_date', ''),
                             put.get('pay_date', ''), rate_str, note])
            else:
                # 청구기간 규칙도 없으면 지급일만 → 봇이 날짜를 읽도록 시작일 칸에 지급일, 차수에 '(지급일)'
                note = '추정·청구기간 공시 확인' if not capital_note else f"{capital_note} / 추정·청구기간 공시 확인"
                rows.append([isin, name, '풋옵션', f"{put['chasu']}차(지급일)", put.get('pay_date', ''), '',
                             put.get('pay_date', ''), rate_str, note])
            continue
        rows.append([isin, name, '풋옵션', f"{put['chasu']}차",
                     put.get('from_date', '') or '', put.get('to_date', '') or '',
                     put.get('pay_date', '') or '', rate_str, capital_note])
    for call in data.get('call_schedule', []):
        rate_str = f"{call['rate']}%" if call.get('rate') else ''
        # 추정 생성된 콜(서술문에서 주기로 자동생성)은 비고에 '추정' 표기
        note = capital_note
        if call.get('estimated'):
            note = ('추정' if not note else f"{note} / 추정")
        rows.append([isin, name, '콜옵션', f"{call['chasu']}차",
                     call.get('from_date', '') or '', call.get('to_date', '') or '',
                     call.get('pay_date', '') or '', rate_str, note])
    return rows


def refix_dates(data):
    """조회 결과(+시트 값)로 리픽싱 조정일 목록. 공시 조항 규칙이 있으면 그것으로, 없으면 주기만으로."""
    issu, xpir = data.get('issu_dt') or '', data.get('xpir_dt') or ''
    rule = data.get('refix_rule')
    if rule:
        return refix_schedule_from_rule(rule, issu, xpir, data.get('xrc_end') or '')
    if data.get('refix_cycle_months'):
        return [e['date'] for e in calculate_refix_schedule(issu, xpir, data['refix_cycle_months'])]
    return []


SCHEDULE_HEADERS = ['종목코드', '종목명', '이벤트유형', '차수', '시작일', '종료일', '지급일', '비율/금리', '비고']


def _get_schedule_ws(min_rows=3000):
    try:
        return sh.worksheet(SHEET_SCHEDULE)
    except gspread.exceptions.WorksheetNotFound:
        ws = sh.add_worksheet(title=SHEET_SCHEDULE, rows=max(3000, min_rows), cols=10)
        print(f"  ✅ '{SHEET_SCHEDULE}' 시트 새로 생성")
        return ws


def read_existing_schedule():
    """기존 풋콜스케줄 행을 ISIN별로 묶어 반환 (조회 실패 종목의 일정 유지용)."""
    try:
        values = _get_schedule_ws().get_all_values()
    except Exception as e:
        print(f"  ⚠ 기존 풋콜스케줄 읽기 실패: {e}")
        return {}
    grouped = defaultdict(list)
    for row in values[1:]:
        if row and row[0].strip():
            grouped[row[0].strip()].append((row + [''] * 9)[:9])
    return grouped


def update_schedule_sheet(all_schedule_rows):
    """v3.0: 먼저 새 행을 쓰고 남는 아래쪽만 지운다.
    (예전: 전체를 지운 뒤 쓰기 → 중간에 실패하면 스케줄이 통째로 비었음)"""
    print(f"\n📝 풋콜스케줄 시트 업데이트 ({len(all_schedule_rows)}행)...")
    ws_schedule = _get_schedule_ws(len(all_schedule_rows) + 100)
    n = len(all_schedule_rows)
    try:
        current_row_count = ws_schedule.row_count
    except Exception:
        current_row_count = 3000
    if current_row_count < n + 1:
        ws_schedule.add_rows(n + 100 - current_row_count)
        current_row_count = n + 100
    ws_schedule.update([SCHEDULE_HEADERS] + all_schedule_rows, range_name=f'A1:I{n + 1}')
    time.sleep(1.0)
    if current_row_count > n + 1:
        ws_schedule.batch_clear([f'A{n + 2}:I{current_row_count}'])
        time.sleep(1.0)
    print("  🎨 색상 적용 중...")
    event_colors = {
        '전환청구시작': {'red': 0.85, 'green': 0.88, 'blue': 0.95},
        '전환청구종료': {'red': 0.85, 'green': 0.88, 'blue': 0.95},
        '만기': {'red': 0.95, 'green': 0.80, 'blue': 0.80},
        '리픽싱': {'red': 1.00, 'green': 0.95, 'blue': 0.80},
        '풋옵션': {'red': 0.85, 'green': 0.93, 'blue': 0.83},
        '콜옵션': {'red': 0.90, 'green': 0.81, 'blue': 0.95},
    }
    white = {'red': 1, 'green': 1, 'blue': 1}
    formats = [{'range': 'A1:I1', 'format': {
        'textFormat': {'bold': True, 'foregroundColor': white},
        'backgroundColor': {'red': 0.27, 'green': 0.45, 'blue': 0.77},
        'horizontalAlignment': 'CENTER'}}]
    if current_row_count > 1:
        formats.append({'range': f'A2:I{current_row_count}', 'format': {'backgroundColor': white}})
    for i, row in enumerate(all_schedule_rows, start=2):
        color = event_colors.get(row[2])
        if color:
            formats.append({'range': f'A{i}:I{i}', 'format': {'backgroundColor': color}})
    for i in range(0, len(formats), 200):
        try:
            ws_schedule.batch_format(formats[i:i + 200])
            time.sleep(0.5)
        except Exception as e:
            print(f"  ⚠ 색상 적용 실패 (값은 정상 기록됨): {e}")
            break
    try:
        ws_schedule.freeze(rows=1)
    except Exception:
        pass
    print("  ✅ 풋콜스케줄 시트 업데이트 완료")


def update_capital_action_sheet(all_actions):
    print("\n📊 자본변동이력 시트 업데이트...")
    try:
        ws_ca = sh.worksheet(SHEET_CAPITAL_ACTION)
    except gspread.exceptions.WorksheetNotFound:
        ws_ca = sh.add_worksheet(title=SHEET_CAPITAL_ACTION, rows=500, cols=6)
        print(f"  ✅ '{SHEET_CAPITAL_ACTION}' 시트 새로 생성")
    headers = ['감지일자', '종목명', '자본변동유형', '공시일자', '보고서명', 'DART링크']
    ws_ca.update([headers], range_name='A1:F1')
    ws_ca.format('A1:F1', {
        'textFormat': {'bold': True, 'foregroundColor': {'red': 1, 'green': 1, 'blue': 1}},
        'backgroundColor': {'red': 0.6, 'green': 0.2, 'blue': 0.2},
        'horizontalAlignment': 'CENTER'})
    time.sleep(1.0)
    today = TODAY
    new_rows = []
    for stock_name, actions in all_actions.items():
        for a in actions:
            new_rows.append([today, stock_name, a['type'], a['date'], a['report_name'], a['link']])
    if not new_rows:
        print("  ℹ 신규 자본변동 없음")
        return
    existing = ws_ca.get_all_values()
    existing_data = existing[1:] if len(existing) > 1 else []
    existing_links = set(row[5] for row in existing_data if len(row) > 5)
    deduped_new = [r for r in new_rows if r[5] not in existing_links]
    if not deduped_new:
        print(f"  ℹ 모두 중복 (기존 {len(existing_data)}개 기록)")
        return
    all_rows = existing_data + deduped_new
    all_rows.sort(key=lambda r: r[3] if len(r) > 3 else '', reverse=True)
    ws_ca.batch_clear(['A2:F500'])
    time.sleep(1.0)
    ws_ca.update(all_rows, range_name=f'A2:F{len(all_rows)+1}')
    time.sleep(1.0)
    print(f"  ✅ {len(deduped_new)}건 신규 추가 (전체 {len(all_rows)}건)")


# ============================================================
# [v3.0 포트폴리오 행 병합·점검]
# ============================================================
# 포트폴리오 시트 열 (0부터): A종목명 B종목코드 C회차 D종류 E발행일 F만기일 G Coupon H YTM
# I행사가액 J리픽싱플로어 K/L권리청구 시작/종료 M/N/O PUT 시작/종료/지급 P YTP(수동, 건드리지 않음)
# Q/R/S CALL 비율/시작/종료 T YTC U발행사주식코드 V교환대상회사명 W교환대상주식코드
# X CALL비율(수동) Y 자동점검 Z(미사용) AA 최근업데이트 AB~AD 보유내역(update_holdings.py)
COL_LETTERS = ['A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M', 'N', 'O', 'P',
               'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z', 'AA']
COL_NAMES = ['종목명', '종목코드', '회차', '종류', '발행일', '만기일', 'Coupon', 'YTM', '행사가액',
             '리픽싱플로어', '권리청구시작', '권리청구종료', 'PUT시작', 'PUT종료', 'PUT지급', 'YTP',
             'CALL비율', 'CALL시작', 'CALL종료', 'YTC', '발행사코드', '교환대상', '교환대상코드']
CHECK_COL = 24          # Y
UPDATED_COL = 26        # AA
DART_TRUSTED = ('verified',)          # 공시 회차까지 확인된 상태
SCHEDULE_REBUILD = ('verified', 'unverified', 'manual')   # 이 상태일 때만 풋콜스케줄 새로 만듦

COLOR_WHITE = {'red': 1.0, 'green': 1.0, 'blue': 1.0}
COLOR_ERROR = {'red': 0.98, 'green': 0.80, 'blue': 0.80}    # 연한 빨강: 값이 틀렸을 가능성 높음
COLOR_CHECK = {'red': 1.0, 'green': 0.90, 'blue': 0.75}     # 연한 주황: 확인 필요
COLOR_FALLBACK = {'red': 1.0, 'green': 0.95, 'blue': 0.5}   # Q열 노랑: CALL 비율 추정


def _cell(row, idx):
    if row is None or len(row) <= idx or row[idx] is None:
        return ''
    return str(row[idx]).strip()


def _s(v):
    return '' if v is None else str(v).strip()


def _keep(new, old):
    """새 값이 비어 있으면 기존 값 유지. '-'(없음 확인)는 그대로 반영."""
    new = _s(new)
    return new if new != '' else old


def merge_row_values(r, cur_row):
    """이번 실행 결과(r)와 현재 시트 행(cur_row)을 합쳐 쓸 값을 만든다.
    규칙: 새 값이 있으면(‘-’ 포함) 새 값, 비었으면 기존 값 유지.
    반환: ({열번호: 값} — A(0), C~O(2~14), Q~W(16~22),
           공시를 제대로 읽었는데도 못 찾아 기존값을 남긴 칸 이름 목록)"""
    old = lambda i: _cell(cur_row, i)
    trusted = r.get('doc_status') in DART_TRUSTED
    kept = []

    def dart(new, i):
        new = _s(new)
        if new == '' and trusted and old(i) not in ('', '-'):
            kept.append(COL_NAMES[i])
        return new if new != '' else old(i)

    v = {}
    v[0] = _keep('' if r.get('corp_name') == '-' else r.get('corp_name'), old(0))
    br = r.get('basic_row') or ['', '', '', '']
    for k in range(4):
        v[2 + k] = _keep(br[k] if br[k] != '-' else '', old(2 + k)) if r.get('basic_ok') else old(2 + k)
    v[6] = _keep(r.get('coupon'), old(6))
    v[7] = dart(r.get('ytm'), 7)
    v[8] = _keep(r.get('xrc_price'), old(8))
    v[9] = dart(r.get('rfxg_floor'), 9)
    v[10] = _keep(r.get('xrc_begin'), old(10))
    v[11] = _keep(r.get('xrc_end'), old(11))
    put = r.get('put') or {}
    v[12] = dart(put.get('put_begin'), 12)
    v[13] = dart(put.get('put_end'), 13)
    v[14] = dart(put.get('put_date'), 14)
    call = r.get('call') or {}
    v[16] = dart(call.get('call_ratio'), 16)
    v[17] = dart(call.get('call_begin'), 17)
    v[18] = dart(call.get('call_end'), 18)
    v[19] = dart(r.get('ytc'), 19)
    v[20] = _keep(r.get('issuer_stock_code'), old(20))
    if r.get('basic_ok') and v[3] in ('CB', 'BW'):
        # 전환사채·BW에는 교환대상이 없다 (다른 종목 값이 밀려 들어온 경우 정리)
        v[21], v[22] = '', ''
    else:
        v[21] = _keep(r.get('target_corp_name'), old(21))
        v[22] = _keep(r.get('target_stock_code'), old(22))
    if r.get('_has_manual_call'):
        v[16] = r['_manual_call_ratio']
        if COL_NAMES[16] in kept:
            kept.remove(COL_NAMES[16])
    # 교환사채는 공시에 최저조정가액 칸이 없는 게 보통 → 예전 방식(행사가액) 값이 남아 있어도 알리지 않음
    if COL_NAMES[9] in kept and (v[3] == 'EB' or old(9) == v[8]):
        kept.remove(COL_NAMES[9])
    return v, kept


def _d(s):
    try:
        return datetime.strptime(_s(s)[:10], '%Y-%m-%d')
    except Exception:
        return None


def _num(s):
    try:
        return float(_s(s).replace(',', '').replace('%', ''))
    except Exception:
        return None


def is_mezzanine(v):
    return _s(v.get(3) if isinstance(v, dict) else v[3]) in ('CB', 'EB', 'BW')


def row_notes(r, v=None):
    """Y열에 '참고:'로 남길 메모(색 표시 안 함) — 값을 공시로 바로잡은 내역 등."""
    if v is not None and r.get('basic_ok') and not is_mezzanine(v):
        return ['CB·EB·BW가 아닌 채권 → 자동점검 생략']
    notes = list(r.get('adj_notes') or [])
    notes += list(r.get('manual_notes') or [])
    if r.get('basic_source') == 'holdings':
        notes.append('SEIBRO 기본정보 없음 → 회차·발행일·만기는 보유내역 파일 기준')
    if r.get('put_estimated') == 'window':
        notes.append('PUT 일정은 서술형 공시로 계산(청구 종료일이 휴일이면 다음 영업일)')
    if r.get('call_estimated'):
        notes.append('CALL 일정은 서술형 공시로 계산')
    return notes


def check_row(v, r, dup_count=1, kept=None):
    """값 점검. 반환: (오류 목록, 확인필요 목록)"""
    errors, checks = [], []
    if kept:
        checks.append('공시에서 못 읽어 기존값 유지: ' + ','.join(kept))
    issu, xpir = _d(v[4]), _d(v[5])
    xb, xe = _d(v[10]), _d(v[11])
    pb, pe, pp = _d(v[12]), _d(v[13]), _d(v[14])
    cb, ce = _d(v[17]), _d(v[18])

    if issu and xpir and issu >= xpir:
        errors.append('발행일≥만기일')
    if xb and xe and xb > xe:
        errors.append('권리청구 시작>종료')
    if xe and xpir and xe > xpir:
        errors.append('권리청구 종료>만기')
    if xb and issu and xb < issu:
        errors.append('권리청구 시작<발행일')
    if pb and pe and pb > pe:
        errors.append('PUT 시작>종료')
    if pe and pp and pe > pp:
        errors.append('PUT 종료>지급일')
    if pp and xpir and pp > xpir:
        errors.append('PUT 지급일>만기')
    if pp and issu and pp <= issu:
        errors.append('PUT 지급일≤발행일')
    if cb and ce and cb > ce:
        errors.append('CALL 시작>종료')
    if cb and xpir and cb > xpir:
        errors.append('CALL 시작>만기')

    status = r.get('doc_status', '')
    if r.get('_error'):
        errors.append(f"처리 오류(기존값 유지): {r['_error'][:60]}")
    if status == 'mismatch':
        errors.append('같은 회차 발행공시 없음(다른 회차 공시만 있음) → 공시값 기존 유지')
    if dup_count > 1:
        errors.append(f'같은 종목코드 행 {dup_count}개(중복)')

    if not r.get('_error'):
        ref = r.get('hold_ref') or {}
        if r.get('basic_source') == 'seibro' and ref.get('issu') and v[4] and ref['issu'] != v[4]:
            errors.append(f"보유내역 발행일({ref['issu']})과 다름")
        if r.get('basic_source') == 'seibro' and ref.get('xpir') and v[5] and ref['xpir'] != v[5]:
            checks.append(f"보유내역 만기일({ref['xpir']})과 다름")
        if not r.get('basic_ok'):
            checks.append('SEIBRO 기본정보 조회 실패 → 회차·발행일·만기 기존 유지')
        if status == 'unverified':
            checks.append('공시 회차 확인 못 함')
        elif status == 'none':
            checks.append('발행결정 공시 못 찾음')
        elif status in ('http_fail', 'parse_error'):
            checks.append('DART 조회 실패 → 공시값 기존 유지')
        elif status == 'skipped' and not r.get('issuer_corp_code'):
            checks.append('발행사 DART 코드 없음 → 공시 조회 생략')

    checks += r.get('adj_checks') or []
    price, floor = _num(v[8]), _num(v[9])
    init = _num(r.get('init_price'))
    if r.get('adj_capital'):
        pass    # 병합·분할·증자 등 가액조정을 공시로 확인해 플로어까지 반영함 (참고 메모로 남김)
    elif price and init and v[3] in ('CB', 'BW') and (price > init * 1.05 or price < init * 0.45):
        # 리픽싱만으로는 최초가의 약 50~100% 범위를 벗어나기 어렵다 → 주식병합·분할·무상증자 등 추정
        checks.append(f'자본변동 추정(공시 최초가 {r["init_price"]}→현재 {v[8]}): 플로어가 발행 당시 기준일 수 있음')
    if r.get('adj_capital') and r.get('rfxg_restate') is False and v[9] and v[9] != '-':
        checks.append("플로어 조항에 '이미 조정한 경우 그 가액 기준' 문구가 없는데 병합·증자 비율로 플로어를 조정함 → 계약 확인")
    if price and floor and floor > price * 1.0006:
        checks.append('플로어>행사가(계약상 한도가 그대로인 경우인지, 자본변동 조정 누락인지 확인)')
    if not v[8]:
        checks.append('행사가액 없음')
    if r.get('put_estimated') == 'pay_only':
        checks.append('PUT 청구기간 공시에 없음(지급일만 추정)')
    ratio = _num(v[16])
    if ratio and ratio > 0 and (not cb or not ce):
        checks.append('CALL 비율은 있는데 기간 없음')
    if not v[12] and not v[13] and not v[14]:
        checks.append('PUT 정보 없음')
    checks += refix_checks(v, r, price, floor)
    return errors, checks


def refix_checks(v, r, price, floor):
    """리픽싱 자동점검: ① 한도(플로어)는 있는데 조정일 조항을 못 읽음 ② 실제 시가 조정 공시 날짜가 계산한 조정일과 다름.
    새 공시 형식이 나와도 Y열에 바로 드러나게 하는 안전장치."""
    if r.get('_error') or r.get('doc_status') != 'verified' or str(v[3]).strip() not in ('CB', 'BW', 'EB'):
        return []
    out = []
    dates = refix_dates({'issu_dt': v[4], 'xpir_dt': v[5], 'xrc_end': v[11] if _d(v[11]) else '',
                         'refix_rule': r.get('refix_rule'), 'refix_cycle_months': r.get('refix_cycle_months')})
    if (not dates and not r.get('refix_rule') and not r.get('rfxg_none')
            and price and floor and floor < price * 0.995):
        out.append('리픽싱 한도는 있는데 조정일 조항을 못 읽음 → 리픽싱 일정 없음(공시 확인)')

    def near(d):
        try:
            x = datetime.strptime(d, '%Y-%m-%d')
            return any(abs((x - datetime.strptime(s, '%Y-%m-%d')).days) <= 3 for s in dates)
        except Exception:
            return True
    off = [d for d in (r.get('adj_market_dates') or []) if d >= (v[4] or '') and not near(d)]
    if dates and off:
        out.append(f"실제 시가조정일 {off[-1]}이 계산한 리픽싱 일정과 다름(공시 확인)")
    return out


def _row_changes(v, cur_row):
    out = []
    for i, val in sorted(v.items()):
        if _cell(cur_row, i) != val:
            out.append((i, _cell(cur_row, i), val))
    return out


def _ranges_for_row(rn, v, cur_row, check_text, write_updated):
    """바뀐 칸이 있는 구간만 쓰기 목록으로 만든다 (P·X·Z·AB 이후는 건드리지 않음)."""
    data = []
    blocks = [(0, 0), (2, 14), (16, 22)]
    for a, b in blocks:
        new_vals = [v[i] for i in range(a, b + 1)]
        old_vals = [_cell(cur_row, i) for i in range(a, b + 1)]
        if new_vals != old_vals:
            rng = f'{COL_LETTERS[a]}{rn}' if a == b else f'{COL_LETTERS[a]}{rn}:{COL_LETTERS[b]}{rn}'
            data.append({'range': rng, 'values': [new_vals]})
    if _cell(cur_row, CHECK_COL) != check_text:
        data.append({'range': f'Y{rn}', 'values': [[check_text]]})
    if write_updated and _cell(cur_row, UPDATED_COL) != TODAY:
        data.append({'range': f'AA{rn}', 'values': [[TODAY]]})
    return data


def _batch_write(ws, data, chunk=200):
    for i in range(0, len(data), chunk):
        ws.batch_update(data[i:i + chunk])
        time.sleep(1.0)


def _batch_format(ws, formats, chunk=200):
    for i in range(0, len(formats), chunk):
        try:
            ws.batch_format(formats[i:i + chunk])
            time.sleep(0.5)
        except Exception as e:
            print(f"  ⚠ 서식 적용 실패 (값은 정상 기록됨): {e}")
            return


def _fallback_schedule_rows(isin, name, v, put=True, call=True):
    """공시 차수표를 못 읽었을 때 시트 M~O / Q~S 값으로 1줄짜리 풋·콜 일정."""
    rows = []
    if put and (v[12] not in ('', '-') or v[14] not in ('', '-')):
        rows.append([isin, name, '풋옵션', '', v[12] if v[12] != '-' else '',
                     v[13] if v[13] != '-' else '', v[14] if v[14] != '-' else '', '', '시트값'])
    if call and v[17] not in ('', '-'):
        rate = f"{v[16]}%" if v[16] not in ('', '-') else ''
        rows.append([isin, name, '콜옵션', '', v[17], v[18] if v[18] != '-' else '', '', rate, '시트값'])
    return rows


# ============================================================
# [메인 실행]
# ============================================================
def _valid_manual_call_ratio(raw):
    """X열(CALL 비율 수동) 값 검증.
    안전 규칙: 0 이상 100 이하의 숫자만 유효한 CALL 비율로 인정.
      - 빈칸/'-'  → None (수동값 없음, 원문 파싱값 사용)
      - 음수, 100 초과, 숫자 아님 → None (오염 의심, 무시하고 원문값 사용)
      - 0         → 유효 (콜옵션 비율 0%. 남성/영흥 EB처럼 콜 없는 경우 명시)
    반환: (문자열 비율, True) 또는 (None, False)
    """
    if raw is None:
        return None, False
    s = str(raw).strip().replace('%', '').replace(',', '')
    if s == '' or s == '-':
        return None, False
    try:
        v = float(s)
    except ValueError:
        return None, False
    if v < 0 or v > 100:
        return None, False
    out = str(int(v)) if v == int(v) else s
    return out, True


def _error_result(isin, row, err):
    return {
        'isin': isin, 'lookup_isin': isin, 'basic_ok': False, 'secn_nm': '', 'doc_status': 'error',
        'corp_name': _cell(row, 0), 'basic_row': [_cell(row, i) for i in range(2, 6)],
        'coupon': '', 'ytm': '', 'xrc_price': '', 'rfxg_floor': '', 'xrc_begin': '', 'xrc_end': '',
        'put': {}, 'call': {}, 'ytc': '', 'issuer_stock_code': '', 'issuer_corp_code': '',
        'target_corp_name': '', 'target_stock_code': '', 'refix_cycle_months': None,
        'put_schedule': [], 'call_schedule': [], 'issu_dt': '', 'xpir_dt': '',
        '_error': str(err),
    }


async def main():
    check_env()
    connect_sheets()
    print(f"🔑 DART_KEY: {DART_KEY[:4]}…  / 기준일(KST) {TODAY}")
    if API_DART:
        load_dart_corp_codes()
    load_holdings_reference()
    load_manual_terms()
    load_adjust_cache()
    load_aliases()

    print("📋 포트폴리오 시트 읽는 중...")
    all_values = worksheet.get_all_values()

    print("📋 헤더 정리 (U~W, X=CALL 비율 수동, Y=자동점검)...")
    worksheet.batch_update([
        {'range': 'U1:W1', 'values': [['발행사 주식코드', '교환대상 회사명', '교환대상 주식코드']]},
        {'range': 'X1:Y1', 'values': [['CALL 비율(수동)', '자동점검']]},
    ])
    try:
        worksheet.format('U1:W1', {
            'textFormat': {'bold': True},
            'backgroundColor': {'red': 0.2, 'green': 0.5, 'blue': 0.3},
            'horizontalAlignment': 'CENTER'})
    except Exception:
        pass
    await asyncio.sleep(1.0)

    # 처리 대상: B열이 KR로 시작하는 행. 같은 ISIN이 여러 행이면 한 번만 조회.
    targets = []
    seen = set()
    for i, row in enumerate(all_values[1:], start=2):
        isin = _cell(row, 1)
        if not isin.startswith('KR') or isin in seen:
            continue
        seen.add(isin)
        targets.append((isin, row))

    if TEST_MODE:
        targets = targets[:TEST_COUNT]
        print(f"🧪 테스트 모드: 상위 {TEST_COUNT}개\n")
    else:
        print(f"🚀 전체 {len(targets)}개 종목 실행\n")
    if not targets:
        print("⚠ 데이터 없음.")
        return

    def fetch_one(n, isin, row):
        _TLS.buf = io.StringIO()
        try:
            print(f"\n[{n}/{len(targets)}]", end='')
            try:
                result = get_mezzanine_data(isin, row)
            except Exception as e:
                print(f"\n  ❌ {isin} 처리 중 오류 → 이 종목은 기존값 유지: {e}")
                result = _error_result(isin, row, e)
            return result, _TLS.buf.getvalue()
        finally:
            _TLS.buf = None

    results = {}
    started = time.time()
    print(f"⚡ 동시 조회 {MAX_WORKERS}개")
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [(isin, row, pool.submit(fetch_one, n, isin, row))
                   for n, (isin, row) in enumerate(targets, start=1)]
        for isin, row, fut in futures:          # 원래 순서대로 로그 출력
            result, log = fut.result()
            builtins.print(log, end='')
            manual_ratio, has_manual = _valid_manual_call_ratio(_cell(row, 23))
            result['_manual_call_ratio'] = manual_ratio
            result['_has_manual_call'] = has_manual
            results[isin] = result
    print(f"\n⏱ 종목 조회 {time.time() - started:.0f}초")
    save_adjust_cache()

    # ── [안전장치] 네트워크 전면 실패면 시트를 건드리지 않음
    seibro_total = NET_STATS['seibro_ok'] + NET_STATS['seibro_fail']
    dart_total = NET_STATS['dart_ok'] + NET_STATS['dart_fail']
    seibro_rate = (NET_STATS['seibro_ok'] / seibro_total) if seibro_total else 0
    dart_rate = (NET_STATS['dart_ok'] / dart_total) if dart_total else 0
    print(f"\n📡 네트워크 상태: SEIBRO {NET_STATS['seibro_ok']}/{seibro_total} "
          f"({seibro_rate:.0%}), DART {NET_STATS['dart_ok']}/{dart_total} ({dart_rate:.0%})")
    if seibro_rate == 0 and (dart_rate == 0 or not DART_CORP_DICT):
        print("❌ [안전중단] SEIBRO/DART 응답률 0% — 네트워크 전면 실패로 판단. 시트 쓰기를 건너뜁니다.")
        raise SystemExit(1)

    # ── 쓰기 직전에 시트를 다시 읽어 ISIN → 현재 행 번호를 잡는다 (실행 중 행 삭제·추가 대비)
    print("\n📝 포트폴리오 시트 업데이트 중 (종목코드 기준으로 행 찾기)...")
    fresh = worksheet.get_all_values()
    rows_by_isin = defaultdict(list)
    for i, row in enumerate(fresh[1:], start=2):
        isin = _cell(row, 1)
        if isin.startswith('KR'):
            rows_by_isin[isin].append((i, row))
    last_row = max(len(fresh), 2)

    write_data, formats = [], []
    flagged = []
    merged = {}
    change_log = []
    n_err = n_chk = 0
    for isin, r in results.items():
        places = rows_by_isin.get(isin, [])
        if not places:
            print(f"  ↷ {isin} {r.get('corp_name', '')}: 실행 중 시트에서 빠짐 → 건너뜀")
            continue
        for rn, cur_row in places:
            if r.get('_error'):
                v, kept = {i: _cell(cur_row, i) for i in [0] + list(range(2, 15)) + list(range(16, 23))}, []
            else:
                v, kept = merge_row_values(r, cur_row)
            errors, checks = check_row(v, r, dup_count=len(places), kept=kept)
            notes = [] if r.get('_error') else row_notes(r, v)
            if not r.get('_error') and r.get('basic_ok') and not is_mezzanine(v):
                checks = []     # 일반사채: 공시·행사가·PUT 점검은 해당 없음 (날짜 오류만 본다)
            check_text = ' / '.join(errors + checks + [f'참고: {n}' for n in notes])
            if errors:
                n_err += 1
            elif checks:
                n_chk += 1
            write_data += _ranges_for_row(rn, v, cur_row, check_text, write_updated=not r.get('_error'))
            if check_text:
                flagged.append(f"  {'❗' if errors else '•'} 행{rn} {v[0] or isin} {v[2]}{v[3]}: {check_text}")
            color = COLOR_ERROR if errors else (COLOR_CHECK if checks else None)
            if color:
                formats.append({'range': f'Y{rn}', 'format': {'backgroundColor': color}})
            if r.get('call', {}).get('fallback') and not r.get('_has_manual_call'):
                formats.append({'range': f'Q{rn}', 'format': {'backgroundColor': COLOR_FALLBACK}})
            for i, o, nv in _row_changes(v, cur_row):
                change_log.append(f"  행{rn} {v[0] or isin} {COL_NAMES[i]}: '{o}' → '{nv}'")
            # 주식코드는 그대로인데 이름만 바뀜 = 사명 변경 → 별칭사전에 구 사명 등록
            for ni, ci in ((0, 20), (21, 22)):
                o_name, o_code = _cell(cur_row, ni), _cell(cur_row, ci)
                if (not r.get('_error') and o_name and v[ni] and o_code and o_code == v[ci]
                        and _norm_name(o_name) != _norm_name(v[ni])):
                    add_alias(re.sub(r'\s*\d+\s*(CB|EB|BW).*$', '', o_name),
                              re.sub(r'\s*\d+\s*(CB|EB|BW).*$', '', v[ni]),
                              '자동(시트 사명변경)', f"{TODAY} {isin}")
        merged[isin] = v

    print(f"  → 쓰기 구간 {len(write_data)}개, 값 변경 {len(change_log)}칸")
    for line in change_log[:300]:
        print(line)
    if len(change_log) > 300:
        print(f"  … 외 {len(change_log) - 300}칸")
    _batch_write(worksheet, write_data)
    _batch_format(worksheet, [
        {'range': f'Q2:Q{last_row}', 'format': {'backgroundColor': COLOR_WHITE}},
        {'range': f'Y2:Y{last_row}', 'format': {'backgroundColor': COLOR_WHITE, 'wrapStrategy': 'CLIP'}},
    ] + formats)
    print(f"  ✅ 자동점검: 오류 {n_err}행, 확인필요 {n_chk}행 (Y열)")
    for line in sorted(flagged, key=lambda x: (not x.startswith('  ❗'), x)):
        print(line)

    # ── 자본변동 감지 (발행사 기준, 30일)
    active = [isin for isin in results if isin in merged]
    holdings_for_ca = [(merged[i][0] or results[i]['corp_name'], results[i]['issuer_corp_code'], i)
                       for i in active]
    capital_actions = detect_all_capital_actions(holdings_for_ca, days_back=30)
    if capital_actions:
        update_capital_action_sheet(capital_actions)

    # ── 풋콜스케줄: 공시를 제대로 읽은 종목만 새로 만들고, 나머지는 기존 일정 유지
    print("\n📅 풋콜스케줄 시트 빌드 중...")
    old_sched = read_existing_schedule()
    all_schedule_rows = []
    kept = 0
    for isin in rows_by_isin:
        r = results.get(isin)
        v = merged.get(isin)
        if r is None or v is None or (r.get('doc_status') not in SCHEDULE_REBUILD and old_sched.get(isin)):
            all_schedule_rows.extend(old_sched.get(isin, []))
            kept += 1
            continue
        data = dict(r)
        data.update({'corp_name': v[0], 'issu_dt': v[4], 'xpir_dt': v[5], 'rfxg_floor': v[9],
                     'xrc_begin': v[10], 'xrc_end': v[11]})
        rows = build_schedule_rows(data, capital_actions.get(v[0]) or capital_actions.get(r['corp_name'], []))
        rows += _fallback_schedule_rows(isin, v[0], v, put=not data.get('put_schedule'),
                                        call=not data.get('call_schedule'))
        all_schedule_rows.extend(rows)
    print(f"  → 총 {len(all_schedule_rows)}개 이벤트 행 (기존 일정 유지 {kept}종목)")
    update_schedule_sheet(all_schedule_rows)

    await update_stock_code_sheet(merged)

    # ── 사명 변경: 상호변경안내 공시 → 별칭사전
    print("\n🔁 사명 변경 확인 중...")
    corps = {r.get('issuer_corp_code') for r in results.values()}
    corps |= {DART_CORP_DICT.get(v.get(22) or '') for v in merged.values()}
    corps |= {DART_CORP_DICT.get(hedge.stock_code(x.get('종목코드'))) for x in HOLD_RECORDS
              if str(x.get('자산', '')).strip() == '주식'}
    if API_DART:
        scan_rename_history(corps)
    collect_dart_renames()
    n_off = collect_official_names(corps) if API_DART else 0
    n_hold = holdings_name_pairs()
    if n_off or n_hold:
        print(f"  🔁 정식명칭↔종목명 {n_off}쌍, 보유내역 표기 {n_hold}쌍 추가")
    save_new_aliases()
    save_adjust_cache()

    # ── 주식·차입매도·선물 포지션 ↔ 메자닌
    await update_hedge_sheet(merged)

    # ── 월말: 권리현황 엑셀(직원 수기 카드 양식) 만들어 텔레그램으로 전송
    await maybe_send_rights_report(merged, results)

    # ── 요약
    vals = list(merged.values())
    status_count = Counter(r.get('doc_status', '') for r in results.values())
    event_counts = Counter(row[2] for row in all_schedule_rows)
    print(f"\n🏁 완료! {len(merged)}개 종목")
    print(f"  공시 확인: {dict(status_count)}")
    print(f"  YTM {sum(1 for v in vals if v[7])}, 플로어 {sum(1 for v in vals if v[9])}, "
          f"PUT {sum(1 for v in vals if v[12] not in ('', '-'))}, CALL {sum(1 for v in vals if v[16] not in ('', '-'))}")
    for evt, cnt in event_counts.most_common():
        print(f"     - {evt}: {cnt}건")
    print(f"🔔 자본변동 감지: {sum(len(a) for a in capital_actions.values())}건")


# ============================================================
# [권리현황 엑셀 — 월말 자동 생성 → 텔레그램 파일 전송]
#   직원이 손으로 만들던 '보유 채권 및 신주인수권증권 권리현황' 카드 양식 그대로.
#   발행조건·일정·행사가는 시트/공시에서, 보유고객·주간사·특이사항 같은 수기 칸은
#   '권리현황_메모'(채권별) · '권리현황_청구'(머리말 청구현황) · '권리현황_기타'(펀드 밖 채권·우선주·비상장) 탭에서 읽는다.
#   보유고객 등 개인정보가 들어가므로 파일은 텔레그램으로만 보내고 레포·로그에는 남기지 않는다.
# ============================================================
TG_TOKEN = os.environ.get('TELEGRAM_BOT_TOKEN', '').strip()
TG_CHAT = os.environ.get('TELEGRAM_CHAT_ID', '').strip()
RIGHTS_FORCE = os.environ.get('RIGHTS_REPORT', '').strip().lower() in ('1', 'true', 'yes')
RIGHTS_MARK_LABEL, RIGHTS_MARK_RANGE = '마지막 자동발송', 'L1:L2'
MEZZ_TYPES = ('CB', 'EB', 'BW')


def _month_end(d):
    return (d.replace(day=1) + relativedelta(months=1)) - timedelta(days=1)


def rights_report_base(now, last_sent):
    """보낼 때가 됐으면 기준일('YYYY-MM-DD'), 아니면 None.
    말일 16시(KST) 이후 첫 실행 → 오늘 기준. 말일에 못 보냈으면 다음 달 1~5일에 지난달 말일 기준으로 보낸다."""
    today = now.date()
    if today == _month_end(today) and now.hour >= 16:
        base = today
    elif today.day <= 5:
        base = today.replace(day=1) - timedelta(days=1)
    else:
        return None
    base = base.strftime('%Y-%m-%d')
    return base if str(last_sent or '').strip() < base else None


def send_telegram_document(path, filename, caption):
    """파일 전송. 실패해도 예외 내용(주소에 토큰이 들어 있음)은 찍지 않는다."""
    chats = [c.strip() for c in TG_CHAT.split(',') if c.strip()]
    if not (TG_TOKEN and chats):
        print("  ⚠ 텔레그램 설정(TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID) 없음 → 파일 전송 생략")
        return False
    ok = True
    for chat in chats:
        try:
            with open(path, 'rb') as f:
                resp = requests.post(
                    f"https://api.telegram.org/bot{TG_TOKEN}/sendDocument",
                    data={'chat_id': chat, 'caption': caption},
                    files={'document': (filename, f,
                                        'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')},
                    timeout=90)
            if resp.status_code != 200:
                print(f"  ⚠ 텔레그램 파일 전송 실패 (HTTP {resp.status_code})")
                ok = False
        except Exception as e:
            print(f"  ⚠ 텔레그램 파일 전송 오류 ({type(e).__name__})")
            ok = False
    return ok


def _tab_records(title, header, create=True):
    """탭 → (워크시트, 줄 dict 목록). 없으면 머리글만 있는 탭을 만든다."""
    try:
        ws = sh.worksheet(title)
    except Exception:
        if not create:
            return None, []
        ws = sh.add_worksheet(title=title, rows=200, cols=max(len(header), 12))
        ws.update([header], range_name=f'A1:{_col_letter(len(header))}1')
        try:
            ws.format(f'A1:{_col_letter(len(header))}1', {
                'textFormat': {'bold': True}, 'horizontalAlignment': 'CENTER', 'wrapStrategy': 'WRAP',
                'backgroundColor': {'red': 0.85, 'green': 0.9, 'blue': 0.95}})
            ws.freeze(rows=1)
        except Exception:
            pass
        return ws, []
    values = ws.get_all_values()
    if not values:
        return ws, []
    head = [h.strip() for h in values[0]]
    recs = []
    for i, row in enumerate(values[1:], start=2):
        rec = {h: (row[j].strip() if j < len(row) else '') for j, h in enumerate(head) if h}
        if any(rec.get(h) for h in header[1:]):
            rec['_row'] = i
            recs.append(rec)
    return ws, recs


def _col_letter(n):
    s = ''
    while n:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def _order_key(rec, i):
    try:
        return (0, float(str(rec.get('순서', '')).replace(',', '')), i)
    except Exception:
        return (1, 0, i)


def _next_refix_date(v, r, base):
    """다음 리픽싱 예정일 (정기 리픽싱이 있고 아직 플로어 위일 때만)"""
    floor, price = _adj_n(v.get(9)), _adj_n(v.get(8))
    if r.get('rfxg_none') or not floor or not price or price <= floor:
        return ''
    dates = refix_dates({'issu_dt': v.get(4), 'xpir_dt': v.get(5), 'xrc_end': v.get(11) if _is_date(v.get(11)) else '',
                         'refix_rule': r.get('refix_rule'), 'refix_cycle_months': r.get('refix_cycle_months')})
    return next((d for d in dates if d > base), '')


async def maybe_send_rights_report(merged, results):
    try:
        try:
            mark = sh.worksheet(rights_report.SHEET_MEMO).acell('L2').value or ''
        except Exception:
            mark = ''
        base = TODAY if RIGHTS_FORCE else rights_report_base(now_kst(), mark)
        if not base:
            return
        memo_ws, memo = _tab_records(rights_report.SHEET_MEMO, rights_report.MEMO_HEADER)
        print(f"\n📑 권리현황 엑셀 만들기 (기준일 {base}{', 수동 샘플' if RIGHTS_FORCE else ''})...")
        _, claims = _tab_records(rights_report.SHEET_CLAIMS, rights_report.CLAIMS_HEADER)
        _, others = _tab_records(rights_report.SHEET_OTHERS, rights_report.OTHERS_HEADER)

        mezz = {isin: v for isin, v in merged.items() if str(v.get(3, '')).strip().upper() in MEZZ_TYPES}
        known = {str(m.get('ISIN', '')).strip().upper() for m in memo}
        # 새로 편입된 메자닌 → 메모 탭 맨 아래에 줄 추가 (수기 칸은 비워 둠)
        new_rows, nxt = [], max([_order_key(m, 0)[1] for m in memo if _order_key(m, 0)[0] == 0] or [0])
        for isin, v in mezz.items():
            r = results.get(isin) or {}
            if isin.upper() in known or str(r.get('lookup_isin', '')).upper() in known:
                continue
            nxt += 1
            row = [f'{nxt:g}', isin, f"{v.get(0, '')} {v.get(2, '')}{v.get(3, '')}".strip(), '', '',
                   rights_report.eok(r.get('issue_amount') or ''), '', '', '', '']
            new_rows.append(row)
            memo.append(dict(zip(rights_report.MEMO_HEADER, row)))
        if new_rows:
            start = max([m.get('_row', 1) for m in memo] + [1]) + 1
            if memo_ws.row_count < start + len(new_rows):
                memo_ws.add_rows(start + len(new_rows) + 20 - memo_ws.row_count)
            memo_ws.update(new_rows, range_name=f'A{start}:J{start + len(new_rows) - 1}', value_input_option='RAW')
            for k, m in enumerate(memo[-len(new_rows):]):
                m['_row'] = start + k
            print(f"  ➕ 메모 탭에 새 종목 {len(new_rows)}개 추가 (보유고객·주간사 등은 직접 채우기)")

        _, face, _ = hedge.parse_positions(HOLD_RECORDS, {}) if HOLD_RECORDS else ({}, {}, '')
        cards, gone = [], 0
        for i, m in sorted(enumerate(memo), key=lambda t: _order_key(t[1], t[0])):
            isin = str(m.get('ISIN', '')).strip().upper()
            v = mezz.get(isin) or next((mv for k, mv in mezz.items()
                                        if str((results.get(k) or {}).get('lookup_isin', '')).upper() == isin), None)
            if v is None:
                gone += 1
                continue
            r = dict(results.get(isin) or {})
            r['next_refix_date'] = _next_refix_date(v, r, base)
            fund_face = face.get(isin) or face.get(str(r.get('lookup_isin', '')).upper()) or 0.0
            cards.append(rights_report.bond_card(v, r, m, base, fund_face))

        path = os.path.join('/tmp', f'rights_{base.replace("-", "")}.xlsx')
        cnt = rights_report.build_report(path, base, cards, claims, others)
        if RIGHTS_FORCE:
            fname = f"샘플_채권권리현황_{base.replace('-', '')}.xlsx"
            caption = f"📑 권리현황 샘플 ({rights_report.dot(base)} 기준, 수동 실행)"
        else:
            fname = f"{int(base[5:7])}월말_채권권리현황.xlsx"
            caption = f"📑 {int(base[5:7])}월말 채권 권리현황 ({rights_report.dot(base)} 기준)"
        caption += (f"\n채권 {cnt['bond'] + cnt['other_bond']}장 · 우선주 {cnt['pref']}장 · 비상장 {cnt['unlisted']}장"
                    f" · 청구현황 {cnt['claims']}건")
        if new_rows:
            caption += f"\n새 종목 {len(new_rows)}개는 '권리현황_메모' 탭에서 보유고객·주간사를 채워 주세요"
        sent = send_telegram_document(path, fname, caption)
        try:
            os.remove(path)
        except Exception:
            pass
        print(f"  {'✅ 전송' if sent else '⚠ 전송 실패'}: 채권 {cnt['bond']}+{cnt['other_bond']}장, 우선주 {cnt['pref']}장, "
              f"비상장 {cnt['unlisted']}장, 청구 {cnt['claims']}건 (메모에 있으나 보유 안 함 {gone}개)")
        if sent and not RIGHTS_FORCE:
            memo_ws.update([[RIGHTS_MARK_LABEL], [base]], range_name=RIGHTS_MARK_RANGE, value_input_option='RAW')
    except Exception as e:
        import traceback
        tb = traceback.extract_tb(e.__traceback__)
        where = f"{os.path.basename(tb[-1].filename)}:{tb[-1].lineno}" if tb else ''
        print(f"  ⚠ 권리현황 엑셀 만들기 실패 ({type(e).__name__} {where}) → 다음 실행 때 다시 시도")


async def update_hedge_sheet(merged):
    """최신 보유내역의 주식·차입매도·주식선물 줄을 메자닌과 묶어 '주식·헤지현황' 탭에 쓴다.
    보유내역 기준일이 바뀌면 이전 스냅샷과 수량 차이를 '주식·헤지_변동이력' 탭 맨 위에 남긴다."""
    if not HOLD_RECORDS:
        return
    name_to_code = {}
    for v in merged.values():
        for ni, ci in ((0, 20), (21, 22)):
            if v.get(ci):
                for nm in name_variants(re.sub(r'\s*\d+\s*(CB|EB|BW).*$', '', v.get(ni) or '')):
                    name_to_code.setdefault(hedge._norm(nm), v[ci])
    eq, face, base = hedge.parse_positions(HOLD_RECORDS, name_to_code)
    if not eq:
        print("\n📦 보유내역에 주식·차입매도·선물 줄이 없음 → 주식·헤지현황 그대로 둠")
        return
    print(f"\n📦 주식·헤지현황 업데이트 (보유내역 기준일 {base}, 주식 포지션 {len(eq)}종목)...")
    sheet_rows = [[v.get(0, ''), isin] + [v.get(i, '') for i in range(2, 23)] for isin, v in merged.items()]
    try:
        closed = sh.worksheet('종료종목').get_all_values()[1:]
    except Exception:
        closed = []
    rows = hedge.build_hedge_rows(eq, face, sheet_rows, closed, base, TODAY)
    total = hedge.summary_row(rows, base)
    try:
        ws = sh.worksheet(hedge.SHEET_HEDGE)
        prev = ws.get_all_values()
    except Exception:
        ws = sh.add_worksheet(title=hedge.SHEET_HEDGE, rows=max(100, len(rows) + 20), cols=len(hedge.HEDGE_HEADER))
        prev = []
    prev_date = prev[1][0] if len(prev) > 1 and prev[1] else ''
    if prev_date and prev_date != base:
        diff = hedge.diff_rows(prev[1:], rows, base, prev_date)
        if diff:
            try:
                try:
                    wh = sh.worksheet(hedge.SHEET_HEDGE_HISTORY)
                except Exception:
                    wh = sh.add_worksheet(title=hedge.SHEET_HEDGE_HISTORY, rows=500,
                                          cols=len(hedge.HISTORY_HEADER))
                    wh.update([hedge.HISTORY_HEADER], range_name='A1:H1')
                    wh.format('A1:H1', {'textFormat': {'bold': True}, 'horizontalAlignment': 'CENTER',
                                        'backgroundColor': {'red': 0.85, 'green': 0.9, 'blue': 0.95}})
                wh.insert_rows(diff, row=2, value_input_option='RAW')
                print(f"  📝 변동이력 {len(diff)}건 ({prev_date} → {base})")
            except Exception as e:
                print(f"  ⚠ 주식·헤지 변동이력 기록 실패: {e}")
    values = [hedge.HEDGE_HEADER] + rows + [total]
    if ws.row_count < len(values) + 5:
        ws.add_rows(len(values) + 20 - ws.row_count)
    if ws.col_count < len(hedge.HEDGE_HEADER):
        ws.add_cols(len(hedge.HEDGE_HEADER) - ws.col_count)
    ws.batch_clear([f'A2:R{max(len(prev), len(values)) + 5}'])
    ws.update(values, range_name=f'A1:R{len(values)}', value_input_option='RAW')
    try:
        ws.freeze(rows=1, cols=3)
        ws.format('A1:R1', {'textFormat': {'bold': True}, 'horizontalAlignment': 'CENTER', 'wrapStrategy': 'WRAP',
                            'backgroundColor': {'red': 0.85, 'green': 0.9, 'blue': 0.95}})
        ws.format(f'E2:P{len(values)}', {'numberFormat': {'type': 'NUMBER', 'pattern': '#,##0.##'}})
        ws.format(f'A{len(values)}:R{len(values)}', {'textFormat': {'bold': True}})
    except Exception:
        pass
    n_short = sum(1 for r in rows if r[8] or r[9])
    # 공개 레포의 Actions 로그는 누구나 볼 수 있으므로 금액·수량은 찍지 않는다 (시트에만 기록)
    print(f"  ✅ {len(rows)}종목 (차입·선물 매도 {n_short}종목)")


async def update_stock_code_sheet(merged):
    print("\n📊 주식코드 시트 업데이트 중...")
    try:
        ws_stock = sh.worksheet(SHEET_STOCK_CODE)
    except Exception:
        ws_stock = sh.add_worksheet(title=SHEET_STOCK_CODE, rows=300, cols=6)
        print(f"  ✅ '{SHEET_STOCK_CODE}' 시트 새로 생성")
    rows = [['종목명', '채권ISIN', '종류', '발행사 주식코드', '교환대상 주식코드']]
    for isin, v in merged.items():
        rows.append([v[0], isin, v[3], v[20], v[22] or v[20]])
    try:
        old_count = len(ws_stock.col_values(2))
        if ws_stock.row_count < len(rows):
            ws_stock.add_rows(len(rows) - ws_stock.row_count + 50)
    except Exception:
        old_count = 0
    ws_stock.update(rows, range_name=f'A1:E{len(rows)}')
    await asyncio.sleep(1.0)
    if old_count > len(rows):
        ws_stock.batch_clear([f'A{len(rows) + 1}:E{old_count}'])
    print(f"  ✅ 주식코드 시트 업데이트 완료: {len(rows) - 1}개")


if __name__ == "__main__":
    asyncio.run(main())
