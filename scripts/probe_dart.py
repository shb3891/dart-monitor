"""
일회성 수집 스크립트 (분석용, 시트를 고치지 않음).
보유 종목별 DART 공시 목록·원문을 probe_out/ 에 저장 → 워크플로 아티팩트로 내려받아 파서 개발에 사용.

- 발행결정 공시(정정 포함) 원문
- 가액 조정 공시(전환가액의조정 등) 원문
- 자본변동 공시(병합·분할·무상증자·감자 등) 원문
- 비상장 발행사(다솔·탑코) 교환대상 회사(에르코스·엔키AX/탑코미디어) 관련 공시 원문
"""
import os
import re
import sys
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import main as M  # noqa: E402

OUT = 'probe_out'
os.makedirs(OUT, exist_ok=True)
TODAY = M.now_kst().strftime('%Y%m%d')

REFIX_RE = re.compile(r'(전환|교환|행사)\s*가액\s*의?\s*조정|행사가액\s*조정|전환가액조정|교환가액조정')
CAPITAL_RE = re.compile(r'병합|분할|무상증자|감자|유상증자|자기주식|주식소각|합병')
TARGET_RE = re.compile(r'교환|최대주주|대량보유|소유상황|타법인|처분|사채')


def list_all(corp_code, bgn, end):
    items, page = [], 1
    while page <= 10:
        r = M.http_get_retry(f"{M.DART_BASE}/list.json",
                             params={'crtfc_key': M.DART_KEY, 'corp_code': corp_code, 'bgn_de': bgn,
                                     'end_de': end, 'page_no': page, 'page_count': 100}, kind='dart')
        if r is None:
            break
        d = r.json()
        if d.get('status') != '000':
            break
        items += d.get('list', [])
        if page >= int(d.get('total_page', 1) or 1):
            break
        page += 1
    return items


def save_doc(folder, rcept_no, title):
    path = os.path.join(folder, f"{rcept_no}.txt")
    if os.path.exists(path):
        return
    text = M._fetch_document_text(rcept_no)
    with open(path, 'w', encoding='utf-8') as f:
        f.write(title + '\n' + text)


def corp_by_name_like(*words):
    out = {}
    for name, code in M.DART_NAME_DICT.items():
        if any(w in name for w in words):
            out[name] = code
    return out


def probe_bond(row):
    isin = row[1].strip()
    name, hosu, typ, issu = row[0].strip(), row[2].strip(), row[3].strip(), row[4].strip()
    lookup = M.canonical_isin(isin)
    stock = M.isin_to_issuer_stock_code(lookup)
    corp = M.DART_CORP_DICT.get(stock, '') if stock else ''
    if not corp:
        corp = M.DART_NAME_DICT.get(re.sub(r'\(.*?\)', '', name).strip(), '')
    folder = os.path.join(OUT, isin)
    os.makedirs(folder, exist_ok=True)
    meta = {'isin': isin, 'lookup': lookup, 'name': name, 'hosu': hosu, 'type': typ, 'issu': issu,
            'corp_code': corp, 'target_name': row[21] if len(row) > 21 else '',
            'target_code': row[22] if len(row) > 22 else '',
            'price': row[8] if len(row) > 8 else '', 'floor': row[9] if len(row) > 9 else ''}
    if not corp:
        meta['error'] = 'no corp_code'
        json.dump(meta, open(os.path.join(folder, 'meta.json'), 'w'), ensure_ascii=False, indent=1)
        return meta
    try:
        bgn = (datetime.strptime(issu, '%Y-%m-%d') - timedelta(days=120)).strftime('%Y%m%d')
    except Exception:
        bgn = (M.now_kst() - timedelta(days=365 * 3)).strftime('%Y%m%d')
    items = list_all(corp, bgn, TODAY)
    meta['n_list'] = len(items)
    json.dump(items, open(os.path.join(folder, 'list.json'), 'w'), ensure_ascii=False, indent=0)
    # 발행결정 공시
    try:
        c, o, st = M.dart_search_cb_disclosure(corp, issu, bond_type=typ, hosu=hosu)
        meta['issue_docs'] = {'correction': c, 'original': o, 'status': st}
        for r_ in [c, o]:
            if r_:
                save_doc(folder, r_, 'ISSUE')
    except Exception as e:
        meta['issue_error'] = str(e)
    # 가액 조정 + 자본변동
    refix, capital = [], []
    for it in items:
        nm = it.get('report_nm', '')
        if REFIX_RE.search(nm):
            refix.append(it)
            save_doc(folder, it['rcept_no'], 'REFIX ' + nm)
        elif CAPITAL_RE.search(nm) and '정기' not in nm:
            capital.append(it)
            if re.search(r'병합|분할|무상증자|감자', nm):
                save_doc(folder, it['rcept_no'], 'CAPITAL ' + nm)
    meta['refix'] = [(i['rcept_dt'], i['report_nm'], i['rcept_no']) for i in refix]
    meta['capital'] = [(i['rcept_dt'], i['report_nm'], i['rcept_no']) for i in capital]
    json.dump(meta, open(os.path.join(folder, 'meta.json'), 'w'), ensure_ascii=False, indent=1)
    return meta


def probe_special():
    """비상장 발행사 EB: 교환대상 회사 쪽 공시에서 조건 찾기."""
    folder = os.path.join(OUT, '_special')
    os.makedirs(folder, exist_ok=True)
    cands = corp_by_name_like('에르코스', '엔키', '탑코', '다솔')
    json.dump(cands, open(os.path.join(folder, 'corp_candidates.json'), 'w'), ensure_ascii=False, indent=1)
    bgn = (M.now_kst() - timedelta(days=365 * 3)).strftime('%Y%m%d')
    summary = {}
    for name, code in cands.items():
        items = list_all(code, bgn, TODAY)
        summary[name] = {'corp_code': code, 'n': len(items)}
        json.dump(items, open(os.path.join(folder, f'list_{code}.json'), 'w'), ensure_ascii=False, indent=0)
        for it in items:
            nm = it.get('report_nm', '')
            if TARGET_RE.search(nm) or REFIX_RE.search(nm):
                sub = os.path.join(folder, code)
                os.makedirs(sub, exist_ok=True)
                save_doc(sub, it['rcept_no'], f"{it['rcept_dt']} {nm}")
    json.dump(summary, open(os.path.join(folder, 'summary.json'), 'w'), ensure_ascii=False, indent=1)
    return summary


if __name__ == '__main__':
    M.check_env()
    M.connect_sheets()
    M.load_dart_corp_codes()
    rows = [r + [''] * 30 for r in M.worksheet.get_all_values()[1:]]
    rows = [r for r in rows if r[1].strip().startswith('KR')]
    seen, uniq = set(), []
    for r in rows:
        if r[1].strip() not in seen:
            seen.add(r[1].strip())
            uniq.append(r)
    print(f"대상 {len(uniq)}종목")
    with ThreadPoolExecutor(max_workers=4) as pool:
        metas = list(pool.map(probe_bond, uniq))
    special = probe_special()
    json.dump(metas, open(os.path.join(OUT, 'index.json'), 'w'), ensure_ascii=False, indent=1)
    n_refix = sum(len(m.get('refix', [])) for m in metas)
    n_cap = sum(len(m.get('capital', [])) for m in metas)
    print(f"완료: 가액조정 공시 {n_refix}건, 자본변동 공시 {n_cap}건, 특수 {special}")
    print(f"DART 호출: {M.NET_STATS}")
