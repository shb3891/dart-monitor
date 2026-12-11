"""일회성: 보유 종목 발행사·교환대상·보유주식 회사의 '상호변경' 공시 원문 수집 (시트는 읽기만)."""
import os, re, sys, json
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import main as M  # noqa: E402
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from probe_dart import list_all, save_doc  # noqa: E402

OUT = 'probe_out/names'
os.makedirs(OUT, exist_ok=True)
EXTRA_STOCKS = ['032820', '041960', '051360', '080220', '119830', '126340', '131970', '142280', '196170',
                '214270', '246960', '278280', '295310', '322780', '000660', '005930', '220100', '003520',
                '285800', '134580', '435570']

if __name__ == '__main__':
    M.check_env(); M.connect_sheets(); M.load_dart_corp_codes()
    rows = [r + [''] * 30 for r in M.worksheet.get_all_values()[1:]]
    codes = {}
    for r in rows:
        for sc in (r[20].strip(), r[22].strip()):
            if sc and M.DART_CORP_DICT.get(sc):
                codes[M.DART_CORP_DICT[sc]] = sc
    for sc in EXTRA_STOCKS:
        if M.DART_CORP_DICT.get(sc):
            codes[M.DART_CORP_DICT[sc]] = sc
    print(f"대상 회사 {len(codes)}개")
    found = []

    def one(cc):
        items = list_all(cc, '20190101', M.now_kst().strftime('%Y%m%d'))
        out = []
        for it in items:
            if re.search(r'상호', it.get('report_nm', '')):
                save_doc(OUT, it['rcept_no'], f"{it['rcept_dt']} {it.get('corp_name')} {it['report_nm']}")
                out.append([cc, codes[cc], it.get('corp_name'), it['rcept_dt'], it['rcept_no'], it['report_nm']])
        return out
    with ThreadPoolExecutor(max_workers=4) as pool:
        for o in pool.map(one, list(codes)):
            found += o
    json.dump(found, open(os.path.join(OUT, 'index.json'), 'w'), ensure_ascii=False, indent=1)
    print(f"상호 관련 공시 {len(found)}건")
    for f in found:
        print(f)
