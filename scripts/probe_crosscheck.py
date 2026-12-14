"""일회성 점검(읽기 전용): 새 행사가 SEIBRO·DART 대조 로직으로 계산한 행사가·플로어를 시트 값과 비교.
시트는 읽기만 하고 쓰지 않는다. 출력은 채권 조건(행사가·플로어)만, 보유 수량·금액은 다루지 않음."""
import os, sys, io, json, builtins
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import main as M  # noqa: E402

if __name__ == '__main__':
    M.check_env(); M.connect_sheets()
    if M.API_DART:
        M.load_dart_corp_codes()
    M.load_holdings_reference(); M.load_manual_terms(); M.load_adjust_cache(); M.load_aliases()
    rows = M.worksheet.get_all_values()[1:]
    seen, out = set(), []
    for row in rows:
        isin = M._cell(row, 1)
        if not isin.startswith('KR') or isin in seen:
            continue
        seen.add(isin)
        M._TLS.buf = io.StringIO()
        try:
            r = M.get_mezzanine_data(isin, row)
        except Exception as e:
            r = {'error': str(e)}
        log = M._TLS.buf.getvalue(); M._TLS.buf = None
        name = f"{M._cell(row, 0)} {M._cell(row, 2)}{M._cell(row, 3)}"
        old_p, old_f = M._cell(row, 8), M._cell(row, 9)
        new_p = r.get('xrc_price') or old_p
        new_f = r.get('rfxg_floor') or old_f
        rec = [l.strip() for l in log.splitlines() if '⚖' in l or '↺' in l or '🎯' in l]
        item = {'name': name, 'isin': isin, 'old': [old_p, old_f], 'new': [new_p, new_f], 'notes': rec,
                'error': r.get('error', '')}
        out.append(item)
        flag = '변경' if (new_p, new_f) != (old_p, old_f) else ('대조' if any('⚖' in x for x in rec) else '')
        if flag or item['error']:
            builtins.print(f"[{flag or '오류'}] {name} {isin} | 시트 {old_p}/{old_f} → 새 계산 {new_p}/{new_f} | {' / '.join(rec)} {item['error']}")
    os.makedirs('probe_out', exist_ok=True)
    json.dump(out, open('probe_out/crosscheck.json', 'w'), ensure_ascii=False, indent=1)
    builtins.print(f"점검 {len(out)}종목, 변경 {sum(1 for x in out if x['new'] != x['old'])}, "
                   f"대조 메모 {sum(1 for x in out if any('⚖' in n for n in x['notes']))}")
