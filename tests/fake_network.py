"""
테스트용 가짜 SEIBRO / OpenDART 응답.
bond spec(dict) 목록으로 '세상'을 만들고, main.http_get_retry 자리에 끼워 넣는다.

spec 키:
  isin(조회되는 원래 ISIN), name(회사명), hosu, type(CB/EB/BW), issu, xpir(YYYY-MM-DD),
  coupon, ytm, price, floor, xb, xe, puts[(시작,종료,지급,율)], calls[(시작,종료,지급,율)], call_ratio,
  corp_code, stock_code
  seibro_fail(True면 SEIBRO 기본정보 실패), doc_hosu(공시 본문 회차를 일부러 다르게), no_doc(공시 없음),
  doc_fail(본문 다운로드 실패), extra_docs([(hosu, issu)] 같은 발행사의 다른 회차 공시),
  no_xrc_price(SEIBRO가 행사가를 빈 값으로 줌), seibro_price(SEIBRO 행사가를 공시 최초가와 다르게),
  adj_list_fail(발행사 전체 공시 목록 조회 실패)
"""
import io
import json
import zipfile
from datetime import datetime
from urllib.parse import urlparse, parse_qs


class FakeResp:
    def __init__(self, content, status=200):
        self.content = content if isinstance(content, bytes) else content.encode('utf-8')
        self.status_code = status

    def json(self):
        return json.loads(self.content.decode('utf-8'))

    def raise_for_status(self):
        pass


def _ymd(d):
    return d.replace('-', '')


def _kr(d):
    y, m, dd = d.split('-')
    return f"{y}년 {m}월 {dd}일"


def doc_text(spec, hosu=None):
    hosu = hosu or spec['hosu']
    kind = {'CB': '전환사채', 'EB': '교환사채', 'BW': '신주인수권부사채'}[spec['type']]
    word = {'CB': '전환', 'EB': '교환', 'BW': '행사'}[spec['type']]
    puts = ''.join(f" {i}차 {a} {b} {c} {r}" for i, (a, b, c, r) in enumerate(spec.get('puts', []), 1))
    calls = ''.join(f" {i}차 {a} {b} {c} {r}" for i, (a, b, c, r) in enumerate(spec.get('calls', []), 1))
    put_block = (f" [조기상환청구권(Put Option)에 관한 사항] 사채권자는 아래 기간에 조기상환을 청구할 수 있다."
                 f" 구분 조기상환 청구기간 시작일 종료일 조기상환기일 조기상환율(%){puts}"
                 if spec.get('puts') else " [조기상환청구권(Put Option)에 관한 사항] 해당사항 없음")
    call_block = (f" [매도청구권(Call Option)에 관한 사항] 발행회사는 사채 권면총액의 {spec.get('call_ratio', '')}%에 대해"
                  f" 매도를 청구할 수 있다. 구분 매도청구권 통지 시작 종료 매매대금지급일 매매가액(%){calls}"
                  if spec.get('calls') else " [매도청구권(Call Option)에 관한 사항] 해당사항 없음")
    floor = f" 최저 조정가액 (원) {spec['floor']}" if spec.get('floor') else ''
    return (
        f"<html><body>{kind}권 발행결정 1. 사채의 종류 회차 {hosu} 종류 무기명식 이권부 무보증 사모 {kind}"
        f" 2. 사채의 권면(전자등록)총액 (원) 10,000,000,000"
        f" 8. 사채의 이율 표면이자율 (%) {spec.get('coupon', '0.0')} 만기이자율 (%) {spec.get('ytm', '3.0')}"
        f" 9. 사채만기일 {spec['xpir']}"
        f" 11. {word}에 관한 사항 {word}가액 (원/주) {spec.get('price', '10,000')}"
        f" {word}청구기간 시작일 {spec['xb']} 종료일 {spec['xe']}"
        f" 시가하락에 따른 {word}가액 조정{floor}"
        f" 16. 납입일 {_kr(spec['issu'])}"
        f" 22. 기타 투자판단에 참고할 사항{put_block}{call_block}</body></html>")


def adjust_doc_text(hosu, pre, post, reason, date, extra=''):
    """가액조정 공시(거래소 서식) 본문"""
    return (f"<html><body>전환가액의 조정 1. 조정에 관한 사항 회차 상장여부 조정전 전환가액 (원) 조정후 전환가액 (원)"
            f" {hosu} 비상장 {pre} {post} 2. 전환가능주식수 변동 3. 조정사유 {reason}"
            f" 4. 조정근거 및 방법 {extra} 5. 조정가액 적용일 {date}</body></html>")


def _zip(name, text):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w') as z:
        z.writestr(name, text.encode('utf-8'))
    return buf.getvalue()


def _seibro_xml(results):
    if not results:
        return '<response><vector result="0"></vector></response>'
    body = ''.join('<result>' + ''.join(f'<{k} value="{v}"/>' for k, v in r.items()) + '</result>'
                   for r in results)
    return f'<response><vector result="{len(results)}"><data>{body}</data></vector></response>'


class World:
    def __init__(self, specs, capital=None):
        self.specs = {s['isin']: s for s in specs}
        self.by_corp = {}
        for s in specs:
            self.by_corp.setdefault(s['corp_code'], []).append(s)
        self.docs = {}       # rcept_no → (text or None)
        self.lists = {}      # corp_code → [list items]
        self.capital = capital or {}
        n = 0
        for s in specs:
            items = self.lists.setdefault(s['corp_code'], [])
            entries = [] if s.get('no_doc') else [(s.get('doc_hosu') or s['hosu'], s['issu'], s)]
            for h, d, *rest in [(h, d) for h, d in s.get('extra_docs', [])]:
                entries.append((h, d, s))
            for h, d, base in entries:
                n += 1
                rno = f"2025{n:010d}"
                kind = {'CB': '전환사채권발행결정', 'EB': '교환사채권발행결정', 'BW': '신주인수권부사채권발행결정'}[s['type']]
                dt = datetime.strptime(d, '%Y-%m-%d')
                items.append({'report_nm': f"주요사항보고서({kind})", 'rcept_no': rno,
                              'rcept_dt': (dt.replace(day=1)).strftime('%Y%m%d')})
                self.docs[rno] = None if base.get('doc_fail') else doc_text(dict(base, issu=d), hosu=h)
        for s in specs:     # 가액조정 공시: spec['adjust'] = [(접수일, 조정전, 조정후, 사유, 적용일, 추가문구)]
            for rdt, pre, post, reason, date, *extra in s.get('adjust', []):
                n += 1
                rno = f"2026{n:010d}"
                self.lists.setdefault(s['corp_code'], []).append(
                    {'report_nm': '전환가액의조정', 'rcept_no': rno, 'rcept_dt': rdt.replace('-', '')})
                self.docs[rno] = adjust_doc_text(s['hosu'], pre, post, reason, date, extra[0] if extra else '')
        for corp, acts in self.capital.items():
            for a in acts:
                n += 1
                rno = f"2026{n:010d}"
                self.lists.setdefault(corp, []).append(
                    {'report_nm': a['report_nm'], 'rcept_no': rno, 'rcept_dt': a['rcept_dt']})
                if a.get('text'):
                    self.docs[rno] = a['text']      # 자본변동 결정 공시 본문(병합·분할·무상증자 비율)
        self.calls = {'seibro': 0, 'dart': 0}

    # SEIBRO
    def seibro(self, url):
        q = parse_qs(urlparse(url).query)
        api = q['apiId'][0]
        params = dict(p.split(':', 1) for p in q['params'][0].split(','))
        isin = params.get('ISIN') or params.get('BOND_ISIN')
        s = self.specs.get(isin)
        if s is None:
            return _seibro_xml([])
        if api == 'getBondStatInfo':
            if s.get('seibro_fail'):
                return None
            return _seibro_xml([{'KOR_SECN_NM': f"{s['name']}{s['hosu']}{s['type']}",
                                 'ISSU_DT': _ymd(s['issu']), 'XPIR_DT': _ymd(s['xpir']),
                                 'COUPON_RATE': s.get('coupon', '0')}])
        if api == 'getXrcStkStatInfo':
            r = {'XRC_PRICE': '' if s.get('no_xrc_price') else str(s.get('seibro_price') or s.get('price', '10000')).replace(',', '')}
            if s['type'] == 'EB':
                r.update({'XRC_STK_ISIN': f"KR7{s.get('target_code', '005930')}003",
                          'STK_SECN_NM': s.get('target_name', '삼성전자')})
            return _seibro_xml([r])
        if api == 'getXrcStkOptionXrcInfo':
            return _seibro_xml([{'XRC_POSS_BEGIN_DT': _ymd(s['xb']), 'XRC_POSS_EXPRY_DT': _ymd(s['xe'])}])
        if api == 'getBondOptionXrcInfo':
            return _seibro_xml([])
        return _seibro_xml([])

    # DART
    def corp_zip(self):
        items = ''.join(f"<list><corp_code>{c}</corp_code><corp_name>{ss[0]['name']}</corp_name>"
                        f"<stock_code>{ss[0]['stock_code']}</stock_code></list>"
                        for c, ss in self.by_corp.items())
        return _zip('CORPCODE.xml', f"<result>{items}</result>")

    def dart_list(self, params):
        corp = params.get('corp_code')
        bgn, end = params.get('bgn_de', '00000000'), params.get('end_de', '99999999')
        items = [i for i in self.lists.get(corp, []) if bgn <= i['rcept_dt'] <= end]
        if params.get('pblntf_ty') != 'B' and any(s.get('adj_list_fail') for s in self.by_corp.get(corp, [])):
            return json.dumps({'status': '800', 'message': '시스템 점검'})
        if params.get('pblntf_ty') == 'B':
            items = [i for i in items if '주요사항보고서' in i['report_nm']]
        return json.dumps({'status': '000' if items else '013', 'list': items})

    def http_get_retry(self, net_stats):
        def fake(url, params=None, timeout=15, kind='generic'):
            params = params or {}
            if 'seibro' in url:
                self.calls['seibro'] += 1
                body = self.seibro(url)
                if body is None:
                    net_stats['seibro_fail'] += 1
                    return None
                net_stats['seibro_ok'] += 1
                return FakeResp(body)
            self.calls['dart'] += 1
            if url.endswith('corpCode.xml'):
                net_stats['dart_ok'] += 1
                return FakeResp(self.corp_zip())
            if url.endswith('list.json'):
                net_stats['dart_ok'] += 1
                return FakeResp(self.dart_list(params))
            if url.endswith('document.xml'):
                text = self.docs.get(params.get('rcept_no'))
                if text is None:
                    net_stats['dart_fail'] += 1
                    return None
                net_stats['dart_ok'] += 1
                return FakeResp(_zip('doc.xml', text))
            return None
        return fake
