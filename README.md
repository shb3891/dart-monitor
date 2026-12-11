# dart-monitor

📊 메자닌 채권(CB/EB/BW) 포트폴리오 자동 모니터링 시스템 - 데이터 수집부

## 🎯 무엇을 하나요?

113개+ 메자닌 채권을 DART/SEIBRO API에서 자동으로 수집하여 Google Sheet에 정리합니다.

## 📦 구성

### 메인 스크립트

| 파일 | 역할 | 실행 주기 |
|---|---|---|
| `main.py` | 시트 자동 갱신 (포트폴리오 + 자동점검 + 풋콜스케줄 + 자본변동) | 약 3시간 간격, KST 06~22시 (20분마다 깨워서 마지막 갱신 시작 후 170분 지났을 때만 실행) |
| `audit_check.py` | 감사보고서 추적 | 매일 KST 09:00 |
| `update_holdings.py` | 보유내역 xlsx 자동 처리 | holdings/ 폴더에 push 시 |

### 워크플로우

```
.github/workflows/
├── hourly_monitor.yml    # main.py
├── daily_audit.yml       # audit_check.py
├── update_holdings.yml   # update_holdings.py (끝나면 hourly_monitor 한 번 실행)
├── monthly_recheck.yml   # 보류
└── keepalive.yml         # 60일 무활동 시 예약 실행이 꺼지는 것 방지 (매월 1·15일)
```

GitHub 예약 실행은 이 레포에서 대부분 누락됩니다(하루 40번 넘게 걸어도 실제 2~4번). 그래서 촘촘히 깨우고 `gate` 단계에서 실제 실행 여부를 정합니다. 건너뛴 실행은 `monitor`가 회색(skipped)으로 보이는 게 정상입니다.
`update_holdings`는 시작할 때 진행 중인 시트 갱신이 끝나길 기다리고, `hourly_monitor`는 보유내역 업데이트 중이면 건너뜁니다.

### v3.0 동작 원칙 (2026-12)

- **종목코드 기준 쓰기**: 쓰기 직전에 B열을 다시 읽어 그 종목 행에만 씁니다. 행이 지워지거나 추가돼도 값이 밀리지 않습니다.
- **임시코드**: 콜 부분행사 후 생기는 예탁원 임시코드(끝자리 Z·V 등)는 원래 ISIN으로 복원해 조회합니다. 시트의 코드는 그대로 둡니다.
- **공시 검증**: 채권 종류(CB/EB/BW)와 본문의 회차·납입일이 맞는 발행결정 공시만 씁니다. 다른 회차 공시밖에 없으면 공시값을 바꾸지 않고 Y열에 표시합니다.
- **빈값 보존**: 이번에 못 가져온 값은 지우지 않습니다. `-`는 "없음 확인"이라 그대로 씁니다.
- **정정공시·PUT 파싱**: 기재정정 공시를 먼저 읽고(정정사항 표 제외), PUT 표가 공시 뒤쪽에 있어도 찾습니다. 서술형 PUT은 지급일만 추정해 풋콜스케줄에 `N차(지급일)`·`추정`으로 표시합니다.
- **Y열 자동점검**: 날짜 순서 오류·공시 회차 불일치 등은 연한 빨강, 확인이 필요한 것(PUT 정보 없음, 플로어>행사가 등)은 연한 주황.
- **건드리지 않는 열**: P(YTP), X(CALL 비율 수동), Z, AB~AD(보유내역). X열에 0~100 숫자를 넣으면 Q열 CALL 비율을 대신합니다.

### v3.1 추가 (2026-12-11)

- **가액조정 공시 반영**: 발행일 이후 `전환가액/교환가액/행사가액의 조정` 공시를 모두 읽어 행사가액(I)·플로어(J)를 맞춥니다.
  SEIBRO 값이 옛 값이면 최신 공시값으로 바꾸고, 주식병합·분할·무상증자·할인발행 등은 플로어도 같은 비율로 조정합니다.
  공시에 조정 한도가 적혀 있으면 그 값을 씁니다. 바꾼 내역은 Y열에 `참고:`로 남습니다(색 없음).
- **수동 발행조건 `manual_terms.json`**: 발행결정 공시가 없는 비상장 발행사 종목(예: 다솔 1EB, 엔키홀딩스(구 탑코) 2EB)의
  조건을 ISIN 기준으로 적어 두면 SEIBRO·DART에서 못 가져온 칸만 채웁니다. 근거 공시를 `source`에 적어 둡니다.
- **CALL·PUT 파싱 보강**: 계약서 뒤쪽 표, 차수 없는 날짜 나열, 날짜 없는 서술형 기간을 읽고, 서술형 PUT의 청구 종료일은 휴일이면 다음 영업일로 맞춥니다.

### 테스트 (네트워크 없이)

```
python tests/test_offline.py
```

## 🚀 사용법

### 보유내역 업데이트 (월 1회 권장)

```
1. holdings/ 폴더에 새 xlsx 업로드
   파일명 예시: 260730_보유내역.xlsx
   
2. GitHub에 commit
   → 자동으로 워크플로우 실행
   → 약 3-5분 후 결과 알림 (텔레봇)
```

### 수동 실행

```
1. https://github.com/shb3891/dart-monitor/actions
2. 워크플로우 선택
3. [Run workflow] 클릭
```

## 🔧 환경설정

### Secrets (GitHub Settings → Secrets and variables → Actions)

키·토큰은 **Secrets에만** 넣고 코드에는 절대 적지 마세요 (공개 레포라 그대로 유출됩니다).

```
DART_API_KEY           - DART OpenAPI 키
SEIBRO_KEY             - SEIBRO OpenAPI 키
GCP_SERVICE_ACCOUNT_KEY - Google Service Account JSON
SHEET_ID               - Google Sheet ID
TELEGRAM_BOT_TOKEN     - Telegram 봇 토큰
TELEGRAM_CHAT_ID       - Telegram 채팅 ID
```

## 📊 연결된 Google Sheet

- 시트 ID: `1s73BDNtCPe5mOs9EjBE5npEfcaNtYRyWJxRBUmJI-WA`
- 시트 8개: 포트폴리오, 풋콜스케줄, 자본변동이력, 보유내역_변동이력, 주식코드, 주식코드매칭, 별칭사전, 감사보고서

## 🔗 관련 레포

- [susung-alert](https://github.com/shb3891/susung-alert) - 알림 발송

## 📖 자세한 문서

전체 시스템 매뉴얼은 별도 문서 참조.

---

**Tech Stack:** Python 3.11 + gspread + Google Sheets API + DART OpenAPI + SEIBRO OpenAPI + GitHub Actions
