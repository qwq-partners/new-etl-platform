# 신규 기술 탐색 프로젝트 모음

신규 기술과 도구를 살펴보는 프로젝트를 주제별 폴더로 모아 두는 저장소다. 2026-12-26부터 이렇게 운영한다.
그 전에는 ETL 플랫폼 설계 파일이 루트에 있었고(트렌딩 폴더는 2026-12-15부터 함께 있었다), ETL 파일은 모두 [`etl-platform/`](etl-platform/)으로 옮겼다.
저장소 이름 `new-etl-platform`은 ETL 프로젝트에서 온 것이며 당분간 그대로 둔다.

## 프로젝트

| 프로젝트 | 폴더 | 무엇인가 | 상태 | 처음 읽을 문서 |
|---|---|---|---|---|
| GitHub 트렌딩 TOP 10 — 주간 | [`github-weekly-trending/`](github-weekly-trending/) | GitHub 주간 트렌딩 목록에서 이번 주 받은 스타가 많은 저장소 10개를 소개하는 가로형 HTML 모션 그래픽(소개하기 부적절한 저장소는 뺀다) | 예약 작업이 매주 일요일 21:43(KST)에 자동 갱신 | [`github-weekly-trending/README.md`](github-weekly-trending/README.md) |
| GitHub 트렌딩 TOP 10 — 월간 | [`github-monthly-trending/`](github-monthly-trending/) | 같은 형식의 월간판(이번 달 받은 스타 순) | 예약 작업이 매달 28~31일 22:43(KST)에 실행하고 말일에만 갱신. 정식본과 보관본은 폴더 README의 보관 목록에서 확인한다 | [`github-monthly-trending/README.md`](github-monthly-trending/README.md) |
| GitHub 트렌딩 TOP 10 — 도구 | [`github-trending-tools/`](github-trending-tools/) | 위 두 폴더의 인수인계 문서, 예약 작업 지시문 사본, 후속 에이전트용 프롬프트, 확인·촬영 도구 | 사람이 필요할 때 고친다 | [`github-trending-tools/HANDOFF.md`](github-trending-tools/HANDOFF.md) |
| ETL 플랫폼 | [`etl-platform/`](etl-platform/) | Dagster OSS + 얇은 Java Control Plane 기반 ETL 플랫폼의 목표 아키텍처, PoC 시험 기준서, 교차 리뷰 기록, G0-0 실측 하네스 | 2026-12-26 재편 전까지 루트에 있던 프로젝트. 현재 상태는 `etl-platform/README.md`가 권위다(10차 교차 리뷰 요청서 대기) | [`etl-platform/HANDOFF.md`](etl-platform/HANDOFF.md)(먼저), [`etl-platform/README.md`](etl-platform/README.md)(문서 지도) |

- GitHub 트렌딩 TOP 10은 폴더 세 개를 쓰는 한 프로젝트다. 주간·월간 두 폴더의 이름과 위치는 예약 작업 지시문에 박혀 있고, `github-trending-tools/`는 두 폴더의 README·`CLAUDE.md`와 `AGENT_PROMPT.md`가 가리킨다. 그래서 세 폴더를 합치거나 옮기거나 이름을 바꾸지 않는다.
- 각 프로젝트의 세부 상태는 그 폴더의 문서가 권위다. 이 표에는 수치나 회차별 결과를 옮겨 적지 않는다.
- ETL 플랫폼의 인수인계는 [`etl-platform/HANDOFF.md`](etl-platform/HANDOFF.md), 대기 중인 10차 교차 리뷰 요청서는 [`etl-platform/codex-cross-review-prompt-10th.md`](etl-platform/codex-cross-review-prompt-10th.md)에 있다.

## 트렌딩 HTML 보는 방법

GitHub Pages는 꺼져 있고, raw 주소는 HTML을 일반 텍스트로 내려 준다. 그래서 GitHub에서 바로 재생되지 않는다.
파일(각 폴더의 `index.html`이 최신)을 내려받아 PC 브라우저로 연다. 글꼴을 CDN에서 불러오므로 인터넷 연결이 필요하다.
Pages를 켤지는 정해지지 않았다. 조작 방법은 각 폴더 README에 있다.

## 자동 커밋

트렌딩 예약 작업 두 개가 main에 직접 커밋한다. 브랜치나 PR을 거치지 않는다.

- 주간: 매주 일요일 21:43(KST), `github-weekly-trending/`만 커밋한다.
- 월간: 매달 28~31일 22:43(KST)에 실행하고 말일에만 작업한다. `github-monthly-trending/`만 커밋한다.

그러니 사람이나 다른 에이전트는 작업 전에 pull 하고, force push나 main 이력 재작성을 하지 않는다.
지시문 사본은 [`github-trending-tools/SCHEDULED_TASKS.md`](github-trending-tools/SCHEDULED_TASKS.md)에 있고, 실제 기준은 Claude 쪽 예약 작업 설정이다.

## 배치 규칙

- 루트에는 허브 파일(`README.md`, `CLAUDE.md`, `.gitignore`)만 둔다. 루트에 `index.html`을 만들지 않는다.
- 각 프로젝트는 루트 아래 주제 폴더에 둔다. 한 프로젝트가 여러 폴더를 쓸 수 있다.
- 프로젝트 폴더는 서로 독립이다. 한 프로젝트를 다루면서 다른 프로젝트의 폴더를 고치지 않는다.

## 새 탐색 프로젝트 추가하기

1. 루트에 주제 폴더를 하나 만든다. 그 폴더만으로 완결되게 한다.
2. 그 폴더에 `README.md`를 둔다. 무엇인지, 보는 방법, 갱신하는 방법을 적는다.
3. 에이전트가 이어서 작업할 프로젝트면 `CLAUDE.md`나 `HANDOFF.md`를 둔다.
4. 무시할 산출물이 있으면 그 폴더에 `.gitignore`를 따로 둔다.
5. 다른 프로젝트의 폴더는 고치지 않는다.
6. 이 README의 프로젝트 표에 한 줄을 추가한다. 프로젝트 작업과 섞지 않고 별도 커밋으로 한다.

## 옛 경로 안내

2026-12-26 전에 루트에 있던 ETL 파일은 `etl-platform/` 아래에 같은 이름으로 있다(예: `HANDOFF.md` → `etl-platform/HANDOFF.md`).
루트 `README.md`는 이제 이 허브 문서다. ETL의 `README.md`·`HANDOFF.md`는 `etl-platform/` 아래에 있다. 다른 곳(예: 지난 PR 본문)에서 루트 `README.md`·`HANDOFF.md`를 현재 상태의 권위로 가리키면 `etl-platform/` 아래 두 파일로 읽는다.
기록 문서 안의 옛 경로는 기록이므로 고치지 않는다. 기록 문서는 교차 리뷰·판정서·조치 내역, 10차를 뺀 리뷰 요청서, 지난 판 설계 문서(`etl-platform-target-architecture-v*.md` 중 현행 `v1.2.4`를 뺀 것), `g0-0-s1-s3-results.md`, `evidence/`다.
커밋 SHA로 고정한 GitHub 링크는 계속 열린다. `main` 기준의 옛 루트 경로 링크는 열리지 않는다. 예외로 `README.md`와 `.gitignore`는 열리지만 지금은 다른 내용이다.

## 저장소 이름을 바꿀 때

이름은 트렌딩 예약 작업 지시문 두 개에 들어 있다. 두 예약 실행 사이에 저장소 이름 변경과 Claude 쪽 예약 작업 지시문 두 개 수정을 함께 한다.
그다음 아래 파일의 저장소 이름을 함께 바꾼다.

- `github-trending-tools/SCHEDULED_TASKS.md` (지시문 사본)
- `github-trending-tools/AGENT_PROMPT.md` (저장소 이름이 나오는 모든 줄)
- `etl-platform/README.md`, `etl-platform/HANDOFF.md` (머리 문단의 저장소 주소와 clone 디렉터리)
- `etl-platform/etl-platform-transfer-guide.md` (clone 주소, bundle 이름)
- `etl-platform/codex-cross-review-prompt-10th.md` (저장소 주소)
- 루트 `.gitignore`와 `etl-platform/.gitignore` (`new-etl-platform-*.zip` 규칙)
- 루트 `README.md`, `CLAUDE.md` (이 문서들의 저장소 이름)

기록 문서와 `etl-platform/CHANGELOG.md`의 지난 항목에 있는 이름은 고치지 않는다.
