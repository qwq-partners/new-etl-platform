# GitHub 트렌딩 TOP 10 모션 그래픽

`github-weekly-trending/`, `github-monthly-trending/`, `github-trending-tools/` 세 폴더는 이 저장소(신규 기술 탐색 프로젝트 모음)의 "GitHub 트렌딩 TOP 10" 프로젝트다. 다른 프로젝트 폴더(`etl-platform/` 등)와 독립이며, 저장소 공통 규칙은 루트 `CLAUDE.md`에 있다.
이 폴더들을 다루기 전에 `github-trending-tools/HANDOFF.md`를 읽는다. 배경, 결정 이력, HTML 구조, 예약 작업, 도구 사용법이 거기 있다.

- 세 폴더 밖의 파일은 고치지 않는다.
- 주간·월간 `index.html`의 코드는 같아야 한다. 한쪽을 고치면 `python github-trending-tools/sync_code.py --from weekly`(또는 `monthly`)로 맞추고 `--check`로 확인한다.
- 화면을 바꿨으면 `node github-trending-tools/film.mjs scenes <html>`로 장면을 뽑아 직접 본다.
- 예약 작업이 main에 직접 커밋한다. 작업 전에 pull 하고, force push 하지 않는다.
