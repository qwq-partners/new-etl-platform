#!/usr/bin/env python3
"""주간·월간 index.html 의 코드를 서로 같게 맞춘다.

두 폴더의 HTML은 PERIOD 한 줄, 데이터 구간, 제목 몇 줄만 다르고 나머지는 같아야 한다.
한쪽 코드를 고쳤다면 이 스크립트로 다른 쪽에 옮긴다. 받는 쪽의 데이터와 제목은 그대로 둔다.

    python sync_code.py --check                  두 쪽 코드가 같은지만 확인 (다르면 종료 코드 1)
    python sync_code.py --from weekly            주간 코드를 월간 index.html 에 옮김
    python sync_code.py --from monthly           월간 코드를 주간 index.html 에 옮김

날짜가 붙은 보관본(2026-12-14.html 등)은 건드리지 않는다. 옮긴 뒤에는 film.mjs 로 화면을 확인한다.
"""
import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FILES = {"weekly": ROOT / "github-weekly-trending" / "index.html", "monthly": ROOT / "github-monthly-trending" / "index.html"}
BEGIN, END = "// ===== DATA:BEGIN =====", "// ===== DATA:END ====="
# 폴더마다 달라야 하는 줄. 받는 쪽 값을 그대로 둔다.
OWN = [
    r"<title>.*?</title>",
    r'<meta name="claude:search" content="[^"]*">',
    r'aria-label="GitHub [^"]*"',
    r'href="https://github\.com/trending\?since=\w+"',
    r"const PERIOD = '\w+';",
]


def split(text, name):
    if text.count(BEGIN) != 1 or text.count(END) != 1:
        sys.exit(f"{name}: 데이터 구간 표시를 찾지 못했다")
    head, rest = text.split(BEGIN, 1)
    data, tail = rest.split(END, 1)
    return head, data, tail


def neutral(text, name):
    """폴더마다 다른 부분을 지운, 비교용 본문."""
    head, _, tail = split(text, name)
    body = head + BEGIN + END + tail
    for pat in OWN:
        if len(re.findall(pat, body, flags=re.S)) != 1:
            sys.exit(f"{name}: /{pat}/ 가 정확히 한 번 나와야 한다")
        body = re.sub(pat, "<OWN>", body, flags=re.S)
    return body


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--from", dest="src", choices=list(FILES))
    a = ap.parse_args()
    text = {k: p.read_text(encoding="utf-8") for k, p in FILES.items()}
    same = neutral(text["weekly"], "weekly") == neutral(text["monthly"], "monthly")
    if a.check or not a.src:
        print("주간과 월간의 코드가 같다" if same else "주간과 월간의 코드가 다르다 (--from weekly 또는 --from monthly 로 맞춘다)")
        sys.exit(0 if same else 1)
    if same:
        print("이미 같다. 바꾼 것 없음")
        return
    dst = "monthly" if a.src == "weekly" else "weekly"
    s_head, _, s_tail = split(text[a.src], a.src)
    _, d_data, _ = split(text[dst], dst)
    out = s_head + BEGIN + d_data + END + s_tail
    for pat in OWN:
        own = re.search(pat, text[dst], flags=re.S).group(0)
        out = re.sub(pat, lambda m: own, out, count=1, flags=re.S)
    if neutral(out, "결과") != neutral(text[a.src], a.src):
        sys.exit("옮긴 결과가 원본 코드와 다르다. 아무것도 쓰지 않았다")
    FILES[dst].write_text(out, encoding="utf-8", newline="\n")
    print(f"{a.src} 의 코드를 {FILES[dst].relative_to(ROOT)} 에 옮겼다 (데이터와 제목은 그대로)")


if __name__ == "__main__":
    main()
