#!/usr/bin/env node
// 실제 재생 동작 확인: 열면 스스로 재생되는가, 방향키로 순위가 넘어가는가, 끝나면 처음으로 돌아가는가.
// "동작 줄이기" 설정이 켜진 브라우저로 열어, 그 설정에서도 자동 재생되는지 함께 본다. 30초쯤 걸린다.
//   node playcheck.mjs <html>
// 환경 변수: CHROME_PATH=<chrome 실행 파일>  또는  PW_CHANNEL=chrome|msedge
import { chromium } from 'playwright';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const src = process.argv[2];
if (!src) { console.error('usage: node playcheck.mjs <html>'); process.exit(1); }
const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH || undefined, channel: process.env.CHROME_PATH ? undefined : (process.env.PW_CHANNEL || undefined) });
const results = [], errors = [];
const check = (name, ok, detail) => { results.push(ok); console.log(`${ok ? '통과' : '실패'}  ${name}  (${detail})`); };
const secs = clock => { const [m, s] = clock.split(' / ')[0].split(':').map(Number); return m * 60 + s; };
try {
  const ctx = await browser.newContext({ viewport: { width: 1440, height: 900 }, reducedMotion: 'reduce' });
  const page = await ctx.newPage();
  page.on('pageerror', e => errors.push(e.message));
  await page.goto(pathToFileURL(path.resolve(src)).href);
  await page.evaluate(() => window.__motion.ready);
  const read = () => page.evaluate(() => ({ clock: document.getElementById('clock').textContent, btn: document.getElementById('play').textContent, link: document.getElementById('open').textContent }));

  await page.waitForTimeout(2000); let a = await read();
  check('열면 바로 재생', a.btn === '일시정지' && secs(a.clock) >= 1, `${a.clock}, 버튼 "${a.btn}"`);
  await page.waitForTimeout(5500); const b = await read();
  check('첫 순위에서 저장소 링크로 전환', /열기/.test(b.link) && b.link !== a.link, `"${b.link}"`);
  await page.keyboard.press('ArrowRight'); await page.waitForTimeout(800); const c = await read();
  check('→ 키로 다음 순위', c.link !== b.link, `"${b.link}" → "${c.link}"`);
  await page.keyboard.press('Space'); await page.waitForTimeout(600); const p1 = await read(); await page.waitForTimeout(1200); const p2 = await read();
  check('스페이스로 일시정지', p1.btn === '재생' && p1.clock === p2.clock, `${p1.clock}, 버튼 "${p1.btn}"`);
  await page.keyboard.press('Space');
  await page.click('#chapters button:last-child'); await page.waitForTimeout(400); const d = await read();
  await page.waitForTimeout(16500); const e = await read();
  check('끝난 뒤 처음부터 반복', secs(e.clock) < secs(d.clock) && e.btn === '일시정지', `${d.clock} → ${e.clock}`);
  check('페이지 오류 없음', errors.length === 0, errors.join(' | ') || '없음');
} finally { await browser.close(); }
process.exit(results.every(Boolean) ? 0 : 1);
