#!/usr/bin/env node
// 모션 그래픽 HTML을 헤드리스 Chrome으로 열어 정지 화면을 뽑거나 MP4로 굽는다.
// 화면 녹화가 아니라 페이지의 window.__motion.frame(t)로 시계를 직접 넘기므로 프레임이 빠지지 않는다.
//
//   node film.mjs scenes <html>              장면 12개를 한 장씩 (out/monthly-index-s00.jpg ...)
//   node film.mjs stills <html> 3.9,22.5,66  지정한 시각(초)의 화면
//   node film.mjs render <html> <out.mp4>    전체를 30fps MP4로 (ffmpeg 필요)
//
// 옵션: --out <폴더>   결과 폴더 (기본 ./out)
//       --local-fonts  CDN 대신 node_modules 의 글꼴을 쓴다 (네트워크가 막힌 곳에서)
// 환경 변수: CHROME_PATH=<chrome 실행 파일>  또는  PW_CHANNEL=chrome|msedge
import { chromium } from 'playwright';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath, pathToFileURL } from 'node:url';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const args = process.argv.slice(2);
const takeValue = name => { const i = args.indexOf(name); if (i < 0) return null; const v = args[i + 1]; args.splice(i, 2); return v; };
const takeFlag = name => { const i = args.indexOf(name); if (i < 0) return false; args.splice(i, 1); return true; };
const outDir = path.resolve(takeValue('--out') || path.join(HERE, 'out'));
const localFonts = takeFlag('--local-fonts');
const [mode, src, extra] = args;
if (!['scenes', 'stills', 'render'].includes(mode) || !src || (mode !== 'scenes' && !extra)) {
  console.error('usage: node film.mjs scenes <html> | stills <html> <t1,t2,...> | render <html> <out.mp4>  [--out dir] [--local-fonts]');
  process.exit(1);
}

function withLocalFonts(html) {
  const file = p => { const f = path.join(HERE, 'node_modules', p); if (!fs.existsSync(f)) throw new Error(`글꼴 파일이 없다: ${f} (이 폴더에서 npm install 을 먼저 실행)`); return pathToFileURL(f).href; };
  const kr = { 500: 'Medium', 600: 'SemiBold', 700: 'Bold', 800: 'ExtraBold', 900: 'Black' };
  const faces = Object.entries(kr).map(([w, n]) => `@font-face{font-family:Pretendard;font-weight:${w};src:url(${file(`pretendard/dist/web/static/woff2/Pretendard-${n}.woff2`)})}`)
    .concat([500, 700, 800].map(w => `@font-face{font-family:"JetBrains Mono";font-weight:${w};src:url(${file(`@fontsource/jetbrains-mono/files/jetbrains-mono-latin-${w}-normal.woff2`)})}`)).join('\n');
  return html.replace(/<link rel="stylesheet"[^>]*>\s*/g, '').replace('<style>', '<style>\n' + faces + '\n');
}

const srcPath = path.resolve(src), base = path.basename(path.dirname(srcPath)).replace(/^github-|-trending$/g, '') + '-' + path.basename(srcPath, '.html'); // 예: monthly-index
let pagePath = srcPath, tmp = null;
if (localFonts) { tmp = path.join(os.tmpdir(), `trending-film-${process.pid}.html`); fs.writeFileSync(tmp, withLocalFonts(fs.readFileSync(srcPath, 'utf8'))); pagePath = tmp; }

const browser = await chromium.launch({
  executablePath: process.env.CHROME_PATH || undefined,
  channel: process.env.CHROME_PATH ? undefined : (process.env.PW_CHANNEL || undefined),
  args: ['--allow-file-access-from-files'],
});
let failed = false;
try {
  const page = await browser.newPage({ viewport: { width: 1280, height: 800 } });
  page.on('pageerror', e => { failed = true; console.error('페이지 오류:', e.message); });
  await page.goto(pathToFileURL(pagePath).href);
  await page.evaluate(() => window.__motion.ready);
  const info = await page.evaluate(() => ({ duration: window.__motion.duration, scenes: window.__motion.scenes, fonts: [...document.fonts].filter(f => f.status === 'loaded').length }));
  console.log(`길이 ${info.duration}초, 장면 ${info.scenes.length}개, 불러온 글꼴 ${info.fonts}개${info.fonts ? '' : ' (0개면 대체 글꼴이라 글자 폭이 실제와 다르다. --local-fonts 를 쓴다)'}`);
  const grab = async t => Buffer.from((await page.evaluate(t => window.__motion.frame(t), t)).split(',')[1], 'base64');
  fs.mkdirSync(outDir, { recursive: true });

  if (mode === 'scenes') {
    for (let i = 0; i < info.scenes.length; i++) {
      const s = info.scenes[i], f = path.join(outDir, `${base}-s${String(i).padStart(2, '0')}.jpg`);
      fs.writeFileSync(f, await grab(s.t0 + s.d * 0.62)); // 장면 안의 글자가 다 나온 시점
      console.log(f);
    }
  } else if (mode === 'stills') {
    for (const t of extra.split(',').map(Number)) { const f = path.join(outDir, `${base}-t${t.toFixed(2).padStart(6, '0')}.jpg`); fs.writeFileSync(f, await grab(t)); console.log(f); }
  } else {
    const FPS = 30, parts = path.join(outDir, `.${base}-scenes`), list = [];
    fs.mkdirSync(parts, { recursive: true });
    for (let i = 0; i < info.scenes.length; i++) {
      const s = info.scenes[i], name = `s${String(i).padStart(2, '0')}.mp4`, out = path.join(parts, name), part = path.join(parts, `s${String(i).padStart(2, '0')}.tmp.mp4`);
      const f0 = Math.round(s.t0 * FPS), f1 = Math.round((s.t0 + s.d) * FPS);
      const ff = spawn('ffmpeg', ['-y', '-loglevel', 'error', '-f', 'image2pipe', '-framerate', String(FPS), '-c:v', 'mjpeg', '-i', '-', '-c:v', 'libx264', '-crf', '18', '-preset', 'veryfast', '-pix_fmt', 'yuv420p', '-r', String(FPS), part], { stdio: ['pipe', 'inherit', 'inherit'] });
      for (let f = f0; f < f1; f++) { const b = await grab(f / FPS); if (!ff.stdin.write(b)) await new Promise(r => ff.stdin.once('drain', r)); }
      ff.stdin.end();
      if (await new Promise(r => ff.on('close', r)) !== 0) throw new Error(`ffmpeg 실패 (장면 ${i})`);
      fs.renameSync(part, out); list.push(`file '${name}'`); console.log(`장면 ${i}: ${f1 - f0}프레임`);
    }
    fs.writeFileSync(path.join(parts, 'list.txt'), list.join('\n') + '\n');
    const final = path.resolve(extra), ftmp = final.replace(/\.mp4$/i, '') + '.tmp.mp4';
    const cc = spawn('ffmpeg', ['-y', '-loglevel', 'error', '-f', 'concat', '-safe', '0', '-i', 'list.txt', '-c', 'copy', '-movflags', '+faststart', ftmp], { cwd: parts, stdio: 'inherit' });
    if (await new Promise(r => cc.on('close', r)) !== 0) throw new Error('ffmpeg 이어 붙이기 실패');
    fs.renameSync(ftmp, final); fs.rmSync(parts, { recursive: true, force: true }); console.log(final);
  }
} finally {
  await browser.close();
  if (tmp) fs.rmSync(tmp, { force: true });
}
process.exit(failed ? 1 : 0);
