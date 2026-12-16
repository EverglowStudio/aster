import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createReadStream } from 'node:fs';
import { copyFile, mkdtemp, realpath, rm, stat } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { extname, join, sep } from 'node:path';
import { chromium, _electron } from 'playwright';

const [host, packageRoot] = process.argv.slice(2);
assert(['web', 'electron'].includes(host), 'Expected web or electron');
const root = await realpath(packageRoot);
for (const file of ['index.html', 'worker.mjs', 'session.mjs', 'page.mjs']) {
  await copyFile(new URL(file, import.meta.url), join(root, file));
}

async function readResult(page, reopen) {
  const output = page.locator('output[data-status]');
  const message = await output.textContent({ timeout: 60_000 });
  assert.equal(await output.getAttribute('data-status'), 'passed', message);
  const result = JSON.parse(message);
  assert.equal(result.drained, reopen ? 1 : 2);
  assert.equal(await page.locator('h1').innerText(), 'Shared field notes');
  assert.equal(await page.locator('p').innerText(), 'A second session recorded a new observation.');
  return result;
}

// Keep the same origin and temporary profile across two independent browser processes.
async function webRun(profile) {
  const mime = { '.html': 'text/html', '.js': 'text/javascript', '.mjs': 'text/javascript',
    '.wasm': 'application/wasm' };
  const server = createServer(async (request, response) => {
    try {
      const { pathname } = new URL(request.url, 'http://127.0.0.1');
      const file = await realpath(join(root, pathname));
      const type = mime[extname(file)];
      if (!type || !file.startsWith(root + sep)) throw new Error('Unknown asset');
      response.writeHead(200, { 'Content-Type': type, 'Cache-Control': 'no-store',
        'Cross-Origin-Opener-Policy': 'same-origin', 'Cross-Origin-Embedder-Policy': 'require-corp' });
      createReadStream(file).on('error', () => response.destroy()).pipe(response);
    } catch {
      response.writeHead(404).end();
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const url = 'http://127.0.0.1:' + server.address().port + '/index.html';
    const results = [];
    for (const reopen of [false, true]) {
      const context = await chromium.launchPersistentContext(profile, {
        executablePath: process.env.ASTER_CHROME, headless: true,
        args: ['--disable-background-networking'], serviceWorkers: 'block',
      });
      try {
        const page = context.pages()[0];
        page.on('pageerror', error => console.error(error.message));
        await page.goto(url + (reopen ? '?reopen=1' : ''));
        const report = await readResult(page, reopen);
        const files = await page.evaluate(async () => {
          async function count(directory) {
            let total = 0;
            for await (const entry of directory.values()) {
              total += entry.kind === 'file' ? 1 : await count(entry);
            }
            return total;
          }
          return count(await navigator.storage.getDirectory());
        });
        assert(files > 0, 'No OPFS storage found');
        results.push({ ...report, browser: context.browser().version(), opfsFiles: files });
      } finally {
        await context.close();
      }
    }
    return results;
  } finally {
    server.closeAllConnections();
    await new Promise(resolve => server.close(resolve));
  }
}

async function electronRun(profile) {
  const results = [];
  for (const reopen of [false, true]) {
    const app = await _electron.launch({
      executablePath: process.env.ASTER_ELECTRON,
      args: [join(import.meta.dirname, 'electron.cjs'), '--disable-background-networking'],
      env: { ...process.env, ASTER_EXAMPLE_ROOT: root, ASTER_EXAMPLE_PROFILE: profile,
        ASTER_EXAMPLE_REOPEN: reopen ? '1' : '0' },
    });
    try {
      const page = await app.firstWindow();
      page.on('pageerror', error => console.error(error.message));
      const report = await readResult(page, reopen);
      const electron = await app.evaluate(() => process.versions.electron);
      assert((await stat(join(profile, 'notes.db'))).size > 0);
      results.push({ ...report, electron });
    } finally {
      await app.close();
    }
  }
  return results;
}

const profile = await mkdtemp(join(tmpdir(), 'aster-documents-'));
try {
  const [initial, reopened] = await (host === 'web' ? webRun(profile) : electronRun(profile));
  assert.equal(initial.itemId, reopened.itemId);
  assert.equal(initial.creation, reopened.creation);
  assert.equal(initial.creationSequence, reopened.creationSequence);
  console.log(JSON.stringify({ host, initial, reopened }));
} finally {
  await rm(profile, { recursive: true, force: true });
}
