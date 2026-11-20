/* Creates a private WebM showing real source and index behavior on the synthetic local stack. */
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || 'playwright');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

const workspace = path.resolve(process.argv[2] || process.cwd());
const evidence = path.join(workspace, '.local', 'portfolio', new Date().toISOString().replaceAll(':', '-'));
const base = 'http://127.0.0.1:18081';
const credentials = JSON.parse(fs.readFileSync(path.join(workspace, '.local/credentials/demo.json'), 'utf8'));
const account = credentials.accounts['a.admin'];
const pause = (ms) => new Promise(resolve => setTimeout(resolve, ms));

async function request(route, method = 'GET', body) {
  const res = await fetch(base + route, {
    method,
    headers: { Authorization: 'Bearer ' + account.token, 'Content-Type': 'application/json', 'Idempotency-Key': randomUUID() },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(15000),
  });
  if (!res.ok) throw new Error(`Demo request failed with HTTP ${res.status}`);
  return res.json();
}

function compose(action) {
  execFileSync('bash', ['scripts/local.sh', '--profile', 'search', action, 'search'],
    { cwd: workspace, stdio: 'ignore', timeout: 90000 });
}

async function waitForVersion(item) {
  for (let attempts = 0; attempts < 45; attempts++) {
    try {
      const status = await request('/api/v1/synchronization/product/' + item.id);
      if (status.sourceVersion === item.version && status.appliedVersion === item.version) return;
    } catch (error) {
      if (!error.message.includes('503')) throw error;
    }
    await pause(1000);
  }
  throw new Error('Index did not converge within 45 seconds');
}

async function caption(page, text) {
  await page.evaluate((label) => {
    const banner = document.createElement('div');
    banner.setAttribute('role', 'status');
    banner.textContent = label;
    banner.style.cssText = 'position:fixed;z-index:100;bottom:16px;left:16px;right:16px;background:#172138;color:white;padding:16px 24px;border-radius:8px;font:600 21px system-ui';
    document.body.append(banner);
  }, text);
  await pause(4000);
}

(async () => {
  fs.mkdirSync(evidence, { recursive: true, mode: 0o700 });
  const browser = await chromium.launch({ headless: true });
  let context;
  let page;
  let product;
  let searchStopped = false;
  const checks = [];
  try {
    context = await browser.newContext({
      viewport: { width: 1280, height: 720 },
      recordVideo: { dir: evidence, size: { width: 1280, height: 720 } },
    });
    page = await context.newPage();
    await page.goto(base + '/shop');
    await page.locator('[name=username]').fill(account.username);
    await page.locator('[name=password]').fill(account.password);
    await page.locator('button[type=submit]').click();
    await page.waitForURL('**/shop');
    const sample = {
      sku: 'PORTFOLIO-' + randomUUID().slice(0, 8),
      name: 'Lámpara de lectura demo', description: 'Lámpara portátil con luz regulable para leer', price: 29.90, stock: 8,
    };
    product = await request('/api/v1/products', 'POST', sample);
    await waitForVersion(product);
    const reference = '/shop/evidence/product/' + product.id;
    await page.goto(base + reference);
    await page.getByRole('heading', { name: 'Fuente y sincronización' }).waitFor();
    await caption(page, 'El catálogo confirma la escritura y el índice aplica la versión 1.');
    checks.push('version_1_applied');

    searchStopped = true;
    compose('stop');
    product = await request('/api/v1/products/' + product.id, 'PUT', {
      ...sample, price: 24.90, stock: 6, version: product.version,
    });
    await page.goto(base + reference);
    await page.getByText('No se puede consultar el índice ahora.', { exact: false }).waitFor();
    assert.match(await page.locator('body').innerText(), /24,90/);
    await caption(page, 'Durante la parada del consumidor, el precio nuevo ya está disponible en la fuente.');
    checks.push('source_updates_while_search_stopped');

    compose('start');
    searchStopped = false;
    await waitForVersion(product);
    await page.goto(base + reference);
    await caption(page, 'Al volver el consumidor, Kafka entrega el cambio y el índice alcanza la versión 2.');
    checks.push('version_2_after_restart');

    await request('/api/v1/products/' + product.id + '?version=' + product.version, 'DELETE');
    const deleted = product;
    product = undefined;
    const denied = await page.goto(base + reference);
    assert.equal(denied.status(), 404);
    await caption(page, 'El catálogo retira la referencia tras el borrado.');
    const hits = await request('/api/v1/search?' + new URLSearchParams({ q: sample.name, limit: '20' }));
    assert.ok(hits.every(hit => hit.source.aggregate_id !== deleted.id));
    await page.goto(base + '/shop/search?' + new URLSearchParams({ q: sample.name }));
    await caption(page, 'La búsqueda comprueba la fuente y no devuelve el producto eliminado.');
    checks.push('deleted_entity_absent');
    await context.close();
    const video = await page.video().path();
    const named = path.join(evidence, 'legacy-to-ai-demo.webm');
    fs.renameSync(video, named);
    fs.writeFileSync(path.join(evidence, 'report.json'), JSON.stringify({ status: 'passed', checks }, null, 2));
    console.log(named);
  } catch (error) {
    fs.writeFileSync(path.join(evidence, 'report.json'), JSON.stringify({ status: 'failed', checks, error: error.message }, null, 2));
    throw error;
  } finally {
    if (searchStopped) compose('start');
    if (product) {
      await request('/api/v1/products/' + product.id + '?version=' + product.version, 'DELETE');
    }
    await browser.close();
  }
})().catch(error => { console.error(error.message); process.exitCode = 1; });
