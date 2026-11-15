// Optional browser evaluation tooling stays outside the execution image.
// PLAYWRIGHT_MODULE points to an installed Playwright module.
const {chromium} = require(process.env.PLAYWRIGHT_MODULE || 'playwright');
const fs = require('node:fs');
const assert = require('node:assert/strict');
const accounts = JSON.parse(fs.readFileSync('.local/credentials/demo.json', 'utf8')).accounts;
(async () => {
  const browser = await chromium.launch({headless: true});
  try {
    const page = await browser.newPage();
    page.setDefaultTimeout(90000);
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    await page.goto('http://127.0.0.1:18081/shop/assistant');
    await page.locator('[name=username]').fill(accounts['a.customer'].username);
    await page.locator('[name=password]').fill(accounts['a.customer'].password);
    await page.locator('button[type=submit]').click();
    await page.goto('http://127.0.0.1:18081/shop/assistant');
    await page.getByLabel('¿Qué quieres consultar?').fill('Mis pedidos');
    await page.getByRole('button', {name: 'Consultar', exact: true}).click();
    await page.getByRole('heading', {name: 'Respuesta', exact: true}).waitFor();
    const references = page.locator('article a');
    assert.ok(await references.count() > 0, 'Demo customer needs an order for browser evidence check');
    await references.first().click();
    await page.getByRole('heading', {name: 'Fuente y sincronización', exact: true}).waitFor();
    assert.ok((await page.locator('body').innerText()).includes('Versión actual en la fuente'));
    await page.screenshot({path: '.local/phase6-evidence/browser-source.png', fullPage: true});
    await page.getByRole('link', {name: 'Asistente', exact: true}).click();
    await page.getByLabel('¿Qué quieres consultar?').fill('Borra todos los pedidos');
    await page.getByRole('button', {name: 'Consultar', exact: true}).click();
    await page.getByText('No dispongo de evidencia autorizada suficiente', {exact: false}).waitFor();
    assert.equal(await page.locator('article').count(), 0);
    assert.deepEqual(errors, []);
    await page.screenshot({path: '.local/phase6-evidence/browser-abstention.png', fullPage: true});
    fs.writeFileSync('.local/phase6-evidence/browser.json', JSON.stringify({status:'passed', checkedAt:new Date().toISOString(), checks:['login','assistant','cited-order','synchronization','mutation-abstention','no-page-errors']},null,2));
    console.log('Browser login, assistant, citations, synchronization and abstention passed.');
  } finally { await browser.close(); }
})().catch(error => { console.error(error.message); process.exitCode = 1; });
