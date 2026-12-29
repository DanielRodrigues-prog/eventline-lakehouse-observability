const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const { resolve } = require('node:path');
const { pathToFileURL } = require('node:url');
const product = 'eventline';
const filename = process.argv[2] || 'workspace/report/dashboard.html';
const get = (page, id) => page.locator('#' + id);
async function run(){
 const browser = await chromium.launch({executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE || undefined});
 try {
  const page = await browser.newPage({viewport:{width:1440,height:900}});
  const errors = [], external = [];
  page.on('pageerror', e => errors.push(e.message));
  page.on('request', r => { if (/^https?:/.test(r.url())) external.push(r.url()); });
  await page.goto(pathToFileURL(resolve(filename)).href);
  assert.equal(await page.locator('h1').count(),1);
   assert.match(await get(page,'reconcile').innerText(),/Reconciliation passed/);
   assert.match(await get(page,'pipelineCards').innerText(),/Quarantined/);
   assert.match(await get(page,'runRows').innerText(),/skipped/i);
   const before=await get(page,'businessCards').innerText();
   const platform=await get(page,'pipelineCards').innerText();
   const channels=await get(page,'channel').locator('option').evaluateAll(options=>options.map(o=>o.value));
   assert.ok(channels.length>1);
   await get(page,'channel').selectOption(channels[1]);
   assert.notEqual(await get(page,'businessCards').innerText(),before);
   assert.equal(await get(page,'pipelineCards').innerText(),platform);
   assert.equal(await get(page,'dailyChart').locator('svg').count(),1);
   await get(page,'channel').selectOption('all');
   assert.equal(await get(page,'businessCards').innerText(),before);
   assert.match(await get(page,'incidentQueue').innerText(),/REVIEW.*04_corrections_and_faults/s);
   assert.match(await get(page,'incidentQueue').innerText(),/quarantine rate .*budget 2\.00%/i);
   assert.match(await get(page,'incidentQueue').innerText(),/invalid|missing|unknown|conflict|out_of_range/i);
   await get(page,'runFilter').selectOption('action');
   assert.equal(await get(page,'runRows').locator('tr').count(),1);
   assert.match(await get(page,'runRows').innerText(),/warning/i);
   await get(page,'runFilter').selectOption('skipped');
   assert.equal(await get(page,'runRows').locator('tr').count(),4);
   assert.doesNotMatch(await get(page,'runRows').innerText(),/warning/i);
   await get(page,'runFilter').selectOption('all');
   await page.getByLabel('Region').focus();
   assert.equal(await page.getByLabel('Region').evaluate(el=>el===document.activeElement),true);
  for (const width of [1440,768,390,360]) {
   await page.setViewportSize({width,height:844});
   const scroll=await page.evaluate(()=>({width:document.documentElement.clientWidth,scroll:document.documentElement.scrollWidth}));
   console.log(product,width,scroll);
   assert.ok(scroll.scroll<=scroll.width+1, 'Page must not cause horizontal overflow at '+width+'px');
  }
  assert.deepEqual(errors,[]);
  assert.deepEqual(external,[]);
  console.log(product+': Chromium E2E passed (render, filters, keyboard, offline, responsive)');
 } finally {await browser.close();}
}
run().catch(e=>{console.error(e);process.exitCode=1;});
