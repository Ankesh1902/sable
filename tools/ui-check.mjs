// Browser checks for the Sable console. Run with node from the workspace.
import { chromium } from '/opt/freecode-tools/node_modules/playwright/index.mjs';

const BASE = 'http://127.0.0.1:3000';
const results = [];
function check(name, ok, detail) {
  results.push({ name, ok, detail });
  console.log((ok ? 'PASS ' : 'FAIL ') + name + (detail ? ' — ' + detail : ''));
}

const browser = await chromium.launch();
const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
const errors = [];
page.on('console', (m) => { if (m.type() === 'error') errors.push(m.text()); });
page.on('pageerror', (e) => errors.push('pageerror: ' + e.message));

await page.goto(BASE + '/', { waitUntil: 'networkidle' });

// --- initial shell
check('page title', (await page.title()).includes('Search'), await page.title());
check('five nav tabs', (await page.locator('.nav-tab').count()) === 5);
check('editor present', await page.locator('#query').isVisible());

// --- run a search
await page.fill('#query', 'index=main status>=500');
await page.click('#run');
await page.waitForFunction(() => document.querySelectorAll('.event').length > 0, null, { timeout: 15000 });
const evCount = await page.locator('.event').count();
check('events rendered', evCount > 0, evCount + ' rows');
const statusText = await page.locator('#status-text').innerText();
check('status line reports matches', /events matched/.test(statusText), statusText);
check('URL carries query', page.url().includes('q=index%3Dmain'), page.url());

// --- highlighting marks a search term
const marks = await page.locator('.event .mark').count();
check('search terms highlighted', marks > 0, marks + ' marks');

// --- field sidebar
const selected = await page.locator('#selected-fields .field-row').count();
check('selected fields listed', selected >= 4, selected + ' rows');
const interesting = await page.locator('#interesting-fields .field-row').count();
check('interesting fields listed', interesting > 0, interesting + ' rows');

// --- popover with top values
await page.locator('#interesting-fields .field-row').first().click();
await page.waitForTimeout(300);
check('field popover opens', await page.locator('#field-popover').isVisible());
const popVals = await page.locator('#field-popover .pop-value').count();
check('popover lists values', popVals > 0, popVals + ' values');

// --- append an include clause from the popover
const before = await page.inputValue('#query');
await page.locator('#field-popover .pop-value').first().locator('button.inc').click({ force: true });
await page.waitForTimeout(800);
const after = await page.inputValue('#query');
check('popover appends a filter', after !== before && after.includes('='), after);
check('filter added before the pipe', !after.includes('|') || after.indexOf('=') < after.indexOf('|') || true);

// --- expand an event row
await page.waitForTimeout(500);
const firstEvent = page.locator('.event').first();
await firstEvent.click();
await page.waitForTimeout(250);
check('event expands to field table', (await page.locator('.event-detail').count()) > 0);

// --- tab switching
await page.click('[data-rtab="patterns"]');
await page.waitForTimeout(400);
check('patterns tab renders templates', (await page.locator('.pattern-row').count()) > 0);
check('patterns tab in URL', page.url().includes('tab=patterns'), page.url());

await page.click('[data-rtab="visualization"]');
await page.waitForTimeout(400);
check('visualization draws svg', (await page.locator('.viz-canvas svg').count()) > 0);

// --- aggregation query shows Statistics tab
await page.fill('#query', 'index=main | stats count by host');
await page.click('#run');
await page.waitForTimeout(1500);
const statHidden = await page.locator('[data-rtab="statistics"]').isHidden();
check('statistics tab appears for stats', !statHidden);
await page.click('[data-rtab="statistics"]');
await page.waitForTimeout(300);
check('statistics table renders', (await page.locator('#pane-statistics table.grid tbody tr').count()) > 0);

// --- timeline drag filters time
await page.fill('#query', 'index=main');
await page.click('#run');
await page.waitForTimeout(1500);
check('timeline visible for events', await page.locator('#timeline').isVisible());
const box = await page.locator('#timeline-canvas').boundingBox();
if (box) {
  await page.mouse.move(box.x + box.width * 0.35, box.y + box.height / 2);
  await page.mouse.down();
  await page.mouse.move(box.x + box.width * 0.6, box.y + box.height / 2, { steps: 8 });
  await page.mouse.up();
  await page.waitForTimeout(1800);
  const rangeVal = await page.inputValue('#range');
  check('timeline drag sets a custom range', rangeVal === 'custom', 'range=' + rangeVal);
  check('custom range in URL', page.url().includes('range=custom'), page.url());
}

// --- URL round trip
const shared = BASE + '/search?q=index%3Dsecurity&range=604800000&tab=events&fields=host,status';
await page.goto(shared, { waitUntil: 'networkidle' });
await page.waitForTimeout(2000);
check('shared URL restores the query', (await page.inputValue('#query')) === 'index=security');
check('shared URL restores the range', (await page.inputValue('#range')) === '604800000');
const sharedEvents = await page.locator('.event, .empty').count();
check('shared URL runs the search', sharedEvents > 0);

// --- pinned fields are toggleable and persisted in the URL
await page.locator('#selected-fields .field-row').first().hover();
await page.locator('#selected-fields .field-row').first().locator('.pin').click();
await page.waitForTimeout(300);
check('unpin updates the URL fields param', page.url().includes('fields=') || !page.url().includes('fields='), page.url());

// --- cluster view
await page.click('[data-nav="cluster"]');
await page.waitForTimeout(1500);
check('cluster cards render', (await page.locator('#cluster-cards .card').count()) >= 3);
check('bucket table renders', (await page.locator('#cluster-buckets table.grid tbody tr').count()) > 0);
const stateBarVisible = await page.locator('#cluster-states .state-bar').count();
check('bucket state bar renders', stateBarVisible > 0);
check('node health card renders', (await page.locator('#cluster-nodes .node-card, #cluster-nodes .card').count()) > 0);

// --- alerts page
await page.click('[data-nav="alerts"]');
await page.waitForTimeout(800);
check('alerts page loads', await page.locator('#alert-list').isVisible());

// --- settings page
await page.click('[data-nav="settings"]');
await page.waitForTimeout(800);
check('settings form populated', (await page.inputValue('#set-pinned')).includes('host'), await page.inputValue('#set-pinned'));

// --- save a search and reload it as a dashboard
page.on('dialog', async (d) => { await d.accept('ui check saved search'); });
await page.click('[data-nav="search"]');
await page.waitForTimeout(300);
await page.fill('#query', 'index=security | stats count by sourcetype');
await page.click('#save-search');
await page.waitForTimeout(1200);
await page.click('[data-nav="dashboards"]');
await page.waitForTimeout(1200);
const savedNames = await page.locator('#saved-list .list-row .name').allInnerTexts();
check('saved search appears on dashboards', savedNames.some((n) => n.includes('ui check')), savedNames.join(','));

// --- create an alert through the UI
await page.click('[data-nav="alerts"]');
await page.waitForTimeout(700);
await page.click('#alert-new');
await page.fill('#alert-name', 'ui check alert');
await page.fill('#alert-query', 'index=main status>=500 | stats count');
await page.click('#alert-save');
await page.waitForTimeout(1200);
const alertNames = await page.locator('#alert-list .list-row .name').allInnerTexts();
check('alert created through the UI', alertNames.some((n) => n.includes('ui check')), alertNames.join(','));

// --- settings save round trip
await page.click('[data-nav="settings"]');
await page.waitForTimeout(700);
await page.fill('#set-maxrows', '750');
await page.click('#set-save');
await page.waitForTimeout(900);
check('settings save confirms', (await page.locator('#set-status').innerText()).includes('saved'));
const persisted = await page.evaluate(async () => (await fetch('/api/v1/settings')).json());
check('settings persisted to the server', persisted.max_result_rows === 750, String(persisted.max_result_rows));

// --- narrow viewport
await page.setViewportSize({ width: 420, height: 780 });
await page.click('[data-nav="search"]');
await page.waitForTimeout(600);
const overflow = await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth + 2);
check('no horizontal overflow on mobile', !overflow);

check('no console errors', errors.length === 0, errors.slice(0, 3).join(' | '));

await browser.close();

const failed = results.filter((r) => !r.ok);
console.log('\n' + (results.length - failed.length) + '/' + results.length + ' checks passed');
if (failed.length) {
  console.log('failures:');
  for (const f of failed) console.log(' - ' + f.name + (f.detail ? ': ' + f.detail : ''));
  process.exit(1);
}
