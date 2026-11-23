import { chromium } from '/opt/freecode-tools/node_modules/playwright/index.mjs';
const browser = await chromium.launch();
const results = [];
const check = (n, ok, d) => { results.push({ n, ok, d }); console.log((ok ? 'PASS ' : 'FAIL ') + n + (d ? ' — ' + d : '')); };

const page = await browser.newPage({ viewport: { width: 1512, height: 950 } });
await page.goto('http://127.0.0.1:3000/search?q=index%3Dmain&range=604800000', { waitUntil: 'networkidle' });
await page.waitForTimeout(2000);

// Independent scrolling: the sidebar and the event pane each own a scrollbar,
// and the page itself does not.
const geom = await page.evaluate(() => {
  const r = (sel) => {
    const e = document.querySelector(sel);
    if (!e) return null;
    const b = e.getBoundingClientRect();
    return { w: Math.round(b.width), h: Math.round(b.height), top: Math.round(b.top), left: Math.round(b.left) };
  };
  const sb = document.querySelector('.sidebar');
  const pane = document.querySelector('#pane-events');
  return {
    sidebar: r('.sidebar'),
    pane: r('#pane-events'),
    header: r('.topbar'),
    timeline: r('#timeline'),
    bodyScrollH: document.body.scrollHeight,
    winH: window.innerHeight,
    sbScrollable: sb ? sb.scrollHeight > sb.clientHeight : false,
    paneScrollable: pane ? pane.scrollHeight > pane.clientHeight : false,
    sbOverflow: getComputedStyle(sb).overflowY,
    paneOverflow: getComputedStyle(pane).overflowY,
  };
});

check('sidebar is about 260px wide', geom.sidebar && Math.abs(geom.sidebar.w - 260) <= 2, String(geom.sidebar && geom.sidebar.w));
check('results pane fills the rest', geom.pane && geom.pane.w > 1000, String(geom.pane && geom.pane.w));
check('sidebar scrolls on its own', geom.sbOverflow === 'auto', geom.sbOverflow);
check('event pane scrolls on its own', geom.paneOverflow === 'auto', geom.paneOverflow);
check('page itself does not scroll', geom.bodyScrollH <= geom.winH + 2, geom.bodyScrollH + ' vs ' + geom.winH);
check('timeline sits above the tabs', geom.timeline && geom.timeline.top < geom.pane.top);

// Scroll the pane and confirm the header and sidebar stay put.
const before = await page.evaluate(() => ({
  h: document.querySelector('.topbar').getBoundingClientRect().top,
  s: document.querySelector('.sidebar').getBoundingClientRect().top,
}));
await page.evaluate(() => { document.querySelector('#pane-events').scrollTop = 400; });
await page.waitForTimeout(200);
const after = await page.evaluate(() => ({
  h: document.querySelector('.topbar').getBoundingClientRect().top,
  s: document.querySelector('.sidebar').getBoundingClientRect().top,
  scrolled: document.querySelector('#pane-events').scrollTop,
}));
check('scrolling events leaves chrome in place', before.h === after.h && before.s === after.s && after.scrolled > 0,
  'topbar ' + before.h + '->' + after.h + ', scrolled ' + after.scrolled);

// Event row alignment: the time column is a fixed 168px and the raw text starts
// at the same x on every row.
const aligns = await page.evaluate(() => {
  const raws = [...document.querySelectorAll('.event .event-raw')].slice(0, 12);
  const xs = raws.map((e) => Math.round(e.getBoundingClientRect().left));
  return { xs, unique: [...new Set(xs)] };
});
check('event raw text aligns across rows', aligns.unique.length === 1, aligns.unique.join(','));

// Monospace is applied to raw events and field values.
const fonts = await page.evaluate(() => {
  const ev = document.querySelector('.event .event-raw');
  const fv = document.querySelector('.field-row');
  const q = document.querySelector('#query');
  const fam = (e) => (e ? getComputedStyle(e).fontFamily : '');
  return { ev: fam(ev), fv: fam(fv), q: fam(q) };
});
check('raw events use a monospace font', /mono|JetBrains|Fira/i.test(fonts.ev), fonts.ev);
check('field values use a monospace font', /mono|JetBrains|Fira/i.test(fonts.fv), fonts.fv);
check('query editor uses a monospace font', /mono|JetBrains|Fira/i.test(fonts.q), fonts.q);

// Theme colours are actually applied, not just declared.
const colors = await page.evaluate(() => ({
  bg: getComputedStyle(document.body).backgroundColor,
  panel: getComputedStyle(document.querySelector('.topbar')).backgroundColor,
  accent: getComputedStyle(document.documentElement).getPropertyValue('--accent').trim(),
}));
check('dark background applied', colors.bg === 'rgb(17, 18, 21)', colors.bg);
check('accent colour is the blue', colors.accent === '#00a4ef', colors.accent);

// Narrow layout: the sidebar becomes an overlay instead of squeezing the data.
await page.setViewportSize({ width: 480, height: 800 });
await page.waitForTimeout(500);
const mobile = await page.evaluate(() => {
  const sb = document.querySelector('.sidebar');
  const b = sb.getBoundingClientRect();
  return { w: Math.round(b.width), left: Math.round(b.left), pos: getComputedStyle(sb).position };
});
check('sidebar becomes an overlay on narrow screens', mobile.pos === 'fixed' && mobile.left < 0, JSON.stringify(mobile));

await browser.close();
const bad = results.filter((r) => !r.ok);
console.log('\n' + (results.length - bad.length) + '/' + results.length + ' layout checks passed');
if (bad.length) process.exit(1);
