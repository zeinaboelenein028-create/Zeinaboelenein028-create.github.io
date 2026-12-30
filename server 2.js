import http from 'node:http';
import fs from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';
import {fileURLToPath} from 'node:url';

const root = path.dirname(fileURLToPath(import.meta.url));
const E = process.env;
const PORT = +E.PORT || 3000, MODEL = E.MODEL || 'claude-sonnet-5-5';
const DELAY_H = +E.DELAY_HOURS || 6, EVERY = (+E.REFRESH_MIN || 30) * 6e4, MAXN = +E.MAX_NEW_PER_RUN || 60;
const FEEDS = (E.RSS_FEEDS || 'https://feeds.bbci.co.uk/news/world/rss.xml,https://www.aljazeera.com/xml/rss/all.xml,https://news.un.org/feed/subscribe/en/news/all/rss.xml,https://www.theguardian.com/world/rss,https://feeds.npr.org/1004/rss.xml,https://www.france24.com/en/rss,https://feeds.skynews.com/feeds/rss/world.xml').split(',').map(s => s.trim()).filter(Boolean);
const CATS = {bomb: 1, clash: 1, sec: 1, hum: 1, pol: 1, eco: 1, dis: 1, hlt: 1, gen: 1};
const REL = /air ?strike|bomb|shell(ing|ed)|missile|drone|attack|clash|fighting|offensive|ceasefire|killed|displac|humanitarian|refugee|famine|militia|rebel|troops/i;
const DBF = path.join(root, 'data', 'db.json');
const iso = () => new Date().toISOString();
const sleep = ms => new Promise(r => setTimeout(r, ms));
let db = {events: [], seen: {}, geo: {}, briefs: {}, status: {lastSync: null, lastRun: null, lastError: null, sources: {}}};
const load = async () => { try { db = {...db, ...JSON.parse(await fs.readFile(DBF, 'utf8'))}; } catch {} };
const save = async () => { await fs.mkdir(path.dirname(DBF), {recursive: true}); await fs.writeFile(DBF, JSON.stringify(db)); };
const get = async (u, ms = 10000) => {
  const r = await fetch(u, {signal: AbortSignal.timeout(ms), headers: {'User-Agent': 'WARWATCH/1.0 (news monitoring)'}});
  if (!r.ok) throw new Error(`${u} -> HTTP ${r.status}`);
  return r;
};

// ---------- Claude (server-side only) ----------
async function llm(system, user, max = 500) {
  if (!E.ANTHROPIC_API_KEY) throw new Error('ANTHROPIC_API_KEY is not set');
  const r = await fetch('https://api.anthropic.com/v1/messages', {
    method: 'POST', signal: AbortSignal.timeout(60000),
    headers: {'content-type': 'application/json', 'x-api-key': E.ANTHROPIC_API_KEY, 'anthropic-version': '2023-06-01'},
    body: JSON.stringify({model: MODEL, max_tokens: max, system, messages: [{role: 'user', content: user}]})
  });
  const j = await r.json();
  if (!r.ok) throw new Error(j.error?.message || 'Anthropic HTTP ' + r.status);
  return j.content.filter(b => b.type === 'text').map(b => b.text).join('');
}

// ---------- Source modules: add a new key here to add a source ----------
const strip = s => (s || '').replace(/<!\[CDATA\[|\]\]>/g, '').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/<[^>]+>/g, ' ').replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/&#39;|&apos;/g, "'").replace(/\s+/g, ' ').trim();
const tag = (x, t) => strip((x.match(new RegExp(`<${t}[^>]*>([\\s\\S]*?)</${t}>`)) || [])[1]);
const mark = (k, ok, error) => { db.status.sources[k] = {ok, error: error || null, at: iso()}; };
const SOURCES = {
  async rss() {
    const out = [];
    for (const f of FEEDS) {
      try {
        const x = await (await get(f)).text();
        const pub = new URL(f).hostname.replace(/^(www|feeds)\./, '');
        for (const it of x.split(/<item[ >]/).slice(1)) {
          const d = new Date(tag(it, 'pubDate'));
          out.push({title: tag(it, 'title'), url: tag(it, 'link'), publisher: pub, published: isNaN(d) ? null : d.toISOString(), text: tag(it, 'description')});
        }
        mark(f, true);
      } catch (e) { mark(f, false, e.message); }
    }
    return out;
  },
  async gdelt() {
    const q = encodeURIComponent('(airstrike OR bombing OR shelling OR "armed clashes" OR offensive) sourcelang:english');
    try {
      const j = await (await get(`https://api.gdeltproject.org/api/v2/doc/doc?query=${q}&mode=ArtList&format=json&maxrecords=50&timespan=24h`, 20000)).json();
      mark('gdelt', true);
      return (j.articles || []).map(a => ({title: a.title, url: a.url, publisher: a.domain, text: '',
        published: a.seendate.replace(/(\d{4})(\d\d)(\d\d)T(\d\d)(\d\d)(\d\d)Z/, '$1-$2-$3T$4:$5:$6Z')}));
    } catch (e) { mark('gdelt', false, e.message); return []; }
  }
  // reliefweb: add once you have an approved appname (https://apidoc.reliefweb.int)
};

async function meta(u) {
  try {
    const h = await (await get(u, 8000)).text();
    const m = h.match(/<meta[^>]+(?:property=["']og:description["']|name=["']description["'])[^>]+content=["']([^"']+)/i);
    return strip(m?.[1]);
  } catch { return ''; }
}
async function geocode(place, country) {
  const k = (place ? place + ', ' : '') + country;
  if (db.geo[k]) return db.geo[k];
  await sleep(1100); // Nominatim usage policy: max 1 req/s
  try {
    const j = await (await get('https://nominatim.openstreetmap.org/search?format=json&limit=1&q=' + encodeURIComponent(k))).json();
    if (j[0]) return (db.geo[k] = {lat: +(+j[0].lat).toFixed(1), lon: +(+j[0].lon).toFixed(1), precision: place ? 'area (~10 km)' : 'country-level'});
  } catch {}
  return null;
}

const SYS_X = `You classify ONE news item using ONLY the text provided. Never add facts that are not in the text. Reply with JSON only:
{"relevant":boolean,"category":"bomb|clash|sec|hum|pol|eco|dis|hlt|gen","country":"English country name","place":"city/province named in the text, or null","summary":"1-2 plain sentences on what was reported, attributed to the publisher; use 'reportedly' or 'claimed' wherever the text does not state it as established fact; for armed conflict give no troop positions, targeting or operational detail","status":"reported|claimed|official"}
category: bomb = airstrikes, bombings, shelling, missile or drone strikes; clash = ground fighting; sec = other security or military activity; hum = humanitarian or displacement caused by conflict; pol = politics and government; eco = economy and business; dis = natural disasters and weather; hlt = health; gen = any other news. Set relevant=false only if no country can be identified or the text is too thin to say what happened.`;

const jac = (a, b) => { const A = new Set(a), B = new Set(b); let n = 0; A.forEach(x => B.has(x) && n++); return n / (A.size + B.size - n || 1); };
function addEvent(a, j, g) {
  const src = {publisher: a.publisher, url: a.url, title: a.title, published: a.published};
  const t = [...new Set(a.title.toLowerCase().match(/\w{4,}/g) || [])];
  const dup = db.events.find(e => e.country === j.country && e.category === j.category && Math.abs(new Date(e.published) - new Date(a.published)) < 48 * 36e5 && jac(e._t, t) >= .35);
  if (dup) { // same development reported elsewhere: group, don't duplicate
    if (!dup.sources.some(s => s.url === a.url)) dup.sources.push(src);
    dup.verification = new Set(dup.sources.map(s => s.publisher)).size > 1 ? 'reported by multiple publishers' : 'single source';
    return;
  }
  db.events.push({kind: WAR.has(j.category) ? 'war' : 'news', region: regionOf(j.country), id: crypto.createHash('sha1').update(a.url).digest('hex').slice(0, 10), title: a.title, category: j.category, country: j.country, place: j.place || null,
    lat: g.lat, lon: g.lon, precision: g.precision, published: a.published, summary: j.summary, status: j.status || 'reported', verification: 'single source',
    sources: [src], generatedAt: iso(), _t: t});
}


// ---------- FREE MODE (no API key): rules-based analysis, publisher's own words ----------
const WAR = new Set(['bomb', 'clash', 'sec', 'hum']);
const REG = Object.fromEntries(Object.entries({
  'Middle East': 'Palestine,Israel,Lebanon,Syria,Iraq,Iran,Yemen,Jordan,Saudi Arabia,United Arab Emirates,Qatar,Kuwait,Bahrain,Oman,Turkey,Egypt',
  Africa: 'Algeria,Angola,Benin,Botswana,Burkina Faso,Burundi,Cameroon,Chad,DR Congo,Ethiopia,Eritrea,Ghana,Guinea,Ivory Coast,Kenya,Libya,Madagascar,Malawi,Mali,Mauritania,Morocco,Mozambique,Namibia,Niger,Nigeria,Rwanda,Senegal,Sierra Leone,Somalia,South Africa,South Sudan,Sudan,Tanzania,Tunisia,Uganda,Zambia,Zimbabwe,Sahel',
  Europe: 'Albania,Armenia,Austria,Azerbaijan,Belarus,Belgium,Bosnia,Bulgaria,Croatia,Cyprus,Czech Republic,Denmark,Estonia,Finland,France,Georgia,Germany,Greece,Hungary,Iceland,Ireland,Italy,Kosovo,Latvia,Lithuania,Moldova,Netherlands,Norway,Poland,Portugal,Romania,Russia,Serbia,Slovakia,Slovenia,Spain,Sweden,Switzerland,Ukraine,United Kingdom',
  Asia: 'Afghanistan,Bangladesh,Cambodia,China,Hong Kong,India,Indonesia,Japan,Kazakhstan,Laos,Malaysia,Mongolia,Myanmar,Nepal,North Korea,Pakistan,Philippines,Singapore,South Korea,Sri Lanka,Taiwan,Thailand,Uzbekistan,Vietnam',
  Americas: 'Argentina,Bolivia,Brazil,Canada,Chile,Colombia,Costa Rica,Cuba,Ecuador,El Salvador,Guatemala,Haiti,Honduras,Jamaica,Mexico,Nicaragua,Panama,Paraguay,Peru,United States,Uruguay,Venezuela',
  Oceania: 'Australia,Fiji,New Zealand,Papua New Guinea'}).map(([k, v]) => [k, v.split(',')]));
const regionOf = c => Object.keys(REG).find(r => REG[r].includes(c)) || 'Other';
// pattern|country|place  (specific places, people and demonyms that point to a country)
const ALIAS = `gaza|Palestine|Gaza
west bank|Palestine|West Bank
rafah|Palestine|Rafah
hamas|Palestine|Gaza
palestinian|Palestine|
israeli|Israel|
netanyahu|Israel|
tel aviv|Israel|Tel Aviv
jerusalem|Israel|Jerusalem
hezbollah|Lebanon|
beirut|Lebanon|Beirut
lebanese|Lebanon|
tehran|Iran|Tehran
iranian|Iran|
damascus|Syria|Damascus
idlib|Syria|Idlib
aleppo|Syria|Aleppo
syrian|Syria|
baghdad|Iraq|Baghdad
houthis?|Yemen|
yemeni|Yemen|
sanaa|Yemen|Sanaa
hodeidah|Yemen|Hodeidah
khartoum|Sudan|Khartoum
darfur|Sudan|Darfur
el fasher|Sudan|El Fasher
mogadishu|Somalia|Mogadishu
goma|DR Congo|Goma
kinshasa|DR Congo|Kinshasa
(democratic republic of (the )?)?congo|DR Congo|
kabul|Afghanistan|Kabul
taliban|Afghanistan|
tripoli|Libya|Tripoli
cairo|Egypt|Cairo
egyptian|Egypt|
kyiv|Ukraine|Kyiv
kharkiv|Ukraine|Kharkiv
odesa|Ukraine|Odesa
donetsk|Ukraine|Donetsk
zaporizhzhia|Ukraine|Zaporizhzhia
kherson|Ukraine|Kherson
ukrainian|Ukraine|
zelensky|Ukraine|
kremlin|Russia|Moscow
moscow|Russia|Moscow
belgorod|Russia|Belgorod
putin|Russia|
russian|Russia|
port-au-prince|Haiti|Port-au-Prince
u\.s\.|United States|
white house|United States|Washington
washington|United States|Washington
pentagon|United States|Washington
american|United States|
trump|United States|
britain|United Kingdom|
british|United Kingdom|
london|United Kingdom|London
downing street|United Kingdom|London
england|United Kingdom|
paris|France|Paris
french|France|
berlin|Germany|Berlin
german|Germany|
beijing|China|Beijing
chinese|China|
new delhi|India|New Delhi
indian|India|
tokyo|Japan|Tokyo
japanese|Japan|
seoul|South Korea|Seoul
pyongyang|North Korea|Pyongyang
ankara|Turkey|Ankara
turkish|Turkey|
riyadh|Saudi Arabia|Riyadh
saudi|Saudi Arabia|
dubai|United Arab Emirates|Dubai
abu dhabi|United Arab Emirates|Abu Dhabi
\buae\b|United Arab Emirates|
islamabad|Pakistan|Islamabad
pakistani|Pakistan|
dhaka|Bangladesh|Dhaka
nairobi|Kenya|Nairobi
kenyan|Kenya|
addis ababa|Ethiopia|Addis Ababa
ethiopian|Ethiopia|
abuja|Nigeria|Abuja
lagos|Nigeria|Lagos
nigerian|Nigeria|
south african|South Africa|
caracas|Venezuela|Caracas
venezuelan|Venezuela|
brazilian|Brazil|
mexican|Mexico|
canadian|Canada|
ottawa|Canada|Ottawa
australian|Australia|
canberra|Australia|Canberra
warsaw|Poland|Warsaw
polish|Poland|
rome|Italy|Rome
italian|Italy|
madrid|Spain|Madrid
spanish|Spain|
brussels|Belgium|Brussels
greek|Greece|
athens|Greece|Athens
ivory coast|Ivory Coast|
c[oô]te d.ivoire|Ivory Coast|
czech|Czech Republic|
bosnian?|Bosnia|
uk|United Kingdom|`.split('\n').map(l => l.split('|'));
const MATCH = [...ALIAS.map(([p, c, pl]) => [new RegExp(p === 'uk' ? '\\bUK\\b' : /^[a-z .-]+$/.test(p) ? '\\b' + p + '\\b' : p.startsWith('\\') || p.includes('(') || p.includes('?') ? '\\b' + p + '\\b' : p, p === 'uk' ? '' : 'i'), c, pl || null]),
  ...Object.values(REG).flat().map(c => [new RegExp('\\b' + c.replace(/^DR /, '').replace(/ /g, '\\s') + '\\b', 'i'), c, null])];
function detect(t) {
  let best = null;
  for (const [re, c, p] of MATCH) { const m = re.exec(t); const w = p ? 1 : 0; if (m && (!best || w > best.w || (w === best.w && (m.index < best.i || (m.index === best.i && m[0].length > best.l))))) best = {w, i: m.index, l: m[0].length, country: c, place: p}; }
  return best && {country: best.country, place: best.place};
}
function freeAnalyse(a, text) {
  const loc = detect(a.title) || detect(a.title + ' ' + text); if (!loc) return null;
  const t = a.title + ' ' + text;
  let category = 'gen';
  if (/air ?strikes?|bomb(s|ing|ed)?\b|shell(ing|ed)|missile|drone strike|rocket|artillery/i.test(t)) category = 'bomb';
  else if (/\bclash(es|ed)?\b|fighting|offensive|militia|\brebels?\b|gunmen|ambush|insurgen|\bwar\b|troops/i.test(t)) category = 'clash';
  else if (/earthquake|flood|hurricane|typhoon|cyclone|wildfire|storm|tsunami|volcan|landslide|heatwave|drought|disaster|blizzard/i.test(t)) category = 'dis';
  else if (/virus|outbreak|disease|vaccine|health|hospital|cholera|measles|covid|epidemic|pandemic|cancer|\bWHO\b/i.test(t)) category = 'hlt';
  else if (/displaced|refugees?|famine|humanitarian|evacuat/i.test(t)) category = 'hum';
  else if (/ceasefire|military|\barmy\b|armed forces|security forces|navy|air force/i.test(t)) category = 'sec';
  else if (/econom|inflation|market|stocks?|trade|tariff|\bbank|oil price|currency|\bgdp\b|budget|unemploy|business|company|prices?|shares/i.test(t)) category = 'eco';
  else if (/election|\bvote|president|prime minister|parliament|government|minister|court|\blaw\b|sanction|protest|summit|talks|policy|treaty|senate|congress|opposition|coalition|diplomat|police|arrest/i.test(t)) category = 'pol';
  const claimed = /claim|allege|said to|reportedly|accus/i.test(t);
  const body = text && text.length > 40 ? ' ' + text.split(/(?<=[.!?])\s/).slice(0, 2).join(' ').slice(0, 300) : '';
  return {relevant: true, category, country: loc.country, place: loc.place,
    summary: `${a.publisher} reported: ${a.title.replace(/[.!?\s]+$/, '')}.${body}`, status: claimed ? 'claimed' : 'reported'};
}
function freeBrief(ev, kind) {
  const lines = ev.slice(0, 8).map(e => `${e.published.slice(0, 10)}, ${e.country}${e.place ? ' (' + e.place + ')' : ''}: ${e.title} (${[...new Set(e.sources.map(s => s.publisher))].join(', ')}).`);
  return `Recent ${kind === 'news' ? 'news' : 'conflict'} headlines from monitored publishers (no AI summarising in free mode): ` + lines.join(' ') + ' Reports may be incomplete or disputed, and the situation may change.';
}

let running = false;
async function ingest() {
  if (running) return; running = true; db.status.lastRun = iso();
  try {
    db.status.lastError = null;
    const all = []; for (const k in SOURCES) all.push(...await SOURCES[k]());
    const fresh = all.filter(a => a.url && a.title && a.published && !db.seen[a.url])
      .sort((a, b) => b.published.localeCompare(a.published)).slice(0, MAXN);
    for (const a of fresh) {
      try {
        const text = a.text || await meta(a.url);
        if (text.length >= 40 || a.title.length >= 30) {
          let j;
          if (E.ANTHROPIC_API_KEY) {
            const raw = await llm(SYS_X, `Publisher: ${a.publisher}\nPublished: ${a.published}\nHeadline: ${a.title}\nText: ${text.slice(0, 1500)}`, 400);
            j = JSON.parse(raw.match(/\{[\s\S]*\}/)[0]);
          } else j = freeAnalyse(a, text) || {relevant: false};
          if (j.relevant && CATS[j.category] && j.country && j.summary) {
            const g = (j.place && await geocode(j.place, j.country)) || await geocode(null, j.country);
            if (g) addEvent(a, j, g);
          }
        }
        db.seen[a.url] = 1;
      } catch (e) { db.status.lastError = e.message; }
    }
    db.events = db.events.filter(e => Date.now() - new Date(e.published) < 120 * 864e5);
    db.status.lastSync = iso(); await save();
  } catch (e) { db.status.lastError = e.message; } finally { running = false; }
}

const visible = (days = 90) => db.events.map(e => ({...e, kind: e.kind || (WAR.has(e.category) ? 'war' : 'news'), region: e.region || regionOf(e.country)})).filter(e => {
  const age = Date.now() - new Date(e.published);
  return age >= (e.kind === 'war' ? DELAY_H : 0) * 36e5 && age <= days * 864e5; // delayed reporting for conflict events only
});
async function makeBrief(kind = 'war') {
  const cut = Date.now() - 48 * 36e5;
  const ev = visible(2).filter(e => e.kind === kind && new Date(e.published) > cut).sort((a, b) => b.sources.length - a.sources.length || b.published.localeCompare(a.published)).slice(0, 20);
  if (!ev.length) throw new Error('No analysed articles from the last 48 hours are available yet. Check /api/status for source errors.');
  const items = ev.map((e, i) => `[${i + 1}] ${e.published.slice(0, 10)} | ${e.country}${e.place ? ' (' + e.place + ')' : ''} | ${e.category} | ${e.status} | ${e.verification} | ${e.summary} | publishers: ${e.sources.map(s => s.publisher).join(', ')}`).join('\n');
  const text = !E.ANTHROPIC_API_KEY ? freeBrief(ev, kind) : await llm(`You write the daily ${kind === 'news' ? 'world news' : 'conflict situation'} paragraph for a monitoring platform. Use ONLY the numbered items. Write ONE paragraph of 100-150 words, no headings or lists. Prioritise the most significant developments, merge items about the same event, include dates and locations, name publishers, separate confirmed developments from claims and allegations, mention disagreements or uncertainty, include humanitarian developments if present, and close by noting the situation may change. Never add facts that are not in the items.`, items, 500);
  db.briefs[kind] = {text: text.trim(), generatedAt: iso(), itemsUsed: ev.length, sources: ev.flatMap(e => e.sources.map(s => ({...s, country: e.country})))};
  await save();
  return db.briefs[kind];
}

// ---------- GitHub build: collect once, write static files ----------
await load();
await ingest();
const out = path.join(root, 'site', 'data');
await fs.mkdir(out, {recursive: true});
const put = (n, o) => fs.writeFile(path.join(out, n), JSON.stringify(o));
for (const k of ['war', 'news']) { const b = await makeBrief(k).catch(() => null); if (b) await put(`brief-${k}.json`, b); }
const ev = visible(30).map(({_t, ...e}) => ({...e, summary: strip(e.summary), title: strip(e.title)}));
await put('events.json', {events: ev, count: ev.length});
await put('config.json', {delayHours: DELAY_H, style: 'https://demotiles.maplibre.org/style.json', terrain: null});
await put('status.json', {...db.status, eventCount: db.events.length, llmConfigured: false,
  latestArticle: db.events.map(e => e.published).sort().pop() || null, lastDbUpdate: db.events.map(e => e.generatedAt).sort().pop() || null});
await fs.copyFile(path.join(root, 'index.html'), path.join(root, 'site', 'index.html'));
console.log('Built', ev.length, 'events');
