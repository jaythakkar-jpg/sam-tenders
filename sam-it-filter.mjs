// Runs on GitHub Actions once a day (see .github/workflows/sam-daily.yml).
// Downloads SAM.gov's free daily file of ALL federal contract opportunities (about 200 MB, no API key),
// keeps only OPEN IT / consulting / staffing notices, and writes a small JSON file for n8n to read.
//
// Usage:  node sam-it-filter.mjs [input.csv or URL] [output.json]
import fs from 'node:fs';
import { Readable } from 'node:stream';

const SAM_FILE = 'https://sam.gov/api/prod/fileextractservices/v1/api/download/Contract%20Opportunities/datagov/ContractOpportunitiesFullCSV.csv?privacy=Public';
const input = process.argv[2] || SAM_FILE;
const output = process.argv[3] || 'sam-it-open.json';

// ---- what to keep (wide on purpose: n8n narrows it again with its own Settings) ----
const NAICS_PREFIXES = [
  '5415',   // computer systems design, programming, IT services
  '5182',   // data processing, hosting
  '5191',   // web search portals / other information services
  '5132',   // software publishers
  '5416',   // management, scientific & technical consulting
  '5417',   // research & development (incl. AI R&D)
  '5613',   // staffing / employment services
  '6114',   // IT training
];
const PSC_PREFIXES = ['D', 'R4', 'R7', 'U012'];  // D = IT services, R4/R7 = professional & management support, U012 = IT training
const TYPES = ['Solicitation', 'Combined Synopsis/Solicitation', 'Presolicitation', 'Sources Sought'];
const DESC_MAX = 3000;   // characters of description kept per notice

// ---- CSV reader (handles quotes, "" and line breaks inside fields) ----
async function* csvRows(textChunks) {
  let row = [], field = '', inQuotes = false, pendingQuote = false;
  for await (const chunk of textChunks) {
    for (let i = 0; i < chunk.length; i++) {
      const c = chunk[i];
      if (pendingQuote) {                       // last char was a quote inside a quoted field
        pendingQuote = false;
        if (c === '"') { field += '"'; continue; }   // "" = escaped quote
        inQuotes = false;                       // it was the closing quote
      }
      if (inQuotes) {
        if (c === '"') pendingQuote = true; else field += c;
        continue;
      }
      if (c === '"') inQuotes = true;
      else if (c === ',') { row.push(field); field = ''; }
      else if (c === '\n') { row.push(field); field = ''; yield row; row = []; }
      else if (c !== '\r') field += c;
    }
  }
  if (pendingQuote) inQuotes = false;
  if (field !== '' || row.length) { row.push(field); yield row; }
}

async function* decode(byteStream) {
  const dec = new TextDecoder('windows-1252');   // SAM's file is Windows-1252, not UTF-8
  for await (const b of byteStream) yield dec.decode(b, { stream: true });
  yield dec.decode();
}

async function openInput(src) {
  if (/^https?:/.test(src)) {
    const res = await fetch(src, { redirect: 'follow' });
    if (!res.ok) throw new Error(`Download failed: HTTP ${res.status}`);
    return { stream: Readable.fromWeb(res.body), lastModified: res.headers.get('last-modified') || '' };
  }
  return { stream: fs.createReadStream(src), lastModified: fs.statSync(src).mtime.toUTCString() };
}

const stripHtml = s => String(s || '')
  .replace(/<style[\s\S]*?<\/style>/gi, ' ')
  .replace(/<[^>]+>/g, ' ')
  .replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>')
  .replace(/&quot;/g, '"').replace(/&#39;/g, "'")
  .replace(/\s+/g, ' ')
  .trim();

// SAM dates look like "2027-01-15T14:00:00-05:00" or "2027-01-15 14:00:00" (no zone = Eastern).
function toIso(raw) {
  const s = String(raw || '').trim();
  if (!s) return '';
  if (/[zZ]|[+-]\d{2}:?\d{2}$/.test(s)) return s.replace(' ', 'T');
  return s.replace(' ', 'T') + '-05:00';
}

// ---- main ----
const { stream, lastModified } = await openInput(input);
const now = Date.now();
let header = null, total = 0;
const keep = [];
const ix = {};

for await (const r of csvRows(decode(stream))) {
  if (!header) { header = r; header.forEach((h, i) => { ix[h] = i; }); continue; }
  total++;
  const g = name => (r[ix[name]] ?? '').trim();

  if (g('Active') !== 'Yes') continue;
  if (!TYPES.includes(g('Type'))) continue;
  const naics = g('NaicsCode'), psc = g('ClassificationCode').toUpperCase();
  const isIT = NAICS_PREFIXES.some(p => naics.startsWith(p)) || PSC_PREFIXES.some(p => psc.startsWith(p));
  if (!isIT) continue;
  const deadline = toIso(g('ResponseDeadLine'));
  if (deadline && new Date(deadline).getTime() < now) continue;          // closed
  if (!deadline) {                                                         // no deadline: keep only if posted in last 60 days
    const posted = new Date(toIso(g('PostedDate'))).getTime();
    if (!(posted > now - 60 * 86400000)) continue;
  }

  const contacts = [];
  if (g('PrimaryContactFullname') || g('PrimaryContactEmail'))
    contacts.push({ type: 'primary', fullName: g('PrimaryContactFullname'), email: g('PrimaryContactEmail'), phone: g('PrimaryContactPhone') });
  if (g('SecondaryContactFullname') || g('SecondaryContactEmail'))
    contacts.push({ type: 'secondary', fullName: g('SecondaryContactFullname'), email: g('SecondaryContactEmail'), phone: g('SecondaryContactPhone') });

  // Same field names as the SAM.gov API, so the n8n node reads both the same way.
  keep.push({
    noticeId: g('NoticeId'),
    title: g('Title'),
    solicitationNumber: g('Sol#'),
    fullParentPathName: [g('Department/Ind.Agency'), g('Sub-Tier'), g('Office')].filter(Boolean).join('.'),
    postedDate: toIso(g('PostedDate')),
    type: g('Type'),
    typeOfSetAsideDescription: g('SetASide'),
    responseDeadLine: deadline,
    naicsCode: naics,
    classificationCode: psc,
    active: 'Yes',
    placeOfPerformance: { city: { name: g('PopCity') }, state: { code: g('PopState') }, zip: g('PopZip') },
    officeAddress: { city: g('City'), state: g('State') },
    pointOfContact: contacts,
    uiLink: g('Link') || `https://sam.gov/opp/${g('NoticeId')}/view`,
    additionalInfoLink: g('AdditionalInfoLink'),
    description: stripHtml(g('Description')).slice(0, DESC_MAX),
  });
}

keep.sort((a, b) => String(b.postedDate).localeCompare(String(a.postedDate)));   // newest first
const out = {
  updated: new Date().toISOString(),
  samFileDate: lastModified,
  totalNoticesInFile: total,
  count: keep.length,
  opportunities: keep,
};
fs.writeFileSync(output, JSON.stringify(out));
console.log(`Read ${total} notices, kept ${keep.length} open IT notices -> ${output} (${(fs.statSync(output).size / 1e6).toFixed(1)} MB)`);
if (total < 1000) { console.error('Too few notices read - the SAM file may be broken.'); process.exit(1); }
