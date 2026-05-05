// Property Tax Record Scraper (Cheerio template)
// NOTE: Many assessor/tax sites require JS rendering. Use input.usePlaywright=true and convert to PlaywrightCrawler for production.
import { Actor } from 'apify';
import { CheerioCrawler, Dataset, KeyValueStore, RequestQueue } from 'crawlee';

await Actor.init();

const input = (await Actor.getInput()) ?? {};
const {
  startUrls = [{ url: 'https://www.example-county.gov/assessor/search' }],
  counties = ['Example County'],
  maxRequestsPerCrawl = 500,
  usePlaywright = false,
  minDelinquencyAmount = 1000,
  minYearsDelinquent = 1,
  includeRedeemed = false,
  dateRange = [],
  maxResultsPerPortal = 1000,
  notifyWebhook = ''
} = input;

const proxyConfiguration = await Actor.createProxyConfiguration();
const kvStore = await KeyValueStore.open();
const previousMatches = (await kvStore.getValue('previousTaxMatches')) || {};

const log = Actor.getLogger();
const dataset = Dataset;
const requestQueue = await RequestQueue.open();

const ownerAggregates = {}; // owner -> { count, totalDelinquent }
let totalMatches = 0;

function parseCurrency(text) {
  if (!text) return 0;
  const m = (text + '').match(/[\$£€]?\s*([\d,]+(?:\.\d+)?)/);
  return m ? parseFloat(m[1].replace(/,/g, '')) : 0;
}
function parseDate(text) {
  const d = Date.parse(text);
  return isNaN(d) ? null : new Date(d).toISOString();
}
function yearsSince(dateText) {
  const d = Date.parse(dateText);
  if (isNaN(d)) return 0;
  const years = (Date.now() - d) / (1000 * 60 * 60 * 24 * 365);
  return Math.floor(years);
}
function snippet(t, l=200){ return (t || '').replace(/\s+/g,' ').trim().slice(0,l); }

const crawler = new CheerioCrawler({
  proxyConfiguration,
  maxRequestsPerCrawl,
  requestHandlerTimeoutSecs: 120,
  async requestHandler({ request, $, enqueueLinks, log }) {
    log.info('Processing', { url: request.url });

    // Heuristics: many county portals present table rows for delinquencies or tax sale notices.
    // Generic selectors below — adapt per portal. For production implement per-jurisdiction parsers.
    const rows = $('table tr, .result, .notice, .record').toArray();
    if (!rows.length) {
      // Try enqueueing candidate detail links
      await enqueueLinks({ selector: 'a[href*="parcel"], a[href*="tax"], a[href*="notice"], a[href*="delinquent"]' });
    }

    for (const el of rows.slice(0, maxResultsPerPortal)) {
      try {
        const $el = $(el);
        const address = snippet($el.find('.address, .prop-address, td.address').text()) || snippet($el.text());
        const owner = snippet($el.find('.owner, .prop-owner, td.owner').text()) || 'Unknown';
        const parcelId = snippet($el.find('.parcel, .pin, td.parcel').text()) || null;
        const amountText = $el.find('.delinquent, .amount, td.amount').text() || $el.text();
        const delinquentAmount = parseCurrency(amountText);
        const lastPaymentText = $el.find('.last-paid, .payment-date').text();
        const lastPaymentDate = parseDate(lastPaymentText);
        const lienType = $el.find('.lien, .type, td.type').text().trim() || null;
        const publishedText = $el.find('.published, .date, td.date').text() || '';
        const publishedDate = parseDate(publishedText);
        const status = $el.find('.status, td.status').text().trim() || 'N/A';

        // Basic filters
        if (!parcelId && !address) continue;
        if (delinquentAmount < minDelinquencyAmount) continue;
        if (!includeRedeemed && /redeem|redeemed|paid/i.test(status)) continue;
        if (dateRange && dateRange.length === 2 && publishedDate) {
          const start = Date.parse(dateRange[0]); const end = Date.parse(dateRange[1]);
          const pd = Date.parse(publishedDate);
          if (isNaN(pd) || pd < start || pd > end) continue;
        }
        const yearsDelinquent = lastPaymentDate ? yearsSince(lastPaymentDate) : 0;
        if (yearsDelinquent < minYearsDelinquent) continue;

        // Jurisdiction tag from request userData or input counties
        const jurisdiction = request.userData?.jurisdiction || (counties.length ? counties[0] : 'Unknown');

        const item = {
          parcelId,
          address,
          owner,
          jurisdiction,
          delinquentAmount,
          yearsDelinquent,
          taxYear: $el.find('.tax-year, td.year').text().trim() || null,
          lastPaymentDate,
          lienType,
          status,
          sourceUrl: request.url,
          snippet: snippet($el.find('.description, p').text() || $el.text(), 400)
        };

        // Save
        await Dataset.pushData(item);
        totalMatches++;

        // Owner aggregates
        const normalizedOwner = owner.toLowerCase();
        if (!ownerAggregates[normalizedOwner]) ownerAggregates[normalizedOwner] = { owner, propertiesCount: 0, totalDelinquent: 0 };
        ownerAggregates[normalizedOwner].propertiesCount += 1;
        ownerAggregates[normalizedOwner].totalDelinquent += delinquentAmount;

        // persist to KV for diffs across runs
        const key = `${jurisdiction}||${parcelId || address}`.slice(0,255);
        previousMatches[key] = { ...item, detectedAt: new Date().toISOString() };

      } catch (err) {
        log.warning('Row parse failed', { url: request.url, error: err.message });
      }
    }
  },
  errorHandler: async ({ request, error, log }) => {
    log.warning('Request failed', { url: request.url, error: error.message });
  }
});

// Enqueue start URLs (allow user to set userData.jurisdiction)
for (const s of startUrls) {
  const req = typeof s === 'string' ? { url: s, userData: { jurisdiction: counties[0] } } : s;
  await requestQueue.addRequest(req);
}
await crawler.run();

// After crawl: push overview + owner aggregates
await Dataset.pushData({
  scanUrl: startUrls && startUrls.length ? (typeof startUrls[0] === 'string' ? startUrls[0] : startUrls[0].url) : 'N/A',
  jurisdiction: counties.join('; '),
  distressedFound: totalMatches,
  scanDate: new Date().toISOString()
});

for (const [k, s] of Object.entries(ownerAggregates)) {
  await Dataset.pushData({
    owner: s.owner,
    propertiesCount: s.propertiesCount,
    totalDelinquent: `$${Math.round(s.totalDelinquent).toLocaleString()}`
  });
}

// Save previousMatches to KV for next-run diffing
await kvStore.setValue('previousTaxMatches', previousMatches);

// Optionally POST new summary to user webhook
if (notifyWebhook) {
  try {
    const payload = { jurisdiction: counties[0], matches: totalMatches, timestamp: new Date().toISOString() };
    // lightweight POST (no retries here)
    const fetch = (await import('node-fetch')).default;
    await fetch(notifyWebhook, { method: 'POST', body: JSON.stringify(payload), headers: { 'Content-Type': 'application/json' } });
    log.info('Webhook notified', { webhook: notifyWebhook });
  } catch (err) {
    log.warning('Webhook notify failed', { error: err.message });
  }
}

log.info('Property tax record scraping completed', { totalMatches });

await Actor.exit();