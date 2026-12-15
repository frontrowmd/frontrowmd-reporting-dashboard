// ============================================================================
// FrontrowMD Dashboard API — Cloudflare Worker (v3)
// ============================================================================
// Matches FrontrowMD-Metrics-Reference-Guide.md as source of truth.
// POST /api/data — returns structured JSON for all dashboard sections.
// ============================================================================

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const DASH_CHANNELS = ['meta', 'clinician', 'linkedin', 'google', 'reddit', 'chatgpt', 'tiktok'];

// "Clinician" is not a separate ad platform — it's the Meta campaigns whose name
// contains "Clinician Targeting", split out into their own channel. Those rows
// are removed from Meta entirely (spend, stats, budget) so nothing is counted
// twice.
// Clinician campaigns whose names DON'T say "Clinician Targeting" are listed here
// by exact name (case- and whitespace-insensitive). Exact rather than a keyword
// like /dermatolog/ so a future BRAND campaign that mentions a specialty can't be
// silently pulled out of Meta. Add the next one here.
//   * "S01 - TOF - Dermatologists - CAPI" — added 2026-11-06; its ad set
//     optimizes for the raw pixel event "Clinician -- Dermatologist".
// Changing this list (or the regex) re-homes campaigns, so bump AZ_DATA_VER as
// well as API_CACHE_VER: the ad tables read their own KV payload, which serves
// last-good while it rebuilds. Bumping only API_CACHE_VER on 2026-11-06 left
// the Brand ad tables showing this campaign under Meta until the cron rebuilt.
const CLINICIAN_CAMPAIGN_NAMES = new Set([
  's01 - tof - dermatologists - capi',
]);
function isClinicianCampaign(campaignName) {
  const n = resolveUtmCampaign(campaignName);
  return /clinician\s*targeting/i.test(n)
    || CLINICIAN_CAMPAIGN_NAMES.has(n.trim().replace(/\s+/g, ' ').toLowerCase());
}
// Channels deliberately EXCLUDED from every roll-up KPI (total ad spend, CPD,
// CPQD, CAC, ROAS, budget pacing) on both dashboards. They still render as their
// own row in Channel Performance and get their own ad-table tabs — they just
// don't move the headline numbers.
// Windsor's connectors for these channels expose NO conversion metric at all —
// not a zero, an absent field (verified 2026-08-17: requesting `conversions` on
// openai_ads returns "Unexpected field(s)"). Reporting 0 would assert something
// false, so the client renders these as "—" instead.
const CHANNELS_NO_CONV = new Set(['reddit', 'chatgpt']);

// Stopgap while Windsor request 70111764 is open: conversions read by hand from
// the ad platform's own reporting for the channels above. Update `asOf` and the
// range whenever the figures are re-read — the UI shows both, so a stale entry is
// visible rather than silent. Delete a channel's entry once its connector reports
// the metric and the number goes back to coming from the API.
// Keyed by channel, then a LIST of periods — a channel gets one entry per range
// that was read by hand. It used to be a single object, which could only ever
// describe one range: asserting "September was zero" would have meant either
// overwriting August's real figures or stretching August's range over a month it
// never covered. Neither is true, hence the list.
const MANUAL_CONVERSIONS = {
  chatgpt: [
  {
    asOf: '2026-08-24',
    from: '2026-08-04', to: '2026-08-24',   // the range these figures cover
    // Read from OpenAI Ads' own Campaigns tab. Totals 10.
    byCampaign: {
      'Health Brand Marketing Strategy': 4,
      'Clinician Reviews / ClinicianAI': 3,
      'Clinician Backing': 3,
      'Chatgpt - Broader - Conversions': 0,
    },
    // Ads tab. Note "Health Brand Marketing Strategy" exists as a campaign, an
    // ad group AND an ad, with DIFFERENT counts at each level (4 / 4 / 0) —
    // which is why these are three separate maps rather than one keyed by name.
    // Two ads share the name "Suggested ad for Clinician Backing"; the creative
    // aggregation merges same-named rows, and both are 0, so the total holds.
    // Totals 10.
    byAd: {
      'HealthBrandMarketing Strategy Ad 2': 3,
      'Leverage clinicians to support your Shoppers': 3,
      'Clinician Reviews': 2,
      'Suggested ad for Health Brand Marketing Strategy': 1,
      'Clinician AI Ad': 1,
      'Conversion Ad 1': 0,
      'Suggested ad for Clinician Backing': 0,
      'Suggested ad for Clinician Reviews / ClinicianAI': 0,
      'Health Brand Marketing Strategy': 0,
    },
    // Ad-group tab. Names differ from the campaign names, and one campaign
    // splits across two groups (Clinician Reviews / ClinicianAI = Clinician
    // Reviews 2 + Clinician AI 1), so this cannot be derived from byCampaign.
    // Also totals 10, which is the cross-check that the two reads agree.
    byAdGroup: {
      'Health Brand Marketing Strategy': 4,
      'Clinician Backing for Health Brands': 3,
      'Clinician Reviews': 2,
      'Clinician AI': 1,
      'Broader Health and Wellness Marketers': 0,
    },
  },
  {
    // September 2026: ZERO conversions, confirmed by Alex 2026-09-17.
    // This is an assertion, not an absence. Without it the channel falls back to
    // "\u2014" (we have no figure), which reads as a gap in the data rather than
    // as the real answer. zeroAll forces every campaign / ad set / ad group row
    // to 0 instead of relying on them happening to be 0 already — so if
    // openai_ads ever starts returning a conversions field mid-month, this keeps
    // asserting what was actually read rather than silently mixing the two.
    asOf: '2026-09-17',
    from: '2026-09-01', to: '2026-09-30',
    zeroAll: true,
    byCampaign: {}, byAd: {}, byAdGroup: {},
  },
  ],
};
// Only surfaces the figures when the selected window overlaps the range they were
// read for. Outside it there is genuinely nothing counted, so the channel falls
// back to "—" rather than presenting these numbers as data for another period.
// Stamps the hand-entered per-campaign figures onto an aggRows() result, so the
// Campaigns and Ad Sets tables show the same numbers as the channel row. Rows the
// manual list doesn't name keep their (zero) value — a campaign that started after
// the figures were read should read 0, not inherit someone else's count.
function _applyManualConv(agg, ch, from, to) {
  const m = manualConv(ch, from, to);
  if (!m || !agg) return agg;
  let total = 0;
  const stamp = (rows) => {
    for (const r of (Array.isArray(rows) ? rows : Object.values(rows || {}))) {
      if (m.zeroAll) { r.demos = 0; continue; }
      if (Object.prototype.hasOwnProperty.call(m.byCampaign, r.name)) r.demos = m.byCampaign[r.name];
    }
  };
  stamp(agg.campaigns); stamp(agg.adsets);
  for (const r of Object.values(agg.campaigns || {})) total += r.demos || 0;
  if (agg.totals) {
    agg.totals.demos = total;
    agg.totals.cpd = total > 0 ? agg.totals.spend / total : null;
  }
  agg.manualConv = { asOf: m.asOf, from: m.from, to: m.to };
  return agg;
}

// Audiences rows are keyed by the connector's nameField — `ad_group` for
// openai_ads — so the hand-read ad-group conversions are stamped here rather
// than in _applyManualConv, which only sees campaign/ad-set aggregates.
function _applyManualConvAudiences(rows, ch, from, to) {
  const m = manualConv(ch, from, to);
  if (!m || !Array.isArray(rows)) return rows;
  if (m.zeroAll) { for (const r of rows) { if (r) r.demos = 0; } return rows; }
  if (!m.byAdGroup) return rows;
  for (const r of rows) {
    if (r && Object.prototype.hasOwnProperty.call(m.byAdGroup, r.name)) r.demos = m.byAdGroup[r.name];
  }
  return rows;
}

function manualConv(ch, from, to) {
  const periods = MANUAL_CONVERSIONS[ch];
  if (!Array.isArray(periods) || !periods.length) return null;
  // Without a window there is no way to tell which period applies, and the
  // overlap test below would exclude nothing — silently merging every hand-read
  // month into one total. That is exactly how the August figures leaked into
  // September. A missing window is "unknown", which renders as an em dash.
  if (!from || !to) return null;
  // Every period the window touches, not just the first: a YTD or custom range
  // can span several hand-read months, and returning one of them would report a
  // single month's figures as the whole window's.
  const hit = periods.filter(m => !((to && to < m.from) || (from && from > m.to)));
  if (!hit.length) return null;
  const merge = (key) => {
    let any = false; const out = {};
    for (const m of hit) {
      if (!m[key]) continue;
      any = true;
      for (const [k, v] of Object.entries(m[key])) out[k] = (out[k] || 0) + v;
    }
    return any ? out : null;
  };
  const byCampaign = merge('byCampaign') || {};
  const total = Object.values(byCampaign).reduce((a, b) => a + b, 0);
  return {
    total,
    // Latest read wins for the stamp; the range spans everything merged.
    asOf: hit.map(m => m.asOf).sort().pop(),
    from: hit.map(m => m.from).sort()[0],
    to:   hit.map(m => m.to).sort().pop(),
    byCampaign,
    byAdGroup: merge('byAdGroup'),
    byAd: merge('byAd'),
    // Only when EVERY merged period is a zero assertion. A window spanning a
    // zero month and a non-zero one must not force the non-zero rows to 0.
    zeroAll: hit.every(m => !!m.zeroAll),
  };
}
const KPI_EXCLUDED_CHANNELS = new Set(['clinician']);
// The Clinician Targeting campaign has optimized for TWO different custom
// conversions over its life, so reading only one loses an entire era:
//   * Jul-Aug 2026: "CAPI -- Clinicians"        (id 1403040218341205)
//   * Sep 2026 on:  "CAPI -- Virtual Clinician" (id 2367172530757383)
// The campaign was renamed to "...Official Test - CAPI" and repointed around
// Sept 1 2026; all four of its ad sets now target the Virtual Clinician id
// (verified against adset_promoted_object via the Windsor API, and against the
// custom-conversion definition table). The two columns are MUTUALLY EXCLUSIVE
// per row -- an August row populates only the old one, a September row only the
// new one -- so a plain SUM is correct AND history-preserving. A straight swap
// would zero out every August CPD / CPS / CAC and the Weekly CPD chart.
// Add the next id here (and to META_CUSTOM_CONVERSIONS) if it is repointed again.
const CLINICIAN_CONV_FIELDS = ['actions_capi_clinicians', 'actions_capi_virtual_clinician'];
// The CURRENT conversion, for anything that needs one name rather than the pair.
const CLINICIAN_CONV_FIELD = 'actions_capi_virtual_clinician';
// Conversions a CLINICIAN row reported. Clinician ad sets do NOT all optimize
// for the same thing -- as of Oct 2026 they split across the custom conversion
// "CAPI -- Virtual Clinician" and the RAW pixel event "Clinician", and Meta
// reports Results per ad set accordingly. Counting one fixed pair of columns
// therefore both over- and under-counted: it added conversions an ad set wasn't
// optimizing for, and missed the "Clinician" event entirely (no custom
// conversion wraps it, so Windsor exposes no column -- verified 2026-10-07).
// So: follow THIS row's own target, and let a campaign total be the sum of its
// ad sets' targets. The two-era pair survives only as the fallback for rows
// fetched below ad-set grain, which carry no adset_promoted_object.
function clinicianConvCount(row) {
  const t = metaTargetCount(row);
  if (t >= 0) return t;
  let n = 0;
  for (const f of CLINICIAN_CONV_FIELDS) n += parseFloat(row[f]) || 0;
  return Math.round(n);
}
// A channel's demoField is either ONE Windsor column or a LIST of columns to sum
// (Clinician spans two custom conversions). One reader handles both shapes so
// every aggregation path counts the same way.
function demoRawOf(row, demoField) {
  if (!demoField) return 0;
  if (Array.isArray(demoField)) {
    let n = 0;
    for (const f of demoField) n += parseFloat(row[f]) || 0;
    return n;
  }
  return parseFloat(row[demoField]) || 0;
}
// Meta and Clinician share the facebook connector, so both need the Meta-only
// field set on every fetch.
function isMetaConnectorCh(ch) { return ch === 'meta' || ch === 'clinician'; }
// Demos one row contributes to a channel. Meta AND Clinician both follow the ad
// set's own optimization target (a campaign can span several conversion types,
// and Meta reports Results per ad set); every other channel reads its single
// configured column. One reader so the Campaigns, Ad Sets and Creatives tables
// can never drift apart on what a conversion is.
function chDemoCount(ch, cfg, row) {
  if (ch === 'meta') return metaDemos(row);
  if (ch === 'clinician') return clinicianConvCount(row);
  const d = demoRawOf(row, (cfg && cfg.demoField) || null);
  return (ch === 'google' || ch === 'youtube') ? Math.ceil(d) : Math.round(d);
}

const CHANNEL_LABELS = { meta: 'Meta', clinician: 'Clinician', google: 'Google', linkedin: 'LinkedIn', tiktok: 'TikTok', chatgpt: 'ChatGPT', reddit: 'Reddit', youtube: 'YouTube' };

// Channels with no Windsor.ai (or equivalent) connector wired up yet — we
// still want them visible in the Channel Performance table so the budget
// allocation is transparent, but spend/demos/qual/won/ARR are all "—" until
// the integration ships. Dashboard reads `pendingConnector: true` on the
// channel payload and renders non-Budget cells as em-dashes; Total row
// skips them. (Field name avoids collision with the analyzer payload's
// existing `pending` demo-status count.)
// Reddit + OpenAI Ads connectors went live 2026-08, so they now report real
// spend and are no longer stubs. Note neither exposes a conversion metric via
// the shared /all endpoint, so their Demos/CPD/CPQD read 0 — that's a source
// limitation, not a missing connector (see processAdSpend).
const PENDING_CHANNELS = new Set([]);

const BUDGET_BY_MONTH = {
  '2026-01': { meta: 45000,  linkedin: 30000, google: 5000,  tiktok: 5000,  youtube: 5000 },
  '2026-02': { meta: 70000,  linkedin: 30000, google: 5000,  tiktok: 10000, youtube: 5000 },
  '2026-03': { meta: 90000,  linkedin: 15000, google: 10000, tiktok: 30000, youtube: 0 },
  '2026-04': { meta: 116667, linkedin: 34000, google: 16000, tiktok: 26667, youtube: 0 },
  '2026-05': { meta: 99900,  linkedin: 30900, google: 15500, tiktok: 24500, youtube: 0 },
  // chatgpt joined DASH_CHANNELS as a pending (no-connector-yet) channel
  // starting June 2026. Row appears in the Channel Performance table with
  // only the Budget cell populated; all metric cells render as em-dashes
  // until the data integration ships.
  '2026-06': { meta: 105000, linkedin: 35000, google: 25000, tiktok: 25000, youtube: 0, chatgpt: 10000 },
  '2026-07': { meta: 43080, linkedin: 13260, google: 7215, tiktok: 1445, youtube: 0, chatgpt: 0 },
  // August plan — Meta scaled up, LinkedIn/Google keep-alive, and new Reddit +
  // ChatGPT (OpenAI) tests. TikTok/YouTube off. Total = $42,500.
  '2026-08': { meta: 25500, clinician: 20000, linkedin: 5000, google: 2000, reddit: 5000, chatgpt: 5000, tiktok: 0, youtube: 0 },
  // September plan, set 2026-09-03. These FIVE channels are the entire month and
  // total exactly $50,000: Meta $20,080, LinkedIn $4,920, Clinician $10,000,
  // Google $10,000, Reddit $5,000. Every other channel gets $0 — that is an
  // explicit instruction, not an oversight, so do NOT carry a prior month's
  // number forward into chatgpt/tiktok/youtube here. ChatGPT ran $5,000 in
  // August and is switched off for September.
  '2026-09': { meta: 20080, clinician: 10000, linkedin: 4920, google: 10000, reddit: 5000, chatgpt: 0, tiktok: 0, youtube: 0 },
  // October plan, set 2026-10-02; Clinician raised $6,000 -> $9,000 on
  // 2026-10-15. THREE funded lines totalling $24,000: Meta Brand $12,000,
  // Meta Clinician $9,000, Google $3,000. LinkedIn, ChatGPT and Reddit are
  // explicitly $0 for the month — that is the instruction, not an omission, so
  // do NOT carry September's numbers forward into them.
  // Note the roll-up total differs from the $24,000 plan: `clinician` is in
  // KPI_EXCLUDED_CHANNELS (worker.js:176), so every KPI budget — including the
  // Ad Spend pacing card — still sees $15,000 (Meta + Google). The Clinician
  // page's own Ad Spend card is the one that moves.
  '2026-10': { meta: 12000, clinician: 9000, linkedin: 0, google: 3000, reddit: 0, chatgpt: 0, tiktok: 0, youtube: 0 },
  // November plan, set 2026-11-02. FOUR funded lines totalling $66,500: Meta
  // Brand $40,000, Meta Clinician $10,000, Google $10,000, LinkedIn $6,500.
  // Reddit, ChatGPT, TikTok and YouTube are explicitly $0. As in October,
  // `clinician` is KPI-excluded, so the Brand KPI budgets see $56,500.
  '2026-11': { meta: 40000, clinician: 10000, linkedin: 6500, google: 10000, reddit: 0, chatgpt: 0, tiktok: 0, youtube: 0 },
};
// Pinned to a literal month, this silently paced every unlisted month against a
// plan that kept getting older — August's $42,500 would have stood in for
// November. Taking the newest key means a missing month inherits the most recent
// plan instead, which is the least wrong default. It is still a fallback: the
// log says when one is used, so a gap is visible rather than plausible.
const BUDGET_FALLBACK = BUDGET_BY_MONTH[Object.keys(BUDGET_BY_MONTH).sort().pop()];
function getBudgetsForMonth(dateStr) {
  if (!dateStr) return BUDGET_FALLBACK;
  const key = dateStr.slice(0, 7);
  const hit = BUDGET_BY_MONTH[key];
  if (hit) return hit;
  console.warn(`budget: no plan for ${key} — falling back to ${Object.keys(BUDGET_BY_MONTH).sort().pop()}. Add the month to BUDGET_BY_MONTH.`);
  return BUDGET_FALLBACK;
}

// ── Meta "Leads (Form)" → Demos override ────────────────────────────────────
// Some Meta campaigns run the Lead Generation objective and report their
// primary result as on-Facebook instant-form leads ("Leads (Form)") instead
// of the usual submit-application conversion. Those campaigns would otherwise
// show ~0 Demos despite driving real lead volume. For campaigns in this
// allowlist we ADD the lead-form count to Demos everywhere Meta demos are
// computed from Windsor (Channel Performance / blended CPD, the analyzer
// Campaigns + Ad Sets + Audiences tables). Matched by case-insensitive
// substring of the campaign name — extend the list as more lead-gen
// campaigns launch.
const META_LEAD_AS_DEMO_CAMPAIGNS = [
  's02 - mof - warm - retargeting - video viewers - lead generation - 052726',
];
function isMetaLeadAsDemoCampaign(campaignName) {
  const n = (campaignName || '').toLowerCase();
  return META_LEAD_AS_DEMO_CAMPAIGNS.some(s => n.includes(s));
}
// "Leads (Form)" count for a Meta row = on-Facebook grouped leads
// (actions_onsite_conversion_lead_grouped), falling back to total leads
// (actions_lead) when the grouped field is absent.
function metaLeadFormCount(row) {
  const grouped = Math.round(parseFloat(row.actions_onsite_conversion_lead_grouped) || 0);
  if (grouped > 0) return grouped;
  return Math.round(parseFloat(row.actions_lead) || 0);
}
// Extra demos a Meta row contributes via Leads (Form). 0 unless the row's
// campaign is in the allowlist.
function metaLeadDemos(campaignName, row) {
  if (!isMetaLeadAsDemoCampaign(campaignName)) return 0;
  return metaLeadFormCount(row);
}
// Windsor fields needed to read Leads (Form). Appended to Meta/Facebook fetches.
const META_LEAD_FIELDS = ',actions_onsite_conversion_lead_grouped,actions_lead';

// ── Demos source labeling (subtext under Demos in the ad tables) ─────────────
// Returns the FULL subtext label (incl. any prefix) for a campaign / ad set, or
// '' for none. CAPI custom conversions run only on the TEST campaigns:
//   • "Combined Ad Sets - Blended Conversion" → one blended Demo+Webinar
//     conversion for all its ad sets.
//   • "Skincare & Beauty Brands" (the TEST one) → per ad set: "…- Demo" ad set →
//     Demo, "…- Webinar" ad set → Webinar. The 'test' gate excludes the
//     production "…- 020626" Skincare campaign, which does NOT use CAPI.
// Separately, the S02 MOF lead-gen retargeting campaign reports Meta Lead Forms
// (not a CAPI conversion) → "Lead Forms". Extend as new campaigns launch.
function capiConvLabel(campaignName, adsetName) {
  const c = (campaignName || '').toLowerCase();
  const a = (adsetName || '').toLowerCase();
  if (c.includes('test')) {
    if (c.includes('combined ad sets') || c.includes('blended conversion')) return 'CAPI · Demo + Webinar';
    if (c.includes('skincare & beauty brands') || c.includes('skincare & clean beauty')) {
      if (a.includes('webinar')) return 'CAPI · Webinar';
      if (a.includes('demo')) return 'CAPI · Demo';
      return 'CAPI · Demo + Webinar';  // campaign row / unknown ad set → spans both
    }
  }
  if (isMetaLeadAsDemoCampaign(campaignName)) return 'Lead Forms';
  return '';
}

// Windsor scalar fields for the CAPI custom conversions (the demo/webinar
// "Results" for campaigns that optimize for a CAPI custom conversion instead of
// the submit-application pixel event). Appended to Meta fetches.
// ── Meta optimization target (real "conversion result name") ────────────────
// Windsor exposes the account's custom conversions two ways, and BOTH are
// needed because neither is complete on its own:
//   • one flat NUMERIC column per custom conversion (actions_capi_*) — safe to
//     add to a spend query, no row multiplication;
//   • the configured target id inside adset_promoted_object (ad-set grain).
// The human-readable NAME lives only in the Windsor field LABEL — there is no
// dimension that returns it alongside spend (custom_conversion_action_name is a
// dimension that fans rows out ~36x and inflates spend), so the id→name map is
// mirrored here. Verified verbatim against get_fields on the facebook connector.
// NOTE: several names exist under multiple ids in Meta (e.g. "CAPI -- Demo +
// Webinar" has 4) and only the id below carries an actions_* column. A
// duplicate id therefore has no column of its own; META_CC_ALIAS maps it onto
// the one that does, so keep this list ONE ENTRY PER COLUMN and put duplicates
// there instead.
const META_CUSTOM_CONVERSIONS = [
  { field: 'actions_capi_clinicians',                 id: '1403040218341205',  label: 'CAPI -- Clinicians' },
  { field: 'actions_capi_virtual_clinician',          id: '2367172530757383',  label: 'CAPI -- Virtual Clinician' },
  { field: 'actions_capi_demo_webinar_ebook_disqual', id: '27583605861331174', label: 'CAPI -- Demo + Webinar + Ebook + Disqual' },
  { field: 'actions_capi_disqual',                    id: '2138656430023236',  label: 'CAPI -- Disqual' },
  { field: 'actions_capi_ebook',                      id: '990268934047832',   label: 'CAPI -- Ebook' },
  { field: 'actions_capi_demo_webinar',               id: '1489552102408235',  label: 'CAPI -- Demo + Webinar' },
  { field: 'actions_capi_webinar',                    id: '986373240899325',   label: 'CAPI -- Webinar' },
  { field: 'actions_capi_demo',                       id: '910686358708623',   label: 'CAPI -- Demo' },
  { field: 'actions_combined_demos_webinars',         id: '1028010476340460',  label: 'Combined -- Demos + Webinars' },
  { field: 'actions_fake_test',                       id: '2352065058650788',  label: 'Fake test' },
];
// Standard (non-custom) pixel events → the Windsor column that counts them.
// Only events we actually fetch belong here; an event with no column must stay
// absent so metaTargetField falls back rather than naming a field that is always
// undefined (which would silently read as zero conversions).
const META_STD_EVENT_FIELD = {
  SCHEDULE: 'conversions_schedule_total',
  SUBMIT_APPLICATION: 'conversions_submit_application_total',
};
// RAW custom pixel event → the Windsor column that happens to count the same
// thing. Only needed as a FALLBACK for rows fetched without the `conversions`
// array; where a custom conversion wraps the event, its column and the event
// agree (verified Oct 1-7 2026: virtualclinicians 16/3 == actions_capi_virtual_clinician
// 16/3, clinicians 3/1 == actions_capi_clinicians 3/1). Keys are lowercased.
// The "Clinician" event is deliberately absent — no custom conversion wraps it,
// so no column exists and only the conversions array can count it.
const META_EVENT_FIELD = {
  virtualclinicians: 'actions_capi_virtual_clinician',
  clinicians: 'actions_capi_clinicians',
};
const META_CC_BY_ID = {};        // custom_conversion_id → display name
const META_CC_FIELD_BY_ID = {};  // custom_conversion_id → Windsor count column
for (const _cc of META_CUSTOM_CONVERSIONS) { META_CC_BY_ID[_cc.id] = _cc.label; META_CC_FIELD_BY_ID[_cc.id] = _cc.field; }
// Meta lets the SAME custom conversion name exist under several ids, and only
// one of them carries an actions_* column in Windsor. An ad set optimizing for
// a duplicate id therefore resolved to no name and no column, which sent it to
// the submit_application fallback — a different event entirely.
//
// Verified against Meta's own Results for Oct 5-9 2026. The five
// "CAPI Demo + Webinar" ad sets (all on id 1612252243966047) reported
// 3 / 2 / 2 / 0 / 0, and actions_capi_demo_webinar returns exactly
// 3 / 2 / 2 / 0 / 0 for them, while submit_application_total returned
// 1 / 0 / 2 / 0 / 0 — which is what the dashboard had been showing.
//
// Aliases are kept OUT of META_CUSTOM_CONVERSIONS so META_CAPI_FIELDS does not
// request the same column twice.
const META_CC_ALIAS = {
  '1612252243966047': '1489552102408235',   // CAPI -- Demo + Webinar (duplicate id)
};
// Canonical custom-conversion id for a promoted object, or '' when it has none.
function _metaCcId(o) {
  const raw = (o && o.custom_conversion_id != null) ? String(o.custom_conversion_id) : '';
  if (!raw) return '';
  return META_CC_ALIAS[raw] || raw;
}

// All nine custom-conversion count columns. These are flat NUMERIC metrics —
// verified to add NO rows to a spend query (unlike the custom_conversion_action_name
// dimension, which fans rows out ~36x). Appended to Meta fetches.
const META_CAPI_FIELDS = ',' + META_CUSTOM_CONVERSIONS.map(c => c.field).join(',');
// Ad-set field carrying the configured optimization target. Ad-set grain, so
// only append it to fetches that are already at ad-set/ad grain, or to
// PAGINATED fetches (azWindsorFetchAll), which bisect any range that comes back
// at the row cap and so can absorb the extra grain. That now includes
// fetchWindsorAds, which moved off the unpaginated /all endpoint to a
// per-connector azWindsorFetchAll — an older note here still said never.
const META_PROMOTED_OBJ_FIELD = ',adset_promoted_object';
// Windsor's per-action-type breakdown, returned as a NESTED ARRAY inside each
// row (not extra rows — verified: same row count and spend with and without).
// It is the ONLY source for ad sets that optimize for a raw custom pixel event,
// since Windsor exposes a column only where a custom conversion wraps the event.
// Rides along with META_PROMOTED_OBJ_FIELD — the two are useless apart, because
// the promoted object names the target and this counts it.
const META_CONV_ARRAY_FIELD = ',conversions';

// Optimization target for a Meta ad set, parsed from adset_promoted_object
// ("the object this ad set is optimizing for" — a JSON-encoded STRING).
// custom_conversion_id is present only when custom_event_type === 'OTHER' (i.e.
// a custom conversion); otherwise the standard pixel event IS the target
// (e.g. SUBMIT_APPLICATION → "Submit Application"). '' when unknown.
function metaOptTarget(promotedObjectRaw) {
  const o = _metaParsePromoted(promotedObjectRaw);
  if (!o) return '';
  const ccId = _metaCcId(o);
  if (ccId && META_CC_BY_ID[ccId]) return META_CC_BY_ID[ccId];
  const evt = String(o.custom_event_type || '').trim();
  // An id we cannot name used to stop here and print the raw number. Fall
  // through to the event type first: a custom conversion wrapping a STANDARD
  // event (e.g. id 1454873686662315, custom_event_type SCHEDULE) is perfectly
  // nameable, and "Schedule" beats "Custom conversion 1454873686662315".
  if (evt && evt.toUpperCase() !== 'OTHER') {
    return evt.split('_').map(w => w ? w.charAt(0) + w.slice(1).toLowerCase() : '').join(' ');
  }
  // 'OTHER' with no custom conversion = a RAW custom pixel event, named only by
  // custom_event_str (e.g. 'virtualclinicians', 'Clinician'). Returning ''
  // here left every such ad set with a blank Optimization Target, which is what
  // hid the clinician split.
  if (evt.toUpperCase() === 'OTHER') {
    const s = String(o.custom_event_str || '').trim();
    if (s) return s;
  }
  return ccId ? ('Custom conversion ' + ccId) : '';
}
function _metaParsePromoted(raw) {
  if (!raw) return null;
  let o;
  try { o = JSON.parse(raw); } catch (e) { return null; }
  return (o && typeof o === 'object') ? o : null;
}
// Windsor count column holding THIS row's optimized conversion, or '' when the
// row doesn't optimize for a custom conversion (or adset_promoted_object wasn't
// fetched). Lets demo counting follow the campaign's real target.
function metaTargetField(row) {
  const o = _metaParsePromoted(row.adset_promoted_object);
  if (!o) return '';
  const id = _metaCcId(o);
  if (id && META_CC_FIELD_BY_ID[id]) return META_CC_FIELD_BY_ID[id];
  // An UNMAPPED id used to return '' right here, SKIPPING the standard-event
  // lookup below, so the row fell through to submit_application even when its
  // own event type named a column we fetch. That is how id 1454873686662315
  // (custom_event_type SCHEDULE) would be counted as Submit Applications.
  //
  // STANDARD pixel events used to return '' here too, which sent every one of
  // them to the submit_application fallback regardless of what the ad set
  // actually optimizes for. Verified against the live account 2026-09-17: the
  // "CAPI schedule" campaigns optimize for SCHEDULE, and Meta's own Results
  // column reported 10 / 1 / 1 Website Schedules where this dashboard reported
  // 17 / 1 / 0 Submit Applications — a different event, so CPD on those
  // campaigns was understated (Skincare read $59 against a true $101).
  const evt = String(o.custom_event_type || '').trim().toUpperCase();
  return META_STD_EVENT_FIELD[evt] || '';
}
// The RAW custom pixel event an ad set optimizes for ('' unless the target is a
// custom EVENT rather than a custom CONVERSION or a standard event).
function metaTargetEvent(row) {
  const o = _metaParsePromoted(row.adset_promoted_object);
  if (!o) return '';
  // A custom conversion we can COUNT is counted by its column, not from the
  // array. An unmapped one falls through, so an ad set on an unknown id that
  // still names a raw event in custom_event_str can be counted from the array.
  const id = _metaCcId(o);
  if (id && META_CC_FIELD_BY_ID[id]) return '';
  if (String(o.custom_event_type || '').trim().toUpperCase() !== 'OTHER') return '';
  return String(o.custom_event_str || '').trim();
}
// Count of one named pixel event, read from Windsor's `conversions` nested array
// (action_type 'offsite_conversion.fb_pixel_custom.<event>'). -1 when the array
// wasn't fetched, so callers can tell "not available" from a real zero.
const META_PIXEL_EVENT_PREFIX = 'offsite_conversion.fb_pixel_custom.';
function metaEventCount(row, eventName) {
  const arr = row && row.conversions;
  if (!eventName || !Array.isArray(arr)) return -1;
  const want = META_PIXEL_EVENT_PREFIX + eventName;
  const wantLc = want.toLowerCase();
  let exact = -1, loose = -1;
  for (const a of arr) {
    const t = String((a && a.action_type) || '');
    if (t === want) exact = (exact < 0 ? 0 : exact) + (parseFloat(a.value) || 0);
    else if (t.toLowerCase() === wantLc) loose = (loose < 0 ? 0 : loose) + (parseFloat(a.value) || 0);
  }
  const n = exact >= 0 ? exact : loose;
  return n < 0 ? -1 : Math.round(n);
}
// Conversions THIS row reported for the target its ad set actually optimizes
// for, or -1 when the target can't be determined (no adset_promoted_object) or
// can't be counted. One resolver for every Meta-connector aggregation path, so
// a campaign total is always the sum of its ad sets' own Results — which is
// exactly how Meta reports a campaign spanning several conversion types.
function metaTargetCount(row) {
  const ev = metaTargetEvent(row);
  if (ev) {
    const n = metaEventCount(row, ev);
    if (n >= 0) return n;
    const f = META_EVENT_FIELD[ev.toLowerCase()];
    if (f) return Math.round(parseFloat(row[f]) || 0);
    return -1;
  }
  const tf = metaTargetField(row);
  if (tf) return Math.round(parseFloat(row[tf]) || 0);
  return -1;
}
// Demos a Meta row contributes via its configured CAPI custom conversion, or -1
// when the row's campaign doesn't use CAPI (caller falls back to
// submit_application). Mirrors capiConvLabel: the TEST "Combined Ad Sets"
// campaign uses ONE blended demo+webinar conversion; the TEST "Skincare" campaign
// splits it per ad set (Demo→capi_demo, Webinar→capi_webinar, campaign row→both
// summed). Only the TEST campaigns run CAPI (they have no submit_application), so
// counting this is purely additive — every other campaign returns -1 (unchanged).
function metaCapiDemoCount(row) {
  // PREFERRED: count the conversion this row actually optimizes for, read from
  // adset_promoted_object. Works for every campaign, not just the two the old
  // name heuristic below knew about — and, via metaTargetCount, also for ad sets
  // optimizing for a raw custom pixel event, which have no count column at all.
  const t = metaTargetCount(row);
  if (t >= 0) return t;
  // FALLBACK: legacy campaign-name heuristic, for rows from fetches that don't
  // carry adset_promoted_object (e.g. fetchWindsorAds). Unchanged behavior.
  const c = (row.campaign_name || '').toLowerCase();
  if (!c.includes('test')) return -1;
  const a = (row.adset_name || row.ad_group_name || '').toLowerCase();
  const D = Math.round(parseFloat(row.actions_capi_demo) || 0);
  const W = Math.round(parseFloat(row.actions_capi_webinar) || 0);
  const DW = Math.round(parseFloat(row.actions_capi_demo_webinar) || 0);
  if (c.includes('combined ad sets') || c.includes('blended conversion')) return DW;
  if (c.includes('skincare & beauty brands') || c.includes('skincare & clean beauty')) {
    if (a.includes('webinar')) return W;
    if (a.includes('demo')) return D;
    return D + W;  // campaign row / unknown ad set → its two ad-set conversions summed
  }
  return -1;
}
// Total demos for a Meta row: the CAPI conversion when the campaign uses one,
// else the submit-application conversion; plus Leads(Form) on allowlisted
// lead-gen campaigns. One source of truth for Meta demo counting.
function metaDemos(row) {
  const capi = metaCapiDemoCount(row);
  let base;
  if (capi >= 0) {
    base = capi;
  } else {
    // Reached only when metaTargetCount could NOT resolve a target — i.e. the row
    // carries no adset_promoted_object (fetches below ad-set grain) or its target
    // has no column and no conversions array. Falls back to submit_application,
    // exactly the old behaviour, so nothing regresses where the target is unknown.
    base = Math.round(parseFloat(row.conversions_submit_application_total) || 0);
  }
  return base + metaLeadDemos(row.campaign_name, row);
}

// Demo status categorization — uses new dual-field model with legacy fallback.
// Per demo-status-migration skill: prefer demo_attendance_status + demo_qualification_outcome,
// fall back to legacy demo_given__status for any unmigrated deals.
// Returns one of: qualified | pruned | noShow | rescheduled | pending | pendingEval | tooEarly | tooSmall | blank
// (tooEarly/tooSmall preserved for backward compat with dashboards that read those keys; always 0 for new data)
function categorizeDemoStatus(attendance, qualOutcome, legacyStatus) {
  const att = (attendance || '').trim();
  const qo = (qualOutcome || '').trim();

  // Prefer new fields when either is populated
  if (att || qo) {
    if (att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)') {
      if (qo === 'Qualified') return 'qualified';
      if (qo === 'Disqualified') return 'pruned';
      return 'pendingEval';                                     // demo given, qual not yet recorded
    }
    if (att === 'No Show') return 'noShow';
    if (att === 'Cancelled before demo') return 'pruned';        // pre-demo cancellation = pruned (old: "Disqualified, Meeting Cancelled")
    if (att === 'Rescheduled — pending') return 'rescheduled';
    if (att === 'Scheduled — pending') return 'pending';
    // Unknown attendance — fall through to legacy
  }

  // Legacy fallback for unmigrated deals
  const ls = (legacyStatus || '').trim();
  if (!ls) return 'blank';
  switch (ls) {
    case 'Demo Given':
    case 'Demo Given at Rescheduled time':
    case 'Demo Given, Qualified Company, too early':            // now Qualified per migration
    case 'Demo Given / Qualified / Too Small':                   // now Qualified per migration
      return 'qualified';
    case 'Not Qualified after the demo': return 'pruned';
    case 'Disqualified, Meeting Cancelled': return 'pruned';
    case 'No Show': return 'rescheduled';                        // mislabeled in old data — UI showed "Rescheduled"
    case 'No Showed': return 'noShow';
    default: return 'blank';
  }
}

// Helper: did the demo actually happen? (uses new fields; legacy fallback)
function demoDidHappen(attendance, legacyStatus) {
  const att = (attendance || '').trim();
  if (att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)') return true;
  if (att) return false;                                         // any other new-field value: did NOT happen
  // Legacy fallback
  const ls = (legacyStatus || '').trim();
  return ls === 'Demo Given' || ls === 'Demo Given at Rescheduled time'
      || ls === 'Demo Given, Qualified Company, too early'
      || ls === 'Demo Given / Qualified / Too Small'
      || ls === 'Not Qualified after the demo';
}

// Helper: is this a qualified opportunity? (demo happened AND qual = Qualified)
function isQualifiedOpp(attendance, qualOutcome, legacyStatus) {
  if (!demoDidHappen(attendance, legacyStatus)) return false;
  const qo = (qualOutcome || '').trim();
  if (qo) return qo === 'Qualified';                             // new field authoritative
  // Legacy fallback: under new model, "too early"/"too small" are now Qualified
  const ls = (legacyStatus || '').trim();
  return ls === 'Demo Given' || ls === 'Demo Given at Rescheduled time'
      || ls === 'Demo Given, Qualified Company, too early'
      || ls === 'Demo Given / Qualified / Too Small';
}

// Legacy status arrays — kept for any remaining call sites; new code uses demoDidHappen() / isQualifiedOpp()
const DEMO_HAPPENED = [
  'Demo Given', 'Demo Given at Rescheduled time',
  'Demo Given, Qualified Company, too early', 'Demo Given / Qualified / Too Small',
  'Not Qualified after the demo',
];
const QUALIFIED_STATUSES = ['Demo Given', 'Demo Given at Rescheduled time',
  'Demo Given, Qualified Company, too early', 'Demo Given / Qualified / Too Small'];

const FUNNEL_ORDER = ['qualified', 'rescheduled', 'pendingEval', 'tooEarly', 'tooSmall', 'pruned', 'noShow', 'pending', 'blank'];
const FUNNEL_LABELS = { qualified:'Qual. Demo Given', tooEarly:'Too Early', tooSmall:'Too Small', pruned:'Pruned', noShow:'No Show', rescheduled:'Rescheduled', pendingEval:'Pending Eval', pending:'Pending', blank:'Blanks' };
const FUNNEL_COLORS = { qualified:'#172C45', tooEarly:'#7C3AED', tooSmall:'#B794F4', pruned:'#F59E0B', noShow:'#EF4444', rescheduled:'#10B981', pendingEval:'#0891B2', pending:'#64748B', blank:'#9CA3AF' };

const AD_EPOCH = '2024-01-01';
const WINDSOR_EPOCH = '2025-11-01'; // Windsor ad data starts here; HubSpot can go back further

// ---------------------------------------------------------------------------
// Date Helpers (US EASTERN via offset — Workers run UTC)
// ---------------------------------------------------------------------------
// Every date boundary on every page routes through etOff(), so the dashboard's
// timezone is this one function. It is EASTERN because the HubSpot portal is
// America/New_York (utcOffset -04:00, read off the account), and a figure that
// disagrees with the HubSpot UI someone is checking it against is wrong however
// defensible the zone.
//
// This was Pacific for a while, with etOff() returning ptOff() under an ET
// name. Every window bound and every day key was therefore Pacific while the
// code read as Eastern, and a reported off-by-one in a daily count took far
// longer to place than it should have. ptOff survives only for isPDT; nothing
// buckets on it.
//
// US DST runs 2nd Sunday March → 1st Sunday November in both zones, but it
// flips at 2am LOCAL, so the UTC INSTANT differs per zone: spring-forward is
// 2am STANDARD time, fall-back is 2am DAYLIGHT time. Parameterised by the
// zone's standard offset so the two can never drift apart.
function _usDst(date, stdOff) {
  const y = date.getUTCFullYear();
  const mar1 = new Date(Date.UTC(y, 2, 1));
  const marSun2 = new Date(Date.UTC(y, 2, 8 + (7 - mar1.getUTCDay()) % 7));
  const dstStart = new Date(Date.UTC(y, 2, marSun2.getUTCDate(), 2 - stdOff, 0, 0));
  const nov1 = new Date(Date.UTC(y, 10, 1));
  const novSun1 = new Date(Date.UTC(y, 10, 1 + (7 - nov1.getUTCDay()) % 7));
  const dstEnd = new Date(Date.UTC(y, 10, novSun1.getUTCDate(), 2 - (stdOff + 1), 0, 0));
  return date >= dstStart && date < dstEnd;
}
function isPDT(date) { return _usDst(date, -8); }
function ptOff(d) { return isPDT(d) ? -7 : -8; }        // PDT / PST — nothing buckets on this
function etOff(d) { return _usDst(d, -5) ? -4 : -5; }   // EDT / EST — the dashboard's zone

function todayET() {
  const n = new Date(), o = etOff(n);
  const e = new Date(n.getTime() + o * 3600000);
  return new Date(Date.UTC(e.getUTCFullYear(), e.getUTCMonth(), e.getUTCDate()));
}
function yesterdayET() { const t = todayET(); t.setUTCDate(t.getUTCDate()-1); return t; }

function fmt(d) {
  return `${d.getUTCFullYear()}-${String(d.getUTCMonth()+1).padStart(2,'0')}-${String(d.getUTCDate()).padStart(2,'0')}`;
}

// EASTERN day key (YYYY-MM-DD) for a HubSpot date or datetime value. A bare
// YYYY-MM-DD is already local and passes through untouched; anything carrying a
// time component is shifted into Eastern first, so an evening close does not
// land on the following day. It MUST use the same zone as toMsET: a record that
// sits inside the fetched window but buckets to a day outside it is how a daily
// series stops summing to the headline above it.
function etDayKeyOf(v) {
  if (!v) return null;
  const str = String(v);
  if (/^\d{4}-\d{2}-\d{2}$/.test(str)) return str;
  const t = /^\d+$/.test(str) ? parseInt(str, 10) : new Date(str).getTime();
  if (isNaN(t)) return null;
  return fmt(new Date(t + etOff(new Date(t)) * 3600000));
}

function toMsET(dateStr, endOfDay = false) {
  const [y,m,d] = dateStr.split('-').map(Number);
  const ud = new Date(Date.UTC(y, m-1, d));
  const o = etOff(ud);
  if (endOfDay) return Date.UTC(y, m-1, d, 23, 59, 59, 999) - (o * 3600000);
  return Date.UTC(y, m-1, d, 0, 0, 0, 0) - (o * 3600000);
}

// For HubSpot DATE properties (like date_demo_booked) which are stored at midnight UTC
// Do NOT apply ET offset — the stored value is always midnight UTC
function toMsUTC(dateStr, endOfDay = false) {
  const [y,m,d] = dateStr.split('-').map(Number);
  if (endOfDay) return Date.UTC(y, m-1, d, 23, 59, 59, 999);
  return Date.UTC(y, m-1, d, 0, 0, 0, 0);
}

function dateMs(str) {
  if (!str) return NaN;
  if (/^\d+$/.test(str)) return parseInt(str);
  const [y,m,d] = str.split('-').map(Number);
  if (!y||!m||!d) return NaN;
  // DATE properties are stored at midnight UTC — do NOT apply ET offset
  return Date.UTC(y, m-1, d, 0, 0, 0, 0);
}
function isoMs(str) { return str ? new Date(str).getTime() : NaN; }

function daysInMonth(y, m) { return new Date(Date.UTC(y, m+1, 0)).getUTCDate(); }

// ---------------------------------------------------------------------------
// Time Windows (guide: Section "Time Windows")
// ---------------------------------------------------------------------------
function computeWindows(windowType, customFrom, customTo, vsFrom, vsTo) {
  const yd = todayET(); // Include today's data
  let current, prior, priorMonth;

  switch (windowType) {
    case '7d': {
      const f = new Date(yd); f.setUTCDate(f.getUTCDate()-6);
      current = { from: fmt(f), to: fmt(yd), label: 'Last 7 Days' };
      const pT = new Date(f); pT.setUTCDate(pT.getUTCDate()-1);
      const pF = new Date(pT); pF.setUTCDate(pF.getUTCDate()-6);
      prior = { from: fmt(pF), to: fmt(pT) };
      break;
    }
    case 'mtd': {
      const f = new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth(), 1));
      current = { from: fmt(f), to: fmt(yd), label: 'Month to Date' };
      const pF = new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth()-1, 1));
      const pD = Math.min(yd.getUTCDate(), daysInMonth(pF.getUTCFullYear(), pF.getUTCMonth()));
      const pT = new Date(Date.UTC(pF.getUTCFullYear(), pF.getUTCMonth(), pD));
      prior = { from: fmt(pF), to: fmt(pT) };
      break;
    }
    case 'lastMonth': {
      const f = new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth()-1, 1));
      const t = new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth(), 0));
      current = { from: fmt(f), to: fmt(t), label: 'Last Month' };
      const pF = new Date(Date.UTC(f.getUTCFullYear(), f.getUTCMonth()-1, 1));
      const pT = new Date(Date.UTC(f.getUTCFullYear(), f.getUTCMonth(), 0));
      prior = { from: fmt(pF), to: fmt(pT) };
      break;
    }
    case 'ytd': {
      const f = new Date(Date.UTC(yd.getUTCFullYear(), 0, 1));
      current = { from: fmt(f), to: fmt(yd), label: 'Year to Date' };
      prior = null;
      break;
    }
    case 'allTime': {
      current = { from: AD_EPOCH, to: fmt(yd), label: 'All Time' };
      prior = null;
      break;
    }
    case 'custom': {
      current = { from: customFrom, to: customTo, label: 'Custom Range' };
      if (vsFrom && vsTo) {
        // User-supplied comparison range
        prior = { from: vsFrom, to: vsTo };
      } else {
        // Default: same-length window immediately before customFrom
        const fD = new Date(customFrom+'T00:00:00Z'), tD = new Date(customTo+'T00:00:00Z');
        const span = Math.round((tD-fD)/86400000);
        const pT = new Date(fD); pT.setUTCDate(pT.getUTCDate()-1);
        const pF = new Date(pT); pF.setUTCDate(pF.getUTCDate()-span);
        prior = { from: fmt(pF), to: fmt(pT) };
      }
      break;
    }
    default: throw new Error(`Unknown window: ${windowType}`);
  }

  // Prior month: for MTD/YTD = full prior month; for 7d = same 7 days one month ago
  if (windowType === 'mtd' || windowType === 'ytd') {
    const pmF = new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth()-1, 1));
    const pmT = new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth(), 0));
    priorMonth = { from: fmt(pmF), to: fmt(pmT) };
  } else if (windowType === '7d') {
    // Same 7-day window one month ago
    const curF = new Date(yd); curF.setUTCDate(curF.getUTCDate()-6);
    const smF = new Date(Date.UTC(curF.getUTCFullYear(), curF.getUTCMonth()-1, curF.getUTCDate()));
    const smT = new Date(smF); smT.setUTCDate(smT.getUTCDate()+6);
    priorMonth = { from: fmt(smF), to: fmt(smT) };
  } else {
    priorMonth = null;
  }
  return { current, prior, priorMonth };
}

// ---------------------------------------------------------------------------
// UTM → Channel (guide Section 6)
// ---------------------------------------------------------------------------
function mapUtmToChannel(src, med) {
  const s = (src||'').toLowerCase().trim(), m = (med||'').toLowerCase().trim();
  if (['fb','ig','facebook','instagram','meta'].includes(s)) return 'meta';
  if (s === 'google' && (m === 'cpc' || m === 'paid')) return 'google';
  if (s === 'linkedin') return 'linkedin';
  if (['tiktok','tik_tok','tt','tiktok_ads'].includes(s)) return 'tiktok';
  if (['reddit','reddit_ads'].includes(s)) return 'reddit';
  if (['openai','openai_ads','chatgpt','chat_gpt'].includes(s)) return 'chatgpt';
  // Bare referral domains: paid ONLY with a paid medium, like google above.
  if (['chatgpt.com','openai.com'].includes(s) && (m === 'cpc' || m === 'paid')) return 'chatgpt';
  if (s === 'youtube') return 'youtube';
  return null;
}

// ---------------------------------------------------------------------------
// Windsor Fetching
// ---------------------------------------------------------------------------
// /api/data response-cache version. Bump on any payload-shape change so a new
// deploy can't serve the previous build's cached payload. v7: Reddit + OpenAI
// channels added, PENDING_CHANNELS emptied.
const API_CACHE_VER = 'v61';   // v61: adSpend.channels carry clicks/impressions, prior + prior month (Meta CPC/CTR on the CPD Paid tile). v60: Revenue Outcome pilot share by the app's pilot rule (markAppPilots). v59: clinician funnel byTS / tsOpts + composition.byTypeSpec (Type x Specialty filters). v58: Derm = dermatologists from the Derm campaign.
                               // v57: clinician spend + contacts split core / LAL / Derm (Key Metrics row 2).
                               // v56: Acquisition Specialty pie merges duplicate specialty names.
                               // v55: Acquisition Type pie groups MD/DO, NP, PA, RDN spellings.
                               // v54: clinician trend buckets carry bySpec / bySubSpec.
                               // v53: "S01 - TOF - Dermatologists - CAPI" is a Clinician campaign; specialty pie.
                               // v52: November ad budgets.
                               // v51: Decision Maker / Contract Sent dropped; Closed Won measured on Demo Happened.
                               // v50: brandStageFunnel counts a held demo as Demo Happened; DM measured on Demo Happened.
                               // v49: brandStageFunnel -- Sales-pipeline deal stages on the Conversion Funnel.
                               // v48: regular0to10K actually shipped; webinar no-show over ALL registrants.
                               // v47: 0-10K share of regular demos; webinar no-show by brand size.
                               // v46: mrrArr.pilot -- the Revenue Outcome pilot toggle.
                               // v45: Sign Up before 2026-10-20 = booked call; funnel All Time.
                               // v44: clinician pipeline rebuilt; Sign Up = Credentials Complete.
                               // v43: clinician submission carries the Lookalike-excluded denominators.
                               // v38: trend/trendRange are actually FORWARDED by buildResponse.
                               //      v37 built them onto currentData but never shipped them, so a
                               //      cached v37 payload has the fields missing, not stale.
                               // v37: Brand Dashboard Trend Analysis — adds a fixed-lookback
                               //      `trend` + `trendRange` to the /api/data payload.
                               // v36: clinician conversions follow each AD SET's own optimization
                               //      target instead of one fixed column pair — campaign totals are
                               //      now the sum of their ad sets, and the "Clinician" raw pixel
                               //      event (previously uncountable) is included.
                               // v35: trend series is page-filter independent, adds a month grain.
                               // v30: last-click acquisition split (paid / organic / untagged) on the regular
                               //      scheduled cohort, + chatgpt.com added to the paid mapper.
                               // v29: all Volume + Quality figures exclude pre-launch (deal tier, not isLow).
                               // v28: Demos supposed to happen excludes pre-launch.
                               // v27: October ad budgets.
                               // v26: Special1 held count is attendance-based + webinars.
                               // v25: totalCpqd divides by the canonical Qualified Demo count.
                               // v24: funnel webinar fetch fixed (was silently empty).
                               // v23: Quality is demo-only + webinar no-show; funnel CPQD redefined.
                               // v22: webinar-date deals folded into Demos to occur / supposed to happen.
                               // v21: Qualification rate moved onto the Qualified Demo
                               // definition, so Webinars Happened lift it too.
                               // v20: Qualified Demo redefined (held demos excl. pre-launch,
                               // plus webinars that reached Webinar Happened) — bumped so a
                               // cached response cannot keep serving the old counts.
                               // v19: dqForm/calRouting removed from the payload.

const WINDSOR_PAGE_SIZE = 5000;
async function windsorFetch(apiKey, from, to, fields, extra = '') {
  const url = `https://connectors.windsor.ai/all?api_key=${apiKey}&date_from=${from}&date_to=${to}&fields=${fields}&page_size=${WINDSOR_PAGE_SIZE}${extra}`;
  for (let i = 0; i < 3; i++) {
    // This path (the /all connector, used by the GA4 fetches) was never counted,
    // so SUBREQ under-reported by ~5 and its 3 retries burned real budget while
    // the log showed 0. That gap is what made the ceiling look like it was 36.
    if (SUBREQ.exhausted) return [];
    try {
      SUBREQ.n++; SUBREQ.windsor++;
      const r = await fetch(url);
      if (!r.ok) { azDrain(r); throw new Error(`Windsor ${r.status}`); }
      const j = await r.json();
      return j.data || [];
    } catch(e) {
      if (noteSubreqError(e)) return [];
      if (i < 2) await sleep(1000*(i+1)); else { console.error('Windsor fail:', e); return []; }
    }
  }
  return [];
}

// Paginated variant of windsorFetch for the all-connectors endpoint. Windsor
// has no offset pagination — it SILENTLY truncates at page_size — so we chunk
// by date and bisect any chunk that comes back at the cap (same strategy as
// azWindsorFetchAll). Without this, a high-cardinality or long-window fetch
// quietly loses rows and undercounts spend.
// chunkDays defaults to the WHOLE range (one request) on purpose. fetchWindsorAds
// runs 3x per /api/data call (current + prior + prior-month), and Cloudflare caps
// subrequests per invocation — pre-chunking by 30 days multiplied those 3 calls
// into dozens and blew the budget, which made ad spend come back empty across the
// dashboard. Starting with a single request keeps the normal case at 1 subrequest;
// the bisect-on-truncation path below still protects windows that actually exceed
// the row cap, so we get the safety without the cost.
async function windsorFetchAll(apiKey, from, to, fields, extra = '', chunkDays = 3650) {
  const addDays = (ds, n) => { const d = new Date(ds + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return fmt(d); };
  const daysBetween = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  const out = [];
  const stack = [];
  let s = from, seed = 0;
  while (s <= to && seed++ < 800) { let e = addDays(s, chunkDays - 1); if (e > to) e = to; stack.push([s, e]); s = addDays(e, 1); }
  let calls = 0;
  while (stack.length && calls++ < 800) {
    const [a, b] = stack.pop();
    const rows = await windsorFetch(apiKey, a, b, fields, extra);
    if (rows.length >= WINDSOR_PAGE_SIZE && a !== b) {
      const mid = addDays(a, Math.floor(daysBetween(a, b) / 2));
      stack.push([a, mid], [addDays(mid, 1), b]);  // truncated → split & retry
    } else {
      // A single day at the cap can't be split any further, so this is the one
      // case where rows are genuinely lost. Never let that pass silently —
      // spend/demos would be undercounted with no visible signal.
      if (rows.length >= WINDSOR_PAGE_SIZE) {
        console.error(`windsorFetchAll: ${a} hit the ${WINDSOR_PAGE_SIZE}-row cap and cannot be split further — data for this day is TRUNCATED (fields: ${fields.slice(0, 120)})`);
      }
      out.push(...rows);
    }
  }
  return out;
}

// Main ad data (guide Section 1)
// Per-connector ad fetch. Each connector is queried on its OWN endpoint with
// only the fields it actually has, then tagged with a `datasource` so
// processAdSpend routes it exactly as before.
//
// WHY NOT /all: that endpoint spans every connected connector with ONE shared
// field list. Connecting Reddit + OpenAI Ads broke it — openai_ads has no
// campaign_name, and neither new connector has
// conversions_submit_application_total / externalwebsiteconversions — so the
// combined query failed, windsorFetch returned [], and every spend figure read
// as a legitimate $0. Scoping /all with a multi-connector param was also
// unproven. This uses azWindsorFetch, the same per-connector call the ad tables
// already rely on, so each connector only ever sees fields it supports and one
// failing connector can never blank the others.
const WINDSOR_AD_SOURCES = [
  // adset_promoted_object names the campaign's REAL optimization target, which is
  // what metaDemos() counts. Verified fan-out-free: it adds no rows to a spend
  // query, unlike custom_conversion_action_name (which multiplied spend ~36x).
  { connector:'facebook',   fields:'date,campaign_name,spend,clicks,impressions,ctr,conversions_submit_application_total,conversions_schedule_total' + META_LEAD_FIELDS + META_CAPI_FIELDS + META_PROMOTED_OBJ_FIELD + META_CONV_ARRAY_FIELD },
  { connector:'google_ads', fields:'date,campaign_name,spend,clicks,impressions,ctr,conversions' },
  { connector:'linkedin',   fields:'date,campaign,spend,clicks,impressions,ctr,externalwebsiteconversions' },
  { connector:'tiktok',     fields:'date,campaign_name,spend,clicks,impressions,ctr,conversions' },
  { connector:'reddit',     fields:'date,campaign_name,spend,clicks,impressions,ctr' },
  { connector:'openai_ads', fields:'date,campaign,spend,clicks,impressions,ctr' },
];
// azWindsorFetchAll, NOT azWindsorFetch: Windsor has no pagination and caps a
// single response at AZ_PAGE_SIZE (5000) rows, returning EARLIEST dates first
// and silently dropping the overflow. At date x campaign grain a month fits
// comfortably, but a Year to Date window (~240 days x every campaign across 6
// connectors) blows past the cap — so YTD showed only early-year ad spend on the
// Detailed, Irfan AND Clinician dashboards, with no error anywhere. FetchAll
// splits the window into date sub-ranges and bisects any range that comes back
// at the cap, so coverage self-adjusts to the account's actual rows/day. Short
// windows still resolve in one request per connector, so MTD is unchanged.
async function fetchWindsorAds(apiKey, from, to) {
  const per = await Promise.all(WINDSOR_AD_SOURCES.map(src =>
    // chunkDays = the WHOLE range on purpose: seed ONE request per connector and
    // let azWindsorFetchAll bisect only the ranges that actually come back at the
    // 5000-row cap. Pre-chunking by a fixed 30/31 days looks equivalent but is
    // not — this runs up to 3x per /api/data call (current + prior + prior-month)
    // across 6 connectors, so a fixed chunk multiplies into dozens of subrequests
    // and exhausts Cloudflare's per-invocation budget, which starves the fetches
    // that run after it (GA4 came back empty, tripping the "some data sources may
    // not have fully loaded" banner). Same reasoning as windsorFetchAll's default.
    azWindsorFetchAll(apiKey, src.connector, from, to, src.fields, 3650)
      .then(rows => (rows || []).map(r => Object.assign({}, r, {
        datasource: src.connector,                          // drives channel routing
        campaign_name: r.campaign_name || r.campaign || '',  // LinkedIn/OpenAI use `campaign`
      })))
      .catch(e => { console.error(`Windsor ad fetch ${src.connector}:`, e.message); return []; })
  ));
  return per.flat();
}


// LinkedIn demo override (guide Section 1 — separate conversion_name fetch)
// LinkedIn counts every conversion action in externalwebsiteconversions, so the
// raw figure mixes demos with webinar signups. We want demos only, matched by the
// conversion action's name.
//
// The action was renamed to LinkedIn's "CAPI -- *" convention, so the old
// 'demo request' match stopped hitting anything and silently zeroed the channel —
// the count is an override, so matching nothing reads as "0 demos", not "unknown".
// Current actions on the account: CAPI -- Demo, CAPI -- Webinar, HubSpot - WebinarSQL.
const LINKEDIN_DEMO_CONVERSIONS = [/capi\s*--\s*demo\b/i, /demo\s*request/i];
// LinkedIn keeps attributing conversions to retired campaign GROUPS long after they
// stop spending: B2Linked's campaigns are paused with no spend in the window yet
// still logged 10 CAPI -- Demo in Aug 1-16, against 2 for the live group. Counting
// them made the channel read 12 where LinkedIn's own UI shows 2 for live campaigns.
// Matched on campaign_group_name — the LinkedIn UI's "Campaign name" column.
const LINKEDIN_EXCLUDED_GROUPS = [/^\s*b2linked\s*$/i];
const isRetiredLinkedInGroup = (g) => LINKEDIN_EXCLUDED_GROUPS.some(re => re.test(g || ''));
async function fetchLinkedInDemos(apiKey, from, to) {
  // Per-connector endpoint, NOT the mixed /all one: conversion_name and
  // externalwebsiteconversions don't exist on every connected connector, and a
  // single unknown field fails the whole /all query — the same failure that
  // emptied ad spend when Reddit and OpenAI Ads were connected.
  // Whole-range seed + bisect-on-cap, same as fetchWindsorAds: one subrequest in
  // the normal case, extra ones only when a range is genuinely truncated.
  const rows = await azWindsorFetchAll(apiKey, 'linkedin', from, to, 'date,campaign_group_name,conversion_name,externalwebsiteconversions', 3650);
  // No rows means the fetch failed or the window is empty. Return null so the
  // caller leaves LinkedIn's own total alone instead of overriding it to zero.
  if (!rows.length) return null;
  let n = 0;
  for (const r of rows) {
    if (isRetiredLinkedInGroup(r.campaign_group_name)) continue;
    if (LINKEDIN_DEMO_CONVERSIONS.some(re => re.test(r.conversion_name || ''))) {
      n += parseInt(r.externalwebsiteconversions) || 0;
    }
  }
  return n;
}

// Top-of-funnel stages for the Clinician Funnel. All four are window-scoped, like
// the rest of that funnel now is — mixing a windowed ad metric with a history CRM
// count would make the conversion rate between them meaningless.
//
// Field choices are measured, not inferred (Windsor, 30 days to 2026-10-05):
//   link_clicks IS a distinct metric from clicks  — 8,601 vs 13,060.
//   conversions_click_join_for_free DOES NOT EXIST: the conversions_<event>
//     pattern only covers GA4 KEY events and this is not one. event_name +
//     event_count do work, and the real names are click_join_for_free_button
//     (3,721) and click_join_for_free_button_alt_no_sample (64) — so the match
//     has to be a CONTAINS, not an equality.
//   page_path matches EXACTLY /clinicians and /for-clinicians; a contains-match
//     on "clinician" also sweeps /clinicians-choice, /clinician-reviews and nine
//     blog posts, roughly doubling the stage.
const CLN_CTA_EVENT_MATCH = 'click_join_for_free';
const CLN_FUNNEL_PAGES = ['/clinicians', '/for-clinicians'];
async function fetchClinicianTopFunnel(apiKey, from, to) {
  const out = { impressions: null, linkClicks: null, clicks: null, pageViews: null, ctaClicks: null };
  try {
    const rows = await azWindsorFetchAll(apiKey, 'facebook', from, to,
      'date,campaign_name,impressions,clicks,link_clicks', 30);
    let im = 0, lc = 0, ck = 0;
    for (const r of rows) {
      if (!isClinicianCampaign(r.campaign_name)) continue;
      im += parseInt(r.impressions) || 0;
      lc += parseInt(r.link_clicks) || 0;   // null on zero-spend campaigns
      ck += parseInt(r.clicks) || 0;
    }
    out.impressions = im; out.linkClicks = lc; out.clicks = ck;
  } catch (e) { console.error('Clinician top-funnel (meta):', e && e.message); }
  // Two separate GA4 calls on purpose: page_path lives in the Page/Screen table
  // and event_name in the Event table, so asking for both at once cross-joins them.
  try {
    const rows = await windsorFetch(apiKey, from, to, 'page_path,screen_page_views', '&connectors=googleanalytics4');
    let n = 0;
    for (const r of rows) {
      if (CLN_FUNNEL_PAGES.indexOf((r.page_path || '').trim()) >= 0) n += parseInt(r.screen_page_views) || 0;
    }
    // Still fetched and shipped, but the funnel no longer has a Page Views
    // stage. Nothing else reads topFunnel.pageViews today — if it stays unused,
    // this GA4 call can go and save a subrequest.
    out.pageViews = n;
  } catch (e) { console.error('Clinician top-funnel (ga4 pages):', e && e.message); }
  try {
    const rows = await windsorFetch(apiKey, from, to, 'event_name,event_count', '&connectors=googleanalytics4');
    let n = 0;
    for (const r of rows) {
      if ((r.event_name || '').indexOf(CLN_CTA_EVENT_MATCH) >= 0) n += parseInt(r.event_count) || 0;
    }
    out.ctaClicks = n;
  } catch (e) { console.error('Clinician top-funnel (ga4 events):', e && e.message); }
  return out;
}


// Kick Off Call No-Show Rate. SUPERSEDED 2026-10-28: the rate is now over
// RESOLVED calls only -- see the return below. Kept for the history:
// it was 1 - (calls given / calls BOOKED in the window).
//
// Per Alex: the denominator is every deal whose clinician_meeting_booked_date
// falls in the window, and the numerator is those recorded as Demo Given. So
// anything that is not a Demo Given counts against the rate — No Show,
// Cancelled Before Demo, still Scheduled, Rescheduled, and a blank attendance
// status alike. That is deliberately BROADER than the previous definition,
// which divided no-shows by no-shows-plus-held and excluded the other four
// states from the denominator entirely.
//
// Two consequences worth knowing, both inherent to the definition:
//   * A call booked inside the window but scheduled to happen AFTER it has not
//     happened yet, so it is counted as not-given and pushes the rate up. The
//     card reports how many of the denominator are still upcoming.
//   * The window is on the BOOKED date, not the deal's create date, so the
//     deals considered are drawn from the full history rather than the page
//     cohort — a deal created in June and booked in September belongs to
//     September.
const CLN_ATT_HELD = ['Demo Given \u2014 Originally Scheduled', 'Demo Given \u2014 Rescheduled'];
const CLN_ATT_PENDING = ['Scheduled', 'Rescheduled'];
function buildClinicianVirtualNoShow(deals, from, to) {
  let booked = 0, given = 0, noShow = 0, pending = 0, cancelled = 0, blank = 0;
  for (const d of (deals || [])) {
    const p = d.properties || {};
    const bk = _clnDayKey(p.clinician_meeting_booked_date);
    if (!bk) continue;
    if (from && bk < from) continue;
    if (to && bk > to) continue;
    booked++;
    const att = (p.clinician_attendance_status || '').trim();
    if (CLN_ATT_HELD.indexOf(att) >= 0) given++;
    else if (att === 'No Show') noShow++;
    else if (CLN_ATT_PENDING.indexOf(att) >= 0) pending++;
    else if (att === 'Cancelled Before Demo') cancelled++;
    else blank++;
  }
  // RESOLVED calls only (Alex, 2026-10-28): No-Show Rate = 1 - given / (given +
  // no show). Calls still Scheduled or Rescheduled have not had their chance
  // yet; the old 1 - given / booked counted every one of them as a no-show
  // (all time: 149 of them, so 64.5% instead of 60%). Cancelled Before Demo and
  // a blank status are neither a call held nor a no-show, so they sit outside
  // both rates and are reported as counts.
  const resolved = given + noShow;
  return {
    booked, given, noShow, pending, cancelled, blank, resolved,
    held: given,                       // kept: the client labels this "given"
    rate: resolved > 0 ? (1 - given / resolved) * 100 : null,
    showRate: resolved > 0 ? (given / resolved) * 100 : null,
  };
}

// GA4 (guide Section 2)
async function fetchGA4(apiKey, from, to) {
  const fields = 'datasource,users,sessions,conversions_click_schedule_demo_button,conversions_hubspot_meeting_booked';
  return windsorFetch(apiKey, from, to, fields, '&connectors=googleanalytics4');
}



// ---------------------------------------------------------------------------
// HubSpot Fetching
// ---------------------------------------------------------------------------
// ─── Subrequest budget ──────────────────────────────────────────────────────
// Cloudflare caps subrequests PER INVOCATION and every fetch in the request
// shares that one pool. A Year to Date load blew it: Windsor alone issues
// ~450 calls (campaigns run for current + prior + priorMonth = 3 windows, and
// Meta creatives chunk at 7 days => 35 chunks/channel across 243 days), which
// starved the HubSpot deal fetches queued alongside them in the same
// Promise.all. The symptom was silent: scheduledContacts came back 1600 while
// pipelineDeals / closedWon / churnedByClose all came back 0, so Key Metrics
// and Signed Brands rendered as zeros instead of erroring.
//
// Two guarantees here:
//  1. HubSpot is never starved by Windsor. Windsor gets a hard call ceiling and
//     degrades the TAIL of very wide ad tables; the deal fetches always run.
//  2. Once the pool IS exhausted, every retry and every bisect is guaranteed to
//     fail too. Before the breaker, one YTD load logged 296 doomed Windsor
//     retries with 1-2s sleeps between them — ~15 minutes of dead waiting
//     against a 180s frontend timeout. Now the first exhaustion stops the rest.
// softFail counts give-ups that leave a GAP in the data without tripping the
// pool breaker: a fetch that burned its retries, or a count that came back null.
// Without it a degraded payload looks healthy and gets cached.
const SUBREQ = { n: 0, windsor: 0, hubspot: 0, kv: 0, exhausted: false, windsorDropped: 0, softFail: 0, creCapped: 0,
  // Connectors Windsor REFUSED outright this run (400/401/403/404: not
  // connected, account removed, field not on the connector), by connector.
  // Not soft failures: retrying cannot help, and counting them let ONE
  // disconnected connector (Reddit and ChatGPT, removed from Windsor
  // 2026-11-12) block every channel's ad data from caching for a day.
  unavail: {},
  // Attempts RESERVED, incremented synchronously the moment a chunk is admitted.
  // SUBREQ.windsor only counts attempts already STARTED, and ~20 chunkers admit
  // their waves synchronously before any of those increments land, so budgeting
  // against it let every chunker admit as though it were the only one. Reserving
  // up-front is what makes the ceiling hold across concurrent chunkers.
  windsorPlanned: 0 };
const WINDSOR_CALL_BUDGET = 700;   // leaves the rest of the pool for HubSpot.
// Raised from 420 after a measured YTD run hit it and dropped chunks on four
// connectors (google_ads, reddit, openai_ads, tiktok). HubSpot peaked at ~102
// subrequests on that same run, so 700 + ~102 + kv still clears the 1000 ceiling.
// Chunks inside one azWindsorFetchAll are independent, so they are fetched in
// bounded-concurrency waves rather than one at a time. A year-wide creative
// window is ~40 chunks per channel (chunkDays=7); serially that is 60s+ per
// channel and the dashboard aborts at 75s. Kept modest because the ~6 channels
// already run their chunkers in parallel, so the real outbound concurrency is
// this times the channel count.
const AZ_CHUNK_CONCURRENCY = 3;
// azWindsorFetch retries up to 3 times and counts EVERY attempt, so one admitted
// chunk can cost 3 subrequests. The budget must reserve the worst case or a
// retry storm walks straight past Cloudflare's 1000-per-invocation ceiling and
// the whole request 503s.
const AZ_MAX_ATTEMPTS = 3;
// Reserved per admitted chunk. Reserving the worst case (3) stopped the
// chunker at a third of the budget and dropped real data; SUBREQ_HARD_MAX is
// what actually prevents the platform-limit 503, so reserve the typical cost.
const AZ_RESERVE_PER_CHUNK = 1;
// Windows whose fetch cost is structural rather than incidental. A Year to Date
// Meta creative fetch alone is ~107k rows over ~54 Windsor calls (~38s measured),
// so these are warmed by the cron below and served from cache; recomputing one
// inside a browser request will always be marginal against its abort.
// MTD is on this list even though it is a SHORT window: short does not mean
// cheap here. The cost is driven by campaign x ad-set x creative cardinality and
// the attribution match, not by the number of days, and MTD measured past the
// dashboard's 75s abort — so every load failed, and because the abort killed the
// request before it could finish, the cache could never populate from a user
// either. Being on this list gets it a cron warm AND the long freshness TTL
// below, which is what breaks that loop. MTD is first so it is warmed before the
// two expensive windows can eat the budget.
// Windows the cron warms, and which therefore get the long cache TTL. allTime
// was dropped 2026-10-08 with the pill that selected it: the cron was paying
// for the slowest precompute of the three on every tick for a window nothing
// could ask for. The API still ACCEPTS allTime (see the handler's OK list) —
// it just is not warmed, so a direct call pays for it live.
const AZ_PRECOMPUTED_WINDOWS = ['mtd', 'ytd'];
// Keys with a background refresh in flight, so concurrent readers do not all
// kick off the same rebuild. Module scope, so it is per-isolate rather than
// global — a best-effort stampede guard, not a lock.
const AZ_REFRESHING = new Set();
// Soft failures the CRON will still cache through. A scheduled warm that throws
// away a 6-minute rebuild over one timed-out sub-fetch leaves the dashboard with
// nothing at all, which is strictly worse than a payload with a small gap. The
// request path stays strict.
const AZ_CRON_SOFTFAIL_TOLERANCE = 5;
// The AD DATA's own version, deliberately NOT API_CACHE_VER. The two cache
// different things: API_CACHE_VER tracks the /api/data and /api/clinician
// payload shapes, which change whenever a dashboard card is added, while this
// tracks the ad-data shape, which almost never changes.
//
// They used to share one constant, which meant any unrelated dashboard change
// invalidated the CRON-WARMED Year to Date and All Time entries — the ones that
// take minutes to rebuild and cannot be computed on the request path. The
// symptom was the Ads section failing to load for up to 20 minutes after every
// deploy that touched an unrelated payload, which reads exactly like the
// timeout bug those precomputes were built to fix.
//
// Bump this ONLY when the ad-data shape changes. A dashboard payload change
// should not cost a cold precompute.
// a2: ad rows now carry the `conversions` array, and Meta/Clinician demos are
// counted from each ad set's own target — a cached a1 payload holds the old
// per-campaign conversion and CPD figures, so it must not be served.
const AZ_DATA_VER = 'a4';   // a4: ad sets keyed by campaign + name (a3: Eastern day boundaries)
// Cloudflare caps CONCURRENT in-flight fetches, and a Response whose body is
// never read never completes — so it holds its slot indefinitely. Past the cap
// the runtime cancels the OLDEST in-flight response to break the deadlock,
// which is the "A stalled HTTP response was canceled to prevent deadlock"
// warning the live log is full of. Every error path that threw straight off a
// Response leaked a body — three times over with retries — and Windsor answers
// 400 for LinkedIn on every single run, so the leak was continuous and the
// victims were other connectors' healthy requests queued behind it.
//
// Call this before throwing or returning off a Response you will not read.
function azDrain(r) {
  try { if (r && r.body && !r.bodyUsed) r.body.cancel(); } catch (_) { /* already gone */ }
  return r;
}
function azCacheKey(win, from, to, vsFrom, vsTo) {
  return 'azdata_resp_' + AZ_DATA_VER + '_' + win + '_' + (from||'') + '_' + (to||'')
       + '_' + (vsFrom||'') + '_' + (vsTo||'');
}
// These aggregate months of history, so a half-hour-old view is accurate enough;
// the short TTL exists for windows that move intraday.
function azCacheTtlMs(win) { return AZ_PRECOMPUTED_WINDOWS.includes(win) ? 1800000 : 120000; }
// Channels that SPENT in the window but came back with no creative rows. The
// creative fetch is capped and swallows errors (it returns [] so the page still
// loads), so one bad run of the facebook connector empties BOTH Meta's and
// Clinician's creative tables while their campaigns and ad sets look fine.
// No cache gate counted that: on 2026-12-01 a Last Month payload with 0 Meta
// creatives against $41.5K of Meta spend was cached and served for an hour,
// and the chat answered "no creative data for November". A fresh run returned
// 46. Read straight off the payload, so the module-global SUBREQ race cannot
// hide it.
function azCreativeHoles(result) {
  const chs = (result && result.channels) || {};
  return Object.keys(chs).filter(c => { const x = chs[c] || {};
    return (x.spend || 0) >= 50 && !((x.creatives || []).length); });
}
// How long a cache entry is KEPT, which is deliberately much longer than how
// long it is considered FRESH. Freshness decides whether to rebuild; retention
// decides whether there is anything to fall back on when the rebuild fails.
// Entries used to be dropped 5 minutes after going stale, so two consecutive
// cron failures — or any deploy that changed the key — left the request path
// with nothing but a rebuild it cannot finish inside the browser's abort.
// Day-old ad data is a far better answer than an error.
const AZ_CACHE_RETAIN_SEC = 86400;
// Last-resort backstop across EVERY connector, checked per attempt. The
// per-connector budget is a plan; this is the thing that cannot be overshot.
const SUBREQ_HARD_MAX = 900;
// Creative grain is the densest fetch, but only on Meta. Start wide and let
// azWindsorFetchAll's existing cap-bisection narrow only the connectors that
// actually need it, instead of charging every connector 40 calls for a year.
const AZ_CREATIVE_CHUNK_DAYS = 30;
// HubSpot requests REFUSED at the HTTP level, kept apart from "the window was
// empty". hsSearch returns its partial results on a non-OK response, so an
// upstream refusal used to reach the banner as a plain 0 — indistinguishable
// from a quiet week. On 2026-10-09 every live HubSpot call came back 403 with
// a Cloudflare body ("error code: 1106", i.e. HubSpot's edge blocking us, not
// HubSpot answering) and the dashboard reported "scheduledContacts 0" with no
// hint that anything had gone wrong.
const HS_ERR = { n: 0, statuses: {}, sample: '', total: 0 };
function noteHsError(status, bodyText) {
  HS_ERR.n++;
  // total is never reset: a long build (Growth Overview) diffs it, and another
  // request's subreqReset zeroing n mid-build would otherwise hide a failure.
  HS_ERR.total = (HS_ERR.total || 0) + 1;
  const k = String(status || 'network');
  HS_ERR.statuses[k] = (HS_ERR.statuses[k] || 0) + 1;
  if (!HS_ERR.sample && bodyText) HS_ERR.sample = String(bodyText).slice(0, 120).replace(/\s+/g, ' ').trim();
}
function hsErrReset() { HS_ERR.n = 0; HS_ERR.statuses = {}; HS_ERR.sample = ''; }
function subreqReset() {
  SUBREQ.n = 0; SUBREQ.windsor = 0; SUBREQ.hubspot = 0; SUBREQ.kv = 0;
  SUBREQ.exhausted = false; SUBREQ.windsorDropped = 0; SUBREQ.softFail = 0; SUBREQ.windsorPlanned = 0;
  SUBREQ.creCapped = 0; SUBREQ.unavail = {};
  hsErrReset();
}
function isSubreqLimit(e) {
  return !!e && /Too many subrequests/i.test(e.message || String(e));
}
// Call on every caught error so one exhaustion trips the breaker for everyone.
function noteSubreqError(e) {
  if (isSubreqLimit(e) && !SUBREQ.exhausted) {
    SUBREQ.exhausted = true;
    console.error(`SUBREQ EXHAUSTED after ~${SUBREQ.n} subrequests (windsor ${SUBREQ.windsor}, hubspot ${SUBREQ.hubspot}) — failing fast from here instead of retrying`);
  }
  return SUBREQ.exhausted;
}
function subreqSummary() {
  return `subrequests ~${SUBREQ.n} (windsor ${SUBREQ.windsor}/${SUBREQ.windsorPlanned} planned, hubspot ${SUBREQ.hubspot}, kv ${SUBREQ.kv})`
    + (SUBREQ.softFail ? `, soft failures: ${SUBREQ.softFail}` : '')
    + (SUBREQ.creCapped ? `, creative fetches capped: ${SUBREQ.creCapped}` : '')
    + (Object.keys(SUBREQ.unavail || {}).length ? `, unavailable connectors: ${Object.entries(SUBREQ.unavail).map(([k, v]) => k + ' ' + v).join(', ')}` : '')
    + (SUBREQ.windsorDropped ? `, windsor chunks dropped at budget: ${SUBREQ.windsorDropped}` : '')
    + (SUBREQ.exhausted ? ' — POOL EXHAUSTED' : '');
}

// Count-only search. HubSpot returns `total` on every search response, so a
// count costs ONE subrequest with limit:1 — hsSearch drops that field and would
// page through every matching record to length-count them instead. Returns null
// (not 0) on failure, so a failed fetch reads as "unknown" and suppresses a
// delta rather than asserting zero.
async function hsCount(token, objectType, filterGroups) {
  const url = `https://api.hubapi.com/crm/v3/objects/${objectType}/search`;
  // HubSpot's SEARCH endpoint is rate limited far more tightly than the rest of
  // the API (a few requests a second per token). Without a retry a throttled
  // count came back null and rendered as an em dash — indistinguishable from
  // "this campaign genuinely has none", which is exactly how the Inquiries
  // column ended up populating for some campaigns and not others. hsSearch has
  // always backed off on 429; this had not.
  for (let attempt = 0; attempt < 3; attempt++) {
    if (SUBREQ.exhausted) { console.warn(`hsCount ${objectType}: skipped, subrequest pool exhausted`); return null; }
    try {
      SUBREQ.n++; SUBREQ.hubspot++;
      const r = await fetch(url, {
        method: 'POST',
        headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ filterGroups, properties: ['hs_object_id'], limit: 1 }),
      });
      if (r.status === 429) { await sleep(250 * (attempt + 1)); continue; }
      if (!r.ok) { azDrain(r); console.error(`hsCount ${objectType} ${r.status}`); return null; }
      const d = await r.json();
      return typeof d.total === 'number' ? d.total : null;
    } catch (e) {
      if (noteSubreqError(e)) return null;
      if (attempt === 2) { console.error('hsCount failed:', e && e.message); return null; }
      await sleep(250 * (attempt + 1));
    }
  }
  SUBREQ.softFail++;
  console.error(`hsCount ${objectType}: still rate limited after retries`);
  return null;
}

async function hsSearch(token, objectType, filterGroups, properties, limit = 200, sorts = [{ propertyName: 'hs_createdate', direction: 'ASCENDING' }], maxPages = 10) {
  const url = `https://api.hubapi.com/crm/v3/objects/${objectType}/search`;
  const all = [];
  let after = null;
  let pages = 0;
  while (true) {
    let lastErr;
    let resp;
    const body = { filterGroups, properties, limit, sorts };
    if (after) body.after = after;
    for (let attempt = 0; attempt < 4; attempt++) {
      if (SUBREQ.exhausted) { lastErr = new Error('subrequest pool exhausted'); break; }
      try {
        SUBREQ.n++; SUBREQ.hubspot++;
        resp = await fetch(url, {
          method: 'POST',
          headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json' },
          body: JSON.stringify(body),
        });
        if (resp.status === 429) {
          // Rate limited — back off and retry
          await sleep(1000 * (attempt + 1));
          continue;
        }
        if (!resp.ok) {
          const _b = await resp.text();
          // A plain-text "error code: NNNN" body is CLOUDFLARE's edge refusing
          // our OUTBOUND request — HubSpot itself always answers in JSON. The
          // response headers are the only way to tell those two apart, so log
          // them: server/cf-ray identify who answered, cf-mitigated names the
          // rule that fired.
          console.error(`HS ${objectType} ${resp.status} after ${pages} page(s) — returning PARTIAL ${all.length} results:`,
            _b.slice(0, 300).replace(/\s+/g, ' '),
            `| server=${resp.headers.get('server')} cf-ray=${resp.headers.get('cf-ray')}`
            + ` cf-mitigated=${resp.headers.get('cf-mitigated')} ct=${resp.headers.get('content-type')}`
            );
          noteHsError(resp.status, _b);
          all.partial = true;   // this caller's own failure flag (HS_ERR is shared by every request)
          return all;
        }
        break; // success
      } catch(e) { lastErr = e; if (noteSubreqError(e)) break; await sleep(500 * (attempt + 1)); }
    }
    if (!resp || !resp.ok) { console.error(`HS ${objectType} search failed after ${pages} page(s) — returning PARTIAL ${all.length}:`, (lastErr && lastErr.message) || lastErr);
      noteHsError(resp ? resp.status : 'network', (lastErr && lastErr.message) || ''); all.partial = true; break; }
    const d = await resp.json();
    all.push(...(d.results || []));
    pages++;
    if (d.paging?.next?.after) after = d.paging.next.after; else break;
    if (all.length >= 10000 || pages >= maxPages) {
      // Truncation is silent otherwise, and with an ASCENDING sort it is the
      // NEWEST records that get dropped — i.e. exactly the recent edits someone
      // would report as "this field is out of date".
      const _dir = (sorts && sorts[0] && sorts[0].direction) || 'ASCENDING';
      console.warn(`hsSearch ${objectType} TRUNCATED at ${all.length} results / ${pages} pages (cap ${maxPages}, hard ceiling 10000) — sorted ${_dir}, so the ${_dir === 'ASCENDING' ? 'NEWEST' : 'OLDEST'} records are missing from this payload`);
      break;
    }
  }
  return all;
}

// Wrap a WINDOW-INDEPENDENT fetch (same result regardless of the page's date
// selector) with a short-lived KV cache.
//
// CORRECTION — this comment used to claim "KV binding reads/writes do NOT count
// against the per-invocation subrequest limit". That is FALSE, and it was the
// premise this entire caching layer was designed on. Every KV get and put costs
// one subrequest from the same pool as a fetch(). A cache hit therefore replaces
// N paginated subrequests with ONE, not with zero — still a large win for N>1,
// but it means adding "free" cache keys makes the ceiling WORSE, and a bundle of
// M values belongs under ONE key rather than M. Falls back to a live fetch whenever
// KV is unavailable, the entry is missing/expired, or parsing fails, so it can
// never serve stale-forever or break the response.
function kvOp() { SUBREQ.n++; SUBREQ.kv = (SUBREQ.kv || 0) + 1; }
async function kvCachedFetch(env, key, ttlSec, fetchFn, fallback) {
  // staleData remembers the last cached payload even if expired, so a later
  // live-fetch failure degrades to stale data instead of crashing the handler.
  let staleData = (fallback !== undefined ? fallback : null);
  if (env && env.CONTENT_STORE) {
    try {
      kvOp();
      const raw = await env.CONTENT_STORE.get(key);
      if (raw) {
        const parsed = JSON.parse(raw);
        if (parsed && typeof parsed.t === 'number') {
          staleData = parsed.data;
          if ((Date.now() - parsed.t) < ttlSec * 1000) return parsed.data;
        }
      }
    } catch (e) { /* fall through to live fetch */ }
  }
  let data;
  try {
    data = await fetchFn();
  } catch (e) {
    // Live fetch failed (e.g. subrequest budget). Serve stale/fallback rather
    // than bubbling up — a degraded card beats a dead dashboard.
    console.error('kvCachedFetch live fetch failed for ' + key + ':', e && e.message);
    return staleData;
  }
  if (env && env.CONTENT_STORE) {
    try {
      const blob = JSON.stringify({ t: Date.now(), data });
      // KV value hard limit is 25 MB — skip caching anything near it rather
      // than letting the put reject.
      kvOp();
      // expirationTtl, matching kvCachedFetchNE. Without it an entry lives in
      // KV forever, and since an EXPIRED entry is served verbatim whenever a
      // rebuild throws - without refreshing its timestamp - a bad payload had
      // no way to age out at all.
      if (blob.length < 20 * 1024 * 1024) await env.CONTENT_STORE.put(key, blob, { expirationTtl: Math.max(ttlSec * 6, 3600) });
    } catch (e) { /* non-fatal — caching is best-effort */ }
  }
  return data;
}

// Like kvCachedFetch, but for WINDOW-STABLE list fetches (prior / last-month
// periods are PAST and don't change) that must NEVER cache an empty result —
// an empty array almost always means a failed/rate-limited fetch, not "no
// data", and caching it would blank out vs-prior / vs-LM deltas for the TTL.
// Caches only non-empty arrays; on an empty/failed live fetch, serves the last
// good cached value (even if past the freshness window — past data is stable).
async function kvCachedFetchNE(env, key, ttlSec, fetchFn) {
  let stale = null;
  if (env && env.CONTENT_STORE) {
    try {
      kvOp();
      const raw = await env.CONTENT_STORE.get(key);
      if (raw) {
        const p = JSON.parse(raw);
        if (p && Array.isArray(p.data) && p.data.length) {
          stale = p.data;
          if (typeof p.t === 'number' && (Date.now() - p.t) < ttlSec * 1000) return p.data;
        }
      }
    } catch (e) { /* fall through to live fetch */ }
  }
  let data;
  try { data = await fetchFn(); } catch (e) { return stale || []; }
  if (Array.isArray(data) && data.length) {
    if (env && env.CONTENT_STORE) {
      kvOp();
      try { const blob = JSON.stringify({ t: Date.now(), data }); if (blob.length < 20*1024*1024) await env.CONTENT_STORE.put(key, blob, { expirationTtl: Math.max(ttlSec*6, 3600) }); } catch (e) { /* best-effort */ }
    }
    return data;
  }
  // Live fetch came back empty (likely a transient failure) — prefer the last
  // good cached value over an empty set so deltas stay populated.
  return (stale && stale.length) ? stale : (data || []);
}

// A Lookalike-audience campaign, by name. Live clinician and brand campaigns
// spell it "2% Lookalikes" ("S01 - TOF - Clinician Targeting - 2% Lookalikes"),
// so the plural and the percentage prefix both have to pass. 'lal' is matched
// only as a whole word — unanchored it hits "LALxyz" and, worse, nothing in
// the current naming needs it, so it is there for future shorthand rather than
// for anything live.
const CLN_LOOKALIKE_RE = /look-?alike|\blal\b/i;
function isLookalikeCampaign(name) { return CLN_LOOKALIKE_RE.test(String(name || '')); }

// Some clinician ads tag utm_campaign with the Meta campaign ID instead of its
// name. Measured 2026-11-09: the Dermatologists campaign reached 102 contacts,
// 70 of them tagged '120253712026790502' and only 32 by name — a name-only
// match misses two thirds of its inquiries. No other clinician campaign does
// this today; add the next ID here (Windsor's facebook `campaign_id` field
// gives the mapping).
const CLINICIAN_CAMPAIGN_ID_NAMES = {
  '120253712026790502': 'S01 - TOF - Dermatologists - CAPI',
};
function resolveUtmCampaign(v) {
  const s = String(v || '').trim();
  return CLINICIAN_CAMPAIGN_ID_NAMES[s] || s;
}
// The Key Metrics cost cards split clinician spend and the contacts it bought
// three ways (2026-11-09): Dermatology campaigns, Lookalike campaigns, and the
// core rest. ONE classifier for both sides, so a campaign's spend and its
// contacts always land in the same bucket. Derm wins over Lookalike, so a future
// "Dermatologists - Lookalikes" campaign is costed as Derm.
function isDermCampaign(name) { return /dermatolog/i.test(String(name || '')); }
// A "Derm" inquiry / sign up on the Key Metrics cards and the Trend Analysis
// Dermatology cost: a DERMATOLOGIST who came from a Dermatology campaign
// (Alex, 2026-11-10). Nov 1-10 the campaign brought 118 contacts, but only 80
// were dermatologists, and 21 more dermatologists came from other campaigns;
// counting either side alone made the two sections disagree.
function isDermCampaignDermatologist(seg, specialty) {
  return seg === 'derm' && specialty === 'Dermatology';
}
function clnCampaignSegment(name) {
  const n = resolveUtmCampaign(name);
  if (isDermCampaign(n)) return 'derm';
  if (isLookalikeCampaign(n)) return 'lal';
  return 'core';
}

// Demos Booked = contacts created in window with date_demo_booked set (guide Section 3)
// Windsor date clamp — don't query before ad data exists
function wFrom(dateStr) { return dateStr < WINDSOR_EPOCH ? WINDSOR_EPOCH : dateStr; }

// Filter deals: exclude Paused, Churned, and Never Implemented - Churned
// Keeps: Paying, Signed, and empty/unset (new pipeline deals not yet categorized)
// A PILOT brand is a signed deal whose Pilot Waitlist Status is filled in --
// any of its four values (Alex, 2026-10-28). The Revenue Outcome card leaves
// them out unless "Include Pilot Brands" is ticked. Deal property, enumeration;
// verified against the live HubSpot property 2026-10-28 (12 closed-won deals,
// all closed Oct 22-28 2026).
function isPilotBrand(deal) {
  // The APP decides when markAppPilots has run on this deal (Alex, 2026-11-12:
  // HubSpot's Pilot Waitlist Status missed 16 of November's 34 pilots). The
  // HubSpot field is the fallback only when the app could not be read.
  if (deal && typeof deal._appPilot === 'boolean') return deal._appPilot;
  return !!String((deal && deal.properties && deal.properties.pilot_waitlist_status) || '').trim();
}
// ── App-based pilot deals (Revenue Outcome, 2026-11-12) ──────────────────────
// A closed-won deal is a PILOT deal when its brand has an app pilot whose fee
// was PAID and that has not rolled over -- the same rule as the BD Tracker's
// Excluding Pilots / Pilots Only toggle (worker bdAppBrand pilotPaid, page
// _baPilotDealIds). The brand is found the way the BD Tracker joins: any HubSpot
// company the deal is associated with is the brand's hubspot_company_id, else
// the deal's name equals the brand's (same normalisation as _baNorm). Demo
// brands are left out. Live via Grafana when GRAFANA_TOKEN is set, else the
// nightly Metabase copy.
const APP_PILOT_SQL_PG = `SELECT DISTINCT hb.id AS "ID", hb.hubspot_company_id::text AS "HC", hb.name AS "NM"
FROM pilots p JOIN subscriptions s ON s.id = p.subscription_id JOIN health_brands hb ON hb.id = s.health_brand_id
WHERE p.deposit_paid_at IS NOT NULL AND p.status <> 'rolled_over' AND COALESCE(hb.demo, FALSE) = FALSE`;
const APP_PILOT_SQL_SF = `SELECT DISTINCT hb.ID AS ID, hb.HUBSPOT_COMPANY_ID::VARCHAR AS HC, hb.NAME AS NM
FROM STAGING.STG_PILOTS p JOIN STAGING.STG_SUBSCRIPTIONS s ON s.ID = p.SUBSCRIPTION_ID JOIN STAGING.STG_BRANDS hb ON hb.ID = s.HEALTH_BRAND_ID
WHERE p.DEPOSIT_PAID_AT IS NOT NULL AND p.STATUS <> 'rolled_over' AND COALESCE(hb.DEMO, FALSE) = FALSE`;
const APP_PILOT_TEST_BRANDS = ['FrontrowMD Demo Account', 'Vincent', "Lane's 6/3 Test", 'Example Brand Name'];   // = BD_APP_TEST_BRANDS
function appPilotNorm(v) {
  let t = String(v || '');
  try { t = t.normalize('NFKD'); } catch (e) {}
  t = t.replace(/[\u0300-\u036f]/g, '').toLowerCase().trim().replace(/&/g, ' and ');
  t = t.replace(/\.(com|co|io|net|us)$/, '').replace(/\(restart\)|-\s*new deal\b/g, '').replace(/[^a-z0-9 ]+/g, ' ');
  const k = t.split(/\s+/).filter(Boolean);
  while (k.length && ['inc', 'llc', 'co', 'corp', 'ltd', 'incorporated', 'company'].indexOf(k[k.length - 1]) >= 0) k.pop();
  return k.join('');
}
// The BD Tracker's hand-reviewed joins (BD_APP_JOIN_CO / BD_APP_JOIN_DEAL in
// bd-dashboard.html: HubSpot company or deal id -> app brand ids), read out of
// the bundled page so there is ONE copy. A deal is joined through them exactly
// as _baJoin does: its own id first, else any of its companies.
let _APP_JOINS = null;
function appJoinTables() {
  if (_APP_JOINS) return _APP_JOINS;
  const read = (name) => {
    const out = {};
    try {
      const m = new RegExp('var ' + name + '=\\{([\\s\\S]*?)\\n\\};').exec(typeof BD_HTML === 'string' ? BD_HTML : '');
      if (m) for (const x of m[1].matchAll(/'(\d+)':\[([\d,\s]+)\]/g)) out[x[1]] = x[2].split(',').map(v => v.trim()).filter(Boolean);
    } catch (e) {}
    return out;
  };
  _APP_JOINS = { co: read('BD_APP_JOIN_CO'), deal: read('BD_APP_JOIN_DEAL') };
  return _APP_JOINS;
}
async function fetchAppPilotKeys(env) {
  let rows = null;
  if (env && env.GRAFANA_TOKEN) {
    try { rows = await grafanaQuery(env, APP_PILOT_SQL_PG); }
    catch (e) { console.error('App pilots: Grafana failed, using the nightly copy:', String((e && e.message) || e).split(env.GRAFANA_TOKEN).join('[token]').slice(0, 200)); }
  }
  if (!rows) rows = await mbQuery(env, APP_PILOT_SQL_SF);
  const hc = new Set(), nm = new Set(), ids = new Set();
  for (const r of rows || []) {
    if (APP_PILOT_TEST_BRANDS.indexOf(String(r.NM || '').trim()) >= 0) continue;
    if (r.ID != null) ids.add(String(r.ID));
    if (r.HC) hc.add(String(r.HC));
    const n = appPilotNorm(r.NM); if (n) nm.add(n);
  }
  return { hc, nm, ids };
}
// Deal id -> associated company ids (HubSpot v4 batch read, 100 a call).
async function fetchDealCompanyIds(token, ids) {
  const out = {};
  for (let i = 0; i < ids.length; i += 100) {
    const batch = ids.slice(i, i + 100);
    let r;
    for (let a = 0; a < 3; a++) {   // a 429 or 5xx is retried, twice, before it counts as failed
      if (a) await new Promise(res => setTimeout(res, 600 * a));
      SUBREQ.n++; SUBREQ.hubspot++;
      r = await fetch('https://api.hubapi.com/crm/v4/associations/deals/companies/batch/read', {
        method: 'POST', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ inputs: batch.map(id => ({ id: String(id) })) }),
      });
      if (r.ok || !(r.status === 429 || r.status >= 500)) break;
    }
    if (!r.ok) { const t = await r.text(); throw new Error('deal-company associations ' + r.status + ': ' + t.slice(0, 120)); }
    const j = await r.json();
    for (const x of (j.results || [])) {
      const id = x.from && x.from.id; if (!id) continue;
      out[String(id)] = (x.to || []).map(t => String(t.toObjectId != null ? t.toObjectId : t.id));
    }
  }
  return out;
}
// Marks every deal in the given lists with _appPilot (true/false). On any
// failure the deals stay unmarked, so isPilotBrand falls back to HubSpot's
// field, and the reason is returned (never thrown: revenue must still render).
async function markAppPilots(env, token, lists) {
  const deals = [].concat(...lists.filter(Boolean));
  if (!deals.length) return { ok: true, n: 0 };
  try {
    const [keys, comps] = await Promise.all([
      fetchAppPilotKeys(env),
      fetchDealCompanyIds(token, Array.from(new Set(deals.map(d => String(d.id))))),
    ]);
    let n = 0;
    for (const d of deals) {
      const cs = comps[String(d.id)] || [];
      // Hand-reviewed join first (it overrides the company, as in _baJoin).
      const jt = appJoinTables();
      const rv = jt.deal[String(d.id)] || cs.map(c => jt.co[c]).find(Boolean);
      const pil = rv ? rv.some(id => keys.ids.has(String(id)))
        : (cs.some(c => keys.hc.has(c)) || keys.nm.has(appPilotNorm(d.properties && d.properties.dealname)));
      d._appPilot = pil; if (pil) n++;
    }
    return { ok: true, n };
  } catch (e) {
    console.error('markAppPilots failed, falling back to Pilot Waitlist Status:', (e && e.message) || e);
    return { ok: false, error: String((e && e.message) || e).slice(0, 160) };
  }
}
function filterActiveBrands(deals) {
  return deals.filter(d => {
    const bs = (d.properties?.brand_status || '').toLowerCase();
    if (!bs) return true; // keep deals with no brand_status (new pipeline deals)
    return bs === 'paying' || bs === 'signed';
  });
}


// hsSearch defaults to 10 pages x 200 = 2000 rows. That comfortably covers a
// month, but a Year to Date (or All Time) window blows straight past it and the
// overflow is dropped silently — and because the default sort is ASCENDING it is
// the MOST RECENT records that vanish, so YTD looked like it was missing its
// latest months. Scale the page budget with the window length: a month-or-less
// window keeps exactly today's 10 pages (no extra latency on the common path),
// YTD gets the full 50 (= 10,000, HubSpot's own hard search ceiling).
function pagesForWindow(from, to, base = 10, max = 25) {
  if (!from || !to) return base;
  const a = new Date(String(from) + 'T00:00:00Z'), b = new Date(String(to) + 'T00:00:00Z');
  if (isNaN(a) || isNaN(b)) return base;
  const days = Math.max(1, Math.round((b - a) / 86400000) + 1);
  return Math.min(max, Math.max(base, Math.ceil(days / 31) * base));
}
async function fetchScheduledContacts(token, from, to) {
  const fMs = String(toMsET(from));
  const tMs = String(toMsET(to, true));
  // Two ORed filter groups:
  //   1. Contacts who booked a meeting (date_demo_booked SET) in the window.
  //      This is the canonical "demos booked" population.
  //   2. Contacts in the user's "Webinar Registrations" segment
  //      (hs_object_source_detail_1 = "Livestorm Webinars") created in the
  //      window. These typically don't carry date_demo_booked but should
  //      still surface as the "Webinar" pie slice. processScheduledContacts
  //      bucket-maps them into Very Small and skips them from byDay /
  //      byDayScale / total per the dashboard spec.
  return hsSearch(token, 'contacts', [
    {
      filters: [
        { propertyName: 'createdate', operator: 'GTE', value: fMs },
        { propertyName: 'createdate', operator: 'LTE', value: tMs },
        { propertyName: 'date_demo_booked', operator: 'HAS_PROPERTY' },
      ],
    },
    {
      filters: [
        { propertyName: 'createdate', operator: 'GTE', value: fMs },
        { propertyName: 'createdate', operator: 'LTE', value: tMs },
        { propertyName: 'hs_object_source_detail_1', operator: 'EQ', value: 'Livestorm Webinars' },
      ],
    },
  ], ['createdate', 'date_demo_booked', 'email', 'website', 'company', 'average_monthly_web_traffic', 'hs_object_source_detail_1',
      // Acquisition: powers the Detailed Dashboard's "Demo Acquisition" donut.
      'utm_source', 'utm_medium', 'utm_campaign'],
     200, [{ propertyName: 'createdate', direction: 'ASCENDING' }], pagesForWindow(from, to));
}

// Contacts for Demo Quality — matched to deals by company name
async function fetchContactsForDQ(token, from, to) {
  return hsSearch(token, 'contacts', [{
    filters: [
      { propertyName: 'date_demo_booked', operator: 'GTE', value: String(toMsUTC(from)) },
      { propertyName: 'date_demo_booked', operator: 'LTE', value: String(toMsUTC(to, true)) },
    ],
  }, {
    // Webinar registrants created in the window (have webinar_date) so the Demo
    // Quality table's webinar rows can match their contact (Webinar Date / Webinar columns).
    filters: [
      { propertyName: 'createdate', operator: 'GTE', value: String(toMsET(from)) },
      { propertyName: 'createdate', operator: 'LTE', value: String(toMsET(to, true)) },
      { propertyName: 'webinar_date', operator: 'HAS_PROPERTY' },
    ],
  }], ['date_demo_booked', 'firstname', 'lastname', 'email', 'website', 'company', 'role_at_company',
       'hs_sales_email_last_opened', 'hs_sales_email_last_clicked', 'hs_sales_email_last_replied',
       'notes_last_contacted', 'hs_sequences_is_enrolled', 'hs_latest_sequence_enrolled',
       'hs_latest_sequence_enrolled_date',
       'average_monthly_web_traffic', 'sl_last_demo_name', 'sl_last_demo_completion_percent',
       'webinar_date', 'webinar_has_attended']);
}

// Webinar-stage deals (Webinar Registered / Webinar Attended) created in the
// window. They have no demo date so they're NOT caught by fetchPipelineDeals;
// surfaced as extra rows on the Demo Quality TABLE only (kept out of demo metrics).
async function fetchWebinarStageDeals(token, from, to) {
  return hsSearch(token, 'deals', [{
    filters: [
      { propertyName: 'dealstage', operator: 'IN', values: ['3741686470', '3741686471'] },
      { propertyName: 'createdate', operator: 'GTE', value: String(toMsET(from)) },
      { propertyName: 'createdate', operator: 'LTE', value: String(toMsET(to, true)) },
    ],
  }], ['dealname','dealstage','date_demo_booked','demo_attendance_status','demo_qualification_outcome','rescheduled_meeting_date','disqualification_reason','createdate','hs_createdate','hubspot_owner_id','utm_source','utm_medium','utm_campaign','utm_content','brand_status','average_monthly_web_traffic__cloned_'],
  200, [{ propertyName: 'createdate', direction: 'DESCENDING' }], 10);
}

// Pipeline deals (guide Section 4 — multiple filterGroups OR)
async function fetchPipelineDeals(token, from, to, opts = {}) {
  // date_demo_booked is a DATE property stored at midnight UTC — use UTC boundaries
  const fMsDate = String(toMsUTC(from)), tMsDate = String(toMsUTC(to, true));
  // hs_createdate is a datetime property — use ET boundaries
  const fMsET = String(toMsET(from)), tMsET2 = String(toMsET(to, true));
  // Pagination & sort can be overridden by callers fetching wide windows where
  // hsSearch's default (200 × 10 pages = 2000) is at risk of capping — e.g.
  // the 4-month Sign-Up Rate cohort fetch. Default sort (hs_createdate ASC)
  // truncates from the newest end if the cap is hit, which silently drops the
  // most recent months. Cohort callers should pass DESC sort + bumped maxPages.
  const limit = opts.limit ?? 200;
  const sorts = opts.sorts ?? [{ propertyName: 'hs_createdate', direction: 'ASCENDING' }];
  const maxPages = opts.maxPages ?? pagesForWindow(from, to);
  const deals = await hsSearch(token, 'deals', [
    { filters: [
      { propertyName: 'date_demo_booked', operator: 'GTE', value: fMsDate },
      { propertyName: 'date_demo_booked', operator: 'LTE', value: tMsDate },
    ]},
    { filters: [
      // Rescheduled deals: include if rescheduled_meeting_date falls in window
      // (catches deals originally booked outside the window but rescheduled into it).
      // rescheduled_meeting_date is a DATE property — use UTC boundaries (same as date_demo_booked).
      { propertyName: 'rescheduled_meeting_date', operator: 'GTE', value: fMsDate },
      { propertyName: 'rescheduled_meeting_date', operator: 'LTE', value: tMsDate },
    ]},
    { filters: [
      // New fields: catch deals marked as missed-but-no-date in the create window
      { propertyName: 'demo_attendance_status', operator: 'IN', values: ['No Show', 'Cancelled before demo'] },
      { propertyName: 'hs_createdate', operator: 'GTE', value: fMsET },
      { propertyName: 'hs_createdate', operator: 'LTE', value: tMsET2 },
    ]},
  ], ['dealname','date_demo_booked','demo_given_date','demo_given__status','demo_attendance_status','demo_qualification_outcome','rescheduled_meeting_date','disqualification_reason','dealstage','amount','closedate','createdate','hs_createdate','hubspot_owner_id','utm_source','utm_medium','utm_campaign','utm_content','brand_status','average_monthly_web_traffic__cloned_'], limit, sorts, maxPages);
  const out = [...new Map(deals.map(d => [d.id, d])).values()]; // dedup
  if (deals.partial) out.partial = true;
  return out;
}

// Pipeline-agnostic "won" deals by closedate. Uses HubSpot's hs_is_closed_won
// computed property so custom-pipeline won stages (e.g. an Onboarding pipeline)
// are picked up alongside the default 'closedwon' stage. Used by Irfan MTD/Last14.
async function fetchAnyWonDealsByCloseDate(token, from, to) {
  return hsSearch(token, 'deals', [{
    filters: [
      { propertyName: 'hs_is_closed_won', operator: 'EQ', value: 'true' },
      { propertyName: 'closedate', operator: 'GTE', value: String(toMsET(from)) },
      { propertyName: 'closedate', operator: 'LTE', value: String(toMsET(to, true)) },
    ],
  }], ['amount','closedate','hs_createdate','hs_v2_date_entered_closedwon','utm_source','utm_medium','utm_campaign','utm_content','hubspot_owner_id','brand_status','average_monthly_web_traffic__cloned_','average_monthly_web_traffic','dealstage','dealname']);
}

// Pipeline-agnostic "won" deals by hs_v2_date_entered_closedwon (the timestamp HubSpot
// stamps when a deal enters a closed-won stage). Catches deals whose user-editable
// `closedate` falls outside the window but which entered won inside it.
async function fetchAnyWonDealsByEnteredWon(token, from, to) {
  return hsSearch(token, 'deals', [{
    filters: [
      { propertyName: 'hs_is_closed_won', operator: 'EQ', value: 'true' },
      { propertyName: 'hs_v2_date_entered_closedwon', operator: 'GTE', value: String(toMsET(from)) },
      { propertyName: 'hs_v2_date_entered_closedwon', operator: 'LTE', value: String(toMsET(to, true)) },
    ],
  }], ['amount','closedate','hs_createdate','hs_v2_date_entered_closedwon','utm_source','utm_medium','utm_campaign','utm_content','hubspot_owner_id','brand_status','average_monthly_web_traffic__cloned_','average_monthly_web_traffic','dealstage','dealname']);
}

// Deals by date_demo_booked (single filter, no OR groups). Used by the
// Sign-Up Rate cohort builder. fetchPipelineDeals's three OR groups create
// duplicate hits that inflate the raw count against hsSearch's 10k hard cap,
// silently dropping deals on wide (4-month) cohort windows.
async function fetchCohortDealsByBookedDate(token, from, to) {
  return hsSearch(token, 'deals', [{
    filters: [
      { propertyName: 'date_demo_booked', operator: 'GTE', value: String(toMsUTC(from)) },
      { propertyName: 'date_demo_booked', operator: 'LTE', value: String(toMsUTC(to, true)) },
    ],
  }], ['dealname','date_demo_booked','demo_attendance_status','demo_qualification_outcome','dealstage','amount','closedate','hs_createdate','hubspot_owner_id','brand_status'],
  200, [{ propertyName: 'date_demo_booked', direction: 'DESCENDING' }], 50);
}

// Sign-Up Rate cohort fetch: ONE query per cohort month, SEQUENTIAL.
// A single 4-month wide query hits HubSpot's 10k hard limit on busy
// pipelines and silently drops one end of the window. Running 4 parallel
// queries can hit rate limits or CF subrequest budget at the wrong moment
// and individual months fail silently — so we go sequential. Total cost
// for ~250 demos/month is 4 × 1-2 page requests = 4-8 HTTP calls, fast
// enough not to matter.
// Returns { union: Deal[], perMonth: { [label]: count } } so the caller
// can surface the per-cohort fetched count to the dashboard.
async function fetchCohortDealsPerMonth(token, cohortMonths) {
  // FULLY SEQUENTIAL cohort fetch via fetchPipelineDeals. Every previous
  // attempt at parallel (or chunked parallel) has eventually overlapped
  // with HubSpot's 100req/10s rate-limit budget and silently dropped
  // older-month queries. Sequential with small gaps is the bulletproof
  // path:
  //
  //   • fetchPipelineDeals is the proven helper used by cPipe/pPipe/
  //     pmPipe; its 3-OR-filterGroup query shape paginates reliably
  //     past the 200-deal page cap that single-filter queries hit.
  //   • One month at a time means no overlapping page fetches against
  //     HubSpot's rate counter.
  //   • Each month gets up to 3 attempts with growing backoff (0/600/
  //     1200ms) if it returns empty or errors. Empty-after-retry means
  //     either the month is genuinely empty OR HubSpot triple-dropped
  //     it — surfaced to the dashboard via perMonthStatus.
  //   • 250ms gap between months further decays the rate counter.
  //
  // Total worst-case wall-clock: ~4 months × (1.5s avg fetch + retries)
  // ≈ 12-18s. CF Workers Paid has no fixed wall-clock cap for HTTP
  // handlers — only the 30s CPU-time limit, and time spent awaiting
  // fetches doesn't count toward that.

  const map = new Map();
  const perMonth = {};
  const perMonthStatus = {};
  const MAX_ATTEMPTS = 3;
  const BACKOFFS = [0, 600, 1200]; // ms before each attempt

  console.log(`SignUp cohort fetch (sequential via fetchPipelineDeals, ${cohortMonths.length} months)`);
  for (const cm of cohortMonths) {
    let arr = [];
    let status = 'empty';
    let lastErr = null;
    for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      if (BACKOFFS[attempt] > 0) await sleep(BACKOFFS[attempt]);
      try {
        // maxPages capped at 5 (1000-deal headroom per cohort, well above
        // any realistic single-month size). Lower cap keeps the SignUp
        // cohort fetch's own subrequest cost predictable so we don't blow
        // the CF Workers per-request budget on a single month.
        const candidate = await fetchPipelineDeals(token, cm.from, cm.to, { maxPages: 5 });
        if (candidate && candidate.length > 0) {
          arr = candidate;
          status = attempt === 0 ? 'ok' : 'ok-retry';
          break;
        }
        // Empty result — try again unless this was the last attempt
        status = 'empty';
      } catch(e) {
        status = 'failed';
        lastErr = e;
        console.warn(`SignUp ${cm.label} attempt ${attempt+1} threw:`, e.message);
      }
    }
    if (status === 'empty' && lastErr) status = 'failed-retry';
    perMonth[cm.label] = arr.length;
    perMonthStatus[cm.label] = status;
    for (const d of arr) map.set(d.id, d);
    console.log(`SignUp ${cm.label} (${cm.from}..${cm.to}): ${arr.length} deals [${status}]`);
    // Small gap before the next month's fetches start — lets HubSpot's
    // rate counter decay so we don't accumulate pressure.
    await sleep(250);
  }
  console.log(`SignUp cohort union: ${map.size} unique across ${Object.keys(perMonth).length} months`);
  return { union: [...map.values()], perMonth, perMonthStatus };
}

// Closed-won deals by closedate (guide Section 5).
// Filters on the default-pipeline 'closedwon' stage. We deliberately do NOT
// use the pipeline-agnostic hs_is_closed_won = true here: that matches every
// won deal across ALL pipelines (including the entire active customer base in
// the Onboarding pipeline), which paginates into many more pages per call.
// Since this helper runs 3-4× per /api/data invocation, the broad filter blew
// past Cloudflare's per-invocation subrequest budget and broke every page.
// The one-deal discrepancy vs. the Irfan Dashboard (which uses the broader
// filter) is handled separately/lightly — see note in processDataRequest.
async function fetchClosedWonDeals(token, from, to) {
  return hsSearch(token, 'deals', [{
    filters: [
      { propertyName: 'dealstage', operator: 'EQ', value: 'closedwon' },
      { propertyName: 'closedate', operator: 'GTE', value: String(toMsET(from)) },
      { propertyName: 'closedate', operator: 'LTE', value: String(toMsET(to, true)) },
    ],
  }], ['amount','closedate','hs_createdate','utm_source','utm_medium','utm_campaign','utm_content','hubspot_owner_id','brand_status','average_monthly_web_traffic__cloned_','average_monthly_web_traffic',
        // Pilot brands: Revenue Outcome. The app decides (markAppPilots, which
        // also matches on dealname); this field is the fallback.
        'pilot_waitlist_status', 'dealname'],
     200, [{ propertyName: 'hs_createdate', direction: 'ASCENDING' }], pagesForWindow(from, to));
}

// Deals that reached a Churned stage (Churned / Churned Onboarding) but still
// carry a Close Date in the window. Added to the Marketing Funnel "Signed
// Brands" count so brands that signed in-period and later churned are still
// counted (Close Date basis, per request — churned deals often have closedate
// cleared, so this only recovers the ones that retained it).
async function fetchChurnedByCloseDate(token, from, to) {
  return hsSearch(token, 'deals', [{
    filters: [
      { propertyName: 'dealstage', operator: 'IN', values: ['3453925110','3517067985'] },
      { propertyName: 'closedate', operator: 'GTE', value: String(toMsET(from)) },
      { propertyName: 'closedate', operator: 'LTE', value: String(toMsET(to, true)) },
    ],
  }], ['amount','closedate','brand_status','dealstage'],
     200, [{ propertyName: 'hs_createdate', direction: 'ASCENDING' }], pagesForWindow(from, to));
}

// Deals by hs_createdate — for Demo Quality table (shows deals created/booked in the window)
async function fetchDealsByCreateDate(token, from, to) {
  const fMs = String(toMsET(from)), tMs = String(toMsET(to, true));
  const deals = await hsSearch(token, 'deals', [
    { filters: [
      { propertyName: 'hs_createdate', operator: 'GTE', value: fMs },
      { propertyName: 'hs_createdate', operator: 'LTE', value: tMs },
      { propertyName: 'date_demo_booked', operator: 'HAS_PROPERTY' },
    ]},
  ], ['dealname','date_demo_booked','demo_given_date','demo_given__status','demo_attendance_status','demo_qualification_outcome','dealstage','amount','closedate','hs_createdate','hubspot_owner_id','utm_source','utm_medium','utm_campaign','utm_content','brand_status'], 100);
  return [...new Map(deals.map(d => [d.id, d])).values()];
}

async function fetchOwners(token) {
  const map = {};
  let after = '';
  for (let p = 0; p < 10; p++) {
    const r = await fetch(`https://api.hubapi.com/crm/v3/owners?limit=100${after?'&after='+after:''}`, { headers: { 'Authorization': `Bearer ${token}` } });
    if (!r.ok) { azDrain(r); break; }
    const d = await r.json();
    for (const o of (d.results||[])) map[o.id] = [o.firstName, o.lastName].filter(Boolean).join(' ') || o.email || o.id;
    if (d.paging?.next?.after) after = d.paging.next.after; else break;
  }
  return map;
}

// Batch fetch contact website URLs for an array of deals
// ---------------------------------------------------------------------------
// Processing — Ad Spend (guide Section 1)
// ---------------------------------------------------------------------------
// Which channel a Windsor ad row belongs to, or '' when the row is not an ad row
// at all (GA4 rows ride the same array). ONE mapper, so every aggregation over
// these rows — processAdSpend's channel table and totals, and the Brand trend
// series — agrees on what a channel is and therefore on what KPI_EXCLUDED_CHANNELS
// takes out. A second copy of this if-chain is how the trend's Ad Spend would
// quietly stop matching the Ad Spend tile above it.
function windsorRowChannel(row) {
  const ds = ((row && row.datasource) || '').toLowerCase();
  if (!ds || /googleanalytics/.test(ds)) return '';
  const camp = (row.campaign_name || '');
  // Clinician Targeting campaigns are their own channel, not Meta.
  if (/facebook|meta|fb|ig|instagram/.test(ds)) return isClinicianCampaign(camp) ? 'clinician' : 'meta';
  if (/linkedin/.test(ds)) return 'linkedin';
  if (/tiktok/.test(ds)) return 'tiktok';
  if (/reddit/.test(ds)) return 'reddit';
  // Windsor's datasource for OpenAI Ads is literally "openai_ads" — match on
  // the substring, not an exact "openai"/"chatgpt".
  if (/openai|chatgpt/.test(ds)) return 'chatgpt';
  if (/google/.test(ds)) return /\byt\b|youtube/i.test(camp) ? 'youtube' : 'google';
  return '';
}
function processAdSpend(rows, linkedInDemoOverride) {
  const ch = {};
  for (const c of DASH_CHANNELS) ch[c] = { spend:0, clicks:0, impressions:0, windsorDemos:0 };
  let tSpend=0, tClicks=0, tImpr=0, tDemos=0;
  const spendByDay = {};  // date (YYYY-MM-DD) → total spend across all channels — powers True CPD per week

  for (const row of rows) {
    const key = windsorRowChannel(row);
    if (!key) continue;

    const spend = parseFloat(row.spend)||0;
    const clicks = parseInt(row.clicks)||0;
    const impr = parseInt(row.impressions)||0;

    let demos = 0;
    if (key === 'meta') {
      // Same counter as the ad tables: the campaign's real optimization target
      // (adset_promoted_object -> custom conversion), falling back to
      // submit_application, plus allowlisted lead-gen campaigns' Leads (Form).
      //
      // Previously this counted submit_application ONLY, because the old mixed
      // /all endpoint couldn't safely carry adset_promoted_object. fetchWindsorAds
      // now queries each connector separately, so it can — and every campaign
      // optimizing for a different custom conversion is no longer dropped, which
      // is what made Channel Performance undercount Meta against the campaigns
      // table.
      demos = metaDemos(row);
    } else if (key === 'linkedin') {
      demos = parseInt(row.externalwebsiteconversions)||0; // overridden below
    } else if (key === 'tiktok') {
      demos = parseInt(row.conversions)||0;
    } else if (key === 'clinician') {
      // Its optimized conversion — not submit_application.
      demos = clinicianConvCount(row);
    } else if (key === 'reddit' || key === 'chatgpt') {
      // Neither connector exposes a conversion metric on the /all endpoint:
      // Reddit splits conversions into per-action fields (conversion_*_clicks)
      // that aren't shared across connectors, and OpenAI Ads has none at all.
      // Spend / clicks / impressions are real; conversions stay 0 by design.
      demos = 0;
    } else {
      demos = Math.ceil(parseFloat(row.conversions)||0);
    }

    // The mapper above can emit 'youtube' (a Google Ads campaign whose name
    // matches /\byt\b|youtube/i), but ch is seeded from DASH_CHANNELS, which has
    // no youtube entry — so ch['youtube'] was undefined and this line threw
    // "Cannot read properties of undefined (reading 'spend')", 500-ing the whole
    // request. It only bites a window that actually contains a YouTube campaign,
    // which is why Year to Date died while Month to Date was fine. Create the
    // bucket on demand so no key the mapper produces can take the request down.
    if (!ch[key]) ch[key] = { spend:0, clicks:0, impressions:0, windsorDemos:0 };
    ch[key].spend += spend; ch[key].clicks += clicks; ch[key].impressions += impr; ch[key].windsorDemos += demos;
    // KPI-excluded channels keep their own per-channel row but contribute
    // nothing to the totals behind CPD / CPQD / CAC / ROAS / spend-by-day.
    if (KPI_EXCLUDED_CHANNELS.has(key)) continue;
    tSpend += spend; tClicks += clicks; tImpr += impr; tDemos += demos;
    if (row.date) spendByDay[row.date] = (spendByDay[row.date]||0) + spend;
  }

  // LinkedIn demo override (guide Section 1)
  if (linkedInDemoOverride != null) {
    tDemos = tDemos - ch.linkedin.windsorDemos + linkedInDemoOverride;
    ch.linkedin.windsorDemos = linkedInDemoOverride;
  }

  // CTR = clicks/impressions * 100 for all channels
  for (const c of DASH_CHANNELS) {
    ch[c].ctr = ch[c].impressions > 0 ? (ch[c].clicks / ch[c].impressions) * 100 : 0;
  }

  return { total: { spend:tSpend, clicks:tClicks, impressions:tImpr, windsorDemos:tDemos }, channels: ch, spendByDay };
}

// ---------------------------------------------------------------------------
// Processing — GA4 (guide Section 2)
// ---------------------------------------------------------------------------
function processGA4(rows) {
  let users=0, sessions=0, demoClicks=0, ga4Booked=0;
  for (const r of rows) {
    if (r.datasource && r.datasource !== 'googleanalytics4') continue;
    users += parseInt(r.users)||0;
    sessions += parseInt(r.sessions)||0;
    demoClicks += parseInt(r.conversions_click_schedule_demo_button)||0;
    ga4Booked += parseInt(r.conversions_hubspot_meeting_booked)||0;
  }
  return { users, sessions, demoClicks, ga4Booked };
}

// ---------------------------------------------------------------------------
// Processing — Scheduled Contacts (guide Section 3)
// ---------------------------------------------------------------------------
// Largest-first list with "Not set" pinned last, capped at `max` entries with the
// remainder rolled into one labelled bucket so the total still reconciles.
// Mirrors the local `capped`/`toList` pair in buildClinicianComposition.
function cappedCounts(o, max) {
  const l = Object.entries(o)
    .map(([label, count]) => ({ label, count }))
    .sort((a, b) => (a.label === 'Not set') - (b.label === 'Not set') || b.count - a.count);
  if (l.length <= max) return l;
  const head = l.slice(0, max - 1);
  const tail = l.slice(max - 1);
  // The rolled-up bucket CARRIES its rows, so the client can expand it in place
  // without another request. Same shape buildClinicianComposition's capped()
  // returns — _clinicianPie renders `children` on whichever bucket has them, so
  // Demo Acquisition gets the expandable Other the Clinician UTM card has.
  head.push({ label: `Other (${tail.length} more)`, count: tail.reduce((n, x) => n + x.count, 0), children: tail });
  return head;
}
function processScheduledContacts(contacts) {
  const byDay = {};
  const byDayScale = {};         // per-day count excluding pre-launch
  const byDayScale10KPlus = {};  // per-day count excluding pre-launch AND 0-10K (Irfan-only stricter view)
  const byDayAll = {};           // per-day count INCLUDING webinars (Very Small) — matches "CPD · All"
  const byWebTraffic = {};       // count by raw web-traffic tier value (Livestorm → "Very Small"/Webinar) — webinar count for CPD cards
  // Regular vs Pre-Launch. Both count demos AND webinars; the split is purely on
  // the brand's REAL web-traffic tier, which is known for a webinar registrant too
  // (wtRaw) — so a pre-launch brand that came in through a webinar lands in
  // Pre-Launch rather than being lumped into the Webinar tier. Complementary by
  // construction: byDayRegular + byDayPre === byDayAll, day for day.
  const byDayRegular = {};
  const byDayPre = {};
  let regularTotal = 0, preTotal = 0;
  // The 0-10K brands INSIDE regularTotal (Alex, 2026-10-29): the Pre-Launch %
  // tile's second line, "% of regular demos that are 0-10K". Counted in the same
  // else branch below, so its denominator is regularTotal exactly.
  let regular0to10K = 0;
  let weekdayRegular = 0, weekdayPre = 0;   // weekday-only mirrors, for the Weekday Avg tile
  // Last-click acquisition split of the SAME regular cohort, three-way so the
  // unknown is visible rather than silently folded into "organic":
  //   paid    -- the booking contact carries a UTM mapUtmToChannel recognises
  //   organic -- no paid UTM, but a self-describing one is present ('organic', 'referral')
  //   untagged-- no utm_source and no utm_medium at all; origin genuinely unknown
  // Counted in the else branch below, which IS the definition of regularTotal, so
  // the three can never drift from the Regular Demos Scheduled card.
  let regularPaid = 0, regularOrganicTagged = 0, regularUntagged = 0;
  const byDayRegularPaid = {};
  const byWebTrafficTrue = {};   // count by the contact's ACTUAL web-traffic tier (webinar regs counted in their real tier, NOT lumped into "Webinar") — drives the Demos+Webinars pie
  let lowTrafficCount = 0;       // contacts in the pre-launch tier
  let low10KCount = 0;           // contacts in pre-launch OR 0-10K tier (denominator for the Irfan stricter chart)
  let dailyTotal = 0;            // total excluding Very Small (= Webinar tier)
  // Weekday-only totals — match the day-of-week filter the dashboard's
  // "Weekday Avg" tile uses. Without these, the dashboard had to divide the
  // full-week total by the weekday-only day count, inflating prior/LM avgs
  // any time a contact happened to book on a Sat/Sun.
  let weekdayTotal = 0;                  // excludes Very Small + weekends
  let weekdayTotalScale = 0;             // excludes Very Small + Pre-launch + weekends
  let weekdayTotalScale10KPlus = 0;      // excludes Very Small + Pre-launch + 0-10K + weekends
  let weekdayTotalAll = 0;               // INCLUDES Very Small (webinars); excludes weekends
  let lowTrafficCountWeekday = 0;        // Pre-launch contacts that landed on a weekday
  let low10KCountWeekday = 0;            // Pre-launch + 0-10K contacts on a weekday
  // Dedupe: fetchScheduledContacts ORs two filter groups (meeting bookers +
  // Livestorm Webinar registrants), so a contact could appear twice if they
  // booked AND registered for a webinar. Key by id and skip dupes.
  const seenIds = new Set();
  // Acquisition mix. Counted over every deduped contact — the same population
  // byWebTrafficTrue uses — so "Demo Acquisition" and "Demo Composition" agree
  // on their denominator. Webinar registrants are NOT skipped here for the same
  // reason they aren't skipped from byWebTrafficTrue.
  const byUtmS = {}, byUtmM = {}, byUtmC = {};
  // Same three dimensions, split by the brand's tier, so the Demo Acquisition
  // card can scope its mix the way every other card on the page does. Each
  // segment is capped on its OWN distribution in the return block -- capping
  // the combined map and then splitting it would put the wrong rows in "Other".
  const byUtmSReg = {}, byUtmMReg = {}, byUtmCReg = {};
  const byUtmSPre = {}, byUtmMPre = {}, byUtmCPre = {};
  let utmTotalRegular = 0, utmTotalPre = 0;
  let utmTotal = 0;
  // Set of normalized company names + email domains flagged as Pre-launch.
  // Used downstream by processPipelineDeals to compute the scale-tier QDG count.
  const lowTrafficCompanies = new Set();
  for (const c of contacts) {
    const cd = c.properties?.createdate;
    if (!cd) continue;
    if (c.id && seenIds.has(c.id)) continue;
    if (c.id) seenIds.add(c.id);
    const wtRaw = c.properties?.average_monthly_web_traffic || '';
    const wt = wtRaw.toLowerCase();
    // "Webinar" tier = either (a) raw web-traffic value is "Very Small" OR
    // (b) the contact came in via the Livestorm Webinars source. Either
    // signal maps the contact into the Webinar slice on the pie. Per spec,
    // Webinar contacts are EXCLUDED from byDay / byDayScale / total — they're
    // a separate funnel and shouldn't pollute per-day/avg metrics.
    const isLivestormWebinar = (c.properties?.hs_object_source_detail_1 || '') === 'Livestorm Webinars';
    const isVerySmall = wt === 'very small' || isLivestormWebinar;
    const tierKey = isLivestormWebinar ? 'Very Small' : (wtRaw || '(none)');
    byWebTraffic[tierKey] = (byWebTraffic[tierKey]||0) + 1;
    // True-tier bucket for the pie: use the contact's real web-traffic tier so
    // pre-launch / 0-10K brands that funnel through webinars land in their own
    // slice instead of the catch-all "Webinar" (Very Small) slice.
    const trueTier = wtRaw || '(none)';
    byWebTrafficTrue[trueTier] = (byWebTrafficTrue[trueTier]||0) + 1;
    // Same "Not set" fallback the clinician acquisition mix uses, so a blank and
    // a missing property read the same way on both dashboards.
    const _utm = (k) => ((c.properties?.[k] || '').trim()) || 'Not set';
    const _us = _utm('utm_source'), _um = _utm('utm_medium'), _uc = _utm('utm_campaign');
    byUtmS[_us] = (byUtmS[_us] || 0) + 1;
    byUtmM[_um] = (byUtmM[_um] || 0) + 1;
    byUtmC[_uc] = (byUtmC[_uc] || 0) + 1;
    // Tier split, on the same pre-launch test as byDayRegular / byDayPre below.
    { const _pre = wt.includes('pre-launch');
      const _S = _pre ? byUtmSPre : byUtmSReg, _M = _pre ? byUtmMPre : byUtmMReg, _C = _pre ? byUtmCPre : byUtmCReg;
      _S[_us] = (_S[_us] || 0) + 1; _M[_um] = (_M[_um] || 0) + 1; _C[_uc] = (_C[_uc] || 0) + 1;
      if (_pre) utmTotalPre++; else utmTotalRegular++; }
    // One increment per contact, so each dimension's rows sum to exactly this —
    // _clinicianPie divides by the caller's total, and a rows array that didn't
    // sum to it would report percentages that don't reach 100%.
    utmTotal++;
    // Webinar-inclusive daily series (bucketed by createdate in ET) — feeds the
    // "CPD per Week" chart so it aggregates to the Efficiency "CPD · All" card.
    { const _ad = new Date(cd); const _aet = new Date(_ad.getTime() + etOff(_ad) * 3600000); const _ak = fmt(_aet);
      byDayAll[_ak] = (byDayAll[_ak]||0) + 1;
      const _adow = _aet.getUTCDay(); if (_adow !== 0 && _adow !== 6) weekdayTotalAll++;
      // Split on the TRUE tier, before the webinar skip below — a webinar
      // registrant still carries its brand's real traffic tier.
      const _isWeekdayAll = (_adow !== 0 && _adow !== 6);
      if (wt.includes('pre-launch')) { byDayPre[_ak] = (byDayPre[_ak]||0) + 1; preTotal++; if (_isWeekdayAll) weekdayPre++; }
      else { byDayRegular[_ak] = (byDayRegular[_ak]||0) + 1; regularTotal++; if (_isWeekdayAll) weekdayRegular++;
        if (is0to10KTier(wt)) regular0to10K++;
        // RAW properties, not the _us/_um pair below -- those are 'Not set'-normalised,
        // which would make every untagged contact look tagged.
        const _rs = (c.properties?.utm_source || '').trim(), _rm = (c.properties?.utm_medium || '').trim();
        if (mapUtmToChannel(_rs, _rm)) { regularPaid++; byDayRegularPaid[_ak] = (byDayRegularPaid[_ak]||0) + 1; }
        else if (_rs || _rm) regularOrganicTagged++;
        else regularUntagged++; } }
    if (isVerySmall) continue;
    const d = new Date(cd);
    const o = etOff(d);
    const et = new Date(d.getTime() + o * 3600000);
    const ds = fmt(et);
    // ET-local day of week. `et` has its UTC fields shifted into ET, so
    // getUTCDay() returns the ET-local DOW. 0=Sun, 6=Sat.
    const etDow = et.getUTCDay();
    const isWeekday = etDow !== 0 && etDow !== 6;
    byDay[ds] = (byDay[ds]||0) + 1;
    dailyTotal++;
    if (isWeekday) weekdayTotal++;
    const isLow = wt.includes('pre-launch');
    // The 0-10K tier label is "0-10K monthly web visitors"; lowercase check
    // catches that exact string as well as any future formatting variants.
    const is0to10K = wt.includes('0-10k');
    if (!isLow) {
      byDayScale[ds] = (byDayScale[ds]||0) + 1;
      if (isWeekday) weekdayTotalScale++;
    } else {
      lowTrafficCount++;
      if (isWeekday) lowTrafficCountWeekday++;
      const company = (c.properties?.company || '').trim().toLowerCase();
      if (company) lowTrafficCompanies.add(company);
      const email = (c.properties?.email || '').toLowerCase();
      if (email.includes('@')) {
        const domain = email.split('@')[1];
        const personalDomains = ['gmail.com','yahoo.com','hotmail.com','aol.com','outlook.com','icloud.com','protonmail.com'];
        if (domain && !personalDomains.includes(domain)) {
          lowTrafficCompanies.add('_domain_' + domain);
        }
      }
    }
    // Stricter daily series for the Irfan Dashboard — excludes pre-launch
    // AND 0-10K (the user wants both tiers off the daily chart since they're
    // not in the scale-tier funnel).
    if (isLow || is0to10K) {
      low10KCount++;
      if (isWeekday) low10KCountWeekday++;
    } else {
      byDayScale10KPlus[ds] = (byDayScale10KPlus[ds]||0) + 1;
      if (isWeekday) weekdayTotalScale10KPlus++;
    }
  }
  return {
    total: dailyTotal, byDay, byDayScale, byDayScale10KPlus, byDayAll, byDayRegular, byDayPre,
    regularTotal, preTotal, regular0to10K, weekdayRegular, weekdayPre, byWebTraffic, byWebTrafficTrue,
    regularPaid, regularOrganicTagged, regularUntagged, byDayRegularPaid,
    // Acquisition mix, capped at 8 slices like the clinician equivalent.
    utmSource: cappedCounts(byUtmS, 8), utmMedium: cappedCounts(byUtmM, 8), utmCampaign: cappedCounts(byUtmC, 8),
    utmSourceRegular: cappedCounts(byUtmSReg, 8), utmMediumRegular: cappedCounts(byUtmMReg, 8),
    utmCampaignRegular: cappedCounts(byUtmCReg, 8),
    utmSourcePre: cappedCounts(byUtmSPre, 8), utmMediumPre: cappedCounts(byUtmMPre, 8),
    utmCampaignPre: cappedCounts(byUtmCPre, 8),
    utmTotalRegular, utmTotalPre,
    utmTotal,
    lowTrafficCount, low10KCount, lowTrafficCompanies,
    // Weekday-only mirrors of total / low-tier counts, exposed so prior &
    // last-month deltas in the Weekday Avg tile are apples-to-apples (only
    // weekday demos in the numerator, weekday-day-count in the denominator).
    weekdayTotal, weekdayTotalScale, weekdayTotalScale10KPlus, weekdayTotalAll,
    lowTrafficCountWeekday, low10KCountWeekday,
  };
}

// ---------------------------------------------------------------------------
// Processing — Pipeline Deals (guide Section 4)
// ---------------------------------------------------------------------------
function processPipelineDeals(deals, winFromUTC, winToUTC, winFromET, winToET, lowTrafficCompanies) {
  const lowSet = lowTrafficCompanies || new Set();
  const windowDeals = deals.filter(d => {
    // Effective date: rescheduled_meeting_date if set, else date_demo_booked.
    // This matches the pattern used by buildMarketingFunnel (L1357) and ensures deals
    // rescheduled INTO the window are counted (e.g. originally booked outside the window
    // but rescheduled in), and deals rescheduled OUT of the window are excluded.
    const ddb = d.properties?.date_demo_booked;
    const rmd = d.properties?.rescheduled_meeting_date;
    const eff = rmd || ddb;
    const effMs = dateMs(eff);
    const cMs = d.properties?.hs_createdate ? parseInt(d.properties.hs_createdate) : NaN;
    const att = (d.properties?.demo_attendance_status||'').trim();
    const ls = (d.properties?.demo_given__status||'').trim();
    const isMissed = att === 'No Show' || att === 'Cancelled before demo'
                  || (!att && (ls === 'No Show' || ls === 'No Showed'));   // legacy fallback
    if (!eff && isMissed)
      return !isNaN(cMs) && cMs >= winFromET && cMs <= winToET;
    return !isNaN(effMs) && effMs >= winFromUTC && effMs <= winToUTC;
  });

  const total = windowDeals.length;
  // Demos to Occur (extended): count of all deals with date_demo_booked in the
  // BROADER fetched window (e.g., full calendar month for MTD). For non-extended
  // windows (last7/lastMonth/custom), this equals total.
  // We re-filter `deals` (the full input) to count any deal with a valid date_demo_booked
  // or rescheduled_meeting_date — irrespective of whether it falls in the narrow window.
  // Small-brand web-traffic tiers (Pre-launch + 0-10K + Very Small) — used for
  // every "excl. small brands" variant in this function.
  const SMALL_BRAND_TIERS = new Set(['Pre-launch / just launching','0-10K monthly web visitors','Very Small']);
  let totalExtended = 0, totalExtendedStrict = 0;
  // Ids of the deals each metric counted. Used to dedupe the webinar-date deals
  // folded in by applyWebinarDateDeals — without this, a deal with both a demo
  // booked in the window and a webinar-date contact would be counted twice.
  const extendedDealIds = new Set();
  const supposedDealIds = new Set();
  for (const d of deals) {
    const ddb = d.properties?.date_demo_booked;
    const rmd = d.properties?.rescheduled_meeting_date;
    const eff = rmd || ddb;
    const effMs = dateMs(eff);
    // Pre-launch brands are excluded from every Volume and Quality figure.
    if ((d.properties?.average_monthly_web_traffic__cloned_ || '') === PRE_LAUNCH_TIER) continue;
    if (!isNaN(effMs)) {
      totalExtended++;
      if (d.id) extendedDealIds.add(String(d.id));
      // "excl. small brands" variant — keyed off the deal-level cloned tier.
      if (!SMALL_BRAND_TIERS.has(d.properties?.average_monthly_web_traffic__cloned_ || '')) totalExtendedStrict++;
    }
  }
  let demosHappened=0, tooEarlyCount=0, tooSmallCount=0, notQualCount=0;
  // New raw counters (from demo_attendance_status / demo_qualification_outcome)
  let demoGivenOrigCount=0, demoGivenReschedCount=0;
  // Scale-tier QDG: Demo Given (orig + resched) where matched contact's web traffic is NOT Pre-launch.
  // Used by Total True CPQD KPI on the Executive Overview page.
  let demoGivenScaleCount=0, noShowScaleCount=0;
  // Stricter scale-tier counter — excludes BOTH pre-launch AND 0-10K AND
  // Very Small (= "small brands"). Uses the deal-level cloned web-traffic
  // property directly so it doesn't depend on contact-side company-name
  // matching. Drives the new True CPD / True CPQD calcs (excl. small brands).
  let demoGivenStrictCount=0;
  // Strict (small-brand-excluded) No Show + Cancelled counts — the canonical
  // % No-Show / % Pruned denominators+numerators exclude Pre-launch + 0-10K +
  // Very Small, matching True CPD/CPQD.
  let noShowStrictCount=0, cancelledStrictCount=0;
  let qualifiedRawCount=0, disqualifiedRawCount=0, notYetEvalCount=0;
  const qualifiedDealIds = [];   // which deals qualifiedRawCount counted (Growth's demo cohort)
  // Held / no-show / cancelled with PRE-LAUNCH ONLY removed. Distinct from the
  // *Strict counters below, which also drop 0-10K and Very Small.
  let heldExPre=0, noShowExPre=0, cancelledExPre=0;
  // Qualification RATE keeps its own outcome-based counts. Redefining a Qualified
  // Demo as "held" (below) would otherwise fold disqualified-after-demo into the
  // rate's numerator while leaving it in the denominator, which can only push the
  // rate toward 100% and would stop measuring anything.
  let qualOutcomeQualified=0;
  let qualifiedRawScaleCount=0;  // Qualified count excluding Pre-launch brands (denominator for Total True CPQD)
  let staleScheduledCount=0;  // Scheduled — pending with date_demo_booked in the past
  let cancelledBeforeDemoCount=0;  // Prune Rate numerator: demo_attendance_status = 'Cancelled before demo'
  // Tight-cohort counts for Irfan KPI #3 "% Pruned": only deals where BOTH
  // hs_createdate AND date_demo_booked land in the current window — i.e., the
  // customer clicked Book Demo in the window AND the demo was supposed to
  // happen in the window. This is the cohort Irfan actually cares about for
  // "what % were pruned up front by the team?" — it excludes cross-month
  // bookings that would dilute the rate.
  let cancelledBeforeDemoCountTight=0, pruneDenomTightSettled=0;
  const todayMidnight = new Date(); todayMidnight.setHours(0,0,0,0);
  const todayMs = todayMidnight.getTime();
  const byCat = {}; for (const c of FUNNEL_ORDER) byCat[c] = 0;
  const byRep = {}, byChannel = {};
  for (const c of DASH_CHANNELS) byChannel[c] = { qualified:0, total:0 };
  byChannel['unattributed'] = { qualified:0, total:0 };
  const byDay = {};

  // Stage attribution (built from same windowDeals — guarantees matching totals)
  const STAGES = ['TOF','MOF','BOF','Brand','Referral','Other Paid','Organic / Direct / Unattributed'];
  const byStage = {};
  for (const s of STAGES) byStage[s] = {};
  for (const s of STAGES) { for (const c2 of FUNNEL_ORDER) byStage[s][c2] = 0; byStage[s].total = 0; }

  for (const deal of windowDeals) {
    const p = deal.properties||{};
    const att = (p.demo_attendance_status||'').trim();
    const qo = (p.demo_qualification_outcome||'').trim();
    const rawSt = (p.demo_given__status||'').trim();
    const cat = categorizeDemoStatus(att, qo, rawSt);
    const ownerId = p.hubspot_owner_id || 'unassigned';

    byCat[cat]++;
    if (demoDidHappen(att, rawSt)) demosHappened++;
    // tooEarly/tooSmall counts kept for backward compat (always 0 with new field model since both → Qualified)
    if (rawSt === 'Demo Given, Qualified Company, too early') tooEarlyCount++;
    if (rawSt === 'Demo Given / Qualified / Too Small') tooSmallCount++;
    if (rawSt === 'Not Qualified after the demo' || (att && att.startsWith('Demo Given') && qo === 'Disqualified')) notQualCount++;

    // Raw attendance counts (new field model)
    const _isPreLaunchDeal = (p.average_monthly_web_traffic__cloned_ || '') === PRE_LAUNCH_TIER;
    if (!_isPreLaunchDeal) {
      if (att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)') heldExPre++;
      else if (att === 'No Show') noShowExPre++;
      else if (att === 'Cancelled before demo') cancelledExPre++;
    }
    if (att === 'Demo Given (originally scheduled)') demoGivenOrigCount++;
    else if (att === 'Demo Given (rescheduled)') demoGivenReschedCount++;
    if (deal.id && (att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)'
        || cat === 'noShow' || att === 'Cancelled before demo')) supposedDealIds.add(String(deal.id));

    // Pre-launch detection — used by both demo-given and qualified scale counts.
    // Match by dealname.toLowerCase() against the low-traffic company set (joined to scheduled
    // contact's `company` field). If we can't find the dealname, we count it as scale-tier (assume not low-traffic).
    const dn = (p.dealname || '').trim().toLowerCase();
    let isLow = false;
    if (dn && lowSet.has(dn)) isLow = true;
    if (!isLow && dn) {
      // Substring match on company names (handles "Brand X" vs "Brand X Inc")
      for (const lk of lowSet) {
        if (lk.startsWith('_domain_')) continue;  // domain keys are matched separately if we had email
        if (lk.length > 3 && (dn.includes(lk) || lk.includes(dn))) { isLow = true; break; }
      }
    }

    // Scale-tier QDG: Demo Given (orig + resched) excluding pre-launch brands
    if (att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)') {
      if (!isLow) demoGivenScaleCount++;
      // Stricter version: also exclude 0-10K + Very Small via the deal's own
      // web-traffic tier. The lowSet path above can miss 0-10K because the
      // contact-side `lowTrafficCompanies` set is pre-launch-only.
      const dealWT = p.average_monthly_web_traffic__cloned_ || '';
      if (!isLow && !SMALL_BRAND_TIERS.has(dealWT)) demoGivenStrictCount++;
    }
    // isSmall = Pre-launch (isLow) OR the deal's cloned tier is 0-10K / Very
    // Small. Drives the canonical % No-Show / % Pruned (small brands excluded).
    const _dealWTsmall = isLow || SMALL_BRAND_TIERS.has(p.average_monthly_web_traffic__cloned_ || '');
    // Scale-tier No Show: No Show excluding pre-launch brands (used to compute Demos Held excl pre-launch)
    if (att === 'No Show') {
      if (!isLow) noShowScaleCount++;
      if (!_dealWTsmall) noShowStrictCount++;   // canonical (excl. small brands)
    }
    // Stale scheduled: Scheduled — pending with EFFECTIVE demo date in the past
    // (data hygiene). Effective = rescheduled_meeting_date when set, else
    // date_demo_booked. A deal rescheduled INTO the future stops counting as
    // stale; one rescheduled into the past starts counting.
    if (att === 'Scheduled — pending') {
      const _staleEff = p.rescheduled_meeting_date || p.date_demo_booked;
      const ddbMs = dateMs(_staleEff);
      if (!isNaN(ddbMs) && ddbMs < todayMs) staleScheduledCount++;
    }

    // Prune Rate numerator: demos cancelled before they happened
    if (att === 'Cancelled before demo') {
      cancelledBeforeDemoCount++;
      if (!_dealWTsmall) cancelledStrictCount++;   // canonical (excl. small brands)
    }

    // Tight-cohort counters — only deals where BOTH date_demo_booked and
    // hs_createdate are in the current window. ddb already passed the
    // windowDeals filter via the effective-date check, but we still need
    // to confirm the original date_demo_booked (not rescheduled_meeting_date)
    // is in range, plus hs_createdate in range.
    //
    // hs_createdate from HubSpot can come back as either a numeric ms string
    // ("1746083592000") OR an ISO datetime ("2026-04-25T10:33:12.000Z"). The
    // previous parseInt path silently returned 2026 (the year) for the ISO
    // form, which failed the ms comparison and zeroed the tight count.
    const _ddbMsT = dateMs(p.date_demo_booked);
    const _hcdRaw = p.hs_createdate;
    let _hcdMsT = NaN;
    if (_hcdRaw) {
      _hcdMsT = /^\d+$/.test(_hcdRaw) ? parseInt(_hcdRaw) : new Date(_hcdRaw).getTime();
    }
    const _isTight = !isNaN(_ddbMsT) && _ddbMsT >= winFromUTC && _ddbMsT <= winToUTC
                   && !isNaN(_hcdMsT) && _hcdMsT >= winFromET && _hcdMsT <= winToET;
    if (_isTight) {
      if (att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)' ||
          att === 'No Show' || att === 'Cancelled before demo') {
        pruneDenomTightSettled++;
      }
      if (att === 'Cancelled before demo') cancelledBeforeDemoCountTight++;
    }

    // A QUALIFIED DEMO is a demo that was HELD, excluding pre-launch brands
    // (Alex, 2026-10-01). The qualification OUTCOME no longer gates it: a demo
    // that happened and was then disqualified still happened, as does one not yet
    // evaluated. What still does not count is anything never held — no-shows and
    // cancelled-before-demo.
    //
    // Pre-launch is excluded by the definition itself, so the headline count and
    // the old "scale" count are now the same number; both are kept because
    // several consumers read one or the other.
    if (demoDidHappen(att, rawSt) && !_isPreLaunchDeal) {
      qualifiedRawCount++;
      qualifiedRawScaleCount++;
      qualifiedDealIds.push(String(deal.id));
    }
    // Outcome tallies, for the rate only — same population as the count above,
    // or the Qualification rate compares two different sets of demos.
    if (!_isPreLaunchDeal) {
      if (qo === 'Qualified') qualOutcomeQualified++;
      else if (qo === 'Disqualified') disqualifiedRawCount++;
      else if (qo === 'Not yet evaluated') notYetEvalCount++;
    }

    // Per-rep
    if (!byRep[ownerId]) { byRep[ownerId] = { total:0 }; for (const c of FUNNEL_ORDER) byRep[ownerId][c] = 0; }
    // QUALIFIED DEMO, new definition: the demo was HELD, excluding pre-launch.
    // Tallied separately from `cat` because the categoriser's buckets must keep
    // PARTITIONING the population — a held-then-disqualified demo is both a
    // Qualified Demo and 'pruned', so folding the new rule into `cat` would make
    // the funnel breakdown sum to more than its own total.
    const isQualDemo = demoDidHappen(att, rawSt) && !_isPreLaunchDeal;
    byRep[ownerId].total++; byRep[ownerId][cat]++;
    byRep[ownerId].qualDemo = (byRep[ownerId].qualDemo||0) + (isQualDemo?1:0);

    // Per-channel via UTM
    const ch = mapUtmToChannel(p.utm_source, p.utm_medium) || 'unattributed';
    if (byChannel[ch]) { byChannel[ch][cat]++; byChannel[ch].total++;
      byChannel[ch].qualDemo = (byChannel[ch].qualDemo||0) + (isQualDemo?1:0); }

    // Stage attribution
    const stage = detectFunnelStage(p.utm_source, p.utm_medium, p.utm_campaign);
    byStage[stage][cat]++;
    byStage[stage].qualDemo = (byStage[stage].qualDemo||0) + (isQualDemo?1:0);
    byStage[stage].total++;

    // Daily chart — bucket by EFFECTIVE demo date so rescheduled demos plot
    // on the day they actually happen, not the original booked day.
    const _dailyEff = p.rescheduled_meeting_date || p.date_demo_booked;
    const ds = _dailyEff ? _dailyEff.substring(0,10) : null;
    if (ds) { if (!byDay[ds]) byDay[ds] = { deals:0, qualified:0 }; byDay[ds].deals++; if (isQualDemo) byDay[ds].qualified++; }
  }

  // Guide formulas — REDEFINED per new dual-field model
  const demoShowRate = total > 0 ? (demosHappened / total) * 100 : 0;
  const qualifiedCount = byCat.qualified;
  const rescheduledCount = byCat.rescheduled || 0;
  const blanksCountLegacy = byCat.blank;                       // kept for legacy callers
  const noShowCount = byCat.noShow || 0;
  const tooEarlyByCat = byCat.tooEarly || 0;                   // 0 with new field model
  const tooSmallByCat = byCat.tooSmall || 0;                   // 0 with new field model
  const prunedByCat = byCat.pruned || 0;
  const pendingEvalCount = byCat.pendingEval || 0;
  const pendingCount = byCat.pending || 0;

  // Qualification Rate = Qualified ÷ (Qualified + Disqualified)
  // (Was briefly switched to Qualified ÷ Demos Held — reverted per user spec
  // so the rate isn't depressed by demos whose qual outcome is still
  // "Not yet evaluated".)
  // Rate stays on the outcome fields: of the demos actually evaluated, what share
  // were judged qualified. Independent of the held-based count above.
  const qualRateDenom = qualOutcomeQualified + disqualifiedRawCount;
  const qualRateDenomLegacy = qualRateDenom; // kept as alias for downstream readers
  const disqualificationRate = qualRateDenom > 0 ? (disqualifiedRawCount / qualRateDenom) * 100 : 0;
  const qualificationRate = qualRateDenom > 0 ? (qualOutcomeQualified / qualRateDenom) * 100 : 0;

  // CANONICAL No Show Rate / Prune Rate — small brands (Pre-launch + 0-10K +
  // Very Small) EXCLUDED, matching True CPD/CPQD. Sourced from
  // demo_attendance_status over settled outcomes only.
  //   held(strict)   = Demo Given orig+resched, excl. small brands
  //   noShow(strict) = No Show, excl. small brands
  //   cancel(strict) = Cancelled before demo, excl. small brands
  const noShowDenom = demoGivenStrictCount + noShowStrictCount;            // held + no-show (excl. small)
  const noShowRate = noShowDenom > 0 ? (noShowStrictCount / noShowDenom) * 100 : 0;
  const pruneDenom = demoGivenStrictCount + noShowStrictCount + cancelledStrictCount;  // + cancelled
  const pruneRate = pruneDenom > 0 ? (cancelledStrictCount / pruneDenom) * 100 : 0;
  // All-tier variants (kept for any legacy reader / diagnostics).
  const noShowDenomAll = demoGivenOrigCount + demoGivenReschedCount + noShowCount;
  const noShowRateAll = noShowDenomAll > 0 ? (noShowCount / noShowDenomAll) * 100 : 0;
  const pruneDenomAll = demoGivenOrigCount + demoGivenReschedCount + noShowCount + cancelledBeforeDemoCount;
  const pruneRateAll = pruneDenomAll > 0 ? (cancelledBeforeDemoCount / pruneDenomAll) * 100 : 0;
  // Scale-tier No Show Rate (pre-launch-only exclusion) — legacy.
  const noShowDenomScale = demoGivenScaleCount + noShowScaleCount;
  const noShowRateScale = noShowDenomScale > 0 ? (noShowScaleCount / noShowDenomScale) * 100 : 0;
  // Tight Prune Rate — same formula but on the tight cohort (hs_createdate AND
  // date_demo_booked both in window). Used by Irfan KPI #3 "% Pruned".
  const pruneRateTight = pruneDenomTightSettled > 0 ? (cancelledBeforeDemoCountTight / pruneDenomTightSettled) * 100 : 0;

  // Blanks (data hygiene) = Scheduled — pending deals where date_demo_booked is in the past
  const blanksCount = staleScheduledCount;

  return {
    total, qualifiedCount, blanksCount, blanksCountLegacy, demosHappened, tooEarlyCount, tooSmallCount, notQualCount,
    rescheduledCount, noShowCount, tooEarlyByCat, tooSmallByCat, prunedByCat,
    pendingEvalCount, pendingCount, qualRateDenom,
    // New raw counts surfaced for dashboards
    totalExtended, totalExtendedStrict, demoGivenOrigCount, demoGivenReschedCount, demoGivenScaleCount, demoGivenStrictCount, noShowScaleCount,
    // Strict (small-brand-excluded) numerators for the canonical rates.
    noShowStrictCount, cancelledStrictCount,
    qualifiedRawCount, qualifiedDealIds, disqualifiedRawCount, notYetEvalCount, qualifiedRawScaleCount,
    heldExPre, noShowExPre, cancelledExPre,
    extendedDealIds, supposedDealIds,
    qualOutcomeQualified,
    staleScheduledCount, cancelledBeforeDemoCount, pruneDenom,
    cancelledBeforeDemoCountTight, pruneDenomTightSettled, pruneRateTight,
    demoShowRate, qualificationRate, disqualificationRate, noShowRate, noShowDenom, noShowRateScale, noShowDenomScale, pruneRate,
    byCategory: byCat, byRep, byChannel, byDay, byStage,
    stageOrder: STAGES,
  };
}

// ---------------------------------------------------------------------------
// Processing — Closed Won (guide Section 5)
// ---------------------------------------------------------------------------
function processClosedWonDeals(deals) {
  let mrr=0, count=0;
  const byRep = {}, byChannel = {}, byStage = {};
  const cycleDays = [];
  // Deals closed per Pacific day — the CAC denominator for the Weekly Cost
  // chart. These deals are ALREADY window-filtered on closedate upstream
  // (fetchClosedWonDeals), so bucketing by that same field keeps the chart's
  // weeks consistent with the window that selected the rows.
  // closedate is blank on a minority of won deals; those cannot be placed on a
  // timeline at all, so they are counted separately rather than dropped
  // silently — a CAC week is wrong in a way nobody can see if its denominator
  // quietly lost rows.
  const byDay = {};
  let noCloseDate = 0;

  let pilotMrr = 0, pilotCount = 0;   // the pilot share of mrr / count -- see isPilotBrand
  for (const deal of deals) {
    const p = deal.properties||{};
    const amt = parseFloat(p.amount)||0;
    mrr += amt; count++;
    if (isPilotBrand(deal)) { pilotMrr += amt; pilotCount++; }

    const rep = p.hubspot_owner_id || 'unassigned';
    if (!byRep[rep]) byRep[rep] = { mrr:0, count:0 };
    byRep[rep].mrr += amt; byRep[rep].count++;

    const ch = mapUtmToChannel(p.utm_source, p.utm_medium);
    if (ch) { if (!byChannel[ch]) byChannel[ch] = { mrr:0, count:0 }; byChannel[ch].mrr += amt; byChannel[ch].count++; }

    // Stage attribution for closed won
    const stage = detectFunnelStage(p.utm_source, p.utm_medium, p.utm_campaign);
    if (!byStage[stage]) byStage[stage] = { count:0, mrr:0 };
    byStage[stage].count++; byStage[stage].mrr += amt;

    const closeMs = isoMs(p.closedate), createMs = isoMs(p.hs_createdate);
    if (!isNaN(closeMs) && !isNaN(createMs) && closeMs > createMs) cycleDays.push((closeMs-createMs)/(1000*60*60*24));

    const _cwDay = etDayKeyOf(p.closedate);
    if (_cwDay) byDay[_cwDay] = (byDay[_cwDay]||0) + 1; else noCloseDate++;
  }

  const avgCycleDays = cycleDays.length > 0 ? cycleDays.reduce((a,b)=>a+b,0)/cycleDays.length : null;
  return { mrr, count, pilotMrr, pilotCount, byRep, byChannel, byStage, avgCycleDays, byDay, noCloseDate };
}

// ---------------------------------------------------------------------------
// Multi-Touch Attribution — Funnel Stage × Channel matrix
// ---------------------------------------------------------------------------
function detectFunnelStage(utmSource, utmMedium, utmCampaign) {
  const src = (utmSource || '').toLowerCase().trim();
  const med = (utmMedium || '').toLowerCase().trim();
  const camp = (utmCampaign || '').toLowerCase().trim();
  // No UTM = organic / direct traffic
  if (!src && !camp) return 'Organic / Direct / Unattributed';
  // Referral detection
  if (med === 'referral' || src === 'referral' || med === 'partner') return 'Referral';
  // Campaign-based stage detection
  if (/\bs01\b|tof\b/.test(camp)) return 'TOF';
  if (/\bs02\b|mof\b/.test(camp)) return 'MOF';
  if (/\bs03\b|bof\b|retarget/i.test(camp)) return 'BOF';
  if (/brand/i.test(camp)) return 'Brand';
  // Has UTM but no stage match
  return 'Other Paid';
}

// ---------------------------------------------------------------------------
// Processing — Campaigns
// ---------------------------------------------------------------------------
function rowToDashCh(row) {
  const ds = (row.datasource||'').toLowerCase(), camp = (row.campaign_name||'').toLowerCase();
  if (/googleanalytics/.test(ds)) return null;
  if (/facebook|meta|fb|ig|instagram/.test(ds)) return 'meta';
  if (/linkedin/.test(ds)) return 'linkedin';
  if (/tiktok/.test(ds)) return 'tiktok';
  if (/google/.test(ds)) return /\byt\b|youtube/i.test(camp) ? 'youtube' : 'google';
  return null;
}

function processCampaigns(rows) {
  const map = {};
  for (const row of rows) {
    const ch = rowToDashCh(row);
    if (!ch) continue;
    const name = row.campaign_name || '(no campaign name)';
    const key = `${ch}::${name}`;
    if (!map[key]) map[key] = { channel:ch, name, spend:0, clicks:0, impressions:0 };
    map[key].spend += parseFloat(row.spend)||0;
    map[key].clicks += parseInt(row.clicks)||0;
    map[key].impressions += parseInt(row.impressions)||0;
  }
  return Object.values(map).map(c => ({
    ...c, ctr: c.impressions > 0 ? (c.clicks/c.impressions)*100 : 0,
    channelLabel: CHANNEL_LABELS[c.channel] || c.channel,
  })).sort((a,b) => b.spend - a.spend);
}

// ---------------------------------------------------------------------------
// Sign-Up Rate / Cohorts — exact logic per user spec
// ---------------------------------------------------------------------------
// ALL_DEMO_HAPPENED: statuses where a demo actually happened
const ALL_DEMO_HAPPENED = [
  'Demo Given', 'Demo Given at Rescheduled time',
  'Demo Given, Qualified Company, too early', 'Demo Given / Qualified / Too Small',
  'Not Qualified after the demo',
];

// ── Canonical % Pruned / % No-Show ─────────────────────────────────────────
// One definition used everywhere (Irfan, Detailed, Demo Quality, Sign-Up):
// sourced from demo_attendance_status, over SETTLED outcomes only.
//   held      = Demo Given (originally scheduled) + Demo Given (rescheduled)
//   noShow    = No Show
//   cancelled = Cancelled before demo
//   % No-Show = noShow    ÷ (held + noShow)
//   % Pruned  = cancelled ÷ (held + noShow + cancelled)
// Pending/future demos are excluded from both denominators so the rates
// aren't deflated by demos that haven't reached an outcome yet.
function attBump(o, att, isWon) {
  // isWon (optional): a Closed Won deal definitionally had its demo happen, so
  // it counts as "held" even if the demo_attendance_status stamp is missing.
  // This guarantees signed ⊆ held (so % Signed + % Pending = 100%). Callers
  // that omit isWon keep the pure attendance behavior.
  if (isWon || att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)') o.attHeld++;
  else if (att === 'No Show') o.attNoShow++;
  else if (att === 'Cancelled before demo') o.attCancelled++;
}
// "Small brands" = Pre-launch + 0-10K + Very Small. Lowercase-substring match
// so it works on both the cloned tier string and the live property. The
// canonical % Pruned / % No-Show exclude these (matching True CPD/CPQD).
// The "0-10K monthly web visitors" tier. Substring on the lowercased value,
// like every other tier test here: contact and deal copies of the field have
// differed in casing. Distinct from pre-launch, which never matches it.
function is0to10KTier(wt) {
  return String(wt || '').toLowerCase().indexOf('0-10k') >= 0;
}
function isSmallBrandWT(wt) {
  const s = (wt || '').toLowerCase();
  return s.indexOf('pre-launch') >= 0 || s.indexOf('0-10k') >= 0 || s.indexOf('very small') >= 0;
}
function attRates(held, noShow, cancelled) {
  const noShowDenom = held + noShow;
  const pruneDenom = held + noShow + cancelled;
  return {
    pctNoShow: noShowDenom > 0 ? (noShow / noShowDenom) * 100 : 0,
    pctPruned: pruneDenom > 0 ? (cancelled / pruneDenom) * 100 : 0,
    noShowNum: noShow, noShowDenom, prunedNum: cancelled, pruneDenom,
  };
}

// ── Clinician Funnel ────────────────────────────────────────────────────────
// Pipeline "Clinician" (2486191840). Order verified against HubSpot; note the
// non-obvious sequence — Form Submitted comes AFTER Meeting Happened/Signed Up.
const CLINICIAN_PIPELINE_ID = '2486191840';
// The Clinician Funnel and the All Clinicians table are HISTORY views: they
// always reach back to this date regardless of the page's date filter, because
// a funnel scoped to one month can't show a pipeline that takes months to walk.
// Everything else on the page (Daily Activity, Composition, Ads, Weekly CPD)
// stays on the page window — spend is window-scoped, so its denominators must be.
const CLINICIAN_HISTORY_FROM = '2026-07-01';
// Order here IS the funnel order the dashboard renders. Stage ids and labels
// verified against the live HubSpot `dealstage` property on 2026-10-27.
//
// THE PIPELINE WAS REBUILT around 2026-10-20 into ONE linear path. Four stage ids
// survived it under new names, so a deal that was "Fully Onboarded" last month is
// "Call Scheduled" today without having moved:
//   4201261817  Clinician Inquiry      -> Clinician Inquiry Complete
//   4135230193  Fully Onboarded        -> Call Scheduled
//   4133870318  1st Sample Shipped     -> Sample Shipped
//   4164547317  1st Review Submitted   -> Review Submitted   (HubSpot: Won)
// 2nd and 3rd+ Review Submitted (4164547318 / 4164547319) were DELETED -- their
// hs_v2_date_entered_* properties no longer exist, so they are not requested.
// Five more were kept but renamed "(OLD) ..." -- see CLINICIAN_OLD_STAGES.
const CLINICIAN_STAGES = [
  { id: '4201261817', label: 'Clinician Inquiry Complete' },
  { id: '4471161546', label: 'Video Watched' },
  { id: '4471161547', label: 'Practice Details Complete' },
  { id: '4470045405', label: 'Preferences Complete' },
  { id: '4470045406', label: 'Credentials Submitted' },
  { id: '4135230193', label: 'Call Scheduled' },
  { id: '4474737370', label: 'Call Happened' },
  { id: '4133870318', label: 'Sample Shipped' },
  { id: '4164547317', label: 'Review Submitted' },
];
// The pre-rebuild stages, still live in HubSpot as "(OLD) ..." and still holding
// deals. They are NOT on the path: a deal sitting in one is reported in the
// funnel's side bucket and is never credited with a path stage on its account.
// Kept as a list rather than dropped so those deals render with a real name in
// the All Clinicians table instead of a raw stage id.
const CLINICIAN_OLD_STAGES = [
  { id: '4128510704', label: '(OLD) Meeting Scheduled' },
  { id: '4128510705', label: '(OLD) Meeting Happened' },
  { id: '4128510709', label: '(OLD) Signed Up' },
  { id: '4133870316', label: '(OLD) Form Submitted' },
  { id: '4133870317', label: '(OLD) Clinician Approved' },
];
// Referenced by id, never by array index. The previous code reached in as
// CLINICIAN_STAGES[0] / [5], which meant inserting a stage anywhere before
// Fully Onboarded silently repointed the velocity + CAC metrics at the wrong
// stage — the old comment above the list existed only to work around that.
const CLINICIAN_STAGE_MEETING_SCHEDULED = '4128510704';
// 4135230193 is now labelled CALL SCHEDULED. The constant keeps its old name
// because the brand dashboards' clinician "won" count (fetchClinicianOnboardedCount)
// and the funnel's velocity read it, and both still point at this stage id.
const CLINICIAN_STAGE_FULLY_ONBOARDED   = '4135230193';
// Every stage referenced by NAME anywhere below. Rates used to index cnt[] by
// position (cnt[7]/cnt[6] for the review rate, cnt[3] for close rate,
// reached[5] for velocity), which silently repointed at the wrong stages the
// moment Clinician Inquiry was inserted mid-list. Look them up by id instead.
// The legacy keys stay: they name (OLD) stages that still hold deals, and the
// Form-vs-Demo column still reads the Form Submitted stamp.
const CLS = {
  // the path
  INQUIRY_COMPLETE:      '4201261817', VIDEO_WATCHED:   '4471161546',
  PRACTICE_DETAILS:      '4471161547', PREFERENCES:     '4470045405',
  CREDENTIALS_SUBMITTED: '4470045406', CALL_SCHEDULED:  '4135230193',
  CALL_HAPPENED:         '4474737370', SAMPLE_SHIPPED:  '4133870318',
  REVIEW_SUBMITTED:      '4164547317',
  // same ids under their pre-rebuild names
  CLINICIAN_INQUIRY: '4201261817', FULLY_ONBOARDED: '4135230193',
  SAMPLE_1:          '4133870318', REVIEW_1:        '4164547317',
  // (OLD) stages
  MEETING_SCHEDULED: '4128510704', MEETING_HAPPENED:  '4128510705',
  SIGNED_UP:         '4128510709', FORM_SUBMITTED:    '4133870316',
  CLINICIAN_APPROVED:'4133870317',
};

// The Clinician Funnel, in the order the dashboard shows it. Three pre-CRM
// stages (ad + analytics), Inquiries from the Acquisition population, then the
// pipeline path from Video Watched to Review Submitted. The ad/analytics stages
// have no "here now": nobody sits in an impression. Window-scoped throughout,
// which is what lets the conversion rate from CTA Click to Inquiries mean
// anything. (The name is historical; it no longer has nine rows.)
//
// Inquiries stays CONTACT-based on purpose (Alex, 2026-10-27): Key Metrics is the
// authority for it. Clinician Inquiry Complete, the deal stage it stands in for,
// is therefore not drawn -- the two would be the same idea counted two ways, a
// few apart, one above the other.
const CLN_FUNNEL9 = [
  { key: 'impressions', label: 'Impressions',      sub: 'Meta \u00b7 Clinician campaigns' },
  { key: 'linkClicks',  label: 'Link Clicks',      sub: 'Meta \u00b7 Clinician campaigns' },
  { key: 'ctaClicks',   label: 'CTA Click',        sub: 'click_join_for_free events' },
  { key: 'inquiry',     label: 'Inquiries',        sub: 'clinician contacts created', acq: 'contacts' },
  { key: 'video',       label: 'Video Watched',             id: CLS.VIDEO_WATCHED },
  { key: 'practice',    label: 'Practice Details Complete', id: CLS.PRACTICE_DETAILS },
  { key: 'prefs',       label: 'Preferences Complete',      id: CLS.PREFERENCES },
  { key: 'creds',       label: 'Credentials Submitted',     id: CLS.CREDENTIALS_SUBMITTED },
  { key: 'callSched',   label: 'Call Scheduled',            id: CLS.CALL_SCHEDULED },
  { key: 'callHeld',    label: 'Call Happened',             id: CLS.CALL_HAPPENED },
  { key: 'sample',      label: 'Sample Shipped',            id: CLS.SAMPLE_SHIPPED },
  { key: 'review',      label: 'Review Submitted',          id: CLS.REVIEW_SUBMITTED },
];
// ONE path now. The three workflows (`clinician_workflow`) used to walk three
// different subsets of this pipeline; after the rebuild every new deal walks the
// same sequence whatever its workflow, so all three point at it. The workflow is
// still read and still shown in the All Clinicians table -- it just no longer
// changes which stages a deal can be credited with.
//
// Legacy deals that were already past the old Fully Onboarded when the pipeline
// was rebuilt now sit in Call Scheduled / Sample Shipped / Review Submitted. The
// monotonic closure below credits them with every stage before that, including
// the four intake stages that did not exist yet. Deliberate (Alex, 2026-10-27):
// the path is strictly sequential, and a funnel that widens as it descends reads
// as broken.
const CLINICIAN_PATH = CLINICIAN_STAGES.map(st => st.id);
// The day the rebuilt path went live (Eastern). Deals created before it are
// LEGACY: the funnel credits them only with stages HubSpot stamped, never by
// filling in the path behind them. Same day as CLN_SIGNUP_CUTOVER, kept as its
// own name because the two answer different questions.
const CLINICIAN_PATH_FROM = '2026-10-20';
// The path stages that existed BEFORE the rebuild, under their old names: Fully
// Onboarded, 1st Sample Shipped, 1st Review Submitted. Only these may be filled
// in behind a legacy deal; see the reached logic in buildClinicianFunnel.
const CLINICIAN_LEGACY_ERA = new Set(['4135230193', '4133870318', '4164547317']);
const CLINICIAN_FLOWS = {
  demo:    { label: 'Clinician Demo Flow',          stages: CLINICIAN_PATH, exits: ['4128854721', '4128510710'] },
  virtual: { label: 'Virtual Clinician Onboarding', stages: CLINICIAN_PATH, exits: ['4128854721', '4128510710'] },
  field:   { label: 'Field Rep Signup',             stages: CLINICIAN_PATH, exits: ['4128854721', '4128510710'] },
};
// HubSpot `clinician_workflow` option value → flow key. Option values verified
// against the live property on 2026-08-24 (value === label for all three).
const CLINICIAN_WORKFLOW_MAP = {
  'virtual signup':  'virtual',
  'onboarding demo': 'demo',
  'field rep':       'field',
};
// Short label for the All Clinicians table pill.
const CLINICIAN_FLOW_SHORT = { demo: 'Demo', virtual: 'Virtual', field: 'Field' };
// The `clinician_workflow` deal property is authoritative. Deals created before
// it existed have it blank, so those fall back to the old inference: ever
// entered Clinician Inquiry → Virtual, else Demo. An unrecognised value also
// falls through rather than inventing a fourth flow.
function clinicianFlowOf(p) {
  const raw = (p.clinician_workflow || '').trim().toLowerCase();
  const mapped = CLINICIAN_WORKFLOW_MAP[raw];
  if (mapped) return mapped;
  return clnEnteredAt(p, CLS.CLINICIAN_INQUIRY) ? 'virtual' : 'demo';
}
const CLINICIAN_STAGE_NO_SHOW = '4128854721';
const CLINICIAN_STAGE_NOT_A_FIT = '4128510710';
// Path + exits. (OLD) stages are deliberately NOT here: this list is what the
// funnel treats as a stage it can place a deal in, and an (OLD) stage places a
// deal nowhere on the path.
const CLINICIAN_ALL_STAGE_IDS = CLINICIAN_STAGES.map(x => x.id).concat([CLINICIAN_STAGE_NO_SHOW, CLINICIAN_STAGE_NOT_A_FIT]);
const CLINICIAN_OLD_STAGE_IDS = CLINICIAN_OLD_STAGES.map(x => x.id);
// Stage-entry timestamps give a true "ever reached this stage" signal (and the
// stamps velocity needs) rather than a current-stage snapshot.
//
// THE PROPERTY IS `hs_v2_date_entered_<stageId>`, NOT `hs_date_entered_<stageId>`.
// This file used the un-prefixed name everywhere and it DOES NOT EXIST in this
// portal — verified against the live HubSpot property API, which returns it in
// propertiesNotFound. Every read silently evaluated to undefined, so:
//   • the funnel's "ever reached" fell back entirely on the positional backfill
//   • velocity (tMS / tFO) was permanently NaN
//   • anything reading a stage-entry date counted zero of everything
// Three clinician stages have NO entry property at all: Meeting Scheduled (the
// pipeline's first stage), No Show and Not a Fit. A deal is created straight
// into Meeting Scheduled, so createdate is the honest stand-in there; the two
// exit stages are genuinely undated and must not be faked.
const CLN_NO_ENTERED_PROP = new Set([CLINICIAN_STAGE_MEETING_SCHEDULED, CLINICIAN_STAGE_NO_SHOW, CLINICIAN_STAGE_NOT_A_FIT]);
function clnEnteredProp(stageId) {
  return CLN_NO_ENTERED_PROP.has(stageId) ? null : 'hs_v2_date_entered_' + stageId;
}
// REAL STAMPS ONLY. This used to fall back to createdate for Meeting Scheduled.
// Every deal has a createdate, so that fallback made the "off-path stages count
// only when HubSpot stamped them" loop credit EVERY Virtual and Field deal with
// Meeting Scheduled — a stage those flows never touch. It inflated the Meeting
// Scheduled reached-count by the entire non-demo population, and that count is
// the denominator of Show Rate, so Show Rate was reading too low.
function clnEnteredAt(p, stageId) {
  const prop = clnEnteredProp(stageId);
  return prop ? (p[prop] || null) : null;
}
// A deal is CREATED into the first stage of its OWN flow, so createdate is
// legitimate evidence for that one stage — but only along the path the deal
// actually walks. Kept separate from clnEnteredAt so it can never be mistaken
// for a universal stamp and leak onto another flow's stages.
function clnPathStartAt(p, seqIds) {
  return clnEnteredAt(p, seqIds[0]) || p.createdate || null;
}
// (OLD) stamps are still requested: the Form-vs-Demo column reads the Form
// Submitted one, and a stamp is the only evidence of what a legacy deal walked.
const CLINICIAN_ENTERED_PROPS = CLINICIAN_ALL_STAGE_IDS.concat(CLINICIAN_OLD_STAGE_IDS).map(clnEnteredProp).filter(Boolean);
const CLINICIAN_DEAL_PROPS = [
  'dealstage', 'pipeline', 'clinician_meeting_date', 'clinician_meeting_booked_date',
  'clinician_attendance_status', 'clinician_qualification_outcome', 'createdate',
  'dealname', 'hubspot_owner_id',
  'utm_source', 'utm_medium', 'utm_campaign',
  // Which of the three workflows this deal belongs to. Authoritative — replaces
  // inferring it from whether the deal ever entered Clinician Inquiry.
  'clinician_workflow',
].concat(CLINICIAN_ENTERED_PROPS);
const CLINICIAN_CONTACT_PROPS = [
  'firstname','lastname','email','phone','clinician_specialty','clinician_type',
  'clinician_referral_source','npi_number','photo_verification_status','createdate',
  'message','proof_link','sample_preferences_notes','address','samples_tracking_number',
  'which_samples_shipped','clinician_license_credential_files',
  'utm_source','utm_medium','utm_campaign',
  'medical_degree_status','samples_arrival_date','number_of_samples_shipped',
  // Shipping address for Ready For Samples. The populated fields are `city` plus
  // the CUSTOM `contact_state` and `zip_code` — HubSpot's standard `state` and
  // `zip` are empty on every clinician checked, so do not swap these for them.
  'city','contact_state','zip_code',
  // "# Reviews Submitted" — a NUMBER on the contact (verified against the live
  // HubSpot property), so a cohort total is a SUM of this, not a row count.
  // It carries no date, so it can only ever be a running per-clinician total —
  // it cannot be attributed to a time period. Anything period-scoped must come
  // from the dated hs_v2_date_entered_<reviewStage> timestamps instead.
  'reviews_submitted',
  // The Clinician Admin App's own milestones (live 2026-10-20). Each is a DATE
  // property -- 'YYYY-MM-DD', no time -- written by the app as the clinician
  // completes that step, so read them through _clnDateKey, never _clnDayKey.
  // clinician_credentials_completed is what "Sign Up" now means.
  'clinician_inquiry_completed', 'clinician_video_watched', 'clinician_practice_completed',
  'clinician_preferences_completed', 'clinician_credentials_completed',
  'clinician_first_sample_shipped',
  // Labelled "Eligible For Samples" in HubSpot; the internal name is eligible_samples.
  'eligible_samples',
  'clinician_discount_store_url', 'clinician_review_link',
  'clinician_health_brand_preferences', 'clinician_product_category_preferences',
  // Clinician Inquiry Form card. NOTE clinician_app_review is the CONTACT field
  // HubSpot LABELS "Clinician Meeting Booked Date" -- a different property from
  // the DEAL's clinician_meeting_booked_date, which has the same label. There is
  // no contact property called clinician_meeting_booked_date.
  'clinician_app_review', 'gender', 'years_of_experience', 'clinician_signup_link',
];
// The Admin App milestone columns, in the order a clinician completes them.
// [row key, contact property]. One list so the table row, the contact fetch and
// any future definition read the same names.
const CLN_APP_MILESTONES = [
  ['inquiryCompleted',     'clinician_inquiry_completed'],
  ['videoWatched',         'clinician_video_watched'],
  ['practiceCompleted',    'clinician_practice_completed'],
  ['preferencesCompleted', 'clinician_preferences_completed'],
  ['credentialsCompleted', 'clinician_credentials_completed'],
  ['firstSampleShipped',   'clinician_first_sample_shipped'],
];

// A "won" clinician is one who reached FULLY ONBOARDED — there is no closed-won
// stage in the clinician pipeline and no revenue on the deal, so the brand-side
// definition (dealstage = closedwon, attributed by UTM) counts nothing at all
// for this channel. Confirmed by Alex 2026-09-17.
//
// Counted by STAGE-ENTRY timestamp, not current stage: a clinician who onboarded
// in the window and has since moved on to 1st Sample Shipped still onboarded in
// the window. hs_v2_date_entered_<id> is a datetime, so it filters on epoch ms.
async function fetchClinicianOnboardedCount(token, from, to) {
  if (!from || !to) return null;
  return hsCount(token, 'deals', [{
    filters: [
      { propertyName: 'pipeline', operator: 'EQ', value: CLINICIAN_PIPELINE_ID },
      { propertyName: 'hs_v2_date_entered_' + CLS.FULLY_ONBOARDED, operator: 'GTE', value: String(toMsET(from)) },
      { propertyName: 'hs_v2_date_entered_' + CLS.FULLY_ONBOARDED, operator: 'LTE', value: String(toMsET(to, true)) },
    ],
  }]);
}
// Webinars that actually happened, for the Qualified Demo count.
//
// These deals carry NO date_demo_booked — they are webinar registrations, not
// demo bookings — so fetchPipelineDeals never returns them and the demo loop
// cannot see them. Hence a separate count rather than a flag inside that loop.
//
// Counted by STAGE-ENTRY stamp, not current stage: a webinar that happened and
// then progressed to Closed Won has left the stage but still happened. "Moved to
// Webinar Happened" is exactly what the entry stamp records.
const WEBINAR_HAPPENED_STAGE = '3741686471';
// Deal-side label for the pre-launch tier. Reading the deal's own property is
// more reliable than the contact company-name matching used elsewhere, which
// only sees pre-launch contacts created inside the same window.
const PRE_LAUNCH_TIER = 'Pre-launch / just launching';
async function fetchWebinarHeldCount(token, from, to) {
  if (!token || !from || !to) return null;
  return hsCount(token, 'deals', [{
    filters: [
      { propertyName: 'hs_v2_date_entered_' + WEBINAR_HAPPENED_STAGE, operator: 'GTE', value: String(toMsET(from)) },
      { propertyName: 'hs_v2_date_entered_' + WEBINAR_HAPPENED_STAGE, operator: 'LTE', value: String(toMsET(to, true)) },
    ],
  }]);
}
// Deals whose ASSOCIATED CONTACT has a Webinar Date inside the window.
//
// There is no deal-side webinar date property in this portal (verified: six
// semantic property searches against `deals` return zero webinar fields, while
// the same search on `contacts` ranks webinar_date second), and HubSpot CRM
// search cannot filter one object by an associated object's property. So this
// has to resolve contacts -> deals through the association API, the same route
// countAttendeesClosedWon takes.
//
// webinar_date is stored at midnight UTC, so the bounds use toMsUTC — NOT the ET
// offset used for createdate. fetchWebinarRegistrants sets that precedent.
// Only the "webinar ran in this window" group is used here: its second OR-group
// (created in window + has ANY webinar_date) would pull in people registered for
// a webinar outside the window, which is not what "Webinar Date in window" means.
async function fetchWebinarDateDealIds(token, from, to) {
  if (!token || !from || !to) return null;
  const contacts = await hsSearch(token, 'contacts', [
    { filters: [
      { propertyName: 'webinar_date', operator: 'GTE', value: String(toMsUTC(from)) },
      { propertyName: 'webinar_date', operator: 'LTE', value: String(toMsUTC(to, true)) },
    ]},
  ], ['webinar_date','webinar_has_attended','average_monthly_web_traffic'], 200, [{ propertyName: 'webinar_date', direction: 'DESCENDING' }], 50);
  // Attendance for the Webinar No-Show Rate. Free — these are the same contacts
  // the deal lookup already pages through. Anything other than an explicit
  // 'true' counts as a no-show, so a blank (never reconciled) reads as no-show
  // rather than silently shrinking the denominator.
  const seen = new Map();
  // No-show by brand size (Alex, 2026-10-29), over EVERY registrant -- pre-launch
  // included, because whether pre-launch brands drive the no-shows is the
  // question it answers. Summed, it is also the Webinar no-show card's headline
  // (webinarTierTotals) and the funnel's Webinar no-show row. registrants/attended
  // below stay pre-launch-free; since 2026-10-29 nothing on the page shows them.
  const byTier = { pre: { reg: 0, att: 0 }, k0to10: { reg: 0, att: 0 }, k10plus: { reg: 0, att: 0 }, unknown: { reg: 0, att: 0 } };
  const tierSeen = new Set();
  for (const c of (contacts || [])) {
    if (!c || !c.id || tierSeen.has(String(c.id))) continue;
    tierSeen.add(String(c.id));
    const wt = String(c.properties?.average_monthly_web_traffic || '').toLowerCase();
    // "Very Small" is the webinar-funnel label, not a traffic tier, so it is
    // grouped with blank as unknown rather than guessed into a size.
    const t = wt.includes('pre-launch') ? 'pre' : is0to10KTier(wt) ? 'k0to10'
      : (wt && wt !== 'very small') ? 'k10plus' : 'unknown';
    byTier[t].reg++;
    if (String(c.properties?.webinar_has_attended || '').toLowerCase() === 'true') byTier[t].att++;
  }
  for (const c of (contacts || [])) {
    if (!c || !c.id) continue;
    // Pre-launch is excluded from every Volume and Quality figure. Matched on
    // the contact's own tier, lowercased, because this field is free-text on
    // contacts and the exact casing of the option has varied.
    if (String(c.properties?.average_monthly_web_traffic || '').toLowerCase().includes('pre-launch')) continue;
    seen.set(String(c.id), c);
  }
  let registrants = 0, attended = 0;
  for (const c of seen.values()) {
    registrants++;
    if (String(c.properties?.webinar_has_attended || '').toLowerCase() === 'true') attended++;
  }
  const ids = [...seen.keys()];
  if (!ids.length) return { dealIds: new Set(), contacts: 0, failed: 0, registrants: 0, attended: 0, byTier };
  // Batch reads cap at 100 inputs. Chunk and accumulate partial results rather
  // than collapsing to zero on one bad batch — the failure mode that silently
  // zeroed webinar Closed Won before.
  const CHUNK = 100;
  const dealIds = new Set();
  let failed = 0;
  for (let i = 0; i < ids.length; i += CHUNK) {
    const batch = ids.slice(i, i + CHUNK);
    if (SUBREQ.exhausted) { failed += batch.length; continue; }
    try {
      SUBREQ.n++; SUBREQ.hubspot++;
      const r = await fetch('https://api.hubapi.com/crm/v4/associations/contacts/deals/batch/read', {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ inputs: batch.map(id => ({ id })) }),
      });
      if (!r.ok) {
        console.error('fetchWebinarDateDealIds assoc', r.status, (await r.text()).slice(0, 200));
        failed += batch.length; continue;
      }
      const j = await r.json();
      for (const row of (j.results || [])) {
        for (const t of (row.to || [])) {
          const did = String(t.toObjectId || '');
          if (did) dealIds.add(did);
        }
      }
    } catch (e) {
      console.error('fetchWebinarDateDealIds assoc threw', e && e.message);
      failed += batch.length;
    }
  }
  // The deal metrics these feed only ever see filterActiveBrands(...) — Paused,
  // Churned and Never Implemented deals are excluded from the pipeline before
  // processPipelineDeals runs. Associations carry no such filter, so read
  // brand_status and apply the SAME rule, or this adds back deals the metric
  // deliberately drops and the two halves stop describing one population.
  const active = new Set();
  let dealsFailed = 0;
  const resolved = [...dealIds];
  for (let i = 0; i < resolved.length; i += CHUNK) {
    const batch = resolved.slice(i, i + CHUNK);
    if (SUBREQ.exhausted) { dealsFailed += batch.length; continue; }
    try {
      SUBREQ.n++; SUBREQ.hubspot++;
      const r = await fetch('https://api.hubapi.com/crm/v3/objects/deals/batch/read', {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ inputs: batch.map(id => ({ id })), properties: ['brand_status','average_monthly_web_traffic__cloned_'] }),
      });
      if (!r.ok) {
        console.error('fetchWebinarDateDealIds deals', r.status, (await r.text()).slice(0, 200));
        dealsFailed += batch.length; continue;
      }
      const j = await r.json();
      for (const dd of filterActiveBrands(j.results || [])) {
        // Pre-launch is out of the Qualified Demo definition, so it is out of
        // the population those demos come from as well.
        if ((dd.properties?.average_monthly_web_traffic__cloned_ || '') === PRE_LAUNCH_TIER) continue;
        active.add(String(dd.id));
      }
    } catch (e) {
      console.error('fetchWebinarDateDealIds deals threw', e && e.message);
      dealsFailed += batch.length;
    }
  }
  if (failed || dealsFailed) {
    console.warn(`fetchWebinarDateDealIds: PARTIAL — ${failed}/${ids.length} contact lookups and `
      + `${dealsFailed}/${resolved.length} deal lookups failed; ${active.size} active of ${dealIds.size} resolved`);
  }
  return { dealIds: active, contacts: ids.length, resolved: dealIds.size, failed: failed + dealsFailed, registrants, attended, byTier };
}

// Folds webinar-date deals into "Demos to occur" and "Demos supposed to happen".
// Both additions are DEDUPED against the deals the metric already counts, so a
// deal that has a demo booked in the window AND an associated webinar-date
// contact is counted once, not twice.
function applyWebinarDateDeals(periodData, res) {
  if (!periodData || !periodData.pipeline || !res || !res.dealIds) return;
  const pl = periodData.pipeline;
  const ext = pl.extendedDealIds instanceof Set ? pl.extendedDealIds : new Set();
  const sup = pl.supposedDealIds instanceof Set ? pl.supposedDealIds : new Set();
  let extraExt = 0, extraSup = 0;
  for (const id of res.dealIds) {
    if (!ext.has(id)) extraExt++;
    if (!sup.has(id)) extraSup++;
  }
  pl.webinarDateDealCount = res.dealIds.size;
  pl.webinarDateContacts = res.contacts || 0;
  pl.webinarRegistrants = res.registrants || 0;
  pl.webinarAttended = res.attended || 0;
  pl.webinarNoShow = Math.max(0, (res.registrants || 0) - (res.attended || 0));
  pl.webinarByTier = res.byTier || null;
  // Every registrant, pre-launch included (Alex, 2026-10-29): the Webinar no-show
  // card's headline. Summed from byTier so the headline is exactly the sum of
  // the by-size rows under it, and the funnel's Webinar no-show row reads it too.
  // webinarRegistrants above stays pre-launch-free but is no longer displayed.
  const _wa = webinarTierTotals(res.byTier);
  pl.webinarRegistrantsAll = _wa ? _wa.reg : null;
  pl.webinarAttendedAll = _wa ? _wa.att : null;
  pl.webinarDateExtraExtended = extraExt;
  pl.webinarDateExtraSupposed = extraSup;
  pl.totalExtended = (pl.totalExtended || 0) + extraExt;
}

function webinarTierTotals(bt) {
  if (!bt) return null;
  let reg = 0, att = 0;
  for (const k of Object.keys(bt)) { reg += bt[k].reg || 0; att += bt[k].att || 0; }
  return { reg, att };
}
// No-show % over every registrant; null when there were none or the split is missing.
function webinarNoShowRateAll(pl) {
  const reg = pl?.webinarRegistrantsAll;
  return reg > 0 ? ((reg - (pl.webinarAttendedAll || 0)) / reg) * 100 : null;
}

// Folds the webinar count into a period's Qualified Demo totals. Kept additive
// and separate so webinarHeldCount stays legible on its own — a Qualified Demo
// figure that silently mixes two populations is impossible to reconcile against
// either source otherwise.
// ── Brand Conversion Funnel: Sales-pipeline deal stages (Alex, 2026-10-29) ──
// A COHORT, like the Clinician Funnel: the deals created in the window (Eastern),
// pre-launch excluded on the deal's own tier. Reached = ever got to the stage;
// Here now = sitting in it today; from-prior = of the deals that reached the
// stage(s) above, the share that reached this one (so it is never over 100%).
//
// Reached is HubSpot's own stage-entry stamp OR the current stage, plus only the
// implications that are true by definition -- a demo needs an appointment, a
// webinar attended needs a registration, a churned brand had signed. Some deals
// are created straight into Closed Won with no demo at all; nothing is invented
// for them, and the card says how many there are.
// Decision Maker Brought-In and Contract Sent are NOT tracked (Alex, 2026-10-29):
// the team does not use them -- in Oct 2026, 2 of 66 demos reached Decision Maker
// and none reached Contract Sent -- so Closed Won follows Demo Happened directly.
const BRAND_PIPELINE_ID = 'default';
const BST = {
  appt: 'appointmentscheduled', demo: '1084214349', interested: '3722491612',
  won: 'closedwon', lost: 'closedlost',
  noShow: '3453957850', notFit: '1062974581', churned: '3453925110',
  webReg: '3741686470', webHap: '3741686471',
};
// Every stage the card shows. The table is appt -> demo -> won; the two webinar
// stages are computed here but shown in their own box beside it.
const BRAND_FUNNEL_PATH = [BST.appt, BST.webReg, BST.demo, BST.webHap, BST.won];
const BRAND_FUNNEL_EXITS = [BST.interested, BST.noShow, BST.notFit, BST.lost, BST.churned];
const BRAND_STAGE_IMPLIES = { [BST.demo]: [BST.appt], [BST.webHap]: [BST.webReg], [BST.churned]: [BST.won] };
// From-prior, as on the Clinician Funnel: of the deals that reached the stage
// above, the share that ALSO reached this one -- so the numerator is always
// inside this row's own Reached and the rate is never over 100%. Closed Won is
// measured against Demo Happened, the row above it -- the webinar stages sit in
// their own box (Alex, 2026-10-29), so a deal that won through a webinar is in
// Closed Won's Reached but not its rate; the card says how many. Appointment
// Scheduled and Webinar Registered have none here -- the card divides the first
// by Demo clicks, a page figure.
const BRAND_STAGE_PREV = { [BST.demo]: [BST.appt], [BST.webHap]: [BST.webReg], [BST.won]: [BST.demo] };
const BRAND_STAGE_PROPS = ['dealstage', 'createdate', 'average_monthly_web_traffic__cloned_', 'demo_attendance_status']
  .concat([...BRAND_FUNNEL_PATH, ...BRAND_FUNNEL_EXITS].map(id => 'hs_v2_date_entered_' + id));

// THROWS when HubSpot refused any page (or the subrequest pool was spent):
// hsSearch hands back what it had, and a partial cohort would read as a real
// collapse -- and, on a long span, be KV-cached as one. Same refusal test the
// brand trend uses (see "Count 0 under a healthy Ad Spend area", 2026-10-09).
async function fetchBrandStageDeals(token, from, to) {
  if (!token || !from || !to) throw new Error('brand stage deals: no token or window');
  const _err0 = HS_ERR.n;
  // 6,000 Sales-pipeline deals in all (2026-10); 50 pages = 10,000 rows covers
  // All Time. Newest first, so a truncation would drop the OLDEST deals.
  const rows = await hsSearch(token, 'deals', [{ filters: [
    { propertyName: 'pipeline', operator: 'EQ', value: BRAND_PIPELINE_ID },
    { propertyName: 'createdate', operator: 'GTE', value: String(toMsET(from)) },
    { propertyName: 'createdate', operator: 'LTE', value: String(toMsET(to, true)) },
  ]}], BRAND_STAGE_PROPS, 200, [{ propertyName: 'createdate', direction: 'DESCENDING' }], 50);
  if (HS_ERR.n > _err0 || SUBREQ.exhausted) throw new Error('brand stage deals: HubSpot refused -- not using a partial cohort');
  return rows;
}

// The set of stages one deal has reached, by the rules above.
function brandReachedStages(p) {
  const got = new Set();
  for (const id of [...BRAND_FUNNEL_PATH, ...BRAND_FUNNEL_EXITS]) {
    if (p && p['hs_v2_date_entered_' + id]) got.add(id);
  }
  if (p && p.dealstage) got.add(String(p.dealstage));
  // A held demo on the attendance field IS Demo Happened, whatever the stage
  // says: 8 of the 62 Oct 2026 deals with one were never moved out of
  // Appointment Scheduled (or jumped past Demo Happened).
  if (p && String(p.demo_attendance_status || '').startsWith('Demo Given')) got.add(BST.demo);
  for (const id of [...got]) for (const imp of (BRAND_STAGE_IMPLIES[id] || [])) got.add(imp);
  return got;
}

// One window's cohort. null when there is no window (All Time has no prior).
function buildBrandStageFunnel(deals, from, to) {
  if (!from || !to) return null;
  const lo = toMsET(from), hi = toMsET(to, true);
  const rows = [];
  const seen = new Set();
  for (const d of (deals || [])) {
    if (!d || !d.id || seen.has(String(d.id))) continue;
    const p = d.properties || {};
    const t = new Date(p.createdate).getTime();
    if (isNaN(t) || t < lo || t > hi) continue;
    if ((p.average_monthly_web_traffic__cloned_ || '') === PRE_LAUNCH_TIER) continue;
    seen.add(String(d.id));
    const reached = brandReachedStages(p);
    // held = a demo or a webinar on record; only the skip note reads it, and a
    // won deal that came in through a webinar did not skip anything.
    rows.push({ cur: String(p.dealstage || ''), reached,
      held: reached.has(BST.demo) || reached.has(BST.webHap),
      // No tracked stage on record but the win (or the churn that implies it).
      // Decision Maker / Contract Sent are not fetched, so this is "no funnel
      // stage", not "created straight into Closed Won".
      direct: [...reached].every(id => id === BST.won || id === BST.churned) });
  }
  const stages = {};
  for (const id of BRAND_FUNNEL_PATH) {
    const prev = BRAND_STAGE_PREV[id] || null;
    const isWon = id === BST.won;
    let reached = 0, here = 0, num = 0, den = 0, noDemo = 0, direct = 0, viaWebinar = 0;
    for (const r of rows) {
      const hit = r.reached.has(id);
      if (hit) reached++;
      if (r.cur === id) here++;
      if (prev && prev.some(x => r.reached.has(x))) { den++; if (hit) num++; }
      if (isWon && hit && !r.reached.has(BST.demo)) {
        if (!r.held) { noDemo++; if (r.direct) direct++; } else viaWebinar++;
      }
    }
    stages[id] = { reached, here,
      fromPrevNum: prev ? num : null, fromPrevDen: prev ? den : null,
      fromPrevPct: (prev && den > 0) ? (num / den) * 100 : null };
    // Closed Won only -- the won deals outside its rate's base, for the card's
    // note: no recorded demo or webinar (of which, created straight into Closed
    // Won with nothing else on record), and won through the webinar route.
    if (isWon) Object.assign(stages[id], { noDemo, direct, viaWebinar });
  }
  const exits = {};
  for (const id of BRAND_FUNNEL_EXITS) {
    let reached = 0, here = 0;
    let viaWebinar = 0;
    for (const r of rows) {
      if (r.reached.has(id)) { reached++; if (!r.reached.has(BST.appt) && r.reached.has(BST.webReg)) viaWebinar++; }
      if (r.cur === id) here++;
    }
    // No Show is shared by both routes; most are webinar no-shows, so say so.
    exits[id] = id === BST.noShow ? { reached, here, viaWebinar } : { reached, here };
  }
  return { total: rows.length, stages, exits };
}

// ---------------------------------------------------------------------------
// Pilot Dashboard (2026-11-02). Every deal carrying a Pilot Waitlist Status or
// Outreach Date -- the pilot-waitlist outreach that began 2026-10-20. There is
// NO date window: the population is the property itself. Revenue reads
// `amount` as MRR, the convention Signed ARR uses everywhere else (ARR = x12).
// ---------------------------------------------------------------------------
// HubSpot's option order. An option added later still shows, after these.
const PILOT_STATUSES = ['Outreach Sent / No Response', 'Onboarding Link Requested', 'Needs More Time', 'Not Interested'];
const PILOT_NO_STATUS = '(No status)';
const PILOT_PROPS = ['dealname', 'pipeline', 'dealstage', 'amount', 'closedate', 'createdate',
  'pilot_waitlist_status', 'pilot_waitlist_outreach_date',
  // Closed Won "reached" = these stamps or the current stage; Churned => won.
  'hs_v2_date_entered_closedwon', 'hs_v2_date_entered_3453925110'];
const PILOT_HISTORY_BATCH = 50;
const PILOT_MAX_PAGES = 25;   // 5,000 deals; 204 in Nov 2026

async function fetchPilotDeals(token) {
  if (!token) throw new Error('pilot deals: no token');
  const _err0 = HS_ERR.n;
  // Two groups = OR: a deal with only an outreach date is still on the list.
  const rows = await hsSearch(token, 'deals', [
    { filters: [{ propertyName: 'pilot_waitlist_status', operator: 'HAS_PROPERTY' }] },
    { filters: [{ propertyName: 'pilot_waitlist_outreach_date', operator: 'HAS_PROPERTY' }] },
  ], PILOT_PROPS, 200, [{ propertyName: 'createdate', direction: 'DESCENDING' }], PILOT_MAX_PAGES);
  if (HS_ERR.n > _err0 || SUBREQ.exhausted) throw new Error('pilot deals: HubSpot refused -- not showing a partial list');
  if (rows.length >= PILOT_MAX_PAGES * 200) throw new Error('pilot deals: hit the ' + (PILOT_MAX_PAGES * 200) + '-row cap -- raise PILOT_MAX_PAGES');
  return rows;
}

// {stageId: {label, order, pipeline}} from HubSpot's own pipeline config, so a
// stage nobody has mapped (Decision Maker, a new pipeline) still gets its real
// name and place. Optional: a failure returns {} and the page falls back to its
// own labels -- it never fails the deal list, and never counts as a refusal.
async function fetchDealStageMeta(token) {
  if (!token || SUBREQ.exhausted) return {};
  try {
    SUBREQ.n++; SUBREQ.hubspot++;
    const r = await fetch('https://api.hubapi.com/crm/v3/pipelines/deals', { headers: { Authorization: `Bearer ${token}` } });
    if (!r.ok) { console.error('pipelines/deals ' + r.status); await azDrain(r); return {}; }
    const d = await r.json();
    const out = {};
    (d.results || []).forEach((pl, pi) => {
      (pl.stages || []).forEach(st => {
        out[st.id] = { label: st.label, order: pi * 1000 + (Number(st.displayOrder) || 0), pipeline: pl.id };
      });
    });
    return out;
  } catch (e) { console.error('pipelines/deals failed:', e && e.message); return {}; }
}

// Every value pilot_waitlist_status has ever held, per deal: {id: [values]}.
// Search cannot return history, so this is a batch read by id. Returns null if
// any batch is refused -- the funnel then says history did not load and counts
// current statuses only, rather than passing a partial history off as whole.
async function fetchPilotStatusHistory(token, ids) {
  if (!token) return null;
  const out = {};
  for (let i = 0; i < ids.length; i += PILOT_HISTORY_BATCH) {
    const inputs = ids.slice(i, i + PILOT_HISTORY_BATCH).map(id => ({ id: String(id) }));
    let r = null;
    for (let attempt = 0; attempt < 3; attempt++) {
      if (SUBREQ.exhausted) return null;
      SUBREQ.n++; SUBREQ.hubspot++;
      try {
        r = await fetch('https://api.hubapi.com/crm/v3/objects/deals/batch/read', {
          method: 'POST',
          headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json' },
          body: JSON.stringify({ inputs, properties: ['pilot_waitlist_status'], propertiesWithHistory: ['pilot_waitlist_status'] }),
        });
      } catch (e) { r = null; if (noteSubreqError(e)) return null; await sleep(500 * (attempt + 1)); continue; }
      if (r.status === 429) { azDrain(r); r = null; await sleep(1000 * (attempt + 1)); continue; }
      break;
    }
    if (!r || !r.ok) { if (r) { console.error('pilot status history ' + r.status); azDrain(r); } return null; }
    const d = await r.json();
    for (const row of (d.results || [])) {
      const h = ((row.propertiesWithHistory || {}).pilot_waitlist_status || []);
      out[String(row.id)] = h.map(x => x && x.value).filter(Boolean).map(String);
    }
  }
  return out;
}

// Waitlist funnel: Outreach Sent -> Onboarding Link Requested -> Closed Won,
// with the other replies as side exits. Reached = ever held (history, plus the
// current value); Here now = holds it today. Nothing is back-filled: a deal won
// without ever requesting a link is NOT counted as having requested one, so
// Closed Won's "from prior" is strictly of the deals that did.
const PILOT_LINK = 'Onboarding Link Requested';
const PILOT_OUTREACH = 'Outreach Sent / No Response';
function buildPilotFunnel(list, statusOrder, history) {
  const ok = !!history;
  const reachedOf = d => {
    const got = new Set(ok ? (history[d.id] || []) : []);
    if (d.status !== PILOT_NO_STATUS) got.add(d.status);
    return got;
  };
  const rows = list.map(d => ({ d, got: reachedOf(d) }));
  const agg = (reachFn, hereFn, prevFn) => {
    const r = rows.filter(x => reachFn(x));
    const prev = prevFn ? rows.filter(x => prevFn(x)) : null;
    const won = r.filter(x => x.d.won);
    return {
      reached: r.length, here: rows.filter(x => hereFn(x)).length,
      fromPrevNum: prev ? prev.filter(x => reachFn(x)).length : null, fromPrevDen: prev ? prev.length : null,
      won: won.length, mrr: won.reduce((s, x) => s + (x.d.mrr || 0), 0),
    };
  };
  const isLink = x => x.got.has(PILOT_LINK);
  const isWon = x => x.d.reachedWon;
  const path = [
    // Every deal on the list was reached out to: that is how it got here.
    Object.assign({ key: 'outreach', label: 'Outreach Sent', kind: 'path' }, agg(() => true, x => x.d.status === PILOT_OUTREACH, null)),
    Object.assign({ key: 'link', label: PILOT_LINK, kind: 'path' }, agg(isLink, x => x.d.status === PILOT_LINK, () => true)),
    Object.assign({ key: 'won', label: 'Closed Won', kind: 'path' }, agg(isWon, x => x.d.won, isLink)),
  ];
  const exits = statusOrder.filter(s => s !== PILOT_OUTREACH && s !== PILOT_LINK && s !== PILOT_NO_STATUS)
    .map(s => Object.assign({ key: s, label: s, kind: 'exit' }, agg(x => x.got.has(s), x => x.d.status === s, () => true)));
  return {
    historyOk: ok, rows: path.concat(exits),
    wonWithoutLink: rows.filter(x => isWon(x) && !isLink(x)).length,
    // Deals whose status moved at least once -- the reason Reached can exceed Here now.
    moved: ok ? rows.filter(x => new Set(history[x.d.id] || []).size > 1).length : null,
  };
}

// A HubSpot DATE property: 'YYYY-MM-DD', an ISO midnight-UTC string, or epoch
// ms at midnight UTC. Read in UTC -- etDayKeyOf would shift it to the day before.
function pilotDateKey(v) {
  if (!v) return null;
  const s = String(v);
  if (/^\d{4}-\d{2}-\d{2}/.test(s)) return s.slice(0, 10);
  if (/^\d+$/.test(s)) return fmt(new Date(parseInt(s, 10)));
  return null;
}

// ─── Skincare Dashboard (Phase 1, 2026-11-10) ──────────────────────────────
// "Skincare" always means skincare + hair care + clean beauty / cosmetics.
// Phase 1 is HubSpot only: the skincare brand pipeline and the dermatologist
// clinician funnel. Reviews ordered / submitted, engagement and capacity read the
// app's tables and wait on the Metabase key (memory: skincare-dashboard-spec).
//
// A demo-stage brand has no app record, so skincare is read off the DEAL's
// "Brand Product Category" (brand_product_category). It is being converted to a
// multiple-checkbox field carrying the app's Health Concern names; HubSpot stores
// a multi-checkbox value as 'A;B;C', so this splits on ';' and also accepts the
// plain text the field holds today.
const SKINCARE_CONCERN = 'Skin & haircare';
// The booking form's options (2026-11-13) are 'Vitamins & Supplements',
// 'Skin & Haircare / Clean Beauty', 'Medical Devices' and 'Other' -- so the
// skincare option is matched by its leading 'Skin & haircare', any case, with or
// without the '/ Clean Beauty' tail (an exact match on the app's concern name
// counted none of them).
function isSkincareCategory(v) {
  return String(v || '').split(';').some(x => /^skin\s*&\s*hair\s*care\b/i.test(x.trim()));
}
const SKINCARE_DEAL_PROPS = ['dealname', 'dealstage', 'pipeline', 'createdate', 'closedate', 'brand_product_category',
  'hs_v2_date_entered_appointmentscheduled', 'hs_v2_date_entered_1084214349', 'hs_v2_date_entered_closedwon',
  // Webinar stamps: a webinar deal never booked a demo, so it must not fall
  // back to createdate as a Demo Scheduled.
  'hs_v2_date_entered_3741686470', 'hs_v2_date_entered_3741686471'];
// Signed = closed won now, or churned since signing (either churn stage, the
// set fetchChurnedByCloseDate gives the Brand Dashboard).
const SKINCARE_SIGNED_STAGES = ['closedwon', '3453925110', '3517067985'];
// Every Sales-pipeline deal with the category filled. No date filter: the field
// only starts filling when the booking form asks for it, so the set is small, and
// the windows are cut in memory. Throws on a refused search rather than returning
// an empty pipeline that would read as "no skincare demos".
async function fetchSkincareBrandDeals(token) {
  const e0 = HS_ERR.n;
  const deals = await hsSearch(token, 'deals', [{ filters: [
    { propertyName: 'pipeline', operator: 'EQ', value: 'default' },
    { propertyName: 'brand_product_category', operator: 'HAS_PROPERTY' },
  ] }], SKINCARE_DEAL_PROPS, 200, [{ propertyName: 'createdate', direction: 'DESCENDING' }], 25);
  if (HS_ERR.n > e0 || SUBREQ.exhausted) throw new Error('HubSpot refused the skincare deal search');
  return deals;
}
// Every dermatologist clinician, fetched from the CONTACT side: the specialty
// lives on the contact, and there are few of them (163 on 2026-11-10), so one
// contact search plus two batch reads beats walking the whole clinician pipeline.
// Returns the same {deals, contactsByDeal} shape the Clinician builders take, so
// buildClinicianComposition and clinicianReached apply unchanged.
async function fetchDermClinicians(token) {
  const e0 = HS_ERR.n;
  const contacts = await hsSearch(token, 'contacts', [{ filters: [
    { propertyName: 'clinician_specialty', operator: 'EQ', value: 'Dermatology' },
  ] }], CLINICIAN_CONTACT_PROPS, 200, [{ propertyName: 'createdate', direction: 'DESCENDING' }], 25);
  if (HS_ERR.n > e0 || SUBREQ.exhausted) throw new Error('HubSpot refused the dermatologist contact search');
  const byContact = {};
  for (const c of contacts) byContact[String(c.id)] = Object.assign({ __cid: String(c.id) }, c.properties || {});
  const chunk = (arr, n) => { const o = []; for (let i = 0; i < arr.length; i += n) o.push(arr.slice(i, i + n)); return o; };
  const dealToContact = {};
  for (const batch of chunk(Object.keys(byContact), 100)) {
    const r = await _clnBatchPost('https://api.hubapi.com/crm/v4/associations/contacts/deals/batch/read', token,
      JSON.stringify({ inputs: batch.map(id => ({ id })) }));
    if (!r.ok) { azDrain(r); throw new Error('dermatologist deal associations ' + r.status); }
    const j = await r.json();
    for (const row of (j.results || [])) {
      const cid = row.from && String(row.from.id);
      for (const t of (row.to || [])) { const did = t && t.toObjectId && String(t.toObjectId); if (did && !dealToContact[did]) dealToContact[did] = cid; }
    }
  }
  const deals = [];
  for (const batch of chunk(Object.keys(dealToContact), 100)) {
    const r = await _clnBatchPost('https://api.hubapi.com/crm/v3/objects/deals/batch/read', token,
      JSON.stringify({ properties: CLINICIAN_DEAL_PROPS, inputs: batch.map(id => ({ id })) }));
    if (!r.ok) { azDrain(r); throw new Error('dermatologist deals ' + r.status); }
    const j = await r.json();
    for (const d of (j.results || [])) if ((d.properties || {}).pipeline === CLINICIAN_PIPELINE_ID) deals.push(d);
  }
  // Contacts through the Clinician page's OWN reader, so duplicate records on one
  // deal merge the same way (first non-empty value per field). Then keep only
  // deals whose MERGED record is a dermatologist -- the Clinician page's
  // Specialty filter applied to the same record.
  const e1 = HS_ERR.n;
  const contactsByDeal = await fetchClinicianContacts(token, deals.map(d => String(d.id)));
  // fetchClinicianContacts logs a failed batch rather than throwing, so a read
  // that returned NOTHING for deals that exist is the refusal signal here.
  if (HS_ERR.n > e1 || SUBREQ.exhausted || (deals.length && !Object.keys(contactsByDeal).length))
    throw new Error('HubSpot refused the dermatologist contact read');
  for (const id of Object.keys(contactsByDeal)) {
    if ((contactsByDeal[id].clinician_specialty || '').trim() !== 'Dermatology') delete contactsByDeal[id];
  }
  return { deals: deals.filter(d => contactsByDeal[d.id]), contactsByDeal, contactCount: contacts.length };
}
// Skincare brand pipeline for one window. HubSpot keeps only a deal's CURRENT
// stage, so each step is dated by the moment the deal ENTERED it (the v2 stamp),
// never by where it sits now -- a demo that has since signed still counts as a
// demo completed in the window it happened. Signed is closedate in the window on a
// deal that is closed won now or churned since (the Brand Dashboard's basis).
// No from/to = all time (the page has no time frame): any dated step counts.
// match = which Brand Product Category values count (default: Skin & haircare).
function buildSkincareBrandWindow(deals, from, to, match) {
  const isCat = match || isSkincareCategory;
  const inW = (v) => { const k = _clnDayKey(v); return !!k && (!from || k >= from) && (!to || k <= to); };
  let scheduled = 0, completed = 0, signed = 0;
  for (const d of deals) {
    const p = d.properties || {};
    if (!isCat(p.brand_product_category)) continue;
    const st = (p.dealstage || '').trim();
    // A demo deal is created INTO Appointment Scheduled, and some carry no stamp
    // for the stage they were created in, so createdate stands in -- but only
    // for a deal that could have started there. A webinar registration, or a
    // renewal / "- New Deal" created straight into Closed Won with no demo
    // stamp, never booked a demo (the brandReachedStages rule).
    const offPath = !!(p.hs_v2_date_entered_3741686470 || p.hs_v2_date_entered_3741686471)
      || (['3741686470', '3741686471', 'closedwon', '3453925110', '3517067985'].indexOf(st) >= 0 && !p.hs_v2_date_entered_1084214349);
    if (inW(p.hs_v2_date_entered_appointmentscheduled || (offPath ? null : p.createdate))) scheduled++;
    if (inW(p.hs_v2_date_entered_1084214349)) completed++;
    if (SKINCARE_SIGNED_STAGES.indexOf(st) >= 0 && inW(p.closedate)) signed++;
  }
  return { scheduled, completed, signed };
}
// One dermatologist per CONTACT, credited with the furthest any of their deals
// reached. Type grouped (MD + DO = MD/DO, ...) exactly as the Clinician pages.
function _dermPeople(deals, contactsByDeal) {
  const P = {};
  for (const d of deals) {
    const cp = contactsByDeal[d.id]; if (!cp) continue;
    const id = cp.__cid;
    const r = clinicianReached(d.properties || {}).reachedIds;
    const o = P[id] || (P[id] = { id, type: clinicianTypeGroup((cp.clinician_type || '').trim() || 'Not set'),
      created: _clnDayKey(cp.createdate), signUp: null, sample: false, review: false });
    const sk = clnSignUpKey(cp, d.properties || {});
    if (sk && (!o.signUp || sk < o.signUp)) o.signUp = sk;
    if (r.has(CLS.SAMPLE_SHIPPED)) o.sample = true;
    if (r.has(CLS.REVIEW_SUBMITTED)) o.review = true;
  }
  return Object.values(P);
}
// The four funnel steps over a set of people, overall and per clinician type.
function _dermSteps(people) {
  const by = {};
  const add = (t, k) => { const o = by[t] || (by[t] = { inquiries: 0, signUps: 0, samples: 0, reviews: 0 }); o[k]++; };
  const tot = { inquiries: 0, signUps: 0, samples: 0, reviews: 0 };
  for (const x of people) {
    // The steps are sequential, so a later one implies the earlier ones: a legacy
    // clinician shipped a sample before sign-up dates were recorded still signed
    // up. Without this the funnel could widen at Samples Shipped.
    const review = x.review, sample = x.sample || review, signUp = !!x.signUp || sample;
    tot.inquiries++; add(x.type, 'inquiries');
    if (signUp) { tot.signUps++; add(x.type, 'signUps'); }
    if (sample) { tot.samples++; add(x.type, 'samples'); }
    if (review) { tot.reviews++; add(x.type, 'reviews'); }
  }
  return Object.assign(tot, { byType: by });
}
// All time: the page has no time frame. Every dermatologist in HubSpot, each
// credited with the furthest step any of their deals reached.
function buildSkincareDerm(deals, contactsByDeal) {
  const people = _dermPeople(deals, contactsByDeal);
  return { allTime: _dermSteps(people), people: people.length };
}

// ── Metabase: app data via its Snowflake copy ───────────────────────────────
// The read-only API key lives in the METABASE_API_KEY secret (Alex stores it
// with `wrangler secret put`; it is never logged or returned). Native SQL runs
// against MB_DB, the Snowflake database that mirrors the app's Postgres nightly
// (~4:30am ET), so app numbers are up to a day behind. Its HubSpot copy stopped
// syncing 2026-10-25: HubSpot data still comes from HubSpot directly.
const METABASE_URL = 'https://frontrowmd.metabaseapp.com';
const MB_DB = 67;
// /api/dataset returns at most this many rows. A query that hits it is cut short,
// so mbQuery throws rather than hand back a silent undercount: aggregate in SQL.
const MB_ROW_CAP = 2000;
// App tables the dashboard will read, keyed by name without the dbt prefix
// (STG_ / FCT_ / INT_ / DIM_), with what each one feeds.
const MB_NEEDED_TABLES = {
  NOTES: 'reviews submitted (shared / approved)',
  REVIEW_ORDERS: 'reviews ordered by brand',
  REVIEW_ORDER_ITEMS: 'reviews ordered / delivered counts',
  CLINICIANS: 'clinician provider count, HubSpot link',
  PROVIDER_PROFILES: 'clinician specialty breakdown',
  BRANDS: 'active brands, churned brands',
  SUBSCRIPTIONS: 'active brand count, current MRR',
  PILOTS: 'pilot fees, pilot segmentation',
  PILOT_PROGRESS: 'pilot status',
  PLANS: 'BD Tracker: plan names (term length), list prices, pilot plans',
  PRODUCTS: 'BD Tracker: reviews per brand (notes join through products)',
  HEALTH_CONCERNS: 'brand health concern names',
  HEALTH_BRAND_PRODUCTS_CONCERNS: 'brand health concern (skincare flag)',
  SAMPLE_BOXES: 'samples shipped',
  HEALTH_PRODUCT_CATEGORIES: 'skincare flag (topical products)',
  HEALTH_BRAND_PRODUCTS_PRODUCT_CATEGORIES: 'skincare flag (topical products)',
  PRODUCT_SUBTYPES: 'skincare flag (personal-care products)',
  HEALTH_BRAND_PRODUCTS_PRODUCT_SUBTYPES: 'skincare flag (personal-care products)',
};
const mbBaseName = (n) => String(n || '').toUpperCase().replace(/^(STG|FCT|INT|DIM)_/, '');
async function mbFetch(env, path, init) {
  const key = env && env.METABASE_API_KEY;
  if (!key) throw new Error('METABASE_API_KEY is not set');
  SUBREQ.n++;
  const r = await fetch(METABASE_URL + path, Object.assign({}, init || {}, {
    headers: Object.assign({ 'x-api-key': key, 'Content-Type': 'application/json' }, (init && init.headers) || {}),
  }));
  if (!r.ok) {
    const t = await r.text().catch(() => '');
    throw new Error(`Metabase ${path.split('?')[0]} ${r.status}${t ? ': ' + t.slice(0, 200) : ''}`);
  }
  return r.json();
}
// Native SQL on MB_DB → array of row objects keyed by column name. A failed
// query comes back 202 with status 'failed', so the body is checked, not just
// the HTTP status.
async function mbQuery(env, sql) {
  const d = await mbFetch(env, '/api/dataset', {
    method: 'POST',
    body: JSON.stringify({ database: MB_DB, type: 'native', native: { query: sql } }),
  });
  if (!d || d.status === 'failed' || d.error) throw new Error('Metabase query failed: ' + String((d && d.error) || 'no result').slice(0, 300));
  const cols = ((d.data && d.data.cols) || []).map(c => c.name);
  const rows = (d.data && d.data.rows) || [];
  if (rows.length >= MB_ROW_CAP) throw new Error(`Metabase query hit the ${MB_ROW_CAP}-row cap; aggregate it in SQL`);
  return rows.map(r => { const o = {}; cols.forEach((c, i) => { o[c] = r[i]; }); return o; });
}
// Connection check: does the key work, is it NOT an admin key, can it see the
// Snowflake database, which needed tables are there, and does a query run.
// Returns names and counts only -- no key, no personal data.
async function metabaseCheck(env) {
  const out = { ok: false, url: METABASE_URL, database: MB_DB, errors: [] };
  try {
    const u = await mbFetch(env, '/api/user/current');
    out.keyIsAdmin = !!u.is_superuser;
    if (out.keyIsAdmin) out.errors.push('The key belongs to an ADMIN group: ask for a key in a view-only group instead.');
  } catch (e) { out.errors.push(e.message); return out; }
  let tables = [];
  try {
    const db = await mbFetch(env, `/api/database/${MB_DB}?include=tables`);
    out.databaseName = db.name; out.engine = db.engine;
    tables = (db.tables || []).filter(t => t.active !== false);
    out.tableCount = tables.length;
  } catch (e) { out.errors.push(e.message); return out; }
  const have = {};
  for (const t of tables) { const b = mbBaseName(t.name); if (!have[b]) have[b] = (t.schema ? t.schema + '.' : '') + t.name; }
  out.present = {}; out.missing = {};
  for (const [b, use] of Object.entries(MB_NEEDED_TABLES)) { if (have[b]) out.present[b] = have[b]; else out.missing[b] = use; }
  if (out.present.NOTES) {
    try {
      const rows = await mbQuery(env, `SELECT COUNT(*) AS N FROM ${out.present.NOTES}`);
      out.probe = { table: out.present.NOTES, rows: Number((rows[0] || {}).N ?? (rows[0] || {}).n) };
    } catch (e) { out.errors.push(e.message); }
  }
  out.ok = !out.keyIsAdmin && !!out.probe && out.errors.length === 0;
  return out;
}

// ── BD Tracker: Churn Waterfall tab (/api/bd-waterfall) ─────────────────────
// Alex, 2026-11-24: a live copy of the Metabase "Churn Waterfall" question
// (card 3565), which joins the HubSpot deals to app brands, Recurly invoices and
// bill.com invoices (one row per brand, the amount invoiced each complete
// month). The worker RUNS THE SAVED CARD by id rather than carrying its SQL: the
// card holds the bill.com invoice block and the hand-reviewed deal map, which
// the data team keeps editing, so one copy of the logic lives in Metabase.
// Unfiltered (see bdWfUnfilteredTags): the page filters and builds both views itself. Cached in KV for BD_WF_TTL_SEC (the
// card reads Snowflake copies refreshed a few times a day; a run takes a while);
// Refresh skips the cache.
// 3565 was retired on 2026-12-02 (the worker's key got 403 and the tab stopped
// refreshing; its last good copy then aged out of KV). Its successor, 4060, reads
// the nightly dbt tables int_brand_month_churn_all_invoiced / _paid_only with
// the same columns and filters. It was saved in a PERSONAL collection, which a
// view-only key may not be able to open, so when the card itself cannot be read
// (403/404) the worker runs BD_WF_SQL, an unfiltered copy of 4060's SQL: the
// logic now lives in dbt, so this copy is only the projection and the pivot.
const BD_WF_CARD = 4060;
const BD_WF_SQL = `select * from (
  select brand_key, brand_name, source, group_name, churn_status, hubspot_stage,
    to_char(churn_month, 'YYYY-MM') as churn_month, to_char(last_invoiced_month, 'YYYY-MM') as last_invoiced_month,
    churn_source, months_until_churn, months_invoiced, ever_implemented_widget, ever_paid_invoice,
    churn_type, company_segment, ab_test, web_tier_at_churn, web_tier_source,
    self_selected_traffic, implied_traffic, implied_views_30d, measured_traffic, measured_views_30d,
    cc_products, reviews_products, ca_products, cai_products,
    products_ever_live_count, products_live_at_churn_count, package, pilot_status,
    first_month, to_char(month, 'YYYY-MM') as month, invoiced
  from analytics_production.intermediate.int_brand_month_churn_all_invoiced
)
pivot (sum(invoiced) for month in (
  select distinct ym from (
    select to_char(dateadd(month, row_number() over (order by seq4()) - 1, '2024-01-01'::date), 'YYYY-MM') as ym
    from table(generator(rowcount => 120))
  )
  where ym <= (select to_char(max(month), 'YYYY-MM') from analytics_production.intermediate.int_brand_month_churn_all_invoiced)
  order by ym
))
order by first_month, brand_name`;
const BD_WF_KV = 'bd_waterfall_v11';   // v11: credits against last month's invoices, whenever issued; v10: categories[].by (brands per category); v9: recurly bl + charges split; v8: card 4060 (dbt tables); v4: adds current (this month so far + brands the card leaves out); v5: current.pilot/plan; v6: recurly last-month paid (lmn/lmp); v7: categories.brandsCredited
const BD_WF_TTL_SEC = 1800;
// The card's month columns are named "'2024-01'" (quotes included) by its PIVOT.
const BD_WF_MONTH_RE = /^'?(\d{4}-\d{2})'?$/;
function bdWfMonth(v) {
  const m = String(v == null ? '' : v).match(/^(\d{4}-\d{2})/);
  return m ? m[1] : '';
}
// Column-name-keyed rows → the compact payload the page reads. Keyed by NAME,
// never position, so a column the data team adds to the card is ignored rather
// than shifting every field.
function bdWfShape(colNames, rows) {
  const ix = {}; colNames.forEach((c, i) => { ix[String(c).toUpperCase()] = i; });
  const need = ['BRAND_KEY', 'BRAND_NAME', 'CHURN_STATUS', 'FIRST_MONTH', 'LAST_INVOICED_MONTH'];
  const miss = need.filter(c => ix[c] === undefined);
  if (miss.length) throw new Error('Churn Waterfall card is missing column(s) ' + miss.join(', '));
  const months = [], mIx = [];
  colNames.forEach((c, i) => { const m = String(c).match(BD_WF_MONTH_RE); if (m) { months.push(m[1]); mIx.push(i); } });
  if (!months.length) throw new Error('Churn Waterfall card returned no month columns');
  const g = (r, c) => { const i = ix[c]; return i === undefined ? null : r[i]; };
  const str = (v) => (v == null ? '' : String(v).trim());
  const num = (v) => { if (v == null || v === '') return null; const n = Number(String(v).replace(/,/g, '')); return isFinite(n) ? n : null; };
  const brands = rows.map(r => ({
    k: str(g(r, 'BRAND_KEY')), n: str(g(r, 'BRAND_NAME')), src: str(g(r, 'SOURCE')), grp: str(g(r, 'GROUP_NAME')),
    st: str(g(r, 'CHURN_STATUS')), stage: str(g(r, 'HUBSPOT_STAGE')),
    hsCh: bdWfMonth(g(r, 'CHURN_MONTH')), chSrc: str(g(r, 'CHURN_SOURCE')),
    li: bdWfMonth(g(r, 'LAST_INVOICED_MONTH')), mi: num(g(r, 'MONTHS_INVOICED')) || 0, mu: num(g(r, 'MONTHS_UNTIL_CHURN')),
    impl: str(g(r, 'EVER_IMPLEMENTED_WIDGET')) === 'Yes', paid: str(g(r, 'EVER_PAID_INVOICE')) === 'Yes',
    ty: str(g(r, 'CHURN_TYPE')), seg: str(g(r, 'COMPANY_SEGMENT')), ab: str(g(r, 'AB_TEST')),
    wt: str(g(r, 'WEB_TIER_AT_CHURN')), wts: str(g(r, 'WEB_TIER_SOURCE')),
    ss: str(g(r, 'SELF_SELECTED_TRAFFIC')), it: str(g(r, 'IMPLIED_TRAFFIC')), v30: num(g(r, 'IMPLIED_VIEWS_30D')),
    mt: str(g(r, 'MEASURED_TRAFFIC')), mv: num(g(r, 'MEASURED_VIEWS_30D')),
    // Products ever live with each widget (card 3565, 2026-11-24): null before the event data.
    cc: num(g(r, 'CC_PRODUCTS')), rv: num(g(r, 'REVIEWS_PRODUCTS')), ca: num(g(r, 'CA_PRODUCTS')), cai: num(g(r, 'CAI_PRODUCTS')),
    pe: num(g(r, 'PRODUCTS_EVER_LIVE_COUNT')), pc: num(g(r, 'PRODUCTS_LIVE_AT_CHURN_COUNT')),
    pkg: str(g(r, 'PACKAGE')), pil: str(g(r, 'PILOT_STATUS')), fm: bdWfMonth(g(r, 'FIRST_MONTH')),
    a: mIx.map(i => { const v = num(r[i]); return v == null ? null : Math.round(v * 100) / 100; }),
  })).filter(b => b.k && b.fm);
  return { months, brands };
}
// The card's own filters all carry saved defaults, and Metabase applies a
// default whenever a run leaves that filter out — Hide Pilot Initiation Fee
// defaults to ON, which drops every pilot with no plan bill yet (47 brands on
// 2026-11-24), and each list filter defaults to the values that existed when it
// was saved, so a new package or segment would drop out unseen. So the worker
// reads the card's SQL and filter definitions (live, so edits in Metabase still
// flow through), clears every default, sets Hide Pilot Initiation Fee to off and
// basis to All invoiced, and runs that as an ad-hoc query. Every optional
// filter then has no value and its [[...]] clause drops out of the SQL.
function bdWfUnfilteredTags(tags) {
  const out = {};
  for (const [k, t] of Object.entries(tags || {})) {
    const c = Object.assign({}, t);
    delete c.default; c.required = false;
    if (k === 'hide_pilot_initiation_fee') { c.default = [false]; c.required = true; }
    if (k === 'basis') { c.default = ['All invoiced']; c.required = true; }
    out[k] = c;
  }
  return out;
}
function bdWfNative(card) {
  const dq = (card && card.dataset_query) || {};
  // Legacy shape {native:{query,'template-tags'}} or MBQL 5 {stages:[{native,'template-tags'}]}.
  const st = Array.isArray(dq.stages) && dq.stages[0] ? dq.stages[0] : null;
  const query = (dq.native && dq.native.query) || (st && typeof st.native === 'string' ? st.native : '') || '';
  const tags = (dq.native && dq.native['template-tags']) || (st && st['template-tags']) || {};
  if (!query) throw new Error('Metabase question ' + BD_WF_CARD + ' is not a native SQL question any more');
  return { database: (card && card.database_id) || dq.database || MB_DB, query, tags };
}
// True when running the saved card with no parameters gives the unfiltered
// result we want: no filter carries a saved default, except basis All invoiced
// and Hide Pilot Initiation Fee off. Then the card is run by id, so a cache the
// data team sets on the question (Metabase caching) can answer at once.
function bdWfDefaultsNeutral(tags) {
  return Object.entries(tags || {}).every(([k, t]) => {
    const d = t && t.default; const empty = d == null || (Array.isArray(d) && !d.length) || d === '';
    if (empty) return true;
    const v = Array.isArray(d) ? d : [d];
    if (k === 'basis') return v.length === 1 && /^all invoiced$/i.test(String(v[0]));
    if (k === 'hide_pilot_initiation_fee') return v.length === 1 && (v[0] === false || String(v[0]) === 'false');
    return false;
  });
}
async function bdWfRunCard(env) {
  let card = null;
  try { card = await mbFetch(env, `/api/card/${BD_WF_CARD}`); }
  catch (e) {
    if (!/ (403|404)\b/.test(String(e && e.message))) throw e;
    console.warn(`Billing tab: card ${BD_WF_CARD} unreadable (${String(e.message).slice(0, 120)}) — running the worker's copy of its SQL`);
  }
  const n = card ? bdWfNative(card) : { database: MB_DB, query: BD_WF_SQL, tags: {} };
  const viaCopy = !card;
  if (card && bdWfDefaultsNeutral(n.tags)) {
    const r = await mbFetch(env, `/api/card/${BD_WF_CARD}/query`, { method: 'POST', body: JSON.stringify({ parameters: [] }) });
    if (!r || r.status === 'failed' || r.error) throw new Error('Metabase question ' + BD_WF_CARD + ' failed: ' + String((r && r.error) || 'no result').slice(0, 300));
    const rcols = ((r.data && r.data.cols) || []).map(c => c.name), rrows = (r.data && r.data.rows) || [];
    if (rrows.length < MB_ROW_CAP) return Object.assign(bdWfShape(rcols, rrows), { via: 'card' });
  }
  const q = { database: n.database, type: 'native', native: { query: n.query, 'template-tags': bdWfUnfilteredTags(n.tags) } };
  const d = await mbFetch(env, '/api/dataset', { method: 'POST', body: JSON.stringify(q) });
  if (!d || d.status === 'failed' || d.error) throw new Error('Metabase question ' + BD_WF_CARD + ' failed: ' + String((d && d.error) || 'no result').slice(0, 300));
  const cols = ((d.data && d.data.cols) || []).map(c => c.name);
  const rows = (d.data && d.data.rows) || [];
  if (rows.length < MB_ROW_CAP) return Object.assign(bdWfShape(cols, rows), viaCopy ? { via: 'sql-copy' } : {});
  // /api/dataset stops at 2,000 rows; its JSON export does not, and (unlike a
  // card export) applies no saved column settings. One row per brand, so this
  // starts to matter only past 2,000 brands.
  const x = await mbFetch(env, '/api/dataset/json', {
    method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: 'query=' + encodeURIComponent(JSON.stringify(q)) + '&format_rows=false',
  });
  if (!Array.isArray(x) || x.length <= rows.length) throw new Error('Metabase question ' + BD_WF_CARD + ' passed ' + MB_ROW_CAP + ' rows and its export did not return more');
  const xCols = Object.keys(x[0]);
  const shaped = bdWfShape(xCols, x.map(o => xCols.map(c => o[c])));
  const want = cols.filter(c => BD_WF_MONTH_RE.test(String(c))).length;
  if (shaped.months.length !== want) throw new Error('Metabase export returned ' + shaped.months.length + ' month columns, the query ' + want);
  return Object.assign(shaped, viaCopy ? { via: 'sql-copy' } : {});
}
// Billing tab pie (Alex, 2026-11-24): last complete month's Recurly charges by
// line category (int_recurly_line_items.category), as invoiced — before the
// card spreads multi-month plans and takes credits off, and without bill.com,
// whose invoices carry no category. The multi-month part of each category is
// returned so the page can say how much of it the card spreads. Test accounts
// as the card excludes them (keep in step with card 3565's inv_all list).
const BD_WF_TEST_KEYS = ['rxlziytlif4qv', 'rxokqgqoyd19v', 'rxpytyohbbitw', 'rxorzn9oy9to7', 'rzgenyplvvna0', '1185', '1475', '1433', '1641'];
// Credits (Alex, 2026-12-10): those AGAINST last month's invoices, whenever issued (a
// December credit on a November invoice counts for November; a November credit on an
// October invoice does not). A credit with no original invoice counts in the month issued.
// So a month's credits can still grow after it ends.
const BD_WF_CAT_SQL = `
with base as (
  select il.category, i.id as invoice_id, ab.brand_key, i.type,
    l.amount + coalesce(l.tax, 0) as amount, round(il.service_months) as months, il.type as line_type,
    coalesce(il.is_fully_credited, false) as fc
  from analytics_production.intermediate.int_recurly_line_items il
  join analytics_production.staging.stg_recurly_line_items l on l.id = il.line_item_id
  join analytics_production.staging.stg_recurly_invoices i on i.id = il.invoice_id
  join analytics_production.intermediate.int_recurly_account_brand ab on ab.recurly_account_id = i.account_id
  left join analytics_production.staging.stg_recurly_invoices oi on i.type = 'credit' and oi.id = l.original_line_item_invoice_id
  where i.state <> 'voided' and i.number <> '5291'
    and date_trunc('month', iff(i.type = 'credit' and oi.id is not null, oi.created_at, i.created_at)) = dateadd(month, -1, date_trunc('month', current_date))
    and ab.brand_key not in (${BD_WF_TEST_KEYS.map(k => "'" + k + "'").join(', ')})
),
-- Per category, every brand and its amount (and multi-month part), packed
-- "key:amount:multi;..." so a click on a category filters All Brands to them
-- (Alex, 2026-12-09).
cb as (
  select iff(type = 'credit', 'credits', category) as category, brand_key,
    round(sum(amount), 2) a, round(sum(iff(months >= 2, amount, 0)), 2) mm
  from base where type = 'credit' or line_type = 'charge' group by 1, 2
),
cbl as (select category, listagg(brand_key || ':' || a || ':' || mm, ';') within group (order by brand_key) as bk from cb group by 1),
agg as (
select iff(type = 'credit', 'credits', category) as category,
  round(sum(amount), 2) as amount,
  round(sum(iff(months >= 2, amount, 0)), 2) as multi_month,
  count(distinct invoice_id) as invoices, count(distinct brand_key) as brands,
  to_char(dateadd(month, -1, date_trunc('month', current_date)), 'YYYY-MM') as month,
  (select count(distinct brand_key) from base where type <> 'credit' and line_type = 'charge' and amount > 0) as brands_billed,
  -- Billed brands whose every invoice that month was fully credited back (Alex, 2026-11-30:
  -- why 693 billed vs 682 in Paid); Paid's denominator leaves them out.
  (select count(*) from (select brand_key, max(iff(amt > 0 and not all_fc, 1, 0)) good, max(iff(amt > 0, 1, 0)) billed
     from (select brand_key, invoice_id, sum(amount) amt, booland_agg(fc) all_fc from base where type <> 'credit' and line_type = 'charge' group by 1, 2)
     group by 1) where billed = 1 and good = 0) as brands_credited
from base
where type = 'credit' or line_type = 'charge'
group by 1
)
select agg.*, cbl.bk from agg left join cbl on cbl.category is not distinct from agg.category
order by agg.amount desc`;
async function bdWfCategories(env) {
  const rows = await mbQuery(env, BD_WF_CAT_SQL);
  const n = (v) => Math.round((Number(v) || 0) * 100) / 100;
  return { month: rows.length ? String(rows[0].MONTH || '') : '', brandsBilled: rows.length ? Number(rows[0].BRANDS_BILLED) || 0 : 0, brandsCredited: rows.length ? Number(rows[0].BRANDS_CREDITED) || 0 : 0, cats: rows.map(r => {
    const by = {};
    String(r.BK || '').split(';').forEach(p => { const x = p.split(':'); if (x.length === 3 && x[0]) by[x[0]] = [n(x[1]), n(x[2])]; });
    return { cat: String(r.CATEGORY || 'other'), amount: n(r.AMOUNT), multi: n(r.MULTI_MONTH), invoices: Number(r.INVOICES) || 0, brands: Number(r.BRANDS) || 0, by };
  }) };
}
// Billing tab, "Active but not invoiced" (Alex, 2026-11-24): the card's
// complete months net credits off and stop at last month, so a brand invoiced
// THIS month (Happy Mammoth: Sep invoice credited, re-invoiced Nov 23) or due
// to bill before month end looked unbilled. Per brand, live from the Recurly
// copy: this month's good charges (paid / pending / processing / past due, not
// fully credited), failed or credited charges and $0 invoices over the last
// three months, and the live subscriptions' state, next bill and trial end.
// Only brands with a live subscription or a recent invoice come back.
const BD_WF_RC_SQL = `
with cm as (select date_trunc('month', current_date)::date m),
ch as (
  select ab.brand_key, i.id, i.state, i.created_at::date d, il.is_fully_credited fc, l.amount + coalesce(l.tax, 0) amt
  from analytics_production.intermediate.int_recurly_line_items il
  join analytics_production.staging.stg_recurly_line_items l on l.id = il.line_item_id
  join analytics_production.staging.stg_recurly_invoices i on i.id = il.invoice_id
  join analytics_production.intermediate.int_recurly_account_brand ab on ab.recurly_account_id = i.account_id
  where i.state <> 'voided' and i.type <> 'credit' and il.type = 'charge' and i.created_at >= dateadd(month, -3, (select m from cm))
),
inv as (select brand_key, id, state, d, sum(amt) amt, booland_agg(coalesce(fc, false)) all_fc from ch group by 1, 2, 3, 4),
ib as (
  select brand_key,
    max(iff(amt > 0 and not all_fc and state in ('paid', 'pending', 'processing', 'past_due'), d, null)) last_good,
    sum(iff(d >= (select m from cm) and amt > 0 and not all_fc and state in ('paid', 'pending', 'processing', 'past_due'), amt, 0)) cur_amt,
    max(iff(d >= (select m from cm) and amt > 0 and not all_fc and state in ('paid', 'pending', 'processing', 'past_due'), d, null)) cur_day,
    count_if(amt > 0 and (state = 'failed' or all_fc)) bad_n,
    max(iff(amt > 0 and (state = 'failed' or all_fc), d, null)) last_bad,
    count_if(amt = 0) zero_n,
    min(iff(amt = 0, d, null)) first_zero,
    -- Billing Summary Paid / % Paid (Alex, 2026-11-30): last month's charge invoices
    -- (>$0, not fully credited, not voided) and how many are paid, failed or still open.
    count_if(d >= dateadd(month, -1, (select m from cm)) and d < (select m from cm) and amt > 0 and not all_fc) lm_n,
    count_if(d >= dateadd(month, -1, (select m from cm)) and d < (select m from cm) and amt > 0 and not all_fc and state = 'paid') lm_paid,
    count_if(d >= dateadd(month, -1, (select m from cm)) and d < (select m from cm) and amt > 0 and not all_fc and state = 'failed') lm_failed
  from inv group by 1
),
sb as (
  select ab.brand_key,
    count(*) live_n,
    min(iff(s.state = 'paused', s.paused_at, null))::date paused_since,
    min(iff(s.state = 'paused', s.current_period_ends_at, null))::date resumes,
    count_if(s.state in ('active', 'future')) running_n,
    min(iff(s.state in ('active', 'future'), s.current_period_ends_at, null))::date next_bill,
    count_if(s.state = 'future') future_n,
    max(iff(s.trial_ends_at > current_date, s.trial_ends_at, null))::date trial_end,
    -- Billing tab Active card (Alex, 2026-12-09): subscriptions billing now — active and past
    -- any trial. A prepaid multi-month plan stays active between its invoices, so it counts;
    -- trials, future starts and pauses do not. Same test as the Tracker's "billing" (694).
    count_if(s.state = 'active' and (s.trial_ends_at is null or s.trial_ends_at <= current_timestamp)) bill_n
  from analytics_production.staging.stg_recurly_subscriptions s
  join analytics_production.intermediate.int_recurly_account_brand ab on ab.recurly_account_id = s.account_id
  where s.state in ('active', 'future', 'paused')
  group by 1
)
select coalesce(ib.brand_key, sb.brand_key) as brand_key,
  to_char(ib.last_good, 'YYYY-MM-DD') last_good, ib.cur_amt, to_char(ib.cur_day, 'YYYY-MM-DD') cur_day, ib.bad_n, to_char(ib.last_bad, 'YYYY-MM-DD') last_bad,
  ib.zero_n, to_char(ib.first_zero, 'YYYY-MM-DD') first_zero,
  coalesce(sb.live_n, 0) live_n, to_char(sb.paused_since, 'YYYY-MM-DD') paused_since, to_char(sb.resumes, 'YYYY-MM-DD') resumes, coalesce(sb.running_n, 0) running_n,
  to_char(sb.next_bill, 'YYYY-MM-DD') next_bill, coalesce(sb.future_n, 0) future_n, to_char(sb.trial_end, 'YYYY-MM-DD') trial_end,
  coalesce(ib.lm_n, 0) lm_n, coalesce(ib.lm_paid, 0) lm_paid, coalesce(ib.lm_failed, 0) lm_failed,
  coalesce(sb.bill_n, 0) bill_n,
  to_char(dateadd(month, -1, date_trunc('month', current_date)), 'YYYY-MM') lm,
  to_char(current_date, 'YYYY-MM-DD') today
from ib full outer join sb on sb.brand_key = ib.brand_key`;
async function bdWfRecurly(env) {
  const rows = await mbQuery(env, BD_WF_RC_SQL);
  const n = (v) => (v == null ? 0 : Number(v) || 0), t = (v) => (v == null ? '' : String(v));
  const by = {};
  rows.forEach(r => { const k = t(r.BRAND_KEY); if (!k) return;
    by[k] = { lg: t(r.LAST_GOOD), ca: Math.round(n(r.CUR_AMT) * 100) / 100, cd: t(r.CUR_DAY), bn: n(r.BAD_N), lb: t(r.LAST_BAD), zn: n(r.ZERO_N), fz: t(r.FIRST_ZERO),
      ln: n(r.LIVE_N), ps: t(r.PAUSED_SINCE), rs: t(r.RESUMES), rn: n(r.RUNNING_N), nb: t(r.NEXT_BILL), fn: n(r.FUTURE_N), te: t(r.TRIAL_END),
      lmn: n(r.LM_N), lmp: n(r.LM_PAID), lmf: n(r.LM_FAILED), bl: n(r.BILL_N) }; });
  return { today: rows.length ? t(rows[0].TODAY) : '', lm: rows.length ? t(rows[0].LM) : '', byKey: by };
}
// Billing tab charge-type split (Alex, 2026-12-09): the Invoiced by category
// toggle and the All Brands "Charges" toggle read Recurring / One-off / Pilot.
// Per brand and invoice month, the One-off and Pilot parts of its Recurly
// charges, as invoiced (not voided, not fully credited back); the page takes
// Recurring as the card's amount less those two, so the three always add up to
// the card (bill.com, spread prepaid months and credits stay in Recurring).
// Pilot = pilot initiation fees. One-off = clinician reviews, analyses and any
// other category not recurring. Recurring = plan, web traffic (first month
// included) and ClinicianAI. One row per brand, packed "YYYY-MM:one:pilot;...".
const BD_WF_CHG_SQL = `
with l as (
  select ab.brand_key, to_char(date_trunc('month', i.created_at), 'YYYY-MM') m,
    iff(il.category = 'pilot_initiation_fee', 'p', 'o') g, l.amount + coalesce(l.tax, 0) amt
  from analytics_production.intermediate.int_recurly_line_items il
  join analytics_production.staging.stg_recurly_line_items l on l.id = il.line_item_id
  join analytics_production.staging.stg_recurly_invoices i on i.id = il.invoice_id
  join analytics_production.intermediate.int_recurly_account_brand ab on ab.recurly_account_id = i.account_id
  where i.state <> 'voided' and i.type <> 'credit' and il.type = 'charge' and not coalesce(il.is_fully_credited, false)
    and il.category not in ('plan', 'plan_one_time', 'web_traffic', 'web_traffic_one_time', 'clinician_ai', 'clinician_ai_setup_fee', 'trial')
    and ab.brand_key not in (${BD_WF_TEST_KEYS.map(k => "'" + k + "'").join(', ')})
),
bm as (select brand_key, m, round(sum(iff(g = 'o', amt, 0)), 2) one, round(sum(iff(g = 'p', amt, 0)), 2) pil from l group by 1, 2 having one <> 0 or pil <> 0)
select brand_key, listagg(m || ':' || one || ':' || pil, ';') within group (order by m) as ms from bm group by 1`;
async function bdWfCharges(env) {
  const rows = await mbQuery(env, BD_WF_CHG_SQL);
  const by = {};
  rows.forEach(r => { const k = String(r.BRAND_KEY || ''); if (!k) return; const o = {};
    String(r.MS || '').split(';').forEach(p => { const x = p.split(':'); if (x.length === 3 && /^\d{4}-\d{2}$/.test(x[0])) o[x[0]] = [Number(x[1]) || 0, Number(x[2]) || 0]; });
    by[k] = o; });
  return { byKey: by };
}
// Billing tab "Products Live at Churn" (Alex, 2026-11-24): per brand, each of
// card 3565's four products (its CC/REVIEWS/CA/CAI_PRODUCTS widget groups:
// cc = quant, sticker, brand, popup; reviews = qual; ca = analysis; cai =
// gpt*) and the months it was live (10+ viewers in a day). The card itself only
// gives ever-live counts. One row per brand, packed as "t=YYYY-MM,...;...".
const BD_WF_WIDGET_SQL = `
with d as (
  select brand_id::varchar as brand_key,
    case when split_part(usage_type, ':', 2) in ('quant', 'sticker', 'brand', 'popup') then 'cc'
      when split_part(usage_type, ':', 2) = 'qual' then 'reviews'
      when split_part(usage_type, ':', 2) = 'analysis' then 'ca'
      when usage_type like 'widget_view:gpt%' then 'cai' end as t,
    to_char(date_trunc('month', day), 'YYYY-MM') as m
  from analytics_production.intermediate.int_daily_widget_usage
  where usage_type like 'widget_view:%' and users >= 10
  group by 1, 2, 3
  having t is not null
),
bt as (select brand_key, t, listagg(m, ',') within group (order by m) as ms from d group by 1, 2)
select brand_key, listagg(t || '=' || ms, ';') within group (order by t) as live,
  (select to_char(date_trunc('month', min(day)), 'YYYY-MM') from analytics_production.intermediate.int_daily_widget_usage) as data_from
from bt group by 1`;
async function bdWfWidgets(env) {
  const rows = await mbQuery(env, BD_WF_WIDGET_SQL);
  const by = {};
  rows.forEach(r => { const k = String(r.BRAND_KEY || ''); if (!k) return; const o = {};
    String(r.LIVE || '').split(';').forEach(p => { const i = p.indexOf('='); if (i > 0) o[p.slice(0, i)] = p.slice(i + 1).split(',').filter(Boolean); });
    by[k] = o; });
  return { from: rows.length ? String(rows[0].DATA_FROM || '') : '', byKey: by };
}
// Billing tab "<this month> so far" (Alex, 2026-11-24: "include november so
// far, all brands should show"). Card 3565 has complete months only and leaves
// out brands whose only invoices were fully credited. Per Recurly brand: this
// month's net so far — charges invoiced this month, multi-month plan lines
// spread as the card spreads them (amount / months, whichever invoice they are
// on), less credits issued this month against this month or no invoice — and,
// for brands the card does not list, a name, first charge months and whether a
// subscription is live. Recurly only (bill.com invoices are a fixed list in the
// card). Approximate until the month closes and the card takes it over.
const BD_WF_CUR_SQL = `
with cm as (select date_trunc('month', current_date)::date m),
lines as (
  select ab.brand_key, i.type, date_trunc('month', i.created_at)::date im, il.service_start, round(il.service_months) sm,
    coalesce(il.is_fully_credited, false) fc, il.type lt, l.amount + coalesce(l.tax, 0) amt,
    date_trunc('month', oi.created_at)::date oim, lower(coalesce(l.description, '')) descr, il.category cat
  from analytics_production.intermediate.int_recurly_line_items il
  join analytics_production.staging.stg_recurly_line_items l on l.id = il.line_item_id
  join analytics_production.staging.stg_recurly_invoices i on i.id = il.invoice_id
  join analytics_production.intermediate.int_recurly_account_brand ab on ab.recurly_account_id = i.account_id
  left join analytics_production.staging.stg_recurly_invoices oi on oi.id = l.original_line_item_invoice_id
  where i.state <> 'voided' and i.number <> '5291'
    and ab.brand_key not in (${BD_WF_TEST_KEYS.map(k => "'" + k + "'").join(', ')})
),
cur as (
  select brand_key, sum(case
    when type = 'credit' and im = (select m from cm) and (oim is null or oim = (select m from cm)) then amt
    when type <> 'credit' and lt = 'charge' and sm >= 2 and (select m from cm) >= date_trunc('month', service_start)
      and (select m from cm) < dateadd(month, sm, date_trunc('month', service_start)) then amt / sm
    when type <> 'credit' and lt = 'charge' and coalesce(sm, 0) < 2 and im = (select m from cm) then amt
    else 0 end) cur_net
  from lines group by 1
),
firsts as (
  select brand_key,
    to_char(min(iff(type <> 'credit' and lt = 'charge' and amt > 0 and not fc, im, null)), 'YYYY-MM') fg,
    to_char(min(iff(type <> 'credit' and lt = 'charge' and amt > 0, im, null)), 'YYYY-MM') fa
  from lines group by 1
),
-- Pilots (2026-11-27): a Pilot Initiation Fee is a one-off charge with no subscription,
-- so a new pilot has no live sub. pilot = a pilot initiation fee; plan = card 3565's
-- "converted" test exactly: a plan, prepaid-term or traffic charge above $0, not fully credited.
pil as (
  select brand_key,
    max(iff(type <> 'credit' and lt = 'charge' and amt > 0 and (cat = 'pilot_initiation_fee' or descr like '%pilot initiation%'), 1, 0)) pilot,
    max(iff(type <> 'credit' and lt = 'charge' and amt > 0 and not fc and cat in ('plan', 'plan_one_time', 'web_traffic'), 1, 0)) plan
  from lines group by 1
),
subs as (
  select ab.brand_key, count_if(s.state in ('active', 'future', 'paused')) live
  from analytics_production.staging.stg_recurly_subscriptions s
  join analytics_production.intermediate.int_recurly_account_brand ab on ab.recurly_account_id = s.account_id
  group by 1
),
rnames as (
  select ab.brand_key, max(coalesce(a.company, a.code)) nm
  from analytics_production.intermediate.int_recurly_account_brand ab
  join analytics_production.staging.stg_recurly_accounts a on a.id = ab.recurly_account_id
  group by 1
)
select f.brand_key, coalesce(trim(b.name), rn.nm || ' (Recurly only)') as name, f.fg, f.fa,
  round(coalesce(c.cur_net, 0), 2) as cur_net, coalesce(su.live, 0) as live, coalesce(pl.pilot, 0) as pilot, coalesce(pl.plan, 0) as plan, iff(b.discarded_at is not null, 1, 0) as discarded,
  to_char((select m from cm), 'YYYY-MM') as month
from firsts f
left join cur c on c.brand_key = f.brand_key
left join subs su on su.brand_key = f.brand_key
left join pil pl on pl.brand_key = f.brand_key
left join analytics_production.staging.stg_brands b on b.id::varchar = f.brand_key
left join rnames rn on rn.brand_key = f.brand_key
where f.fa is not null`;
async function bdWfCurrent(env) {
  const rows = await mbQuery(env, BD_WF_CUR_SQL);
  const by = {};
  rows.forEach(r => { const k = String(r.BRAND_KEY || ''); if (!k) return;
    by[k] = { v: Math.round((Number(r.CUR_NET) || 0) * 100) / 100, n: String(r.NAME || ''), fg: String(r.FG || ''), fa: String(r.FA || ''), live: Number(r.LIVE) || 0, pilot: Number(r.PILOT) ? 1 : 0, plan: Number(r.PLAN) ? 1 : 0, disc: Number(r.DISCARDED) ? 1 : 0 }; });
  return { m: rows.length ? String(rows[0].MONTH || '') : '', byKey: by };
}
// The last good payload, kept a week: when Metabase does not answer in time
// (2026-11-24: card 3565 passed 100 s and Metabase's gateway returned 524) the
// page shows this copy with a note instead of an error. Older cache keys are
// read too, so the first failure after a key bump still has something to show.
const BD_WF_LAST = 'bd_waterfall_last';
const BD_WF_OLD_KEYS = ['bd_waterfall_v9', 'bd_waterfall_v8', 'bd_waterfall_v7', 'bd_waterfall_v6', 'bd_waterfall_v5', 'bd_waterfall_v4', 'bd_waterfall_v3', 'bd_waterfall_v2', 'bd_waterfall_v1'];
async function bdWfLastGood(env) {
  if (!env.CONTENT_STORE) return null;
  for (const k of [BD_WF_LAST, BD_WF_KV].concat(BD_WF_OLD_KEYS)) {
    try { const hit = await env.CONTENT_STORE.get(k, 'json'); if (hit && hit.data && hit.data.brands) return hit; } catch (_) { /* try the next */ }
  }
  return null;
}
async function fetchBdWaterfall(env, fresh) {
  if (!fresh && env.CONTENT_STORE) {
    try {
      const hit = await env.CONTENT_STORE.get(BD_WF_KV, 'json');
      if (hit && hit.t && Date.now() - hit.t < BD_WF_TTL_SEC * 1000 && hit.data) return Object.assign({}, hit.data, { cached: true });
    } catch (_) { /* a cache miss is fine */ }
  }
  const t0 = Date.now();
  // The card first and on its own: it is the slow one, and the four small
  // queries running beside it slowed it on the shared warehouse.
  let data;
  try { data = await bdWfRunCard(env); }
  catch (e) {
    const msg = String(e && e.message || e).slice(0, 300);
    const last = await bdWfLastGood(env);
    if (!last) throw e;
    return Object.assign({}, last.data, { cached: true, stale: { error: /524|timed? ?out/i.test(msg) ? 'Metabase did not answer in time (' + msg + ')' : msg, asOf: new Date(last.t).toISOString() } });
  }
  // The rest alongside each other; a failure in one leaves the tab working.
  const soft = (p) => p.catch(e => ({ error: String(e && e.message || e).slice(0, 300) }));
  const [cats, rc, wg, cur, chg] = await Promise.all([soft(bdWfCategories(env)), soft(bdWfRecurly(env)), soft(bdWfWidgets(env)), soft(bdWfCurrent(env)), soft(bdWfCharges(env))]);
  data.charges = chg;
  data.current = cur;
  data.categories = cats;
  data.recurly = rc;
  data.widgets = wg;
  data.meta = { card: BD_WF_CARD, url: METABASE_URL + '/question/' + BD_WF_CARD, asOf: new Date().toISOString(), ms: Date.now() - t0, via: data.via || '' };
  delete data.via;
  if (env.CONTENT_STORE) {
    try {
      const blob = JSON.stringify({ t: Date.now(), data });
      if (blob.length < 20 * 1024 * 1024) {
        await env.CONTENT_STORE.put(BD_WF_KV, blob, { expirationTtl: BD_WF_TTL_SEC * 6 });
        await env.CONTENT_STORE.put(BD_WF_LAST, blob, { expirationTtl: 7 * 86400 });
      }
    } catch (_) { /* best effort */ }
  }
  return data;
}

// ── Growth Overview (/growth, POST /api/growth) ─────────────────────────────
// Month by month from 2026-01 (Alex, 2026-11-24): Qualified Regular Demos and
// Signed Brands, each EXACTLY as the Brand Dashboard counts them for a window of
// that one month, so any month here equals that dashboard with the month picked.
//   Demos Held = held demos excl. pre-launch (fetchPipelineDeals ->
//     [no filterActiveBrands, see buildGrowth] -> processPipelineDeals.qualifiedRawCount, no webinar fold; bucketed
//     on rescheduled_meeting_date || date_demo_booked). Webinars are NOT counted
//     (Alex, 2026-11-25), so this is the Brand Dashboard's Qualified Regular
//     Demos less its Webinars Happened.
//   Signed Brands = the BD Tracker's All Time Summary "Signed Brands" card with
//     that month picked as its range (Active Brands + Pilot Brands among the
//     brands signed in it, as they stand today). Built separately, on its own
//     request (POST /api/growth-signed): see the SIGN BOOK below.
// One pipeline fetch per month, NOT one wide one: a wide ASC fetch is capped at
// 25 pages and drops the newest rows silently. A month whose HubSpot calls
// failed is marked err (shown as unavailable), never counted as zero, and a
// payload with any failure is not cached.
const GROWTH_FROM = '2026-01';
const GROWTH_KV = 'growth_v8';
const GROWTH_LAST = 'growth_last_v8';
const GROWTH_PRELAUNCH_ADJ = 0.2;          // Demos Held cut for months before pre-launch was asked
const GROWTH_PRELAUNCH_ADJ_TO = '2026-06';  // last month the cut applies to
const GROWTH_TTL_SEC = 1800;
function growthMonths(today) {
  const out = [];
  let [y, m] = GROWTH_FROM.split('-').map(Number);
  const end = today.slice(0, 7);
  while (true) {
    const key = y + '-' + String(m).padStart(2, '0');
    if (key > end) break;
    const last = new Date(Date.UTC(y, m, 0)).getUTCDate();
    const to = key === end ? today : key + '-' + String(last).padStart(2, '0');
    out.push({ m: key, from: key + '-01', to, partial: key === end });
    m++; if (m > 12) { m = 1; y++; }
  }
  return out;
}
async function buildGrowth(env) {
  const tok = env.HUBSPOT_TOKEN;
  if (!tok) throw new Error('HubSpot is not configured');
  const today = fmt(todayET());
  const months = growthMonths(today);
  const rows = [];
  for (const mo of months) {
    const deals = await fetchPipelineDeals(tok, mo.from, mo.to);
    // EVERY held demo except pre-launch, with NO filterActiveBrands (Alex,
    // 2026-11-25): that filter drops a deal once its brand churns or never
    // implements, so past months shrank. So Demos Held differs from the Brand
    // Dashboard's Qualified Regular Demos. "Very Small" web traffic was left out
    // for a while and added back the same day.
    const pl = processPipelineDeals(deals || [], toMsUTC(mo.from), toMsUTC(mo.to, true), toMsET(mo.from), toMsET(mo.to, true), new Set());
    // Its OWN calls' failures: the page fires /api/growth-signed alongside, and
    // the global HS_ERR counter would let one request's failure mark the other.
    const err = !!(deals && deals.partial);
    const raw = pl.qualifiedRawCount || 0;
    // Jan-Jun 2026 brands were not asked whether they were pre-launch, so those
    // demos could not be excluded; they are cut by GROWTH_PRELAUNCH_ADJ (~20%,
    // the steady pre-launch share of new scheduled demos since July). Alex,
    // 2026-11-25. qdRaw keeps the uncut count.
    const adj = mo.m <= GROWTH_PRELAUNCH_ADJ_TO;
    const qd = adj ? Math.round(raw * (1 - GROWTH_PRELAUNCH_ADJ)) : raw;
    rows.push({ m: mo.m, to: mo.to, partial: mo.partial, qd, qdRaw: raw, adj: adj || undefined, demoErr: err || undefined });
  }
  return { months: rows, asOf: new Date().toISOString(), today, ok: !rows.some(r => r.demoErr) };
}
async function fetchGrowth(env, fresh, cacheOnly) {
  const kv = env.CONTENT_STORE;
  if (cacheOnly) { const c = await growthShareCached(env, GROWTH_KV, GROWTH_LAST, 'growth'); if (c) return c; }
  if (!fresh && kv) {
    try {
      const hit = await kv.get(GROWTH_KV, 'json');
      if (hit && hit.t && Date.now() - hit.t < GROWTH_TTL_SEC * 1000 && hit.data && hit.data.today === fmt(todayET())) return Object.assign({}, hit.data, { cached: true });
    } catch (_) { /* a cache miss is fine */ }
  }
  let data;
  try { data = await buildGrowth(env); }
  catch (e) {
    let last = null;
    if (kv) { try { last = await kv.get(GROWTH_LAST, 'json'); } catch (_) { /* none */ } }
    if (!last || !last.data) throw e;
    return Object.assign({}, last.data, { cached: true, stale: { error: String(e && e.message || e).slice(0, 300), asOf: new Date(last.t).toISOString() } });
  }
  if (data.ok) {
    if (kv) {
      try {
        const blob = JSON.stringify({ t: Date.now(), data });
        await kv.put(GROWTH_KV, blob, { expirationTtl: GROWTH_TTL_SEC * 6 });
        await kv.put(GROWTH_LAST, blob, { expirationTtl: 7 * 86400 });
      } catch (_) { /* best effort */ }
    }
    return data;
  }
  // HubSpot calls failing do not throw (hsSearch returns partial rows, hsCount
  // null), so a failed build lands here: each failed month takes its figures
  // from the last good copy, marked, and stays n/a only when there is none.
  // The current month is never filled from a copy taken on another day.
  let last = null;
  if (kv) { try { last = await kv.get(GROWTH_LAST, 'json'); } catch (_) { /* none */ } }
  const lm = {};
  ((last && last.data && last.data.months) || []).forEach(r => { lm[r.m] = r; });
  const asOf = last && last.t ? new Date(last.t).toISOString() : null;
  let used = 0;
  data.months.forEach(r => {
    const o = lm[r.m];
    if (!o || o.to !== r.to) return;
    if (r.demoErr && !o.demoErr) { r.qd = o.qd; r.qdRaw = o.qdRaw; r.adj = o.adj; delete r.demoErr; r.old = asOf; used++; }
  });
  if (used) data.stale = { error: 'Some HubSpot calls failed', asOf, partialOnly: true };
  return data;
}

// ── Growth Overview share links (Alex, 2026-11-25) ───────────────────────────
// A signed-in teammate makes a link /g/<key> from the page's Share button; anyone
// with it sees the page read-only, no sign-in, until it is revoked (no expiry).
// Keys live in KV as gshare:<key>, with who made it, when and a note as list
// metadata. The link's page and its two data routes (/api/g/growth,
// /api/g/growth-signed) sit on their own paths so Cloudflare Access can bypass
// exactly those and nothing else; they serve only the cached Growth payloads
// (see growthShareCached) and check the key on every request. Revoking takes
// up to about a minute everywhere (KV is eventually consistent).
const GSHARE_PREFIX = 'gshare:';
const GSHARE_RE = /^[A-Za-z0-9_-]{32}$/;
function growthShareKey() {
  const b = crypto.getRandomValues(new Uint8Array(24));
  let s = ''; for (const x of b) s += String.fromCharCode(x);
  return btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}
async function growthShareValid(env, k) {
  if (!k || !GSHARE_RE.test(String(k)) || !env.CONTENT_STORE) return false;
  try { return (await env.CONTENT_STORE.get(GSHARE_PREFIX + k)) != null; } catch (_) { return false; }
}
async function growthShareCreate(env, by, note) {
  if (!env.CONTENT_STORE) throw new Error('Storage is not configured');
  const key = growthShareKey();
  const meta = { created: new Date().toISOString(), by: String(by || ''), note: String(note || '').trim().slice(0, 120) };
  await env.CONTENT_STORE.put(GSHARE_PREFIX + key, '1', { metadata: meta });
  return Object.assign({ key, path: '/g/' + key }, meta);
}
async function growthShareList(env) {
  if (!env.CONTENT_STORE) throw new Error('Storage is not configured');
  const out = [];
  let cursor;
  do {
    const r = await env.CONTENT_STORE.list({ prefix: GSHARE_PREFIX, cursor });
    (r.keys || []).forEach(x => { const m = x.metadata || {}; out.push({ key: x.name.slice(GSHARE_PREFIX.length), path: '/g/' + x.name.slice(GSHARE_PREFIX.length), created: m.created || null, by: m.by || '', note: m.note || '' }); });
    cursor = r.list_complete ? null : r.cursor;
  } while (cursor);
  return out.sort((a, b) => String(b.created).localeCompare(String(a.created)));
}
// Share-link reads never rebuild while ANY copy exists: the newest cached copy,
// at any age (a signed-in load or Refresh keeps it current). With none at all,
// one rebuild may run per minute (a KV lock), so a looped link cannot keep the
// HubSpot / Metabase / Recurly reads busy.
async function growthShareCached(env, mainKey, lastKey, name) {
  const kv = env.CONTENT_STORE;
  if (!kv) return null;
  for (const k of [mainKey, lastKey]) {
    try {
      const h = await kv.get(k, 'json');
      if (h && h.data) return Object.assign({}, h.data, { cached: true });
    } catch (_) { /* try the next */ }
  }
  const lock = 'gshare_build_lock:' + name;
  try {
    if (await kv.get(lock)) throw new Error('Data unavailable right now, try again in a minute');
    await kv.put(lock, '1', { expirationTtl: 60 });
  } catch (e) { if (/try again/.test(String(e && e.message))) throw e; }
  return null;
}
// What a link visitor sees: no upstream error text.
function growthSharePublic(r) {
  if (!r || typeof r !== 'object') return r;
  const o = Object.assign({}, r);
  if (o.stale) o.stale = { asOf: o.stale.asOf || null, partialOnly: o.stale.partialOnly || undefined, error: 'A data source didn\u2019t answer just now' };
  if (o.warn) o.warn = 'Some figures may be incomplete just now';
  if (o.coErr) delete o.coErr;
  return o;
}
async function growthShareRevoke(env, k) {
  if (!GSHARE_RE.test(String(k || ''))) throw new Error('Not a share link');
  await env.CONTENT_STORE.delete(GSHARE_PREFIX + k);
  return { ok: true };
}

// Growth Overview's Retention Waterfall tab (Alex, 2026-11-25): the BD
// Tracker's Churn Waterfall rows (fetchBdWaterfall, Metabase card 3565) cut to
// the fields W2 reads, so no brand names, amounts or deal data leave on a share
// link. impl false is kept (Never Implemented reads it).
const GROWTH_WF_FIELDS = ['fm', 'li', 'st', 'impl', 'ty', 'it', 'ss', 'mt', 'wt'];
function growthWaterfallSlim(d) {
  const brands = ((d && d.brands) || []).map(b => { const o = {}; GROWTH_WF_FIELDS.forEach(k => { if (b[k] != null && b[k] !== '') o[k] = b[k]; }); return o; });
  const out = { months: (d && d.months) || [], brands, asOf: (d && d.meta && d.meta.asOf) || null };
  if (d && d.cached) out.cached = true;
  if (d && d.stale) out.stale = { asOf: d.stale.asOf || null };
  return out;
}
async function fetchGrowthWaterfall(env, fresh, cacheOnly) {
  if (cacheOnly) { const c = await growthShareCached(env, BD_WF_KV, BD_WF_LAST, 'waterfall'); if (c) return growthWaterfallSlim(c); }
  return growthWaterfallSlim(await fetchBdWaterfall(env, !!fresh));
}

// ── Signed Brands = the BD Tracker card (Alex, 2026-11-24) ────────────────────
// Used by Growth Overview (per month) and the Brand Dashboard's Revenue Outcome
// (per window). EXACTLY the BD Tracker's All Time Summary "Signed Brands" card
// with that range picked: among the brands that SIGNED in the month (_bdSignDays:
// a paid pilot by its fee date, any other brand by its closed-won HubSpot deals'
// Eastern close dates, an app-only sign-up by its app date), as they stand
// TODAY, Active Brands (a live Recurly subscription: billing, trial, starting or
// paused; the app's own active state when Recurly was not read) + Pilot Brands
// (deposit paid, collecting data or live). A brand that has churned since drops
// out of its range, as on the card. (The book still counts them apart as
// `churned`; no page shows it since Alex took it off Growth, 2026-11-24.)
// It reads what the BD Tracker reads: its HubSpot deals (fetchBDData) and the
// app brand book (fetchBdApp, without the per-account Recurly line reads that
// only the Initiation Fees card needs). Both are heavy, so this runs on its own
// request, apart from the demo counts. The helpers between the two markers are
// COPIED VERBATIM from bd-dashboard.html; tests/t_growth.js fails if they drift.
// The page shows the card only when the pilot stats came back; so does this.
let BD_APP_JOIN_CO = {}, BD_APP_JOIN_DEAL = {};
// >>> copied from bd-dashboard.html
var BD_APP_TEST_BRANDS=['FrontrowMD Demo Account','Vincent',"Lane's 6/3 Test",'Example Brand Name'];
var BD_PILOT_COUNTED=['deposit_paid','collecting_data','live'];
function _bdEtToday(now){
  var p={};new Intl.DateTimeFormat('en-US',{timeZone:'America/New_York',year:'numeric',month:'2-digit',day:'2-digit'})
    .formatToParts(now||new Date()).forEach(function(x){p[x.type]=x.value;});
  return p.year+'-'+p.month+'-'+p.day;
}
function _bdEtDayOf(v){
  var s=String(v||'');if(/^\d{4}-\d{2}-\d{2}$/.test(s))return s;
  var d=new Date(s);return isNaN(d.getTime())?'':_bdEtToday(d);
}
function _bdSignDays(b,bdeals){
  var d=function(x){return /^\d{4}-\d{2}-\d{2}$/.test(x||'')?x:'';};
  if(b.pilotPaid)return {how:'pilot',days:(b.pilotHist||[]).filter(function(p){return p.status!=='rolled_over';})
    .map(function(p){return d(String(p.from||'').slice(0,10));}).filter(Boolean)};
  var hs=(bdeals||[]).filter(function(x){return x.dealstage==='closedwon'&&x.closedate;})
    .map(function(x){return _bdEtDayOf(x.closedate);}).filter(Boolean);
  if(hs.length)return {how:'hubspot',days:hs};
  if(!(bdeals||[]).length&&!b.pilot){var c=d(String(b.signDate||'').slice(0,10));if(c)return {how:'app',days:[c]};}
  return {how:'',days:[]};
}
function _baIsTest(b){return !!b&&BD_APP_TEST_BRANDS.indexOf(String(b.name||'').trim())>=0;}
function _baNorm(s){
  if(!s)return '';
  var t=String(s);
  try{t=t.normalize('NFKD');}catch(e){}
  t=t.replace(/[̀-ͯ]/g,'').toLowerCase().trim().replace(/&/g,' and ');
  t=t.replace(/\.(com|co|io|net|us)$/,'').replace(/\(restart\)|-\s*new deal\b/g,'').replace(/[^a-z0-9 ]+/g,' ');
  var k=t.split(/\s+/).filter(Boolean);
  while(k.length&&['inc','llc','co','corp','ltd','incorporated','company'].indexOf(k[k.length-1])>=0)k.pop();
  return k.join('');
}
function _baJoin(deals,brands){
  var byHc={},byNm={},byBrand={},byDeal={},byAssoc={},byId={};
  brands.forEach(function(b){
    byBrand[b.id]=[];byId[b.id]=b;
    if(b.hubspotCompanyId)(byHc[b.hubspotCompanyId]=byHc[b.hubspotCompanyId]||[]).push(b);
    (b.hsDeals||[]).forEach(function(id){var a=byAssoc[id]=byAssoc[id]||[];if(a.indexOf(b)<0)a.push(b);});
    var n=_baNorm(b.name);if(n)(byNm[n]=byNm[n]||[]).push(b);
  });
  deals.forEach(function(dd){
    var nd=_baNorm(dd.dealname),nc=_baNorm(dd.companyName),how='',c=(dd.companyId&&byHc[String(dd.companyId)])||[];
    var rv=BD_APP_JOIN_DEAL[dd.id]||(dd.companyId&&BD_APP_JOIN_CO[String(dd.companyId)]);
    if(rv){
      c=rv.map(function(id){return byId[id];}).filter(Boolean);
      byDeal[dd.id]={brands:c,how:'reviewed'};c.forEach(function(b){byBrand[b.id].push(dd);});
      return;
    }
    if(!c.length&&byAssoc[dd.id])c=byAssoc[dd.id].slice();
    if(c.length)how='company';
    // Name equality when no company reaches a brand, and ALSO when every brand
    // the company reaches is discarded: a live brand row created under a new
    // company (a restart, a re-signed account) must not lose to the dead one.
    var allDisc=c.length&&c.every(function(b){return !!b.discardedAt;});
    if(!c.length||allDisc){
      [nc,nd].forEach(function(k){(k&&byNm[k]||[]).forEach(function(b){
        if(c.indexOf(b)<0&&(!allDisc||!b.discardedAt)){c.push(b);if(!how)how='name';}});});
    }
    byDeal[dd.id]={brands:c,how:how};
    c.forEach(function(b){byBrand[b.id].push(dd);});
  });
  return {byBrand:byBrand,byDeal:byDeal};
}
function _baSummary(brands){
  var s={active:0,paused:0,starting:0,total:0,mrr:0,noPrice:0,
    pilots:{n:0,deposit_paid:0,collecting_data:0,live:0,upfront:0,post:0},awaiting:0};
  brands.forEach(function(b){
    if(_baIsTest(b)||b.discardedAt)return;
    if(b.active){
      s.total++;s[b.state]=(s[b.state]||0)+1;
      if(b.monthly!=null)s.mrr+=b.monthly;else s.noPrice++;
    }
    if(b.state==='pilot'&&b.pilot){
      s.pilots.n++;s.pilots[b.pilot.status]=(s.pilots[b.pilot.status]||0)+1;
      s.pilots.upfront+=b.pilot.depositTotal||0;s.pilots.post+=b.pilot.postPrice||0;
    }
    if(b.pilot&&b.pilot.status==='awaiting_submit'&&!b.active&&b.state!=='pilot')s.awaiting++;
  });
  s.mrr=Math.round(s.mrr*100)/100;
  s.arr=s.mrr*12;s.acv=s.total?s.mrr/s.total:0;s.futureMrr=s.mrr+s.pilots.post;
  return s;
}
function _baRcClass(b){
  if(!b.recurly||b.recurly.mrr==null)return null;
  var subs=b.recurly.subs||[],has=function(k){return subs.some(function(m){return m.basis===k;});};
  if(subs.some(function(m){return /^(invoice|price)/.test(m.basis);}))return 'billing';
  return has('trial')?'trial':has('future')?'starting':has('paused')?'paused':subs.length?'ended':null;
}
function _baSummaryRc(brands,meta){
  if(!(meta&&meta.recurly&&meta.recurly.ok))return null;
  var s={billing:0,trial:0,starting:0,paused:0,total:0,mrr:0,billedMrr:0,canceling:0,idlePrice:0,idle_trial:0,idle_starting:0,idle_paused:0};
  brands.forEach(function(b){
    if(_baIsTest(b))return;
    var k=_baRcClass(b),subs=(b.recurly&&b.recurly.subs)||[],bill=k==='billing';
    if(!k||k==='ended')return;
    s[k]++;s.total++;
    if(bill){s.billedMrr+=b.recurly.mrr;if(subs.every(function(m){return !/^(invoice|price)/.test(m.basis)||/canceled/.test(m.basis);}))s.canceling++;}
    else{s.idlePrice+=b.recurly.idlePrice||0;s['idle_'+k]+=b.recurly.idlePrice||0;}
  });
  ['billedMrr','idlePrice','idle_trial','idle_starting','idle_paused'].forEach(function(k){s[k]=Math.round(s[k]*100)/100;});
  s.mrr=Math.round((s.billedMrr+s.idlePrice)*100)/100;
  s.arr=s.mrr*12;s.acv=s.total?s.mrr/s.total:0;
  s.unmatched=(meta.recurly.unmatched||{});s.stale=!!meta.recurly.stale;
  return s;
}
function _baPilotStatsOf(brands){
  var s={source:'cohort',deposit_paid:0,collecting_data:0,live:0,awaiting:0,netFees:0,post:0};
  brands.forEach(function(b){
    var p=b.pilot;if(!p||/(demo|test)/i.test(String(b.name||'')))return;
    if(p.status==='awaiting_submit')s.awaiting++;
    else if(BD_PILOT_COUNTED.indexOf(p.status)>=0){s[p.status]++;s.post+=p.postPrice||0;}
    if(p.depositPaidAt)s.netFees+=p.depositTotal||0;
  });
  s.waiting=s.deposit_paid+s.collecting_data;s.n=s.waiting+s.live;
  s.post=Math.round(s.post*100)/100;s.netFees=Math.round(s.netFees*100)/100;
  return s;
}
function _baStatusOf(b){
  var rc=_baRcClass(b),pp=b.pilotPlan;
  if(rc==='billing')return {s:'Billing',d:'Billing'};
  if(rc==='paused')return {s:'Paused',d:'Paused'};
  if(rc==='trial')return {s:'Not billing yet',d:'In trial'};
  if(rc==='starting')return {s:'Not billing yet',d:'Starting later'};
  if(pp&&pp.status!=='Pilot ended')return {s:'Not billing yet',d:'Pilot'};
  if(b.onboarding)return {s:'Not billing yet',d:'Onboarding'};
  if(rc==='ended')return {s:'Ended',d:'Recurly subscription ended'};
  if(pp)return {s:'Ended',d:'Pilot ended'};
  if(b.state==='ended')return {s:'Ended',d:'App subscription ended'};
  return {s:'No plan',d:'No plan'};
}
// <<< copied from bd-dashboard.html
// One app brand as section 01 counts it. ONE rule for the sign book and the
// intranet's Brand Partners (2026-12-11), the page's _bdSgKind split in two:
//  a: an Active Brand: a live Recurly class (billing, trial, starting or
//     paused) when Recurly was read, else the app's own active state
//     (_baSummaryRc / _baSummary).
//  p: a Pilot Brand: its pilot is deposit paid or collecting data ('wait',
//     waiting to start) or live ('live'), name not demo/test (_baPilotStatsOf,
//     the app's Grafana "Pilot Brands" board). An ended pilot (opted out,
//     canceled) is neither; a converted one (rolled over) bills, so it is an
//     Active Brand. '' = not a counted pilot.
// Test accounts are neither.
function bdBrandKind(b, rcOk) {
  if (!b || _baIsTest(b)) return { a: false, p: '' };
  let a;
  if (rcOk) { const k = _baRcClass(b); a = !!k && k !== 'ended'; }
  else a = !b.discardedAt && !!b.active;
  const s = b.pilot && b.pilot.status;
  const p = (s && !/(demo|test)/i.test(String(b.name || '')) && BD_PILOT_COUNTED.indexOf(s) >= 0) ? (s === 'live' ? 'live' : 'wait') : '';
  return { a, p };
}
// The intranet's Brand Partners (Alex, 2026-12-11: "include active Pilot
// Brands too (live + waiting to start)"): section 01's Active Brands + Pilot
// Brands, each brand ONCE. `active` alone is exactly the Active Brands card.
// withIds adds `ids` and `cos`: the counted brands' app ids and HubSpot company
// ids (no names).
function bdBrandPartners(brands, meta, withIds) {
  const rcOk = !!(meta && meta.recurly && meta.recurly.ok);
  const s = { n: 0, active: 0, pilotsLive: 0, pilotsWaiting: 0, overlap: 0, recurly: rcOk };
  if (withIds) { s.ids = []; s.cos = []; }
  for (const b of brands || []) {
    const k = bdBrandKind(b, rcOk);
    if (k.a) s.active++;
    if (k.p === 'live') s.pilotsLive++;
    else if (k.p === 'wait') s.pilotsWaiting++;
    if (k.a && k.p) s.overlap++;
    if (k.a || k.p) {
      s.n++;
      if (withIds) { s.ids.push(String(b.id)); if (b.hubspotCompanyId) s.cos.push(String(b.hubspotCompanyId)); }
    }
  }
  return s;
}
// The SIGN BOOK: one compact row per app brand (test accounts left out) with
// what the card needs to count it for ANY range: its signing days (d), whether
// the card counts it as an Active Brand (a: a live Recurly subscription, or the
// app's own active state when Recurly was not read) or a Pilot Brand (p: its
// pilot is deposit paid, collecting data or live, name not demo/test), whether
// it has since ENDED (c: neither, and _baStatusOf says Ended), and its HubSpot
// company (h). Built once from the two heavy reads, cached 30 min, and shared by
// Growth Overview (/api/growth-signed) and the Brand Dashboard's Revenue
// Outcome (/api/signed-brands), so both count exactly as the card does.
const SIGN_BOOK_KV = 'sign_book_v9';        // v9: rows carry n (the brand's name); v8: m (the active brand's MRR)
const SIGN_BOOK_LAST = 'sign_book_last_v9';
// HubSpot moves a churned brand's deal OUT of Closed Won into a churn stage, so
// the card's _bdSignDays (closed-won deals only) finds no signing day for it and
// it never reached the book. Its churn-stage deals' close dates are its signing
// days for the CHURN count only (dch); the card's own days (d) are untouched.
const SIGN_BOOK_CHURN_STAGES = ['3453925110', '3517067985'];   // Churned, Churned (Onb)
function signBookRows(deals, app) {
  const t = appJoinTables();
  BD_APP_JOIN_CO = t.co; BD_APP_JOIN_DEAL = t.deal;
  const join = _baJoin(deals, app.brands);
  const rcOk = !!(app.meta && app.meta.recurly && app.meta.recurly.ok);
  const rows = [];
  for (const b of app.brands) {
    if (_baIsTest(b)) continue;
    const bd = join.byBrand[b.id] || [];
    const sd = _bdSignDays(b, bd), d = sd.days;
    const chd = bd.filter(x => SIGN_BOOK_CHURN_STAGES.indexOf(x.dealstage) >= 0);
    const dch = chd.map(x => x.closedate ? _bdEtDayOf(x.closedate) : '').filter(Boolean);
    if (!d.length && !dch.length) continue;
    const kind = bdBrandKind(b, rcOk), a = kind.a, p = !!kind.p;
    // m: the card's Current MRR for an Active Brand (Alex, 2026-11-27: Revenue
    // Outcome's Brands MRR is the BD Tracker's): billing = the Recurly plan +
    // traffic MRR, trial / starting / paused = the plan's list price
    // (_baSummaryRc); without Recurly the app price (_baSummary).
    let m = 0;
    if (a) m = rcOk ? (_baRcClass(b) === 'billing' ? (+b.recurly.mrr || 0) : (+b.recurly.idlePrice || 0)) : (+b.monthly || 0);
    // Churned: neither live, and either the app says Ended or HubSpot has moved
    // its deal to a churn stage.
    const c = !a && !p && (_baStatusOf(b).s === 'Ended' || chd.length > 0);
    // k: its closed-won and churn-stage deals, so rows that share a deal (a
    // restart joined by name, a reviewed join) are known to be the same brand.
    const k = bd.filter(x => x.dealstage === 'closedwon' || SIGN_BOOK_CHURN_STAGES.indexOf(x.dealstage) >= 0).map(x => String(x.id));
    const h = b.hubspotCompanyId ? String(b.hubspotCompanyId) : '';
    // t: an internal demo/test brand the exact-name list misses ('Andres Test',
    // 'MoonBrew Demo 2'); whole words only, so Testosil or TestRX are kept.
    const tt = /\b(demo|test)\b/i.test(String(b.name || '')) ? 1 : 0;
    // w: a REAL signing (a paid pilot or a closed-won / churned HubSpot deal), not
    // the app's created-date fallback, which a never-subscribed brand also gets.
    const w = (sd.how === 'pilot' || sd.how === 'hubspot' || dch.length > 0 || c) ? 1 : 0;
    // n: the brand's name, for the dashboard chat's brand lists (signBookList).
    // id + s: the app brand id and whether its HubSpot deal is in a churn STAGE, picked as the
    // Billing tab's _bdWfDealOf does (closed-won or churn-stage first, latest close date). The
    // chat's churn_waterfall reads these so a Metabase "Paused" brand whose deal is churned
    // counts as Churned, as on the page (Alex, 2026-12-14). Rows cached before this have neither.
    const rk = x => (x.dealstage === 'closedwon' || SIGN_BOOK_CHURN_STAGES.indexOf(x.dealstage) >= 0) ? 1 : 0;
    const top = bd.slice().sort((x, y) => rk(y) - rk(x) || String(y.closedate || y.createdate || '').localeCompare(String(x.closedate || x.createdate || '')))[0];
    // s: 'c' churn stage, 'w' closed won, 0 neither (rows cached on 2026-12-14 before this used 1 for 'c').
    const s = !top ? 0 : SIGN_BOOK_CHURN_STAGES.indexOf(top.dealstage) >= 0 ? 'c' : top.dealstage === 'closedwon' ? 'w' : 0;
    rows.push({ d, dch, a: a ? 1 : 0, m: Math.round(m * 100) / 100, p: p ? 1 : 0, c: c ? 1 : 0, w, t: tt, h, k, n: String(b.name || '').slice(0, 120), id: String(b.id), s });
  }
  // Signed HubSpot deals that reach NO app brand (signed, but no brand in the
  // app yet, or never set up): one row each, for Growth's `every` only. A deal
  // whose name loosely matches exactly ONE counted brand that joined no deals
  // (its app row is dated by the app, under a different name) is that brand,
  // already counted: no row, or it would count twice.
  const orphans = app.brands.filter(b => !_baIsTest(b) && !(join.byBrand[b.id] || []).length).map(b => _baNorm(b.name)).filter(n => n.length >= 4);
  const loose = (x) => { const n = _baNorm(x); return n.length >= 4 ? orphans.filter(o => o.indexOf(n) >= 0 || n.indexOf(o) >= 0).length : 0; };
  for (const dd of deals) {
    if (dd.dealstage !== 'closedwon' && SIGN_BOOK_CHURN_STAGES.indexOf(dd.dealstage) < 0) continue;
    const jd = join.byDeal[dd.id];
    if (jd && jd.brands && jd.brands.some(b => !_baIsTest(b))) continue;
    if (jd && jd.brands && jd.brands.length) continue;   // joined to an internal test brand only
    if (loose(dd.companyName) === 1 || loose(dd.dealname) === 1) continue;
    const day = dd.closedate ? _bdEtDayOf(dd.closedate) : '';
    if (!day) continue;
    rows.push({ d: [day], dch: [], a: 0, p: 0, c: 0, w: 1, x: 1,
      t: /\b(demo|test)\b/i.test(String(dd.dealname || '')) ? 1 : 0,
      h: dd.companyId ? String(dd.companyId) : '', k: [String(dd.id)], n: String(dd.companyName || dd.dealname || '').slice(0, 120) });
  }
  return rows;
}
// The card for one inclusive Eastern range: active + pilots (= signed), and the
// brands that signed in it and have since ended (churned). Rows that share a
// HubSpot company or a closed-won deal are one brand (duplicates, restarts): an
// ended row tied to a brand counted in the range is left out, and ended rows
// tied to each other count once.
function signBookKeys(r) { return (r.h ? ['h:' + r.h] : []).concat((r.k || []).map(x => 'd:' + x)); }
function signBookCount(rows, from, to) {
  const inRange = x => x >= from && x <= to;
  // Active and pilots count on the card's own days (d) only, so `signed` stays
  // the card. The churn count also takes the churn-stage days (dch).
  const inR = rows.filter(r => r.d.some(inRange) || (r.dch || []).some(inRange));
  let active = 0, pilots = 0, mrr = 0;
  inR.forEach(r => { if (r.d.some(inRange)) { active += r.a; pilots += r.p; if (r.a) mrr += r.m || 0; } });
  // Churned: ended rows that signed in the range, one per BRAND. Rows linked by
  // a shared company or closed-won deal, directly or through a chain of rows,
  // are one brand (union-find over every in-range row, so the count does not
  // depend on row order); a group holding a live row is that live brand, not a
  // churn. Internal demo/test names (t) never count.
  const par = {};
  const f = x => { if (par[x] === undefined) par[x] = x; while (par[x] !== x) { par[x] = par[par[x]]; x = par[x]; } return x; };
  const u = (a, b) => { a = f(a); b = f(b); if (a !== b) par[a] = b; };
  inR.forEach((r, i) => { const me = 'r:' + i; f(me); signBookKeys(r).forEach(k => u(me, k)); });
  const liveRoot = new Set(), churnRoot = new Set(), otherRoot = new Set();
  inR.forEach((r, i) => { if ((r.a || r.p) && !r.x && r.d.some(inRange)) liveRoot.add(f('r:' + i)); });
  inR.forEach((r, i) => {
    if (r.t) return;
    if ((r.a || r.p) && r.d.some(inRange)) return;    // counted live, on the card's day
    const rt = f('r:' + i);
    if (liveRoot.has(rt)) return;
    if (r.c && !r.x && (r.d.some(inRange) || (r.dch || []).some(inRange))) churnRoot.add(rt);
    // every: any real signing in the range not counted live (churned, onboarding,
    // no plan, a signed deal with no app brand, or a live brand's earlier
    // churned-and-restarted signing), one per brand.
    if ((r.w && r.d.some(inRange)) || (r.dch || []).some(inRange)) otherRoot.add(rt);
  });
  const churned = churnRoot.size;
  // every = each brand that signed in the range, whatever it is today (Growth
  // Overview, Alex 2026-11-25), one per brand: the live groups plus the rest.
  // mrr: the Active Brands' Current MRR (the card's), for Revenue Outcome.
  return { active, pilots, signed: active + pilots, churned, every: liveRoot.size + otherRoot.size, mrr: Math.round(mrr * 100) / 100 };
}
// The brands behind signBookCount for one range, by the same rules: active and
// pilots on the card's own days, churned one per brand (the same union-find).
// For the dashboard chat ("which brand churned?"). Names come from the rows' n.
function signBookList(rows, from, to) {
  const inRange = x => x >= from && x <= to;
  const firstIn = r => r.d.filter(inRange).sort()[0] || (r.dch || []).filter(inRange).sort()[0] || '';
  const inR = rows.filter(r => r.d.some(inRange) || (r.dch || []).some(inRange));
  const active = [], pilots = [];
  inR.forEach(r => { if (r.d.some(inRange)) {
    if (r.a) active.push({ name: r.n || '(no name)', signed: firstIn(r), mrr: r.m || 0 });
    if (r.p) pilots.push({ name: r.n || '(no name)', signed: firstIn(r) });
  } });
  const par = {};
  const f = x => { if (par[x] === undefined) par[x] = x; while (par[x] !== x) { par[x] = par[par[x]]; x = par[x]; } return x; };
  const u = (a, b) => { a = f(a); b = f(b); if (a !== b) par[a] = b; };
  inR.forEach((r, i) => { const me = 'r:' + i; f(me); signBookKeys(r).forEach(k => u(me, k)); });
  const liveRoot = new Set(), churn = new Map();
  inR.forEach((r, i) => { if ((r.a || r.p) && !r.x && r.d.some(inRange)) liveRoot.add(f('r:' + i)); });
  inR.forEach((r, i) => {
    if (r.t) return;
    if ((r.a || r.p) && r.d.some(inRange)) return;
    const rt = f('r:' + i);
    if (liveRoot.has(rt)) return;
    if (r.c && !r.x && (r.d.some(inRange) || (r.dch || []).some(inRange))) {
      const g = churn.get(rt) || { names: [], signed: '' };
      if (r.n && g.names.indexOf(r.n) < 0) g.names.push(r.n);
      const day = firstIn(r); if (day && (!g.signed || day < g.signed)) g.signed = day;
      churn.set(rt, g);
    }
  });
  const byDay = (x, y) => String(x.signed).localeCompare(String(y.signed)) || String(x.name).localeCompare(String(y.name));
  const churned = [...churn.values()].map(g => ({ name: g.names.join(' / ') || '(no name)', signed: g.signed }));
  return { active: active.sort(byDay), pilots: pilots.sort(byDay), churned: churned.sort(byDay) };
}
async function buildSignBook(env) {
  if (!env.HUBSPOT_TOKEN) throw new Error('HubSpot is not configured');
  const today = fmt(todayET());
  const [bd, app] = await Promise.all([fetchBDData(env, false), fetchBdApp(env, { lite: true })]);
  if (!app || !app.brands || !app.brands.length) throw new Error('No app brands came back');
  const ps = app.pilotStats;
  if (!ps || ps.error || ps.n == null) throw new Error('Pilot stats unavailable' + (ps && ps.detail ? ': ' + ps.detail : ''));
  const deals = (bd && bd.deals) || [];
  // The BD Tracker fills in company names /api/bd only has cached
  // (bdLookupMissingCompanies) before its join matches on them; do the same for
  // every deal, as the page does: an open or lost deal joined by its company
  // name is what stops a brand falling back to its app date.
  const need = [...new Set(deals.filter(d => d.companyId && !d.companyName).map(d => String(d.companyId)))];
  let deferred = 0;
  if (need.length) {
    const lk = await lookupBDCompanies(env, need, false);
    deferred = lk.deferred || 0;
    deals.forEach(d => { const co = d.companyId && lk.companies[d.companyId]; if (co && !d.companyName) d.companyName = co.name || ''; });
  }
  const rcOk = !!(app.meta && app.meta.recurly && app.meta.recurly.ok);
  const hsPartial = !!(bd && bd.meta && bd.meta.partial) || deferred > 0;
  return { rows: signBookRows(deals, app), asOf: new Date().toISOString(), today,
    recurly: rcOk, recurlyStale: !!(rcOk && app.meta.recurly.stale), appLive: !!(app.meta && app.meta.live),
    hsPartial, ok: !hsPartial && rcOk && !app.meta.recurly.stale };
}
// Cached 30 min (keyed on the day). Recurly unread or stale: the card itself
// still counts today's cohort (on the app's own count, or on Recurly's last good
// read), so this does too, flagged (warn) and not cached. A HubSpot read that
// came back short, or a build that failed, gives way to the last good book,
// marked stale; with none, a short read is served flagged and a failure throws.
async function fetchSignBook(env, fresh, cacheOnly) {
  const kv = env.CONTENT_STORE;
  if (cacheOnly) { const c = await growthShareCached(env, SIGN_BOOK_KV, SIGN_BOOK_LAST, 'signbook'); if (c) return c; }
  if (!fresh && kv) {
    try {
      const hit = await kv.get(SIGN_BOOK_KV, 'json');
      if (hit && hit.t && Date.now() - hit.t < GROWTH_TTL_SEC * 1000 && hit.data && hit.data.today === fmt(todayET())) return Object.assign({}, hit.data, { cached: true });
    } catch (_) { /* a cache miss is fine */ }
  }
  const lastGood = async () => { if (!kv) return null; try { return await kv.get(SIGN_BOOK_LAST, 'json'); } catch (_) { return null; } };
  let data;
  try { data = await buildSignBook(env); }
  catch (e) {
    const last = await lastGood();
    if (!last || !last.data) throw e;
    return Object.assign({}, last.data, { cached: true, stale: { error: String(e && e.message || e).slice(0, 300), asOf: new Date(last.t).toISOString() } });
  }
  if (data.ok) {
    if (kv) {
      try {
        const blob = JSON.stringify({ t: Date.now(), data });
        await kv.put(SIGN_BOOK_KV, blob, { expirationTtl: GROWTH_TTL_SEC * 6 });
        await kv.put(SIGN_BOOK_LAST, blob, { expirationTtl: 7 * 86400 });
      } catch (_) { /* best effort */ }
    }
    return data;
  }
  if (data.hsPartial) {
    const last = await lastGood();
    if (last && last.data) return Object.assign({}, last.data, { cached: true, stale: { error: 'Some HubSpot calls failed', asOf: new Date(last.t).toISOString() } });
  }
  const rcWhy = !data.recurly ? 'Recurly could not be read, so Active Brands is the app\u2019s own count (as on the BD Tracker)' : data.recurlyStale ? 'Recurly could not be read just now, so Active Brands uses its last good read (as on the BD Tracker)' : '';
  data.warn = [data.hsPartial ? 'Some HubSpot calls failed, so these may be short' : '', rcWhy].filter(Boolean).join('; ');
  return data;
}
function signBookMeta(book) {
  const o = { asOf: book.asOf, today: book.today, recurly: book.recurly, appLive: book.appLive };
  if (book.cached) o.cached = true;
  if (book.stale) o.stale = book.stale;
  if (book.warn) o.warn = book.warn;
  return o;
}
// Growth Overview: each month since GROWTH_FROM (the current one to today) and
// Jan 1..today (ytd, each brand once). Counted for today's ranges even when the
// book is a last good copy from earlier.
async function fetchGrowthSigned(env, fresh, cacheOnly) {
  const book = await fetchSignBook(env, fresh, cacheOnly);
  const today = fmt(todayET());
  // Counts only: Growth Overview (and its public share links) never carries a
  // dollar figure, so the sign book's mrr (Revenue Outcome's) is dropped here.
  const cnt = (f, t) => { const o = signBookCount(book.rows, f, t); delete o.mrr; return o; };
  const months = growthMonths(today).map(mo => Object.assign({ m: mo.m, to: mo.to, partial: mo.partial }, cnt(mo.from, mo.to)));
  return Object.assign({ months, ytd: Object.assign({ m: 'ytd' }, cnt(months.length ? growthMonths(today)[0].from : today, today)) }, signBookMeta(book), { today });
}
// Brand Dashboard Revenue Outcome: the card for the page's window, its prior
// window and last month, from the same windows /api/revenue-outcome uses.
async function fetchSignedBrands(env, body) {
  const w = computeWindows(body.window || 'mtd', body.from || null, body.to || null, body.vsFrom || null, body.vsTo || null);
  const book = await fetchSignBook(env, body.fresh === true);
  const at = x => (x && x.from && x.to) ? Object.assign({ from: x.from, to: x.to }, signBookCount(book.rows, x.from, x.to)) : null;
  return Object.assign({ current: at(w.current), prior: at(w.prior), priorMonth: at(w.priorMonth) }, signBookMeta(book));
}

// ── BD Tracker: the app brand book via Metabase (/api/bd-app) ────────────────
// Alex's decision (2026-11-11): the APP owns brand count, MRR, Future MRR,
// churn count and churn date on the BD Tracker; HubSpot keeps everything else.
// This returns ONE ROW PER NON-DEMO APP BRAND (discarded ones included, they
// carry the churn signal) with the subscription the rules below choose, its
// normalised monthly price, the brand's pilot, review activity and the app end
// date. The page joins it to the /api/bd deals itself (the HubSpot join, the
// churn events, the snapshot series and the reconciliation lists are all
// client-side, in bd-dashboard.html's _ba* helpers), because the join needs the
// deals and /api/bd already spends its subrequest budget on them.
//
// Dates come back as EASTERN calendar days (YYYY-MM-DD), the portal's zone (see
// dashboard-timezone). The Snowflake copy is ~1 day behind (nightly ~4:30am ET).
//
// A Metabase failure THROWS: the route turns it into {error}, and the page shows
// an error band. It must never come back as an empty book, which would render
// as zero brands and zero MRR.
const BDAPP_PAGES = 4;                 // MOD(id, 4): ~470 brands a page, far under the 2000-row cap
const BDAPP_LIVE = ['active', 'paused', 'future'];
const BDAPP_TERMINAL = ['expired', 'canceled', 'failed'];
const BDAPP_PILOT_CURRENT = ['deposit_paid', 'collecting_data', 'live'];
// Days on which the app rewrote many rows at once, so the row's own timestamp
// is a batch date, not the day the brand ended. 2026-10-14 restamped 600+
// subscriptions (484 active, 49 pending, 46 paused, 44 future, plus the failed
// ones); the other three are brand-discard cleanups (69, 31 and 12 brands in a
// day). On these days the end date falls back to the end of the subscription's
// last real billing period, when that is EARLIER (a later one cannot be the end).
const BDAPP_BULK_DAYS = {
  '2026-10-14': 'subscription status bulk stamp',
  '2026-08-28': 'brand discard batch',
  '2026-07-16': 'brand discard batch',
  '2026-06-23': 'brand discard batch',
};
// Days on which subscription rows were CREATED in bulk by a backfill, so a
// row's created_at says when the backfill ran, not when the brand (re)started.
// 2026-07-22: 471 rows created between 09:37 and 09:51 ET, 409 of them with a
// start_date more than a week earlier (back to 2025-10-31). A row created on a
// backfill day is never read as a restart (the page's _baRestartAfter).
const BDAPP_BACKFILL_DAYS = {
  '2026-07-22': 'subscription backfill',
};
const _bdEt = (col) => `TO_CHAR(CONVERT_TIMEZONE('UTC', 'America/New_York', ${col}), 'YYYY-MM-DD')`;
const _bdS = (expr) => `COALESCE((${expr})::VARCHAR, '')`;
// One page of the brand book. Subscriptions and pilots ride along as a '~'-list
// of '|'-fields, oldest first, so the page stays one row per brand; the plan
// name is scrubbed of both separators.
function bdAppSql(page) {
  const k = Number(page) | 0;
  return `WITH sb AS (
  SELECT s.HEALTH_BRAND_ID bid,
    LISTAGG(CONCAT_WS('|', ${_bdS('s.ID')}, ${_bdS('s.STATUS')}, ${_bdS("TO_CHAR(s.START_DATE, 'YYYY-MM-DD')")},
      ${_bdS(_bdEt('s.CURRENT_PERIOD_ENDS_AT'))}, ${_bdS(_bdEt('s.UPDATED_AT'))},
      ${_bdS('s.MANUAL_PRICE_IN_CENTS')}, ${_bdS('s.MONTHLY_PRICE_IN_CENTS')}, ${_bdS('s.DISPLAY_PRICE_WITH_USAGE_IN_CENTS')},
      ${_bdS('p.MONTHLY_PRICE_IN_CENTS')}, ${_bdS("REGEXP_REPLACE(p.NAME, '[|~]', ' ')")}, ${_bdS('p.KIND')}, ${_bdS(_bdEt('s.CREATED_AT'))},
      ${_bdS('s.INITIAL_WEB_TRAFFIC_TIER')}, ${_bdS('s.EXTERNAL_SUBSCRIPTION_ID')}), '~')
      WITHIN GROUP (ORDER BY s.CREATED_AT, s.ID) SUBS
  FROM STAGING.STG_SUBSCRIPTIONS s LEFT JOIN STAGING.STG_PLANS p ON p.ID = s.PLAN_ID
  WHERE MOD(s.HEALTH_BRAND_ID, ${BDAPP_PAGES}) = ${k} GROUP BY 1),
pl AS (
  SELECT s.HEALTH_BRAND_ID bid,
    LISTAGG(CONCAT_WS('|', ${_bdS('pi.ID')}, ${_bdS('pi.STATUS')}, ${_bdS(_bdEt('pi.DEPOSIT_PAID_AT'))}, ${_bdS('pi.DEPOSIT_TOTAL_IN_CENTS')},
      ${_bdS('pi.ROLLOVER_PRICE_IN_CENTS')}, ${_bdS('pi.NEXT_PRICE_OVERRIDE_IN_CENTS')}, IFF(pi.NEXT_PRICE_OVERRIDE_REPEATS, '1', '0'),
      ${_bdS('pi.DEPOSIT_MONTH_DEFAULT_IN_CENTS')}, ${_bdS('pp.MONTHLY_PRICE_IN_CENTS')}, IFF(s.EXTERNAL_SUBSCRIPTION_ID IS NULL, '1', '0'),
      ${_bdS(_bdEt('COALESCE(pi.ROLLED_OVER_AT, pi.OPTED_OUT_AT, pi.CANCELED_AT)'))}), '~')
      WITHIN GROUP (ORDER BY pi.CREATED_AT, pi.ID) PILOTS
  FROM STAGING.STG_PILOTS pi JOIN STAGING.STG_SUBSCRIPTIONS s ON s.ID = pi.SUBSCRIPTION_ID
  LEFT JOIN STAGING.STG_PILOT_PRICES pp ON pp.PACKAGE = pi.PACKAGE AND pp.TIER = pi.STARTING_TIER
  WHERE MOD(s.HEALTH_BRAND_ID, ${BDAPP_PAGES}) = ${k} GROUP BY 1),
nt AS (
  SELECT p.HEALTH_BRAND_ID bid, ${_bdEt('MAX(n.CREATED_AT)')} LR,
    COUNT_IF(n.CREATED_AT >= DATEADD(day, -45, SYSDATE())) R45
  FROM STAGING.STG_NOTES n JOIN STAGING.STG_PRODUCTS p ON p.ID = n.HEALTH_BRAND_PRODUCT_ID
  WHERE n.STATUS IN ('shared', 'approved') AND MOD(p.HEALTH_BRAND_ID, ${BDAPP_PAGES}) = ${k} GROUP BY 1)
SELECT b.ID, b.NAME NM, b.HUBSPOT_COMPANY_ID::VARCHAR HC, ${_bdEt('b.CREATED_AT')} CR, ${_bdEt('b.DISCARDED_AT')} DI,
  nt.LR, COALESCE(nt.R45, 0) R45, sb.SUBS, pl.PILOTS, b.EXTERNAL_ACCOUNT_ID RA
FROM STAGING.STG_BRANDS b
LEFT JOIN sb ON sb.bid = b.ID LEFT JOIN pl ON pl.bid = b.ID LEFT JOIN nt ON nt.bid = b.ID
WHERE COALESCE(b.DEMO, FALSE) = FALSE AND MOD(b.ID, ${BDAPP_PAGES}) = ${k}
ORDER BY b.ID`;
}
// Every HubSpot deal associated with a company an app brand points at, from
// the warehouse copy of HubSpot's deal-company associations. /api/bd carries
// only each deal's PRIMARY company, and a deal often sits on a duplicate
// company with the brand's company as a secondary association, so without
// this the join misses brands HubSpot does know about. Paged by company id.
const BDAPP_ASSOC_PAGES = 2;
function bdAppAssocSql(page) {
  const k = Number(page) | 0;
  return `SELECT a.COMPANY_ID::VARCHAR HC, LISTAGG(DISTINCT a.DEAL_ID::VARCHAR, ',') DEALS
FROM STAGING.STG_HUBSPOT_DEAL_COMPANIES a
WHERE a.COMPANY_ID IN (SELECT HUBSPOT_COMPANY_ID FROM STAGING.STG_BRANDS WHERE HUBSPOT_COMPANY_ID IS NOT NULL AND COALESCE(DEMO, FALSE) = FALSE)
  AND MOD(a.COMPANY_ID, ${BDAPP_ASSOC_PAGES}) = ${k}
GROUP BY 1`;
}
// The same brand book read LIVE from the app's Postgres through Grafana (used
// when the GRAFANA_TOKEN secret is set). Column for column the Snowflake query
// above: same fields, same '|'/'~' packing, same order, Eastern days, aliases
// quoted so they come back upper-case like Snowflake's. One query, no paging
// (Grafana's SQL row limit is far above the ~1,800 brands). App timestamps are
// UTC "timestamp without time zone". The HubSpot associations (bdAppAssocSql)
// are not in the app database and still come from Metabase.
const _pgEt = (col) => `to_char((${col} AT TIME ZONE 'UTC') AT TIME ZONE 'America/New_York', 'YYYY-MM-DD')`;
const _pgS = (expr) => `COALESCE((${expr})::text, '')`;
const BDAPP_SQL_PG = `WITH sb AS (
  SELECT s.health_brand_id bid,
    string_agg(concat_ws('|', ${_pgS('s.id')}, ${_pgS('s.status')}, ${_pgS("to_char(s.start_date, 'YYYY-MM-DD')")},
      ${_pgS(_pgEt('s.current_period_ends_at'))}, ${_pgS(_pgEt('s.updated_at'))},
      ${_pgS('s.manual_price_in_cents')}, ${_pgS('s.monthly_price_in_cents')}, ${_pgS('s.display_price_with_usage_in_cents')},
      ${_pgS('p.monthly_price_in_cents')}, ${_pgS("regexp_replace(p.name, '[|~]', ' ', 'g')")}, ${_pgS('p.kind')}, ${_pgS(_pgEt('s.created_at'))},
      ${_pgS('s.initial_web_traffic_tier')}, ${_pgS("regexp_replace(s.external_subscription_id, '[|~]', ' ', 'g')")}), '~'
      ORDER BY s.created_at, s.id) "SUBS"
  FROM subscriptions s LEFT JOIN plans p ON p.id = s.plan_id GROUP BY 1),
pl AS (
  SELECT s.health_brand_id bid,
    string_agg(concat_ws('|', ${_pgS('pi.id')}, ${_pgS('pi.status')}, ${_pgS(_pgEt('pi.deposit_paid_at'))}, ${_pgS('pi.deposit_total_in_cents')},
      ${_pgS('pi.rollover_price_in_cents')}, ${_pgS('pi.next_price_override_in_cents')}, CASE WHEN pi.next_price_override_repeats THEN '1' ELSE '0' END,
      ${_pgS('pi.deposit_month_default_in_cents')}, ${_pgS('pp.monthly_price_in_cents')}, CASE WHEN s.external_subscription_id IS NULL THEN '1' ELSE '0' END,
      ${_pgS(_pgEt('COALESCE(pi.rolled_over_at, pi.opted_out_at, pi.canceled_at)'))}), '~'
      ORDER BY pi.created_at, pi.id) "PILOTS"
  FROM pilots pi JOIN subscriptions s ON s.id = pi.subscription_id
  LEFT JOIN pilot_prices pp ON pp.package = pi.package AND pp.tier = pi.starting_tier GROUP BY 1),
nt AS (
  SELECT p.health_brand_id bid, ${_pgEt('max(n.created_at)')} "LR",
    count(*) FILTER (WHERE n.created_at >= (now() AT TIME ZONE 'UTC') - interval '45 days') "R45"
  FROM notes n JOIN health_brand_products p ON p.id = n.health_brand_product_id
  WHERE n.status IN ('shared', 'approved') GROUP BY 1)
SELECT b.id "ID", b.name "NM", b.hubspot_company_id::text "HC", ${_pgEt('b.created_at')} "CR", ${_pgEt('b.discarded_at')} "DI",
  nt."LR", COALESCE(nt."R45", 0) "R45", sb."SUBS", pl."PILOTS", b.external_account_id "RA"
FROM health_brands b
LEFT JOIN sb ON sb.bid = b.id LEFT JOIN pl ON pl.bid = b.id LEFT JOIN nt ON nt.bid = b.id
WHERE COALESCE(b.demo, FALSE) = FALSE
ORDER BY b.id`;
const _bdNum = (v) => { const n = Number(v); return v === '' || v == null || !isFinite(n) ? null : n; };
const _bdSplit = (s) => (s ? String(s).split('~').filter(Boolean).map(x => x.split('|')) : []);
function bdAppParseSubs(s) {
  return _bdSplit(s).map(f => ({
    id: _bdNum(f[0]), status: f[1] || '', startDate: f[2] || '', periodEnd: f[3] || '', updatedAt: f[4] || '',
    man: _bdNum(f[5]), mp: _bdNum(f[6]), disp: _bdNum(f[7]), planp: _bdNum(f[8]),
    planName: f[9] || '', planKind: f[10] || '', createdAt: f[11] || '',
    // The web traffic tier billed at signing (C3's Web Tier at Churn fallback).
    webTier: f[12] || '',
    // The Recurly subscription id (subscriptions.external_subscription_id):
    // what the Recurly MRR column joins on. '' for app-only rows (pilots
    // before rollover, sign-ups never activated).
    extSubId: f[13] || '',
  }));
}
function bdAppParsePilots(s) {
  return _bdSplit(s).map(f => ({
    id: _bdNum(f[0]), status: f[1] || '', depositPaidAt: f[2] || '', depositTotal: _bdNum(f[3]),
    rollover: _bdNum(f[4]), override: _bdNum(f[5]), overrideRepeats: f[6] === '1', monthDefault: _bdNum(f[7]),
    // The pilot price list's monthly price for the pilot's package and
    // starting tier, and whether the pilot's subscription is app-only (no
    // Recurly subscription): what the Brand MRR report's "Expected MRR once
    // billing starts" and "Plan status" read.
    listPrice: _bdNum(f[8]), appOnly: f[9] === '1',
    // When the pilot stopped being a pilot (rolled over, opted out or
    // canceled), Eastern day; '' while it runs.
    endedAt: f[10] || '',
  }));
}
// Term length a plan's NAME declares: "6-Month FrontrowMD Subscription",
// "Hero (6 Months)" → 6; "(Annual)" → 12; anything else is a monthly plan.
function bdAppTermMonths(planName) {
  const s = String(planName || '');
  const m = /(\d+)[- ]Month/i.exec(s);
  if (m) return parseInt(m[1], 10) || 1;
  return /Annual/i.test(s) ? 12 : 1;
}
// Normalised monthly price of one subscription, in DOLLARS. Mirrors the
// reviewed brand lists' build.py exactly:
//  1. Pilot-plan subscriptions (plans.kind = 'pilot') have NO MRR: what a pilot
//     pays is its deposit, counted on the pilot row.
//  2. The price is the first non-empty of manual_price_in_cents,
//     monthly_price_in_cents, display_price_with_usage_in_cents and the plan's
//     monthly_price_in_cents, in that order (a 0 counts as empty, as in build.py).
//  3. A value under 10,000 cents ($100) is dollars typed into a cents field
//     ("1500" meaning $1,500): it is multiplied by 100.
//  4. A plan whose name declares an N-month term (N-Month, "(6 Months)",
//     "(Annual)") stores the TERM TOTAL: when the value is $3,000 or more it is
//     divided by N. Below $3,000 it is already monthly and is kept.
// `note` records which rules fired, for the reconciliation tables.
function bdAppPrice(sub) {
  if (!sub) return { monthly: null, note: '' };
  if (sub.planKind === 'pilot') return { monthly: null, note: 'pilot plan: no MRR' };
  let src = '', raw = null;
  for (const k of ['man', 'mp', 'disp', 'planp']) { if (sub[k]) { src = k; raw = sub[k]; break; } }
  if (raw == null) return { monthly: null, note: 'no price' };
  const notes = [src];
  let c = raw;
  if (c > 0 && c < 10000) { c *= 100; notes.push('x100 (dollars in a cents field)'); }
  const t = bdAppTermMonths(sub.planName);
  if (t > 1) {
    if (c >= 300000) { c = c / t; notes.push('term total / ' + t); }
    else notes.push(t + '-month plan, value already monthly');
  }
  return { monthly: Math.round(c) / 100, note: notes.join('; ') };
}
// The subscription that speaks for a brand. Brands collect several rows
// (renewals, upgrades, restarts) and the newest is not always the live one:
//  1. If any row is active or paused with current_period_ends_at on or after
//     today, or is 'future' (signed, starting later), the LATEST such row wins.
//     Digestive Advantage, Zafira and Neuriva have an active 6-month row hidden
//     behind a newer expired one.
//  2. Otherwise the latest row by created_at, EXCEPT that a pending_activation
//     row never beats an older terminal (expired / canceled / failed) one: Auric
//     has an old canceled row behind a never-activated sign-up, and is ended,
//     not "about to start".
// `subs` must be ordered oldest first (the SQL does this).
function bdAppChooseSub(subs, today) {
  if (!subs || !subs.length) return null;
  const live = subs.filter(s => ((s.status === 'active' || s.status === 'paused') && s.periodEnd && s.periodEnd >= today) || s.status === 'future');
  if (live.length) return live[live.length - 1];
  const latest = subs[subs.length - 1];
  if (latest.status === 'pending_activation') {
    const term = subs.filter(s => BDAPP_TERMINAL.includes(s.status));
    if (term.length) return term[term.length - 1];
  }
  return latest;
}
// Post-pilot monthly price, in dollars: the rollover price once set, else the
// next-price override when it repeats (a one-off override is not a run rate),
// else the deposit month's default list price.
function bdAppPilotPost(p) {
  if (!p) return { price: null, src: '' };
  if (p.rollover) return { price: p.rollover / 100, src: 'rollover price' };
  if (p.override && p.overrideRepeats) return { price: p.override / 100, src: 'repeating override' };
  if (p.monthDefault) return { price: p.monthDefault / 100, src: 'deposit-month default' };
  return { price: null, src: '' };
}
// The Brand MRR report's (Metabase #529) app-side "Plan status" for a brand
// whose plan is a pilot, and its "Expected MRR once billing starts"
// (Alex, 2026-11-16: the pilot row's Initiation Fees and Post-Pilot MRR are
// those brands' Net add-on revenue and Expected MRR). Same rules as the
// report: only pilots on an app-only subscription (no Recurly subscription);
// an unpaid, paid or live pilot ranks above an app sign-up waiting to
// activate, which ranks above an ended pilot; Expected MRR = each open
// pilot's price override, else the pilot price list for its package and
// starting tier. Recurly can still override this (fetchBdApp).
const BDAPP_PILOT_PLAN_LABEL = { awaiting_submit: 'Pilot \u2013 fee not paid', deposit_paid: 'Pilot \u2013 collecting data',
  collecting_data: 'Pilot \u2013 collecting data', live: 'Pilot \u2013 live', opted_out: 'Pilot ended', canceled: 'Pilot ended' };
const BDAPP_PILOT_OPEN = ['awaiting_submit', 'deposit_paid', 'collecting_data', 'live'];
function bdAppPilotPlan(subs, pilots) {
  const own = pilots.filter(p => p.appOnly && BDAPP_PILOT_PLAN_LABEL[p.status]);
  const open = own.filter(p => BDAPP_PILOT_OPEN.includes(p.status));
  const onboarding = subs.some(x => x.status === 'pending_activation' && !x.extSubId && x.planKind !== 'pilot');
  const pick = open.length ? open[open.length - 1] : (onboarding ? null : own[own.length - 1]);
  if (!pick) return null;
  const exp = open.reduce((t, p) => t + ((p.override != null ? p.override : p.listPrice) || 0), 0) / 100;
  return { status: BDAPP_PILOT_PLAN_LABEL[pick.status], expected: open.length ? Math.round(exp * 100) / 100 : null };
}
// One brand row → the book entry the page reads. `today` is an Eastern
// YYYY-MM-DD.
function bdAppBrand(r, today) {
  const subs = bdAppParseSubs(r.SUBS);
  const pilots = bdAppParsePilots(r.PILOTS);
  const sub = bdAppChooseSub(subs, today);
  const pr = bdAppPrice(sub);
  const curPilots = pilots.filter(p => BDAPP_PILOT_CURRENT.includes(p.status));
  const pil = curPilots.length ? curPilots[curPilots.length - 1] : (pilots.length ? pilots[pilots.length - 1] : null);
  const post = bdAppPilotPost(pil);
  const disc = r.DI || '';
  const isPilotSub = !!sub && (sub.planKind === 'pilot' || sub.status === 'pilot');
  let state;
  if (disc) state = 'discarded';
  else if (pil && BDAPP_PILOT_CURRENT.includes(pil.status)) state = 'pilot';
  else if (!sub) state = (pil && pil.status === 'awaiting_submit') ? 'pending' : 'nosub';
  else if (isPilotSub) state = (pil && (pil.status === 'canceled' || pil.status === 'opted_out')) ? 'ended' : 'pending';
  else if (sub.status === 'active') state = 'active';
  else if (sub.status === 'paused') state = 'paused';
  else if (sub.status === 'future') state = 'starting';
  else if (sub.status === 'pending_activation') state = 'pending';
  else if (BDAPP_TERMINAL.includes(sub.status)) state = 'ended';
  else state = 'other';
  // App end date: the discard, else the chosen row turning terminal, dated by
  // that row's updated_at. On a bulk day, the last real period end if earlier.
  let endDate = '', endSrc = '';
  if (disc) { endDate = disc; endSrc = 'brand discarded'; }
  else if (state === 'ended' && sub) { endDate = sub.updatedAt; endSrc = 'subscription ' + (isPilotSub ? 'pilot ' + (pil ? pil.status : '') : sub.status); }
  if (endDate && BDAPP_BULK_DAYS[endDate] && sub && sub.periodEnd && sub.periodEnd < endDate) {
    endSrc += ' (' + endDate + ' is a ' + BDAPP_BULK_DAYS[endDate] + ': last period end used)';
    endDate = sub.periodEnd;
  }
  // A brand with NO subscription discarded on a bulk day has no real end date:
  // the batch day is when the cleanup ran, and there is no period end to fall
  // back on. The page dates it from its HubSpot churn deal, or counts it as an
  // undated churn (Aug 2026 discard batch: 22 such brands).
  const endOnBulkDay = !!(endDate && BDAPP_BULK_DAYS[endDate] && !subs.length);
  const nonPilot = subs.filter(s => s.planKind !== 'pilot' && s.status !== 'pilot');
  const starts = subs.map(s => s.startDate).filter(Boolean).sort();
  return {
    id: _bdNum(r.ID), name: String(r.NM || '').trim(), hubspotCompanyId: r.HC ? String(r.HC) : '',
    createdAt: r.CR || '', discardedAt: disc, firstStart: starts[0] || '',
    // Signing date = brand created_at. Subscription start_dates were BACKFILLED:
    // no subscription row is older than 2026-03, the 513 rows created in July
    // 2026 carry start dates from 2025-10-31 on (the then-current billing
    // period), while brand rows go back to 2022. So the "earlier of created_at
    // and first start_date" rule reduces to created_at, and is not used.
    signDate: r.CR || '',
    state, active: state === 'active' || state === 'paused' || state === 'starting',
    sub: sub ? { id: sub.id, status: sub.status, startDate: sub.startDate, periodEnd: sub.periodEnd, updatedAt: sub.updatedAt,
      createdAt: sub.createdAt, planName: sub.planName, planKind: sub.planKind, pilotPlan: isPilotSub } : null,
    subCount: subs.length, monthly: pr.monthly, priceNote: pr.note,
    // Ever live = some non-pilot row that billed (active / paused / future /
    // expired / canceled). A brand whose rows are only failed or pending never
    // was a paying brand, so its end is not a churn.
    everLive: nonPilot.some(s => ['active', 'paused', 'future', 'expired', 'canceled'].includes(s.status)),
    lastSubCreated: subs.length ? subs[subs.length - 1].createdAt : '',
    // Every non-pilot subscription row, oldest first: start date, status, and
    // whether a backfill created it (bf). The page reads restarts from this.
    subHist: nonPilot.map(s => ({ start: s.startDate, created: s.createdAt, status: s.status, bf: !!BDAPP_BACKFILL_DAYS[s.createdAt] })),
    pilot: pil ? { status: pil.status, depositPaidAt: pil.depositPaidAt, depositTotal: pil.depositTotal != null ? pil.depositTotal / 100 : null,
      postPrice: post.price, postSrc: post.src, current: BDAPP_PILOT_CURRENT.includes(pil.status) } : null,
    // Any pilot of this brand whose fee was PAID and that has NOT rolled over
    // (deposit_paid, collecting_data, live, opted_out, or canceled after paying).
    // A rolled-over pilot is a paying customer, so its brand goes back to the
    // main book (Alex, 2026-11-11). Section 02's pilot toggle reads this.
    pilotPaid: pilots.some(p => !!p.depositPaidAt && p.status !== 'rolled_over'),
    // Web traffic tier billed at signing: the earliest subscription that has one
    // (subs are oldest first). '' when none does.
    webTier: (subs.find(x => x.webTier) || {}).webTier || '',
    // Every Recurly subscription id the brand's app rows carry (fetchBdApp
    // replaces this with the brand's Recurly MRR when Recurly is connected).
    recurlySubIds: subs.map(x => x.extSubId).filter(Boolean),
    // Recurly account id (health_brands.external_account_id), for the pilot
    // brands' add-on charges; stripped before the payload goes out.
    recurlyAccount: r.RA ? String(r.RA) : '',
    pilotPlan: bdAppPilotPlan(subs, pilots),
    // An app sign-up waiting to activate (app-only, not a pilot): the Brand MRR
    // report's "Onboarding" status. The page's status pie reads it.
    // Every pilot whose fee was paid: from the deposit to its end (rollover,
    // opt-out, cancel; '' = running) at its post-pilot price (override, else
    // the price list). Section 02's pilot layer (Alex, 2026-11-16).
    pilotHist: pilots.filter(p => p.depositPaidAt).map(p => ({ from: p.depositPaidAt, to: p.endedAt || '',
      price: Math.round(((p.override != null ? p.override : p.listPrice) || 0)) / 100, status: p.status })),
    onboarding: subs.some(x => x.status === 'pending_activation' && !x.extSubId && x.planKind !== 'pilot'),
    // Its "Expected MRR once billing starts", the report's way: each such
    // subscription's display price; a custom plan's is a term total, divided
    // by the term its name declares. Future MRR adds it (Alex, 2026-11-16).
    // When it signed up (its earliest such app row, Eastern day): section 02's
    // Onboarding layer runs from here.
    onboardingFrom: (subs.filter(x => x.status === 'pending_activation' && !x.extSubId && x.planKind !== 'pilot').map(x => x.createdAt).filter(Boolean).sort()[0]) || '',
    onboardingExpected: Math.round(subs.filter(x => x.status === 'pending_activation' && !x.extSubId && x.planKind !== 'pilot')
      .reduce((t, x) => t + ((x.disp || 0) / 100) / (x.planKind === 'custom' ? bdAppTermMonths(x.planName) : 1), 0) * 100) / 100,
    lastReviewAt: r.LR || '', reviews45: Number(r.R45) || 0,
    endDate, endSrc, endOnBulkDay,
  };
}
// `assoc` = [{HC, DEALS:'id,id'}]: each brand gets the deal ids associated
// with its HubSpot company (hsDeals), for the page's join.
function bdAppBuild(rows, today, assoc) {
  const byHc = {};
  for (const a of assoc || []) if (a.HC) byHc[String(a.HC)] = String(a.DEALS || '').split(',').filter(Boolean);
  return (rows || []).map(r => Object.assign(bdAppBrand(r, today), { hsDeals: (r.HC && byHc[String(r.HC)]) || [] }));
}
// ── BD Tracker: pilot stats, matching the app's Grafana "Pilot Brands" board ──
// Alex, 2026-11-11: the pilot row must equal the app's own Grafana dashboard
// (uid pilot-brands-production). That board reads the Postgres view
// pilot_progress and leaves out brands whose name matches ~* '(demo|test)'.
// Definitions, kept identical on both paths below:
//  * Pilot Brands     = pilot_status IN (deposit_paid, collecting_data, live),
//                       split as Grafana does: "Waiting to start" (deposit_paid
//                       + collecting_data) and "Pilot Live" (live).
//  * Initiation Fees  = SUM(pilot_fee_total - refunded) over pilots whose fee was
//                       paid, ALL statuses (Grafana's "Pilot fees (net)"). A NULL
//                       refund reads as 0 (Grafana's panel would drop that fee;
//                       none is NULL today, so the totals agree).
//  * Awaiting Deposit = pilot_status 'awaiting_submit'.
//  * Post-Pilot MRR   = over the counted pilots: the rollover price, else a
//                       REPEATING next-price override, else the deposit month's
//                       default (bdAppPilotPost's rule; a 0 counts as unset).
// Source: LIVE through Grafana's query API when the GRAFANA_TOKEN secret is set
// (a service-account token; optional, never logged or returned), else the
// Metabase/Snowflake copy of the same view (MARTS.FCT_PILOT_PROGRESS + STG_PILOTS),
// which is last night's. A Grafana failure falls back to Metabase. The payload
// says which ('live' / 'nightly') and the page prints it on the cards.
const GRAFANA_URL = 'https://grafana.app.thefrontrowhealth.com';
const GRAFANA_APP_DS = 'ed1e5e96-111d-4ed9-878b-c4a9be763751';   // the app's production Postgres
const BD_PILOT_CURRENT_SQL = `'deposit_paid','collecting_data','live'`;
const BD_PILOT_SQL_PG = `SELECT
  count(*) FILTER (WHERE v.pilot_status = 'deposit_paid') AS deposit_paid,
  count(*) FILTER (WHERE v.pilot_status = 'collecting_data') AS collecting_data,
  count(*) FILTER (WHERE v.pilot_status = 'live') AS live,
  count(*) FILTER (WHERE v.pilot_status = 'awaiting_submit') AS awaiting,
  COALESCE(sum(v.pilot_fee_total_in_cents - COALESCE(v.refunded_in_cents, 0)) FILTER (WHERE v.pilot_fee_paid_at IS NOT NULL), 0) AS net_fee_cents,
  COALESCE(sum(COALESCE(NULLIF(p.rollover_price_in_cents, 0),
    CASE WHEN p.next_price_override_repeats THEN NULLIF(p.next_price_override_in_cents, 0) END,
    NULLIF(p.deposit_month_default_in_cents, 0), 0)) FILTER (WHERE v.pilot_status IN (${BD_PILOT_CURRENT_SQL})), 0) AS post_cents
FROM pilot_progress v LEFT JOIN pilots p ON p.id = v.pilot_id
WHERE v.brand_name !~* '(demo|test)'`;
const BD_PILOT_SQL_SF = `SELECT
  COUNT_IF(v.PILOT_STATUS = 'deposit_paid') AS DEPOSIT_PAID,
  COUNT_IF(v.PILOT_STATUS = 'collecting_data') AS COLLECTING_DATA,
  COUNT_IF(v.PILOT_STATUS = 'live') AS LIVE,
  COUNT_IF(v.PILOT_STATUS = 'awaiting_submit') AS AWAITING,
  COALESCE(SUM(IFF(v.PILOT_FEE_PAID_AT IS NOT NULL, v.PILOT_FEE_TOTAL_IN_CENTS - COALESCE(v.REFUNDED_IN_CENTS, 0), NULL)), 0) AS NET_FEE_CENTS,
  COALESCE(SUM(IFF(v.PILOT_STATUS IN (${BD_PILOT_CURRENT_SQL}),
    COALESCE(NULLIF(p.ROLLOVER_PRICE_IN_CENTS, 0), IFF(p.NEXT_PRICE_OVERRIDE_REPEATS, NULLIF(p.NEXT_PRICE_OVERRIDE_IN_CENTS, 0), NULL),
      NULLIF(p.DEPOSIT_MONTH_DEFAULT_IN_CENTS, 0), 0), NULL)), 0) AS POST_CENTS
FROM MARTS.FCT_PILOT_PROGRESS v LEFT JOIN STAGING.STG_PILOTS p ON p.ID = v.PILOT_ID
WHERE NOT REGEXP_LIKE(v.BRAND_NAME, '.*(demo|test).*', 'is')`;
// One aggregate row (any key case) → the stats the page reads.
function bdPilotStatsOf(row, source) {
  const r = {}; for (const k of Object.keys(row || {})) r[k.toLowerCase()] = row[k];
  const n = (k) => { const v = Number(r[k]); if (!isFinite(v)) throw new Error('pilot stats: no ' + k); return v; };
  const dp = n('deposit_paid'), cd = n('collecting_data'), lv = n('live');
  return { source, deposit_paid: dp, collecting_data: cd, live: lv, waiting: dp + cd, n: dp + cd + lv,
    awaiting: n('awaiting'), netFees: n('net_fee_cents') / 100, post: n('post_cents') / 100, asOf: new Date().toISOString() };
}
// Grafana /api/ds/query → frames[0] as row objects (schema.fields + columnar data.values).
function grafanaFrameRows(j) {
  const res = j && j.results && j.results.A;
  if (!res) throw new Error('Grafana: no result A');
  if (res.error) throw new Error('Grafana query error: ' + String(res.error).slice(0, 200));
  const fr = (res.frames || [])[0];
  const fields = ((fr && fr.schema && fr.schema.fields) || []).map(f => f.name);
  const vals = (fr && fr.data && fr.data.values) || [];
  if (!fields.length) throw new Error('Grafana: empty frame');
  const len = Math.max(0, ...vals.map(c => (c || []).length));
  const out = [];
  for (let i = 0; i < len; i++) { const o = {}; fields.forEach((f, c) => { o[f] = (vals[c] || [])[i]; }); out.push(o); }
  return out;
}
async function grafanaQuery(env, rawSql) {
  SUBREQ.n++;
  const r = await fetch(GRAFANA_URL + '/api/ds/query', {
    method: 'POST',
    headers: { 'Authorization': 'Bearer ' + env.GRAFANA_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify({ queries: [{ refId: 'A', datasource: { uid: GRAFANA_APP_DS }, rawSql, format: 'table' }], from: 'now-1h', to: 'now' }),
  });
  // The status only: a body could echo the request, and the token must never leave.
  if (!r.ok) { azDrain(r); throw new Error('Grafana /api/ds/query ' + r.status); }
  return grafanaFrameRows(await r.json());
}
async function fetchBdPilotStats(env) {
  let liveError = '';
  if (env && env.GRAFANA_TOKEN) {
    try {
      const rows = await grafanaQuery(env, BD_PILOT_SQL_PG);
      return bdPilotStatsOf(rows[0], 'live');
    } catch (e) {
      liveError = String((e && e.message) || e).split(env.GRAFANA_TOKEN).join('[token]').slice(0, 200);
      console.error('BD pilot stats: Grafana failed, using the nightly copy:', liveError);
    }
  }
  const rows = await mbQuery(env, BD_PILOT_SQL_SF);
  const s = bdPilotStatsOf(rows[0], 'nightly');
  if (liveError) s.liveError = liveError;
  return s;
}
// Company -> deal ids, LIVE from HubSpot (2026-11-13), for every HubSpot
// company an app brand points at: the same rows bdAppAssocSql reads from the
// warehouse's nightly copy, so a deal re-pointed in HubSpot joins its brand on
// the next load. 500 companies per batch-read call. Throws on any refusal so
// the caller can fall back to the nightly copy rather than a partial set.
async function fetchBdAppAssocLive(env, companyIds) {
  const token = env && env.HUBSPOT_TOKEN;
  if (!token) throw new Error('no HubSpot token');
  const ids0 = Array.from(new Set(companyIds.filter(Boolean).map(String)));
  // MERGED companies (2026-11-13): a brand can point at a company id HubSpot has
  // since merged into another record (URO -> "O Positiv", merged 2026-11-12).
  // The old id still opens the merged record, but holds no associations, so
  // the brand read as having no deal. Resolve every id to the record it now
  // lives on first (a batch read by an old id returns the surviving record,
  // whose hs_merged_object_ids lists the ids folded into it), read the deals
  // of the CANONICAL ids, and key them back to the id each brand stores.
  const canon = {};
  for (let i = 0; i < ids0.length; i += 100) {
    const batch = ids0.slice(i, i + 100);
    SUBREQ.n++; SUBREQ.hubspot++;
    const r = await fetch('https://api.hubapi.com/crm/v3/objects/companies/batch/read', {
      method: 'POST', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ properties: ['hs_merged_object_ids'], inputs: batch.map(id => ({ id })) }),
    });
    // 207 = some ids not found (deleted): the rest still came back.
    if (!r.ok && r.status !== 207) { azDrain(r); throw new Error('company batch read ' + r.status); }
    const j = await r.json();
    for (const c of (j.results || [])) {
      const cur = String(c.id);
      canon[cur] = cur;
      String((c.properties || {}).hs_merged_object_ids || '').split(';').map(x => x.trim()).filter(Boolean).forEach(old => { canon[old] = cur; });
    }
  }
  const ids = Array.from(new Set(ids0.map(id => canon[id] || id)));
  const out = {};
  const batches = [];
  for (let i = 0; i < ids.length; i += 500) batches.push(ids.slice(i, i + 500));
  await Promise.all(batches.map(async (batch) => {
    for (let attempt = 0; attempt < 3; attempt++) {
      SUBREQ.n++; SUBREQ.hubspot++;
      const r = await fetch('https://api.hubapi.com/crm/v4/associations/companies/deals/batch/read', {
        method: 'POST', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ inputs: batch.map(id => ({ id })) }),
      });
      if (r.status === 429) { await sleep(1000 * (attempt + 1)); continue; }
      if (!r.ok) { azDrain(r); throw new Error('company-deal associations ' + r.status); }
      const j = await r.json();
      for (const x of (j.results || [])) {
        const hc = x.from && String(x.from.id); if (!hc) continue;
        out[hc] = (x.to || []).map(t => String(t.toObjectId != null ? t.toObjectId : t.id)).filter(Boolean);
      }
      return;
    }
    throw new Error('company-deal associations rate-limited');
  }));
  // Keyed by the id each BRAND stores (old or current), so bdAppBuild's lookup
  // by b.hubspotCompanyId finds the deals of the record it was merged into.
  const merged = ids0.filter(id => canon[id] && canon[id] !== id).length;
  if (merged) console.log(`BD app associations: ${merged} brand company ids point at merged HubSpot records — read via the surviving record`);
  return ids0.filter(id => out[canon[id] || id]).map(id => ({ HC: id, DEALS: out[canon[id] || id].join(','), CANON: canon[id] || id }));
}
// ═════ RECURLY (billing) ═════
// Read-only: the worker only ever GETs from Recurly (API v2021-02-25). The key
// is the secret RECURLY_API_KEY, sent as the Basic-auth username with an empty
// password; it never appears in a log line, an error or a payload.
// US sites answer on v3.recurly.com, EU-hosted ones on v3.eu.recurly.com: the
// first list call tries US, then EU on a 401/403/404.
const RECURLY_HOSTS = ['https://v3.recurly.com', 'https://v3.eu.recurly.com'];
const RECURLY_ACCEPT = 'application/vnd.recurly.v2021-02-25+json';
const RECURLY_MAX_PAGES = 60;          // 200 per page: 12,000 subscriptions
const RECURLY_KV = 'bd_recurly_v1';   // last good read, served when Recurly fails
const RECURLY_DAYS_PER_MONTH = 30.4375;
const _rcScrub = (env, m) => String(m || '').split((env && env.RECURLY_API_KEY) || '\u0000').join('[key]').slice(0, 200);
async function recurlyGet(env, host, pathOrUrl) {
  const url = /^https?:/.test(pathOrUrl) ? pathOrUrl : host + pathOrUrl;
  // Only follow `next` links on the host we started on.
  if (url.indexOf(host + '/') !== 0) throw new Error('Recurly link left ' + host);
  for (let attempt = 0; attempt < 3; attempt++) {
    SUBREQ.n++;
    const r = await fetch(url, { method: 'GET', headers: {
      Authorization: 'Basic ' + btoa(env.RECURLY_API_KEY + ':'), Accept: RECURLY_ACCEPT } });
    if (r.status === 429 && attempt < 2) { azDrain(r); await sleep(1500 * (attempt + 1)); continue; }
    if (!r.ok) {
      azDrain(r);
      const e = new Error('Recurly ' + url.slice(host.length).split('?')[0] + ' ' + r.status);
      e.status = r.status; throw e;
    }
    return r.json();
  }
  throw new Error('Recurly rate limit');
}
// Every page of a list endpoint (cursor pagination: follow `next` until
// has_more is false). Pages are sequential by design: each cursor comes from
// the page before it.
async function recurlyList(env, host, path, maxPages) {
  const out = [];
  let next = path, pages = 0;
  while (next && pages < (maxPages || RECURLY_MAX_PAGES)) {
    const j = await recurlyGet(env, host, next);
    pages++;
    (j && Array.isArray(j.data) ? j.data : []).forEach(x => out.push(x));
    next = j && j.has_more && j.next ? j.next : null;
  }
  if (next) throw new Error('Recurly ' + path.split('?')[0] + ': more than ' + pages + ' pages');
  return out;
}
const _rcMoney = (v) => { const n = Number(v); return isFinite(n) ? n : 0; };
const _rcDays = (a, b) => { const x = Date.parse(a), y = Date.parse(b); return isFinite(x) && isFinite(y) && y > x ? (y - x) / 86400000 : null; };
// A plan's billing interval in months (Recurly units are months or days).
function recurlyPlanMonths(plan) {
  if (!plan) return 1;
  const n = Number(plan.interval_length) || 1;
  return plan.interval_unit === 'days' ? n / RECURLY_DAYS_PER_MONTH : n;
}
// One subscription → its MRR = Recurly plan $/mo + Recurly web traffic $/mo
// (Alex, 2026-11-16). ClinicianAI and every other add-on or one-off charge is
// NOT MRR.
// Basis, best first:
//  'invoice'  the subscription's latest invoice: its plan line, plus its web
//             traffic (the 'web-traffic' usage add-on, billed a month in
//             arrears; in a brand's first paid month a one-off "Web Traffic
//             Plan – first month (…)" charge instead), after coupon
//             discounts, before tax, each line divided by the months its
//             service period covers.
//  'price'    no usable invoice: the plan's list price per month (no
//             traffic, no coupons).
// Trials, paused, future, expired and failed subscriptions bill nothing: MRR
// 0, with the basis naming the state. A canceled subscription still bills
// until its period ends, so it counts, flagged 'canceled'.
const RECURLY_TRAFFIC_ADDON = 'web-traffic';
const _rcIsTraffic = (l) => (l.origin === 'usage_add_on' || l.origin === 'add_on') ? l.add_on_code === RECURLY_TRAFFIC_ADDON
  : (l.origin === 'debit' && /^\s*web traffic/i.test(String(l.description || '')));
// When a subscription billed: from its first bill (a trial's end, else its
// activation) to its end (expires_at), and the day it paused if it is paused.
// Eastern days; '' when unknown. A future subscription has not billed yet.
function recurlySubWindow(sub) {
  const day = (v) => (v ? etDayKeyOf(v) : '') || '';
  const st = sub.state || '';
  // liveFrom: when it joined the live book (activation; a subscription that
  // starts later, its creation), the same book section 01 counts.
  // A future subscription's activated_at is its (future) START date, so it
  // joins from its creation: section 01 counts it as starting today.
  return { liveFrom: day(st === 'future' ? (sub.created_at || sub.activated_at) : (sub.activated_at || sub.created_at)), billFrom: st === 'future' ? '' : day(sub.trial_ends_at || sub.activated_at),
    billTo: ['expired', 'failed', 'canceled'].includes(st) ? day(sub.expires_at) : '',
    pausedAt: st === 'paused' ? day(sub.paused_at) : '',
    // Recurly's own pause fields (Alex, 2026-11-24: the Billing tab shows them).
    resumeAt: day(sub.resume_at), pauseCycles: sub.remaining_pause_cycles == null ? null : Number(sub.remaining_pause_cycles) };
}
function recurlySubMrr(sub, plan, inv, nowIso) {
  const months = recurlyPlanMonths(plan);
  const planAmt = _rcMoney(sub.unit_amount) * (sub.quantity == null ? 1 : Number(sub.quantity) || 0);
  const price = Math.round(planAmt / months * 100) / 100;
  const st = sub.state || '';
  const base = { id: sub.id, state: st, price, months: Math.round(months * 100) / 100 };
  // When a subscription that is not billing yet starts (or resumes) billing,
  // Eastern day: a trial's end, a future subscription's start, a pause's resume.
  const day = (v) => (v ? etDayKeyOf(v) : '');
  if (st === 'future') return Object.assign(base, { mrr: 0, basis: 'future', starts: day(sub.current_period_started_at || sub.activated_at || sub.created_at) });
  if (st === 'paused') return Object.assign(base, { mrr: 0, basis: 'paused', starts: day(sub.resume_at || sub.current_period_ends_at) });
  if (st !== 'active' && st !== 'canceled') return Object.assign(base, { mrr: 0, basis: st || 'unknown' });
  if (sub.trial_ends_at && Date.parse(sub.trial_ends_at) > Date.parse(nowIso)) return Object.assign(base, { mrr: 0, basis: 'trial', starts: day(sub.trial_ends_at) });
  const solo = !!inv && (!Array.isArray(inv.subscription_ids) || inv.subscription_ids.length <= 1);
  const lines = inv && Array.isArray(inv.line_items) ? inv.line_items.filter(l => l && l.type === 'charge'
    && (l.subscription_id === sub.id || (!l.subscription_id && solo))
    && ((l.origin === 'plan' && l.subscription_id === sub.id) || _rcIsTraffic(l))) : [];
  const can = st === 'canceled' ? ' · canceled' : '';
  if (lines.length) {
    let planMo = 0, traffic = 0, planBilled = false;
    lines.forEach(l => {
      const days = _rcDays(l.start_date, l.end_date);
      const m = days ? Math.max(1, Math.round(days / RECURLY_DAYS_PER_MONTH)) : (l.origin === 'plan' ? Math.max(1, Math.round(months)) : 1);
      const v = (_rcMoney(l.subtotal) - _rcMoney(l.discount)) / m;
      if (l.origin === 'plan') { planMo += v; planBilled = true; } else traffic += v;
    });
    // A traffic-only invoice (a usage bill on its own): the plan part comes
    // from the plan's list price.
    if (!planBilled) planMo = price;
    planMo = Math.round(planMo * 100) / 100; traffic = Math.round(traffic * 100) / 100;
    return Object.assign(base, { mrr: Math.round((planMo + traffic) * 100) / 100, planMo, traffic,
      basis: (planBilled ? 'invoice' : 'invoice+price') + can, invoice: inv.number || inv.id || '' });
  }
  return Object.assign(base, { mrr: price, planMo: price, traffic: 0, basis: 'price' + can });
}
// Every Recurly subscription with its monthly MRR, plus what the page needs
// to say where the numbers came from. ~15 sequential subscription pages, the
// plan list, and one invoice page per 200 billing subscriptions.
async function fetchRecurlyBook(env) {
  const nowIso = new Date().toISOString();
  let host = null, subs = null, firstErr = null;
  for (const h of RECURLY_HOSTS) {
    try { subs = await recurlyList(env, h, '/subscriptions?limit=200&sort=created_at&order=asc'); host = h; break; }
    catch (e) { firstErr = firstErr || e; if (![401, 403, 404].includes(e.status)) throw e; }
  }
  if (!host) throw firstErr || new Error('Recurly unreachable');
  const plans = await recurlyList(env, host, '/plans?limit=200&sort=created_at&order=asc');
  const planById = {};
  plans.forEach(p => { planById[p.id] = p; });
  // The latest invoice of every subscription that bills now, 200 ids a call.
  const invIds = [...new Set(subs.filter(s => (s.state === 'active' || s.state === 'canceled') && s.active_invoice_id)
    .map(s => s.active_invoice_id))];
  const invById = {};
  let invFailed = 0;
  for (let i = 0; i < invIds.length; i += 800) {
    await Promise.all([0, 200, 400, 600].map(async off => {
      const ids = invIds.slice(i + off, i + off + 200);
      if (!ids.length) return;
      try {
        const j = await recurlyGet(env, host, '/invoices?ids=' + ids.map(encodeURIComponent).join(','));
        (j && j.data || []).forEach(v => { invById[v.id] = v; });
      } catch (e) { invFailed += ids.length; console.error('Recurly invoices page failed:', _rcScrub(env, e.message)); }
    }));
  }
  const out = {}, uuids = {};
  const basis = {}, addOnTypes = {}, lineOrigins = {};
  subs.forEach(s => {
    const plan = s.plan ? planById[s.plan.id] : null;
    const inv = s.active_invoice_id ? invById[s.active_invoice_id] : null;
 const m = Object.assign(recurlySubMrr(s, plan, inv, nowIso), recurlySubWindow(s));
    m.plan = (s.plan && (s.plan.name || s.plan.code)) || '';
    // The account's company name only (a brand name); never a person's name or email.
    m.account = (s.account && (s.account.company || s.account.code)) || '';
    m.accountCode = (s.account && s.account.code) || '';
    out[s.id] = m;
    // The app stores Recurly's 12-character id, and on the odd row the
    // 32-character uuid: both find the subscription.
    if (s.uuid) uuids[s.uuid] = s.id;
    const bk = m.basis.split(' · ')[0];
    basis[bk] = (basis[bk] || 0) + 1;
    (s.add_ons || []).forEach(a => { const ao = a.add_on || {}, k = (ao.code || '?');
      const t = addOnTypes[k] || (addOnTypes[k] = { type: ao.add_on_type || '', usage: ao.usage_type || '', n: 0 }); t.n++; });
    if (inv && (s.state === 'active' || s.state === 'canceled'))
      (inv.line_items || []).filter(l => l.subscription_id === s.id).forEach(l => {
        const k = (l.type || '') + ':' + (l.origin || ''); lineOrigins[k] = (lineOrigins[k] || 0) + 1; });
  });
  const states = {};
  subs.forEach(s => { states[s.state] = (states[s.state] || 0) + 1; });
  return { subs: out, uuids, host, meta: { asOf: nowIso, region: host.indexOf('.eu.') > 0 ? 'EU' : 'US', subscriptions: subs.length, plans: plans.length,
    invoices: Object.keys(invById).length, invoicesFailed: invFailed, states, basis, addOnTypes, lineOrigins } };
}
// Recurly MRR onto each app brand, joined by the Recurly subscription ids the
// brand's app rows carry. A brand with ids none of which Recurly knows gets
// recurly.missing; a brand with no ids gets no recurly field at all. Billing
// subscriptions no app brand points at are summed into meta.unmatched.
const RECURLY_IDLE_ORDER = ['trial', 'future', 'paused', 'failed', 'expired'];
const RECURLY_WILL_BILL = ['trial', 'future', 'paused'];
function recurlyAttach(brands, book) {
  const used = {};
  brands.forEach(b => {
    const ids = b.recurlySubIds || [];
    delete b.recurlySubIds;
    if (!ids.length) return;
    const found = [...new Set(ids.map(id => book.subs[id] || book.subs[(book.uuids || {})[id]]).filter(Boolean))];
    found.forEach(m => { used[m.id] = true; });
    if (!found.length) { b.recurly = { mrr: null, missing: ids.length }; return; }
    const mrr = Math.round(found.reduce((s, m) => s + m.mrr, 0) * 100) / 100;
    // Billing = priced from an invoice or list price; a trial is state 'active' but bills nothing.
    const billing = found.filter(m => /^(invoice|price)/.test(m.basis));
    b.recurly = { mrr, n: found.length,
      // Nothing billing: the one state that says most about what is next
      // (an ended subscription beside one starting later reads "starts later").
      basis: billing.length ? [...new Set(billing.map(m => m.basis))].join(', ')
        : (RECURLY_IDLE_ORDER.find(k => found.some(m => m.basis === k)) || found[0].basis),
      planMo: Math.round(billing.reduce((t, m) => t + (m.planMo || 0), 0) * 100) / 100,
      traffic: Math.round(billing.reduce((t, m) => t + (m.traffic || 0), 0) * 100) / 100,
      // Not billing: the subscriptions that will bill, their list price per
      // month and the earliest day one starts or resumes (R6, section 01).
      idlePrice: billing.length ? null : Math.round(found.filter(m => RECURLY_WILL_BILL.includes(m.basis)).reduce((t, m) => t + (m.price || 0), 0) * 100) / 100,
      starts: billing.length ? '' : (found.map(m => RECURLY_WILL_BILL.includes(m.basis) && m.starts).filter(Boolean).sort()[0] || ''),
      subs: found.map(m => ({ id: m.id, state: m.state, mrr: m.mrr, basis: m.basis, plan: m.plan, price: m.price, planMo: m.planMo, traffic: m.traffic, starts: m.starts,
        liveFrom: m.liveFrom, billFrom: m.billFrom, billTo: m.billTo, pausedAt: m.pausedAt, resumeAt: m.resumeAt, pauseCycles: m.pauseCycles })) };
  });
  const un = Object.values(book.subs).filter(m => !used[m.id] && m.mrr > 0);
  return { count: un.length, mrr: Math.round(un.reduce((s, m) => s + m.mrr, 0) * 100) / 100,
    top: un.sort((a, b) => b.mrr - a.mrr).slice(0, 25).map(m => ({ id: m.id, account: m.account, accountCode: m.accountCode, mrr: m.mrr, plan: m.plan, basis: m.basis })) };
}
// Net add-on revenue from one Recurly account's line items, the Brand MRR
// report's way: every invoiced charge that is not the plan or web traffic
// (pilot initiation fee, clinician reviews, clinician analyses, ClinicianAI,
// other one-time charges), after discounts, before tax, less the REFUNDS of
// those charges. A credit line counts as a refund only when Recurly marks it
// one (refund: true, or it points back at the refunded line's invoice) and it
// is not the credit being applied or carried forward: DTC Brands US LLC's one
// $3,299 refund (app pilot_refunds, 2026-11-05) read -$6,598 when every credit
// line counted. Refunds never exceed the charges they refund. General account
// credits (origin credit / carryforward / prepayment) and pending (not yet
// invoiced) lines are left out. Write-offs are not netted (the report had
// none on pilot brands).
const RECURLY_CREDIT_SKIP = ['applied_credit', 'carryforward'];
function recurlyAddOnNet(lines) {
  const out = { net: 0, pilotFee: 0, reviews: 0, analyses: 0, clinicianAi: 0, other: 0, refunds: 0 };
  const seen = {};
  (lines || []).forEach(l => {
    if (!l || l.state === 'pending') return;
    if (l.id) { if (seen[l.id]) return; seen[l.id] = true; }
    if (['plan', 'plan_trial', 'usage_add_on_trial', 'add_on_trial'].includes(l.origin) || _rcIsTraffic(l)) return;
    if (l.type === 'credit') {
      if (['credit', 'carryforward', 'prepayment'].includes(l.origin)) return;
      if (RECURLY_CREDIT_SKIP.includes(l.legacy_category)) return;
      if (!(l.refund === true || l.original_line_item_invoice_id)) return;
      out.refunds += _rcMoney(l.subtotal) - _rcMoney(l.discount); return;
    }
    if (l.type !== 'charge') return;
    const v = _rcMoney(l.subtotal) - _rcMoney(l.discount), d = String(l.description || '');
    const k = /pilot initiation fee/i.test(d) ? 'pilotFee' : /clinician\s*analys/i.test(d) ? 'analyses'
      : /clinician\s*reviews?/i.test(d) ? 'reviews' : (/clinician-ai/.test(l.add_on_code || '') || /clinicianai/i.test(d)) ? 'clinicianAi' : 'other';
    out[k] += v; out.net += v;
  });
  const charged = out.net;
  out.refunds = Math.max(out.refunds, -Math.max(0, charged));
  out.net = charged + out.refunds;
  Object.keys(out).forEach(k => { out[k] = Math.round(out[k] * 100) / 100; });
  return out;
}
// Every line item of the given Recurly accounts, 8 accounts at a time.
async function recurlyAccountLines(env, host, accountIds) {
  const res = {}, failed = [];
  let i = 0;
  const worker = async () => {
    while (i < accountIds.length) {
      const id = accountIds[i++];
      try { res[id] = await recurlyList(env, host, '/accounts/' + encodeURIComponent(id) + '/line_items?limit=200&sort=created_at&order=asc', 20); }
      catch (e) { failed.push(id); console.error('Recurly account lines failed:', _rcScrub(env, e.message)); }
    }
  };
  await Promise.all(Array.from({ length: Math.min(8, accountIds.length) }, worker));
  return { res, failed };
}
// The pilot row's two Recurly-backed figures: brands whose Plan status is a
// pilot (app pilot, and no billing / trial / starting / paused Recurly
// subscription, which would make Recurly's status the plan status) → their
// Expected MRR and their Net add-on revenue.
async function bdPilotPlanStats(env, brands, rc) {
  const live = ['active', 'canceled', 'future', 'paused'];
  const pop = brands.filter(b => b.pilotPlan && !b.discardedAt
    && !(b.recurly && (b.recurly.subs || []).some(m => live.includes(m.state))));
  const byStatus = {};
  pop.forEach(b => { const x = byStatus[b.pilotPlan.status] || (byStatus[b.pilotPlan.status] = { n: 0, expected: 0, expectedN: 0, net: 0 });
    x.n++; if (b.pilotPlan.expected != null) { x.expected += b.pilotPlan.expected; x.expectedN++; } });
  // Post-Pilot MRR leaves out pilots whose fee is not paid yet (Alex,
  // 2026-11-16); byStatus still shows their Expected MRR, for reference.
  const paid = pop.filter(b => b.pilotPlan.expected != null && b.pilotPlan.status !== BDAPP_PILOT_PLAN_LABEL.awaiting_submit);
  const out = { brands: pop.length, expected: Math.round(paid.reduce((t, b) => t + b.pilotPlan.expected, 0) * 100) / 100,
    expectedBrands: paid.length, byStatus, net: null };
  if (!rc || !rc.host) { out.netError = (rc && rc.error) || 'Recurly unavailable'; return out; }
  const accts = [...new Set(pop.map(b => b.recurlyAccount).filter(Boolean))];
  const { res, failed } = await recurlyAccountLines(env, rc.host, accts);
  const parts = { pilotFee: 0, reviews: 0, analyses: 0, clinicianAi: 0, other: 0, refunds: 0 };
  let net = 0;
  pop.forEach(b => {
    const a = b.recurlyAccount && res[b.recurlyAccount] ? recurlyAddOnNet(res[b.recurlyAccount]) : null;
    if (!a) return;
    b.pilotPlan.net = a.net; net += a.net; byStatus[b.pilotPlan.status].net += a.net;
    Object.keys(parts).forEach(k => { parts[k] += a[k]; });
  });
  Object.values(byStatus).forEach(x => { x.net = Math.round(x.net * 100) / 100; x.expected = Math.round(x.expected * 100) / 100; });
  Object.keys(parts).forEach(k => { parts[k] = Math.round(parts[k] * 100) / 100; });
  Object.assign(out, { net: Math.round(net * 100) / 100, netParts: parts, accounts: accts.length, accountsFailed: failed.length,
    noAccount: pop.filter(b => !b.recurlyAccount).length });
  return out;
}
// Live Recurly read; on failure the last good read from KV, flagged stale.
// Never throws: the brand book must load without Recurly.
async function fetchRecurlyLive(env) {
  if (!env || !env.RECURLY_API_KEY) return { error: 'not connected' };
  try {
    const book = await fetchRecurlyBook(env);
    if (env.CONTENT_STORE) { try { kvOp(); await env.CONTENT_STORE.put(RECURLY_KV, JSON.stringify(book), { expirationTtl: 7 * 86400 }); } catch (_) { /* best effort */ } }
    return book;
  } catch (e) {
    const msg = _rcScrub(env, (e && e.message) || e);
    console.error('Recurly read failed:', msg);
    if (env.CONTENT_STORE) {
      try { kvOp(); const raw = await env.CONTENT_STORE.get(RECURLY_KV);
        if (raw) { const book = JSON.parse(raw); book.meta.stale = true; book.meta.error = msg; return book; } } catch (_) { /* fall through */ }
    }
    return { error: msg };
  }
}

// One-off look at how this Recurly site is set up, before more is built on it
// (POST /api/recurly-check). Summary counts only: no person's name or email,
// no card data. Answers: do account codes equal app brand ids; which add-ons
// and charge codes exist (is web traffic an add-on, and usage or fixed); are
// pilot fees charged here (one-time charges of the last 90 days by
// description); which plans exist; do invoices carry their line items.
// With {brandId}: that one brand's Recurly account line items instead
// (amounts, types, origins, states, refund links; descriptions cut short; no
// person data), to check how a figure such as net add-on revenue adds up.
async function recurlyBrandLines(env, brandId) {
  const id = Number(brandId);
  if (!Number.isInteger(id) || id <= 0) return { ok: false, error: 'brandId must be a positive integer' };
  if (!env.GRAFANA_TOKEN) return { ok: false, error: 'needs the live app database (GRAFANA_TOKEN)' };
  const rows = await grafanaQuery(env, 'SELECT external_account_id "RA" FROM health_brands WHERE id = ' + id);
  const acct = rows[0] && rows[0].RA;
  if (!acct) return { ok: false, error: 'brand ' + id + ' has no Recurly account id' };
  const host = RECURLY_HOSTS[0];
  const lines = await recurlyList(env, host, '/accounts/' + encodeURIComponent(acct) + '/line_items?limit=200&sort=created_at&order=asc', 20);
  return { ok: true, brandId: id, lines: lines.length, keys: lines[0] ? Object.keys(lines[0]).sort() : [],
    items: lines.map(l => ({ id: l.id, type: l.type, origin: l.origin, state: l.state, refund: l.refund, refunded_quantity: l.refunded_quantity,
      legacy_category: l.legacy_category, credit_reason_code: l.credit_reason_code, original_line_item_invoice_id: l.original_line_item_invoice_id,
      previous_line_item_id: l.previous_line_item_id, invoice_id: l.invoice_id, invoice_number: l.invoice_number, subscription_id: l.subscription_id,
      add_on_code: l.add_on_code, quantity: l.quantity, unit_amount: l.unit_amount, subtotal: l.subtotal, discount: l.discount, amount: l.amount,
      description: String(l.description || '').slice(0, 60), created_at: l.created_at })) };
}
async function recurlyCheck(env, brandId) {
  if (!env || !env.RECURLY_API_KEY) return { ok: false, error: 'RECURLY_API_KEY is not set' };
  if (brandId != null) { try { return await recurlyBrandLines(env, brandId); } catch (e) { return { ok: false, error: _rcScrub(env, (e && e.message) || e) }; } }
  const t0 = Date.now();
  try {
    let host = null, subs = null, firstErr = null;
    for (const h of RECURLY_HOSTS) {
      try { subs = await recurlyList(env, h, '/subscriptions?limit=200&sort=created_at&order=asc'); host = h; break; }
      catch (e) { firstErr = firstErr || e; if (![401, 403, 404].includes(e.status)) throw e; }
    }
    if (!host) throw firstErr || new Error('Recurly unreachable');
    const plans = await recurlyList(env, host, '/plans?limit=200&sort=created_at&order=asc');
    const since = new Date(Date.now() - 90 * 86400000).toISOString();
    let lines = [], linesCapped = false;
    try { lines = await recurlyList(env, host, '/line_items?limit=200&sort=created_at&order=asc&begin_time=' + encodeURIComponent(since), 80); }
    catch (e) { if (/more than/.test(e.message)) linesCapped = true; else throw e; }
    const inc = (o, k, v) => { const x = o[k] || (o[k] = { n: 0, amount: 0 }); x.n++; x.amount = Math.round((x.amount + (v || 0)) * 100) / 100; };
    const states = {}, subPlans = {}, subAddOns = {};
    subs.forEach(s => {
      states[s.state] = (states[s.state] || 0) + 1;
      const pk = (s.plan && (s.plan.code + ' · ' + (s.plan.name || ''))) || '?';
      const sp = subPlans[pk] || (subPlans[pk] = {}); sp[s.state] = (sp[s.state] || 0) + 1;
      (s.add_ons || []).forEach(a => { const ao = a.add_on || {}; const k = (ao.code || '?') + ' · ' + (ao.name || '') + ' · ' + (ao.add_on_type || '') + (ao.usage_type ? '/' + ao.usage_type : '');
        subAddOns[k] = (subAddOns[k] || 0) + 1; });
    });
    // Account codes vs app brand ids (live app ids through Grafana when connected).
    const codes = [...new Set(subs.map(s => s.account && s.account.code).filter(Boolean))];
    let codeMatch = null;
    if (env.GRAFANA_TOKEN) {
      try { const ids = new Set((await grafanaQuery(env, 'SELECT id::text "ID" FROM health_brands')).map(r => String(r.ID)));
        codeMatch = { accounts: codes.length, equalBrandId: codes.filter(c => ids.has(String(c))).length,
          numeric: codes.filter(c => /^\d+$/.test(c)).length, sampleShapes: [...new Set(codes.slice(0, 400).map(c => c.replace(/[a-z]/g, 'a').replace(/[A-Z]/g, 'A').replace(/\d/g, '9')))].slice(0, 8) }; }
      catch (e) { codeMatch = { error: String(e.message || e).split(env.GRAFANA_TOKEN).join('[token]').slice(0, 150) }; }
    }
    const byOrigin = {}, addOnLines = {}, oneTime = {};
    lines.forEach(l => {
      const v = _rcMoney(l.amount);
      inc(byOrigin, (l.type || '') + ':' + (l.origin || ''), v);
      if (l.origin === 'add_on' || l.origin === 'usage_add_on') inc(addOnLines, (l.add_on_code || '?') + ' · ' + l.type, v);
      if (l.origin === 'one_time' || l.origin === 'setup_fee' || l.origin === 'debit')
        inc(oneTime, (l.origin + ' · ' + String(l.description || l.product_code || '').replace(/\s+/g, ' ').trim()).slice(0, 80), v);
    });
    const top = (o, n) => Object.fromEntries(Object.entries(o).sort((a, b) => (b[1].n || b[1]) - (a[1].n || a[1])).slice(0, n || 40));
    // Does an invoice fetched by id carry its line items?
    let invoiceShape = null;
    const ai = subs.find(s => s.state === 'active' && s.active_invoice_id);
    if (ai) { const j = await recurlyGet(env, host, '/invoices?ids=' + encodeURIComponent(ai.active_invoice_id));
      const v = (j.data || [])[0] || {};
      invoiceShape = { found: !!v.id, origin: v.origin || '', state: v.state || '', lineItems: Array.isArray(v.line_items) ? v.line_items.length : (v.line_items && v.line_items.data ? 'object with data[' + v.line_items.data.length + ']' : typeof v.line_items),
        hasMoreLineItems: v.has_more_line_items }; }
    return { ok: true, region: host.indexOf('.eu.') > 0 ? 'EU' : 'US', ms: Date.now() - t0, subrequests: SUBREQ.n,
      subscriptions: subs.length, states, accounts: codes.length, codeMatch,
      plans: plans.map(p => ({ code: p.code, name: p.name, state: p.state, every: (p.interval_length || 1) + ' ' + (p.interval_unit || 'months'),
        price: ((p.currencies || [])[0] || {}).unit_amount, subs: subPlans[p.code + ' · ' + (p.name || '')] || null })),
      subAddOns: top(subAddOns, 60), lineItems90d: { n: lines.length, capped: linesCapped, byOrigin, addOnLines: top(addOnLines), oneTime: top(oneTime, 60) },
      invoiceShape };
  } catch (e) { return { ok: false, error: _rcScrub(env, (e && e.message) || e), ms: Date.now() - t0 }; }
}

async function fetchBdApp(env, opts) {
  const today = etDayKeyOf(new Date().toISOString());
  // Recurly runs alongside the brand book and never takes it down.
  const recurlyP = fetchRecurlyLive(env);
  // The pilot row's stats ride along. Their failure must not take the brand
  // book down with it (or the reverse): it comes back as {error} on its own.
  const pilotP = fetchBdPilotStats(env).catch(e => ({ error: 'Pilot stats unavailable', detail: String((e && e.message) || e).slice(0, 200) }));
  const assocNightly = () => Promise.all(Array.from({ length: BDAPP_ASSOC_PAGES }, (_, k) => mbQuery(env, bdAppAssocSql(k))))
    .then(pages => [].concat(...pages));
  // Brands: live from the app's Postgres through Grafana when the token is set;
  // on any Grafana failure (or no rows), last night's Metabase copy instead.
  let rows = null, live = false, liveError = '';
  if (env && env.GRAFANA_TOKEN) {
    try {
      rows = await grafanaQuery(env, BDAPP_SQL_PG);
      if (!rows.length) throw new Error('Grafana returned no app brands');
      live = true;
    } catch (e) {
      rows = null;
      liveError = String((e && e.message) || e).split(env.GRAFANA_TOKEN).join('[token]').slice(0, 200);
      console.error('BD app book: Grafana failed, using the nightly copy:', liveError);
    }
  }
  if (!rows) {
    const pages = await Promise.all(Array.from({ length: BDAPP_PAGES }, (_, k) => mbQuery(env, bdAppSql(k))));
    rows = [].concat(...pages);
  }
  // Zero rows is a broken read, not an empty book: there are ~1,800 brands.
  if (!rows.length) throw new Error('Metabase returned no app brands');
  // Associations: live from HubSpot for the brands' own companies, else the
  // warehouse's nightly copy.
  let assoc, assocLive = false;
  try { assoc = await fetchBdAppAssocLive(env, rows.map(r => r.HC)); assocLive = true; }
  catch (e) { console.error('BD app associations: HubSpot failed, using the nightly copy:', (e && e.message) || e); assoc = await assocNightly(); }
  const pilotStats = await pilotP;
  const meta = { generatedAt: new Date().toISOString(), today, live, assocLive,
    source: live ? 'Live · app database via Grafana' : 'Metabase · Snowflake copy of the app (nightly)', rows: rows.length };
  if (liveError) meta.liveError = liveError;
  const brands = bdAppBuild(rows, today, assoc);
  const rc = await recurlyP;
  if (rc && rc.subs) meta.recurly = Object.assign({ ok: true }, rc.meta, { unmatched: recurlyAttach(brands, rc) });
  else { brands.forEach(b => { delete b.recurlySubIds; }); meta.recurly = { ok: false, error: (rc && rc.error) || 'unavailable' }; }
  // The pilot row's Initiation Fees and Post-Pilot MRR (Alex, 2026-11-16).
  // opts.lite (Growth Overview's Signed Brands) skips it: one Recurly call per
  // pilot account, for figures that page does not show.
  if (!(opts && opts.lite)) {
    try { meta.pilotPlan = await bdPilotPlanStats(env, brands, rc && rc.subs ? rc : null); }
    catch (e) { meta.pilotPlan = { error: _rcScrub(env, (e && e.message) || e) }; }
  }
  brands.forEach(b => { delete b.recurlyAccount; });
  return { brands, pilotStats, meta };
}

// ── Skincare Phase 2: app data via Metabase ──────────────────────────────────
// Skincare in the app = a product tagged with the "Skin & haircare" health
// concern. The topical / personal-care half of the "Either one" rule needs the
// product category / subtype tables, which are not in the Snowflake sync yet.
// App timestamps are UTC (TIMESTAMP_NTZ); months are bucketed in Eastern.
// Brand categories the page offers (Alex, 2026-11-11: All and Skin & haircare
// for now). The request names a KEY; the concern text is the server's own, so
// nothing from the request reaches the SQL. specialty = the matching clinician
// specialty, which drives the specialist sections (none for All).
const SKN_CATEGORIES = {
  skin: { key: 'skin', label: 'Skin & haircare', concern: SKINCARE_CONCERN, specialty: 'Dermatology' },
  all: { key: 'all', label: 'All categories', concern: null, specialty: null },
};
const SKN_CATEGORY_ORDER = ['all', 'skin'];
// The category's products. Queries below are written against this CTE through
// the __SK__ placeholder; sknMbSql fills it per category.
function sknSkCte(cat) {
  if (!cat.concern) return `sk AS (SELECT p.ID pid FROM STAGING.STG_PRODUCTS p)`;
  if (!/^[A-Za-z &]+$/.test(cat.concern)) throw new Error('bad category concern');
  return `sk AS (SELECT DISTINCT c.HEALTH_BRAND_PRODUCT_ID pid
  FROM STAGING.STG_HEALTH_BRAND_PRODUCTS_CONCERNS c
  JOIN STAGING.STG_HEALTH_CONCERNS h ON h.ID = c.HEALTH_CONCERN_ID
  WHERE h.NAME = '${cat.concern}')`;
}
const SKN_MB_SK = '__SK__';
const SKN_MB_ET_MONTH = (col) => `TO_CHAR(CONVERT_TIMEZONE('UTC', 'America/New_York', ${col}), 'YYYY-MM')`;
// Review-order items for skincare products, on LIVE orders only. "updated" is an
// order superseded by a newer one (counting both double-counts it); cancelled and
// draft never ran. Only a still-open (confirmed) order has an outstanding count:
// a completed order's shortfall was closed out, not owed. Discarded and demo
// brands are out, the same rule as the brand count.
//
// DELIVERED: the item's DELIVERED_COUNT is stale -- on open orders it summed to
// 152 while 488 shared reviews were linked to those items (Solawave: 30 ordered,
// count 0, 35 linked reviews). So delivered = the HIGHER of that count and the
// shared/approved reviews linked to the item, capped at the quantity ordered
// (older completed orders have the count but not always the links).
//
// SEG: the brand's state from its LATEST subscription. paying = active with a
// billing period ending in the last 35 days or later, or with NO period end (all
// such subs are new, manually priced brands -- not lapsed ones); lapsed = still 'active'
// in the app but billing lapsed (often a brand that stopped -- the app does not
// sync cancels); stopped = paused / cancelled / expired / failed / none. A
// stopped brand's open order is not owed: it is out of Outstanding and the
// backlog, and shown on its own (Alex, 2026-11-11).
const SKN_MB_SEG = `CASE WHEN l.SUBSCRIPTION_STATUS = 'active' AND COALESCE(s.CURRENT_PERIOD_ENDS_AT, SYSDATE()) >= DATEADD(day, -35, SYSDATE()) THEN 'paying'
      WHEN l.SUBSCRIPTION_STATUS = 'active' THEN 'lapsed'
      WHEN l.SUBSCRIPTION_STATUS = 'pilot' THEN 'pilot'
      WHEN l.SUBSCRIPTION_STATUS IN ('future', 'pending_activation') THEN 'future'
      ELSE 'stopped' END`;
const SKN_MB_DEL = `LEAST(COALESCE(i.QUANTITY, 0), GREATEST(COALESCE(i.DELIVERED_COUNT, 0), COALESCE(lk.n, 0)))`;
const SKN_MB_ITEMS = `lk AS (SELECT REVIEW_ORDER_ITEM_ID iid, COUNT(*) n FROM STAGING.STG_NOTES
    WHERE REVIEW_ORDER_ITEM_ID IS NOT NULL AND STATUS IN ('shared', 'approved') GROUP BY 1),
  it AS (SELECT o.ID oid, o.STATUS st, o.HEALTH_BRAND_ID bid,
    COALESCE(o.CONFIRMED_AT, o.CREATED_AT) t,
    ${SKN_MB_ET_MONTH('COALESCE(o.CONFIRMED_AT, o.CREATED_AT)')} m,
    COALESCE(i.QUANTITY, 0) q, ${SKN_MB_DEL} d,
    IFF(o.STATUS = 'confirmed', COALESCE(i.QUANTITY, 0) - ${SKN_MB_DEL}, 0) owed,
    ${SKN_MB_SEG} seg
  FROM STAGING.STG_REVIEW_ORDER_ITEMS i
  JOIN STAGING.STG_REVIEW_ORDERS o ON o.ID = i.REVIEW_ORDER_ID
  JOIN sk ON sk.pid = i.HEALTH_BRAND_PRODUCT_ID
  JOIN STAGING.STG_BRANDS ob ON ob.ID = o.HEALTH_BRAND_ID
  LEFT JOIN lk ON lk.iid = i.ID
  LEFT JOIN INTERMEDIATE.INT_BRAND_LATEST_SUBSCRIPTION l ON l.BRAND_ID = o.HEALTH_BRAND_ID
  LEFT JOIN STAGING.STG_SUBSCRIPTIONS s ON s.ID = l.SUBSCRIPTION_ID
  WHERE o.STATUS IN ('confirmed', 'completed')
    AND ob.DISCARDED_AT IS NULL AND COALESCE(ob.DEMO, FALSE) = FALSE)`;
// Reviews ordered on EVERY product, same order rule, for the skincare share.
const SKN_MB_ITEMS_ALL = `ia AS (SELECT ${SKN_MB_ET_MONTH('COALESCE(o.CONFIRMED_AT, o.CREATED_AT)')} m, COALESCE(i.QUANTITY, 0) q
  FROM STAGING.STG_REVIEW_ORDER_ITEMS i
  JOIN STAGING.STG_REVIEW_ORDERS o ON o.ID = i.REVIEW_ORDER_ID
  JOIN STAGING.STG_BRANDS ob ON ob.ID = o.HEALTH_BRAND_ID
  WHERE o.STATUS IN ('confirmed', 'completed')
    AND ob.DISCARDED_AT IS NULL AND COALESCE(ob.DEMO, FALSE) = FALSE)`;
// The clinician's own title first, the provider profile's as fallback (a
// profile is often a shared practice account).
const SKN_MB_TITLE = `COALESCE(NULLIF(TRIM(c.TITLE), ''), NULLIF(TRIM(pp.TITLE), ''), 'Not set')`;
// Live skincare brands: brand and product not discarded, brand not demo.
const SKN_MB_BRANDS = `skb AS (SELECT DISTINCT p.HEALTH_BRAND_ID bid FROM sk
  JOIN STAGING.STG_PRODUCTS p ON p.ID = sk.pid
  JOIN STAGING.STG_BRANDS b ON b.ID = p.HEALTH_BRAND_ID
  WHERE b.DISCARDED_AT IS NULL AND COALESCE(b.DEMO, FALSE) = FALSE AND p.DISCARDED_AT IS NULL)`;
const SKN_MB_SQL_T = {
  // Totals, orders by month, and reviews written on skincare products by month.
  // 'allmonth' = reviews ordered on EVERY product, for the skincare share.
  // 'seg' = what is still owed, by brand state; OUTSTANDING leaves out stopped brands.
  demand: `WITH ${SKN_MB_SK}, ${SKN_MB_ITEMS}, ${SKN_MB_ITEMS_ALL}
SELECT 'total' K, NULL M, COUNT(DISTINCT bid) BRANDS, COUNT(DISTINCT oid) ORDERS, SUM(q) ORDERED, SUM(d) DELIVERED,
  SUM(IFF(seg <> 'stopped', owed, 0)) OUTSTANDING, NULL REVIEWS FROM it
UNION ALL SELECT 'seg', seg, COUNT(DISTINCT IFF(owed > 0, bid, NULL)), COUNT(DISTINCT IFF(owed > 0, oid, NULL)), NULL, NULL, SUM(owed), NULL FROM it GROUP BY seg
UNION ALL SELECT 'month', m, COUNT(DISTINCT bid), COUNT(DISTINCT oid), SUM(q), NULL, NULL, NULL FROM it GROUP BY m
UNION ALL SELECT 'allmonth', m, NULL, NULL, SUM(q), NULL, NULL, NULL FROM ia GROUP BY m
UNION ALL SELECT 'reviewed', ${SKN_MB_ET_MONTH('n.CREATED_AT')}, NULL, NULL, NULL, NULL, NULL, COUNT(*)
  FROM STAGING.STG_NOTES n JOIN sk ON sk.pid = n.HEALTH_BRAND_PRODUCT_ID
  WHERE n.STATUS IN ('shared', 'approved') GROUP BY 2`,
  // The brands with the most reviews still owed.
  backlog: `WITH ${SKN_MB_SK}, ${SKN_MB_ITEMS}
SELECT b.NAME NAME, SUM(it.q) ORDERED, SUM(it.d) DELIVERED, SUM(it.owed) OUTSTANDING,
  DATEDIFF(day, MIN(IFF(it.owed > 0, it.t, NULL)), SYSDATE()) OLDEST, MAX(it.seg) SEG
FROM it JOIN STAGING.STG_BRANDS b ON b.ID = it.bid WHERE it.seg <> 'stopped'
GROUP BY b.ID, b.NAME HAVING SUM(it.owed) > 0 ORDER BY OUTSTANDING DESC, NAME LIMIT 10`,
  // How old the open backlog is, and how long a completed order took. Orders
  // have no completion timestamp (COMPLETION_EMAIL_SENT_AT is never set), so
  // "fulfilled" = the order's last shared/approved review.
  ages: `WITH ${SKN_MB_SK}, ${SKN_MB_ITEMS},
  op AS (SELECT oid, MIN(t) t, SUM(owed) ow FROM it WHERE st = 'confirmed' AND seg <> 'stopped' GROUP BY oid HAVING SUM(owed) > 0),
  cp AS (SELECT oid, MIN(t) t FROM it WHERE st = 'completed' GROUP BY oid),
  ln AS (SELECT i.REVIEW_ORDER_ID oid, MAX(n.CREATED_AT) ln FROM STAGING.STG_NOTES n
    JOIN STAGING.STG_REVIEW_ORDER_ITEMS i ON i.ID = n.REVIEW_ORDER_ITEM_ID
    WHERE n.STATUS IN ('shared', 'approved') GROUP BY 1)
SELECT 'open' K, COUNT(*) N, MEDIAN(DATEDIFF(day, t, SYSDATE())) DAYS, SUM(IFF(DATEDIFF(day, t, SYSDATE()) > 90, ow, 0)) OWED90 FROM op
UNION ALL SELECT 'fulfil', COUNT(*), MEDIAN(DATEDIFF(day, cp.t, ln.ln)), NULL FROM cp JOIN ln ON ln.oid = cp.oid`,
  // Skincare brands in the app by their LATEST subscription's status. App
  // 'active' is stale (no cancel sync: most active subs have lapsed periods),
  // so CUR counts those with a billing period ending in the last 35 days or later.
  brands: `WITH ${SKN_MB_SK}, ${SKN_MB_BRANDS}
SELECT COALESCE(l.SUBSCRIPTION_STATUS, 'none') S, COUNT(*) N,
  SUM(IFF(COALESCE(s.CURRENT_PERIOD_ENDS_AT, SYSDATE()) >= DATEADD(day, -35, SYSDATE()), 1, 0)) CUR
FROM skb LEFT JOIN INTERMEDIATE.INT_BRAND_LATEST_SUBSCRIPTION l ON l.BRAND_ID = skb.bid
LEFT JOIN STAGING.STG_SUBSCRIPTIONS s ON s.ID = l.SUBSCRIPTION_ID GROUP BY 1`,
  // Who writes skincare reviews: every clinician with a shared/approved review
  // on a skincare product, by dermatologist or not and by title. o90 = the
  // last-90-day reviews that FILL an order line on the same basis as demand and
  // delivered: a live (confirmed/completed) order of a non-discarded, non-demo
  // brand, and only up to the line's quantity (reviews ranked by date; an extra
  // review beyond the quantity pays nothing down).
  writers: `WITH ${SKN_MB_SK},
  fl AS (SELECT n.ID nid FROM (SELECT n.ID, n.REVIEW_ORDER_ITEM_ID iid, COALESCE(i.QUANTITY, 0) q,
        ROW_NUMBER() OVER (PARTITION BY n.REVIEW_ORDER_ITEM_ID ORDER BY n.CREATED_AT, n.ID) k
      FROM STAGING.STG_NOTES n
      JOIN STAGING.STG_REVIEW_ORDER_ITEMS i ON i.ID = n.REVIEW_ORDER_ITEM_ID
      JOIN STAGING.STG_REVIEW_ORDERS o ON o.ID = i.REVIEW_ORDER_ID
      JOIN STAGING.STG_BRANDS ob ON ob.ID = o.HEALTH_BRAND_ID
      WHERE n.STATUS IN ('shared', 'approved') AND o.STATUS IN ('confirmed', 'completed')
        AND ob.DISCARDED_AT IS NULL AND COALESCE(ob.DEMO, FALSE) = FALSE) n WHERE n.k <= n.q),
  w AS (SELECT n.CLINICIAN_ID cid, COUNT(*) r, SUM(IFF(n.CREATED_AT >= DATEADD(day, -90, SYSDATE()), 1, 0)) r90,
      SUM(IFF(n.CREATED_AT >= DATEADD(day, -90, SYSDATE()) AND fl.nid IS NOT NULL, 1, 0)) o90
    FROM STAGING.STG_NOTES n JOIN sk ON sk.pid = n.HEALTH_BRAND_PRODUCT_ID
    LEFT JOIN fl ON fl.nid = n.ID
    WHERE n.STATUS IN ('shared', 'approved') GROUP BY 1)
SELECT IFF(TRIM(pp.SPECIALTY) ILIKE 'dermatology', 1, 0) DERM, ${SKN_MB_TITLE} T,
  COALESCE(NULLIF(TRIM(pp.SPECIALTY), ''), 'Not set') SP,
  COUNT(*) WRITERS, SUM(w.r) REVIEWS, SUM(w.r90) REVIEWS90, SUM(IFF(w.r90 > 0, 1, 0)) WRITERS90, SUM(w.o90) ONORDER90
FROM w LEFT JOIN STAGING.STG_CLINICIANS c ON c.ID = w.cid
LEFT JOIN STAGING.STG_PROVIDER_PROFILES pp ON pp.ID = c.PROVIDER_PROFILE_ID GROUP BY 1, 2, 3`,
  // Dermatologists in the app, by raw title (grouped in JS like the Clinician
  // pages). The title is the CLINICIAN's own, falling back to the provider
  // profile's: a profile is often a shared practice account (an MD under an NP
  // or blank-titled profile), and the profile title dropped 21 MD/DOs from
  // capacity. Samples shipped = a review-group commitment with Accepted Samples =
  // yes (Alex, 2026-11-11). Reviews = notes shared or approved, any product.
  // SK_* = the same counts on skincare products only; B* = reviewers by how
  // many reviews each has written (concentration).
  derm: `WITH ${SKN_MB_SK}, d AS (SELECT c.ID cid, ${SKN_MB_TITLE} t
    FROM STAGING.STG_CLINICIANS c JOIN STAGING.STG_PROVIDER_PROFILES pp ON pp.ID = c.PROVIDER_PROFILE_ID
    WHERE TRIM(pp.SPECIALTY) ILIKE 'dermatology'),
  s AS (SELECT DISTINCT CLINICIAN_ID cid FROM STAGING.STG_REVIEW_GROUP_COMMITMENTS WHERE ACCEPTED_SAMPLES = TRUE),
  n AS (SELECT nt.CLINICIAN_ID cid, COUNT(*) r, SUM(IFF(nt.CREATED_AT >= DATEADD(day, -90, SYSDATE()), 1, 0)) r90,
      SUM(IFF(sk.pid IS NOT NULL, 1, 0)) skr,
      SUM(IFF(sk.pid IS NOT NULL AND nt.CREATED_AT >= DATEADD(day, -90, SYSDATE()), 1, 0)) skr90
    FROM STAGING.STG_NOTES nt LEFT JOIN sk ON sk.pid = nt.HEALTH_BRAND_PRODUCT_ID
    WHERE nt.STATUS IN ('shared', 'approved') GROUP BY 1)
SELECT d.t T, COUNT(*) CLINICIANS, COUNT(s.cid) SAMPLES, COUNT(n.cid) REVIEWERS, COALESCE(SUM(n.r), 0) REVIEWS,
  SUM(IFF(s.cid IS NOT NULL AND n.cid IS NOT NULL, 1, 0)) SAMPLE_REVIEWERS,
  COALESCE(SUM(n.r90), 0) REVIEWS90, SUM(IFF(n.r90 > 0, 1, 0)) ACTIVE90,
  COALESCE(SUM(n.skr), 0) SK_REVIEWS, COALESCE(SUM(n.skr90), 0) SK_REVIEWS90,
  SUM(IFF(n.r = 1, 1, 0)) B1, SUM(IFF(n.r BETWEEN 2 AND 5, 1, 0)) B2_5,
  SUM(IFF(n.r BETWEEN 6 AND 20, 1, 0)) B6_20, SUM(IFF(n.r > 20, 1, 0)) B21
FROM d LEFT JOIN s ON s.cid = d.cid LEFT JOIN n ON n.cid = d.cid GROUP BY d.t`,
};
// The queries for one category. The dermatologist query runs only for a
// category with a specialist (All has none).
function sknMbSql(cat) {
  const sk = sknSkCte(cat), out = {};
  for (const k of Object.keys(SKN_MB_SQL_T)) {
    if (k === 'derm' && cat.specialty !== 'Dermatology') continue;
    out[k] = SKN_MB_SQL_T[k].split(SKN_MB_SK).join(sk);
  }
  return out;
}
const SKN_MB_SQL = sknMbSql(SKN_CATEGORIES.skin);
const SKN_DERM_KEYS = ['clinicians', 'samples', 'reviewers', 'reviews', 'sampleReviewers', 'reviews90', 'active90',
  'skReviews', 'skReviews90', 'b1', 'b2_5', 'b6_20', 'b21'];
const SKN_DERM_COLS = { clinicians: 'CLINICIANS', samples: 'SAMPLES', reviewers: 'REVIEWERS', reviews: 'REVIEWS',
  sampleReviewers: 'SAMPLE_REVIEWERS', reviews90: 'REVIEWS90', active90: 'ACTIVE90', skReviews: 'SK_REVIEWS',
  skReviews90: 'SK_REVIEWS90', b1: 'B1', b2_5: 'B2_5', b6_20: 'B6_20', b21: 'B21' };
// Writer groups for "who writes skincare reviews": dermatologist or not x the
// three main titles; every other title folds into "other".
const SKN_MAIN_TYPES = ['MD/DO', 'Nurse Practitioner', 'Physician Assistant'];
// Pure shaping, so it is testable without Metabase. todayKey = ET 'YYYY-MM-DD'.
function buildSkincareApp(r, todayKey) {
  const num = (v) => { const n = Number(v); return isFinite(n) ? n : 0; };
  // Dermatologists: MD + DO = MD/DO, NP = Nurse Practitioner, ... as HubSpot's.
  const zero = () => { const o = {}; SKN_DERM_KEYS.forEach(k => { o[k] = 0; }); return o; };
  const total = zero(), byType = {};
  for (const x of r.derm || []) {
    const g = clinicianTypeGroup(String(x.T || 'Not set'));
    const o = byType[g] || (byType[g] = zero());
    for (const k of SKN_DERM_KEYS) { const v = num(x[SKN_DERM_COLS[k]]); o[k] += v; total[k] += v; }
  }
  // Who writes skincare reviews.
  const wr = {};
  for (const x of r.writers || []) {
    const g = clinicianTypeGroup(String(x.T || 'Not set'));
    const key = (num(x.DERM) ? 'Dermatologist' : 'Other specialty') + ' \u00b7 ' + (SKN_MAIN_TYPES.includes(g) ? g : 'other title');
    const o = wr[key] || (wr[key] = { group: key, derm: !!num(x.DERM), type: SKN_MAIN_TYPES.includes(g) ? g : 'Other', writers: 0, reviews: 0, reviews90: 0, writers90: 0, onOrder90: 0 });
    o.writers += num(x.WRITERS); o.reviews += num(x.REVIEWS); o.reviews90 += num(x.REVIEWS90); o.writers90 += num(x.WRITERS90); o.onOrder90 += num(x.ONORDER90);
  }
  // By specialty, spellings merged case-insensitively ("Family medicine" and
  // "Family Medicine"), named by the Clinician pages' groups where they have one.
  const bs = {};
  for (const x of r.writers || []) {
    const raw = String(x.SP || 'Not set').trim() || 'Not set';
    const g = Object.keys(CLINICIAN_SPECIALTY_GROUPS).find(k => CLINICIAN_SPECIALTY_GROUPS[k].some(v => v.toLowerCase() === raw.toLowerCase()));
    const key = (g || raw).toLowerCase();
    const o = bs[key] || (bs[key] = { group: g || raw, writers: 0, reviews: 0, reviews90: 0, writers90: 0, onOrder90: 0, _n: {} });
    if (!g) { o._n[raw] = (o._n[raw] || 0) + num(x.WRITERS); o.group = Object.keys(o._n).sort((a, b) => o._n[b] - o._n[a] || (a < b ? -1 : 1))[0]; }
    o.writers += num(x.WRITERS); o.reviews += num(x.REVIEWS); o.reviews90 += num(x.REVIEWS90); o.writers90 += num(x.WRITERS90); o.onOrder90 += num(x.ONORDER90);
  }
  const writersBySpecialty = Object.values(bs).map(o => { delete o._n; return o; })
    .sort((a, b) => b.reviews90 - a.reviews90 || b.reviews - a.reviews || (a.group < b.group ? -1 : 1));
  const writers = Object.values(wr).sort((a, b) => (b.derm - a.derm) || (SKN_MAIN_TYPES.concat('Other').indexOf(a.type) - SKN_MAIN_TYPES.concat('Other').indexOf(b.type)));
  // Subscriptions of skincare brands (latest subscription per brand).
  const subs = {}; let subsTotal = 0;
  for (const x of r.brands || []) { subs[String(x.S || 'none')] = { n: num(x.N), current: num(x.CUR) }; subsTotal += num(x.N); }
  const age = (k) => (r.ages || []).find(x => x.K === k) || {};
  const ages = { openOrders: num(age('open').N), openMedianDays: age('open').DAYS == null ? null : num(age('open').DAYS),
    owedOver90: num(age('open').OWED90), fulfilledOrders: num(age('fulfil').N),
    fulfilMedianDays: age('fulfil').DAYS == null ? null : num(age('fulfil').DAYS) };
  // Demand by ET month, back to the first skincare order; empty months are 0.
  const tot = (r.demand || []).find(x => x.K === 'total') || {};
  const byM = {};
  const mo = (m) => byM[m] || (byM[m] = { m, ordered: 0, orders: 0, brands: 0, reviews: 0, allOrdered: 0 });
  for (const x of r.demand || []) {
    if (!x.M) continue;
    if (x.K === 'month') Object.assign(mo(x.M), { ordered: num(x.ORDERED), orders: num(x.ORDERS), brands: num(x.BRANDS) });
    if (x.K === 'reviewed') mo(x.M).reviews = num(x.REVIEWS);
    if (x.K === 'allmonth') mo(x.M).allOrdered = num(x.ORDERED);
  }
  // Still owed by brand state (stopped is excluded from OUTSTANDING).
  const bySeg = {};
  for (const x of r.demand || []) if (x.K === 'seg' && x.M) bySeg[x.M] = { owed: num(x.OUTSTANDING), brands: num(x.BRANDS), orders: num(x.ORDERS) };
  const cur = String(todayKey || '').slice(0, 7);
  const step = (m, k) => { let [y, n] = m.split('-').map(Number); n += k; while (n < 1) { n += 12; y--; } while (n > 12) { n -= 12; y++; } return y + '-' + String(n).padStart(2, '0'); };
  // The series starts at the first SKINCARE order (all-product and review-only
  // months before it would start the chart years early).
  const keys = Object.keys(byM).filter(m => m <= cur && byM[m].ordered > 0).sort();
  const months = [];
  if (keys.length) for (let m = keys[0]; m <= cur; m = step(m, 1)) months.push(byM[m] || { m, ordered: 0, orders: 0, brands: 0, reviews: 0, allOrdered: 0 });
  // New demand: the average of the last 6 COMPLETE months (the current one is partial).
  const last6 = [], all6 = [], wr6 = [];
  for (let k = 6; k >= 1; k--) { const x = byM[step(cur, -k)] || {}; last6.push(x.ordered || 0); all6.push(x.allOrdered || 0); wr6.push(x.reviews || 0); }
  const sum = (a) => a.reduce((p, q) => p + q, 0);
  const avgNewPerMonth = cur ? Math.round(sum(last6) / 6 * 10) / 10 : 0;
  // Skincare's share of ALL reviews ordered over the same 6 months.
  const share6 = sum(all6) > 0 ? Math.round(sum(last6) / sum(all6) * 1000) / 10 : null;
  return {
    derm: { total, byType },
    demand: {
      brands: num(tot.BRANDS), orders: num(tot.ORDERS), ordered: num(tot.ORDERED),
      delivered: num(tot.DELIVERED), outstanding: num(tot.OUTSTANDING),
      months, avgNewPerMonth, avgWindow: cur ? [step(cur, -6), step(cur, -1)] : null,
      share6, allOrdered6: sum(all6), avgWritten6: cur ? Math.round(sum(wr6) / 6 * 10) / 10 : 0,
      topBrands: (r.backlog || []).map(x => ({ name: String(x.NAME || ''), ordered: num(x.ORDERED), delivered: num(x.DELIVERED), outstanding: num(x.OUTSTANDING), oldestDays: x.OLDEST == null ? null : num(x.OLDEST), seg: String(x.SEG || '') })),
      ages, bySeg,
    },
    writers, writersBySpecialty,
    subs, skincareBrandsInApp: subsTotal,
  };
}
async function fetchSkincareApp(env, cat) {
  const Q = sknMbSql(cat || SKN_CATEGORIES.skin);
  const names = Object.keys(Q);
  const res = await Promise.all(names.map(k => mbQuery(env, Q[k])));
  const r = {}; names.forEach((k, i) => { r[k] = res[i]; });
  return buildSkincareApp(r, etDayKeyOf(new Date().toISOString()));
}

async function processSkincareRequest(body, env) {
  const token = env.HUBSPOT_TOKEN;
  // The Brand Category page (was Skincare). The request names a category KEY;
  // anything unknown falls back to Skin & haircare.
  // Own keys only: 'constructor', 'toString' etc. would otherwise match.
  const ck = String((body || {}).category || '');
  const cat = Object.prototype.hasOwnProperty.call(SKN_CATEGORIES, ck) ? SKN_CATEGORIES[ck] : SKN_CATEGORIES.skin;
  // HubSpot deals count when their Brand Product Category holds this concern;
  // for All, when it holds any value at all.
  const match = cat.concern ? isSkincareCategory : (v) => String(v || '').trim() !== '';
  // No time frame: the page is all time (Alex, 2026-11-10).
  // App data rides alongside: a Metabase failure blanks only the app sections.
  const appP = fetchSkincareApp(env, cat).catch(e => { console.error('Skincare app data:', e); return { error: e.message }; });
  // The dermatologist HubSpot read only matters to a category with that specialist.
  const dermP = cat.specialty === 'Dermatology' ? fetchDermClinicians(token) : Promise.resolve(null);
  const [brandDeals, derm, app] = await Promise.all([fetchSkincareBrandDeals(token), dermP, appP]);
  const tagged = brandDeals.filter(d => match((d.properties || {}).brand_product_category));
  const firstTagged = tagged.map(d => _clnDayKey((d.properties || {}).createdate)).filter(Boolean).sort()[0] || null;
  return {
    allTime: true,
    category: { key: cat.key, label: cat.label, specialty: cat.specialty },
    categories: SKN_CATEGORY_ORDER.map(k => ({ key: k, label: SKN_CATEGORIES[k].label })),
    brands: {
      current: buildSkincareBrandWindow(brandDeals, null, null, match),
      // How much of HubSpot carries the category yet, so a zero can say why.
      categorised: brandDeals.length, skincareTagged: tagged.length, firstTagged,
    },
    derm: derm ? buildSkincareDerm(derm.deals, derm.contactsByDeal) : null,
    // App data (Metabase's nightly Snowflake copy, up to a day behind).
    app,
    meta: { generatedAt: new Date().toISOString() },
  };
}

function buildPilotDashboard(deals, stageMeta, history) {
  const meta = stageMeta || {};
  const list = (deals || []).map(r => {
    const p = r.properties || {};
    const raw = p.pilot_waitlist_status;
    const status = raw ? String(raw) : PILOT_NO_STATUS;
    const stage = p.dealstage ? String(p.dealstage) : '';
    const won = stage === 'closedwon';
    const amt = parseFloat(p.amount);
    const outreach = pilotDateKey(p.pilot_waitlist_outreach_date);
    // closedate on an open deal is a FORECAST, so it is only a close date once won.
    // It is a datetime, bucketed in Eastern like every other day on the dashboard.
    const closeDay = won ? etDayKeyOf(p.closedate) : null;
    return {
      id: String(r.id), name: p.dealname || '', status, stage, pipeline: p.pipeline || '',
      outreach, created: etDayKeyOf(p.createdate), closeDay, won,
      mrr: isFinite(amt) ? amt : null,
      wonBeforeOutreach: !!(won && closeDay && outreach && closeDay < outreach),
      reachedWon: won || stage === '3453925110' || !!p.hs_v2_date_entered_closedwon || !!p.hs_v2_date_entered_3453925110,
    };
  });

  const seen = new Set(list.map(d => d.status));
  const statusOrder = PILOT_STATUSES.filter(s => seen.has(s))
    .concat([...seen].filter(s => !PILOT_STATUSES.includes(s) && s !== PILOT_NO_STATUS).sort())
    .concat(seen.has(PILOT_NO_STATUS) ? [PILOT_NO_STATUS] : []);
  const blankAgg = () => ({ n: 0, won: 0, mrr: 0 });
  const add = (a, d) => { a.n++; if (d.won) { a.won++; a.mrr += d.mrr || 0; } };

  const byStatus = {}; statusOrder.forEach(s => { byStatus[s] = blankAgg(); });
  const matrix = {}; statusOrder.forEach(s => { matrix[s] = {}; });
  const stageN = {};
  const byDate = {};
  for (const d of list) {
    add(byStatus[d.status], d);
    matrix[d.status][d.stage] = (matrix[d.status][d.stage] || 0) + 1;
    stageN[d.stage] = (stageN[d.stage] || 0) + 1;
    const k = d.outreach || '';
    if (!byDate[k]) byDate[k] = Object.assign(blankAgg(), { byStatus: {} });
    add(byDate[k], d);
    byDate[k].byStatus[d.status] = (byDate[k].byStatus[d.status] || 0) + 1;
  }
  const stages = Object.keys(stageN).map(id => ({
    id, n: stageN[id],
    label: (meta[id] && meta[id].label) || null,
    order: meta[id] ? meta[id].order : 1e9,
  })).sort((a, b) => a.order - b.order || b.n - a.n);
  // Dated rows oldest first; the undated bucket, if any, last.
  const outreach = Object.keys(byDate).sort((a, b) => (a ? 0 : 1) - (b ? 0 : 1) || a.localeCompare(b))
    .map(date => Object.assign({ date: date || null }, byDate[date]));

  const wonList = list.filter(d => d.won);
  const sumMrr = a => a.reduce((s, d) => s + (d.mrr || 0), 0);
  const priced = wonList.filter(d => d.mrr != null && d.mrr > 0);
  const before = wonList.filter(d => d.wonBeforeOutreach);
  const mrr = sumMrr(wonList);
  const won = {
    n: wonList.length, mrr, arr: mrr * 12,
    // Average over the deals that HAVE an amount: a blank is unknown, not $0.
    avgMrr: priced.length ? sumMrr(priced) / priced.length : null,
    priced: priced.length, unpriced: wonList.length - priced.length,
    beforeOutreach: { n: before.length, mrr: sumMrr(before) },
  };
  const dated = list.map(d => d.outreach).filter(Boolean).sort();
  return {
    total: list.length, statusOrder, byStatus, matrix, stages, outreach, won,
    outreachRange: dated.length ? { from: dated[0], to: dated[dated.length - 1] } : null,
    funnel: buildPilotFunnel(list, statusOrder, history === undefined ? null : history),
    deals: list,
  };
}

function applyWebinarHeld(periodData, n) {
  if (!periodData || !periodData.pipeline) return;
  const pl = periodData.pipeline;
  if (pl.qualifiedDemoOnlyCount == null) pl.qualifiedDemoOnlyCount = pl.qualifiedRawCount || 0;
  if (n != null) {
    pl.webinarHeldCount = n;
    pl.qualifiedRawCount = (pl.qualifiedRawCount || 0) + n;
    pl.qualifiedRawScaleCount = (pl.qualifiedRawScaleCount || 0) + n;
  }
  // Qualification rate follows the Qualified Demo definition, so a Webinar
  // Happened lifts the rate the same way a held demo does. It ran on the
  // outcome fields before (qualOutcomeQualified), which ignored webinars
  // entirely and so never moved when the webinar count did. Recomputed HERE,
  // after the fold, because the webinar total isn't known inside
  // processPipelineDeals. Runs even when n is null so a failed webinar fetch
  // still leaves the rate on the current definition rather than the old one.
  const den = (pl.qualifiedRawCount || 0) + (pl.disqualifiedRawCount || 0);
  pl.qualRateDenom = den;
  pl.qualificationRate = den > 0 ? ((pl.qualifiedRawCount || 0) / den) * 100 : 0;
  pl.disqualificationRate = den > 0 ? ((pl.disqualifiedRawCount || 0) / den) * 100 : 0;
}

// Clinician inquiries attributed to each ad campaign, for the Clinician Ad
// Tables' Inquiries / CPI columns. Counts CONTACTS whose utm_campaign matches the
// campaign name and who were created in the window — the same attribution the
// Acquisition card's UTM Campaign pie uses, so the two agree.
//
// One count per campaign rather than paging every clinician contact and bucketing
// client-side: each is a single subrequest that reads `total`, and the clinician
// channel carries a handful of campaigns. Capped regardless so a portal with a
// long campaign list cannot eat the subrequest budget.
async function fetchClinicianInquiriesByCampaign(token, names, from, to) {
  const out = {};
  if (!token || !Array.isArray(names) || !names.length || !from || !to) return out;
  const fMs = String(toMsET(from)), tMs = String(toMsET(to, true));
  const wanted = names.filter(n => n && n !== '(no name)').slice(0, 15);
  // Two at a time, not all at once. Firing one search per campaign in parallel
  // is the quickest way to trip HubSpot's search rate limit, and a throttled
  // count is indistinguishable from a real zero once it reaches the table.
  for (let i = 0; i < wanted.length; i += 2) {
    const batch = wanted.slice(i, i + 2);
    const counts = await Promise.all(batch.map(n => hsCount(token, 'contacts', [{
      filters: [
        { propertyName: 'utm_campaign', operator: 'EQ', value: n },
        { propertyName: 'createdate', operator: 'GTE', value: fMs },
        { propertyName: 'createdate', operator: 'LTE', value: tMs },
      ],
    }])));
    batch.forEach((n, k) => { if (counts[k] != null) out[n] = counts[k]; });
  }
  return out;
}

// Current + prior + prior-month in one go, so the Won column keeps its deltas.
// Three cheap count calls; each degrades to null independently.
async function fetchClinicianOnboardedCounts(token, current, prior, priorMonth) {
  // Sequential for the same reason as the campaign counts: three concurrent
  // searches is enough to get one of them throttled, and a throttled count
  // silently suppresses the Won column's delta.
  const cur = await fetchClinicianOnboardedCount(token, current && current.from, current && current.to);
  const pri = prior ? await fetchClinicianOnboardedCount(token, prior.from, prior.to) : null;
  const pm = priorMonth ? await fetchClinicianOnboardedCount(token, priorMonth.from, priorMonth.to) : null;
  return { cur, prior: pri, pm };
}
// Overwrites the clinician channel's won counts on a built response. Shared by
// both endpoints so Channel Performance and the Ad KPI CAC card cannot drift
// apart. Leaves MRR/ARR alone: an onboarded clinician carries no revenue, and
// inventing one would be worse than the blank the column already shows.
function applyClinicianWon(channels, counts) {
  const c = channels && channels.clinician;
  if (!c || !counts) return;
  if (counts.cur != null) c.closedWon = counts.cur;
  if (counts.prior != null) c.priorClosedWon = counts.prior;
  // The two endpoints spell the prior-month key differently (pmClosedWon in the
  // analyzer, priorMonthClosedWon in the Detailed Dashboard payload). Setting
  // both is cheaper than making this helper care which caller it has.
  if (counts.pm != null) { c.pmClosedWon = counts.pm; c.priorMonthClosedWon = counts.pm; }
  // Stage 4135230193 was renamed Fully Onboarded -> Call Scheduled in the
  // 2026-10-20 rebuild. The count is unchanged; the words follow HubSpot's.
  c.wonBasis = 'Reached Call Scheduled (formerly Fully Onboarded) in this window';
}

// Deals in the Clinician pipeline created within the window. Cohorting on
// createdate (not clinician_meeting_date) means a deal is counted from the
// moment it enters the pipeline, so early-stage deals with no meeting booked
// yet are included -- the meeting-date basis silently dropped them.
// createdate is a datetime, so it filters on epoch ms (toMsET), not YYYY-MM-DD.
async function fetchClinicianDeals(token, from, to) {
  const fMs = String(toMsET(from));
  const tMs = String(toMsET(to, true));
  return hsSearch(token, 'deals', [{
    filters: [
      { propertyName: 'pipeline', operator: 'EQ', value: CLINICIAN_PIPELINE_ID },
      { propertyName: 'createdate', operator: 'GTE', value: fMs },
      { propertyName: 'createdate', operator: 'LTE', value: tMs },
    ],
  }], CLINICIAN_DEAL_PROPS, 200, [{ propertyName: 'createdate', direction: 'DESCENDING' }], 20);
}

// The Clinician Funnel's All Time view. The earliest clinician deal is
// 2025-06-23 (checked 2026-10-27), so this start loses nothing.
const CLINICIAN_ALLTIME_FROM = '2025-06-01';
// The same fetch, one calendar month at a time. A single search is capped twice:
// fetchClinicianDeals stops at 20 pages (4,000 deals), and HubSpot refuses to
// page any one search past 10,000 results. All Time was 3,697 deals on
// 2026-10-27 and growing by ~1,000 a month, so one query would start silently
// dropping the OLDEST deals within days. A month has never come near either cap.
// Sequential, so a long span cannot burst HubSpot's per-second limit.
async function fetchClinicianDealsByMonth(token, from, to) {
  const out = [], seen = new Set();
  let cur = from;
  while (cur <= to) {
    const d = new Date(cur + 'T00:00:00Z');
    const end = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 0));
    let sliceTo = end.toISOString().slice(0, 10);
    if (sliceTo > to) sliceTo = to;
    const part = await fetchClinicianDeals(token, cur, sliceTo);
    if (part.partial) out.partial = true;   // a month whose read came back short (hsSearch's own flag)
    for (const deal of part) {
      if (seen.has(deal.id)) continue;
      seen.add(deal.id);
      out.push(deal);
    }
    const next = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1));
    cur = next.toISOString().slice(0, 10);
  }
  return out;
}

// One HubSpot batch POST, retried ONCE on a 429 or 5xx. Each batch carries 100
// clinicians, and a single transient 500 used to drop all of them for that load
// with nothing but a console line -- seen live on 2026-10-28 ('clinician
// contacts 500'). Returns the Response; the caller still checks r.ok.
async function _clnBatchPost(url, token, body) {
  let r = null;
  for (let attempt = 0; attempt < 2; attempt++) {
    r = await fetch(url, {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body,
    });
    if (r.ok || !(r.status === 429 || r.status >= 500) || attempt === 1) return r;
    azDrain(r);
    await new Promise(res => setTimeout(res, 600));
  }
  return r;
}
// deal → associated contact properties, via two batch reads (associations then
// contacts) so the subrequest cost stays flat regardless of cohort size.
async function fetchClinicianContacts(token, dealIds) {
  const out = {};
  if (!dealIds || !dealIds.length) return out;
  const chunk = (arr, n) => { const o = []; for (let i = 0; i < arr.length; i += n) o.push(arr.slice(i, i + n)); return o; };
  const dealToContact = {};
  const contactIds = new Set();
  for (const batch of chunk(dealIds, 100)) {
    try {
      const r = await _clnBatchPost('https://api.hubapi.com/crm/v4/associations/deals/contacts/batch/read', token,
        JSON.stringify({ inputs: batch.map(id => ({ id: String(id) })) }));
      if (!r.ok) { azDrain(r); console.error('clinician assoc', r.status, '(after retry)'); continue; }
      const j = await r.json();
      for (const row of (j.results || [])) {
        const did = row.from && row.from.id; if (!did) continue;
        // Keep EVERY associated contact, not just the first. A clinician with a
        // duplicate contact record (two HubSpot contacts for one person, both
        // associated to the same deal) was silently resolved to whichever came
        // back first — and if that was the stale duplicate, every field read off
        // the contact was blank. Real case: Saswatha Anireddy had
        // saswatha@hotmail.com (6 reviews) and saswatha.anireddy1@gmail.com
        // (none) on one deal; the empty one won, so Total Reviews Submitted read
        // 103 from 21 clinicians instead of 109 from 22.
        const ids = (row.to || []).map(x => x && x.toObjectId).filter(Boolean).map(String);
        if (ids.length) { dealToContact[did] = ids; ids.forEach(id => contactIds.add(id)); }
      }
    } catch (e) { console.error('clinician assoc threw', e.message); }
  }
  const byContact = {};
  for (const batch of chunk(Array.from(contactIds), 100)) {
    try {
      const r = await _clnBatchPost('https://api.hubapi.com/crm/v3/objects/contacts/batch/read', token,
        JSON.stringify({ properties: CLINICIAN_CONTACT_PROPS, inputs: batch.map(id => ({ id })) }));
      if (!r.ok) { azDrain(r); console.error('clinician contacts', r.status, '(after retry)'); continue; }
      const j = await r.json();
      for (const c of (j.results || [])) byContact[String(c.id)] = Object.assign({ __cid: String(c.id) }, c.properties || {});
    } catch (e) { console.error('clinician contacts threw', e.message); }
  }
  // Merge a deal's contacts into one record. Duplicates are partial in different
  // places, so take the first non-empty value per field; reviews_submitted takes
  // the MAX rather than a sum, because two records for the SAME person are not
  // two people's reviews. __cid stays the first id so the per-clinician dedupe
  // downstream still resolves two deals for one person to one clinician.
  const NUMERIC_MAX = ['reviews_submitted'];
  for (const did in dealToContact) {
    const recs = dealToContact[did].map(id => byContact[id]).filter(Boolean);
    if (!recs.length) continue;
    if (recs.length === 1) { out[did] = recs[0]; continue; }
    const merged = Object.assign({}, recs[0]);
    merged.__cid = recs[0].__cid;
    merged.__mergedFrom = recs.map(r => r.__cid);
    for (const r of recs.slice(1)) {
      for (const k in r) {
        if (k === '__cid' || k === '__mergedFrom') continue;
        if (NUMERIC_MAX.indexOf(k) >= 0) {
          const a = parseFloat(merged[k]), b = parseFloat(r[k]);
          const best = Math.max(isNaN(a) ? -Infinity : a, isNaN(b) ? -Infinity : b);
          if (best > -Infinity) merged[k] = String(best);
          continue;
        }
        if (merged[k] == null || merged[k] === '') merged[k] = r[k];
      }
    }
    console.log(`clinician contacts: deal ${did} has ${recs.length} associated contacts (${merged.__mergedFrom.join(', ')}) — merged`);
    out[did] = merged;
  }
  return out;
}

// Clinician CONTACTS created per day, bucketed on the contact's createdate and
// deduped by contact id. Sourced from the contacts associated with the cohort's
// deals, so scope still follows the funnel's deal cohort.
// Deliberately uses the RAW deal list — the future-meeting exclusion applies to
// funnel outcomes, but a meeting booked today for next week is still a booking
// today, so filtering it here would undercount activity.
function buildClinicianDaily(deals, contactsByDeal, from, to) {
  const byDay = {};
  // Bucket by PACIFIC calendar day, matching every other date boundary.
  // Previously a loose /^\d{4}-\d{2}-\d{2}/ (no anchor at the end) matched
  // HubSpot's full ISO timestamp and sliced off the UTC date, so a contact
  // created 7pm PDT (= 02:00Z next day) was counted on the FOLLOWING day.
  // Only a bare YYYY-MM-DD value is taken as-is; anything with a time
  // component is shifted into Eastern first.
  const dayKey = (v) => {
    if (!v) return null;
    const str = String(v);
    if (/^\d{4}-\d{2}-\d{2}$/.test(str)) return str;          // date-only: already local
    const t = /^\d+$/.test(str) ? parseInt(str) : new Date(str).getTime();
    if (isNaN(t)) return null;
    const d = new Date(t + etOff(new Date(t)) * 3600000);
    return `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, '0')}-${String(d.getUTCDate()).padStart(2, '0')}`;
  };
  // Seed every day in the window so gaps render as zero rather than collapsing.
  let cur = from;
  let guard = 0;
  while (cur <= to && guard++ < 800) {
    byDay[cur] = 0;
    const d = new Date(cur + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + 1);
    cur = `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, '0')}-${String(d.getUTCDate()).padStart(2, '0')}`;
  }
  // Counts DEALS, bucketed on the DEAL's own createdate.
  // Deliberately NOT deduped by contact, and NOT gated on having an associated
  // contact. The funnel counts deals (one funnel row = one deal), and CPS / CAC
  // read their denominators straight off it, so a contact-deduped Daily Activity
  // made CPD the only cost card on the page measured in a different unit.
  // Two consequences of bucketing on the DEAL date rather than the contact's:
  //   * a deal whose contact was created in an earlier month is no longer thrown
  //     out as `outside` -- it belongs to the window its DEAL was created in;
  //   * a deal with no associated contact is now counted instead of dropped.
  // `contacts` still reports the unique-person count so it stays visible.
  let total = 0, noDate = 0, noContact = 0, outside = 0;
  const seen = new Set();
  for (const deal of deals) {
    const p = deal.properties || {};
    const cp = contactsByDeal[deal.id];
    // Tracked for the footnote, no longer a reason to skip the deal.
    if (!cp) noContact++;
    else seen.add(cp.__cid || ('deal:' + deal.id));
    const k = dayKey(p.createdate);
    if (!k) { noDate++; continue; }
    if (k < from || k > to) { outside++; continue; }
    byDay[k] = (byDay[k] || 0) + 1;
    total++;
  }
  // Weekday average ignores Sat/Sun, matching the Detailed Dashboard's tile.
  let wdSum = 0, wdN = 0;
  for (const k in byDay) {
    const dow = new Date(k + 'T12:00:00Z').getUTCDay();
    if (dow === 0 || dow === 6) continue;
    wdSum += byDay[k]; wdN++;
  }
  // Every day in the window — the tile is "Daily Avg", so weekends count.
  const _dayMs = 86400000;
  const _spanDays = (from && to)
    ? Math.max(1, Math.round((Date.parse(to + 'T00:00:00Z') - Date.parse(from + 'T00:00:00Z')) / _dayMs) + 1)
    : Object.keys(byDay).length;
  return { byDay, total, noDate, noContact, outside, contacts: seen.size,
    weekdayAvg: wdN ? wdSum / wdN : null, weekdayDays: wdN,
    dailyAvg: _spanDays > 0 ? total / _spanDays : null, days: _spanDays };
}

// Clinician composition: unique CONTACTS broken down by type and specialty.
// Deduped by contact id for the same reason Daily Activity is — one clinician
// with two deals is one person, and counting deals would skew the mix toward
// whoever has the most pipeline activity.
// Ad metrics for the Clinician channel only. Spend comes from the same Windsor
// rows the rest of the dashboard uses, filtered to Meta rows whose campaign name
// marks them as Clinician Targeting — the identical predicate that splits the
// channel elsewhere, so this can't drift from Channel Performance.
// funnelAll and cliniciansAdded are RETAINED but no longer drive the two cost
// cards (2026-09-24). Both denominators used to be whole-population counts —
// every clinician deal created, and everyone who ever reached Fully Onboarded —
// while the numerator was only the clinician CAMPAIGNS' spend. That divided paid
// spend by an all-source denominator and understated both costs by however much
// arrived organically. They are still passed so the card can show what share of
// the population the paid campaigns actually account for.
function buildClinicianAds(windsorRows, budgets, funnelAll, cliniciansAdded, rows, from, to) {
  let spend = 0, conversions = 0;
  const spendBySeg = { core: 0, lal: 0, derm: 0 };
  const byDay = {};
  for (const r of (windsorRows || [])) {
    const ds = (r.datasource || '').toLowerCase();
    if (!/facebook|meta|fb|ig|instagram/.test(ds)) continue;
    if (!isClinicianCampaign(r.campaign_name)) continue;
    // This takes from/to and, until now, used them only for budget pacing — the
    // spend total summed every row it was handed. That was safe only because
    // the caller fetched exactly the page window. The Trend Analysis section
    // needs a much wider fetch, so the window has to be enforced HERE or the
    // page's Ad Spend silently becomes three months of spend.
    const rk = String(r.date || '').slice(0, 10);
    if (from && rk && rk < from) continue;
    if (to && rk && rk > to) continue;
    const v = parseFloat(r.spend) || 0;
    spend += v;
    spendBySeg[clnCampaignSegment(r.campaign_name)] += v;
    // Conversions the clinician campaigns actually reported, summed across BOTH
    // CAPI eras (see CLINICIAN_CONV_FIELDS) — the same number the Conversions
    // column totals in the Clinician Ad Tables.
    conversions += clinicianConvCount(r);
    if (rk) byDay[rk] = (byDay[rk] || 0) + v;
  }
  // Inquiries ATTRIBUTED to those campaigns: clinicians in this window whose
  // utm_campaign is one of them. Same matcher that decides which Windsor spend
  // counts as clinician spend, so numerator and denominator describe one set.
  let inquiriesAttr = 0;
  for (const row of (rows || [])) {
    if (isClinicianCampaign(row && row.utmCampaign)) inquiriesAttr++;
  }
  const budget = (budgets && budgets.clinician) || 0;
  // True CPD and Cost Per Signup were retired 2026-09-08. Their denominators went
  // with them: qualGiven (qualified AND demo actually given) and signups
  // (_reachedOf FORM_SUBMITTED). Dropping CPS also retires a metric that had gone
  // structurally wrong -- Form Submitted left the virtual path, so the clinician
  // campaign's own signups had stopped landing in its denominator.
  const _reachedOf = (stageId) => {
    const row = (funnelAll || []).find(x => x && x.id === stageId);
    return (row && row.reachedCount) || 0;
  };
  const fo = _reachedOf(CLS.FULLY_ONBOARDED);
  const div = (n, d) => (d > 0 ? n / d : null);
  // Cumulative spend as a % of budget, one point per day — the sparkline series.
  let paceSeries = null;
  if (budget > 0 && from && to) {
    paceSeries = [];
    let run = 0, cur = from, guard = 0;
    while (cur <= to && guard++ < 400) {
      run += byDay[cur] || 0;
      paceSeries.push(Math.round((run / budget) * 1000) / 10);
      const d = new Date(cur + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + 1);
      cur = `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, '0')}-${String(d.getUTCDate()).padStart(2, '0')}`;
    }
  }
  return {
    spend, budget, paceSeries,
    // Spend by campaign segment (clnCampaignSegment); the three sum to `spend`.
    spendCore: spendBySeg.core, spendLal: spendBySeg.lal, spendDerm: spendBySeg.derm,
    pacePct: budget > 0 ? (spend / budget) * 100 : null,
    // Cost Per Inquiry: clinician ad spend ÷ clinician DEALS created. Renamed from
    // CPD because that is what the denominator has always been -- a created deal is
    // an inquiry, not a demo -- so the old name described a number it never computed.
    // Cost Per Inquiry: clinician ad spend ÷ inquiries ATTRIBUTED to the clinician
    // campaigns. cpiDenomAll carries the whole-window clinician count so the card
    // can show the attributed share rather than implying every clinician was paid.
    cpi: div(spend, inquiriesAttr), cpiDenom: inquiriesAttr, cpiDenomAll: cliniciansAdded,
    // Cost per Sign Up: clinician ad spend ÷ conversions those campaigns
    // reported. Fully Onboarded is kept alongside as the old basis, since it is a
    // pipeline milestone rather than an ad-reported conversion and the two will
    // not agree.
    cac: div(spend, conversions), cacDenom: conversions, cacDenomOnboarded: fo,
  };
}

// Trend Analysis series. One pass over the window's Meta rows and its contacts,
// emitted at BOTH grains so the card's Weekly/Daily toggle is a client-side
// switch rather than a refetch.
//
// Every denominator here is the one the Key Metrics row uses, deliberately:
//   inquiries = unique clinician CONTACTS created that day (deduped per person)
//   fullApp   = Sign Ups on that day, per clnSignUpKey: Credentials Complete
//               from 2026-10-20, a booked kickoff call (on createdate) before it
// Each is dated by its OWN event, exactly as buildClinicianComposition dates it,
// so summing either daily series across a window reproduces the Key Metrics
// total. The two series are no longer one cohort: a day's sign ups are not a
// subset of that day's inquiries.
//
// CTR and both CVRs ride the same Meta rows that already fund `spend`, so the
// whole section still costs no extra subrequest.
// How far back the Trend Analysis section reaches, INDEPENDENT of the page's
// date filter. The widest view it offers is 3 months, so the series is built
// once over that span and the client slices the last 8 weeks / 30 days / 3
// months out of it without another request.
const CLN_TREND_DAYS = 100;
function clnTrendWindow(today) {
  const d = new Date(today + 'T00:00:00Z');
  d.setUTCDate(d.getUTCDate() - (CLN_TREND_DAYS - 1));
  return { from: fmt(d), to: today };
}
// ── Trend Analysis (Brand Dashboard) ───────────────────────────────────────
// The Clinician section's shape over the Brand page's own populations:
// Regular Demos (every demo + webinar from a brand that is NOT pre-launch),
// Paid Demos (the subset whose booking contact carries a paid last-click UTM),
// and Pre-Launch Demos (the complement of Regular — brands on the
// "Pre-launch / just launching" traffic tier, which this series used to drop
// on the floor entirely).
//
// It shares clnTrendWindow, so BOTH sections have one lookback constant and
// cannot drift to different spans.
//
// Why its own inputs rather than the page's: processScheduledContacts and
// processAdSpend count every row handed to them, so widening the page fetches
// to cover 100 days would silently inflate every headline figure on the page.
// The caller therefore fetches a trend-window set separately and KV-caches the
// built series — the window ends at the same day on every request, so one build
// per TTL serves every user and every page window.
//
// Day keys: the two CRM sides normalise to a PACIFIC calendar day; the ad side
// uses the platform's own `row.date` verbatim, because that is the only date
// Windsor reports and re-zoning it would invent precision. The two conventions
// can disagree within a few hours of a day boundary. Same asymmetry
// buildClinicianTrend carries — named here rather than left to be rediscovered.
// signedDeals (2026-11-13): the Sign Ups population -- every closed-won deal
// (pilots included) plus every churned deal, by its close date. That is the
// Marketing Funnel's Signed Brands, counted per period.
function buildBrandTrend(schContacts, windsorRows, from, to, signedDeals) {
  const B = {};
  const bump = (dayKey, field, n) => {
    if (!dayKey) return null;
    if (from && dayKey < from) return null;
    if (to && dayKey > to) return null;
    if (!B[dayKey]) B[dayKey] = { spend: 0, impressions: 0, clicks: 0, regular: 0, paid: 0, prelaunch: 0, prelaunchPaid: 0, regular10k: 0, signups: 0 };
    B[dayKey][field] += (n == null ? 1 : n);
    return B[dayKey];
  };

  // Spend / clicks / impressions across every channel the page's KPIs count.
  // windsorRowChannel + KPI_EXCLUDED_CHANNELS is exactly what processAdSpend
  // applies to produce the Ad Spend tile, so this series sums to that tile over
  // the same span instead of merely resembling it.
  for (const r of (windsorRows || [])) {
    const chKey = windsorRowChannel(r);
    if (!chKey || KPI_EXCLUDED_CHANNELS.has(chKey)) continue;
    const k = String(r.date || '').slice(0, 10);
    if (!k) continue;
    bump(k, 'spend', parseFloat(r.spend) || 0);
    bump(k, 'impressions', parseInt(r.impressions) || 0);
    bump(k, 'clicks', parseInt(r.clicks) || 0);
  }

  // Regular / Paid / Pre-launch demos. Mirrors processScheduledContacts field
  // for field — same dedupe on contact id, same createdate anchor (NOT
  // date_demo_booked), same pre-launch substring gate, and the paid test on RAW
  // utm properties rather than the 'Not set'-normalised pair, which would make
  // every untagged contact look tagged. Any drift here shows up as the trend
  // disagreeing with the Key Metrics tiles it sits under.
  //
  // regular and prelaunch are MUTUALLY EXCLUSIVE and together cover every
  // contact, exactly as regularTotal / preTotal do in processScheduledContacts.
  // paid stays a SUBSET of regular, so Non-Paid · Last Click keeps meaning the
  // organic half of the regular cohort rather than of everything.
  const seenC = new Set();
  for (const c of (schContacts || [])) {
    const cp = (c && c.properties) || {};
    if (!cp.createdate) continue;
    if (c.id) { if (seenC.has(c.id)) continue; seenC.add(c.id); }
    const wt = (cp.average_monthly_web_traffic || '').toLowerCase();
    const k = etDayKeyOf(cp.createdate);
    // Pre-launch is not "regular", but it is no longer discarded either — it is
    // its own population on the toggle. Returning early keeps it OUT of regular
    // (and therefore out of paid), which is what makes the two sum to the whole.
    //
    // It carries its own paid split in prelaunchPaid rather than adding into
    // `paid`, so Non-Paid · Last Click can be read over EITHER cohort while
    // `paid` stays strictly a subset of `regular`. Folding the two together
    // would make the Paid Demos population disagree with the Key Metrics tile.
    const rs = (cp.utm_source || '').trim(), rm = (cp.utm_medium || '').trim();
    if (wt.includes('pre-launch')) {
      if (bump(k, 'prelaunch') && mapUtmToChannel(rs, rm)) bump(k, 'prelaunchPaid');
      continue;
    }
    if (!bump(k, 'regular')) continue;
    if (mapUtmToChannel(rs, rm)) bump(k, 'paid');
    // 0-10K share of regular: a subset of `regular`, same test as the tile.
    if (is0to10KTier(wt)) bump(k, 'regular10k');
  }

  // Sign Ups: one per deal, on its close date's Eastern day.
  const seenD = new Set();
  for (const d of (signedDeals || [])) {
    const p = (d && d.properties) || {};
    if (!p.closedate) continue;
    if (d.id) { if (seenD.has(String(d.id))) continue; seenD.add(String(d.id)); }
    bump(etDayKeyOf(p.closedate), 'signups');
  }

  const div = (n, dd) => (dd > 0 ? n / dd : null);
  // A COST with no spend is undefined, not zero — a real 0 plots on the floor of
  // the cost axis and reads as the most efficient period in the window.
  const cost = (sp, dd) => (sp > 0 && dd > 0 ? sp / dd : null);
  // Every calendar day, so a dead period still emits a point: the chart places
  // points by ARRAY INDEX, so a dropped period is spliced over rather than drawn
  // as a gap.
  const allDays = [];
  if (from && to) {
    const d1 = new Date(from + 'T00:00:00Z'), d2 = new Date(to + 'T00:00:00Z');
    if (!isNaN(d1) && !isNaN(d2)) {
      for (const t = new Date(d1); t <= d2 && allDays.length < 2000; t.setUTCDate(t.getUTCDate() + 1)) allDays.push(fmt(t));
    }
  }
  const monOf = (ds) => {
    if (!ds) return null;
    const q = ds.split('-');
    const d = new Date(Date.UTC(+q[0], +q[1] - 1, +q[2]));
    if (isNaN(d)) return null;
    const dow = d.getUTCDay();
    d.setUTCDate(d.getUTCDate() - (dow === 0 ? 6 : dow - 1));   // ISO: week starts Monday
    return fmt(d);
  };
  const roll = (keyOf) => {
    const g = {};
    const touch = (k) => { if (k && !g[k]) g[k] = { spend: 0, impressions: 0, clicks: 0, regular: 0, paid: 0, prelaunch: 0, prelaunchPaid: 0, regular10k: 0, signups: 0 }; };
    for (const day of allDays) touch(keyOf(day));
    for (const day of Object.keys(B)) {
      const k = keyOf(day); if (!k) continue;
      touch(k);
      const b = B[day], o = g[k];
      o.spend += b.spend; o.impressions += b.impressions; o.clicks += b.clicks;
      o.regular += b.regular; o.paid += b.paid; o.prelaunch += b.prelaunch; o.prelaunchPaid += b.prelaunchPaid;
      o.regular10k += b.regular10k; o.signups += b.signups;
    }
    return Object.keys(g).sort().map(k => {
      const w = g[k];
      return {
        wk: k,
        spend: Math.round(w.spend * 100) / 100,
        impressions: w.impressions, clicks: w.clicks,
        regular: w.regular, paid: w.paid, prelaunch: w.prelaunch, prelaunchPaid: w.prelaunchPaid,
        regular10k: w.regular10k, signups: w.signups,
        // EVERY population precomputed so the client can show any of them
        // without a second request. Rates are percentages computed on the
        // period's OWN totals, never averaged from daily rates — a
        // 10-impression day must not weigh the same as a 10,000-impression one.
        cpdReg: cost(w.spend, w.regular), cpdPaid: cost(w.spend, w.paid),
        cpdPre: cost(w.spend, w.prelaunch),
        cvrReg: div(w.regular * 100, w.clicks), cvrPaid: div(w.paid * 100, w.clicks),
        cvrPre: div(w.prelaunch * 100, w.clicks),
        ctr: div(w.clicks * 100, w.impressions),
      };
    });
  };
  const monthOf = (ds) => (ds ? ds.slice(0, 7) + '-01' : null);
  return { week: roll(monOf), day: roll(x => x), month: roll(monthOf) };
}

function buildClinicianTrend(deals, contactsByDeal, windsorRows, from, to) {
  const monOf = (ds) => {
    if (!ds) return null;
    const p2 = ds.split('-');
    const d = new Date(Date.UTC(+p2[0], +p2[1] - 1, +p2[2]));
    if (isNaN(d)) return null;
    const dow = d.getUTCDay();
    d.setUTCDate(d.getUTCDate() - (dow === 0 ? 6 : dow - 1));   // ISO: week starts Monday
    return fmt(d);
  };
  // Bucket by DAY first, then roll up. fetchWindsorAds is handed a widened
  // `from` (wFrom) for the trailing-window metrics, so days outside the selected
  // window arrive here and are dropped at the source rather than stretching the
  // axis backwards by one point.
  const B = {};
  // Returns the bucket so the caller can tally the per-type maps onto the same
  // day without repeating the window test.
  const bump = (dayKey, field, n) => {
    if (!dayKey) return null;
    if (from && dayKey < from) return null;
    if (to && dayKey > to) return null;
    if (!B[dayKey]) B[dayKey] = { spend: 0, impressions: 0, clicks: 0, inquiries: 0, fullApp: 0, byType: {}, bySubType: {}, bySpec: {}, bySubSpec: {}, spendDerm: 0, dermCampInq: 0, dermCampSub: 0 };
    B[dayKey][field] += (n == null ? 1 : n);
    return B[dayKey];
  };

  // Spend / impressions / clicks — the same clinician-campaign filter
  // buildClinicianAds and fetchClinicianTopFunnel use, so CTR here and CTR in
  // Key Metrics are the same measurement at two grains.
  for (const r of (windsorRows || [])) {
    const ds = (r.datasource || '').toLowerCase();
    if (!/facebook|meta|fb|ig|instagram/.test(ds)) continue;
    if (!isClinicianCampaign(r.campaign_name)) continue;
    const k = String(r.date || '').slice(0, 10);
    if (!k) continue;
    bump(k, 'spend', parseFloat(r.spend) || 0);
    // Dermatology campaign spend, for the Trend Cost Per while Dermatology is
    // the selected specialty -- the same split as the Key Metrics Derm cards.
    if (clnCampaignSegment(r.campaign_name) === 'derm') bump(k, 'spendDerm', parseFloat(r.spend) || 0);
    bump(k, 'impressions', parseInt(r.impressions) || 0);
    bump(k, 'clicks', parseInt(r.clicks) || 0);
  }

  // Contacts, deduped per person exactly as buildClinicianComposition does it —
  // same key, same date field, same fallback — so the two cannot drift.
  const seen = new Set();
  for (const d of (deals || [])) {
    const cp = contactsByDeal[d.id];
    if (!cp) continue;
    const cid = cp.__cid || ('deal:' + d.id);
    if (seen.has(cid)) continue;
    seen.add(cid);
    // Clinician type, on the same 'Not set' fallback buildClinicianComposition
    // uses — the On-Target card's mix has to reconcile with the Acquisition pie
    // beside it, and a different blank label would split one category in two.
    const ty = (cp.clinician_type || '').trim() || 'Not set';
    // Specialty on the same fallback the Acquisition Specialty pie uses, for the
    // Trend Analysis Specialty / Specialty % measures.
    const spc = (cp.clinician_specialty || '').trim() || 'Not set';
    // Same Derm rule and the same utm fallback (contact, then deal) as the
    // Key Metrics cards, so the two counts are one count.
    const _dc = isDermCampaignDermatologist(
      clnCampaignSegment(cp.utm_campaign || (d.properties || {}).utm_campaign || ''), clinicianSpecialtyGroup(spc));
    const k = _clnDayKey(cp.createdate);
    const bk = k ? bump(k, 'inquiries') : null;
    if (bk) { bk.byType[ty] = (bk.byType[ty] || 0) + 1; bk.bySpec[spc] = (bk.bySpec[spc] || 0) + 1; if (_dc) bk.dermCampInq++; }
    // Sign Up files under the day credentials were COMPLETED, independently of
    // when the contact arrived -- the same two tests buildClinicianComposition
    // applies, so the series still sums to the Key Metrics card. It used to sit
    // inside the inquiry branch, keyed on createdate; a clinician created before
    // the window who signs up inside it would have been dropped.
    const sk = clnSignUpKey(cp, d.properties || {});
    const bs = sk ? bump(sk, 'fullApp') : null;
    if (bs) { bs.bySubType[ty] = (bs.bySubType[ty] || 0) + 1; bs.bySubSpec[spc] = (bs.bySubSpec[spc] || 0) + 1; if (_dc) bs.dermCampSub++; }
  }

  const div = (n, dd) => (dd > 0 ? n / dd : null);
  // A COST per outcome is undefined when nothing was spent — not zero. `div`
  // guards only the denominator, so a period with organic inquiries and no
  // clinician ad spend used to yield a real 0, which the chart cannot tell from
  // a measured value: it plots on the floor of the cost axis and reads as the
  // most efficient period in the window. Null is the honest answer, and it is
  // what makes the renderer break the line there.
  const cost = (sp, dd) => (sp > 0 && dd > 0 ? sp / dd : null);
  // Every day in the window, so a period with no spend AND no contacts still
  // produces a point. The chart positions points by ARRAY INDEX, so a dropped
  // period is not drawn as a gap — its neighbours become adjacent and the line
  // splices straight across it, which is exactly what the null-break logic
  // exists to prevent. Capped so an unbounded window cannot build a runaway
  // array; past the cap the series degrades to present-periods-only.
  const allDays = [];
  if (from && to) {
    const d1 = new Date(from + 'T00:00:00Z'), d2 = new Date(to + 'T00:00:00Z');
    if (!isNaN(d1) && !isNaN(d2)) {
      for (const t = new Date(d1); t <= d2 && allDays.length < 2000; t.setUTCDate(t.getUTCDate() + 1)) {
        allDays.push(fmt(t));
      }
    }
  }
  const roll = (keyOf) => {
    const g = {};
    const touch = (k) => {
      if (k && !g[k]) g[k] = { spend: 0, impressions: 0, clicks: 0, inquiries: 0, fullApp: 0, byType: {}, bySubType: {}, bySpec: {}, bySubSpec: {}, spendDerm: 0, dermCampInq: 0, dermCampSub: 0 };
    };
    const addMap = (dst, srcMap) => {
      for (const t of Object.keys(srcMap || {})) dst[t] = (dst[t] || 0) + srcMap[t];
    };
    for (const day of allDays) touch(keyOf(day));
    for (const day of Object.keys(B)) {
      const k = keyOf(day);
      if (!k) continue;
      touch(k);
      const b = B[day], o = g[k];
      o.spend += b.spend; o.impressions += b.impressions; o.clicks += b.clicks;
      o.spendDerm += b.spendDerm; o.dermCampInq += b.dermCampInq; o.dermCampSub += b.dermCampSub;
      o.inquiries += b.inquiries; o.fullApp += b.fullApp;
      addMap(o.byType, b.byType); addMap(o.bySubType, b.bySubType);
      addMap(o.bySpec, b.bySpec); addMap(o.bySubSpec, b.bySubSpec);
    }
    return Object.keys(g).sort().map(k => {
      const w = g[k];
      return {
        wk: k,
        spend: Math.round(w.spend * 100) / 100,
        impressions: w.impressions, clicks: w.clicks,
        inquiries: w.inquiries, fullApp: w.fullApp,
        // Clinician-type mix for BOTH populations, so the On-Target card can
        // follow the Acquisition section's Inquiry / Sign Up toggle
        // without a second request.
        byType: w.byType, bySubType: w.bySubType,
        bySpec: w.bySpec, bySubSpec: w.bySubSpec,
        // Dermatology campaign spend, and the dermatologists it brought in.
        spendDerm: Math.round(w.spendDerm * 100) / 100, dermCampInq: w.dermCampInq, dermCampSub: w.dermCampSub,
        cpi: cost(w.spend, w.inquiries),
        cpfa: cost(w.spend, w.fullApp),
        // Rates as PERCENTAGES, computed on the period's own totals rather than
        // averaged from the daily rates — a 10-impression day must not weigh the
        // same as a 10,000-impression one.
        cvrInq: div(w.inquiries * 100, w.clicks),
        cvrFull: div(w.fullApp * 100, w.clicks),
        ctr: div(w.clicks * 100, w.impressions),
      };
    });
  };
  const monthOf = (ds) => (ds ? ds.slice(0, 7) + '-01' : null);
  return { week: roll(monOf), day: roll(x => x), month: roll(monthOf) };
}

// Did the clinician submit the credentials form BEFORE their demo?
//
// Anchored on `clinician_meeting_date`, NOT the Meeting Happened stage stamp —
// that stamp is blank on ~19 of every 20 recent deals because reps move straight
// to Form Submitted and skip the stage, so it is unusable as an anchor.
//
// Both sides are reduced to a PACIFIC calendar day before comparing. That
// matters: the Form Submitted stamp is a UTC timestamp, so a submission at
// 2026-09-01T00:21Z is really Aug 31 5:21pm Pacific — the naive UTC comparison
// against a Sep 1 meeting says "Same Day" where Pacific correctly says "Before".
// Pacific is what every other date boundary in this file uses.
//
// Known limitation, accepted deliberately: `clinician_meeting_date` is mutable
// and holds the CURRENT scheduled date. A rescheduled demo therefore reads
// "Before" even though the clinician did not submit early. Per Alex there is no
// separate Rescheduled pill, so those land in Before.
//
// `meetingStarts` (optional) is the list of hs_meeting_start_time values on the
// deal's associated meetings. When one of them falls on the same calendar day as
// the demo, the comparison switches from day-level to TIMESTAMP-level and Same
// Day resolves to a real answer. A form submitted DURING the call counts as
// After — the question is whether it arrived before the demo, and 20:52 into a
// 20:30 meeting did not. Same Day therefore survives only as the fallback for
// deals with no meeting record at all.
function clinicianFormVsDemo(p, meetingStarts) {
  const fRaw = clnEnteredAt(p, CLS.FORM_SUBMITTED);
  const f = _clnDayKey(fRaw);
  const m = _clnDayKey(p.clinician_meeting_date);
  if (!f || !m) return '';           // never reached Form Submitted, or no demo date
  if (f < m) return 'Before';
  if (f > m) return 'After';
  const toMs = (v) => { if (!v) return NaN; return /^\d+$/.test(String(v)) ? parseInt(v) : new Date(v).getTime(); };
  const onDay = (meetingStarts || []).filter(x => _clnDayKey(x) === m).map(toMs).filter(x => !isNaN(x));
  if (onDay.length) {
    const fMs = toMs(fRaw);
    // Earliest meeting that day is the demo it was measured against.
    if (!isNaN(fMs)) return fMs < Math.min.apply(null, onDay) ? 'Before' : 'After';
  }
  return 'Same Day';
}

// hs_meeting_start_time for the deals whose Form-vs-Demo is ambiguous at day
// level. Deliberately fetched for ONLY those deals: it is 2 subrequests per 100
// ambiguous deals against a 50-per-invocation ceiling, and the unambiguous ones
// gain nothing from a timestamp.
async function fetchClinicianMeetingStarts(token, dealIds) {
  const out = {};
  if (!dealIds || !dealIds.length) return out;
  const chunk = (arr, n) => { const o = []; for (let i = 0; i < arr.length; i += n) o.push(arr.slice(i, i + n)); return o; };
  const dealToMeetings = {};
  const meetingIds = new Set();
  for (const batch of chunk(dealIds, 100)) {
    try {
      const r = await fetch('https://api.hubapi.com/crm/v4/associations/deals/meetings/batch/read', {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ inputs: batch.map(id => ({ id: String(id) })) }),
      });
      if (!r.ok) { azDrain(r); console.error('clinician meeting assoc', r.status); continue; }
      const j = await r.json();
      for (const row of (j.results || [])) {
        const did = row.from && row.from.id; if (!did) continue;
        const ids = (row.to || []).map(x => x && x.toObjectId).filter(Boolean).map(String);
        if (ids.length) { dealToMeetings[did] = ids; ids.forEach(id => meetingIds.add(id)); }
      }
    } catch (e) { console.error('clinician meeting assoc threw', e.message); }
  }
  const startById = {};
  for (const batch of chunk(Array.from(meetingIds), 100)) {
    try {
      const r = await fetch('https://api.hubapi.com/crm/v3/objects/meetings/batch/read', {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ properties: ['hs_meeting_start_time'], inputs: batch.map(id => ({ id })) }),
      });
      if (!r.ok) { azDrain(r); console.error('clinician meetings', r.status); continue; }
      const j = await r.json();
      for (const mtg of (j.results || [])) {
        const st = (mtg.properties || {}).hs_meeting_start_time;
        if (st) startById[String(mtg.id)] = st;
      }
    } catch (e) { console.error('clinician meetings threw', e.message); }
  }
  for (const did in dealToMeetings) {
    const starts = dealToMeetings[did].map(id => startById[id]).filter(Boolean);
    if (starts.length) out[did] = starts;
  }
  console.log(`clinician meeting starts: resolved ${Object.keys(out).length} of ${dealIds.length} ambiguous deals`);
  return out;
}

// Eastern calendar day for a HubSpot timestamp — same rule as Daily Activity,
// and the same zone as the bounds its cohort was fetched with.
// For HubSpot DATE properties (no time): the Admin App milestones, and so Sign
// Up. HubSpot stores a date as UTC midnight, so the value IS the calendar day.
// _clnDayKey must not be used on these when they arrive as epoch ms or as an ISO
// midnight: shifting UTC midnight into Eastern lands on the PREVIOUS day, and
// every sign up would file under the day before it happened.
function _clnDateKey(v) {
  if (v == null || v === '') return null;
  const str = String(v).trim();
  const m = /^(\d{4}-\d{2}-\d{2})(?:T00:00(?::00(?:\.0+)?)?Z)?$/.exec(str);
  if (m) return m[1];
  if (/^\d+$/.test(str)) {
    const d = new Date(parseInt(str));
    return isNaN(d.getTime()) ? null : d.toISOString().slice(0, 10);
  }
  return _clnDayKey(str);
}
// SIGN UP, one rule for every consumer (composition, trend, Key Metrics, goal).
// The Admin App only started writing Clinician Credentials Complete on
// 2026-10-20, so before that the old definition still applies (Alex,
// 2026-10-27):
//   * contact created BEFORE the cutover whose deal has a kickoff call booked
//     -> a sign up on the contact's create day, exactly what the dashboard
//        counted at the time, so historical periods keep their numbers
//   * otherwise, credentials completed -> a sign up on that day
// One date per person, never two: a clinician who booked a call in early
// October and then completed credentials on the 22nd is October's old-rule sign
// up, not counted again on the 22nd. Returns a 'YYYY-MM-DD' or null.
const CLN_SIGNUP_CUTOVER = '2026-10-20';
function clnSignUpKey(cp, dp) {
  const ck = _clnDayKey((cp || {}).createdate);
  if (ck && ck < CLN_SIGNUP_CUTOVER && ((dp || {}).clinician_meeting_booked_date || '').trim()) return ck;
  return _clnDateKey((cp || {}).clinician_credentials_completed);
}
function _clnDayKey(v) {
  if (!v) return null;
  const str = String(v);
  if (/^\d{4}-\d{2}-\d{2}$/.test(str)) return str;
  const t = /^\d+$/.test(str) ? parseInt(str) : new Date(str).getTime();
  if (isNaN(t)) return null;
  const d = new Date(t + etOff(new Date(t)) * 3600000);
  return `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, '0')}-${String(d.getUTCDate()).padStart(2, '0')}`;
}
// owner id → name for the Deal Rep column. Paged; failures degrade to ids.
async function fetchClinicianOwners(token) {
  const map = {};
  try {
    let after = '';
    for (let i = 0; i < 5; i++) {
      const url = 'https://api.hubapi.com/crm/v3/owners?limit=100' + (after ? '&after=' + after : '');
      const r = await fetch(url, { headers: { Authorization: `Bearer ${token}` } });
      if (!r.ok) { azDrain(r); break; }
      const j = await r.json();
      for (const o of (j.results || [])) {
        const nm = [o.firstName, o.lastName].filter(Boolean).join(' ').trim() || o.email || String(o.id);
        map[String(o.id)] = nm;
      }
      after = j.paging && j.paging.next && j.paging.next.after;
      if (!after) break;
    }
  } catch (e) { console.error('clinician owners:', e.message); }
  return map;
}

// Flat row per deal for the All Clinicians table. Uses the RAW cohort (no
// future-meeting exclusion) — a data table should list everything in the window.
function buildClinicianTable(deals, contactsByDeal, ownerMap, meetingStarts) {
  const stageLabel = {};
  for (const st of CLINICIAN_STAGES) stageLabel[st.id] = st.label;
  // (OLD) stages still hold deals; without these they render as a raw stage id.
  for (const st of CLINICIAN_OLD_STAGES) stageLabel[st.id] = st.label;
  stageLabel[CLINICIAN_STAGE_NO_SHOW] = 'No Show';
  stageLabel[CLINICIAN_STAGE_NOT_A_FIT] = 'Not a Fit';
  return deals.map(d => {
    const p = d.properties || {}, c = contactsByDeal[d.id] || {};
    const stage = (p.dealstage || '').trim();
    return {
      dealId: String(d.id),
      contactId: c.__cid || null,
      dealName: p.dealname || '(no name)',
      contactName: [c.firstname, c.lastname].filter(Boolean).join(' ').trim() || c.email || '',
      stage, stageLabel: stageLabel[stage] || stage || '\u2014',
      // Workflow Type column. `workflow` is the raw HubSpot value (blank on
      // older deals); workflowShort is the pill label the table renders.
      workflow: (p.clinician_workflow || '').trim(),
      workflowShort: CLINICIAN_FLOW_SHORT[clinicianFlowOf(p)] || '',
      // Call Scheduled. One definition, two tables. 'na' for the Field Rep
      // workflow: those clinicians are signed up in person, so there is no call
      // to book and an absent date is not a gap. Semantic token, not a glyph —
      // the tables decide how to draw it.
      callScheduled: (CLINICIAN_FLOW_SHORT[clinicianFlowOf(p)] === 'Field')
        ? 'na'
        : ((p.clinician_meeting_booked_date || '').trim() ? 'yes' : 'no'),
      rep: ownerMap[String(p.hubspot_owner_id || '')] || '',
      formVsDemo: clinicianFormVsDemo(p, (meetingStarts || {})[d.id]),
      createdate: p.createdate || '',
      bookedDate: p.clinician_meeting_booked_date || '',
      meetingDate: p.clinician_meeting_date || '',
      attendance: (p.clinician_attendance_status || '').trim(),
      qualification: (p.clinician_qualification_outcome || '').trim(),
      specialty: c.clinician_specialty || '', clinicianType: c.clinician_type || '',
      npi: c.npi_number || '', message: c.message || '',
      referral: c.clinician_referral_source || '',
      photoStatus: c.photo_verification_status || '', credStatus: c.medical_degree_status || '',
      address: c.address || '', city: c.city || '',
      state: c.contact_state || '', zip: c.zip_code || '',
      proofLink: c.proof_link || '',
      samplePrefs: c.sample_preferences_notes || '',
      samplesArrival: c.samples_arrival_date || '', samplesTracking: c.samples_tracking_number || '',
      samplesCount: c.number_of_samples_shipped || '', whichSamples: c.which_samples_shipped || '',
      // Blank stays blank: "never recorded" and "recorded as 0" are different
      // states, and the renderer turns '' into an em-dash like every other
      // contact-sourced column.
      reviewsSubmitted: (c.reviews_submitted == null || c.reviews_submitted === '') ? '' : c.reviews_submitted,
      // Admin App milestones, as 'YYYY-MM-DD' calendar days (see _clnDateKey).
      ...Object.fromEntries(CLN_APP_MILESTONES.map(([k, prop]) => [k, _clnDateKey(c[prop]) || ''])),
      eligibleSamples: (c.eligible_samples || '').trim(),
      discountStoreUrl: c.clinician_discount_store_url || '', reviewLink: c.clinician_review_link || '',
      // Semicolon-separated multi-picks in HubSpot, shipped as the raw string.
      healthBrandPrefs: c.clinician_health_brand_preferences || '',
      productCategoryPrefs: c.clinician_product_category_preferences || '',
      // The CONTACT's "Clinician Meeting Booked Date" (clinician_app_review), a
      // datetime -- not the deal's bookedDate above, which shares its label.
      // Reduced to its EASTERN day here: the table's date formatter reads UTC,
      // which is right for DATE properties and a day late for an evening booking.
      appMeetingBooked: _clnDayKey(c.clinician_app_review) || '',
      gender: c.gender || '',
      yearsExperience: (c.years_of_experience == null || c.years_of_experience === '') ? '' : c.years_of_experience,
      signupLink: c.clinician_signup_link || '',
      utmSource: c.utm_source || p.utm_source || '', utmMedium: c.utm_medium || p.utm_medium || '',
      utmCampaign: c.utm_campaign || p.utm_campaign || '',
    };
  });
}

// clinician_type carries short and long spellings of the same role (MD and DO
// beside the legacy MD/DO since 2026-09-11; NP, PA and RDN likewise). The
// Acquisition Type pie counts each group as one slice, under the same names the
// Trend Analysis Clinician Type dropdown uses (CLN_TR_DIMS.type.groups in
// dashboard.html -- t_cln.js asserts the two lists match).
// The RDN value uses a CURLY apostrophe (U+2019), exactly as HubSpot stores it.
const CLINICIAN_TYPE_GROUPS = {
  'MD/DO': ['MD/DO', 'MD', 'DO'],
  'Nurse Practitioner': ['Nurse Practitioner', 'NP'],
  'Physician Assistant': ['Physician Assistant', 'PA'],
  'RDN': ['RDN', 'RDN with Master\u2019s Degree'],
};
// Specialty has the same problem: three old names beside the widened list's
// longer ones. Same list as CLN_TR_DIMS.spec.groups in dashboard.html.
const CLINICIAN_SPECIALTY_GROUPS = {
  'Family Medicine': ['Family Medicine', 'PCP / family medicine'],
  'Pediatrics': ['Pediatrics', 'Pediatrician'],
  'Obstetrics and Gynecology': ['Obstetrics and Gynecology', 'OB/GYN'],
};
function clinicianSpecialtyGroup(t) {
  for (const k of Object.keys(CLINICIAN_SPECIALTY_GROUPS)) if (CLINICIAN_SPECIALTY_GROUPS[k].indexOf(t) >= 0) return k;
  return t;
}
function clinicianTypeGroup(t) {
  for (const k of Object.keys(CLINICIAN_TYPE_GROUPS)) if (CLINICIAN_TYPE_GROUPS[k].indexOf(t) >= 0) return k;
  return t;
}
function buildClinicianComposition(deals, contactsByDeal, from, to) {
  const seen = new Set();
  const byType = {}, bySpec = {};
  const byRef = {}, byUtmS = {}, byUtmM = {}, byUtmC = {};
  // Same tallies over the window's SIGN UPS -- contacts whose Clinician
  // Credentials Complete date falls in it. The Acquisition card toggles between
  // them: "Inquiry" is everyone who arrived, "Sign Up" everyone who finished
  // credentials. Kept as a parallel tally rather than a second pass so both come
  // out of one loop. NOT a subset of the inquiries any more: see the loop.
  const subRef = {}, subUtmS = {}, subUtmM = {}, subUtmC = {}, subType = {}, subSpec = {};
  let subContacts = 0;
  // Denominators for "CPD Paid Non-Lookalikes": clinician ad spend over the full
  // submissions that spend can actually claim. Two independent tests, counted
  // separately so the card can be pointed at either without another fetch:
  //   subNonLal      -- not from a Lookalike campaign. INCLUDES organic and
  //                     untagged, which literally did not come from one.
  //   subPaidNonLal  -- also carries a paid last-click UTM. This is the one the
  //                     card divides by: dividing ad spend by an organic signup
  //                     credits the spend with something it did not buy.
  let subNonLal = 0, subPaidNonLal = 0;
  // Segment-attributed counts for the second Key Metrics row: sign ups and
  // inquiries whose utm_campaign is a Lookalike / Dermatology campaign.
  let subLal = 0, subDerm = 0, inqDerm = 0;
  // The Acquisition Specialty filter (2026-11-09): the Type and UTM mixes again,
  // per specialty, for both populations. Keys are the same grouped specialty
  // names the Specialty pie shows.
  const xInq = {}, xSub = {};
  const xBump = (X, spc, t, us, um, uc) => {
    const o = X[spc] || (X[spc] = { contacts: 0, type: {}, utmSource: {}, utmMedium: {}, utmCampaign: {} });
    o.contacts++;
    o.type[t] = (o.type[t] || 0) + 1;
    o.utmSource[us] = (o.utmSource[us] || 0) + 1;
    o.utmMedium[um] = (o.utmMedium[um] || 0) + 1;
    o.utmCampaign[uc] = (o.utmCampaign[uc] || 0) + 1;
  };
  // Exact Clinician Type x Specialty pair counts for both populations, for the
  // funnel card's filters (the capped per-specialty mixes above fold small
  // types into Other, which a filter cannot use).
  const tsInq = {}, tsSub = {};
  const byCred = {}, byPhoto = {};
  let verifContacts = 0;   // contacts CREATED in the window (verification scope)
  let contacts = 0, bookedCall = 0;
  for (const deal of deals) {
    const cp = contactsByDeal[deal.id];
    if (!cp) continue;
    const cid = cp.__cid || ('deal:' + deal.id);
    if (seen.has(cid)) continue;
    seen.add(cid);
    // TWO independent date tests, one per population:
    //   inquiry  -- the CONTACT was created in the window (unchanged)
    //   sign up  -- the person's sign up day (clnSignUpKey) falls in the window:
    //               Credentials Complete from 2026-10-20, a booked kickoff call
    //               before it
    // Sign Up is dated by its own event, not by when the contact arrived (Alex,
    // 2026-10-27), so a clinician created last month who finishes this month is
    // this month's sign up. That is why the caller hands this function the whole
    // fetched superset rather than the window's deals: the sign ups in a window
    // are not a subset of its inquiries.
    const dp = deal.properties || {};
    const ck = _clnDayKey(cp.createdate);
    const created = !(from && to) || (!!ck && ck >= from && ck <= to);
    const sk = clnSignUpKey(cp, dp);
    const signedUp = !!sk && (!(from && to) || (sk >= from && sk <= to));
    if (!created && !signedUp) continue;
    const t = clinicianTypeGroup((cp.clinician_type || '').trim() || 'Not set');
    // Acquisition. UTMs may sit on either object, so take the contact's value and
    // fall back to the deal's rather than assuming one of them.
    const pick = (k) => ((cp[k] || dp[k] || '').trim()) || 'Not set';
    const rs = (cp.clinician_referral_source || '').trim() || 'Not set';
    // utm_campaign resolved from a Meta campaign ID to its name, so the UTM
    // Campaign pie and the segment counts read one campaign as one slice.
    const _campRaw = resolveUtmCampaign(cp.utm_campaign || dp.utm_campaign || '');
    const _seg = clnCampaignSegment(_campRaw);
    const us = pick('utm_source'), um = pick('utm_medium'), uc = _campRaw || 'Not set';
    // Specialty, on the same 'Not set' fallback as type. Read here rather than in
    // the inquiry branch because the Sign Up mix needs it too.
    const sp = clinicianSpecialtyGroup((cp.clinician_specialty || '').trim() || 'Not set');
    if (created) {
      contacts++;
      tsInq[t + '|' + sp] = (tsInq[t + '|' + sp] || 0) + 1;
      if (isDermCampaignDermatologist(_seg, sp)) inqDerm++;
      xBump(xInq, sp, t, us, um, uc);
      byType[t] = (byType[t] || 0) + 1;
      bySpec[sp] = (bySpec[sp] || 0) + 1;
      byRef[rs] = (byRef[rs] || 0) + 1;
      byUtmS[us] = (byUtmS[us] || 0) + 1;
      byUtmM[um] = (byUtmM[um] || 0) + 1;
      byUtmC[uc] = (byUtmC[uc] || 0) + 1;
      // A kickoff call on the books. This WAS Sign Up until 2026-10-27; it is
      // kept as its own count because the Kick Off Calls card still reports it.
      // clinician_meeting_booked_date is the DEAL's booking field (NOT
      // clinician_meeting_date, which is the meeting day).
      if ((dp.clinician_meeting_booked_date || '').trim()) bookedCall++;
    }
    if (signedUp) {
      subContacts++;
      tsSub[t + '|' + sp] = (tsSub[t + '|' + sp] || 0) + 1;
      if (_seg === 'lal') subLal++;
      if (isDermCampaignDermatologist(_seg, sp)) subDerm++;
      xBump(xSub, sp, t, us, um, uc);
      subRef[rs] = (subRef[rs] || 0) + 1;
      subType[t] = (subType[t] || 0) + 1;
      subSpec[sp] = (subSpec[sp] || 0) + 1;
      subUtmS[us] = (subUtmS[us] || 0) + 1;
      subUtmM[um] = (subUtmM[um] || 0) + 1;
      subUtmC[uc] = (subUtmC[uc] || 0) + 1;
      // RAW utm pair, not the 'Not set'-normalised us/um above — those would
      // make every untagged contact look tagged. Same mapUtmToChannel test as
      // every other paid figure on either dashboard.
      const _rs2 = (cp.utm_source || dp.utm_source || '').trim();
      const _rm2 = (cp.utm_medium || dp.utm_medium || '').trim();
      const _lal = isLookalikeCampaign(_campRaw);
      if (!_lal) {
        subNonLal++;
        // Paid non-LAL is the CORE segment only since 2026-11-09: Dermatology
        // campaign sign ups left the denominator when Derm spend left the
        // numerator, so "Cost Per Paid Non-LAL" is core spend over core sign ups.
        if (_seg === 'core' && mapUtmToChannel(_rs2, _rm2)) subPaidNonLal++;
      }
    }
    if (!created) continue;   // verification is a property of the window's inquiries
    // Verification: medical_degree_status is labelled "Credentials Status" in HubSpot.
    // Verification only applies once there are credentials to verify — before
    // that, an earlier-stage deal would pad the mix with a meaningless
    // "Pending"/"Not set". On the rebuilt path that point is Credentials
    // Submitted (it was Meeting Happened, now an (OLD) stage — left as it was,
    // this gate matched nothing and the section went silently empty). Exits and
    // (OLD) stages are not on the path, so findIndex returns -1 and they stay out.
    const vStage = (dp.dealstage || '').trim();
    // By ID, not by array index: `vIdx >= 1` silently repointed at a different
    // stage whenever one was inserted earlier in CLINICIAN_STAGES.
    const _vFrom = CLINICIAN_STAGES.findIndex(x => x.id === CLS.CREDENTIALS_SUBMITTED);
    const vIdx = CLINICIAN_STAGES.findIndex(x => x.id === vStage);
    // Legacy deals still parked in an (OLD) stage at or past the old Meeting
    // Happened counted under the old gate, and the ones in (OLD) Form Submitted /
    // Clinician Approved are precisely clinicians with credentials awaiting or
    // through review. Dropping them would shrink the Pending slice the card
    // exists to show, for no reason to do with verification.
    const _vLegacy = [CLS.MEETING_HAPPENED, CLS.SIGNED_UP, CLS.FORM_SUBMITTED, CLS.CLINICIAN_APPROVED].indexOf(vStage) >= 0;
    if ((vIdx >= 0 && _vFrom >= 0 && vIdx >= _vFrom) || _vLegacy) {
      verifContacts++;
      const cr = (cp.medical_degree_status || '').trim() || 'Not set';
      const ph = (cp.photo_verification_status || '').trim() || 'Not set';
      byCred[cr] = (byCred[cr] || 0) + 1;
      byPhoto[ph] = (byPhoto[ph] || 0) + 1;
    }
  }
  // Largest first, but "Not set" is pinned last so it never leads the legend.
  const toList = (o) => Object.entries(o)
    .map(([label, count]) => ({ label, count }))
    .sort((a, b) => (a.label === 'Not set') - (b.label === 'Not set') || b.count - a.count);
  // Cap slice count so a high-cardinality dimension (utm_campaign especially)
  // stays readable; the remainder is rolled into one labelled bucket rather than
  // dropped, so the total still reconciles.
  const STATUS_ORDER = ['Approved', 'Pending', 'Not Approved'];
  const statusList = (o) => {
    const keys = Object.keys(o);
    const rank = (k) => { const i = STATUS_ORDER.indexOf(k); return i >= 0 ? i : (k === 'Not set' ? 99 : 50); };
    return keys.sort((a, b) => rank(a) - rank(b) || o[b] - o[a]).map(label => ({ label, count: o[label] }));
  };
  // The rolled-up remainder CARRIES its rows. Previously the tail was summed and
  // thrown away, so "Other (8 more)" was a dead end — the eight were unknowable
  // from the payload. Keeping them on the bucket lets the client expand it
  // without a second request, and costs only the rows that already existed.
  const capped = (o, max) => {
    const l = toList(o);
    if (l.length <= max) return l;
    const head = l.slice(0, max - 1);
    const tail = l.slice(max - 1);
    const rest = tail.reduce((n, x) => n + x.count, 0);
    head.push({ label: `Other (${tail.length} more)`, count: rest, children: tail });
    return head;
  };
  // Per-specialty lists, capped exactly like the page-wide pies.
  const xOut = (X) => {
    const out = {};
    for (const k of Object.keys(X)) {
      const o = X[k];
      out[k] = { contacts: o.contacts, type: capped(o.type, 9),
                 utmSource: capped(o.utmSource, 8), utmMedium: capped(o.utmMedium, 8), utmCampaign: capped(o.utmCampaign, 8) };
    }
    return out;
  };
  return {
    contacts, verifContacts,
    // 'type|spec' -> contacts, inquiries (inq) and sign ups (sub): the funnel
    // card's Clinician Type / Specialty filters sum these.
    byTypeSpec: { inq: tsInq, sub: tsSub },
    bySpecialty: xOut(xInq),
    // Inquiries attributed to a Dermatology campaign (Cost per Derm Inquiry).
    dermInquiries: inqDerm,
    // Inquiries in the window with a kickoff call booked -- the old Sign Up,
    // still what the Kick Off Calls card's "Call Scheduled" rate divides.
    bookedCall,
    // Capped at 9 = CLINICIAN_PIE_COLORS.length, so the client's i%9 can never
    // wrap. clinician_specialty has 12 options in HubSpot; the overflow rolls
    // into the expandable Other bucket rather than reusing colour 0.
    type: capped(byType, 9), specialty: capped(bySpec, 9),
    referral: capped(byRef, 9),
    // Fixed review order rather than by size, so the two charts stay comparable
    // and a status doesn't jump position as counts change.
    credentials: statusList(byCred), photoVerification: statusList(byPhoto),
    utmSource: capped(byUtmS, 8), utmMedium: capped(byUtmM, 8), utmCampaign: capped(byUtmC, 8),
    // Acquisition card, "Sign Up" mode: the same breakdowns over the
    // clinicians who completed credentials in the window.
    submission: {
      contacts: subContacts,
      // Both Lookalike-excluded denominators; see where they are counted.
      nonLookalike: subNonLal,
      paidNonLookalike: subPaidNonLal,
      // Sign ups attributed to a Lookalike / Dermatology campaign.
      lookalike: subLal, derm: subDerm,
      bySpecialty: xOut(xSub),
      referral: capped(subRef, 9),
      type: capped(subType, 9),
      specialty: capped(subSpec, 9),
      utmSource: capped(subUtmS, 8), utmMedium: capped(subUtmM, 8), utmCampaign: capped(subUtmC, 8),
    },
  };
}

// Stages a deal has "ever reached" -- lifted verbatim out of buildClinicianFunnel
// (2026-11-10) so the Skincare Dashboard's dermatologist funnel uses the SAME
// rule: HubSpot keeps only a deal's CURRENT stage, so reached = a stage's entry
// stamp, or standing at/beyond it on the deal's own path. Every comment that
// explains the rule stays with it below. Returns {flow, seqIds, reachedIds}.
function clinicianReached(p) {
  const cur = (p.dealstage || '').trim();
  const flow = clinicianFlowOf(p);
  const seqIds = CLINICIAN_FLOWS[flow].stages;
  const posInSeq = seqIds.indexOf(cur);
  // Seed at 0: the deal was created into its own flow's first stage, so it has
  // entered at least that. (Meeting Scheduled, Clinician Inquiry and the two
  // exit stages carry no hs_v2_date_entered_* property at all, so there is no
  // stamp to find for the demo path's opener.)
  // Seed at 0 only when the current stage is one we can actually place: on the
  // deal's own path, one of its exits, or blank. An UNRECOGNISED stage id (one
  // added in HubSpot after this list was verified) is not evidence of anything,
  // and seeding it would silently assert a stage the deal may never have walked
  // — which matters most for the Field Rep flow, whose sequence is still ASSUMED.
  // An (OLD) stage is not in CLINICIAN_ALL_STAGE_IDS, so a deal parked in one
  // is not seeded either: it sits in the side bucket, and is credited with a
  // path stage only where HubSpot actually stamped it.
  const _curKnown = !cur || posInSeq >= 0
    || (CLINICIAN_FLOWS[flow].exits || []).indexOf(cur) >= 0
    || CLINICIAN_ALL_STAGE_IDS.indexOf(cur) >= 0;
  let maxIdx = _curKnown ? Math.max(posInSeq, 0) : posInSeq;
  seqIds.forEach((id, i) => { if (i > maxIdx && clnEnteredAt(p, id)) maxIdx = i; });
  const reachedIds = new Set();
  // LEGACY deals -- created before the 2026-10-20 rebuild -- walked a DIFFERENT
  // pipeline, so the fill may only run along the stages that existed then:
  // Call Scheduled (it was Fully Onboarded), Sample Shipped and Review
  // Submitted, in that order. A legacy deal stamped into Review is credited
  // with Sample Shipped even without a Sample stamp -- nobody reviews a sample
  // they were never shipped, and 31 such deals sat in Review on 2026-10-28.
  // The five stages the rebuild ADDED (Video Watched, Practice Details,
  // Preferences, Credentials Submitted, Call Happened) are never filled for a
  // legacy deal: they did not exist when it onboarded, and filling them
  // credited 220-270 legacy deals per stage with steps none of them took
  // (All Time, 2026-10-28: Credentials Submitted read 745 against 478 that
  // entered it). A legacy deal counts for one of those only with a stamp, or
  // by standing in it now -- which a bulk re-stage on 2026-10-28 did to 115.
  // Consequence, deliberate: Call Scheduled can exceed Credentials Submitted,
  // because 187 deals entered it as Fully Onboarded; fromPrev keeps the
  // stage-to-stage conversion an honest share.
  // New-path deals keep the full fill: their path IS sequential, and it only
  // papers over the odd missing stamp (about one deal per stage).
  const _legacy = (_clnDayKey(p.createdate) || '') < CLINICIAN_PATH_FROM;
  if (_legacy) {
    seqIds.forEach((id, i) => {
      if (i === posInSeq || clnEnteredAt(p, id)
          || (CLINICIAN_LEGACY_ERA.has(id) && i <= maxIdx)) reachedIds.add(id);
    });
  } else {
    seqIds.forEach((id, i) => { if (i <= maxIdx) reachedIds.add(id); });
  }
  for (const st of CLINICIAN_STAGES) {
    if (!seqIds.includes(st.id) && clnEnteredAt(p, st.id)) reachedIds.add(st.id);
  }
  // A deal is standing in its current stage, so it has by definition reached
  // it. Without this the renderer's implicit invariant (reachedCount >= count)
  // breaks for an OFF-PATH current stage: a Virtual or Field deal sitting in
  // Meeting Scheduled is counted by curOf but never by cntOf — Meeting
  // Scheduled is off its flow AND has no stamp property to find — so the bar
  // rendered "0 reached · 3 here now" as an empty 2%-wide sliver. Exits are
  // excluded: they are counted by current stage in their own list, and are
  // not funnel stages.
  if (cur && CLINICIAN_STAGES.some(st => st.id === cur)) reachedIds.add(cur);
  return { flow, seqIds, reachedIds };
}
function buildClinicianFunnel(deals, contactsByDeal, meetingStarts, opts) {
  const _ms = (v) => { if (!v) return NaN; return /^\d+$/.test(String(v)) ? parseInt(v) : new Date(v).getTime(); };
  // A deal "reached" a stage if HubSpot stamped its entered-date; fall back to
  // the current stage's position so deals predating stage tracking still count.
  // No future-meeting exclusion any more (2026-10-27). It existed for the old
  // Meeting Scheduled bar and Show Rate: a meeting not yet held had not had its
  // chance to happen. On the rebuilt path a future meeting date is exactly what a
  // deal WAITING in Call Scheduled carries, so the exclusion removed every booked
  // kickoff call from the whole funnel -- Call Scheduled's "here now" read near
  // zero by construction, and those deals vanished from every intake stage too.
  // excludedFuture stays in the payload, at 0, for the caption that reads it.
  const excludedFuture = 0;
  const rows = deals.map(d => {
    const p = d.properties || {};
    const cur = (p.dealstage || '').trim();
    // "Ever reached" per stage id.
    //
    // These stages are STRICTLY SEQUENTIAL — a clinician cannot submit a 2nd
    // review without having submitted a 1st, cannot submit a 1st without a
    // sample shipped, and cannot be shipped a sample without being fully
    // onboarded. Nobody skips. So "reached" is the monotonic closure of the
    // furthest point on the deal's own flow path we can demonstrate: take the
    // highest index evidenced by EITHER the current stage OR any stage HubSpot
    // stamped, then credit everything at or below it.
    //
    // The old version closed over the CURRENT stage only, which left two holes:
    //   • a deal now sitting in an exit stage (No Show / Not a Fit) has no
    //     position on the path at all, so it got no backfill and counted only
    //     for whatever stamps happened to exist
    //   • a deal stamped at 3rd+ Review but missing its 2nd Review stamp (stage
    //     jumps from imports and automation do this) counted for 3rd+ and not
    //     2nd — a funnel that widens as it descends
    //
    // The closure runs over the deal's OWN flow sequence, never the full stage
    // list: a Virtual Onboarding deal at Fully Onboarded must not be credited
    // with Meeting Scheduled / Meeting Happened / Signed Up / Clinician
    // Approved, which are not on its path. Off-path stages count only when
    // HubSpot actually stamped them, and never drag the closure with them.
    const { flow, seqIds, reachedIds } = clinicianReached(p);
    const cp = contactsByDeal[d.id] || {};
    return {
      cur, flow, reachedIds,
      // Contact identity + review count travel with the row so seg() can total
      // reviews for whatever flow/type slice the card is showing. HubSpot returns
      // number properties as STRINGS ('3', not 3), so this must be parsed — a
      // bare += would concatenate them.
      cid: cp.__cid || ('deal:' + d.id),
      hasContact: !!cp.__cid,
      reviews: (function(){ const n = parseFloat(cp.reviews_submitted); return isNaN(n) ? 0 : n; })(),
      fvd: clinicianFormVsDemo(p, (meetingStarts || {})[d.id]),
      // Whether a call is actually on the books. Same property the All Clinicians
      // "Call Scheduled" column reads, so the funnel stat and that column can
      // never disagree about who has booked.
      hasBookedCall: !!(p.clinician_meeting_booked_date || '').trim(),
      att: (p.clinician_attendance_status || '').trim(),
      qual: (p.clinician_qualification_outcome || '').trim(),
      type: (cp.clinician_type || '').trim(),
      // Grouped Clinician Type and Specialty, the funnel card's two filters
      // (2026-11-12). Same grouping and 'Not set' fallback as Acquisition.
      tg: clinicianTypeGroup((cp.clinician_type || '').trim() || 'Not set'),
      sg: clinicianSpecialtyGroup((cp.clinician_specialty || '').trim() || 'Not set'),
      // Velocity endpoints. hs_v2_date_entered_* is HubSpot's stage-entry stamp;
      // fall back to the meeting date / createdate for deals that predate stage
      // tracking, otherwise velocity silently reports nothing.
      tMS: (function(){ const a=_ms(clnPathStartAt(p, seqIds)); if(!isNaN(a))return a;
                        const b=_ms(p.clinician_meeting_date); if(!isNaN(b))return b;
                        return _ms(p.createdate); })(),
      tFO: _ms(clnEnteredAt(p, CLINICIAN_STAGE_FULLY_ONBOARDED)),
      // True when the start time is TRUSTWORTHY: a real stamp, or a first stage
      // that has no stamp property at all (where createdate IS the canonical
      // evidence). Using clnPathStartAt here made this always true — createdate
      // is set on every deal — which silently collapsed velocityStamped into
      // hasEnteredFO and stopped it flagging deals with a missing start.
      hasEnteredMS: !!clnEnteredAt(p, seqIds[0]) || !clnEnteredProp(seqIds[0]),
      hasEnteredFO: !!clnEnteredAt(p, CLINICIAN_STAGE_FULLY_ONBOARDED),
    };
  });

  // flowKey: 'both' (every deal, full stage list) | 'demo' | 'virtual'.
  // For a single flow the row set is narrowed to that flow AND the stage list
  // becomes that flow's own sequence, so its conversion rates are computed over
  // a path deals actually walk. Every count is looked up by stage id — never by
  // array position — so inserting a stage can't silently repoint a rate.
  const seg = (pred, flowKey) => {
    flowKey = flowKey || 'both';
    const stageList = flowKey === 'both'
      ? CLINICIAN_STAGES.slice()
      : CLINICIAN_FLOWS[flowKey].stages.map(id => CLINICIAN_STAGES.find(x => x.id === id)).filter(Boolean);
    const rs = rows.filter(r => pred(r) && (flowKey === 'both' || r.flow === flowKey));
    // Total Reviews Submitted for this slice. Deduped by contact id — one
    // clinician holding two deals is one person, and fetchClinicianContacts maps
    // both deals to the SAME contact record, so an undeduped sum would double
    // their reviews. Same idiom as buildClinicianDaily / buildClinicianComposition.
    // NOTE: reviews_submitted is a LIFETIME running total on the contact with no
    // timestamp, so this is a lifetime figure for the cohort — it is NOT scoped
    // to the selected window and cannot be, from this property.
    let reviewsTotal = 0, reviewsContacts = 0, reviewsNoContact = 0;
    {
      const seenCid = new Set();
      for (const r of rs) {
        if (seenCid.has(r.cid)) continue;
        seenCid.add(r.cid);
        if (!r.hasContact) { reviewsNoContact++; continue; }
        if (r.reviews > 0) { reviewsTotal += r.reviews; reviewsContacts++; }
      }
    }
    const has = (id) => stageList.some(st => st.id === id);
    // Funnel bars show deals CURRENTLY in each stage (per Alex).
    const curOf = (id) => rs.filter(r => r.cur === id).length;
    // Rates stay on "ever reached" — a current-stage denominator would exclude
    // everyone who already progressed, making show/close rates read far too low.
    const cntOf = (id) => rs.filter(r => r.reachedIds.has(id)).length;
    // No Show excludes anyone whose attendance was Rescheduled (they were
    // re-booked, not a no-show).
    const isCancelled = (r) => /cancelled before demo/i.test(r.att);
    // Every meeting-based rate must draw its numerator and denominator from the
    // SAME population. In the combined ('both') view `rs` spans all three flows,
    // but ONLY the demo flow walks meeting stages — so counting a numerator
    // across every flow over a demo-only denominator produced readings like
    // "Close Rate 467.6% · 159 / 34". Restrict these to the rows that actually
    // walk meetings; the funnel bars and the exits list keep the full `rs`.
    const rsMeet = rs.filter(r => {
      const f = CLINICIAN_FLOWS[r.flow];
      return !!f && f.stages.indexOf(CLS.MEETING_HAPPENED) >= 0;
    });
    const cntIn = (rows, id) => rows.filter(r => r.reachedIds.has(id)).length;
    const noShow = rsMeet.filter(r => r.cur === CLINICIAN_STAGE_NO_SHOW && !/rescheduled/i.test(r.att)).length;
    const notAFit = rsMeet.filter(r => r.cur === CLINICIAN_STAGE_NOT_A_FIT).length;
    // Disqualifications exclude anyone cancelled before the demo — they were
    // pruned, never assessed, so counting them as disqualified overstates it.
    const notAFitQual = rsMeet.filter(r => r.cur === CLINICIAN_STAGE_NOT_A_FIT && !isCancelled(r)).length;
    const cancelled = rsMeet.filter(isCancelled).length;
    const pct = (n, d) => (d > 0 ? (n / d) * 100 : null);
    const mh = cntIn(rsMeet, CLS.MEETING_HAPPENED);
    const msReached = cntIn(rsMeet, CLS.MEETING_SCHEDULED);
    const fsMeet = cntIn(rsMeet, CLS.FORM_SUBMITTED);
    // Form-before-demo. Denominator is the rows where the question is ANSWERABLE
    // (a form stamp and a demo date both exist), not every row — otherwise the
    // rate is diluted by deals that never submitted or have no demo booked, and
    // it would read as a share of the whole cohort rather than of the comparable
    // ones. Same rsMeet population as Show Rate, which it sits under.
    const fvdAnswerable = rsMeet.filter(r => r.fvd === 'Before' || r.fvd === 'Same Day' || r.fvd === 'After').length;
    const fvdBefore = rsMeet.filter(r => r.fvd === 'Before').length;
    // Full mix for the Verification Funnel's pie. Same rsMeet rows as the stat
    // above — DEAL-based and demo-flow — so the two figures now reconcile instead
    // of quoting different denominators for the same metric. Fixed pipeline
    // order, and empty slices dropped.
    const _fvdTally = {};
    for (const r of rsMeet) { const k = r.fvd || 'Not set'; _fvdTally[k] = (_fvdTally[k] || 0) + 1; }
    // 'Not set' is deliberately NOT a slice. Those deals have no form stamp or no
    // demo date, so they carry no before/after answer — showing them as a wedge
    // made a third of the chart mean "we can't tell". Dropping it makes the pie
    // exactly the comparable population, so its total now equals the Form
    // Submitted Before Demo denominator and its Before slice equals that
    // numerator. The excluded count is still tallied above if it is ever needed.
    const fvdDist = ['Before', 'Same Day', 'After']
      .map(label => ({ label, count: _fvdTally[label] || 0 }))
      .filter(x => x.count > 0);
    // Two different "supposed to occur" sets, per spec:
    //   no-show  → reached Meeting Happened + No Show
    //   prune    → reached Meeting Happened + No Show + Not a Fit
    const supposedNS = mh + noShow;
    const supposedPrune = mh + noShow + notAFit;
    const vel = rs.filter(r => !isNaN(r.tMS) && !isNaN(r.tFO) && r.tFO >= r.tMS).map(r => (r.tFO - r.tMS) / 86400000);
    // Meeting-based rates are meaningless for a flow with no meeting stages, so
    // they report null rather than a number computed on a zero denominator.
    const hasMeeting = has(CLS.MEETING_HAPPENED);
    // "Stuck in Clinician Approved": of everyone who EVER reached Clinician
    // Approved, how many are STILL sitting there instead of moving on. curOf is a
    // current-stage snapshot and cntOf is ever-reached, so this is a stall rate,
    // not a conversion rate -- it goes DOWN as the backlog clears, and a high
    // number means work is piling up at approval.
    // Gated on the flow actually containing the stage: it is in both the demo and
    // virtual paths, so this reports for either, and null for a flow without it.
    // "No Call Scheduled Yet": deals where a call IS expected but no
    // clinician_meeting_booked_date exists yet.
    // Field Rep signups are excluded from BOTH sides. No call is booked for that
    // workflow, so counting them as "not yet scheduled" would be counting an
    // absence that is by design -- the same reason the All Clinicians column
    // renders them "Field Signup" instead of a red X. This matters most in the
    // combined view, where field rows would otherwise inflate the rate.
    // Expect this to read near 0% for the demo flow: those deals enter AT Meeting
    // Scheduled, so a booked date is implicit. It is the VIRTUAL flow where the
    // call is a separate step and this number is the real signal.
    // VIRTUAL-FLOW ONLY (per Alex, 2026-09-08). Both of these describe problems
    // specific to the virtual path -- a call that must be booked as its own step,
    // and the approval queue ahead of onboarding -- so the POPULATION is scoped
    // here rather than the render being gated. Consequences of doing it this way:
    //   * on the Demo pill there are no virtual rows, so both report null and
    //     render as an em-dash, which reads correctly as "not applicable";
    //   * in the combined view they still report the virtual number, and the
    //     client labels them "Virtual flow only" so that is not mistaken for the
    //     whole population.
    // Scoping to virtual also subsumes the old Field exclusion: a field row can
    // never be virtual, so it cannot inflate either denominator.
    const vRows = rs.filter(r => r.flow === 'virtual');
    const vCur = (id) => vRows.filter(r => r.cur === id).length;
    const vCnt = (id) => vRows.filter(r => r.reachedIds.has(id)).length;
    const noCallYet = vRows.filter(r => !r.hasBookedCall).length;
    const caReached = vCnt(CLS.CLINICIAN_APPROVED);
    const caStuck = vCur(CLS.CLINICIAN_APPROVED);
    const hasNoShowExit = flowKey === 'both' || CLINICIAN_FLOWS[flowKey].exits.indexOf(CLINICIAN_STAGE_NO_SHOW) >= 0;
    const exitDefs = flowKey === 'both'
      ? [{ label: 'No Show', id: CLINICIAN_STAGE_NO_SHOW }, { label: 'Not a Fit', id: CLINICIAN_STAGE_NOT_A_FIT }]
      : CLINICIAN_FLOWS[flowKey].exits.map(id => ({ id, label: id === CLINICIAN_STAGE_NO_SHOW ? 'No Show' : 'Not a Fit' }));
    return {
      total: rs.length,
      flow: flowKey,
      flowLabel: flowKey === 'both' ? 'Both Flows' : CLINICIAN_FLOWS[flowKey].label,
      funnel: stageList.map((st, i) => {
        const nextId = i < stageList.length - 1 ? stageList[i + 1].id : null;
        return {
          id: st.id, label: st.label, count: curOf(st.id), reachedCount: cntOf(st.id),
          // Of the deals that reached the PREVIOUS stage, how many reached this
          // one. A ratio of the two reached counts is not a conversion once legacy
          // deals are credited only with what they did: 698 Call Scheduled over 478
          // Credentials Submitted read 146%. The intersection cannot pass 100%.
          ...(function(){
            if (!i) return { fromPrevNum: null, fromPrevDen: null, fromPrevPct: null };
            const prevId = stageList[i - 1].id;
            const den = rs.filter(r => r.reachedIds.has(prevId));
            const num = den.filter(r => r.reachedIds.has(st.id)).length;
            return { fromPrevNum: num, fromPrevDen: den.length, fromPrevPct: pct(num, den.length) };
          })(),
          // Conversion uses EVER-REACHED counts so it reads as a true funnel; the
          // bar itself still shows current stage.
          //
          // In the combined ('both') view the rendered list interleaves THREE
          // different paths, so adjacent entries are often not consecutive for
          // any actual deal — Clinician Inquiry (virtual-only) sits directly
          // above Signed Up (demo-only), and dividing one population by the
          // other produced pills reading 200%. A conversion is only meaningful
          // among deals whose own flow walks BOTH stages, so that is the
          // population it is computed over. For a single-flow view every row
          // qualifies and this is identical to the old behaviour; in the
          // combined view a pair no flow walks together has no denominator and
          // honestly reports nothing rather than a fabricated percentage.
          ...(function(){
            if (!nextId) return { convToNext: null, convNum: null, convDenom: cntOf(st.id) };
            const elig = rs.filter(r => {
              const f = CLINICIAN_FLOWS[r.flow];
              return !!f && f.stages.indexOf(st.id) >= 0 && f.stages.indexOf(nextId) >= 0;
            });
            const den = cntIn(elig, st.id), num = cntIn(elig, nextId);
            return { convToNext: pct(num, den), convNum: num, convDenom: den };
          })(),
        };
      }),
      exits: exitDefs.map(e => ({ label: e.label, count: rs.filter(r => r.cur === e.id).length })),
      // The side bucket: deals still parked in a pre-rebuild "(OLD)" stage. A
      // current-stage snapshot only -- these stages are off the path, so they
      // have no reached count and no conversion, and the deals in them are not
      // credited with any path stage unless HubSpot stamped one.
      oldStages: CLINICIAN_OLD_STAGES.map(o => ({ id: o.id, label: o.label, count: rs.filter(r => r.cur === o.id).length })),
      oldTotal: rs.filter(r => CLINICIAN_OLD_STAGE_IDS.indexOf(r.cur) >= 0).length,
      stats: {
        // Of clinicians who received samples, how many submitted their 1st review.
        reviewRate: pct(cntOf(CLS.REVIEW_1), cntOf(CLS.SAMPLE_1)),
        reviewNum: cntOf(CLS.REVIEW_1), reviewDenom: cntOf(CLS.SAMPLE_1),
        // Sum of the CONTACT property reviews_submitted across this slice.
        // Deliberately NOT the same thing as reviewNum, which counts DEALS that
        // ever reached the 1st Review Submitted stage — one clinician can submit
        // several reviews, so this normally reads higher. The UI names the source
        // so the two adjacent numbers don't look like a bug.
        reviewsSubmittedTotal: reviewsTotal,
        reviewsSubmittedContacts: reviewsContacts,
        reviewsSubmittedNoContact: reviewsNoContact,
        // pct() returns null on a zero denominator, so a segment with no virtual
        // rows (the Demo pill) yields null without needing a separate gate.
        noCallRate: pct(noCallYet, vRows.length),
        noCallNum: noCallYet, noCallDenom: vRows.length,
        stuckApprovedRate: pct(caStuck, caReached),
        stuckApprovedNum: caStuck, stuckApprovedDenom: caReached,
        showRate: hasMeeting ? pct(mh, msReached) : null,
        formBeforeDemoRate: hasMeeting ? pct(fvdBefore, fvdAnswerable) : null,
        formVsDemoDist: hasMeeting ? fvdDist : null,
        formBeforeDemoNum: hasMeeting ? fvdBefore : null,
        formBeforeDemoDenom: hasMeeting ? fvdAnswerable : null,
        closeRate: hasMeeting ? pct(fsMeet, mh) : null,
        noShowRate: hasNoShowExit ? pct(noShow, supposedNS) : null,
        disqualRate: hasMeeting ? pct(notAFitQual, mh) : null,
        pruneRate: hasMeeting ? pct(cancelled, supposedPrune) : null,
        velocityDays: vel.length ? vel.reduce((a, b) => a + b, 0) / vel.length : null,
        velocityN: vel.length,
        // Why velocity may be blank: how many deals ever reached Fully Onboarded
        // vs how many actually carry the stage timestamps it needs.
        velocityFOReached: rs.filter(r => r.reachedIds.has(CLS.FULLY_ONBOARDED)).length,
        velocityStamped: rs.filter(r => r.hasEnteredMS && r.hasEnteredFO).length,
        noShowNum: hasNoShowExit ? noShow : null, noShowDenom: hasNoShowExit ? supposedNS : null,
        disqualNum: hasMeeting ? notAFitQual : null, disqualDenom: hasMeeting ? mh : null,
        pruneNum: hasMeeting ? cancelled : null, pruneDenom: hasMeeting ? supposedPrune : null,
        notAFitAll: notAFit,
        showNum: hasMeeting ? mh : null, showDenom: hasMeeting ? msReached : null,
        closeNum: hasMeeting ? fsMeet : null, closeDenom: hasMeeting ? mh : null,
      },
    };
  };
  // Accepts the legacy combined value AND the split ones. The onboarding form
  // offers MD and DO separately, and clinician_type is being widened to match it
  // (2026-09-11), so a signup writing 'MD' must still land in the MD/DO segment.
  // Historical records hold 'MD/DO', so all three have to match.
  const isMD = (t) => /^(md|do|md\/do)$/i.test((t || '').trim());
  // Top level stays the combined view so existing consumers are unchanged;
  // byFlow carries the same three type segments computed per workflow, which is
  // what the funnel card's flow toggle reads.
  const flowSegs = (fk) => ({
    all: seg(() => true, fk),
    mddo: seg(r => isMD(r.type), fk),
    nonmddo: seg(r => !isMD(r.type), fk),
  });
  const flowCounts = {};
  for (const k of Object.keys(CLINICIAN_FLOWS)) flowCounts[k] = rows.filter(r => r.flow === k).length;
  // Onboarding conversion by ENTRY PATH — the one comparison the flow pills
  // cannot make, because each pill scopes every stat to a single flow:
  //   old (Demo)    enters at Meeting Scheduled
  //   new (Virtual) enters at Clinician Inquiry
  // Each rate divides Fully Onboarded by that flow's OWN entry stage, both
  // ever-reached, so the two are like-for-like even though the flows walk stage
  // sequences of different lengths (10 stages vs 7).
  //
  // Field Rep is reported SEPARATELY rather than folded into "came through
  // Clinician Inquiry". It does enter at that same stage, but it is a different
  // acquisition motion — a rep signing someone up in person, not inbound — so
  // merging it would move the new-flow rate for reasons unrelated to the inbound
  // funnel. Its own stage sequence is still the ASSUMED one (see CLINICIAN_FLOWS),
  // which is a second reason not to blend it into a headline number.
  const _fcPct = (n, d) => (d > 0 ? (n / d) * 100 : null);
  const flowConv = (k) => {
    const f = CLINICIAN_FLOWS[k];
    if (!f) return null;
    const entryId = f.stages[0];
    const inFlow = rows.filter(r => r.flow === k);
    const den = inFlow.filter(r => r.reachedIds.has(entryId)).length;
    const num = inFlow.filter(r => r.reachedIds.has(CLS.FULLY_ONBOARDED)).length;
    const entry = CLINICIAN_STAGES.find(x => x.id === entryId);
    return {
      key: k, label: f.label, short: CLINICIAN_FLOW_SHORT[k] || k,
      entryLabel: (entry && entry.label) || '',
      rate: _fcPct(num, den), num, den,
      // Exposed so a gap between "deals in this flow" and "deals that reached its
      // entry stage" is visible rather than quietly shrinking the denominator.
      deals: inFlow.length,
    };
  };
  const _fcOld = flowConv('demo'), _fcNew = flowConv('virtual');
  // Field is intentionally NOT in the old-vs-new PAIR (removed 2026-09-08). It has
  // its own segment under byFlow and its own pill on the funnel card; it just does
  // not belong in a two-way read. flowConv stays generic so it can be added back
  // with one key.
  //
  // The roll-up is the two INBOUND paths only — Demo + Virtual. Field Rep was
  // dropped from it on 2026-09-15 (Alex), for the same reason it is not in the
  // old-vs-new pair: a rep signing someone up in person is a different motion, and
  // its stage sequence is still the ASSUMED one, so folding it into a headline
  // rate moved that rate for reasons unrelated to the inbound funnel this strip
  // compares. Field still has its own pill and its own byFlow segment.
  //
  // Summing each flow's own numerator and denominator is what makes the two
  // comparable — they enter at different stages, so there is no single entry stage
  // to divide by.
  //
  // INVARIANT, now that it is a true roll-up of exactly the two rates beside it:
  // this rate must land between them (inclusive). If it ever falls outside that
  // range, the parts and the whole disagree and something upstream is wrong.
  const FC_ROLLUP_FLOWS = ['demo', 'virtual'];
  const _fcAll = (function () {
    let num = 0, den = 0, deals = 0;
    for (const k of FC_ROLLUP_FLOWS) {
      const c = flowConv(k);
      if (!c) continue;
      num += c.num; den += c.den; deals += c.deals;
    }
    return {
      key: 'all', label: 'Demo + Virtual', short: 'Demo + Virtual',
      entryLabel: "each flow's own entry stage",
      rate: _fcPct(num, den), num, den, deals,
    };
  })();
  const flowCompare = {
    all: _fcAll, old: _fcOld, new: _fcNew,
    deltaPp: (_fcOld && _fcNew && _fcOld.rate != null && _fcNew.rate != null)
      ? _fcNew.rate - _fcOld.rate : null,
  };
  console.log(`Clinician flows: ${Object.keys(flowCounts).map(k => k + '=' + flowCounts[k]).join(' ')}`);
  // The funnel card's Clinician Type x Specialty filters (2026-11-12): one
  // combined-flow segment per type, per specialty, and per type+specialty pair
  // that has any deals, keyed 'type|spec' with '*' for "all". Only when the
  // caller asks (opts.splits): the per-window trend passes do not need them.
  // The option lists ride along, largest first, 'Not set' last.
  let byTS = null, tsOpts = null;
  if (opts && opts.splits) {
    const tally = (k) => { const o = {}; for (const r of rows) o[r[k]] = (o[r[k]] || 0) + 1; return o; };
    const order = (o) => Object.keys(o).sort((a, b) => (a === 'Not set') - (b === 'Not set') || o[b] - o[a] || (a < b ? -1 : 1));
    const tC = tally('tg'), sC = tally('sg');
    tsOpts = { types: order(tC).map(k => ({ k, n: tC[k] })), specs: order(sC).map(k => ({ k, n: sC[k] })) };
    byTS = {};
    for (const t of Object.keys(tC)) byTS[t + '|*'] = seg(r => r.tg === t, 'both');
    for (const sp of Object.keys(sC)) byTS['*|' + sp] = seg(r => r.sg === sp, 'both');
    const pairs = new Set(rows.map(r => r.tg + '|' + r.sg));
    for (const k of pairs) { const [t, sp] = k.split('|'); byTS[k] = seg(r => r.tg === t && r.sg === sp, 'both'); }
  }
  return {
    byTS, tsOpts,
    all: seg(() => true, 'both'),
    mddo: seg(r => isMD(r.type), 'both'),
    nonmddo: seg(r => !isMD(r.type), 'both'),
    byFlow: Object.fromEntries(Object.keys(CLINICIAN_FLOWS).map(k => [k, flowSegs(k)])),
    // Flow-invariant: computed from every row, not the selected segment.
    flowCompare,
    flowMeta: Object.fromEntries(Object.keys(CLINICIAN_FLOWS).map(k => [k, {
      label: CLINICIAN_FLOWS[k].label,
      short: CLINICIAN_FLOW_SHORT[k] || k,
      count: flowCounts[k],
      stageOrder: CLINICIAN_FLOWS[k].stages.map(id => (CLINICIAN_STAGES.find(x => x.id === id) || {}).label),
    }])),
    rows: rows.map(r => ({ qual: r.qual, att: r.att, type: r.type, flow: r.flow })),
    stageOrder: CLINICIAN_STAGES.map(x => x.label),
    contactsMatched: Object.keys(contactsByDeal).length,
    excludedFuture,
  };
}

// The Clinician Funnel card for one range (POST /api/clinician-funnel), lifted
// out of the route so the dashboard chat's clinician tool reads the same figures.
// body: {from, to, allTime, fresh}. Returns {status, out}.
async function processClinicianFunnel(env, body) {
  const _d = (v) => (/^\d{4}-\d{2}-\d{2}$/.test(String(v || '')) ? String(v) : null);
  // All Time ignores any from/to sent with it: it is the funnel's own
  // toggle, independent of the page's date filter by design.
  const allTime = body.allTime === true;
  const from = allTime ? CLINICIAN_ALLTIME_FROM : (_d(body.from) || CLINICIAN_HISTORY_FROM);
  const to = allTime ? fmt(todayET()) : (_d(body.to) || fmt(todayET()));
  if (to < from) return { status: 400, out: { error: 'Invalid range', detail: 'to is before from' } };
  // All Time is ~100 HubSpot calls and every one of them returns the same
  // answer for the next half hour, so it is cached. Keyed on the day and on
  // API_CACHE_VER, so neither a new day nor a payload-shape change can serve
  // a stale copy. ?fresh (the page's Refresh) bypasses it.
  const _ftCk = allTime ? ('cln_funnel_alltime_' + API_CACHE_VER + '_' + to) : null;
  if (_ftCk && !body.fresh) {
    try {
      const hit = await env.CONTENT_STORE.get(_ftCk, 'json');
      if (hit) return { status: 200, out: Object.assign(hit, { cached: true }) };
    } catch (e) { console.warn('clinician all-time cache read:', e && e.message); }
  }
  const token = env.HUBSPOT_TOKEN;
  const deals = allTime ? await fetchClinicianDealsByMonth(token, from, to)
                        : await fetchClinicianDeals(token, from, to);
  const contactsByDeal = await fetchClinicianContacts(token, deals.map(d => d.id));
  // Same same-day disambiguation as /api/clinician, or this endpoint would
  // report a different Form-vs-Demo split than the main page for one range.
  const _amb = deals.filter(d => clinicianFormVsDemo(d.properties || {}) === 'Same Day').map(d => d.id);
  const funnel = buildClinicianFunnel(deals, contactsByDeal, await fetchClinicianMeetingStarts(token, _amb), { splits: true });
  // Top-of-funnel + spend for THIS range, so all nine stages describe one span.
  const topFunnel = await fetchClinicianTopFunnel(env.WINDSOR_API_KEY, from, to);
  let clnSpend = null;
  try {
    const wr = await fetchWindsorAds(env.WINDSOR_API_KEY, wFrom(from), to);
    const a = buildClinicianAds(wr, getBudgetsForMonth(from), funnel.all && funnel.all.funnel, 0, funnel.rows || [], from, to);
    clnSpend = (a && typeof a.spend === 'number') ? a.spend : null;
  } catch (e) { console.error('Clinician funnel spend:', e && e.message); }
  // The funnel card's Inquiries row and its Kick Off Calls card read these;
  // without them an All Time funnel would sit beside page-window numbers.
  const composition = buildClinicianComposition(deals, contactsByDeal, from, to);
  const virtualNoShow = buildClinicianVirtualNoShow(deals, from, to);
  const _out = { range: { from, to }, allTime, topFunnel, clnSpend, composition, virtualNoShow, ...funnel,
    meta: { generatedAt: new Date().toISOString(), dealsFetched: deals.length, cohortField: 'createdate' } };
  if (_ftCk) {
    try { await env.CONTENT_STORE.put(_ftCk, JSON.stringify(_out), { expirationTtl: 1800 }); }
    catch (e) { console.warn('clinician all-time cache write:', e && e.message); }
  }
  return { status: 200, out: _out };
}

function buildSignUpCohorts(allDeals, cohortMonths, ownerMap) {
  // Sign-Up Rate cohorts use a single ATTENDANCE basis for all four rates. For
  // each cohort month (date_demo_booked within month):
  //   held       = demo_attendance_status ∈ {Demo Given orig, Demo Given resched}
  //                OR dealstage = Closed Won (a won deal's demo happened)
  //   signed     = won                       (⊆ held)
  //   pctSigned  = signed ÷ held
  //   pctPending = (held − signed) ÷ held    (held demos not yet signed)
  //   pctPruned  = cancelled ÷ (held + noShow + cancelled)   (attendance)
  //   pctNoShow  = noShow ÷ (held + noShow)                  (attendance)
  //   avgDaysToClose = mean(closedate − date_demo_booked) across signed deals
  // Tier scope (all tiers vs excl. small brands) is applied by the client
  // toggle, which filters the deal shadows before recomputing — so no
  // small-brand gate lives in this default (all-tiers) build.
  // Per-rep buckets include cntCS / cntDM so the rep table can show
  // "# Contract Sent" and "# Decision Maker" columns explicitly.
  const STAGE_APPT = 'appointmentscheduled';
  const STAGE_DEMO_HAPPENED = '1084214349';
  const STAGE_DM = 'decisionmakerboughtin';
  const STAGE_CS = 'contractsent';
  const STAGE_WON = 'closedwon';
  const STAGE_NO_SHOW = '3453957850';
  const STAGE_NOT_A_FIT = '1062974581';

  // Pre-build empty month buckets
  const emptyBucket = (name) => ({
    name: name || null,
    allBooked: 0,
    cntWon: 0, cntAppt: 0, cntDemoHappened: 0, cntDM: 0, cntCS: 0,
    cntNoShow: 0, cntNotAFit: 0,
    // Attendance-based counts for the canonical % Pruned / % No-Show (settled-
    // outcome denominator), separate from the stage counts above which still
    // drive Signed / Pending columns.
    attHeld: 0, attNoShow: 0, attCancelled: 0,
    signedMrrSum: 0,
    // Pre-launch brands are filtered out from cohort metrics (matches Special #1
    // card behavior — pre-launch demos aren't qualified for sign-up tracking).
    prelaunchExcluded: 0,
    // Avg Days — three variants:
    //   daysToDemo         = date_demo_booked − hs_createdate (any deal, "To Demo")
    //   daysToClose        = closedate − date_demo_booked   (Closed Won only, "Close From Demo")
    //   daysFromCreated    = closedate − hs_createdate      (Closed Won only, "Close From Created")
    // daysToCloseSum is the back-compat name for "From Booked".
    daysToCloseSum: 0, daysToCloseN: 0,
    daysFromCreatedSum: 0, daysFromCreatedN: 0,
    daysToDemoSum: 0, daysToDemoN: 0,
  });
  const buckets = {};
  for (const cm of cohortMonths) {
    // signedByWebTraffic — bucket Closed Won deals by web-traffic tier for the
    // pie chart on each cohort. Cohort-level only (not tracked per rep).
    // dealShadows — minimal per-deal data so the client can recompute cohort
    // metrics when the user filters by Demo Date (instant in-cohort filter).
    buckets[cm.label] = { period: cm, ...emptyBucket(), byRep: {}, signedByWebTraffic: {}, dealShadows: [] };
  }
  // Robust parse for hs_createdate (numeric ms string OR ISO datetime variants)
  const _parseDt = (v) => { if (!v) return NaN; return /^\d+$/.test(v) ? parseInt(v) : new Date(v).getTime(); };

  // Month-key lookup: "2026-03" → cohortMonth label. Routing by the YYYY-MM
  // prefix of date_demo_booked is sufficient — no need for a separate ms range
  // check (the prefix IS the month constraint).
  const monthToLabel = {};
  for (const cm of cohortMonths) monthToLabel[cm.from.slice(0, 7)] = cm.label;

  // Floor a ms timestamp to UTC-midnight so partial-day deltas don't skew
  // the Avg Days to Close metric.
  const _floor = (ms) => { const x = new Date(ms); return Date.UTC(x.getUTCFullYear(), x.getUTCMonth(), x.getUTCDate()); };
  // Today's UTC midnight — used to exclude FUTURE-dated demos from the
  // "held" count. Without this, the current month's Demos Held is inflated
  // by upcoming demos still in stage = appointmentscheduled (they haven't
  // happened yet, but the formula otherwise treats appt-stage as "held").
  // Past months don't have this problem — all dates are <= today.
  const _today = new Date();
  const _todayMs = Date.UTC(_today.getUTCFullYear(), _today.getUTCMonth(), _today.getUTCDate(), 23, 59, 59, 999);

  for (const deal of allDeals) {
    const p = deal.properties || {};
    const ddb = p.date_demo_booked;
    if (!ddb) continue;

    // Route by YYYY-MM prefix — works whether HubSpot returns "2026-04-15"
    // or "2026-04-15T00:00:00.000Z" (DATE props are usually the former, but
    // datetime-shape values do occur in the wild).
    const monthKey = String(ddb).substring(0, 7);
    const label = monthToLabel[monthKey];
    if (!label) continue;

    // ms parse for Avg Days to Close. dateMs handles "YYYY-MM-DD" exactly;
    // isoMs (Date.parse-based) is the fallback for ISO datetime variants.
    let ddbMs = dateMs(ddb);
    if (isNaN(ddbMs)) ddbMs = isoMs(ddb);

    const b = buckets[label];
    const stage = (p.dealstage || '').trim();
    const att = (p.demo_attendance_status || '').trim();
    const amt = parseFloat(p.amount) || 0;
    const oid = p.hubspot_owner_id || 'unassigned';

    if (!b.byRep[oid]) {
      b.byRep[oid] = emptyBucket(ownerMap[oid] || (oid === 'unassigned' ? 'Unassigned' : oid));
    }

    // All traffic tiers are included in the base — matches the Detailed
    // Dashboard's all-traffic "Qualified Demos (Held)". The client's
    // "Excluding Small Brands" toggle removes Pre-launch / 0-10K / Very Small
    // on demand; the worker no longer drops pre-launch here.
    const wt = (p.average_monthly_web_traffic__cloned_ || p.average_monthly_web_traffic || '').toLowerCase();

    b.allBooked++;
    b.byRep[oid].allBooked++;
    // Attendance-based counts drive ALL four Sign-Up rates now (held / signed /
    // pending / pruned / no-show share one basis). No small-brand gate here —
    // the client's All Deals / Excluding Small Brands toggle filters tiers on
    // demand, so the default (server) cohort includes every tier.
    attBump(b, att, stage === STAGE_WON);
    attBump(b.byRep[oid], att, stage === STAGE_WON);

    // "To Demo" = date_demo_booked − hs_createdate, across ALL booked deals
    // in the cohort (not just signed). Mirrors the BD Tracker's interpretation.
    {
      const hcdMs = _parseDt(p.hs_createdate);
      if (!isNaN(hcdMs) && !isNaN(ddbMs)) {
        const daysD = (_floor(ddbMs) - _floor(hcdMs)) / 86400000;
        if (daysD >= 0) {
          b.daysToDemoSum += daysD; b.daysToDemoN++;
          b.byRep[oid].daysToDemoSum += daysD; b.byRep[oid].daysToDemoN++;
        }
      }
    }

    // Stash a minimal shadow of this deal on the cohort bucket so the
    // client can filter by Demo Date (date_demo_booked) within the cohort
    // and recompute metrics instantly. Keys are short to keep payload size
    // reasonable (~70 bytes/deal × ~500 deals/cohort ≈ 35KB per cohort).
    b.dealShadows.push({
      d: ddb,                                  // date_demo_booked (YYYY-MM-DD)
      s: stage,                                // dealstage
      at: att,                                 // demo_attendance_status (canonical prune/no-show)
      a: amt,                                  // amount
      cd: p.closedate || '',                   // closedate
      hd: p.hs_createdate || '',               // hs_createdate
      o: oid,                                  // hubspot_owner_id
      w: p.average_monthly_web_traffic__cloned_ || p.average_monthly_web_traffic || '',
    });

    if (stage === STAGE_WON) {
      b.cntWon++; b.byRep[oid].cntWon++;
      b.signedMrrSum += amt; b.byRep[oid].signedMrrSum += amt;
      const cdMs = isoMs(p.closedate);
      if (!isNaN(cdMs)) {
        // From date_demo_booked
        const days = (_floor(cdMs) - _floor(ddbMs)) / 86400000;
        if (days >= 0) {
          b.daysToCloseSum += days; b.daysToCloseN++;
          b.byRep[oid].daysToCloseSum += days; b.byRep[oid].daysToCloseN++;
        }
        // From hs_createdate (the "real" lead-to-close cycle time)
        const hcdMs = _parseDt(p.hs_createdate);
        if (!isNaN(hcdMs)) {
          const daysC = (_floor(cdMs) - _floor(hcdMs)) / 86400000;
          if (daysC >= 0) {
            b.daysFromCreatedSum += daysC; b.daysFromCreatedN++;
            b.byRep[oid].daysFromCreatedSum += daysC; b.byRep[oid].daysFromCreatedN++;
          }
        }
      }
      // Web-traffic tier bucket for the per-cohort pie chart.
      // Prefer the cloned snapshot (signed-time value); fall back to live.
      const wtRaw = p.average_monthly_web_traffic__cloned_ || p.average_monthly_web_traffic || '';
      const tierKey = wtRaw || '(none)';
      b.signedByWebTraffic[tierKey] = (b.signedByWebTraffic[tierKey]||0) + 1;
    } else if (stage === STAGE_APPT) {
      // STAGE_APPT (Appointment Scheduled) is the only ambiguous stage —
      // for past months the demo presumably happened (stage just wasn't
      // updated), for the current month the demo may still be upcoming.
      // Only count toward held if date_demo_booked is on or before today.
      if (!isNaN(ddbMs) && ddbMs <= _todayMs) {
        b.cntAppt++; b.byRep[oid].cntAppt++;
      }
    }
    else if (stage === STAGE_DEMO_HAPPENED)    { b.cntDemoHappened++;  b.byRep[oid].cntDemoHappened++; }
    else if (stage === STAGE_DM)               { b.cntDM++;            b.byRep[oid].cntDM++; }
    else if (stage === STAGE_CS)               { b.cntCS++;            b.byRep[oid].cntCS++; }
    else if (stage === STAGE_NO_SHOW)          { b.cntNoShow++;        b.byRep[oid].cntNoShow++; }
    else if (stage === STAGE_NOT_A_FIT)        { b.cntNotAFit++;       b.byRep[oid].cntNotAFit++; }
  }

  // Derive metric block for a bucket (works for both global cohort + per-rep)
  function deriveMetrics(b) {
    // Attendance basis: "held" = demos that actually happened (demo_attendance_status
    // = Demo Given orig/resched, or Closed Won which implies a demo). Signed,
    // Pending, Pruned and No-Show all key off this single basis.
    //   demosHeld  = attHeld
    //   signed     = cntWon           (⊆ attHeld, since Won counts as held)
    //   pending    = attHeld − cntWon (held demos not yet signed)
    const demosHeld = b.attHeld;
    const cntPending = Math.max(0, b.attHeld - b.cntWon);
    // % Pruned / % No-Show — attendance ÷ settled outcomes (same held basis).
    const _ar = attRates(b.attHeld, b.attNoShow, b.attCancelled);
    return {
      allBooked: b.allBooked,
      prelaunchExcluded: b.prelaunchExcluded || 0,
      signed: b.cntWon,
      demosHeld,
      pctSigned:  demosHeld    > 0 ? (b.cntWon     / demosHeld)    * 100 : 0,
      pctPending: demosHeld    > 0 ? (cntPending   / demosHeld)    * 100 : 0,
      pctPruned:  _ar.pctPruned,
      pctNoShow:  _ar.pctNoShow,
      // Numerator/denominator for the canonical rates (for calc subtext).
      prunedNum: _ar.prunedNum, pruneDenom: _ar.pruneDenom,
      noShowNum: _ar.noShowNum, noShowDenom: _ar.noShowDenom,
      attHeld: b.attHeld, attNoShow: b.attNoShow, attCancelled: b.attCancelled,
      stageCounts: {
        won: b.cntWon, appt: b.cntAppt, demoHappened: b.cntDemoHappened,
        dm: b.cntDM, cs: b.cntCS, noShow: b.cntNoShow, notAFit: b.cntNotAFit,
      },
      mrr: b.signedMrrSum,
      newArr: b.signedMrrSum * 12,
      acv: b.cntWon > 0 ? b.signedMrrSum / b.cntWon : 0,
      // From date_demo_booked → closedate ("Close From Demo")
      avgDaysToClose: b.daysToCloseN > 0 ? b.daysToCloseSum / b.daysToCloseN : null,
      avgDaysToCloseN: b.daysToCloseN,
      avgDaysFromBooked: b.daysToCloseN > 0 ? b.daysToCloseSum / b.daysToCloseN : null,
      avgDaysFromBookedN: b.daysToCloseN,
      // From hs_createdate → closedate ("Close From Created")
      avgDaysFromCreated: b.daysFromCreatedN > 0 ? b.daysFromCreatedSum / b.daysFromCreatedN : null,
      avgDaysFromCreatedN: b.daysFromCreatedN,
      // hs_createdate → date_demo_booked ("To Demo"), all deals
      avgDaysToDemo: b.daysToDemoN > 0 ? b.daysToDemoSum / b.daysToDemoN : null,
      avgDaysToDemoN: b.daysToDemoN,
    };
  }

  // Build final cohort objects — current month first, then descending
  const cohorts = [];
  for (const cm of cohortMonths) {
    const b = buckets[cm.label];
    const m = deriveMetrics(b);

    const repData = {};
    for (const [oid, r] of Object.entries(b.byRep)) {
      repData[oid] = { name: r.name, ...deriveMetrics(r) };
    }

    cohorts.push({ period: cm, ...m, signedByWebTraffic: b.signedByWebTraffic||{}, byRep: repData, dealShadows: b.dealShadows||[] });
  }

  return { cohorts };
}

// Dedicated all-time fetches — no date filter, simpler queries = reliable pagination
async function fetchAllClosedWon(token) {
  // Sort by closedate DESC so the newest closures always make it in if we ever hit the page cap.
  // maxPages bumped from 3 to 20 (600 → 4000 deal headroom; verified all-time total is ~599 today).
  // This matches the fix applied to fetchAllQualifiedDeals — both share the same pagination pattern.
  return hsSearch(token, 'deals', [{
    filters: [{ propertyName: 'dealstage', operator: 'EQ', value: 'closedwon' }],
  }], ['amount','closedate','hs_createdate','hubspot_owner_id','brand_status'], 200,
  [{ propertyName: 'closedate', direction: 'DESCENDING' }], 20);
}

async function fetchAllQualifiedDeals(token) {
  // KPI-aligned filter — matches the "Qualified Demos" definition used by the Total CPQD KPI card
  // on the Executive Overview: count of deals where demo_attendance_status is one of the two
  // "Demo Given" variants. The KPI does NOT filter by demo_qualification_outcome (a demo that
  // happened still counts as a Qualified Demo even if later marked Disqualified or Not yet evaluated).
  // See worker.js L598-600 (demoGivenOrigCount/demoGivenReschedCount) and L1052 (cpqdTotal uses qualifiedRawCount).
  //
  // Legacy fallback (deals where demo_attendance_status was never set but legacy demo_given__status is
  // a qualified value) is intentionally OMITTED — verified zero such deals exist in this portal.
  // If/when legacy deals reappear, add a second hsSearch call and merge client-side.
  //
  // Sort by date_demo_booked DESC so newest demos always make it in if we ever hit the page cap.
  // maxPages: 20 → 4000 deal headroom. Verified all-time total is ~1,138.
  return hsSearch(token, 'deals', [{
    filters: [
      { propertyName: 'demo_attendance_status', operator: 'IN', values: ['Demo Given (originally scheduled)', 'Demo Given (rescheduled)'] },
    ],
  }], ['demo_given__status','demo_attendance_status','demo_qualification_outcome','dealstage','hubspot_owner_id','date_demo_booked','rescheduled_meeting_date','average_monthly_web_traffic__cloned_'], 200,
  [{ propertyName: 'date_demo_booked', direction: 'DESCENDING' }], 20);
}

function buildQuarterlyHistory(closedWonDeals, fromDate, toDate) {
  const fromMs = fromDate ? toMsET(fromDate) : 0;
  const toMs = toDate ? toMsET(toDate, true) : Date.now();
  // Current quarter cap
  const now = new Date();
  const curY = now.getFullYear(), curQ = Math.floor(now.getMonth() / 3) + 1;
  const curSortKey = curY * 10 + curQ;
  const byQ = {};
  for (const deal of closedWonDeals) {
    const p = deal.properties || {};
    const closeMs = isoMs(p.closedate);
    if (isNaN(closeMs)) continue;
    // Filter to match KPI card date range
    if (closeMs < fromMs || closeMs > toMs) continue;
    const d = new Date(closeMs);
    const y = d.getFullYear(), m = d.getMonth();
    const q = Math.floor(m / 3) + 1;
    const sortKey = y * 10 + q;
    // Skip future quarters beyond current
    if (sortKey > curSortKey) continue;
    const key = `Q${q} ${y}`;
    if (!byQ[key]) byQ[key] = { quarter: key, sortKey, count: 0, mrr: 0 };
    byQ[key].count++;
    byQ[key].mrr += parseFloat(p.amount) || 0;
  }
  const quarters = Object.values(byQ).sort((a, b) => a.sortKey - b.sortKey);
  let cumCount = 0, cumMrr = 0;
  for (const q of quarters) {
    cumCount += q.count;
    cumMrr += q.mrr;
    q.cumCount = cumCount;
    q.cumMrr = Math.round(cumMrr * 100) / 100;
    delete q.sortKey;
  }
  return quarters;
}

function buildAllTimeRepStats(closedWonDeals, pipelineDeals, ownerMap) {
  const reps = {};
  const ensureRep = (oid) => {
    if (!reps[oid]) reps[oid] = { name: ownerMap[oid] || (oid === 'unassigned' ? 'Unassigned' : oid), won: 0, mrr: 0, cycleDays: [], qualified: 0, pending: 0 };
    return reps[oid];
  };

  // Pass 1: Closed Won deals — Won count, ARR, Avg Cycle (no demo status filter)
  for (const deal of closedWonDeals) {
    const p = deal.properties || {};
    const oid = p.hubspot_owner_id || 'unassigned';
    const r = ensureRep(oid);
    r.won++;
    r.mrr += parseFloat(p.amount) || 0;
    const closeMs = isoMs(p.closedate), createMs = isoMs(p.hs_createdate);
    if (!isNaN(closeMs) && !isNaN(createMs) && closeMs > createMs) r.cycleDays.push((closeMs - createMs) / (1000 * 60 * 60 * 24));
  }

  // Pass 2: Qualified demo deals (pre-filtered to Demo Given statuses) — denominator + Pending
  for (const deal of pipelineDeals) {
    const p = deal.properties || {};
    const stage = (p.dealstage || '').toLowerCase();
    const oid = p.hubspot_owner_id || 'unassigned';
    const r = ensureRep(oid);
    r.qualified++;
    if (stage !== 'closedwon' && stage !== 'closedlost') r.pending++;
  }

  const result = [];
  for (const [oid, r] of Object.entries(reps)) {
    result.push({
      ownerId: oid, name: r.name,
      won: r.won, mrr: r.mrr, qualified: r.qualified, pending: r.pending,
      signUpRate: r.qualified > 0 ? (r.won / r.qualified) * 100 : 0,
      avgCycleDays: r.cycleDays.length > 0 ? r.cycleDays.reduce((a, v) => a + v, 0) / r.cycleDays.length : null,
    });
  }
  result.sort((a, b) => b.won - a.won);
  return result;
}

// ---------------------------------------------------------------------------
// Build Tile Helper
// ---------------------------------------------------------------------------
function buildTile(value, priorValue, pmValue, definition) {
  const t = { value, definition };
  if (priorValue != null) {
    const nd = value - priorValue;
    const pd = priorValue !== 0 ? ((value-priorValue)/priorValue)*100 : null;
    t.sameTimePrior = { value: priorValue, nominalDelta: r2(nd), percentDelta: pd != null ? r2(pd) : null };
  }
  if (pmValue != null) {
    const nd = value - pmValue;
    const pd = pmValue !== 0 ? ((value-pmValue)/pmValue)*100 : null;
    t.lastMonth = { value: pmValue, nominalDelta: r2(nd), percentDelta: pd != null ? r2(pd) : null };
  }
  return t;
}

function buildFunnelData(byCat, total) {
  const r = {};
  for (const c of FUNNEL_ORDER) { const ct = byCat?.[c]||0; r[c] = { count: ct, pct: total > 0 ? r2((ct/total)*100) : 0 }; }
  r.total = total||0;
  return r;
}

// ---------------------------------------------------------------------------
// Build Response
// ---------------------------------------------------------------------------
function buildResponse(current, prior, priorMonth, isAllTime, ownerMap, windowType) {
  const c = current, p = prior||{}, pm = priorMonth||{};

  // ── Executive Summary ──
  const totalSpend = c.adSpend.total.spend;
  const totalWD = c.adSpend.total.windsorDemos;
  const totalScheduled = c.scheduled.total || 0;
  const totalQual = c.pipeline.qualifiedCount || 0; // legacy — used elsewhere
  // CPQD denominator: Demos Held = Demo Given (orig) + Demo Given (resched) — No Show excluded
  // True CPQD denominator: Demos Held excluding "small brands" (Pre-launch + 0-10K + Very Small)
  const demosHeldCount = (c.pipeline.demoGivenOrigCount||0) + (c.pipeline.demoGivenReschedCount||0);
  const demosHeldScaleCount = (c.pipeline.demoGivenScaleCount||0);
  // Stricter held count — excludes pre-launch + 0-10K + Very Small via the
  // deal-level web traffic property. Falls back to demoGivenScaleCount if
  // the stricter counter isn't populated yet (pre-deploy compat).
  const demosHeldStrictCount = (c.pipeline.demoGivenStrictCount!=null ? c.pipeline.demoGivenStrictCount : demosHeldScaleCount);
  const totalQualified = c.pipeline.qualifiedRawCount || 0;   // CPQD denominator → canonical Qualified Demos
  const totalQualifiedScale = demosHeldStrictCount; // True CPQD denominator → Demos Held excl. small brands
  const cpdTotal = totalScheduled > 0 ? totalSpend/totalScheduled : null;
  const cpqdTotal = totalQualified > 0 ? totalSpend/totalQualified : null;
  const trueCpqdTotal = totalQualifiedScale > 0 ? totalSpend/totalQualifiedScale : null;

  const pTotalS = p.adSpend?.total?.spend||0;
  const pTotalWD = p.adSpend?.total?.windsorDemos||0;
  const pTotalSch = prior ? (p.scheduled?.total||0) : 0;
  const pTotalQ = prior ? (p.pipeline?.qualifiedCount||0) : 0;
  // Prior denominators must match the current one or the deltas compare two
  // different metrics. True CPQD keeps its own small-brand-excluded basis below.
  const pTotalQual = prior ? (p.pipeline?.qualifiedRawCount||0) : 0;
  const pTotalQualScale = prior ? (p.pipeline?.demoGivenStrictCount!=null ? p.pipeline.demoGivenStrictCount : (p.pipeline?.demoGivenScaleCount||0)) : 0;
  const pmTotalS = pm.adSpend?.total?.spend||0;
  const pmTotalWD = pm.adSpend?.total?.windsorDemos||0;
  const pmTotalSch = priorMonth ? (pm.scheduled?.total||0) : 0;
  const pmTotalQ = priorMonth ? (pm.pipeline?.qualifiedCount||0) : 0;
  const pmTotalQual = priorMonth ? (pm.pipeline?.qualifiedRawCount||0) : 0;
  const pmTotalQualScale = priorMonth ? (pm.pipeline?.demoGivenStrictCount!=null ? pm.pipeline.demoGivenStrictCount : (pm.pipeline?.demoGivenScaleCount||0)) : 0;

  const executiveSummary = {
    totalDemosScheduled: buildTile(c.scheduled.total, p.scheduled?.total??null, pm.scheduled?.total??null, 'Contacts created in period with date_demo_booked set'),
    totalCpd: buildTile(cpdTotal, prior&&pTotalSch>0?pTotalS/pTotalSch:null, priorMonth&&pmTotalSch>0?pmTotalS/pmTotalSch:null, 'Total Ad Spend ÷ New Demos Scheduled'),
    qualificationRate: buildTile(c.pipeline.qualificationRate, p.pipeline?.qualificationRate??null, pm.pipeline?.qualificationRate??null, 'Qualified ÷ (Qualified + Disqualified)'),
    disqualificationRate: buildTile(c.pipeline.disqualificationRate, p.pipeline?.disqualificationRate??null, pm.pipeline?.disqualificationRate??null, 'Disqualified ÷ (Qualified + Disqualified)'),
    totalCpqd: buildTile(cpqdTotal, prior&&pTotalQual>0?pTotalS/pTotalQual:null, priorMonth&&pmTotalQual>0?pmTotalS/pmTotalQual:null, 'Total Ad Spend ÷ Qualified Demos (held excl. pre-launch + Webinar Happened)'),
    totalTrueCpqd: buildTile(trueCpqdTotal, prior&&pTotalQualScale>0?pTotalS/pTotalQualScale:null, priorMonth&&pmTotalQualScale>0?pmTotalS/pmTotalQualScale:null, 'Total Ad Spend ÷ Demos Held excl. small brands (Pre-launch + 0-10K)'),
    totalQualifiedDemos: buildTile(c.pipeline.qualifiedRawCount||0, p.pipeline?.qualifiedRawCount??null, pm.pipeline?.qualifiedRawCount??null, 'Demos actually held (excl. pre-launch) plus webinars that reached Webinar Happened'),
    pruneRate: buildTile(c.pipeline.pruneRate||0, p.pipeline?.pruneRate??null, pm.pipeline?.pruneRate??null, 'Cancelled before demo ÷ (held + no-show + cancelled), excl. small brands (Pre-launch + 0-10K + Very Small)'),
    _meta: { totalSpend, totalWD, totalScheduled, totalQual, totalQualified, totalQualifiedScale, demosHeldCount, demosHeldScaleCount, demosHeldStrictCount, closedWonCount: c.closedWon.count, closedWonMRR: c.closedWon.mrr, pClosedWonCount: p.closedWon?.count??null, pClosedWonMRR: p.closedWon?.mrr??null, pmClosedWonCount: pm.closedWon?.count??null, pmClosedWonMRR: pm.closedWon?.mrr??null, pTotalSpend: pTotalS, pmTotalSpend: pmTotalS, pDemosHeldCount: prior?((p.pipeline?.demoGivenOrigCount||0)+(p.pipeline?.demoGivenReschedCount||0)):null, pmDemosHeldCount: priorMonth?((pm.pipeline?.demoGivenOrigCount||0)+(pm.pipeline?.demoGivenReschedCount||0)):null, pDemosHeldScaleCount: prior?(p.pipeline?.demoGivenScaleCount||0):null, pmDemosHeldScaleCount: priorMonth?(pm.pipeline?.demoGivenScaleCount||0):null },
  };
  // Low-traffic demo metrics
  const lowTraffic = c.scheduled.lowTrafficCount || 0;
  const pLowTraffic = p.scheduled?.lowTrafficCount ?? null;
  const pmLowTraffic = pm.scheduled?.lowTrafficCount ?? null;
  const lowTrafficPct = totalScheduled > 0 ? (lowTraffic / totalScheduled) * 100 : 0;
  const pLowTrafficPct = pLowTraffic != null && (p.scheduled?.total||0) > 0 ? (pLowTraffic / p.scheduled.total) * 100 : null;
  const pmLowTrafficPct = pmLowTraffic != null && (pm.scheduled?.total||0) > 0 ? (pmLowTraffic / pm.scheduled.total) * 100 : null;
  executiveSummary.lowTrafficPct = buildTile(lowTrafficPct, pLowTrafficPct, pmLowTrafficPct, '% of demos from Pre-launch web traffic brands');
  // priors added so the Irfan Daily Activity chart can compute scale-tier
  // (excl. pre-launch) totals for vs-prior / vs-LM deltas.
  executiveSummary.lowTrafficPct._meta = {
    lowTraffic, totalScheduled,
    lowTrafficPrior: pLowTraffic,
    lowTrafficLastMonth: pmLowTraffic,
    // pre-launch + 0-10K combined, current/prior/LM — used by the Irfan
    // Dashboard's "Demos Booked per Day" delta math to subtract BOTH
    // excluded tiers from the prior/LM totals.
    low10K: c.scheduled.low10KCount || 0,
    low10KPrior: p.scheduled?.low10KCount ?? null,
    low10KLastMonth: pm.scheduled?.low10KCount ?? null,
  };
  // True CPD denominator now excludes "small brands" — Pre-launch AND 0-10K
  // AND Very Small. Falls back to pre-launch-only exclusion if the worker
  // hasn't yet computed low10KCount (shouldn't happen post-deploy).
  const _low10K = c.scheduled.low10KCount != null ? c.scheduled.low10KCount : lowTraffic;
  const _pLow10K = p.scheduled?.low10KCount != null ? p.scheduled.low10KCount : pLowTraffic;
  const _pmLow10K = pm.scheduled?.low10KCount != null ? pm.scheduled.low10KCount : pmLowTraffic;
  const qualifiedDemos = totalScheduled - _low10K;
  const trueCpd = qualifiedDemos > 0 ? totalSpend / qualifiedDemos : null;
  const pQualDemos = _pLow10K != null ? (p.scheduled?.total||0) - _pLow10K : null;
  const pTrueCpd = pQualDemos != null && pQualDemos > 0 && pTotalS > 0 ? pTotalS / pQualDemos : null;
  const pmQualDemos = _pmLow10K != null ? (pm.scheduled?.total||0) - _pmLow10K : null;
  const pmTrueCpd = pmQualDemos != null && pmQualDemos > 0 && pmTotalS > 0 ? pmTotalS / pmQualDemos : null;
  executiveSummary.trueCpd = buildTile(trueCpd, pTrueCpd, pmTrueCpd, 'Total Ad Spend ÷ Demos excl. small brands (Pre-launch + 0-10K)');

  // ── Web Performance (guide Section 2 + Section 10 — CVR uses HubSpot demos / users) ──
  const cvr = c.ga4.users > 0 ? (c.scheduled.total / c.ga4.users) * 100 : 0;
  const pCvr = prior && p.ga4?.users > 0 ? (p.scheduled?.total / p.ga4.users) * 100 : null;
  const pmCvr = priorMonth && pm.ga4?.users > 0 ? (pm.scheduled?.total / pm.ga4.users) * 100 : null;

  const webPerformance = {
    visitors: buildTile(c.ga4.users, p.ga4?.users??null, pm.ga4?.users??null, 'Unique users (GA4)'),
    cvr: buildTile(cvr, pCvr, pmCvr, 'Demos Booked (HubSpot) ÷ Website Visitors × 100'),
    _meta: { demosBooked: c.scheduled.total, users: c.ga4.users, demoClicks: c.ga4.demoClicks||0, demoClicksPrior: p.ga4?.demoClicks ?? null, demoClicksLastMonth: pm.ga4?.demoClicks ?? null },
  };

  // ── Ad Spend ──
  const budgets = getBudgetsForMonth(c.period.from);
  // Budget total also skips KPI-excluded channels, so pacing compares like with
  // like against the KPI spend total above.
  const totalBudget = Object.entries(budgets).reduce((s,[k,v]) => s + (KPI_EXCLUDED_CHANNELS.has(k) ? 0 : v), 0);
  const adSpend = {
    total: buildTile(c.adSpend.total.spend, p.adSpend?.total?.spend??null, pm.adSpend?.total?.spend??null, 'Sum of all channel spend'),
    channels: {}, budgets, totalBudget,
  };
  adSpend.total.windsorDemos = c.adSpend.total.windsorDemos;
  adSpend.total.priorWindsorDemos = p.adSpend?.total?.windsorDemos ?? null;
  const _manualCh = {};   // channel -> hand-entered conversion figures covering this window
  for (const ch of DASH_CHANNELS) {
    // c.period, NOT c.window — buildPeriodData returns `period` and has no
    // `window` key, so this read was undefined on every request and the window
    // guard in manualConv never fired. The August figures were therefore applied
    // to every window, including months they do not cover.
    const _mc = CHANNELS_NO_CONV.has(ch) ? manualConv(ch, c.period && c.period.from, c.period && c.period.to) : null;
    if (_mc) _manualCh[ch] = _mc;
    adSpend.channels[ch] = {
      label: CHANNEL_LABELS[ch], spend: c.adSpend.channels[ch]?.spend||0,
      windsorDemos: _mc ? _mc.total : (c.adSpend.channels[ch]?.windsorDemos||0),
      ctr: c.adSpend.channels[ch]?.ctr||0,
      // Raw counts for all three windows, so the page can derive CPC and CTR
      // as pooled ratios (the Key Metrics CPD Paid tile shows Meta's).
      clicks: c.adSpend.channels[ch]?.clicks||0,
      impressions: c.adSpend.channels[ch]?.impressions||0,
      priorClicks: p.adSpend?.channels?.[ch]?.clicks??null,
      priorImpressions: p.adSpend?.channels?.[ch]?.impressions??null,
      priorMonthClicks: pm.adSpend?.channels?.[ch]?.clicks??null,
      priorMonthImpressions: pm.adSpend?.channels?.[ch]?.impressions??null,
      budget: budgets[ch]||0,
      pendingConnector: PENDING_CHANNELS.has(ch),
      // Renders as its own row but must not feed any roll-up KPI (spend total,
      // budget total, CPD/CPQD/CAC/ROAS, pacing). Client honours this too.
      kpiExcluded: KPI_EXCLUDED_CHANNELS.has(ch),
      // No conversion field exists upstream — show "—", not 0. See CHANNELS_NO_CONV.
      // Unless a hand-entered figure covers this window, in which case use it and
      // tell the client so it can date-stamp the number.
      convNA: CHANNELS_NO_CONV.has(ch) && !_manualCh[ch],
      convManual: _manualCh[ch] ? { asOf: _manualCh[ch].asOf, from: _manualCh[ch].from, to: _manualCh[ch].to } : null,
      // Prior-period stats (vs P delta)
      priorSpend: p.adSpend?.channels?.[ch]?.spend??null,
      priorWindsorDemos: p.adSpend?.channels?.[ch]?.windsorDemos??null,
      priorQualified: p.pipeline?.byChannel?.[ch]?.qualified??null,
      priorClosedWon: p.closedWon?.byChannel?.[ch]?.count??null,
      priorClosedWonMRR: p.closedWon?.byChannel?.[ch]?.mrr??null,
      // Prior-month stats (vs LM delta) — previously only spend was exposed,
      // which caused Demos / CPD / Qual / CPQD LM deltas in the Channel
      // Performance table to silently render as "—".
      priorMonthSpend: pm.adSpend?.channels?.[ch]?.spend??null,
      priorMonthWindsorDemos: pm.adSpend?.channels?.[ch]?.windsorDemos??null,
      priorMonthQualified: pm.pipeline?.byChannel?.[ch]?.qualified??null,
      priorMonthClosedWon: pm.closedWon?.byChannel?.[ch]?.count??null,
      priorMonthClosedWonMRR: pm.closedWon?.byChannel?.[ch]?.mrr??null,
      // Current-period outcomes
      // The new definition (held, excl. pre-launch), not the categoriser bucket.
      qualified: c.pipeline.byChannel[ch]?.qualDemo||0,
      closedWon: c.closedWon.byChannel[ch]?.count||0,
      closedWonMRR: c.closedWon.byChannel[ch]?.mrr||0,
    };
  }

  // ── Demo Tracking ──
  const demoTracking = {
    totalScheduled: buildTile(c.scheduled.total, p.scheduled?.total??null, pm.scheduled?.total??null, 'Contacts created in period with date_demo_booked set'),
    demosToOccur: buildTile(c.pipeline.totalExtended, p.pipeline?.totalExtended??null, pm.pipeline?.totalExtended??null, 'Total deals scheduled in the time window (incl. future-dated for MTD/YTD)'),
    demosToOccurStrict: buildTile(c.pipeline.totalExtendedStrict, p.pipeline?.totalExtendedStrict??null, pm.pipeline?.totalExtendedStrict??null, 'Deals scheduled in the window, excluding small brands (Pre-launch + 0-10K + Very Small)'),
    demosHappened: buildTile(c.pipeline.demosHappened, p.pipeline?.demosHappened??null, pm.pipeline?.demosHappened??null, 'Deals where demo actually happened'),
    qualifiedOccurred: buildTile(c.pipeline.qualifiedCount, p.pipeline?.qualifiedCount??null, pm.pipeline?.qualifiedCount??null, 'Deals where demo was given AND outcome = Qualified'),
    demoShowRate: buildTile(c.pipeline.demoShowRate, p.pipeline?.demoShowRate??null, pm.pipeline?.demoShowRate??null, 'Demos Happened ÷ Demos to Occur × 100'),
    noShowRate: buildTile(c.pipeline.noShowRate, p.pipeline?.noShowRate??null, pm.pipeline?.noShowRate??null, 'No Show ÷ (held + No Show), excl. small brands (Pre-launch + 0-10K + Very Small)'),
    noShowRateScale: buildTile(c.pipeline.noShowRateScale, p.pipeline?.noShowRateScale??null, pm.pipeline?.noShowRateScale??null, 'No Show ÷ (Demo Given orig + Demo Given resched + No Show), excluding pre-launch'),
    _qualMeta: {
      qualCount: c.pipeline.qualifiedCount||0, reschCount: c.pipeline.rescheduledCount||0,
      tooEarlyCount: c.pipeline.tooEarlyByCat||0, tooSmallCount: c.pipeline.tooSmallByCat||0, prunedCount: c.pipeline.prunedByCat||0,
      noShowCount: c.pipeline.noShowCount||0, qualRateDenom: c.pipeline.qualRateDenom||0,
      blanksCount: c.pipeline.blanksCount||0,
      // New raw counts for redesigned KPI subtext
      demoGivenOrigCount: c.pipeline.demoGivenOrigCount||0,
      demoGivenReschedCount: c.pipeline.demoGivenReschedCount||0,
      qualifiedRawCount: c.pipeline.qualifiedRawCount||0,
      disqualifiedRawCount: c.pipeline.disqualifiedRawCount||0,
      disqualifiedRawCountPrior: p.pipeline?.disqualifiedRawCount ?? null,
      // Demos supposed to happen, pre-launch excluded.
      heldExPre: c.pipeline.heldExPre||0,
      heldExPrePrior: p.pipeline?.heldExPre ?? null,
      heldExPreLastMonth: pm.pipeline?.heldExPre ?? null,
      noShowExPre: c.pipeline.noShowExPre||0,
      noShowExPrePrior: p.pipeline?.noShowExPre ?? null,
      noShowExPreLastMonth: pm.pipeline?.noShowExPre ?? null,
      cancelledExPre: c.pipeline.cancelledExPre||0,
      cancelledExPrePrior: p.pipeline?.cancelledExPre ?? null,
      cancelledExPreLastMonth: pm.pipeline?.cancelledExPre ?? null,
      disqualifiedRawCountLastMonth: pm.pipeline?.disqualifiedRawCount ?? null,
      // THE canonical Qualified Demo figure — held demos excluding pre-launch,
      // plus webinars that reached Webinar Happened. Every section that shows
      // "Qualified Demos" reads these three, so Marketing Funnel, Demo Insights,
      // Efficiency and the Conversion Funnel cannot disagree. They previously
      // each read demosHeldCount (held, ALL traffic, webinars excluded), which is
      // why redefining the count alone moved nothing on screen.
      qualDemoCount: c.pipeline.qualifiedRawCount||0,
      qualDemoCountPrior: p.pipeline?.qualifiedRawCount ?? null,
      qualDemoCountLastMonth: pm.pipeline?.qualifiedRawCount ?? null,
      // Outcome-only tally, for the Qualification Rate's calc text. Kept apart so
      // the rate's displayed "X ÷ Y" matches the rate it sits under.
      qualOutcomeQualified: c.pipeline.qualOutcomeQualified||0,
      notYetEvalCount: c.pipeline.notYetEvalCount||0,
      noShowDenom: c.pipeline.noShowDenom||0,
      noShowDenomPrior: p.pipeline?.noShowDenom ?? null,
      noShowDenomLastMonth: pm.pipeline?.noShowDenom ?? null,
      noShowCountPrior: p.pipeline?.noShowCount ?? null,
      noShowCountLastMonth: pm.pipeline?.noShowCount ?? null,
      // Scale-tier (non-pre-launch) counters for Irfan Dashboard subtext
      noShowScaleCount: c.pipeline.noShowScaleCount||0,
      noShowDenomScale: c.pipeline.noShowDenomScale||0,
      demoGivenScaleCount: c.pipeline.demoGivenScaleCount||0,
      demoGivenScaleCountPrior: p.pipeline?.demoGivenScaleCount ?? null,
      demoGivenScaleCountLastMonth: pm.pipeline?.demoGivenScaleCount ?? null,
      // Qualified demos EXCLUDING pre-launch — used by the Detailed Dashboard's
      // redefined "Qualified demos" card and "Qualification rate" card.
      qualifiedRawScaleCount: c.pipeline.qualifiedRawScaleCount||0,
      // The webinar half of the Qualified Demo count, kept visible on its own so
      // the figure can be reconciled against each source.
      webinarHeldCount: c.pipeline.webinarHeldCount||0,
      // Webinar-date deals folded into Demos to occur / supposed to happen.
      // "Extra" = the ones not already counted by that metric.
      webinarDateDealCount: c.pipeline.webinarDateDealCount||0,
      // Quality panel: demo-only figures, webinars deliberately excluded.
      qualDemoOnlyCount: c.pipeline.qualifiedDemoOnlyCount||0,
      qualDemoOnlyCountPrior: p.pipeline?.qualifiedDemoOnlyCount ?? null,
      qualDemoOnlyCountLastMonth: pm.pipeline?.qualifiedDemoOnlyCount ?? null,
      // Webinar No-Show Rate, from the contact property webinar_has_attended.
      webinarRegistrants: c.pipeline.webinarRegistrants||0,
      webinarAttended: c.pipeline.webinarAttended||0,
      webinarNoShow: c.pipeline.webinarNoShow||0,
      webinarNoShowRate: (c.pipeline.webinarRegistrants||0) > 0
        ? ((c.pipeline.webinarNoShow||0) / c.pipeline.webinarRegistrants) * 100 : null,
      webinarNoShowRatePrior: (p.pipeline?.webinarRegistrants||0) > 0
        ? ((p.pipeline.webinarNoShow||0) / p.pipeline.webinarRegistrants) * 100 : null,
      webinarNoShowRateLastMonth: (pm.pipeline?.webinarRegistrants||0) > 0
        ? ((pm.pipeline.webinarNoShow||0) / pm.pipeline.webinarRegistrants) * 100 : null,
      // What the page shows for webinar no-shows (card headline AND funnel row):
      // every registrant, pre-launch included. The pre-launch-free fields above
      // are kept in the payload but nothing displays them since 2026-10-29.
      webinarRegistrantsAll: c.pipeline.webinarRegistrantsAll ?? null,
      webinarNoShowAll: c.pipeline.webinarRegistrantsAll != null
        ? Math.max(0, c.pipeline.webinarRegistrantsAll - (c.pipeline.webinarAttendedAll || 0)) : null,
      webinarNoShowRateAll: webinarNoShowRateAll(c.pipeline),
      webinarNoShowRateAllPrior: webinarNoShowRateAll(p.pipeline),
      webinarNoShowRateAllLastMonth: webinarNoShowRateAll(pm.pipeline),
      // { pre, k0to10, k10plus, unknown } -> { reg, att } per window, over every
      // registrant -- the rows of the card's by-size breakout.
      webinarByTier: c.pipeline.webinarByTier || null,
      webinarByTierPrior: p.pipeline?.webinarByTier || null,
      webinarByTierLastMonth: pm.pipeline?.webinarByTier || null,
      webinarDateExtraSupposed: c.pipeline.webinarDateExtraSupposed||0,
      webinarDateExtraSupposedPrior: p.pipeline?.webinarDateExtraSupposed ?? null,
      webinarDateExtraSupposedLastMonth: pm.pipeline?.webinarDateExtraSupposed ?? null,
      qualifiedRawScaleCountPrior: p.pipeline?.qualifiedRawScaleCount ?? null,
      qualifiedRawScaleCountLastMonth: pm.pipeline?.qualifiedRawScaleCount ?? null,
      staleScheduledCount: c.pipeline.staleScheduledCount||0,
      cancelledBeforeDemoCount: c.pipeline.cancelledBeforeDemoCount||0,
      cancelledBeforeDemoCountPrior: p.pipeline?.cancelledBeforeDemoCount ?? null,
      cancelledBeforeDemoCountLastMonth: pm.pipeline?.cancelledBeforeDemoCount ?? null,
      pruneDenom: c.pipeline.pruneDenom||0,
      pruneDenomPrior: p.pipeline?.pruneDenom ?? null,
      pruneDenomLastMonth: pm.pipeline?.pruneDenom ?? null,
      // Strict (small-brand-excluded) numerators + held count — the canonical
      // % Pruned / % No-Show subtext reads these so it matches the rate, and
      // demoGivenStrictCount is the "held" term in the settled-outcome denom.
      noShowStrictCount: c.pipeline.noShowStrictCount||0,
      cancelledStrictCount: c.pipeline.cancelledStrictCount||0,
      demoGivenStrictCount: c.pipeline.demoGivenStrictCount||0,
      demoGivenStrictCountPrior: p.pipeline?.demoGivenStrictCount ?? null,
      demoGivenStrictCountLastMonth: pm.pipeline?.demoGivenStrictCount ?? null,
      // Tight prune-rate cohort (denominator = deals where BOTH date_demo_booked
      // AND hs_createdate land in the window). Used by Irfan KPI #3.
      cancelledBeforeDemoCountTight: c.pipeline.cancelledBeforeDemoCountTight||0,
      cancelledBeforeDemoCountTightPrior: p.pipeline?.cancelledBeforeDemoCountTight ?? null,
      cancelledBeforeDemoCountTightLastMonth: pm.pipeline?.cancelledBeforeDemoCountTight ?? null,
      pruneDenomTight: c.pipeline.pruneDenomTightSettled||0,
      pruneDenomTightPrior: p.pipeline?.pruneDenomTightSettled ?? null,
      pruneDenomTightLastMonth: pm.pipeline?.pruneDenomTightSettled ?? null,
      pruneRateTight: c.pipeline.pruneRateTight||0,
      pruneRateTightPrior: p.pipeline?.pruneRateTight ?? null,
      pruneRateTightLastMonth: pm.pipeline?.pruneRateTight ?? null,
    },
    blanks: buildTile(c.pipeline.blanksCount, p.pipeline?.blanksCount??null, pm.pipeline?.blanksCount??null, 'Scheduled — pending deals with date_demo_booked in the past'),
    demosPaidPct: buildTile(
      c.scheduled.total > 0 ? (c.adSpend.total.windsorDemos / c.scheduled.total)*100 : 0,
      prior && p.scheduled?.total > 0 ? (p.adSpend?.total?.windsorDemos / p.scheduled.total)*100 : null,
      priorMonth && pm.scheduled?.total > 0 ? (pm.adSpend?.total?.windsorDemos / pm.scheduled.total)*100 : null,
      'Ad Demos ÷ HubSpot Demos Booked × 100'
    ),
    dailyChart: c.pipeline.byDay,
    scheduledByDay: c.scheduled.byDay,
    scheduledByDayAll: c.scheduled.byDayAll,
    scheduledByDayScale: c.scheduled.byDayScale,
    // Stricter daily series — excludes pre-launch AND 0-10K. Used by the
    // Irfan Dashboard "Demos Booked per Day" chart.
    scheduledByDayScale10KPlus: c.scheduled.byDayScale10KPlus,
    // Regular / Pre-Launch daily series + their window totals. Both include
    // webinars; they differ only on the brand's real web-traffic tier.
    scheduledByDayRegular: c.scheduled.byDayRegular,
    scheduledByDayPre: c.scheduled.byDayPre,
    scheduledRegularTotal: c.scheduled.regularTotal,
    scheduledPreTotal: c.scheduled.preTotal,
    // 0-10K brands inside scheduledRegularTotal, each window.
    scheduledRegular0to10K: c.scheduled.regular0to10K ?? null,
    scheduledRegular0to10KPrior: prior ? (p.scheduled?.regular0to10K ?? null) : null,
    scheduledRegular0to10KLastMonth: priorMonth ? (pm.scheduled?.regular0to10K ?? null) : null,
    scheduledRegularTotalPrior: prior ? (p.scheduled?.regularTotal ?? null) : null,
    scheduledPreTotalPrior: prior ? (p.scheduled?.preTotal ?? null) : null,
    scheduledRegularPaid: c.scheduled.regularPaid,
    scheduledRegularOrganicTagged: c.scheduled.regularOrganicTagged,
    scheduledRegularUntagged: c.scheduled.regularUntagged,
    scheduledByDayRegularPaid: c.scheduled.byDayRegularPaid,
    scheduledRegularPaidPrior: prior ? (p.scheduled?.regularPaid ?? null) : null,
    scheduledRegularPaidLastMonth: priorMonth ? (pm.scheduled?.regularPaid ?? null) : null,
    scheduledRegularTotalLastMonth: priorMonth ? (pm.scheduled?.regularTotal ?? null) : null,
    scheduledPreTotalLastMonth: priorMonth ? (pm.scheduled?.preTotal ?? null) : null,
    // Weekday-only mirrors, so the Weekday Avg tile divides a weekday numerator
    // by a weekday denominator on both sides of every comparison.
    scheduledWeekdayRegular: c.scheduled.weekdayRegular,
    scheduledWeekdayPre: c.scheduled.weekdayPre,
    scheduledWeekdayRegularPrior: prior ? (p.scheduled?.weekdayRegular ?? null) : null,
    scheduledWeekdayPrePrior: prior ? (p.scheduled?.weekdayPre ?? null) : null,
    scheduledWeekdayRegularLastMonth: priorMonth ? (pm.scheduled?.weekdayRegular ?? null) : null,
    scheduledWeekdayPreLastMonth: priorMonth ? (pm.scheduled?.weekdayPre ?? null) : null,
    // Daily total ad spend (all channels) — powers the Irfan "True CPD per Week"
    // chart (weekly spend ÷ weekly demos excl. small brands).
    spendByDay: c.adSpend.spendByDay || {},
    // Deals closed-won per day — the CAC line on that same Weekly Cost chart.
    // closedWonNoDate is the count that carries no closedate and therefore sits
    // in no week; it is surfaced so the chart can say so instead of implying a
    // complete denominator.
    closedWonByDay: c.closedWon.byDay || {},
    closedWonNoDate: c.closedWon.noCloseDate || 0,
    scheduledByWebTraffic: c.scheduled.byWebTraffic,
    scheduledByWebTrafficPrior: prior ? p.scheduled?.byWebTraffic || null : null,
    scheduledByWebTrafficLastMonth: priorMonth ? pm.scheduled?.byWebTraffic || null : null,
    // Acquisition mix over the same population as scheduledByWebTrafficTrue —
    // drives the Detailed Dashboard's "Demo Acquisition" donut.
    scheduledUtmSource: c.scheduled.utmSource || [],
    scheduledUtmMedium: c.scheduled.utmMedium || [],
    scheduledUtmCampaign: c.scheduled.utmCampaign || [],
    scheduledUtmTotal: c.scheduled.utmTotal || 0,
    scheduledUtmSourceRegular: c.scheduled.utmSourceRegular || [],
    scheduledUtmMediumRegular: c.scheduled.utmMediumRegular || [],
    scheduledUtmCampaignRegular: c.scheduled.utmCampaignRegular || [],
    scheduledUtmTotalRegular: c.scheduled.utmTotalRegular || 0,
    scheduledUtmSourcePre: c.scheduled.utmSourcePre || [],
    scheduledUtmMediumPre: c.scheduled.utmMediumPre || [],
    scheduledUtmCampaignPre: c.scheduled.utmCampaignPre || [],
    scheduledUtmTotalPre: c.scheduled.utmTotalPre || 0,
    // True-tier breakdown (webinar regs counted by their real web-traffic tier) — drives the pie.
    scheduledByWebTrafficTrue: c.scheduled.byWebTrafficTrue,
    scheduledByWebTrafficTruePrior: prior ? p.scheduled?.byWebTrafficTrue || null : null,
    scheduledByWebTrafficTrueLastMonth: priorMonth ? pm.scheduled?.byWebTrafficTrue || null : null,
    // Weekday-only mirrors of total / scale / scale10KPlus, for current
    // + prior + last-month. The dashboard's "Weekday Avg" tile divides
    // these by the count of weekdays in the corresponding window so the
    // numerator and denominator stay weekday-only on both sides of the
    // delta. Without these, the prior avg was (full-week demos ÷
    // weekday-count) which inflated whenever a weekend booking landed in
    // the prior window.
    scheduledWeekdayTotal: c.scheduled.weekdayTotal,
    scheduledWeekdayTotalPrior: prior ? (p.scheduled?.weekdayTotal ?? null) : null,
    scheduledWeekdayTotalLastMonth: priorMonth ? (pm.scheduled?.weekdayTotal ?? null) : null,
    scheduledWeekdayTotalScale: c.scheduled.weekdayTotalScale,
    scheduledWeekdayTotalScalePrior: prior ? (p.scheduled?.weekdayTotalScale ?? null) : null,
    scheduledWeekdayTotalScaleLastMonth: priorMonth ? (pm.scheduled?.weekdayTotalScale ?? null) : null,
    scheduledWeekdayTotalScale10KPlus: c.scheduled.weekdayTotalScale10KPlus,
    scheduledWeekdayTotalScale10KPlusPrior: prior ? (p.scheduled?.weekdayTotalScale10KPlus ?? null) : null,
    scheduledWeekdayTotalScale10KPlusLastMonth: priorMonth ? (pm.scheduled?.weekdayTotalScale10KPlus ?? null) : null,
    scheduledWeekdayTotalAll: c.scheduled.weekdayTotalAll,
    scheduledWeekdayTotalAllPrior: prior ? (p.scheduled?.weekdayTotalAll ?? null) : null,
    scheduledWeekdayTotalAllLastMonth: priorMonth ? (pm.scheduled?.weekdayTotalAll ?? null) : null,
  };
  demoTracking.demosPaidPct._meta = { windsorDemos: c.adSpend.total.windsorDemos, demosBooked: c.scheduled.total };

  // ── Cost Per Demo (demos) ──
  const costPerDemo = { total: buildTile(
    c.adSpend.total.windsorDemos > 0 ? c.adSpend.total.spend/c.adSpend.total.windsorDemos : null,
    p.adSpend?.total?.windsorDemos > 0 ? p.adSpend.total.spend/p.adSpend.total.windsorDemos : null,
    pm.adSpend?.total?.windsorDemos > 0 ? pm.adSpend.total.spend/pm.adSpend.total.windsorDemos : null,
    'Total Ad Spend ÷ Total Demos'), channels: {} };
  for (const ch of DASH_CHANNELS) {
    const s = c.adSpend.channels[ch]?.spend||0, d = c.adSpend.channels[ch]?.windsorDemos||0;
    const ps = p.adSpend?.channels?.[ch]?.spend||0, pd = p.adSpend?.channels?.[ch]?.windsorDemos||0;
    const pms = pm.adSpend?.channels?.[ch]?.spend||0, pmd = pm.adSpend?.channels?.[ch]?.windsorDemos||0;
    costPerDemo.channels[ch] = buildTile(d>0?s/d:null, pd>0?ps/pd:null, pmd>0?pms/pmd:null, `${CHANNEL_LABELS[ch]} Spend ÷ ${CHANNEL_LABELS[ch]} Demos`);
    costPerDemo.channels[ch].label = CHANNEL_LABELS[ch];
    costPerDemo.channels[ch]._meta = { spend: s, demos: d };
  }
  costPerDemo.total._meta = { spend: c.adSpend.total.spend, demos: c.adSpend.total.windsorDemos };

  // ── Quality Funnel ──
  const qualityFunnel = {
    overall: buildFunnelData(c.pipeline.byCategory, c.pipeline.total),
    priorOverall: prior ? buildFunnelData(p.pipeline?.byCategory, p.pipeline?.total) : null,
    byRep: {}, categories: FUNNEL_ORDER, labels: FUNNEL_LABELS, colors: FUNNEL_COLORS,
  };
  for (const [rid, rd] of Object.entries(c.pipeline.byRep)) {
    qualityFunnel.byRep[rid] = { name: ownerMap[rid]||rid, ...buildFunnelData(rd, rd.total) };
  }

  // ── CPQD (UTM-attributed qualified demos — guide Section 6) ──
  const totalUtmQual = DASH_CHANNELS.reduce((s,ch) => s + (c.pipeline.byChannel[ch]?.qualified||0), 0);
  const pTotalUtmQual = prior ? DASH_CHANNELS.reduce((s,ch) => s + (p.pipeline?.byChannel?.[ch]?.qualified||0), 0) : 0;
  const pmTotalUtmQual = priorMonth ? DASH_CHANNELS.reduce((s,ch) => s + (pm.pipeline?.byChannel?.[ch]?.qualified||0), 0) : 0;

  const costPerQualifiedDemo = {
    total: buildTile(totalUtmQual>0?c.adSpend.total.spend/totalUtmQual:null, prior&&pTotalUtmQual>0?(p.adSpend?.total?.spend||0)/pTotalUtmQual:null, priorMonth&&pmTotalUtmQual>0?(pm.adSpend?.total?.spend||0)/pmTotalUtmQual:null, 'Total Ad Spend ÷ Total UTM-Attributed Qualified Demos'),
    channels: {},
  };
  costPerQualifiedDemo.total._meta = { spend: c.adSpend.total.spend, qualifiedDemos: totalUtmQual };
  for (const ch of DASH_CHANNELS) {
    const s = c.adSpend.channels[ch]?.spend||0, q = c.pipeline.byChannel[ch]?.qualified||0;
    const ps = p.adSpend?.channels?.[ch]?.spend||0, pq = p.pipeline?.byChannel?.[ch]?.qualified||0;
    const pms = pm.adSpend?.channels?.[ch]?.spend||0, pmq = pm.pipeline?.byChannel?.[ch]?.qualified||0;
    costPerQualifiedDemo.channels[ch] = buildTile(q>0?s/q:null, pq>0?ps/pq:null, pmq>0?pms/pmq:null, `${CHANNEL_LABELS[ch]} Spend ÷ Qualified Demos from ${CHANNEL_LABELS[ch]}`);
    costPerQualifiedDemo.channels[ch].label = CHANNEL_LABELS[ch];
    costPerQualifiedDemo.channels[ch]._meta = { spend: s, qualifiedDemos: q };
  }

  // ── MRR / ARR (guide Section 5) ──
  const mrrArr = {
    mrr: buildTile(c.closedWon.mrr, p.closedWon?.mrr??null, pm.closedWon?.mrr??null, 'Sum of amount on closed-won deals (by closedate)'),
    dealCount: buildTile(c.closedWon.count, p.closedWon?.count??null, pm.closedWon?.count??null, 'Deals with dealstage = closedwon (by closedate)'),
    avgCycleDays: c.closedWon.avgCycleDays,
    // The pilot share of mrr / dealCount for each window, so the Revenue
    // Outcome card can leave pilots out before its live numbers arrive.
    pilot: {
      cur:   { mrr: c.closedWon.pilotMrr || 0, count: c.closedWon.pilotCount || 0 },
      prior: p.closedWon ? { mrr: p.closedWon.pilotMrr || 0, count: p.closedWon.pilotCount || 0 } : null,
      lm:    pm.closedWon ? { mrr: pm.closedWon.pilotMrr || 0, count: pm.closedWon.pilotCount || 0 } : null,
    },
    closedWonByRep: c.closedWon.byRep,
    closedWonByChannel: c.closedWon.byChannel,
  };

  // ── Sign-Up Rate ──
  const signUpRate = c.signUpRate || null;

  // ── Campaigns ──
  const campaignPerformance = c.campaigns || [];

  // Data quality check
  const dq = {
    windsorAds: c.adSpend.total.spend > 0 || c.adSpend.total.windsorDemos > 0,
    ga4: c.ga4.users > 0,
    hubspotContacts: c.scheduled.total > 0,
    hubspotDeals: c.pipeline.total > 0,
    hubspotClosedWon: true, // 0 closed won is valid
    priorData: prior ? (p.adSpend?.total?.spend > 0 || p.scheduled?.total > 0) : null,
    priorMonthData: priorMonth ? (pm.adSpend?.total?.spend > 0 || pm.scheduled?.total > 0) : null,
  };
  dq.complete = dq.windsorAds && dq.ga4 && dq.hubspotContacts && dq.hubspotDeals;

  return {
    period: c.period, priorPeriod: prior ? p.period : null, priorMonthPeriod: priorMonth ? pm.period : null, isAllTime,
    executiveSummary, webPerformance, adSpend, demoTracking, costPerDemo,
    qualityFunnel, costPerQualifiedDemo, mrrArr, signUpRate, campaignPerformance,
    ownerMap,
    quarterlyHistory: c.quarterlyHistory || null,
    marketingFunnel: c.marketingFunnel || null,
    signedChurnedByCloseCount: c.signedChurnedByCloseCount || 0,
    // Brand Trend Analysis. buildResponse forwards fields ONE BY ONE rather
    // than spreading `current`, so anything attached to currentData later in
    // processRequest has to be named here too — omitting it is silent: the
    // handler builds the series, logs it, and the client renders "No trend
    // data available yet" with no error anywhere.
    trend: c.trend || null,
    trendRange: c.trendRange || null,
    multiTouchAttribution: (() => {
      const stages = c.pipeline.stageOrder || [];
      const byStage = c.pipeline.byStage || {};
      const cwByStage = c.closedWon.byStage || {};
      const total = c.pipeline.total || 0;
      const summary = stages.map(s => {
        const sd = byStage[s] || { total:0 };
        const cws = cwByStage[s] || { count:0, mrr:0 };
        // Use actual FUNNEL_ORDER category keys (qualified, tooEarly, pruned, noShow, rescheduled, blank)
        const row = { stage: s, total: sd.total, pct: total > 0 ? (sd.total / total) * 100 : 0, won: cws.count, mrr: cws.mrr };
        for (const cat of FUNNEL_ORDER) row[cat] = sd[cat] || 0;
        return row;
      }).filter(s => s.total > 0);
      return { summary, stages, totalDeals: total, funnelOrder: FUNNEL_ORDER, funnelLabels: FUNNEL_LABELS };
    })(),
    meta: { generatedAt: new Date().toISOString(), funnelDataAvailableFrom: '2026-02-01', adDataAvailableFrom: WINDSOR_EPOCH, dataQuality: dq, windowType },
  };
}

// ---------------------------------------------------------------------------
// Build Period Data
// ---------------------------------------------------------------------------
function buildPeriodData(period, windsorRows, linkedInDemos, ga4Rows, scheduledContacts, pipelineDeals, closedWonDeals) {
  const winFromUTC = toMsUTC(period.from), winToUTC = toMsUTC(period.to, true);
  const winFromET = toMsET(period.from), winToET = toMsET(period.to, true);
  const scheduled = processScheduledContacts(scheduledContacts);
  const pipeline = processPipelineDeals(pipelineDeals, winFromUTC, winToUTC, winFromET, winToET, scheduled.lowTrafficCompanies);
  // Strip the Set from scheduled — it doesn't serialize and isn't needed downstream.
  // Include the new stricter daily series (byDayScale10KPlus) + low10KCount
  // so the Irfan Dashboard's "Demos Booked per Day" exclusion + delta math
  // can see them. Without this, c.scheduled.byDayScale10KPlus is undefined
  // in buildResponse and the dashboard falls back to the old pre-launch-only
  // series.
  const scheduledOut = {
    total: scheduled.total, byDay: scheduled.byDay,
    byDayScale: scheduled.byDayScale, byDayScale10KPlus: scheduled.byDayScale10KPlus, byDayAll: scheduled.byDayAll,
    byWebTraffic: scheduled.byWebTraffic, byWebTrafficTrue: scheduled.byWebTrafficTrue,
    byDayRegular: scheduled.byDayRegular, byDayPre: scheduled.byDayPre,
    regularTotal: scheduled.regularTotal, preTotal: scheduled.preTotal,
    // 0-10K inside regularTotal -- the Pre-Launch % tile's second line. Shipped
    // blank for a deploy because it was missing from this list.
    regular0to10K: scheduled.regular0to10K,
    regularPaid: scheduled.regularPaid, regularOrganicTagged: scheduled.regularOrganicTagged,
    regularUntagged: scheduled.regularUntagged, byDayRegularPaid: scheduled.byDayRegularPaid,
    weekdayRegular: scheduled.weekdayRegular, weekdayPre: scheduled.weekdayPre,
    // Acquisition mix — buildResponse forwards these as scheduledUtm*. This
    // object is an explicit allow-list (it exists to drop the non-serializable
    // lowTrafficCompanies Set), so anything new added to
    // processScheduledContacts' return has to be listed here too or it silently
    // arrives undefined in buildResponse.
    utmSource: scheduled.utmSource, utmMedium: scheduled.utmMedium,
    utmSourceRegular: scheduled.utmSourceRegular, utmMediumRegular: scheduled.utmMediumRegular,
    utmCampaignRegular: scheduled.utmCampaignRegular,
    utmSourcePre: scheduled.utmSourcePre, utmMediumPre: scheduled.utmMediumPre,
    utmCampaignPre: scheduled.utmCampaignPre,
    utmTotalRegular: scheduled.utmTotalRegular, utmTotalPre: scheduled.utmTotalPre,
    utmCampaign: scheduled.utmCampaign, utmTotal: scheduled.utmTotal,
    lowTrafficCount: scheduled.lowTrafficCount, low10KCount: scheduled.low10KCount,
    // Weekday-only mirrors — buildResponse forwards these as
    // scheduledWeekdayTotal{,Prior,LastMonth} so the Weekday Avg deltas
    // compare like-for-like.
    weekdayTotal: scheduled.weekdayTotal,
    weekdayTotalScale: scheduled.weekdayTotalScale,
    weekdayTotalScale10KPlus: scheduled.weekdayTotalScale10KPlus,
    weekdayTotalAll: scheduled.weekdayTotalAll,
    lowTrafficCountWeekday: scheduled.lowTrafficCountWeekday,
    low10KCountWeekday: scheduled.low10KCountWeekday,
  };
  return {
    period,
    adSpend: processAdSpend(windsorRows, linkedInDemos),
    ga4: processGA4(ga4Rows),
    scheduled: scheduledOut,
    pipeline,
    closedWon: processClosedWonDeals(closedWonDeals),
    campaigns: processCampaigns(windsorRows),
  };
}

// ---------------------------------------------------------------------------
// Main Processing
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Marketing Funnel — Monthly historical table (Jan 2026 onwards)
// ---------------------------------------------------------------------------
async function fetchMonthlyAdSpend(apiKey) {
  const from = '2026-01-01', to = fmt(yesterdayET());
  const configs = {
    meta:     { connector:'facebook', fields:'date,spend', demoField:null },
    linkedin: { connector:'linkedin', fields:'date,spend', demoField:null },
    tiktok:   { connector:'tiktok',   fields:'date,spend', demoField:null },
    google:   { connector:'google_ads', fields:'date,spend', demoField:null },
  };
  const promises = [], keys = [];
  for (const [ch, cfg] of Object.entries(configs)) {
    promises.push(azWindsorFetch(apiKey, cfg.connector, from, to, cfg.fields).catch(() => []));
    keys.push(ch);
  }
  const results = await Promise.all(promises);
  // Bucket by month — total AND per-channel
  const byMonth = {};
  const byChannelMonth = {};
  for (let i = 0; i < keys.length; i++) {
    const ch = keys[i], rows = results[i];
    for (const row of rows) {
      if (!row.date) continue;
      const monthKey = row.date.substring(0, 7); // "2026-01"
      const sp = parseFloat(row.spend) || 0;
      if (!byMonth[monthKey]) byMonth[monthKey] = 0;
      byMonth[monthKey] += sp;
      if (!byChannelMonth[monthKey]) byChannelMonth[monthKey] = {};
      if (!byChannelMonth[monthKey][ch]) byChannelMonth[monthKey][ch] = 0;
      byChannelMonth[monthKey][ch] += sp;
    }
  }
  return { byMonth, byChannelMonth };
}

// Deals that reached Webinar Happened, for the Marketing Funnel's per-month
// Qualified Demos. The funnel used to count held demos only (all traffic, no
// webinars), so its CPQD divided by a different population than the Efficiency
// card — the two could never agree.
async function fetchWebinarHappenedAllTime(token) {
  const STAMP = 'hs_v2_date_entered_' + WEBINAR_HAPPENED_STAGE;
  const rows = await hsSearch(token, 'deals', [{
    filters: [{ propertyName: STAMP, operator: 'HAS_PROPERTY' }],
  }], [STAMP, 'average_monthly_web_traffic__cloned_', 'brand_status', 'createdate'], 200,
  [{ propertyName: 'createdate', direction: 'DESCENDING' }], 20);
  // Say the count out loud. An empty result here is indistinguishable on screen
  // from "no webinars happened", and that is precisely how this read zero.
  console.log(`funnel webinars: ${(rows || []).length} deals with a ${STAMP} stamp`);
  return rows;
}

function buildMarketingFunnel(monthlySpendData, allQualified, allClosedWon, allWebinarHappened) {
  const monthlySpend = monthlySpendData.byMonth || monthlySpendData;
  const channelSpend = monthlySpendData.byChannelMonth || {};
  const startYear = 2026, startMonth = 0; // Jan 2026
  const now = new Date();
  const months = [];

  // Generate month list from Jan 2026 to current month
  for (let y = startYear, m = startMonth; ; ) {
    if (y > now.getFullYear() || (y === now.getFullYear() && m > now.getMonth())) break;
    const key = `${y}-${String(m + 1).padStart(2, '0')}`;
    const label = new Date(Date.UTC(y, m, 1)).toLocaleDateString('en-US', { month: 'short', year: 'numeric', timeZone: 'UTC' });
    months.push({ key, label });
    m++;
    if (m > 11) { m = 0; y++; }
  }

  // Bucket qualified deals by month of EFFECTIVE date (rescheduled if set, else date_demo_booked)
  // — same semantic as Demo Quality / Pre-Demo / Post-Demo tables.
  // Qualified Demos, on the SAME definition the Efficiency card uses: demos held
  // excluding pre-launch, plus deals that reached Webinar Happened. Previously
  // this counted held demos at ALL traffic tiers and no webinars at all, so the
  // funnel's CPQD divided spend by a population no other card reported.
  const qualByMonth = {};
  for (const deal of allQualified) {
    const p = deal.properties || {};
    const eff = p.rescheduled_meeting_date || p.date_demo_booked;
    if (!eff) continue;
    if ((p.average_monthly_web_traffic__cloned_ || '') === PRE_LAUNCH_TIER) continue;
    const key = eff.substring(0, 7);
    qualByMonth[key] = (qualByMonth[key] || 0) + 1;
  }
  const STAMP_MF = 'hs_v2_date_entered_' + WEBINAR_HAPPENED_STAGE;
  for (const deal of (allWebinarHappened || [])) {
    const p = deal.properties || {};
    const st = p[STAMP_MF];
    if (!st) continue;
    if ((p.average_monthly_web_traffic__cloned_ || '') === PRE_LAUNCH_TIER) continue;
    const key = String(st).length > 7 && String(st).includes('-')
      ? String(st).substring(0, 7)
      : new Date(Number(st) || st).toISOString().substring(0, 7);
    qualByMonth[key] = (qualByMonth[key] || 0) + 1;
  }

  // Bucket closed-won deals by month of closedate
  const cwByMonth = {};
  const mrrByMonth = {};
  for (const deal of allClosedWon) {
    const p = deal.properties || {};
    if (!p.closedate) continue;
    const cd = new Date(p.closedate);
    const key = `${cd.getFullYear()}-${String(cd.getMonth() + 1).padStart(2, '0')}`;
    cwByMonth[key] = (cwByMonth[key] || 0) + 1;
    mrrByMonth[key] = (mrrByMonth[key] || 0) + (parseFloat(p.amount) || 0);
  }

  // Build rows per month
  const data = months.map(m => {
    const spend = monthlySpend[m.key] || 0;
    const qual = qualByMonth[m.key] || 0;
    const cpqd = qual > 0 ? spend / qual : null;
    const cw = cwByMonth[m.key] || 0;
    const mrr = mrrByMonth[m.key] || 0;
    const cac = cw > 0 ? spend / cw : null;
    const acv = cw > 0 ? mrr / cw : null;
    const arr = mrr * 12;
    return { key: m.key, label: m.label, spend, qualified: qual, cpqd, closedWon: cw, cac, acv, arr, mrr, channels: channelSpend[m.key] || {} };
  });

  // Totals
  const tSpend = data.reduce((s, d) => s + d.spend, 0);
  const tQual = data.reduce((s, d) => s + d.qualified, 0);
  const tCW = data.reduce((s, d) => s + d.closedWon, 0);
  const tMRR = data.reduce((s, d) => s + d.mrr, 0);
  const totals = {
    spend: tSpend, qualified: tQual, cpqd: tQual > 0 ? tSpend / tQual : null,
    closedWon: tCW, cac: tCW > 0 ? tSpend / tCW : null,
    acv: tCW > 0 ? tMRR / tCW : null, arr: tMRR * 12, mrr: tMRR,
  };

  return { months: data, totals };
}

// ── Sign-Up Rate dedicated endpoint ────────────────────────────────────
// The full /api/data handler burns a lot of HubSpot subrequest budget on
// Phase 2 work (cPipe / pmPipe / dqContacts / companyInfoMap batches)
// before getting to the SignUp cohort fetch. By the time fetchCohortDeals
// PerMonth ran, older-month queries (Feb / March) hit the rate-limit wall
// and silently returned [].
//
// This dedicated endpoint has the SAME hsSearch behavior but with a fresh,
// dedicated subrequest budget — there's nothing else competing for it. We
// only do the per-month cohort fetch + owners, then build the cohorts.
// Irfan Special #1 cohort builder — extracted to top-level so both /api/data
// (legacy path) and /api/special1-cohorts can use it. Pure function: filters
// a deal array by date_demo_booked in [fromStr, toStr], excludes pre-launch
// brands, and returns the Closed Won / Demos Held / Pending / Pruned / No
// Show breakdown plus Avg Days to Close stats.
// Buckets won deals by web-traffic tier for one window. Deduped by deal id
// because the two fetches (by closedate, by entered-won stamp) overlap heavily.
function buildSignedTierCohort(rows, fromStr, toStr) {
  const fromMs = toMsET(fromStr), toMs = toMsET(toStr, true);
  const byId = new Map();
  for (const r of (rows || [])) if (r && r.id) byId.set(String(r.id), r);
  const byWebTraffic = {};
  let total = 0, mrr = 0;
  for (const d of byId.values()) {
    const p = d.properties || {};
    const cd = p.closedate;
    if (!cd) continue;
    const ms = isoMs(cd);
    if (isNaN(ms) || ms < fromMs || ms > toMs) continue;
    const key = p.average_monthly_web_traffic__cloned_ || p.average_monthly_web_traffic || '(none)';
    byWebTraffic[key] = (byWebTraffic[key] || 0) + 1;
    total++;
    mrr += (parseFloat(p.amount) || 0);
  }
  return { byWebTraffic, total, mrr, fromDate: fromStr, toDate: toStr };
}

function buildSpecial1Cohort(dealsArr, fromStr, toStr, webinarHeld) {
  const STAGE_APPT = 'appointmentscheduled';
  const STAGE_DEMO_HAPPENED = '1084214349';
  const STAGE_DM = 'decisionmakerboughtin';
  const STAGE_CS = 'contractsent';
  const STAGE_WON = 'closedwon';
  const STAGE_NO_SHOW = '3453957850';
  const STAGE_NOT_A_FIT = '1062974581';
  const fromMs = new Date(fromStr+'T00:00:00Z').getTime();
  const toD = new Date(toStr+'T00:00:00Z');
  const toMs = Date.UTC(toD.getUTCFullYear(), toD.getUTCMonth(), toD.getUTCDate(), 23, 59, 59, 999);
  const _today = new Date();
  const _todayMs = Date.UTC(_today.getUTCFullYear(), _today.getUTCMonth(), _today.getUTCDate(), 23, 59, 59, 999);
  const _floor = (ms) => { const x = new Date(ms); return Date.UTC(x.getUTCFullYear(), x.getUTCMonth(), x.getUTCDate()); };
  const _parseDt = (v) => { if (!v) return NaN; return /^\d+$/.test(v) ? parseInt(v) : new Date(v).getTime(); };
  let allBooked = 0, cntWon = 0, cntAppt = 0, cntDemoHappened = 0, cntDM = 0, cntCS = 0;
  let cntNoShow = 0, cntNotAFit = 0, signedMrrSum = 0;
  // Demos actually HELD, on the same attendance test as the rest of the
  // dashboard. The dealstage sum below cannot stand in for it: a held demo
  // that later moved to Closed Lost counts as held everywhere else and is
  // invisible to a current-stage tally.
  let cntHeld = 0;
  // Attendance-based counts for canonical % Pruned / % No-Show.
  const _att = { attHeld: 0, attNoShow: 0, attCancelled: 0 };
  let daysFromBookedSum = 0, daysFromBookedN = 0;
  let daysFromCreatedSum = 0, daysFromCreatedN = 0;
  let daysToDemoSum = 0, daysToDemoN = 0;   // hs_createdate → date_demo_booked, all deals
  let prelaunchExcluded = 0;
  for (const d of dealsArr) {
    const p = d.properties || {};
    const ddbMs = dateMs(p.date_demo_booked);
    if (isNaN(ddbMs) || ddbMs < fromMs || ddbMs > toMs) continue;
    const wt = (p.average_monthly_web_traffic__cloned_ || p.average_monthly_web_traffic || '').toLowerCase();
    if (wt.indexOf('pre-launch') >= 0) { prelaunchExcluded++; continue; }
    if (demoDidHappen(p.demo_attendance_status, p.demo_given__status)) cntHeld++;
    allBooked++;
    // Canonical prune/no-show exclude small brands (0-10K / Very Small).
    if (!isSmallBrandWT(wt)) attBump(_att, (p.demo_attendance_status || '').trim());
    // "To Demo" — hs_createdate → date_demo_booked, computed across all
    // non-prelaunch booked deals (not gated on STAGE_WON).
    {
      const hcdMs = _parseDt(p.hs_createdate);
      if (!isNaN(hcdMs)) {
        const daysD = (_floor(ddbMs) - _floor(hcdMs)) / 86400000;
        if (daysD >= 0) { daysToDemoSum += daysD; daysToDemoN++; }
      }
    }
    const stage = (p.dealstage||'').trim();
    if (stage === STAGE_WON) {
      cntWon++; signedMrrSum += parseFloat(p.amount)||0;
      const cdMs = isoMs(p.closedate);
      if (!isNaN(cdMs)) {
        const daysB = (_floor(cdMs) - _floor(ddbMs)) / 86400000;
        if (daysB >= 0) { daysFromBookedSum += daysB; daysFromBookedN++; }
        const hcdMs = _parseDt(p.hs_createdate);
        if (!isNaN(hcdMs)) {
          const daysC = (_floor(cdMs) - _floor(hcdMs)) / 86400000;
          if (daysC >= 0) { daysFromCreatedSum += daysC; daysFromCreatedN++; }
        }
      }
    }
    else if (stage === STAGE_APPT) { if (ddbMs <= _todayMs) cntAppt++; }
    else if (stage === STAGE_DEMO_HAPPENED) cntDemoHappened++;
    else if (stage === STAGE_DM) cntDM++;
    else if (stage === STAGE_CS) cntCS++;
    else if (stage === STAGE_NO_SHOW) cntNoShow++;
    else if (stage === STAGE_NOT_A_FIT) cntNotAFit++;
  }
  // Attendance-based, plus the webinar fold — the canonical Qualified Demo
  // rule (demos held excl. pre-launch + deals that reached Webinar Happened).
  // Webinar deals carry no date_demo_booked, so they cannot arrive through the
  // pipeline fetch above; an additive count is the only route, exactly as
  // applyWebinarHeld does for the page figure.
  const demosHeld = cntHeld + (webinarHeld || 0);
  const cntPending = cntAppt + cntDemoHappened + cntDM + cntCS;
  // Canonical % Pruned / % No-Show — attendance ÷ settled outcomes.
  const _ar = attRates(_att.attHeld, _att.attNoShow, _att.attCancelled);
  return {
    heldScale: demosHeld, signed: cntWon,
    heldDemosOnly: cntHeld, webinarHeld: webinarHeld || 0,
    stageSumLegacy: cntWon + cntAppt + cntDemoHappened + cntDM + cntCS,
    pctSigned: demosHeld > 0 ? (cntWon / demosHeld) * 100 : 0,
    allBooked,
    pctPending: demosHeld > 0 ? (cntPending / demosHeld) * 100 : 0,
    pctPruned:  _ar.pctPruned,
    pctNoShow:  _ar.pctNoShow,
    prunedNum: _ar.prunedNum, pruneDenom: _ar.pruneDenom,
    noShowNum: _ar.noShowNum, noShowDenom: _ar.noShowDenom,
    attHeld: _att.attHeld, attNoShow: _att.attNoShow, attCancelled: _att.attCancelled,
    stageCounts: { won: cntWon, appt: cntAppt, demoHappened: cntDemoHappened, dm: cntDM, cs: cntCS, noShow: cntNoShow, notAFit: cntNotAFit },
    newArr: signedMrrSum * 12,
    acv: cntWon > 0 ? signedMrrSum / cntWon : 0,
    avgDaysFromBooked: daysFromBookedN > 0 ? daysFromBookedSum / daysFromBookedN : null,
    avgDaysFromBookedN: daysFromBookedN,
    avgDaysFromCreated: daysFromCreatedN > 0 ? daysFromCreatedSum / daysFromCreatedN : null,
    avgDaysFromCreatedN: daysFromCreatedN,
    avgDaysToClose: daysFromBookedN > 0 ? daysFromBookedSum / daysFromBookedN : null,
    avgDaysToCloseN: daysFromBookedN,
    // hs_createdate → date_demo_booked ("To Demo")
    avgDaysToDemo: daysToDemoN > 0 ? daysToDemoSum / daysToDemoN : null,
    avgDaysToDemoN: daysToDemoN,
    fromDate: fromStr, toDate: toStr,
    prelaunchExcluded,
  };
}

// Dedicated /api/special1-cohorts handler. Always fetches deals for the
// Last Month + MTD windows directly (independent of any page selector) and
// returns both cohorts. Mirrors the signup-cohorts pattern: fresh fetch
// budget, no cross-contamination with /api/data's other work.
async function processSpecial1Request(env) {
  const hsToken = env.HUBSPOT_TOKEN;
  const _now = new Date();
  // Last Month (prior calendar month — full)
  const _pcmFrom = new Date(Date.UTC(_now.getUTCFullYear(), _now.getUTCMonth()-1, 1));
  const _pcmTo   = new Date(Date.UTC(_now.getUTCFullYear(), _now.getUTCMonth(), 0));
  const _pcmFromStr = fmt(_pcmFrom), _pcmToStr = fmt(_pcmTo);
  // MTD (current month so far)
  const _mtdFrom = new Date(Date.UTC(_now.getUTCFullYear(), _now.getUTCMonth(), 1));
  const _mtdFromStr = fmt(_mtdFrom), _mtdToStr = fmt(_now);
  // One fetch covers both: Last Month start → today.
  const deals = await fetchPipelineDeals(hsToken, _pcmFromStr, _mtdToStr);
  console.log(`Special1 dedicated: ${deals.length} deals fetched for ${_pcmFromStr}..${_mtdToStr}`);
  // Webinars that reached Webinar Happened in each window. They carry no
  // date_demo_booked so they cannot arrive via fetchPipelineDeals; counted
  // separately and folded in, exactly as applyWebinarHeld does for the page.
  let _s1WbPcm = 0, _s1WbMtd = 0;
  try {
    const [a, b] = await Promise.all([
      fetchWebinarHeldCount(hsToken, _pcmFromStr, _pcmToStr),
      fetchWebinarHeldCount(hsToken, _mtdFromStr, _mtdToStr),
    ]);
    _s1WbPcm = a || 0; _s1WbMtd = b || 0;
  } catch (e) { console.error('Special1 webinar counts failed:', e && e.message); }

  // Signed brands by traffic tier for the SAME two windows, so one section
  // toggle can drive both tiles. Each window fetched two ways (closedate and
  // the entered-won stamp) and deduped, matching how the page builds its own.
  let signedLastMonth = null, signedMtd = null, signedTierError = null;
  try {
    const [wPcmClose, wPcmEnter, wMtdClose, wMtdEnter] = await Promise.all([
      fetchAnyWonDealsByCloseDate(hsToken, _pcmFromStr, _pcmToStr),
      fetchAnyWonDealsByEnteredWon(hsToken, _pcmFromStr, _pcmToStr),
      fetchAnyWonDealsByCloseDate(hsToken, _mtdFromStr, _mtdToStr),
      fetchAnyWonDealsByEnteredWon(hsToken, _mtdFromStr, _mtdToStr),
    ]);
    signedLastMonth = buildSignedTierCohort(
      filterActiveBrands([...(wPcmClose||[]), ...(wPcmEnter||[])]), _pcmFromStr, _pcmToStr);
    signedMtd = buildSignedTierCohort(
      filterActiveBrands([...(wMtdClose||[]), ...(wMtdEnter||[])]), _mtdFromStr, _mtdToStr);
    console.log(`Special1 signed tiers: lastMonth=${signedLastMonth.total} mtd=${signedMtd.total}`);
  } catch (e) {
    signedTierError = (e && e.message) || 'unknown error';
    console.error('Special1 signed-tier cohort failed:', signedTierError);
  }

  const priorMonthHeldSigned = buildSpecial1Cohort(deals, _pcmFromStr, _pcmToStr, _s1WbPcm);
  const mtdHeldSigned        = buildSpecial1Cohort(deals, _mtdFromStr, _mtdToStr, _s1WbMtd);
  return {
    priorMonthHeldSigned,
    mtdHeldSigned,
    // Signed-by-tier for the same two windows, so the section toggle drives
    // both tiles from one fetch family rather than one tile silently showing a
    // 14-day cohort while the pill says Last Month.
    signedLastMonth,
    signedMtd,
    signedTierError,
    _meta: { generatedAt: new Date().toISOString(), dealsFetched: deals.length, window: { pcm: [_pcmFromStr, _pcmToStr], mtd: [_mtdFromStr, _mtdToStr] } },
  };
}

async function processSignupRequest(env) {
  const hsToken = env.HUBSPOT_TOKEN;
  // Same cohort-month definition as the main handler — current calendar
  // month plus the three prior months (newest first).
  const yd = todayET();
  const cohortMonths = [];
  for (let i = 0; i <= 3; i++) {
    const s = new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth()-i, 1));
    const e = i === 0 ? yd : new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth()-i+1, 0));
    // i===0 is the current calendar month; its `to` is today (not month-end).
    // Flag it so the dashboard can default its demo-date filter to "up to today".
    cohortMonths.push({ from: fmt(s), to: fmt(e), label: s.toLocaleDateString('en-US',{month:'long',year:'numeric',timeZone:'UTC'}), isCurrent: i === 0 });
  }
  // Owners + cohort fetches in parallel — both are cheap and independent.
  const [ownerMap, cohortRes] = await Promise.all([
    fetchOwners(hsToken),
    fetchCohortDealsPerMonth(hsToken, cohortMonths),
  ]);
  const signUpRate = buildSignUpCohorts(cohortRes.union, cohortMonths, ownerMap);
  // Attach per-cohort fetched count + status for the dashboard diagnostic.
  if (signUpRate?.cohorts) {
    for (const c of signUpRate.cohorts) {
      c._fetchedCount = cohortRes.perMonth[c.period.label] ?? null;
      c._fetchStatus = cohortRes.perMonthStatus[c.period.label] ?? null;
    }
  }
  return { signUpRate, _meta: { generatedAt: new Date().toISOString() } };
}

// Revenue Outcome's pilot side (Alex, 2026-11-12): the pilots SIGNED in each
// window, read from the app. A pilot is signed when its fee is paid
// (pilot_fee_paid_at, Eastern day). Since 2026-11-17 it uses the BD Tracker's
// pilot-row sources (Alex: "match BD Tracker sources"):
//  * Signed Pilot Brands = distinct brands with a pilot fee paid in the window,
//                          leaving out ROLLED-OVER pilots: those brands are
//                          paying customers, back in the brand book (the BD
//                          Tracker's rule, and markAppPilots's), so the brand
//                          side already counts their deal -- counting them
//                          here too would double them in the combined total
//  * Post-Pilot MRR      = the BD Tracker's Expected MRR: each OPEN pilot's
//                          price override, else the pilot price list for its
//                          package and starting tier; an ended pilot (opted
//                          out, canceled) adds nothing
//  * Initiation Fees     = Recurly net add-on revenue (recurlyAddOnNet, the
//                          BD Tracker's) of those brands' Recurly accounts,
//                          from lines dated on or after the window's first
//                          day (later refunds net in). A brand whose account
//                          is missing or failed falls back to the app's
//                          pilot_fee_total - refunded, and the count is shown.
// Brands named demo/test are left out, as on the app's Grafana board. Live via
// Grafana when GRAFANA_TOKEN is set, else the nightly Metabase copy. Window
// dates are validated as YYYY-MM-DD before they reach the SQL (custom windows
// come from the request body).
const RO_DAY = /^\d{4}-\d{2}-\d{2}$/;
const RO_PILOT_OPEN = ['awaiting_submit', 'deposit_paid', 'collecting_data', 'live'];   // = BDAPP_PILOT_OPEN
function roPilotWins(wins) {
  return Object.keys(wins).filter(k => wins[k] && RO_DAY.test(wins[k].from) && RO_DAY.test(wins[k].to));
}
// One row per signed pilot whose fee day falls in ANY of the windows.
function roPilotSql(wins, pg) {
  const keys = roPilotWins(wins);
  if (!keys.length) return null;
  const lo = keys.map(k => wins[k].from).sort()[0], hi = keys.map(k => wins[k].to).sort().pop();
  const open = RO_PILOT_OPEN.map(x => `'${x}'`).join(', ');
  return pg
    ? `SELECT v.health_brand_id "BID", to_char((v.pilot_fee_paid_at AT TIME ZONE 'UTC') AT TIME ZONE 'America/New_York', 'YYYY-MM-DD') "DAY",
  v.pilot_fee_total_in_cents - COALESCE(v.refunded_in_cents, 0) "FEE",
  CASE WHEN p.status IN (${open}) THEN COALESCE(p.next_price_override_in_cents, pp.monthly_price_in_cents, 0) ELSE 0 END "POST",
  hb.external_account_id "RA"
FROM pilot_progress v LEFT JOIN pilots p ON p.id = v.pilot_id
LEFT JOIN pilot_prices pp ON pp.package = p.package AND pp.tier = p.starting_tier
LEFT JOIN health_brands hb ON hb.id = v.health_brand_id
WHERE v.brand_name !~* '(demo|test)' AND v.pilot_fee_paid_at IS NOT NULL AND COALESCE(p.status, '') <> 'rolled_over'
  AND ((v.pilot_fee_paid_at AT TIME ZONE 'UTC') AT TIME ZONE 'America/New_York')::date BETWEEN '${lo}' AND '${hi}'`
    : `SELECT v.HEALTH_BRAND_ID BID, TO_CHAR(CONVERT_TIMEZONE('UTC', 'America/New_York', v.PILOT_FEE_PAID_AT), 'YYYY-MM-DD') DAY,
  v.PILOT_FEE_TOTAL_IN_CENTS - COALESCE(v.REFUNDED_IN_CENTS, 0) FEE,
  IFF(p.STATUS IN (${open}), COALESCE(p.NEXT_PRICE_OVERRIDE_IN_CENTS, pp.MONTHLY_PRICE_IN_CENTS, 0), 0) POST,
  hb.EXTERNAL_ACCOUNT_ID RA
FROM MARTS.FCT_PILOT_PROGRESS v LEFT JOIN STAGING.STG_PILOTS p ON p.ID = v.PILOT_ID
LEFT JOIN STAGING.STG_PILOT_PRICES pp ON pp.PACKAGE = p.PACKAGE AND pp.TIER = p.STARTING_TIER
LEFT JOIN STAGING.STG_BRANDS hb ON hb.ID = v.HEALTH_BRAND_ID
WHERE NOT REGEXP_LIKE(v.BRAND_NAME, '.*(demo|test).*', 'is') AND v.PILOT_FEE_PAID_AT IS NOT NULL AND COALESCE(p.STATUS, '') <> 'rolled_over'
  AND TO_DATE(CONVERT_TIMEZONE('UTC', 'America/New_York', v.PILOT_FEE_PAID_AT)) BETWEEN '${lo}' AND '${hi}'`;
}
// Pilot rows → {current, prior, priorMonth}: {n, fees, post, feesFallback} in
// dollars, or null for a window not asked for. netOf(window, brandRow) is the
// brand's Recurly net add-on revenue for that window, or null when it has none
// (then the app fee is used and counted in feesFallback).
function roPilotOf(rows, wins, netOf) {
  const out = {}, ok = roPilotWins(wins);
  for (const k of Object.keys(wins)) {
    if (ok.indexOf(k) < 0) { out[k] = null; continue; }
    const w = wins[k], seen = {};
    let post = 0, appFee = {}, n = 0;
    (rows || []).forEach(r => {
      if (!(r.DAY >= w.from && r.DAY <= w.to)) return;
      const b = String(r.BID);
      if (!seen[b]) { seen[b] = r; n++; appFee[b] = 0; }
      post += Number(r.POST) || 0; appFee[b] += Number(r.FEE) || 0;
    });
    let fees = 0, fb = 0;
    Object.keys(seen).forEach(b => {
      const net = netOf ? netOf(k, seen[b]) : null;
      if (net == null) { fees += appFee[b] / 100; fb++; } else fees += net;
    });
    out[k] = { n, fees: Math.round(fees * 100) / 100, post: post / 100, feesFallback: fb };
  }
  return out;
}
// Recurly net add-on revenue per window for the brands in those windows: one
// line-item read per account (from the earliest window start it is needed
// for), then each window counts the lines dated on/after its own first day.
async function roPilotFees(env, rows, wins) {
  if (!env || !env.RECURLY_API_KEY) return null;
  const keys = roPilotWins(wins), since = {};
  (rows || []).forEach(r => {
    if (!r.RA) return;
    keys.forEach(k => { if (r.DAY >= wins[k].from && r.DAY <= wins[k].to && (!since[r.RA] || wins[k].from < since[r.RA])) since[r.RA] = wins[k].from; });
  });
  const accts = Object.keys(since), lines = {};
  let i = 0;
  const host = RECURLY_HOSTS[0];
  const worker = async () => {
    while (i < accts.length) {
      const a = accts[i++];
      // A day early in UTC: the Eastern filter below does the exact cut.
      const t = new Date(Date.parse(since[a] + 'T00:00:00Z') - 86400000).toISOString();
      try { lines[a] = await recurlyList(env, host, '/accounts/' + encodeURIComponent(a) + '/line_items?limit=200&sort=created_at&order=asc&begin_time=' + encodeURIComponent(t), 20); }
      catch (e) { console.error('Revenue Outcome pilot fees: Recurly account read failed:', _rcScrub(env, e.message)); }
    }
  };
  await Promise.all(Array.from({ length: Math.min(8, accts.length) }, worker));
  return (k, r) => {
    const ls = r.RA && lines[r.RA];
    if (!ls) return null;
    return recurlyAddOnNet(ls.filter(l => (etDayKeyOf(l.created_at) || '') >= wins[k].from)).net;
  };
}
async function fetchRoPilots(env, wins) {
  let liveError = '', rows = null, source = 'live';
  if (env && env.GRAFANA_TOKEN) {
    try {
      const q = roPilotSql(wins, true);
      if (!q) return null;
      rows = await grafanaQuery(env, q);
    } catch (e) {
      liveError = String((e && e.message) || e).split(env.GRAFANA_TOKEN).join('[token]').slice(0, 200);
      console.error('Revenue Outcome pilots: Grafana failed, using the nightly copy:', liveError);
    }
  }
  if (!rows) {
    const q = roPilotSql(wins, false);
    if (!q) return null;
    rows = await mbQuery(env, q);
    source = 'nightly';
  }
  let netOf = null, feesError = '';
  try { netOf = await roPilotFees(env, rows, wins); }
  catch (e) { feesError = _rcScrub(env, (e && e.message) || e); console.error('Revenue Outcome pilot fees: Recurly failed:', feesError); }
  const o = Object.assign(roPilotOf(rows, wins, netOf), { source, feesSource: netOf ? 'recurly' : 'app' });
  if (liveError) o.liveError = liveError;
  if (feesError) o.feesError = feesError;
  return o;
}

// Dedicated, UNCACHED Revenue Outcome endpoint. Computes current / prior /
// last-month closed-won MRR + count LIVE in its own invocation (fresh
// subrequest budget) — so the Revenue Outcome card's vs-prior / vs-LM deltas
// are always accurate, independent of the heavy (and cached) /api/data fetch
// chain whose late prior fetches get starved by the per-invocation subrequest
// budget. Three small same-filter closed-won fetches; nothing cached.
async function processRevenueOutcome(env, windowType, customFrom, customTo, vsFrom, vsTo) {
  const hsToken = env.HUBSPOT_TOKEN;
  const { current, prior, priorMonth } = computeWindows(windowType, customFrom, customTo, vsFrom, vsTo);
  // The pilot side never takes the brand side down with it: a failure is {error}.
  const pilotsP = fetchRoPilots(env, { current, prior, priorMonth })
    .catch(e => ({ error: 'Pilot figures unavailable', detail: String((e && e.message) || e).slice(0, 200) }));
  // hsSearch hands back whatever it had (often nothing) when HubSpot refuses a
  // page, so a refused read looked like a month with no deals and put $0 on the
  // card (seen 2026-11-12). Any HubSpot error during these reads drops the brand
  // side (current/prior/priorMonth null, hsError set); the client then keeps the
  // cached /api/data figures for it. The pilot side does not depend on HubSpot.
  const _hsErr0 = HS_ERR.n;
  const [cCW, pCW, pmCW] = await Promise.all([
    fetchClosedWonDeals(hsToken, current.from, current.to),
    prior ? fetchClosedWonDeals(hsToken, prior.from, prior.to) : Promise.resolve(null),
    priorMonth ? fetchClosedWonDeals(hsToken, priorMonth.from, priorMonth.to) : Promise.resolve(null),
  ]);
  // mrr / count include pilot brands, as they always have; pilotMrr /
  // pilotCount are the pilot share of those same totals, so the client can take
  // them out without a second request when "Include Pilot Brands" is unticked.
  const tot = (deals) => {
    if (!deals) return null;
    const a = filterActiveBrands(deals);
    let m = 0, pm = 0, pc = 0;
    for (const d of a) {
      const amt = parseFloat(d.properties && d.properties.amount) || 0;
      m += amt;
      if (isPilotBrand(d)) { pm += amt; pc++; }
    }
    return { mrr: m, count: a.length, pilotMrr: pm, pilotCount: pc };
  };
  const hsFailed = HS_ERR.n > _hsErr0;
  const pilotRule = hsFailed ? null : await markAppPilots(env, hsToken, [cCW, pCW, pmCW]);
  if (hsFailed) console.error('revenue-outcome: HubSpot refused a closed-won read; brand side left to the cached figures');
  return {
    current: hsFailed ? null : tot(cCW), prior: hsFailed ? null : tot(pCW), priorMonth: hsFailed ? null : tot(pmCW),
    hsError: hsFailed || undefined,
    // 'app' when markAppPilots classified the deals, else 'hubspot' (the field).
    pilotRule: pilotRule ? (pilotRule.ok ? 'app' : 'hubspot') : undefined,
    pilots: await pilotsP,
    period: current, priorPeriod: prior, priorMonthPeriod: priorMonth,
    generatedAt: new Date().toISOString(),
  };
}

async function processRequest(windowType, customFrom, customTo, env, vsFrom, vsTo) {
  const apiKey = env.WINDSOR_API_KEY, hsToken = env.HUBSPOT_TOKEN;
  const { current, prior, priorMonth } = computeWindows(windowType, customFrom, customTo, vsFrom, vsTo);
  const isAllTime = windowType === 'allTime';
  const yd = todayET();

  // Sign-up cohort months: current month first, then 3 months back (descending)
  const cohortMonths = [];
  for (let i = 0; i <= 3; i++) {
    const s = new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth()-i, 1));
    const e = i === 0 ? yd : new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth()-i+1, 0));
    cohortMonths.push({ from: fmt(s), to: fmt(e), label: s.toLocaleDateString('en-US',{month:'long',year:'numeric',timeZone:'UTC'}) });
  }
  // Full cohort window: oldest start → today
  const cohortStart = cohortMonths[cohortMonths.length - 1].from;
  const cohortEnd = fmt(yd);

  // ── Phase 1: Fire all Windsor calls in parallel (no rate limit issue) ──
  // Clamp ad platform dates to WINDSOR_EPOCH (ad data doesn't exist before Nov 2025). GA4 uses full range.
  //
  // Subrequest accounting (the ceiling is 50 for the WHOLE invocation, shared
  // with every HubSpot page — see the SUBREQ block). Two of these groups are
  // window-independent or immutable, so they are cached behind a SINGLE KV key
  // each. One key, not one per fetch: a KV get costs a subrequest too, so N keys
  // replacing N fetches would save nothing.
  //
  //   fetchMonthlyAdSpend  4 Windsor fetches -> 1 KV get   (-3)
  //   priorMonth trio      8 Windsor fetches -> 1 KV get   (-7)
  //
  // That is 10 of the ~35 a Year to Date load had to shed, and it costs nothing:
  // fetchMonthlyAdSpend's range is hardcoded 2026-01-01..yesterday (identical on
  // every window, every request, all day), and priorMonth is a closed calendar
  // month that can never change again.
  const _pmKey = priorMonth ? `pm_windsor_${priorMonth.from}_${priorMonth.to}_v1` : null;
  const windsorPromises = [
    fetchWindsorAds(apiKey, wFrom(current.from), current.to),
    fetchLinkedInDemos(apiKey, wFrom(current.from), current.to),
    fetchGA4(apiKey, current.from, current.to),
    // Date-stamped key: rolls at midnight ET on its own, so it can never go stale.
    kvCachedFetch(env, `monthly_adspend_${fmt(yesterdayET())}_v1`, 43200,
      async () => {
        const r = await fetchMonthlyAdSpend(apiKey);
        // Never cache an empty result — a failed fetch would blank the Marketing
        // Funnel for the whole TTL, which is worse than paying the 4 fetches.
        if (!r || !r.byMonth || !Object.keys(r.byMonth).length) throw new Error('monthlyAdSpend empty — not caching');
        return r;
      }, null),
  ];
  if (prior) windsorPromises.push(fetchWindsorAds(apiKey, wFrom(prior.from), prior.to), fetchLinkedInDemos(apiKey, wFrom(prior.from), prior.to), fetchGA4(apiKey, prior.from, prior.to));
  if (priorMonth) windsorPromises.push(kvCachedFetch(env, _pmKey, 86400,
    async () => {
      const [a, l, g] = await Promise.all([
        fetchWindsorAds(apiKey, wFrom(priorMonth.from), priorMonth.to),
        fetchLinkedInDemos(apiKey, wFrom(priorMonth.from), priorMonth.to),
        fetchGA4(apiKey, priorMonth.from, priorMonth.to),
      ]);
      if (!Array.isArray(a) || !a.length) throw new Error('priorMonth ads empty — not caching');
      return { a, l, g };
    }, null));
  const windsorResults = await Promise.all(windsorPromises);
  let wIdx = 0;
  const cW = windsorResults[wIdx++], cLI = windsorResults[wIdx++], cG = windsorResults[wIdx++];
  const _mas = windsorResults[wIdx++];
  const monthlyAdSpend = _mas || { byMonth: {}, byChannelMonth: {} };
  let pW, pLI, pG; if (prior) { pW = windsorResults[wIdx++]; pLI = windsorResults[wIdx++]; pG = windsorResults[wIdx++]; }
  let pmW, pmLI, pmG;
  if (priorMonth) {
    const _pm = windsorResults[wIdx++] || {};
    // Preserve the pre-cache contract EXACTLY. Note the asymmetry:
    // fetchWindsorAds/fetchGA4 return arrays, but fetchLinkedInDemos returns a
    // NUMBER or null (worker.js fetchLinkedInDemos) and downstream code tests
    // `cLI == null`. Defaulting that one to [] would turn a real 0 into a truthy
    // empty array and read as "LinkedIn fetch succeeded with no demos" when it
    // had actually failed.
    pmW = Array.isArray(_pm.a) ? _pm.a : [];
    pmLI = (typeof _pm.l === 'number') ? _pm.l : null;
    pmG = Array.isArray(_pm.g) ? _pm.g : [];
  }

  // ── Fetch diagnostics ──────────────────────────────────────────────────────
  // Surfaced on the payload (meta.fetchDiag) and rendered by the dashboard, so a
  // silently-empty upstream fetch is visible instead of just showing $0. Windsor
  // helpers swallow their own errors and return [], which is why an outage looks
  // like a legitimate zero — this makes the difference observable.
  const _diagSpend = (rows) => {
    if (!Array.isArray(rows)) return null;
    let s = 0, ds = {};
    for (const r of rows) {
      s += parseFloat(r.spend) || 0;
      const k = (r.datasource || '?').toLowerCase();
      ds[k] = (ds[k] || 0) + (parseFloat(r.spend) || 0);
    }
    return { rows: rows.length, spend: Math.round(s * 100) / 100, byDatasource: ds };
  };
  const fetchDiag = {
    windsorAds:        _diagSpend(cW),
    windsorAdsPrior:   prior ? _diagSpend(pW) : null,
    windsorAdsLastMon: priorMonth ? _diagSpend(pmW) : null,
    linkedInDemos:     (cLI == null ? 'FAILED/EMPTY' : cLI),
    ga4Rows:           Array.isArray(cG) ? cG.length : (cG ? 'object' : 'FAILED/EMPTY'),
    monthlyAdSpendRows: Array.isArray(monthlyAdSpend) ? monthlyAdSpend.length : (monthlyAdSpend ? 'object' : 'FAILED/EMPTY'),
    window: { from: wFrom(current.from), to: current.to },
    subrequests: { total: SUBREQ.n, windsor: SUBREQ.windsor, hubspot: SUBREQ.hubspot, kv: SUBREQ.kv,
                   exhausted: SUBREQ.exhausted, windsorChunksDropped: SUBREQ.windsorDropped },
  };
  // Name the fetches that came back with nothing — the actionable bit.
  fetchDiag.failed = [
    (!cW || !cW.length) && 'windsorAds(current)',
    prior && (!pW || !pW.length) && 'windsorAds(prior)',
    priorMonth && (!pmW || !pmW.length) && 'windsorAds(lastMonth)',
    (!cG || (Array.isArray(cG) && !cG.length)) && 'ga4',
    (!monthlyAdSpend || (Array.isArray(monthlyAdSpend) && !monthlyAdSpend.length)) && 'monthlyAdSpend',
  ].filter(Boolean);
  if (fetchDiag.failed.length) console.error('fetchDiag: empty fetches →', fetchDiag.failed.join(', '), JSON.stringify(fetchDiag.windsorAds));

  // The Disqualification-Form / % Disqualified Routing block used to live here.
  // Deleted: `dqForm`, `dqFormError` and `calRouting` had ZERO consumers — the
  // card was replaced by Ad Budget Pacing (dashboard.html) and the payload
  // fields were still being computed and shipped for nobody. It cost 11
  // subrequests on a Year to Date load (1 forms list + ~6 submission pages + 1
  // analytics-v2 + 1 GA4 pageviews + 2 GA4 routing) out of a 50-subrequest
  // per-invocation ceiling, all of it spent BEFORE the pipeline-deal fetch —
  // which is why Key Metrics and Signed Brands came back as zeros.

  // Irfan Special #2 — MTD signed-deals fetch. Done EARLY (here, not later
  // inside the irfan response block) so it gets subrequest budget before the
  // heavy company/contact batches in Phase 2.
  //   • byClose: hs_is_closed_won=true + closedate in MTD window — pipeline-agnostic
  //   • byEntered: hs_is_closed_won=true + hs_v2_date_entered_closedwon in MTD window —
  //     fallback for default-pipeline deals whose closedate was manually set
  //     outside the MTD window. SKIPPED when current page window is MTD (cCW
  //     + byClose already give full coverage) to conserve subrequests.
  const _irfanMtdToday = new Date();
  const _irfanMtdFrom  = new Date(Date.UTC(_irfanMtdToday.getUTCFullYear(), _irfanMtdToday.getUTCMonth(), 1));
  const _irfanMtdFromStr = fmt(_irfanMtdFrom), _irfanMtdToStr = fmt(_irfanMtdToday);
  const _irfanMtdSkipByEntered = (windowType === 'mtd');
  let _irfanMtdByClose = [], _irfanMtdByEntered = [];
  let _irfanMtdByCloseErr = null, _irfanMtdByEnteredErr = null;
  try {
    const fetches = [
      fetchAnyWonDealsByCloseDate(hsToken, _irfanMtdFromStr, _irfanMtdToStr).catch(e => { _irfanMtdByCloseErr = e.message; return []; }),
    ];
    if (!_irfanMtdSkipByEntered) {
      fetches.push(
        fetchAnyWonDealsByEnteredWon(hsToken, _irfanMtdFromStr, _irfanMtdToStr).catch(e => { _irfanMtdByEnteredErr = e.message; return []; })
      );
    }
    const results = await Promise.all(fetches);
    _irfanMtdByClose = results[0] || [];
    _irfanMtdByEntered = (_irfanMtdSkipByEntered ? [] : (results[1] || []));
    console.log(`Irfan MTD early-fetch: byClose=${_irfanMtdByClose.length} byEntered=${_irfanMtdByEntered.length}${_irfanMtdSkipByEntered?' (skipped, window=mtd)':''} window=${_irfanMtdFromStr}..${_irfanMtdToStr}`);
  } catch(e) {
    console.error('Irfan MTD early-fetch failed:', e);
  }

  // ── Phase 2: Run HubSpot calls sequentially (avoids 429 rate limits) ──
  const cSch = await fetchScheduledContacts(hsToken, current.from, current.to);
  // For Demo Quality: extend pipeline fetch through end of month (processPipelineDeals re-filters to MTD)
  let pipeEndDate = current.to;
  if (windowType === 'mtd' || windowType === 'ytd' || windowType === 'allTime') {
    pipeEndDate = fmt(new Date(Date.UTC(yd.getUTCFullYear(), yd.getUTCMonth() + 1, 0)));
  }
  const cPipe = await fetchPipelineDeals(hsToken, current.from, pipeEndDate);
  console.log(`cPipe: ${cPipe.length} deals (${current.from} to ${pipeEndDate})`);
  // Webinar-stage deals (no demo date) — extra Demo Quality table rows only.
  const cWebinar = await fetchWebinarStageDeals(hsToken, current.from, pipeEndDate);
  console.log(`cWebinar: ${cWebinar.length} webinar-stage deals`);
  const cCW = await fetchClosedWonDeals(hsToken, current.from, current.to);
  // Churned deals that still carry a Close Date in the window — added to the
  // Marketing Funnel "Signed Brands" count (Close Date basis, per request).
  const cChurnedByClose = await fetchChurnedByCloseDate(hsToken, current.from, current.to);
  // fetchDiag is assembled in Phase 1, BEFORE any of these run, so an empty
  // HubSpot fetch never appeared in `failed` — the banner said "some data
  // sources may not have fully loaded" while listing only healthy ad numbers,
  // with nothing naming the actual culprit. Record the Phase 2 counts too.
  fetchDiag.hubspot = {
    scheduledContacts: Array.isArray(cSch) ? cSch.length : 'FAILED',
    pipelineDeals:     Array.isArray(cPipe) ? cPipe.length : 'FAILED',
    closedWon:         Array.isArray(cCW) ? cCW.length : 'FAILED',
    churnedByClose:    Array.isArray(cChurnedByClose) ? cChurnedByClose.length : 'FAILED',
  };
  // closedWon / churned can legitimately be 0 in a window; the two that drive
  // dataQuality (and therefore the banner) cannot.
  // A refusal is not a quiet window. Reported separately so the banner can say
  // which it was instead of printing zeros either way.
  if (HS_ERR.n) fetchDiag.hubspotErrors = { n: HS_ERR.n, statuses: Object.assign({}, HS_ERR.statuses), sample: HS_ERR.sample };
  if (!Array.isArray(cSch) || !cSch.length) fetchDiag.failed.push('hubspot.scheduledContacts');
  if (!Array.isArray(cPipe) || !cPipe.length) fetchDiag.failed.push('hubspot.pipelineDeals');
  console.log(`fetchDiag.hubspot: ${JSON.stringify(fetchDiag.hubspot)}`);
  console.log(`cChurnedByClose: ${cChurnedByClose.length} churned deals with closedate in window`);

  // Fetch priorMonth FIRST so we can derive prior from it in-memory when prior
  // is a strict subset (saves 3 HubSpot calls = up to ~15 subrequests).
  let pmSch, pmPipe, pmCW;
  if (priorMonth) {
    // Cache last-month fetches — these windows are PAST and stable, so caching
    // keeps vs-prior / vs-LM deltas reliable even when live HubSpot calls get
    // rate-limited/starved (which was zeroing them out), and cuts load.
    const _pmK = priorMonth.from + '_' + priorMonth.to;
    pmSch = await kvCachedFetchNE(env, 'pm_sch_' + _pmK, 3600, () => fetchScheduledContacts(hsToken, priorMonth.from, priorMonth.to));
    pmPipe = await kvCachedFetchNE(env, 'pm_pipe_' + _pmK, 3600, () => fetchPipelineDeals(hsToken, priorMonth.from, priorMonth.to));
    pmCW = await kvCachedFetchNE(env, 'pm_cw_' + _pmK, 3600, () => fetchClosedWonDeals(hsToken, priorMonth.from, priorMonth.to));
  }

  // For MTD: prior = April 1..(today-of-month) and priorMonth = April 1..30.
  // prior is a strict subset of priorMonth, so we can filter in-memory.
  // For 7d / lastMonth / custom: prior and priorMonth are disjoint windows, fetch normally.
  let pSch, pPipe, pCW;
  const _priorIsSubsetOfPriorMonth = prior && priorMonth
    && prior.from === priorMonth.from
    && prior.to <= priorMonth.to;
  if (prior && _priorIsSubsetOfPriorMonth && pmSch && pmPipe && pmCW) {
    // Derive prior arrays by filtering pm* sets to prior window.
    const _pFromMs = toMsET(prior.from);
    const _pToMs = toMsET(prior.to, true);
    const _pFromMsUTC = toMsUTC(prior.from);
    const _pToMsUTC = toMsUTC(prior.to, true);
    // pSch derivation: filter pmSch (priorMonth's contacts, already
    // fetched with createdate-in-priorMonth) down to those whose createdate
    // also falls in the prior window.
    //
    // CRITICAL: filter by `createdate`, NOT `date_demo_booked`. Two reasons:
    //   1. fetchScheduledContacts itself filters by createdate, so a fresh
    //      prior fetch returns "contacts created in prior window".
    //   2. processScheduledContacts buckets each contact by ET-local
    //      createdate when populating byDay/dailyTotal.
    // The old date_demo_booked filter produced a population mismatch — e.g.
    // a contact created May 20 (outside MTD-prior May 1..5) but with
    // date_demo_booked May 3 would be included, while a contact created
    // May 3 with date_demo_booked May 20 would be excluded. The resulting
    // pSch counts didn't match a fresh same-window fetch, which is exactly
    // the "MTD shows +30 but manual shows +12" symptom users reported.
    // Use ET-anchored bounds (_pFromMs/_pToMs) since createdate is a
    // datetime property and the source fetch uses toMsET().
    pSch = pmSch.filter(c => {
      const crMs = isoMs(c.properties?.createdate);
      return !isNaN(crMs) && crMs >= _pFromMs && crMs <= _pToMs;
    });
    // Match fetchPipelineDeals's three OR filter groups:
    //   (1) date_demo_booked in window (UTC)
    //   (2) rescheduled_meeting_date in window (UTC)
    //   (3) demo_attendance_status IN [No Show, Cancelled before demo] AND hs_createdate in window (ET)
    const _missedStatuses = new Set(['No Show', 'Cancelled before demo']);
    pPipe = pmPipe.filter(d => {
      const p = d.properties || {};
      const dbMs = dateMs(p.date_demo_booked);
      const rmMs = dateMs(p.rescheduled_meeting_date);
      const crMs = isoMs(p.hs_createdate);
      return (!isNaN(dbMs) && dbMs >= _pFromMsUTC && dbMs <= _pToMsUTC)
          || (!isNaN(rmMs) && rmMs >= _pFromMsUTC && rmMs <= _pToMsUTC)
          || (_missedStatuses.has(p.demo_attendance_status) && !isNaN(crMs) && crMs >= _pFromMs && crMs <= _pToMs);
    });
    pCW = pmCW.filter(d => {
      const ms = isoMs(d.properties?.closedate);
      return !isNaN(ms) && ms >= _pFromMs && ms <= _pToMs;
    });
    console.log(`prior derived from priorMonth in-memory (saved 3 fetches): pSch=${pSch.length} pPipe=${pPipe.length} pCW=${pCW.length}`);
  } else if (prior) {
    // Disjoint prior window (7d / lastMonth / custom) — also a stable past
    // period, so cache it (non-empty only) for reliable deltas.
    const _pK = prior.from + '_' + prior.to;
    pSch = await kvCachedFetchNE(env, 'p_sch_' + _pK, 3600, () => fetchScheduledContacts(hsToken, prior.from, prior.to));
    pPipe = await kvCachedFetchNE(env, 'p_pipe_' + _pK, 3600, () => fetchPipelineDeals(hsToken, prior.from, prior.to));
    pCW = await kvCachedFetchNE(env, 'p_cw_' + _pK, 3600, () => fetchClosedWonDeals(hsToken, prior.from, prior.to));
  }

  // ── DQ enrichment (contacts + companies) — moved AFTER the prior/priorMonth
  // fetches so those stable, delta-critical calls claim subrequest budget first.
  // The companies loop below can fire 50-100+ paginated searches; running it
  // last means a budget/rate-limit wall degrades DQ enrichment (graceful) rather
  // than blanking vs-prior / vs-LM deltas (which it was doing).
  // Fetch contacts for Demo Quality — website + engagement data matched by company name
  const dqContacts = await fetchContactsForDQ(hsToken, current.from, pipeEndDate);
  console.log(`dqContacts: ${dqContacts.length} contacts for DQ matching`);
  const contactInfoMap = {}; // keyed by normalized company name
  const dqUniqueDomains = new Set();
  for (const c of dqContacts) {
    const p = c.properties || {};
    const company = (p.company || '').trim().toLowerCase();
    const email = (p.email || '');
    const domain = email.includes('@') ? email.split('@')[1].toLowerCase() : '';
    const info = {
      contactId: c.id,
      name: ((p.firstname||'') + ' ' + (p.lastname||'')).trim(),
      website: p.website || '',
      aboutContact: p.role_at_company || '',
      lastOpen: p.hs_sales_email_last_opened || null,
      lastClick: p.hs_sales_email_last_clicked || null,
      lastReply: p.hs_sales_email_last_replied || null,
      lastContacted: p.notes_last_contacted || null,
      hasOpen: !!p.hs_sales_email_last_opened,
      hasClick: !!p.hs_sales_email_last_clicked,
      hasReply: !!p.hs_sales_email_last_replied,
      inSequence: p.hs_sequences_is_enrolled === 'true',
      sequenceName: p.hs_latest_sequence_enrolled || '',
      webTraffic: p.average_monthly_web_traffic || '',
      slName: p.sl_last_demo_name || '',
      slPct: p.sl_last_demo_completion_percent || '',
      webinarDate: p.webinar_date || '',
      webinarAttended: (p.webinar_has_attended || '').toString().toLowerCase() === 'true',
    };
    if (company) contactInfoMap[company] = info;
    const personalDomains = ['gmail.com','yahoo.com','hotmail.com','aol.com','outlook.com','icloud.com','protonmail.com'];
    if (domain && !personalDomains.includes(domain)) {
      contactInfoMap['_domain_' + domain] = info;
      dqUniqueDomains.add(domain);
    }
  }
  // Build companyInfoMap (industry/timezone/size/web traffic) — keyed by domain + _name_<companyName>
  const companyInfoMap = {};
  const dqDomainArr = [...dqUniqueDomains];
  // This runs ONE hsSearch per 50 domains and the domain count scales with the
  // cohort, so a Year to Date window turned it into dozens of subrequests. It was
  // the main contributor to "Too many subrequests by single Worker invocation",
  // which made every fetch queued after it return nothing — pipelineDeals,
  // closedWon and churnedByClose all came back 0 while contacts (fetched first)
  // were fine. This map only DECORATES Demo Quality rows with industry/timezone,
  // so capping the tail is far better than losing the whole response.
  const DQ_MAX_DOMAIN_BATCHES = 8;   // 400 domains
  const _dqLimit = Math.min(dqDomainArr.length, DQ_MAX_DOMAIN_BATCHES * 50);
  if (dqDomainArr.length > _dqLimit) {
    console.warn(`companyInfoMap: enriching ${_dqLimit} of ${dqDomainArr.length} domains — capped to protect the subrequest budget`);
  }
  for (let ci = 0; ci < _dqLimit; ci += 50) {
    const batch = dqDomainArr.slice(ci, ci + 50);
    const companyResults = await hsSearch(hsToken, 'companies', [{
      filters: [{ propertyName: 'domain', operator: 'IN', values: batch }],
    }], ['domain','name','industry','company_time_zone','company_size_bucket','revenue_tier',
         'monthly_visitor_tier','demo_prep_briefing','main_products','target_customer_description','description']);
    for (const co of companyResults) {
      const cp = co.properties || {};
      const d = (cp.domain || '').toLowerCase();
      if (d) companyInfoMap[d] = {
        industry: cp.industry || '', timezone: cp.company_time_zone || '',
        size: cp.company_size_bucket || '', revenue: cp.revenue_tier || '',
        webTraffic: cp.monthly_visitor_tier || '', demoPrep: cp.demo_prep_briefing || '',
        mainProducts: cp.main_products || '', targetCustomer: cp.target_customer_description || '',
        description: cp.description || '',
      };
      const nm = (cp.name || '').trim().toLowerCase();
      if (nm) companyInfoMap['_name_' + nm] = companyInfoMap[d];
    }
  }
  console.log(`Executive DQ: ${Object.keys(companyInfoMap).length} companies matched`);

  // Owners change rarely — cache 30 min so this isn't re-paginated every load.
  const ownerMap = await kvCachedFetch(env, 'owners_cache_v1', 1800, () => fetchOwners(hsToken), {});

  // Sign-Up Rate cohorts are now served by a dedicated /api/signup-cohorts
  // endpoint (processSignupRequest) that has its own fresh HubSpot
  // subrequest budget. Removing the fetch from /api/data frees ~12-20
  // subrequests for the rest of the handler — exactly the budget that
  // older SignUp months used to silently lose.
  //
  // cohortDeals kept as an empty fallback so the Irfan PCM union code
  // (_addAll(cohortDeals)) is a harmless no-op. April PCM data still
  // comes from pmPipe; cohortDeals was only adding cross-month
  // redundancy.
  const cohortDeals = [];

  // All-time deals for rep summary and marketing funnel.
  //
  // Two different filter definitions in play:
  //  • Rep sign-up stats use isQualifiedOpp (demo happened AND qual_outcome = Qualified) — historical.
  //  • Marketing Funnel uses the KPI-aligned definition: demo_attendance_status IN
  //    [Demo Given (originally scheduled), Demo Given (rescheduled)] — matches Total CPQD KPI denom.
  //
  // For allTime window we filter cPipe in-memory (it already covers the full date range).
  // For other windows we issue dedicated queries — fetchAllQualifiedDeals already uses the KPI definition;
  // for rep stats we apply the stricter isQualifiedOpp filter on the result client-side here.
  let allTimeClosedWon, allTimeQualifiedForFunnel, allTimeQualifiedForReps;
  if (isAllTime) {
    allTimeClosedWon = filterActiveBrands(cCW);
    const activePipe = filterActiveBrands(cPipe);
    allTimeQualifiedForFunnel = activePipe.filter(d => {
      const p = d.properties||{};
      return demoDidHappen(p.demo_attendance_status, p.demo_given__status);
    });
    allTimeQualifiedForReps = activePipe.filter(d => {
      const p = d.properties||{};
      return isQualifiedOpp(p.demo_attendance_status, p.demo_qualification_outcome, p.demo_given__status);
    });
    console.log(`allTime: reusing cCW (${allTimeClosedWon.length}), funnel-qualified (${allTimeQualifiedForFunnel.length}), rep-qualified (${allTimeQualifiedForReps.length})`);
  } else {
    // These two scan the ENTIRE deal history (no date bound) and grow with the
    // database — together the single biggest chunk of the handler's subrequest
    // budget on non-AllTime windows. They're window-independent (same result
    // for MTD / Last Month / etc.), so cache 15 min. This is the primary fix
    // for the "Too many subrequests" failures the dashboard started hitting.
    const [allQualKpi, _cw] = await Promise.all([
      kvCachedFetchNE(env, 'alltime_qualified_v2', 900, () => fetchAllQualifiedDeals(hsToken)),
      kvCachedFetchNE(env, 'alltime_closedwon_v1', 900, () => fetchAllClosedWon(hsToken)),
    ]);
    allTimeClosedWon = _cw;
    allTimeQualifiedForFunnel = allQualKpi;
    // Apply the stricter rep-stats filter on the KPI result set (no extra HubSpot subrequest).
    allTimeQualifiedForReps = allQualKpi.filter(d => {
      const p = d.properties||{};
      return isQualifiedOpp(p.demo_attendance_status, p.demo_qualification_outcome, p.demo_given__status);
    });
    console.log(`allTime fetched: cw (${allTimeClosedWon.length}), funnel-qualified (${allTimeQualifiedForFunnel.length}), rep-qualified (${allTimeQualifiedForReps.length})`);
  }

  // ── Build period data (filter out Paused/Churned deals via deal-level brand_status on ALL windows) ──
  // Pilot deals by the app's rule before the closed-won totals are taken (the
  // Revenue Outcome card's first paint reads their pilot share).
  await markAppPilots(env, hsToken, [cCW, pCW, pmCW]);
  const currentData = buildPeriodData(current, cW, cLI, cG, cSch, filterActiveBrands(cPipe), filterActiveBrands(cCW));
  const priorData = prior ? buildPeriodData(prior, pW, pLI, pG, pSch, filterActiveBrands(pPipe), filterActiveBrands(pCW)) : null;
  const priorMonthData = priorMonth ? buildPeriodData(priorMonth, pmW, pmLI, pmG, pmSch, filterActiveBrands(pmPipe), filterActiveBrands(pmCW)) : null;
  // The Revenue Outcome (MRR/ARR) vs-prior & vs-LM deltas read prior/last-month
  // closed-won MRR + count. The dedicated prior fetches run late in the handler
  // and can return empty/partial under the subrequest budget (hsSearch swallows
  // errors and returns []), which made those deltas unreliable / stale even on
  // Refresh. Recompute prior + last-month closed-won MRR + count UNCONDITIONALLY
  // from the KV-cached all-time closed-won set (same dealstage=closedwon filter,
  // active-brands only), sliced to each window by closedate. Past windows are
  // settled so the ≤15-min-cached set is exact for them. Only mrr + count are
  // overridden — byRep / byChannel (Channel Performance attribution) are left as
  // the dedicated fetch produced them. Current stays on its own fresh fetch.
  if (allTimeClosedWon && allTimeClosedWon.length) {
    const _activeAll = filterActiveBrands(allTimeClosedWon);
    const _cwWin = (from, to) => { const lo=toMsET(from), hi=toMsET(to,true); return _activeAll.filter(dd=>{ const ms=isoMs(dd.properties&&dd.properties.closedate); return !isNaN(ms)&&ms>=lo&&ms<=hi; }); };
    const _cwSum = (arr) => arr.reduce((s,dd)=>s+(parseFloat(dd.properties&&dd.properties.amount)||0),0);
    if (priorData && prior) { const a=_cwWin(prior.from, prior.to); priorData.closedWon.mrr=_cwSum(a); priorData.closedWon.count=a.length; }
    if (priorMonthData && priorMonth) { const a=_cwWin(priorMonth.from, priorMonth.to); priorMonthData.closedWon.mrr=_cwSum(a); priorMonthData.closedWon.count=a.length; }
  }

  // Webinar tier ("Very Small") — sourced inline via fetchScheduledContacts
  // which now ORs in the Livestorm Webinars segment. processScheduled-
  // Contacts buckets those contacts into byWebTraffic['Very Small'] (and
  // excludes them from byDay/byDayScale/total per spec). No separate
  // override needed. Surface the final count on _webinarDebug for the
  // Network-tab inspection.
  currentData._webinarDebug = {
    source: 'fetchScheduledContacts OR hs_object_source_detail_1=Livestorm Webinars',
    finalCur: (currentData.scheduled?.byWebTraffic || {})['Very Small'] || 0,
    finalPrior: (priorData?.scheduled?.byWebTraffic || {})['Very Small'] || 0,
    finalPriorMonth: (priorMonthData?.scheduled?.byWebTraffic || {})['Very Small'] || 0,
  };

  // signUpRate is no longer computed in /api/data — the dashboard fetches
  // it from the dedicated /api/signup-cohorts endpoint instead. Skipping
  // the build saves a CPU loop and (more importantly) avoids using the
  // per-request HubSpot subrequest budget on a path no current consumer
  // reads. quarterlyHistory remains here since it's used by Detailed
  // Dashboard's All Time view.
  currentData.quarterlyHistory = isAllTime ? buildQuarterlyHistory(filterActiveBrands(cCW), current.from, current.to) : null;
  // Signed Brands (Marketing Funnel) counts closed-won brands + churned deals
  // that still carry a Close Date in the window (per request).
  currentData.signedChurnedByCloseCount = cChurnedByClose.length;

  // ── Marketing Funnel (monthly historical table) ──
  // Uses KPI-aligned definition: count of deals with demo_attendance_status IN [Demo Given orig, Demo Given resched].
  // Webinar Happened deals for the funnel's Qualified Demos. KV-cached like the
  // other all-time funnel inputs: identical on every request within the TTL.
  let _mfWebinars = [];
  try {
    _mfWebinars = await kvCachedFetchNE(env, 'alltime_webinar_happened_v1', 900,
      () => fetchWebinarHappenedAllTime(hsToken));
  } catch (e) { console.error('funnel webinar fetch failed:', e && e.message); }
  const _mfWebActive = filterActiveBrands(_mfWebinars || []);
  console.log(`funnel inputs: ${(allTimeQualifiedForFunnel||[]).length} held, ${_mfWebActive.length} webinars (of ${(_mfWebinars||[]).length} fetched)`);
  currentData.marketingFunnel = buildMarketingFunnel(monthlyAdSpend, allTimeQualifiedForFunnel, filterActiveBrands(allTimeClosedWon), _mfWebActive);

  // ── Trend Analysis (Brand Dashboard) ──────────────────────────────────────
  // A fixed trailing window, deliberately NOT the page's date filter — the same
  // contract the Clinician section ships under, and the reason both share
  // clnTrendWindow rather than each carrying a lookback constant.
  //
  // KV-cached as a whole. The window ends at the same day on every request and
  // the series is a daily rollup, so one build serves every user AND every page
  // window: switching the page filter does not recompute it. That is what makes
  // the two extra HubSpot searches affordable on a path whose HubSpot calls are
  // deliberately sequential to dodge 429s.
  //
  // The Signed stat was removed from the card, and with it the closed-won slice
  // and the churned-by-close fetch that fed it — one HubSpot search per cache
  // build that nothing read. The series is now contacts + Windsor only.
  {
    const _btWin = clnTrendWindow(fmt(yd));
    currentData.trendRange = _btWin;
    try {
      currentData.trend = await kvCachedFetch(env, `brand_trend_${_btWin.from}_${_btWin.to}_v8`, 1800,
        async () => {
          // HubSpot FIRST, and only then the ad fetch. Kicked off the other way
          // round, the trend's own Windsor chunker can spend the subrequest
          // pool before the single HubSpot search runs — and hsSearch returns
          // [] without making one HTTP call once SUBREQ.exhausted is set. That
          // is the same zero-demo series with HubSpot perfectly healthy,
          // reproducible on every rebuild, so ordering is load-bearing here.
          const _hsErr0 = HS_ERR.n;
          const _sch = await fetchScheduledContacts(hsToken, _btWin.from, _btWin.to);
          // Sign Ups: closed won (active brands, as Signed Brands counts them)
          // plus churned since, by close date, over the same window.
          const [_cw, _ch] = await Promise.all([
            fetchClosedWonDeals(hsToken, _btWin.from, _btWin.to),
            fetchChurnedByCloseDate(hsToken, _btWin.from, _btWin.to),
          ]);
          const _signed = filterActiveBrands(_cw || []).concat(_ch || []);
          const _hsRefused = (HS_ERR.n > _hsErr0) || SUBREQ.exhausted;
          const _w = await fetchWindsorAds(apiKey, wFrom(_btWin.from), _btWin.to);
          // Never cache a series with no ad rows at all — that is a failed
          // Windsor fetch, and caching it would flatten the chart for the TTL.
          if (!Array.isArray(_w) || !_w.length) throw new Error('brand trend: no Windsor rows — not caching');
          // The HubSpot half had no such guard, which is what drew Count 0 /
          // CVR 0.00% / Cost Per — under a healthy Ad Spend area for a full TTL
          // on 2026-10-09. Tested as a REFUSAL rather than merely "empty":
          // HS_ERR counts calls refused at the HTTP level or skipped because
          // the pool was spent, so a genuinely quiet window still caches as the
          // real zero it is, while a failure never does.
          if (!Array.isArray(_sch) || (!_sch.length && _hsRefused)) {
            throw new Error('brand trend: HubSpot refused — not caching');
          }
          if (!_sch.length) console.warn('brand trend: 0 contacts with no HubSpot error — caching a real zero');
          const t = buildBrandTrend(_sch, _w, _btWin.from, _btWin.to, _signed);
          console.log(`brand trend: ${_sch.length} contacts, ${_w.length} ad rows -> ${t.day.length}d/${t.week.length}w/${t.month.length}m`);
          return t;
        }, null);
    } catch (e) { console.error('brand trend failed:', e && e.message); currentData.trend = null; }
  }

  // ── Demo Quality page: use cPipe directly (already fetched through end of month above) ──
  const _mapDQDeal = (d) => {
    const p = d.properties || {};
    return {
      id: String(d.id),
      dealname: p.dealname || '',
      date_demo_booked: p.date_demo_booked || '',
      demo_given__status: p.demo_given__status || '',
      demo_attendance_status: p.demo_attendance_status || '',
      demo_qualification_outcome: p.demo_qualification_outcome || '',
      rescheduled_meeting_date: p.rescheduled_meeting_date || '',
      disqualification_reason: p.disqualification_reason || '',
      dealstage: p.dealstage || '',
      createdate: p.createdate || '',
      hs_createdate: p.hs_createdate || '',
      hubspot_owner_id: p.hubspot_owner_id || '',
      utm_source: p.utm_source || '',
      utm_medium: p.utm_medium || '',
      utm_campaign: p.utm_campaign || '',
      utm_content: p.utm_content || '',
      // Cloned web-traffic tier — lets the client-side prune/no-show recomputes
      // exclude small brands consistently with the worker (same source field).
      wtCloned: p.average_monthly_web_traffic__cloned_ || '',
      website: '',
    };
  };
  const demoQualityDeals = filterActiveBrands(cPipe).map(_mapDQDeal);
  console.log(`demoQualityDeals: ${demoQualityDeals.length}`);

  // Webinar-stage deals (Webinar Registered / Attended, no demo date) — extra
  // rows for the Demo Quality TABLE only (kept out of demo metrics). Deduped
  // against the demo deals by id.
  const _dqIds = new Set(demoQualityDeals.map(x => x.id));
  const webinarDeals = filterActiveBrands(cWebinar || []).map(_mapDQDeal).filter(x => !_dqIds.has(x.id));
  console.log(`webinarDeals: ${webinarDeals.length}`);

  // A Qualified Demo is a held demo (excl. pre-launch) OR a webinar that reached
  // Webinar Happened. The demo half is counted in processPipelineDeals; the
  // webinar half has to be fetched, because those deals never enter that loop.
  let _wbCur = null, _wbPri = null, _wbPm = null;
  try {
    [_wbCur, _wbPri, _wbPm] = await Promise.all([
      fetchWebinarHeldCount(hsToken, current.from, current.to),
      prior ? fetchWebinarHeldCount(hsToken, prior.from, prior.to) : Promise.resolve(null),
      priorMonth ? fetchWebinarHeldCount(hsToken, priorMonth.from, priorMonth.to) : Promise.resolve(null),
    ]);
    console.log(`webinars held: cur=${_wbCur} prior=${_wbPri} pm=${_wbPm}`);
  } catch (e) { console.error('webinar held count failed:', e && e.message); }
  // Folded OUTSIDE the try: applyWebinarHeld also puts the qualification rate on
  // the current definition, and that has to hold even when the webinar fetch
  // threw — otherwise a transient 429 silently reverts the rate to the old one.
  applyWebinarHeld(currentData, _wbCur);
  applyWebinarHeld(priorData, _wbPri);
  applyWebinarHeld(priorMonthData, _wbPm);

  // Deals reached through a contact whose Webinar Date falls in the window, for
  // "Demos to occur" and "Demos supposed to happen". Costs a contacts search
  // plus one association batch per 100 contacts, per period — affordable on the
  // paid plan's 1000-subrequest budget.
  let _wdCur = null, _wdPri = null, _wdPm = null;
  try {
    [_wdCur, _wdPri, _wdPm] = await Promise.all([
      fetchWebinarDateDealIds(hsToken, current.from, current.to),
      prior ? fetchWebinarDateDealIds(hsToken, prior.from, prior.to) : Promise.resolve(null),
      priorMonth ? fetchWebinarDateDealIds(hsToken, priorMonth.from, priorMonth.to) : Promise.resolve(null),
    ]);
    console.log(`webinar-date deals: cur=${_wdCur?.dealIds?.size ?? 'n/a'} (from ${_wdCur?.contacts ?? 0} contacts)`
      + ` prior=${_wdPri?.dealIds?.size ?? 'n/a'} pm=${_wdPm?.dealIds?.size ?? 'n/a'}`);
  } catch (e) { console.error('webinar-date deal lookup failed:', e && e.message); }
  applyWebinarDateDeals(currentData, _wdCur);
  applyWebinarDateDeals(priorData, _wdPri);
  applyWebinarDateDeals(priorMonthData, _wdPm);

  // Sales-pipeline deal stages for the Conversion Funnel: ONE search over the span
  // that covers all three windows, sliced in memory. Long spans (YTD, All Time --
  // up to ~30 pages) are KV-cached; a month or two is ~3 pages and stays live.
  let _bsf = null;
  try {
    const _bsFrom = [current.from, prior && prior.from, priorMonth && priorMonth.from].filter(Boolean).sort()[0];
    // The LATEST end too: a custom Compare range can run past the current one.
    const _bsTo = [current.to, prior && prior.to, priorMonth && priorMonth.to].filter(Boolean).sort().pop();
    const _bsSpan = (toMsET(_bsTo) - toMsET(_bsFrom)) / 86400000;
    // A refused fetch throws (fetchBrandStageDeals). Live, that lands in the catch
    // and the card says the stages did not load. Through KV it comes back as the
    // stale copy, or [] -- and a span this long is never genuinely empty.
    const _bsDeals = _bsSpan > 92
      ? await kvCachedFetchNE(env, `brand_stage_deals_v2_${_bsFrom}_${_bsTo}`, 1800, () => fetchBrandStageDeals(hsToken, _bsFrom, _bsTo))
      : await fetchBrandStageDeals(hsToken, _bsFrom, _bsTo);
    if (_bsSpan > 92 && !_bsDeals.length) throw new Error('no deals over a long span -- refused, not empty');
    _bsf = {
      cur: buildBrandStageFunnel(_bsDeals, current.from, current.to),
      prior: prior ? buildBrandStageFunnel(_bsDeals, prior.from, prior.to) : null,
      lm: priorMonth ? buildBrandStageFunnel(_bsDeals, priorMonth.from, priorMonth.to) : null,
    };
    console.log(`brand stage funnel: ${_bsDeals.length} deals fetched, cohort cur=${_bsf.cur?.total}`);
  } catch (e) { console.error('brand stage funnel failed:', e && e.message); }

  const resp = buildResponse(currentData, priorData, priorMonthData, isAllTime, ownerMap, windowType);
  resp.brandStageFunnel = _bsf;
  // Clinician channel "won" is Fully Onboarded, not closed-won — see
  // fetchClinicianOnboardedCount. Applied after the build so nothing else in the
  // response shape has to know about it.
  try {
    const _clnWon = await fetchClinicianOnboardedCounts(hsToken, current, prior, priorMonth);
    applyClinicianWon(resp.adSpend && resp.adSpend.channels, _clnWon);
  } catch (e) { console.error('clinician won count failed:', e && e.message); }
  // Recount at the end: fetchDiag is built mid-flight, so its snapshot misses
  // everything issued after it. This is the number to read in the tail log.
  fetchDiag.subrequests = { total: SUBREQ.n, windsor: SUBREQ.windsor, hubspot: SUBREQ.hubspot, kv: SUBREQ.kv,
                            exhausted: SUBREQ.exhausted, windsorChunksDropped: SUBREQ.windsorDropped };
  console.log(`SUBREQ TOTAL for ${wFrom(current.from)}..${current.to}: ${subreqSummary()}`);
  if (resp.meta) resp.meta.fetchDiag = fetchDiag;   // upstream fetch visibility
  resp.demoQualityDeals = demoQualityDeals;
  resp.webinarDeals = webinarDeals;
  resp.contactInfoMap = contactInfoMap;
  resp.companyInfoMap = companyInfoMap;

  // ── Irfan Dashboard — Special Time-Bound Tiles ──
  // Always use fixed windows (last 14 days, prior calendar month), independent of
  // the page time selector. Where possible, reuse already-fetched data instead of
  // making extra HubSpot subrequests (Cloudflare Workers cap at 50/request).
  resp.irfan = {};

  // Tile #1 — Signed Deals (toggle: Last Month / MTD).
  // Moved to dedicated /api/special1-cohorts endpoint (processSpecial1Request).
  // The dashboard fetches that separately so the data stays time-bound to its
  // own toggle, regardless of the page-level window selector. No work needed
  // here, saving subrequests for the rest of /api/data.

  // Tile #2 — Closed-won deals in the last 14 days, aggregated by web-traffic tier
  // at signing time (deal property average_monthly_web_traffic__cloned_).
  // Strategy: combine already-fetched closed-won sets (cCW/pCW/pmCW) + always
  // do a fresh dedicated fetch, then take the union. This way reuse helps when
  // subrequest budget is tight, and the fresh fetch is the source of truth
  // for anything outside the dashboard's natural windows.
  try {
    const _today = new Date();
    const _from14 = new Date(_today); _from14.setUTCDate(_from14.getUTCDate()-14);
    const _fromStr14 = fmt(_from14), _toStr14 = fmt(_today);
    // Use midnight UTC bounds so the entire start day (14 days ago) is included
    // regardless of what hour the worker happens to run at.
    const _needFromMs = Date.UTC(_from14.getUTCFullYear(), _from14.getUTCMonth(), _from14.getUTCDate(), 0, 0, 0, 0);
    const _needToMs = Date.UTC(_today.getUTCFullYear(), _today.getUTCMonth(), _today.getUTCDate(), 23, 59, 59, 999);
    // Step 1: collect from already-fetched closed-won sets
    const _combined = new Map();
    const _addAll = (arr) => { if (!arr) return; for (const x of arr) _combined.set(x.id, x); };
    _addAll(cCW); _addAll(pCW); _addAll(pmCW);
    const cachedSourceCounts = { cCW: cCW?.length||0, pCW: pCW?.length||0, pmCW: pmCW?.length||0 };
    // Step 2: also do a dedicated fetch for the 14-day range (handles windows
    // like lastMonth where the existing fetches don't reach today)
    let freshFetched = [];
    try {
      freshFetched = await fetchClosedWonDeals(hsToken, _fromStr14, _toStr14) || [];
    } catch(fe) {
      console.warn('Irfan last-14 fresh fetch failed (will fall back to cached):', fe.message);
    }
    for (const x of freshFetched) _combined.set(x.id, x);
    // Step 3: filter the union by closedate
    const irfanCW14 = [];
    for (const dl of _combined.values()) {
      const cd = dl.properties?.closedate;
      if (!cd) continue;
      const cdMs = isoMs(cd);
      if (!isNaN(cdMs) && cdMs >= _needFromMs && cdMs <= _needToMs) irfanCW14.push(dl);
    }
    const signedLast14ByWebTraffic = {};
    let totalSignedLast14 = 0, totalSignedLast14MRR = 0;
    for (const dl of irfanCW14) {
      const pp = dl.properties || {};
      const wtRaw = pp.average_monthly_web_traffic__cloned_ || pp.average_monthly_web_traffic || '';
      const key = wtRaw || '(none)';
      signedLast14ByWebTraffic[key] = (signedLast14ByWebTraffic[key]||0) + 1;
      totalSignedLast14++;
      totalSignedLast14MRR += parseFloat(pp.amount)||0;
    }
    resp.irfan.signedLast14ByWebTraffic = signedLast14ByWebTraffic;
    resp.irfan.totalSignedLast14 = totalSignedLast14;
    resp.irfan.totalSignedLast14MRR = totalSignedLast14MRR;
    resp.irfan.last14FromDate = _fromStr14;
    resp.irfan.last14ToDate = _toStr14;
    // Diagnostics exposed for in-page debugging
    resp.irfan.last14Debug = {
      cached: cachedSourceCounts,
      fresh: freshFetched.length,
      unionAfterDedupe: _combined.size,
      filtered: irfanCW14.length,
    };
    console.log(`Irfan last-14: cached={cCW:${cachedSourceCounts.cCW},pCW:${cachedSourceCounts.pCW},pmCW:${cachedSourceCounts.pmCW}} fresh=${freshFetched.length} union=${_combined.size} filtered=${irfanCW14.length} signed=${totalSignedLast14} (${_fromStr14} to ${_toStr14}), MRR ${totalSignedLast14MRR}, tiers ${Object.keys(signedLast14ByWebTraffic).join('|')}`);

    // Same shape, but for the CURRENT CALENDAR MONTH (Month-to-Date toggle).
    // Uses the EARLY-FETCHED MTD results (_irfanMtdByClose + _irfanMtdByEntered)
    // captured before Phase 2's heavy company/contact batches so they had full
    // subrequest budget. Unioned with the last-14 cohort as final safety net.
    const _mtdFromStr = _irfanMtdFromStr, _mtdToStr = _irfanMtdToStr;
    const _mtdFromMs = _irfanMtdFrom.getTime();
    const _mtdToMs = Date.UTC(_irfanMtdToday.getUTCFullYear(), _irfanMtdToday.getUTCMonth(), _irfanMtdToday.getUTCDate(), 23, 59, 59, 999);
    // Three-way union:
    //   (1) deals where closedate is in MTD window  → _irfanMtdByClose
    //   (2) deals where hs_v2_date_entered_closedwon is in MTD window → _irfanMtdByEntered
    //   (3) deals from the last-14 union whose closedate is in MTD window  → fallback
    const _mtdMap = new Map();
    for (const x of (_irfanMtdByClose||[]))   _mtdMap.set(x.id, x);
    const _mtdAfterClose = _mtdMap.size;
    for (const x of (_irfanMtdByEntered||[])) _mtdMap.set(x.id, x);
    const _mtdAfterEntered = _mtdMap.size;
    for (const x of _combined.values()) {
      const cd = x.properties?.closedate;
      if (!cd) continue;
      const cdMs = isoMs(cd);
      if (!isNaN(cdMs) && cdMs >= _mtdFromMs && cdMs <= _mtdToMs) _mtdMap.set(x.id, x);
    }
    const signedMtdByWebTraffic = {};
    let totalSignedMtd = 0, totalSignedMtdMRR = 0;
    for (const dl of _mtdMap.values()) {
      const pp = dl.properties || {};
      const wtRaw = pp.average_monthly_web_traffic__cloned_ || pp.average_monthly_web_traffic || '';
      const key = wtRaw || '(none)';
      signedMtdByWebTraffic[key] = (signedMtdByWebTraffic[key]||0) + 1;
      totalSignedMtd++;
      totalSignedMtdMRR += parseFloat(pp.amount)||0;
    }
    resp.irfan.signedMtdByWebTraffic = signedMtdByWebTraffic;
    resp.irfan.totalSignedMtd = totalSignedMtd;
    resp.irfan.totalSignedMtdMRR = totalSignedMtdMRR;
    resp.irfan.mtdFromDate = _mtdFromStr;
    resp.irfan.mtdToDate = _mtdToStr;
    resp.irfan.mtdDebug = {
      byClose: (_irfanMtdByClose||[]).length,
      byEntered: (_irfanMtdByEntered||[]).length,
      enteredAdds: _mtdAfterEntered - _mtdAfterClose,
      unionAdds: _mtdMap.size - _mtdAfterEntered,
      total: _mtdMap.size,
      byCloseError: _irfanMtdByCloseErr,
      byEnteredError: _irfanMtdByEnteredErr,
    };
    console.log(`Irfan MTD (dual-filter early-fetch): byClose=${(_irfanMtdByClose||[]).length} byEntered=${(_irfanMtdByEntered||[]).length} enteredAdds=${_mtdAfterEntered - _mtdAfterClose} unionAdds=${_mtdMap.size - _mtdAfterEntered} total=${_mtdMap.size} signed=${totalSignedMtd} (${_mtdFromStr} to ${_mtdToStr}), MRR ${totalSignedMtdMRR}, tiers ${Object.keys(signedMtdByWebTraffic).join('|')}`);
  } catch(e) {
    console.error('Irfan last-14-days fetch failed:', e);
    resp.irfan.last14Error = e.message;
  }

  return resp;
}

// ---------------------------------------------------------------------------
// Utility
// ---------------------------------------------------------------------------
function r2(n) { return Math.round(n*100)/100; }
function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }
function effM(cr) { return cr > 0 ? (1 - Math.pow(1 - cr, 12)) / cr : 12; }

// ---------------------------------------------------------------------------
// Analyzer — Per-Connector Windsor + UTM Attribution Join
// ---------------------------------------------------------------------------
const AZ_CONNECTORS = {
  meta:     { connector:'facebook',   demoField:'conversions_submit_application_total', hasFreq:true, thumbField:'thumbnail_url' },
  google:   { connector:'google_ads', demoField:'conversions', hasFreq:false, thumbField:null },
  youtube:  { connector:'google_ads', demoField:'conversions', hasFreq:false, thumbField:null },
  linkedin: { connector:'linkedin',   demoField:'externalwebsiteconversions', hasFreq:false, thumbField:'creative_thumbnail' },
  tiktok:   { connector:'tiktok',     demoField:'conversions', hasFreq:true, thumbField:null },
  // demoField null: neither connector reports a demo-equivalent conversion.
  // Reddit only exposes per-action counters (conversion_page_visit_clicks etc.
  // — page visits, not demos, so counting them as Conversions would mislead);
  // OpenAI Ads has no conversion metric at all. Spend/clicks/impressions are
  // real. Matches the 0 these channels show in Channel Performance.
  // Same Meta connector/fields; the campaign-name filter is what separates them.
  clinician:{ connector:'facebook',   demoField:CLINICIAN_CONV_FIELDS, hasFreq:true, thumbField:'thumbnail_url' },
  reddit:   { connector:'reddit',     demoField:null, hasFreq:false, thumbField:null },
  chatgpt:  { connector:'openai_ads', demoField:null, hasFreq:false, thumbField:null },
};

const AZ_PAGE_SIZE = 5000;
// OpenAI Ads rejects OUTRIGHT any request whose date_to is today or later —
// it fails the whole request rather than returning rows up to yesterday, which
// is what every other connector does. azWindsorFetch swallows the error and
// returns [], so a live window (MTD, WTD, today) silently emptied the entire
// ChatGPT channel: spend, campaigns, ad groups, all zero. Cap the end date for
// the connectors that behave this way; the rest keep asking for today.
const WINDSOR_NO_TODAY = new Set(['openai_ads']);
function windsorCapTo(connector, to) {
  if (!WINDSOR_NO_TODAY.has(connector)) return to;
  const y = fmt(yesterdayET());
  return to > y ? y : to;
}

// _chunked=true is passed by azWindsorFetchAll, which handles a capped response
// by bisecting the range; only an UNCHUNKED caller hitting the cap is a silent
// data-loss bug worth warning about.
async function azWindsorFetch(apiKey, connector, from, to, fields, _chunked) {
  to = windsorCapTo(connector, to);
  if (to < from) return [];   // window was entirely today — nothing to ask for
  const url = `https://connectors.windsor.ai/${connector}?api_key=${apiKey}&date_from=${from}&date_to=${to}&fields=${fields}&page_size=${AZ_PAGE_SIZE}`;
  for (let i = 0; i < AZ_MAX_ATTEMPTS; i++) {
    if (SUBREQ.exhausted) return [];
    // Backstop: stop BEFORE the platform limit rather than letting it throw, which
    // surfaces as a bare 503 with no JSON body and no diagnosis.
    if (SUBREQ.n >= SUBREQ_HARD_MAX) {
      SUBREQ.softFail++;
      if (!SUBREQ.exhausted) { SUBREQ.exhausted = true; console.error(`SUBREQ HARD CAP ${SUBREQ_HARD_MAX} reached — ${subreqSummary()}`); }
      return [];
    }
    try {
      SUBREQ.n++; SUBREQ.windsor++;
      const r = await fetch(url);
      // A refusal (not a rate limit or a server error) is permanent for this
      // run: no retry, no soft failure -- the connector is simply unavailable,
      // recorded so the payload can say so, and the other channels still cache.
      if ([400, 401, 403, 404].indexOf(r.status) >= 0) {
        azDrain(r);
        if (!SUBREQ.unavail[connector]) console.error(`Az Windsor ${connector}: ${r.status} — treated as unavailable (not connected in Windsor?)`);
        SUBREQ.unavail[connector] = r.status;
        return [];
      }
      if (!r.ok) { azDrain(r); throw new Error(`Windsor ${connector} ${r.status}`); }
      const j = await r.json();
      const rows = j.data || [];
      if (!_chunked && rows.length >= AZ_PAGE_SIZE) {
        console.warn(`Az Windsor ${connector} HIT THE ${AZ_PAGE_SIZE}-ROW CAP for ${from}..${to} — Windsor returns earliest dates first and drops the rest, so the most recent data in this window is MISSING. This caller should use azWindsorFetchAll.`);
      }
      return rows;
    } catch(e) {
      // A retry after the pool is gone can only fail again — and the 1-2s sleep
      // between attempts is what turned this into a multi-minute hang.
      if (noteSubreqError(e)) return [];
      if (i < 2) await sleep(1000*(i+1));
      else { SUBREQ.softFail++; console.error(`Az Windsor ${connector}:`, e.message); return []; }
    }
  }
  return [];
}

// Windsor's connectors API has NO offset/page pagination — one request is capped
// at page_size rows (5000). For high-cardinality fetches (Meta creatives come
// back at date × ad × placement × ad-set grain — ~600 rows/DAY) a multi-week
// window blows past 5000 and Windsor silently drops the overflow. It returns
// earliest dates first, so recently-launched creatives disappear from the tables
// entirely (the reported "missing creative" bug). Fetch in date sub-ranges and,
// whenever a range comes back AT the cap (= truncated), bisect it and retry — so
// coverage self-adjusts to however many rows/day the account actually has.
async function azWindsorFetchAll(apiKey, connector, from, to, fields, chunkDays = 30, onChunk = null) {
  // Cap here too, not just in azWindsorFetch: otherwise the chunker builds
  // sub-ranges that sit entirely past the cap and burns calls returning [].
  to = windsorCapTo(connector, to);
  if (to < from) return [];
  const _azAllT0 = Date.now();
  let _kept = 0;
  const addDays = (ds, n) => { const d = new Date(ds + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return fmt(d); };
  const daysBetween = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  const out = [];
  const stack = [];
  let s = from, seed = 0;
  while (s <= to && seed++ < 800) { let e = addDays(s, chunkDays - 1); if (e > to) e = to; stack.push([s, e]); s = addDays(e, 1); }
  let calls = 0;
  while (stack.length && calls < 800) {
    // Windsor's share is capped so the HubSpot deal fetches sharing this
    // invocation's pool always have room. Dropping the tail of an ad table on a
    // year-wide window is a far better failure than zeroing every deal metric.
    if (SUBREQ.exhausted || SUBREQ.windsorPlanned + AZ_RESERVE_PER_CHUNK > WINDSOR_CALL_BUDGET) {
      SUBREQ.windsorDropped += stack.length;
      console.warn(`azWindsorFetchAll ${connector}: stopping with ${stack.length} chunk(s) unfetched — ${subreqSummary()}`);
      break;
    }
    // Take a wave off the stack and fetch it concurrently. The budget is checked
    // while filling the wave as well as before it, so a wave can never push
    // SUBREQ.windsor past WINDSOR_CALL_BUDGET even though its calls overlap.
    const wave = [];
    while (wave.length < AZ_CHUNK_CONCURRENCY && stack.length && calls < 800
           && SUBREQ.windsorPlanned + AZ_RESERVE_PER_CHUNK <= WINDSOR_CALL_BUDGET) {
      wave.push(stack.pop()); calls++;
      SUBREQ.windsorPlanned += AZ_RESERVE_PER_CHUNK;   // reserve BEFORE awaiting
    }
    if (!wave.length) break;
    // Handle each chunk AS IT ARRIVES, not after the whole wave. Collecting the
    // wave first held concurrency x connectors x up-to-AZ_PAGE_SIZE rows at once
    // — with 7 connectors fetching concurrently that peak is larger than the
    // whole-window row set this folding exists to avoid, and it is what pushed
    // the Worker past its 128MB limit once chunks stopped being serial.
    await Promise.all(wave.map(([a, b]) =>
      azWindsorFetch(apiKey, connector, a, b, fields, true)
        .then(rows => {
          // Bisection is unchanged: a chunk that came back AT the row cap was
          // truncated by Windsor, so it is split and retried on a later wave.
          if (rows.length >= AZ_PAGE_SIZE && a !== b) {
            const mid = addDays(a, Math.floor(daysBetween(a, b) / 2));
            stack.push([a, mid], [addDays(mid, 1), b]);  // truncated → split & retry
          } else if (onChunk) {
            // Fold and drop, before the rest of the wave has even landed.
            _kept += rows.length; onChunk(rows);
          } else {
            out.push(...rows);
          }
        })
        .catch(() => {})));
  }
  const _el = Date.now() - _azAllT0;
  // Only the slow ones, or this drowns the useful lines on a short window.
  if (_el > 3000) console.log(`azChunk ${connector} ${from}..${to} d=${chunkDays}: ${calls} call(s), ${onChunk ? _kept + ' row(s) folded' : out.length + ' row(s)'}, ${_el}ms`);
  return out;
}

// Normalize campaign status across connectors
// Meta: ACTIVE, PAUSED | Google: ENABLED | LinkedIn: ACTIVE, PAUSED, COMPLETED | TikTok: CAMPAIGN_STATUS_ENABLE, CAMPAIGN_STATUS_DISABLE
function normStatus(raw) {
  const s = (raw||'').toUpperCase().trim();
  if (['ACTIVE','ENABLED','CAMPAIGN_STATUS_ENABLE'].includes(s)) return 'ACTIVE';
  // ADSET_PAUSED / AD_PAUSED = the entity's own status is on, but a parent
  // (ad set / campaign) is paused → not delivering → treat as PAUSED so it
  // doesn't leak through as raw badge text.
  if (['PAUSED','CAMPAIGN_PAUSED','ADSET_PAUSED','AD_PAUSED','CAMPAIGN_STATUS_DISABLE'].includes(s)) return 'PAUSED';
  if (s === 'COMPLETED') return 'COMPLETED';
  if (s === 'REMOVED' || s === 'DELETED' || s === 'ARCHIVED') return 'REMOVED';
  return s || null;
}

// Roll a daily row's status into an entity (campaign / ad set / creative).
// Rule: latest date wins, but ACTIVE wins ties on that date. Windsor returns
// effective_status at the child grain (one row per ad set/ad with its CURRENT
// status), so a campaign with a mix of active + paused children produces both
// ACTIVE and PAUSED rows on the same date. Picking the last-processed row
// arbitrarily flagged delivering campaigns as Paused. Preferring ACTIVE among
// the latest-date rows matches Meta's Delivery column: a parent is "Active"
// if any child is active. obj must carry a `_statusDate` (init '') + `status`.
function rollupStatus(obj, rawUpper, dateStr) {
  if (!rawUpper) return;
  const st = normStatus(rawUpper);
  const d = dateStr || '';
  if (d > (obj._statusDate || '')) { obj.status = st; obj._statusDate = d; }
  else if (d === obj._statusDate && st === 'ACTIVE') { obj.status = 'ACTIVE'; }
}

async function fetchAzCampaigns(apiKey, from, to) {
  const base = 'date,campaign_name,spend,clicks,impressions';
  // LinkedIn per-connector endpoint uses 'campaign' not 'campaign_name'
  // Reddit uses campaign_name; OpenAI Ads only has `campaign` (no _name).
  // Both are .catch-guarded so a failure on these newer connectors can't reject
  // Promise.all and take the established channels down with them.
  // Campaign rows fold per chunk and are dropped, like creatives. A YTD facebook
  // campaign fetch is ~19k rows; holding every connector's at once contributed to
  // exceeding the Worker's 128MB limit. aggRows is a function declaration, so it
  // is hoisted and usable from these closures.
  const cm = { meta:{}, clinician:{}, google:{}, youtube:{}, tiktok:{}, reddit:{}, chatgpt:{} };
  const foldFb = rows => {
    aggRowsFold(rows, 'meta', AZ_CONNECTORS.meta, r => !isClinicianCampaign(r.campaign_name), undefined, cm.meta);
    aggRowsFold(rows, 'clinician', AZ_CONNECTORS.clinician, r => isClinicianCampaign(r.campaign_name), undefined, cm.clinician);
  };
  const foldGa = rows => {
    aggRowsFold(rows, 'google', AZ_CONNECTORS.google, r => !/\byt\b|youtube/i.test(r.campaign_name||''), undefined, cm.google);
    aggRowsFold(rows, 'youtube', AZ_CONNECTORS.youtube, r => /\byt\b|youtube/i.test(r.campaign_name||''), undefined, cm.youtube);
  };
  const [fbRows, gaRows, liCampRows, liDemoTotal, ttRows, rdRows, oaRows] = await Promise.all([
    // adset_promoted_object drops this to ad-set grain; aggRows re-aggregates by
    // campaign_name so spend/demo totals are unchanged, and azWindsorFetchAll
    // paginates so the extra rows can't be truncated.
    azWindsorFetchAll(apiKey, 'facebook', from, to, base+',conversions_submit_application_total,conversions_schedule_total,frequency,effective_status'+META_LEAD_FIELDS+META_CAPI_FIELDS+META_PROMOTED_OBJ_FIELD+META_CONV_ARRAY_FIELD, 30, foldFb),
    azWindsorFetchAll(apiKey, 'google_ads', from, to, base+',conversions,campaign_status', 30, foldGa),
    azWindsorFetchAll(apiKey, 'linkedin', from, to, 'date,campaign,campaign_group_name,spend,clicks,impressions,campaign_status'),
    fetchLinkedInDemos(apiKey, from, to),
    azWindsorFetchAll(apiKey, 'tiktok', from, to, base+',conversions,frequency,campaign_status', 30, rows => aggRowsFold(rows, 'tiktok', AZ_CONNECTORS.tiktok, undefined, undefined, cm.tiktok)),
    azWindsorFetchAll(apiKey, 'reddit', from, to, base+',campaign_status', 30, rows => aggRowsFold(rows, 'reddit', AZ_CONNECTORS.reddit, undefined, undefined, cm.reddit)).catch(e => { console.error('Reddit campaign fetch:', e.message); return []; }),
    azWindsorFetchAll(apiKey, 'openai_ads', from, to, 'date,campaign,spend,clicks,impressions,campaign_status', 30, rows => aggRowsFold(rows, 'chatgpt', AZ_CONNECTORS.chatgpt, undefined, undefined, cm.chatgpt)).catch(e => { console.error('OpenAI campaign fetch:', e.message); return []; }),
  ]);

  // Split so the row loop can run per CHUNK while the post-processing — which
  // DELETES c.freqVals and c.dates — runs exactly once at the end. Folding the
  // whole thing deleted those arrays after the first chunk, and the next chunk
  // then pushed to undefined.
  function aggRowsFold(rows, ch, cfg, filterFn, demoFilterFn, camps) {
    for (const row of rows) {
      if (filterFn && !filterFn(row)) continue;
      // OpenAI Ads returns `campaign`, every other connector `campaign_name`.
      const name = row.campaign_name || row.campaign || '(no name)';
      if (!camps[name]) camps[name] = { name, spend:0, clicks:0, impressions:0, demos:0, freqVals:[], dates:[], status:null, _statusDate:'' };
      camps[name].spend += parseFloat(row.spend)||0;
      camps[name].clicks += parseInt(row.clicks)||0;
      camps[name].impressions += parseInt(row.impressions)||0;
      if (row.date) camps[name].dates.push(row.date);
      // Track status (effective_status for Meta, campaign_status for others) —
      // pick the value from the row with the LATEST date so the displayed
      // status always reflects the most recent known state. Last-row-wins
      // produced inconsistent results across windows (e.g. a campaign paused
      // mid-month would show ACTIVE on MTD because an earlier row's status
      // overwrote the final paused row depending on Windsor's row order).
      // Latest date wins, ACTIVE wins ties (see rollupStatus) — so a campaign
      // with both active and paused ad sets reads ACTIVE like Meta's Delivery.
      rollupStatus(camps[name], (row.effective_status || row.campaign_status || '').toUpperCase(), row.date);
      // Only count demos if demoFilterFn passes (or no filter)
      if (!demoFilterFn || demoFilterFn(row)) {
        camps[name].demos += chDemoCount(ch, cfg, row);
      }
      if (cfg.hasFreq && row.frequency != null && row.frequency !== '') camps[name].freqVals.push(parseFloat(row.frequency));
    }
  }
  function aggRowsFinish(camps) {
    let tS=0,tC=0,tI=0,tD=0,fAll=[];
    for (const c of Object.values(camps)) {
      tS+=c.spend; tC+=c.clicks; tI+=c.impressions; tD+=c.demos;
      c.ctr = c.impressions>0?(c.clicks/c.impressions)*100:0;
      c.cpd = c.demos>0?c.spend/c.demos:null;
      c.frequency = c.freqVals.length?c.freqVals.reduce((a,b)=>a+b,0)/c.freqVals.length:null;
      if (c.freqVals.length) fAll.push(...c.freqVals);
      delete c.freqVals;
      delete c._statusDate;
      // Compute date range
      if (c.dates.length) {
        c.dates.sort();
        c.firstDate = c.dates[0];
        c.lastDate = c.dates[c.dates.length-1];
        const fd = new Date(c.firstDate+'T12:00:00Z'), ld = new Date(c.lastDate+'T12:00:00Z');
        c.activeDays = Math.round((ld-fd)/86400000)+1;
      } else { c.firstDate=null; c.lastDate=null; c.activeDays=0; }
      delete c.dates;
      c.capiConv = capiConvLabel(c.name, null);  // campaign-level (spans its ad sets)
    }
    return { campaigns:camps, totals:{ spend:tS, clicks:tC, impressions:tI, demos:tD, ctr:tI>0?(tC/tI)*100:0, cpd:tD>0?tS/tD:null, frequency:fAll.length?fAll.reduce((a,b)=>a+b,0)/fAll.length:null }};
  }
  function aggRows(rows, ch, cfg, filterFn, demoFilterFn) {
    const camps = {};
    aggRowsFold(rows, ch, cfg, filterFn, demoFilterFn, camps);
    return aggRowsFinish(camps);
  }


  const liDemoFilter = r => (r.conversion_name||'').toLowerCase().includes('demo request');

  // LinkedIn hierarchy differs from Meta: Campaign Group (≈ Meta Campaign) →
  // Campaign (≈ Meta ad set) → Creative. Windsor's `campaign` field is the
  // mid-level Campaign; `campaign_group_name` is the top-level group. So the
  // Campaigns table is built from GROUPS and the Ad Sets table from the
  // individual campaigns. Per-connector rows use `campaign`, no `datasource`.
  function aggLinkedIn(rows, totalDemos) {
    const _mk = (name) => ({ name, campaign:'', spend:0, clicks:0, impressions:0, demos:0, dates:[], status:null, _statusDate:'' });
    const groups = {}, sets = {};
    for (const row of rows) {
      const setName = row.campaign || row.campaign_name || '(no name)';
      const grpName = row.campaign_group_name || setName; // fall back to campaign when group missing
      if (!sets[setName]) { sets[setName] = _mk(setName); sets[setName].campaign = grpName; }
      if (!groups[grpName]) groups[grpName] = _mk(grpName);
      for (const b of [sets[setName], groups[grpName]]) {
        b.spend += parseFloat(row.spend)||0;
        b.clicks += parseInt(row.clicks)||0;
        b.impressions += parseInt(row.impressions)||0;
        if (row.date) b.dates.push(row.date);
        // Latest date wins, ACTIVE wins ties (see rollupStatus).
        rollupStatus(b, (row.campaign_status || '').toUpperCase(), row.date);
      }
    }
    const _finalize = (obj) => {
      let tS=0,tC=0,tI=0;
      for (const c of Object.values(obj)) {
        tS+=c.spend; tC+=c.clicks; tI+=c.impressions;
        c.ctr = c.impressions>0?(c.clicks/c.impressions)*100:0;
        c.frequency = null; c.cpd = null;
        delete c._statusDate;
        if (c.dates.length) {
          c.dates.sort(); c.firstDate=c.dates[0]; c.lastDate=c.dates[c.dates.length-1];
          const fd=new Date(c.firstDate+'T12:00:00Z'),ld=new Date(c.lastDate+'T12:00:00Z');
          c.activeDays=Math.round((ld-fd)/86400000)+1;
        } else { c.firstDate=null; c.lastDate=null; c.activeDays=0; }
        delete c.dates;
      }
      return { tS, tC, tI };
    };
    const g = _finalize(groups); _finalize(sets);
    const tD = totalDemos || 0;
    return {
      campaigns: groups,                                     // Campaigns table = campaign groups
      adsets: Object.values(sets).sort((a,b)=>b.spend-a.spend), // Ad Sets table = individual campaigns
      totals:{ spend:g.tS, clicks:g.tC, impressions:g.tI, demos:tD, ctr:g.tI>0?(g.tC/g.tI)*100:0, cpd:tD>0?g.tS/tD:null, frequency:null }
    };
  }

  return {
    // One facebook fetch, split two ways — Meta excludes Clinician Targeting and
    // Clinician takes only those, so no campaign is counted in both.
    // Already folded per chunk above; fbRows/gaRows/ttRows/rdRows/oaRows are empty.
    meta:     aggRowsFinish(cm.meta),
    clinician: aggRowsFinish(cm.clinician),
    google:   aggRowsFinish(cm.google),
    youtube:  aggRowsFinish(cm.youtube),
    // LinkedIn stays accumulated: aggLinkedIn is a different shape and the
    // connector returns ~12k rows for a year, well inside budget.
    linkedin: aggLinkedIn(liCampRows.filter(r => !isRetiredLinkedInGroup(r.campaign_group_name)), liDemoTotal),
    tiktok:   aggRowsFinish(cm.tiktok),
    reddit:   aggRowsFinish(cm.reddit),
    chatgpt:  _applyManualConv(aggRowsFinish(cm.chatgpt), 'chatgpt', from, to),
  };
}

// Attempt creative-level fetch (may timeout — graceful fallback)
// The per-row creative fold, lifted out of fetchAzCreatives unchanged so it can
// run per CHUNK as rows arrive. Mutates the four aggregate maps and keeps no
// reference to `rows`, so each chunk is collectable as soon as it is folded.
function _foldCreRows(ch, cfg, rows, map, campCreMap, adsetCreMap, placementMap, tm) {
  for (const row of rows) {
      const campName = row.campaign_name || row.campaign || '';
      const isYT = /\byt\b|youtube/i.test(campName);
      const rCh = /google/.test(cfg.connector) ? (isYT ? 'youtube' : 'google') : ch;
      if (rCh !== ch) continue;
      // Meta and Clinician share the facebook connector, so split its creatives
      // by campaign name — each creative lands in exactly one of the two.
      if (ch === 'clinician' && !isClinicianCampaign(campName)) continue;
      if (ch === 'meta' && isClinicianCampaign(campName)) continue;
      const name = row.ad_name || row.ad || '(no creative)';
      // Placement tracking (Meta only — other connectors don't return these fields)
      if (row.publisher_platform || row.platform_position) {
        const plat = row.publisher_platform || 'unknown';
        const pos = row.platform_position || 'unknown';
        const pKey = plat + '|' + pos;
        if (!placementMap[pKey]) placementMap[pKey] = { platform: plat, position: pos, spend:0, clicks:0, impressions:0, demos:0 };
        placementMap[pKey].spend += parseFloat(row.spend)||0;
        placementMap[pKey].clicks += parseInt(row.clicks)||0;
        placementMap[pKey].impressions += parseInt(row.impressions)||0;
        const pDemo = chDemoCount(ch, cfg, row);
        placementMap[pKey].demos += Math.round(pDemo);
        // Per-creative placement breakdown
        if (!map[name]) map[name] = { name, spend:0, clicks:0, impressions:0, demos:0, freqVals:[], thumbnail: tm[name] || null, campaignName: campName, videoP25:0, _dates:[], _placements:{} };
        if (!map[name]._placements[pKey]) map[name]._placements[pKey] = { platform: plat, position: pos, spend:0, clicks:0, impressions:0, demos:0 };
        map[name]._placements[pKey].spend += parseFloat(row.spend)||0;
        map[name]._placements[pKey].clicks += parseInt(row.clicks)||0;
        map[name]._placements[pKey].impressions += parseInt(row.impressions)||0;
        map[name]._placements[pKey].demos += Math.round(pDemo);
      }
      // Flat aggregation
      if (!map[name]) map[name] = { name, spend:0, clicks:0, impressions:0, demos:0, freqVals:[], thumbnail: tm[name] || null, campaignName: campName, videoP25:0, _dates:[], _placements:{}, status:null, _statusDate:'' };
      // Roll up ad_status: latest date wins, ACTIVE wins ties (see rollupStatus).
      // _rowStatus/_rowDate are reused by the per-campaign + per-ad-set maps below.
      const _rowStatus = (row.effective_status || row.ad_status || row.adStatus || '').toString().toUpperCase();
      const _rowDate = row.date || '';
      const _rowCreated = (row.ad_created_time || '').slice(0, 10);  // YYYY-MM-DD launch date, constant per ad
      rollupStatus(map[name], _rowStatus, _rowDate);
      if (_rowCreated && !map[name].createdDate) map[name].createdDate = _rowCreated;
      // A flat creative can run in both a Demo and a Webinar ad set — accumulate
      // whichever CAPI conversions its ad sets use, then combine at finalize.
      { const _cl = capiConvLabel(campName, row.adset_name); if (_cl.indexOf('Demo') >= 0) map[name]._capiDemo = 1; if (_cl.indexOf('Webinar') >= 0) map[name]._capiWeb = 1; if (_cl === 'Lead Forms') map[name]._capiLead = 1; }
      map[name].spend += parseFloat(row.spend)||0;
      if (!map[name]._campSpend) map[name]._campSpend = {};
      if (!map[name]._campSpend[campName]) map[name]._campSpend[campName] = 0;
      map[name]._campSpend[campName] += parseFloat(row.spend)||0;
      map[name].clicks += parseInt(row.clicks)||0;
      map[name].impressions += parseInt(row.impressions)||0;
      if (row.date) map[name]._dates.push(row.date);
      // Parse video_p25 (Meta only — nested array with action_type/value)
      if (row.video_p25_watched_actions) {
        const vArr = Array.isArray(row.video_p25_watched_actions) ? row.video_p25_watched_actions : [];
        for (const v of vArr) { if (v && v.value) map[name].videoP25 += parseInt(v.value)||0; }
      }
      if (ch !== 'linkedin') {
        map[name].demos += chDemoCount(ch, cfg, row);
      }
      if (cfg.hasFreq && row.frequency != null && row.frequency !== '') map[name].freqVals.push(parseFloat(row.frequency));
      // Per-campaign creative aggregation
      const campKey = campName.toLowerCase().trim();
      if (!campCreMap[campKey]) campCreMap[campKey] = {};
      if (!campCreMap[campKey][name]) campCreMap[campKey][name] = { name, spend:0, clicks:0, impressions:0, demos:0, freqVals:[], thumbnail: tm[name] || null, videoP25:0, _dates:[], _campName: campName, status:null, _statusDate:'' };
      // Same status rollup as the flat map (latest date wins, ACTIVE wins ties).
      rollupStatus(campCreMap[campKey][name], _rowStatus, _rowDate);
      if (_rowCreated && !campCreMap[campKey][name].createdDate) campCreMap[campKey][name].createdDate = _rowCreated;
      campCreMap[campKey][name].spend += parseFloat(row.spend)||0;
      campCreMap[campKey][name].clicks += parseInt(row.clicks)||0;
      campCreMap[campKey][name].impressions += parseInt(row.impressions)||0;
      if (row.date) campCreMap[campKey][name]._dates.push(row.date);
      if (row.video_p25_watched_actions) {
        const vArr2 = Array.isArray(row.video_p25_watched_actions) ? row.video_p25_watched_actions : [];
        for (const v of vArr2) { if (v && v.value) campCreMap[campKey][name].videoP25 += parseInt(v.value)||0; }
      }
      if (ch !== 'linkedin') {
        campCreMap[campKey][name].demos += chDemoCount(ch, cfg, row);
      }
      if (cfg.hasFreq && row.frequency != null && row.frequency !== '') campCreMap[campKey][name].freqVals.push(parseFloat(row.frequency));
      // Per-ad-set creative aggregation — mirrors campCreMap but keyed by
      // adset_name (Meta) / ad_group_name (Google, TikTok). Powers the Ad Sets
      // table's nested-creative dropdown. Skipped when the row has no ad-set
      // name (e.g. LinkedIn, which has no ad-set concept).
      const adsetName = (row.adset_name || row.ad_group_name || '').trim();
      if (adsetName) {
        const adsetKey = azAdsetKey(campName, adsetName);  // campaign-scoped, see azAdsetKey
        if (!adsetCreMap[adsetKey]) adsetCreMap[adsetKey] = {};
        if (!adsetCreMap[adsetKey][name]) adsetCreMap[adsetKey][name] = { name, spend:0, clicks:0, impressions:0, demos:0, freqVals:[], thumbnail: tm[name] || null, videoP25:0, _dates:[], _adsetName: adsetName, campaignName: campName, status:null, _statusDate:'' };
        rollupStatus(adsetCreMap[adsetKey][name], _rowStatus, _rowDate);
        if (_rowCreated && !adsetCreMap[adsetKey][name].createdDate) adsetCreMap[adsetKey][name].createdDate = _rowCreated;
        adsetCreMap[adsetKey][name].spend += parseFloat(row.spend)||0;
        adsetCreMap[adsetKey][name].clicks += parseInt(row.clicks)||0;
        adsetCreMap[adsetKey][name].impressions += parseInt(row.impressions)||0;
        if (row.date) adsetCreMap[adsetKey][name]._dates.push(row.date);
        if (row.video_p25_watched_actions) {
          const vArr3 = Array.isArray(row.video_p25_watched_actions) ? row.video_p25_watched_actions : [];
          for (const v of vArr3) { if (v && v.value) adsetCreMap[adsetKey][name].videoP25 += parseInt(v.value)||0; }
        }
        if (ch !== 'linkedin') {
          adsetCreMap[adsetKey][name].demos += chDemoCount(ch, cfg, row);
        }
        if (cfg.hasFreq && row.frequency != null && row.frequency !== '') adsetCreMap[adsetKey][name].freqVals.push(parseFloat(row.frequency));
      }
    }
}

async function fetchAzCreatives(apiKey, from, to) {
  const base = 'date,campaign_name,ad_name,spend,clicks,impressions';
  // Past this span the placement dimension costs more than it is worth — see the
  // `placement` field below.
  const _creSpanDays = Math.round((new Date(to + 'T00:00:00Z') - new Date(from + 'T00:00:00Z')) / 86400000) + 1;
  const _creWideWindow = _creSpanDays > 120;
  if (_creWideWindow) console.log(`fetchAzCreatives: ${_creSpanDays}-day window — placement breakdown omitted to keep the fetch affordable`);
  const results = {};
  // ONE pathological connector must not take the whole phase past the browser's
  // abort. LinkedIn at creative grain is the known offender — the comment below
  // records it eating ~240s of a 379s YTD creatives phase — and a request that
  // never returns is also a request that never caches, so the next load is in
  // exactly the same position.
  //
  // Capping is safe because these fetches FOLD ON ARRIVAL through onChunk: rows
  // already returned are kept, so a capped channel degrades to PARTIAL creative
  // data rather than none. It counts as a soft failure, which the cache gate
  // tolerates but reports, so a channel that is persistently timing out shows up
  // in the logs instead of silently going thin.
  // 30s, not 45: this has to leave room inside the response deadline for the
  // two comparison periods, or a slow creatives phase silently costs every
  // delta on the page. A healthy run finishes here in well under 30s anyway —
  // the cap only bites on the pathological connector.
  const AZ_CRE_DEADLINE_MS = 30000;
  const _creCapped = (ch, pr) => Promise.race([
    pr,
    new Promise(r => setTimeout(() => {
      // Counted SEPARATELY from softFail, and this is not a nicety. softFail is
      // the cache gate: six channels capping at once pushed it to 7 against a
      // tolerance of 5, so the cron computed the whole payload and then refused
      // to cache it — "cron warm ytd: NOT caching — soft failures: 7". The cap,
      // added to bound a slow fetch, was what stopped anything ever being
      // warmed. A cap is a bounded, reported shortfall on ONE channel; a soft
      // failure is a fetch that gave up. Conflating them inverted the fix.
      SUBREQ.creCapped++;
      console.warn(`Creative fetch ${ch}: CAPPED at ${AZ_CRE_DEADLINE_MS}ms — keeping the rows that arrived`);
      r([]);
    }, AZ_CRE_DEADLINE_MS)),
  ]);

  // Build fetch promises for all channels in parallel (NO thumbnail fields - causes size overflow)
  // For Meta we also pull ad_status so the dashboard can distinguish ACTIVE
  // creatives from PAUSED/COMPLETED ones (rather than guessing from spend>0,
  // which mis-labels active creatives that had no impressions in the window).
  const promises = [];
  const channels = [];
  // Rows are folded per chunk and dropped — see _foldCre. A YTD Meta creative
  // window is 73k+ rows (creative x day x placement) and holding every channel's
  // rows at once exceeded the Worker's 128MB limit.
  const foldState = {};
  const _foldCre = (ch, cfg, rows) => {
    const st = foldState[ch] || (foldState[ch] = { map:{}, campCreMap:{}, adsetCreMap:{}, placementMap:{}, n:0 });
    const map = st.map, campCreMap = st.campCreMap, adsetCreMap = st.adsetCreMap, placementMap = st.placementMap;
    const tm = {};   // thumbnails are attached in the post-pass, once fetched
    st.n += rows.length;
    _foldCreRows(ch, cfg, rows, map, campCreMap, adsetCreMap, placementMap, tm);
  };
  // One fetch per CONNECTOR, folded into every channel that uses it. meta and
  // clinician both sit on facebook (and google/youtube on google_ads), and the
  // fold already splits rows by campaign name, so a second identical query bought
  // nothing and cost 36 subrequests plus ~34s of wall clock.
  const _seenConn = {};
  for (const ch of DASH_CHANNELS) {
    const cfg = AZ_CONNECTORS[ch]; if (!cfg) continue;
    if (cfg.connector && _seenConn[cfg.connector]) {
      // Already fetching this connector — attach this channel to that fold.
      _seenConn[cfg.connector].push(ch); channels.push(ch); continue;
    }
    if (cfg.connector) _seenConn[cfg.connector] = [ch];
    if (ch === 'linkedin') {
      // Was an UNCHUNKED azWindsorFetch over the whole window with 3 retries, no
      // budget guard and — because it is not azWindsorFetchAll — no azChunk log
      // line, so it was invisible. On a YTD run it accounted for ~240s of the
      // 379s creatives phase while the slowest visible chunker was 135s.
      promises.push(_creCapped('linkedin', azWindsorFetchAll(apiKey, 'linkedin', from, to, 'date,campaign,ad_name,spend,clicks,impressions', AZ_CREATIVE_CHUNK_DAYS, rows => { for (const _c of _seenConn[cfg.connector]) _foldCre(_c, AZ_CONNECTORS[_c], rows); }).catch(e => { console.error(`Creative fetch linkedin:`, e.message); return []; })));
    } else if (ch === 'chatgpt') {
      // Field ids confirmed from Windsor's openai_ads schema: ad / ad_group /
      // campaign / ad_status. Requesting ad_name, campaign_name or conversions
      // fails the entire request.
      promises.push(_creCapped('chatgpt', azWindsorFetchAll(apiKey, cfg.connector, from, to, 'date,campaign,ad_group,ad,ad_status,spend,clicks,impressions', AZ_CREATIVE_CHUNK_DAYS, rows => { for (const _c of _seenConn[cfg.connector]) _foldCre(_c, AZ_CONNECTORS[_c], rows); }).catch(e => { console.error(`Creative fetch chatgpt:`, e.message); return []; })));
    } else {
      // Meta-connector channels need BOTH standard-event columns plus the
      // promoted object, or metaDemos cannot tell which event to count.
      const extra = isMetaConnectorCh(ch)
        ? ',conversions_submit_application_total,conversions_schedule_total' + META_PROMOTED_OBJ_FIELD + META_CONV_ARRAY_FIELD
        : (cfg.demoField === 'conversions_submit_application_total' ? ',conversions_submit_application_total' : ',conversions');
      const freq = cfg.hasFreq ? ',frequency' : '';
      const video = isMetaConnectorCh(ch) ? ',video_p25_watched_actions' : '';
      // Placement multiplies rows by creative x day x PLACEMENT. On a long window
      // that is the difference between ~16k rows and ~115k, and it is the only
      // reason a Year to Date creative fetch took 6 minutes. The placement
      // breakdown is dropped for those windows; every client consumer guards an
      // empty array (dashboard.html:15005, :15062, :15104).
      const placement = (isMetaConnectorCh(ch) && !_creWideWindow) ? ',publisher_platform,platform_position' : '';
      // effective_status (not ad_status) so an ad whose parent ad set / campaign
      // is OFF reports ADSET_PAUSED / CAMPAIGN_PAUSED (→ PAUSED) instead of its
      // own ACTIVE toggle. ad_status alone made paused ad sets look Active
      // because the ads inside were still toggled on. Keep ad_status as fallback.
      const status = isMetaConnectorCh(ch) ? ',ad_status,effective_status' : '';
      // ad_created_time (Meta) → the creative's launch date, window-independent.
      // Powers the "Status Date" column (Active → launch; Paused → last run).
      const created = isMetaConnectorCh(ch) ? ',ad_created_time' : '';
      // adset_name (Meta) / ad_group_name (Google, TikTok) lets us group
      // creatives under their parent ad set for the Ad Sets table dropdown.
      // adset_promoted_object rides along on Meta (already ad grain, so no extra
      // rows) to let metaDemos count each creative's real optimized conversion.
      const adset = isMetaConnectorCh(ch) ? (',adset_name' + META_PROMOTED_OBJ_FIELD) : ((ch === 'google' || ch === 'tiktok') ? ',ad_group_name' : '');
      // Lead-form fields (Meta) so allowlisted lead-gen campaigns count
      // Leads (Form) toward Demos at the CREATIVE level too — Windsor returns
      // these per ad_name, so each creative gets its own lead count.
      const lead = isMetaConnectorCh(ch) ? META_LEAD_FIELDS : '';
      // CAPI custom-conversion counts (Demo / Webinar / Demo+Webinar) — the real
      // "Results" for campaigns that optimize for a CAPI conversion.
      const capi = isMetaConnectorCh(ch) ? META_CAPI_FIELDS : '';
      promises.push(_creCapped(ch, azWindsorFetchAll(apiKey, cfg.connector, from, to, base + extra + freq + video + placement + status + created + adset + lead + capi, AZ_CREATIVE_CHUNK_DAYS, rows => { for (const _c of _seenConn[cfg.connector]) _foldCre(_c, AZ_CONNECTORS[_c], rows); }).catch(e => { console.error(`Creative fetch ${ch}:`, e.message); return []; })));
    }
    channels.push(ch);
  }

  // Thumbnails are decoration, and they were the silent 40s on a YTD load: no
  // chunking, no timeout, the full window, and azWindsorFetch retries 3x with
  // 1-2s sleeps between attempts. Bound BOTH the window and the wait — a missing
  // thumbnail costs nothing, a stalled response costs the whole section.
  const _thumbFrom = (() => {
    const d = new Date(to + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() - 89);
    const cut = fmt(d); return cut > from ? cut : from;
  })();
  const _thumbCapped = (pr) => Promise.race([
    pr.catch(() => []),
    new Promise(r => setTimeout(() => r([]), 8000)),
  ]);
  // Separate lightweight thumbnail fetches (ad_name + thumb only, much smaller payload)
  const thumbPromises = [];
  const thumbChannels = [];
  for (const ch of DASH_CHANNELS) {
    const cfg = AZ_CONNECTORS[ch]; if (!cfg || !cfg.thumbField) continue;
    if (ch === 'linkedin') {
      thumbPromises.push(_thumbCapped(azWindsorFetch(apiKey, 'linkedin', _thumbFrom, to, 'ad_name,'+cfg.thumbField)));
    } else {
      thumbPromises.push(_thumbCapped(azWindsorFetch(apiKey, cfg.connector, _thumbFrom, to, 'ad_name,'+cfg.thumbField)));
    }
    thumbChannels.push(ch);
  }

  const [allResults, allThumbs] = await Promise.all([Promise.all(promises), Promise.all(thumbPromises)]);

  // Build thumbnail lookup maps
  const thumbMaps = {};
  for (let t = 0; t < thumbChannels.length; t++) {
    const ch = thumbChannels[t];
    const cfg = AZ_CONNECTORS[ch];
    const tm = {};
    for (const row of (allThumbs[t]||[])) {
      const name = row.ad_name;
      if (name && !tm[name] && row[cfg.thumbField]) tm[name] = row[cfg.thumbField];
    }
    thumbMaps[ch] = tm;
  }

  for (let i = 0; i < channels.length; i++) {
    const ch = channels[i];
    const cfg = AZ_CONNECTORS[ch];
    const st = foldState[ch];
    if (!st || !st.n) { results[ch] = null; continue; }
    const map = st.map;
    const campCreMap = st.campCreMap;   // Per-campaign creative breakdown
    const adsetCreMap = st.adsetCreMap; // Per-ad-set creative breakdown (Ad Sets dropdown)
    const placementMap = st.placementMap; // Placement aggregation (Meta only)
    // Folding ran before the thumbnail fetch resolved, so attach by name now.
    const tm = thumbMaps[ch] || {};
    for (const _m of [map, campCreMap, adsetCreMap]) {
      for (const v of Object.values(_m)) {
        if (v && v.name !== undefined) { if (!v.thumbnail) v.thumbnail = tm[v.name] || null; }
        else if (v) for (const c2 of Object.values(v)) { if (c2 && !c2.thumbnail) c2.thumbnail = tm[c2.name] || null; }
      }
    }
    for (const c of Object.values(map)) {
      c.ctr = c.impressions > 0 ? (c.clicks/c.impressions)*100 : 0;
      c.cpd = c.demos > 0 ? c.spend/c.demos : null;
      c.frequency = c.freqVals.length ? c.freqVals.reduce((a,b)=>a+b,0)/c.freqVals.length : null;
      delete c.freqVals;
      delete c._statusDate;
      // Compute activeDays
      if (c._dates && c._dates.length) {
        c._dates.sort(); const fd=new Date(c._dates[0]+'T12:00:00Z'),ld=new Date(c._dates[c._dates.length-1]+'T12:00:00Z');
        c.activeDays=Math.round((ld-fd)/86400000)+1;
        c.firstDate=c._dates[0]; c.lastDate=c._dates[c._dates.length-1];
      } else c.activeDays=0;
      delete c._dates;
      if (c._campSpend) {
        let maxS=0, maxC='';
        for (const [cn,s] of Object.entries(c._campSpend)) { if (s>maxS) { maxS=s; maxC=cn; } }
        c.campaignName = maxC;
        delete c._campSpend;
      }
      // Finalize per-creative placements
      if (c._placements && Object.keys(c._placements).length) {
        c.placements = Object.values(c._placements).map(p => {
          p.ctr = p.impressions > 0 ? (p.clicks/p.impressions)*100 : 0;
          p.cpd = p.demos > 0 ? p.spend/p.demos : null;
          return p;
        }).sort((a,b)=>b.spend-a.spend);
      }
      delete c._placements;
      c.capiConv = (c._capiDemo && c._capiWeb) ? 'CAPI · Demo + Webinar' : (c._capiWeb ? 'CAPI · Webinar' : (c._capiDemo ? 'CAPI · Demo' : (c._capiLead ? 'Lead Forms' : '')));
      delete c._capiDemo; delete c._capiWeb; delete c._capiLead;
    }
    // Finalize per-campaign creatives
    const campCreFinal = {};
    for (const [ck, cres] of Object.entries(campCreMap)) {
      campCreFinal[ck] = Object.values(cres).map(c => {
        c.ctr = c.impressions > 0 ? (c.clicks/c.impressions)*100 : 0;
        c.cpd = c.demos > 0 ? c.spend/c.demos : null;
        c.frequency = c.freqVals.length ? c.freqVals.reduce((a,b)=>a+b,0)/c.freqVals.length : null;
        delete c.freqVals;
        delete c._statusDate;
        if (c._dates && c._dates.length) {
          c._dates.sort(); const fd2=new Date(c._dates[0]+'T12:00:00Z'),ld2=new Date(c._dates[c._dates.length-1]+'T12:00:00Z');
          c.activeDays=Math.round((ld2-fd2)/86400000)+1;
          c.firstDate=c._dates[0]; c.lastDate=c._dates[c._dates.length-1];
        } else c.activeDays=0;
        delete c._dates;
        c.campaignName = c._campName || ck; delete c._campName;
        c.capiConv = capiConvLabel(c.campaignName, null);  // campaign-level fallback (no single ad set)
        return c;
      }).sort((a,b)=>b.spend-a.spend);
    }
    // Finalize per-ad-set creatives (same shape as campCreFinal, keyed by
    // azAdsetKey(campaign, ad set)). Used by the Ad Sets table dropdown.
    const adsetCreFinal = {};
    for (const [ak, cres] of Object.entries(adsetCreMap)) {
      adsetCreFinal[ak] = Object.values(cres).map(c => {
        c.ctr = c.impressions > 0 ? (c.clicks/c.impressions)*100 : 0;
        c.cpd = c.demos > 0 ? c.spend/c.demos : null;
        c.frequency = c.freqVals.length ? c.freqVals.reduce((a,b)=>a+b,0)/c.freqVals.length : null;
        delete c.freqVals;
        delete c._statusDate;
        if (c._dates && c._dates.length) {
          c._dates.sort(); const fd3=new Date(c._dates[0]+'T12:00:00Z'),ld3=new Date(c._dates[c._dates.length-1]+'T12:00:00Z');
          c.activeDays=Math.round((ld3-fd3)/86400000)+1;
          c.firstDate=c._dates[0]; c.lastDate=c._dates[c._dates.length-1];
        } else c.activeDays=0;
        delete c._dates;
        c.adsetName = c._adsetName || ak; delete c._adsetName;
        c.capiConv = capiConvLabel(c.campaignName, c.adsetName);  // ad-set-specific
        return c;
      }).sort((a,b)=>b.spend-a.spend);
    }
    // Finalize overall placement summary
    const placementSummary = Object.values(placementMap).map(p => {
      p.ctr = p.impressions > 0 ? (p.clicks/p.impressions)*100 : 0;
      p.cpd = p.demos > 0 ? p.spend/p.demos : null;
      return p;
    }).sort((a,b)=>b.spend-a.spend);
    results[ch] = { flat: Object.values(map).sort((a,b)=>b.spend-a.spend), byCampaign: campCreFinal, byAdset: adsetCreFinal, placements: placementSummary };
  }
  return results;
}

// ── Creative Fatigue Detection ──
// Fetches 14-day daily CTR per creative per connector.
// Flags creatives where last-7-day avg CTR dropped >15% vs first-7-day avg CTR
// AND impressions haven't dropped >50% (excludes paused creatives).
async function fetchCreativeFatigue(apiKey) {
  const to = new Date(); to.setDate(to.getDate()-1);
  const from = new Date(to); from.setDate(from.getDate()-13); // 14 days
  const fromStr = fmt(from), toStr = fmt(to);
  const midDate = new Date(from); midDate.setDate(midDate.getDate()+7);
  const midMs = midDate.getTime();

  const fatigueMap = {}; // { 'meta::creative_lower': { fatigued, decline, firstCtr, lastCtr } }

  const channelFields = {
    meta:     { connector:'facebook', fields:'date,ad_name,impressions,clicks' },
    linkedin: { connector:'linkedin', fields:'date,ad_name,impressions,clicks' },
    tiktok:   { connector:'tiktok',   fields:'date,ad_name,impressions,clicks' },
    google:   { connector:'google_ads', fields:'date,ad_name,impressions,clicks' },
  };

  const promises = [], chKeys = [];
  for (const [ch, cfg] of Object.entries(channelFields)) {
    promises.push(azWindsorFetch(apiKey, cfg.connector, fromStr, toStr, cfg.fields).catch(e => { console.error(`Fatigue fetch ${ch}:`, e.message); return []; }));
    chKeys.push(ch);
  }

  const results = await Promise.all(promises);
  for (let i=0; i<chKeys.length; i++) {
    const ch = chKeys[i], rows = results[i];
    // Group by creative name
    const byCreative = {};
    for (const row of rows) {
      const name = (row.ad_name||'').trim();
      if (!name) continue;
      if (!byCreative[name]) byCreative[name] = [];
      const d = new Date(row.date+'T12:00:00');
      byCreative[name].push({ date: d.getTime(), impressions: parseInt(row.impressions)||0, clicks: parseInt(row.clicks)||0 });
    }

    for (const [name, days] of Object.entries(byCreative)) {
      if (days.length < 6) continue; // Need minimum data points
      const first = days.filter(d => d.date < midMs);
      const last = days.filter(d => d.date >= midMs);
      if (!first.length || !last.length) continue;

      const firstImpr = first.reduce((s,d)=>s+d.impressions,0);
      const firstClicks = first.reduce((s,d)=>s+d.clicks,0);
      const lastImpr = last.reduce((s,d)=>s+d.impressions,0);
      const lastClicks = last.reduce((s,d)=>s+d.clicks,0);

      if (firstImpr < 200 || lastImpr < 200) continue; // Need meaningful volume
      const firstCtr = firstClicks / firstImpr;
      const lastCtr = lastClicks / lastImpr;
      if (firstCtr <= 0) continue;

      const decline = (firstCtr - lastCtr) / firstCtr; // positive = declining
      const imprDrop = (firstImpr - lastImpr) / firstImpr;

      // Flag: CTR dropped >15%, impressions didn't drop >50% (not paused)
      const fatigued = decline > 0.15 && imprDrop < 0.5;
      if (fatigued) {
        const key = ch + '::' + name.toLowerCase();
        fatigueMap[key] = { fatigued:true, decline:Math.round(decline*100), firstCtr:Math.round(firstCtr*10000)/100, lastCtr:Math.round(lastCtr*10000)/100 };
      }
    }
  }
  return fatigueMap;
}

// ── Audience / Ad Group level fetch ──
// The per-row audience fold, lifted out of fetchAzAudiences unchanged so it can
// run per CHUNK. Mutates `map` and keeps no reference to `rows`.
// One ad set = campaign + ad-set name. Keyed by name alone, two ad sets that
// share a name in different campaigns (e.g. "TOF - Clinicians - Job Titles -
// Clinician" in both Clinician Targeting - CAPI and its 2% Lookalikes twin)
// folded into ONE row under whichever campaign came first: the other ad set
// vanished from every Ad Sets table and its spend was booked to the wrong
// campaign. The page builds the same key (_azAdsetKey) to find each ad set's
// creatives in creativeByAdset.
function azAdsetKey(campaign, adset) {
  return String(campaign || '').trim().toLowerCase() + '::' + String(adset || '').trim().toLowerCase();
}

function _foldAudRows(ch, cfg, rows, map) {
  for (const row of rows) {
      const name = (row[cfg.nameField] || '').trim();
      if (!name) continue;
      const campName = row.campaign_name || row.campaign || '';  // OpenAI Ads uses `campaign`
      // Clinician Targeting ad sets belong to the Clinician channel only, and
      // are correspondingly excluded from Meta.
      if (cfg.onlyClinician && !isClinicianCampaign(campName)) continue;
      if (ch === 'meta' && isClinicianCampaign(campName)) continue;
      // Google: filter out YouTube campaigns
      if (ch === 'google' && /\byt\b|youtube/i.test(campName)) continue;
      const _ak = azAdsetKey(campName, name);
      if (!map[_ak]) map[_ak] = { name, campaign: campName, spend: 0, clicks: 0, impressions: 0, demos: 0, status: null, _statusDate: '', optTarget: '' };
      const _a = map[_ak];
      // Real optimization target from the platform (both facebook-connector
      // channels). Same for every row of an ad set, so first non-empty wins.
      // Gating this to 'meta' left the Clinician Ad Sets table with a blank
      // Optimization Target column — which is precisely what hid the fact that
      // clinician ad sets optimize for several different conversions.
      if (isMetaConnectorCh(ch) && !_a.optTarget) {
        const _ot = metaOptTarget(row.adset_promoted_object);
        if (_ot) _a.optTarget = _ot;
      }
      // Authoritative ad-set status (effective_status → PAUSED when the ad set /
      // its campaign is OFF). This is the source of truth for the row's status,
      // instead of guessing "active if any creative is active" (which read each
      // ad's own toggle and so showed paused ad sets as Active).
      if (cfg.statusField) rollupStatus(_a, (row[cfg.statusField] || row[cfg.statusFallback] || '').toUpperCase(), row.date);
      _a.spend += parseFloat(row.spend) || 0;
      _a.clicks += parseInt(row.clicks) || 0;
      _a.impressions += parseInt(row.impressions) || 0;
      _a.demos += chDemoCount(ch, cfg, row);
    }
}

async function fetchAzAudiences(apiKey, from, to) {
  const results = {};
  const configs = {
    // adset_promoted_object carries the real optimization target. It's an
    // Ad-table field but this query is already ad-set grain, so it adds no rows
    // (verified: same 13 rows / same spend total as without it).
    meta:   { connector:'facebook', fields:'date,adset_name,campaign_name,spend,clicks,impressions,conversions_submit_application_total,conversions_schedule_total,adset_status,adset_effective_status,adset_promoted_object'+META_LEAD_FIELDS+META_CAPI_FIELDS+META_CONV_ARRAY_FIELD, nameField:'adset_name', demoField:'conversions_submit_application_total', statusField:'adset_effective_status', statusFallback:'adset_status' },
    google: { connector:'google_ads', fields:'date,ad_group_name,campaign_name,spend,clicks,impressions,conversions', nameField:'ad_group_name', demoField:'conversions' },
    tiktok: { connector:'tiktok', fields:'date,ad_group_name,campaign_name,spend,clicks,impressions,conversions', nameField:'ad_group_name', demoField:'conversions' },
    // Reddit groups by ad_group_name; OpenAI Ads by ad_group (and `campaign`,
    // not campaign_name). Neither reports a demo-equivalent conversion.
    clinician: { connector:'facebook', fields:'date,adset_name,campaign_name,spend,clicks,impressions,conversions_submit_application_total,conversions_schedule_total,adset_status,adset_effective_status,adset_promoted_object'+META_LEAD_FIELDS+META_CAPI_FIELDS+META_CONV_ARRAY_FIELD, nameField:'adset_name', demoField:CLINICIAN_CONV_FIELDS, statusField:'adset_effective_status', statusFallback:'adset_status', onlyClinician:true },
    reddit: { connector:'reddit', fields:'date,ad_group_name,campaign_name,spend,clicks,impressions', nameField:'ad_group_name', demoField:null },
    chatgpt: { connector:'openai_ads', fields:'date,ad_group,campaign,spend,clicks,impressions', nameField:'ad_group', demoField:null },
  };

  // Audience rows fold per chunk too — a YTD window is ~30k rows across the
  // connectors and holding them all contributed to the 128MB overrun.
  const audMaps = {}, audN = {};
  const promises = [], chKeys = [];
  for (const [ch, cfg] of Object.entries(configs)) {
    audMaps[ch] = {}; audN[ch] = 0;
    promises.push(azWindsorFetchAll(apiKey, cfg.connector, from, to, cfg.fields, 30,
      rows => { audN[ch] += rows.length; _foldAudRows(ch, cfg, rows, audMaps[ch]); })
      .catch(e => { console.error(`Audience fetch ${ch}:`, e.message); return []; }));
    chKeys.push(ch);
  }

  await Promise.all(promises);
  for (let i = 0; i < chKeys.length; i++) {
    const ch = chKeys[i], cfg = configs[ch];
    const map = audMaps[ch];
    const list = Object.values(map).map(a => {
      a.ctr = a.impressions > 0 ? (a.clicks / a.impressions) * 100 : 0;
      a.cpd = a.demos > 0 ? a.spend / a.demos : null;
      a.cpc = a.clicks > 0 ? a.spend / a.clicks : null;
      a.capiConv = capiConvLabel(a.campaign, a.name);  // ad-set-specific
      delete a._statusDate;
      return a;
    }).sort((a, b) => b.spend - a.spend);
    results[ch] = list;
  }
  // LinkedIn has no ad_group concept
  results.linkedin = null;
  results.youtube = null;
  return results;
}

function buildAzAttribution(deals, closedWonDeals) {
  const byChannel = {}, byCampaign = {}, byCreative = {};
  for (const ch of DASH_CHANNELS) byChannel[ch] = { qualified:0, pruned:0, noShow:0, rescheduled:0, pendingEval:0, pending:0, blank:0, total:0 };

  for (const deal of deals) {
    const p = deal.properties||{};
    const ch = mapUtmToChannel(p.utm_source, p.utm_medium);
    if (!ch) continue;
    const cat = categorizeDemoStatus(p.demo_attendance_status, p.demo_qualification_outcome, p.demo_given__status);
    // Qualified Demo = the demo was HELD. Pre-launch is NOT excluded here: this
    // attribution runs over ad-attributed deals that carry no web-traffic tier,
    // so the ad tables' Qual column counts held demos only and will read slightly
    // higher than the dashboard's pre-launch-excluded figure. Flagged rather than
    // silently approximated.
    const _qd = demoDidHappen(p.demo_attendance_status, p.demo_given__status);
    byChannel[ch].total++; byChannel[ch][cat]++;
    byChannel[ch].qualDemo = (byChannel[ch].qualDemo||0) + (_qd?1:0);
    const camp = (p.utm_campaign||'').trim();
    if (camp) {
      const key = `${ch}::${camp.toLowerCase()}`;
      if (!byCampaign[key]) byCampaign[key] = { channel:ch, campaign:camp.toLowerCase(), qualified:0, pruned:0, noShow:0, rescheduled:0, pendingEval:0, pending:0, blank:0, total:0 };
      byCampaign[key].total++; byCampaign[key][cat]++;
      byCampaign[key].qualDemo = (byCampaign[key].qualDemo||0) + (_qd?1:0);
    }
    const creative = (p.utm_content||'').trim();
    if (creative) {
      const key = `${ch}::${creative.toLowerCase()}`;
      if (!byCreative[key]) byCreative[key] = { channel:ch, creative:creative.toLowerCase(), qualified:0, pruned:0, noShow:0, rescheduled:0, pendingEval:0, pending:0, blank:0, total:0 };
      byCreative[key].total++; byCreative[key][cat]++;
      byCreative[key].qualDemo = (byCreative[key].qualDemo||0) + (_qd?1:0);
    }
  }

  const closedByChannel = {};
  for (const ch of DASH_CHANNELS) closedByChannel[ch] = { count:0, mrr:0 };
  for (const deal of closedWonDeals) {
    const p = deal.properties||{};
    const ch = mapUtmToChannel(p.utm_source, p.utm_medium);
    if (!ch) continue;
    closedByChannel[ch].count++; closedByChannel[ch].mrr += parseFloat(p.amount)||0;
  }
  return { byChannel, byCampaign, byCreative, closedByChannel };
}

function buildAzResponse(period, prior, priorMonth, windsor, creatives, priorW, pmW, attr, priorA, pmA, budgets, isAllTime, windowType, fatigue, audiences) {
  let tS=0,tD=0,tQ=0,tCW=0,tMRR=0;
  let ptS=0,ptD=0,ptQ=0,ptCW=0,ptMRR=0;
  let pmtS=0,pmtD=0,pmtQ=0,pmtCW=0,pmtMRR=0;
  const channels = {};

  for (const ch of DASH_CHANNELS) {
    const w = windsor[ch]?.totals||{spend:0,clicks:0,impressions:0,demos:0,ctr:0,frequency:null};
    const a = attr.byChannel[ch]||{};
    const cw = attr.closedByChannel[ch]||{count:0,mrr:0};
    const q = (a.qualDemo!=null?a.qualDemo:(a.qualified||0)), unattr = Math.max(0, w.demos-(a.total||0));
    tS+=w.spend; tD+=w.demos; tQ+=q; tCW+=cw.count; tMRR+=cw.mrr;

    const pw = priorW?.[ch]?.totals||null;
    const pa = priorA?.byChannel?.[ch]||null;
    const pcw = priorA?.closedByChannel?.[ch]||null;
    if (pw) { ptS+=pw.spend; ptD+=pw.demos; ptQ+=(pa?.qualified||0); ptCW+=(pcw?.count||0); ptMRR+=(pcw?.mrr||0); }

    const pmw = pmW?.[ch]?.totals||null;
    const pma = pmA?.byChannel?.[ch]||null;
    const pmcw = pmA?.closedByChannel?.[ch]||null;
    if (pmw) { pmtS+=pmw.spend; pmtD+=pmw.demos; pmtQ+=(pma?.qualified||0); pmtCW+=(pmcw?.count||0); pmtMRR+=(pmcw?.mrr||0); }

    // Join campaign attribution to Windsor campaign data
    const campAttr = {};
    for (const [key,ca] of Object.entries(attr.byCampaign)) {
      if (key.startsWith(ch+'::')) campAttr[key.slice(ch.length+2)] = ca;
    }
    // LinkedIn: build ad-set (Campaign-level) rows for the Ad Sets table, joining
    // HubSpot UTM demo attribution per ad set (utm_campaign matches the LinkedIn
    // Campaign, not the group). Roll those demos up per campaign group so the
    // Campaigns table (grouped by campaign_group_name) shows demo totals too.
    let liAdsets = null; const liGroupDemos = {};
    if (ch === 'linkedin') {
      liAdsets = (windsor.linkedin?.adsets || []).map(a => {
        const ca = campAttr[(a.name || '').toLowerCase()] || {};
        const demos = ca.total || 0;
        if (a.campaign) liGroupDemos[a.campaign] = (liGroupDemos[a.campaign] || 0) + demos;
        return { ...a, demos, cpd: demos > 0 ? a.spend / demos : null, qualified:ca.qualified||0, pruned:ca.pruned||0, pendingEval:ca.pendingEval||0, rescheduled:ca.rescheduled||0, noShow:ca.noShow||0, pending:ca.pending||0, blank:ca.blank||0, attributedTotal:demos };
      });
    }
    // Campaign-level optimization target, rolled up from its ad sets (the target
    // is configured per ad set). One distinct target → that name; several → the
    // distinct names joined, so a mixed campaign isn't mislabeled as one thing.
    const campOptTargets = {};
    for (const a of (audiences?.[ch] || [])) {
      if (!a || !a.optTarget || !a.campaign) continue;
      const k = a.campaign.toLowerCase();
      if (!campOptTargets[k]) campOptTargets[k] = [];
      if (campOptTargets[k].indexOf(a.optTarget) < 0) campOptTargets[k].push(a.optTarget);
    }
    const mergedCamps = [];
    for (const c of Object.values(windsor[ch]?.campaigns||{})) {
      const campKey = c.name.toLowerCase();
      const ca = campAttr[campKey]||{};
      const attrTotal = ca.total||0;
      // LinkedIn: Windsor can't split demos per campaign. Campaign groups sum the
      // UTM-attributed demos of their child ad sets; other channels use Windsor.
      const demos = ch === 'linkedin' ? (liGroupDemos[c.name] || 0) : c.demos;
      const cpd = demos > 0 ? c.spend / demos : null;
      const optTarget = (campOptTargets[campKey] || []).join(' · ');
      mergedCamps.push({ ...c, demos, cpd, optTarget, qualified:ca.qualified||0, pruned:ca.pruned||0, pendingEval:ca.pendingEval||0, rescheduled:ca.rescheduled||0, noShow:ca.noShow||0, pending:ca.pending||0, blank:ca.blank||0, attributedTotal:attrTotal });
    }
    mergedCamps.sort((a,b)=>b.demos-a.demos);

    // Creatives (may be null if timed out) — merge with utm_content attribution
    const rawCreativeData = creatives?.[ch] || null;
    const rawCreatives = rawCreativeData?.flat || rawCreativeData; // support both new {flat,byCampaign} and old array format
    const creativeByCampaign = rawCreativeData?.byCampaign || null;
    const creativeByAdset = rawCreativeData?.byAdset || null;
    let mergedCreatives = null;
    if (Array.isArray(rawCreatives) && rawCreatives.length) {
      const creativeAttr = {};
      for (const [key,ca] of Object.entries(attr.byCreative||{})) {
        if (key.startsWith(ch+'::')) creativeAttr[key.slice(ch.length+2)] = ca;
      }
      // Hand-read per-ad conversions for connectors that report none (chatgpt).
      const _mAd = manualConv(ch, period && period.from, period && period.to);
      mergedCreatives = rawCreatives.map(c => {
        const ca = creativeAttr[c.name.toLowerCase()]||{};
        const attrTotal = ca.total||0;
        let demos = ch === 'linkedin' ? attrTotal : c.demos;
        if (_mAd && _mAd.zeroAll) demos = 0;
        else if (_mAd && _mAd.byAd && Object.prototype.hasOwnProperty.call(_mAd.byAd, c.name)) demos = _mAd.byAd[c.name];
        const cpd = demos > 0 ? c.spend / demos : null;
        const fKey = ch+'::'+c.name.toLowerCase();
        const ft = fatigue?.[fKey] || null;
        return { ...c, demos, cpd, qualified:ca.qualified||0, pruned:ca.pruned||0, pendingEval:ca.pendingEval||0, rescheduled:ca.rescheduled||0, noShow:ca.noShow||0, pending:ca.pending||0, blank:ca.blank||0, attributedTotal:attrTotal, fatigued:!!ft, fatigueDecline:ft?.decline||0, fatigueFirstCtr:ft?.firstCtr||0, fatigueLastCtr:ft?.lastCtr||0 };
      });
    }

    // Demo quality funnel for this channel
    const chTotal = a.total||0;
    const dqFunnel = {};
    for (const cat of FUNNEL_ORDER) dqFunnel[cat] = { count:a[cat]||0, pct:chTotal>0?r2(((a[cat]||0)/chTotal)*100):0 };
    dqFunnel.total = chTotal;
    // Prior funnel
    let priorDqFunnel = null;
    if (pa) { const pt = pa.total||0; priorDqFunnel = {}; for (const cat of FUNNEL_ORDER) priorDqFunnel[cat] = { count:pa[cat]||0, pct:pt>0?r2(((pa[cat]||0)/pt)*100):0 }; priorDqFunnel.total = pt; }
    let pmDqFunnel = null;
    if (pma) { const pt = pma.total||0; pmDqFunnel = {}; for (const cat of FUNNEL_ORDER) pmDqFunnel[cat] = { count:pma[cat]||0, pct:pt>0?r2(((pma[cat]||0)/pt)*100):0 }; pmDqFunnel.total = pt; }

    channels[ch] = {
      label: CHANNEL_LABELS[ch],
      spend:w.spend, demos:w.demos, ctr:w.ctr, impressions:w.impressions, clicks:w.clicks,
      frequency:w.frequency, cpd:w.cpd, hasFrequency:AZ_CONNECTORS[ch]?.hasFreq||false,
      qualified:q, pruned:a.pruned||0, pendingEval:a.pendingEval||0,
      rescheduled:a.rescheduled||0, noShow:a.noShow||0,
      pending:a.pending||0, blank:a.blank||0,
      unattributed:unattr, attributedTotal:a.total||0,
      closedWon:cw.count, closedWonMRR:cw.mrr,
      cpqd:q>0?w.spend/q:null, qualifiedPct:w.demos>0?(q/w.demos)*100:0,
      budget:budgets[ch]||0,
      pendingConnector:PENDING_CHANNELS.has(ch),
      kpiExcluded:KPI_EXCLUDED_CHANNELS.has(ch),
      // Prior
      priorSpend:pw?.spend??null, priorDemos:pw?.demos??null, priorCtr:pw?.ctr??null,
      priorImpressions:pw?.impressions??null, priorClicks:pw?.clicks??null,
      priorQualified:pa?.qualified??null, priorClosedWon:pcw?.count??null, priorClosedWonMRR:pcw?.mrr??null,
      // Prior month
      pmSpend:pmw?.spend??null, pmDemos:pmw?.demos??null, pmCtr:pmw?.ctr??null,
      pmImpressions:pmw?.impressions??null, pmClicks:pmw?.clicks??null,
      pmQualified:pma?.qualified??null, pmClosedWon:pmcw?.count??null, pmClosedWonMRR:pmcw?.mrr??null,
      retargetPct: (() => { let rd=0; for (const camp of mergedCamps) { if (/\bS0[23]\b|lower\s*funnel|retargeting/i.test(camp.name)) rd+=camp.demos; } return w.demos>0?(rd/w.demos)*100:0; })(),
      retargetDemos: (() => { let rd=0; for (const camp of mergedCamps) { if (/\bS0[23]\b|lower\s*funnel|retargeting/i.test(camp.name)) rd+=camp.demos; } return rd; })(),
      priorRetargetPct: (() => { if (!pw) return null; const pc=Object.values(priorW?.[ch]?.campaigns||{}); let rd=0; for (const camp of pc) { if (/\bS0[23]\b|lower\s*funnel|retargeting/i.test(camp.name)) rd+=camp.demos; } return pw.demos>0?(rd/pw.demos)*100:null; })(),
      pmRetargetPct: (() => { if (!pmw) return null; const pc=Object.values(pmW?.[ch]?.campaigns||{}); let rd=0; for (const camp of pc) { if (/\bS0[23]\b|lower\s*funnel|retargeting/i.test(camp.name)) rd+=camp.demos; } return pmw.demos>0?(rd/pmw.demos)*100:null; })(),
      campaigns: mergedCamps,
      creatives: mergedCreatives,
      creativeByCampaign: creativeByCampaign,
      creativeByAdset: creativeByAdset,
      fatigueMap: Object.fromEntries(Object.entries(fatigue||{}).filter(([k])=>k.startsWith(ch+'::'))),
      audiences: ch === 'linkedin' ? liAdsets : _applyManualConvAudiences(audiences?.[ch] || null, ch, period && period.from, period && period.to),
      placements: rawCreativeData?.placements || null,
      demoQuality: dqFunnel, priorDemoQuality: priorDqFunnel, pmDemoQuality: pmDqFunnel,
    };
  }

  const totalAttr = Object.values(attr.byChannel).reduce((s,a)=>s+(a.total||0),0);
  const overview = {
    closedWon:tCW, adSpend:tS, adDemos:tD, cpd:tD>0?tS/tD:null,
    qualified:tQ, cpqd:tQ>0?tS/tQ:null, qualifiedPct:tD>0?(tQ/tD)*100:0, closedWonMRR:tMRR,
    priorClosedWon:priorA?ptCW:null, priorAdSpend:priorW?ptS:null,
    priorAdDemos:priorW?ptD:null, priorQualified:priorA?ptQ:null, priorClosedWonMRR:priorA?ptMRR:null,
    pmClosedWon:pmA?pmtCW:null, pmAdSpend:pmW?pmtS:null,
    pmAdDemos:pmW?pmtD:null, pmQualified:pmA?pmtQ:null, pmClosedWonMRR:pmA?pmtMRR:null,
  };

  return {
    period, priorPeriod:prior||null, priorMonthPeriod:priorMonth||null, isAllTime,
    overview, channels,
    funnelColors: FUNNEL_COLORS, funnelLabels: FUNNEL_LABELS, funnelOrder: FUNNEL_ORDER,
    matchRate:{ attributed:totalAttr, windsorDemos:tD, pct:tD>0?r2((totalAttr/tD)*100):0 },
    meta:{ generatedAt:new Date().toISOString(), windowType, from:period&&period.from, to:period&&period.to },
  };
}

async function processAzRequest(windowType, customFrom, customTo, env, vsFrom, vsTo) {
  // Guard: 'custom' window requires from + to. Without them, downstream
  // toMsUTC(null) / toMsET(null) throw "Cannot read properties of null
  // (reading 'split')" and the whole analyzer endpoint 500s. Return an
  // explicit error so the dashboard surfaces a clear message instead.
  if (windowType === 'custom' && (!customFrom || !customTo)) {
    throw new Error('Custom window requires from + to date params');
  }
  const apiKey = env.WINDSOR_API_KEY, hsToken = env.HUBSPOT_TOKEN;
  const { current, prior, priorMonth } = computeWindows(windowType, customFrom, customTo, vsFrom, vsTo);
  const isAllTime = windowType === 'allTime';

  // Current period: Windsor campaigns + creatives + HubSpot (clamp Windsor dates)
  const windsorP = fetchAzCampaigns(apiKey, wFrom(current.from), current.to);
  const creativesP = fetchAzCreatives(apiKey, wFrom(current.from), current.to);
  const audiencesP = fetchAzAudiences(apiKey, wFrom(current.from), current.to).catch(e => { console.error('Audience fetch failed:', e.message); return {}; });
  const fatigueP = fetchCreativeFatigue(apiKey).catch(e => { console.error('Fatigue fetch failed:', e.message); return {}; });
  const fatigueWithTimeout = Promise.race([fatigueP, new Promise(r => setTimeout(() => r({}), 8000))]);
  const pipeP = fetchPipelineDeals(hsToken, current.from, current.to);
  const cwP = fetchClosedWonDeals(hsToken, current.from, current.to);
  // Per-phase timing. YTD was hitting the client's 75s abort and guessing which
  // fetch owned the time costs a round trip per guess; each promise now stamps
  // its own elapsed ms so the critical path is visible in `wrangler tail`.
  const _azT0 = Date.now();
  const _stamp = (name, pr) => pr.then(v => { console.log(`azPhase ${name}: ${Date.now() - _azT0}ms`); return v; });
  const [windsor, creatives, audiences, fatigue, pipe, cw] = await Promise.all([
    _stamp('campaigns', windsorP), _stamp('creatives', creativesP), _stamp('audiences', audiencesP),
    _stamp('fatigue', fatigueWithTimeout), _stamp('pipelineDeals', pipeP), _stamp('closedWon', cwP)]);
  console.log(`azPhase CURRENT-TOTAL (${windowType} ${current.from}..${current.to}): ${Date.now() - _azT0}ms — ${subreqSummary()}`);

  // Clinician Inquiries / CPI, fetched HERE rather than after the response is
  // built. These used to run last, behind the prior and prior-month HubSpot
  // pagination, so on a busy window the subrequest pool was spent before they
  // ran — hsCount returns null when that happens and every cell rendered as a
  // dash with nothing to say why. Campaign names come from the Windsor aggregate
  // (keyed by name), which is already in hand at this point.
  const _capped = (p, ms, fallback) => Promise.race([p, new Promise(r => setTimeout(() => r(fallback), ms))]);
  let _clnInq = {}, _clnInqNames = 0;
  try {
    _clnInqNames = Object.keys((windsor && windsor.clinician && windsor.clinician.campaigns) || {}).length;
    if (_clnInqNames) {
      _clnInq = await _capped(fetchClinicianInquiriesByCampaign(
        hsToken, Object.keys(windsor.clinician.campaigns), current.from, current.to), 7000, {});
    }
    console.log(`clinician inquiries: ${Object.keys(_clnInq).length}/${_clnInqNames} campaigns resolved — ${subreqSummary()}`);
  } catch (e) { console.error('clinician inquiries by campaign failed:', e && e.message); }

  // ── Response deadline ──────────────────────────────────────────────────────
  // The endpoint must ALWAYS answer. A request that runs past the browser's
  // abort returns nothing AND caches nothing, so the next load repeats it — the
  // loop behind "no response after 75s". Past this point the comparison periods
  // are the only work left, and they exist purely to put deltas on the cards:
  // the ad tables, the channel rows and every current-period figure are already
  // built. So when the clock runs out they are SKIPPED rather than waited for.
  //
  // Dropping them is a known-good shape, not a new one: All Time already runs
  // with priorW/pmW null, so every consumer downstream handles it.
  const AZ_RESP_DEADLINE_MS = 55000;
  const _azLeft = () => AZ_RESP_DEADLINE_MS - (Date.now() - _azT0);
  // A comparison period is three fetches; below this there is no point starting.
  const AZ_CMP_MIN_MS = 9000;
  let _azSkipped = [];

  // Prior period
  let priorW=null, priorA=null;
  if (prior && !isAllTime && _azLeft() < AZ_CMP_MIN_MS) {
    _azSkipped.push('prior');
    console.warn(`azPhase prior: SKIPPED at ${Date.now()-_azT0}ms — ${Math.round(_azLeft())}ms left of the ${AZ_RESP_DEADLINE_MS}ms budget`);
  } else if (prior && !isAllTime) {
    const [pw, pp, pc] = await Promise.all([
      fetchAzCampaigns(apiKey, wFrom(prior.from), prior.to),
      fetchPipelineDeals(hsToken, prior.from, prior.to),
      fetchClosedWonDeals(hsToken, prior.from, prior.to),
    ]);
    priorW = pw; priorA = buildAzAttribution(filterActiveBrands(pp), filterActiveBrands(pc));
  }

  // Prior month
  let pmW=null, pmA=null;
  if (priorMonth && !isAllTime && _azLeft() < AZ_CMP_MIN_MS) {
    _azSkipped.push('priorMonth');
    console.warn(`azPhase priorMonth: SKIPPED at ${Date.now()-_azT0}ms — ${Math.round(_azLeft())}ms left of the ${AZ_RESP_DEADLINE_MS}ms budget`);
  } else if (priorMonth && !isAllTime) {
    const [pw, pp, pc] = await Promise.all([
      fetchAzCampaigns(apiKey, wFrom(priorMonth.from), priorMonth.to),
      fetchPipelineDeals(hsToken, priorMonth.from, priorMonth.to),
      fetchClosedWonDeals(hsToken, priorMonth.from, priorMonth.to),
    ]);
    pmW = pw; pmA = buildAzAttribution(filterActiveBrands(pp), filterActiveBrands(pc));
  }

  const attr = buildAzAttribution(filterActiveBrands(pipe), filterActiveBrands(cw));
  const budgets = getBudgetsForMonth(current.from);

  if (_azSkipped.length) console.warn(`azPhase ALL-FETCHES (${windowType}): comparison period(s) skipped for the deadline: ${_azSkipped.join(', ')} — deltas will be blank`);
  console.log(`azPhase ALL-FETCHES (${windowType}): ${Date.now() - _azT0}ms — ${subreqSummary()}`);
  const azResp = buildAzResponse(current, prior, priorMonth, windsor, creatives, priorW, pmW, attr, priorA, pmA, budgets, isAllTime, windowType, fatigue, audiences);
  // Same clinician "won" override the Detailed Dashboard applies, so the Ad KPI
  // CAC card and Channel Performance agree.
  try {
    const _clnWon = await _capped(
      fetchClinicianOnboardedCounts(hsToken, current, prior, priorMonth),
      5000, { cur: null, prior: null, pm: null });
    applyClinicianWon(azResp.channels, _clnWon);
  } catch (e) { console.error('analyzer clinician won count failed:', e && e.message); }
  // Stamp the counts fetched above onto the campaign rows, so the table reads
  // them the same way it reads spend. A campaign the lookup could not resolve is
  // left ABSENT rather than zeroed — a dash and a 0 mean different things.
  // inquiriesUnavailable distinguishes "the lookup could not run at all" (budget
  // exhausted, HubSpot error) from "this campaign genuinely has no inquiries",
  // so the column can say which instead of showing the same dash for both.
  try {
    const cch = azResp.channels && azResp.channels.clinician;
    if (cch && Array.isArray(cch.campaigns) && cch.campaigns.length) {
      cch.inquiriesByCampaign = _clnInq;
      cch.inquiriesUnavailable = (_clnInqNames > 0 && Object.keys(_clnInq).length === 0);
      for (const c of cch.campaigns) {
        const v = _clnInq[c.name];
        if (v != null) { c.inquiries = v; c.cpi = v > 0 ? (c.spend || 0) / v : null; }
      }
    }
  } catch (e) { console.error('clinician inquiries stamp failed:', e && e.message); }
  return azResp;
}

// ---------------------------------------------------------------------------
// Webinar Performance Page
// ---------------------------------------------------------------------------
// Compares two parallel funnels:
//   • Webinar funnel (sub-10K brands): Registered → Attended → Closed Won
//   • Demo funnel (10K+ brands):       Booked → Held → Qualified → Closed Won
// Shares a single click + spend pool at the top (one form-fill router; can't
// pre-segment clicks). Spend is ALLOCATED proportionally by form-fills
// (registrations + bookings) so per-funnel CPAs are meaningful.
const WEBINAR_PERF_REPS = ['Ashley', 'Eisa', 'Elias', 'James'];
const WEBINAR_PERF_DAILY_CAPACITY = 10;
const WEBINAR_PERF_SUB10K_TIERS = new Set(['Pre-launch / just launching', '0-10K monthly web visitors', 'Very Small']);
const WEBINAR_BASELINE_KV_KEY = 'webinar_attended_to_cw_baseline_pct';
const WEBINAR_BASELINE_DEFAULT = 17;

// Contacts with `webinar_date` in window — i.e. people who attended (or
// were scheduled to attend) a webinar that HAPPENED in the selected
// window. Anchoring on webinar_date instead of createdate is what users
// mean by "webinar performance for this period": the funnel for the
// webinars that ran in this window, regardless of when each registrant
// originally signed up.
//
// (Old behavior anchored on createdate, which meant a contact created
// in May for a June 25 webinar landed in May's stats — surfacing as
// "stats not updating" because attendance/no-show/CW couldn't yet be
// known when the contact was first counted.)
//
// webinar_date is a HubSpot DATE property stored at midnight UTC, so
// use toMsUTC bounds (no ET offset). Matches the convention already
// used by fetchDealsByDemoDateWindow for date_demo_booked.
//
// Two OR'd filter groups so we don't undercount vs HubSpot:
//   A) webinar_date in window — captures registrants for webinars THAT
//      RAN in the window, regardless of when each contact was created
//   B) createdate in window AND webinar_date HAS_PROPERTY — captures
//      contacts newly added this window who registered for SOME
//      webinar (even if the webinar itself is outside the window —
//      e.g. someone signed up this week for a webinar two weeks out)
// Dedupe by id since a contact who matches both (created in window
// AND webinar in window) would otherwise be double-counted.
//
// Pagination: explicit maxPages=50 (hsSearch's internal 10k hard cap)
// and webinar_date DESC sort so any cap would drop the OLDEST in
// window rather than the newest. ⚠ logs if even the 10k cap is hit.
async function fetchWebinarRegistrants(token, from, to) {
  const fUTC = String(toMsUTC(from));
  const tUTC = String(toMsUTC(to, true));
  const fET = String(toMsET(from));
  const tET = String(toMsET(to, true));
  const rows = await hsSearch(token, 'contacts', [
    { filters: [
      { propertyName: 'webinar_date', operator: 'GTE', value: fUTC },
      { propertyName: 'webinar_date', operator: 'LTE', value: tUTC },
    ]},
    { filters: [
      { propertyName: 'createdate', operator: 'GTE', value: fET },
      { propertyName: 'createdate', operator: 'LTE', value: tET },
      { propertyName: 'webinar_date', operator: 'HAS_PROPERTY' },
    ]},
  ], ['createdate','webinar_date','webinar_has_attended','email','average_monthly_web_traffic'],
     200,
     [{ propertyName: 'webinar_date', direction: 'DESCENDING' }],
     50);
  // Dedupe — HubSpot returns the union of OR-groups but a contact
  // matching both groups appears once in the response, so the dedupe is
  // a safety net rather than load-bearing. Still cheap to do.
  const deduped = [...new Map(rows.map(c => [c.id, c])).values()];
  // Per-group classification for diagnostic logging: how many were
  // matched by Group A only, Group B only, or both. Helps narrow down
  // any future "lower than HubSpot" discrepancy without redeploying.
  const fUTCn = Number(fUTC), tUTCn = Number(tUTC);
  const fETn  = Number(fET),  tETn  = Number(tET);
  let aOnly = 0, bOnly = 0, both = 0;
  for (const c of deduped) {
    const wd = c.properties?.webinar_date;
    const cd = c.properties?.createdate;
    const wdMs = wd ? (isoMs(wd) || dateMs(wd)) : NaN;
    const cdMs = cd ? isoMs(cd) : NaN;
    const inA = !isNaN(wdMs) && wdMs >= fUTCn && wdMs <= tUTCn;
    const inB = !isNaN(cdMs) && cdMs >= fETn  && cdMs <= tETn && !isNaN(wdMs);
    if (inA && inB) both++; else if (inA) aOnly++; else if (inB) bOnly++;
  }
  const capped = deduped.length >= 10000 ? ' ⚠ CAPPED at 10k' : '';
  console.log(`fetchWebinarRegistrants(${from}..${to}): ${deduped.length} contacts (A-only=${aOnly} B-only=${bOnly} both=${both})${capped}`);
  return deduped;
}

// Contacts created in window with date_demo_booked HAS_PROPERTY. Used for
// the demo-funnel "Booked" count so it matches the Irfan Dashboard's
// contact-based calculation exactly (rather than the deal-based count
// which can drift when a deal has multiple contacts or the cloned
// web-traffic property is stale).
async function fetchDemoBookerContacts(token, from, to) {
  const fMs = String(toMsET(from)), tMs = String(toMsET(to, true));
  return hsSearch(token, 'contacts', [{
    filters: [
      { propertyName: 'createdate', operator: 'GTE', value: fMs },
      { propertyName: 'createdate', operator: 'LTE', value: tMs },
      { propertyName: 'date_demo_booked', operator: 'HAS_PROPERTY' },
    ],
  }], ['createdate', 'date_demo_booked', 'average_monthly_web_traffic'], 200);
}

// Deals whose deal createdate is in window AND have a date_demo_booked. Used
// for the demo funnel's downstream stages (Held / No-show / Closed Won)
// since those statuses live on the DEAL, not the contact. The "Booked"
// count itself is now contact-based via fetchDemoBookerContacts.
async function fetchDemoFunnelDeals(token, from, to) {
  const fMs = String(toMsET(from)), tMs = String(toMsET(to, true));
  const deals = await hsSearch(token, 'deals', [{
    filters: [
      { propertyName: 'hs_createdate', operator: 'GTE', value: fMs },
      { propertyName: 'hs_createdate', operator: 'LTE', value: tMs },
      { propertyName: 'date_demo_booked', operator: 'HAS_PROPERTY' },
    ],
  }], ['hs_createdate','createdate','date_demo_booked','rescheduled_meeting_date','demo_attendance_status','demo_qualification_outcome','dealstage','average_monthly_web_traffic__cloned_','hubspot_owner_id'], 200);
  return [...new Map(deals.map(d => [d.id, d])).values()];
}

// For a cohort of attendee contact IDs, count how many have at least one
// associated deal that reached dealstage = closedwon (any time). Uses two
// batch reads — associations then deal stages — so the budget stays low
// even with hundreds of attendees.
async function countAttendeesClosedWon(token, contactIds) {
  if (!contactIds || !contactIds.length) return 0;
  // HubSpot batch reads cap at 100 inputs per request. This used to send every
  // attendee (and then every associated deal) in ONE request and `return 0` on
  // any failure — so past ~100 attendees the call failed and the webinar
  // funnel's Closed Won silently read 0. Chunk both calls, and on a partial
  // failure keep what did come back and log the shortfall instead of collapsing
  // the whole number to zero.
  const CHUNK = 100;
  const chunk = (arr) => { const out = []; for (let i = 0; i < arr.length; i += CHUNK) out.push(arr.slice(i, i + CHUNK)); return out; };
  const contactDeals = {};
  const allDealIds = new Set();
  let assocFailed = 0;
  for (const batch of chunk(contactIds.map(String))) {
    try {
      const r = await fetch('https://api.hubapi.com/crm/v4/associations/contacts/deals/batch/read', {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ inputs: batch.map(id => ({ id })) }),
      });
      if (!r.ok) { console.error('countAttendeesClosedWon assoc', r.status, (await r.text()).slice(0, 200)); assocFailed += batch.length; continue; }
      const assocData = await r.json();
      for (const row of (assocData.results || [])) {
        const cid = row.from?.id; if (!cid) continue;
        contactDeals[cid] = (row.to || []).map(t => String(t.toObjectId)).filter(Boolean);
        for (const did of contactDeals[cid]) allDealIds.add(did);
      }
    } catch(e) { console.error('countAttendeesClosedWon assoc threw', e.message); assocFailed += batch.length; }
  }
  if (!allDealIds.size) {
    if (assocFailed) console.warn(`countAttendeesClosedWon: no associations resolved and ${assocFailed}/${contactIds.length} attendees failed to look up — Closed Won is UNDERSTATED`);
    return 0;
  }
  const cwDealIds = new Set();
  let dealsFailed = 0;
  for (const batch of chunk(Array.from(allDealIds))) {
    try {
      const r = await fetch('https://api.hubapi.com/crm/v3/objects/deals/batch/read', {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ inputs: batch.map(id => ({ id })), properties: ['dealstage'] }),
      });
      if (!r.ok) { console.error('countAttendeesClosedWon deals', r.status, (await r.text()).slice(0, 200)); dealsFailed += batch.length; continue; }
      const dealData = await r.json();
      for (const d of (dealData.results || [])) {
        if ((d.properties?.dealstage || '') === 'closedwon') cwDealIds.add(String(d.id));
      }
    } catch(e) { console.error('countAttendeesClosedWon deals threw', e.message); dealsFailed += batch.length; }
  }
  let n = 0;
  for (const cid in contactDeals) {
    if (contactDeals[cid].some(did => cwDealIds.has(did))) n++;
  }
  if (assocFailed || dealsFailed) {
    console.warn(`countAttendeesClosedWon: PARTIAL — ${assocFailed} attendee lookups and ${dealsFailed} deal lookups failed; ${n} closed-won counted from ${contactIds.length} attendees`);
  } else {
    console.log(`countAttendeesClosedWon: ${n} closed-won across ${contactIds.length} attendees (${allDealIds.size} associated deals, ${chunk(contactIds).length}+${chunk(Array.from(allDealIds)).length} batches)`);
  }
  return n;
}

// Deals filtered by EFFECTIVE demo date (date_demo_booked OR
// rescheduled_meeting_date) within the given window. Used for both the
// Today rep capacity card and the per-window rep capacity card.
async function fetchDealsByDemoDateWindow(token, fromStr, toStr) {
  const fMs = String(toMsUTC(fromStr));
  const tMs = String(toMsUTC(toStr, true));
  const deals = await hsSearch(token, 'deals', [
    { filters: [
      { propertyName: 'date_demo_booked', operator: 'GTE', value: fMs },
      { propertyName: 'date_demo_booked', operator: 'LTE', value: tMs },
    ]},
    { filters: [
      { propertyName: 'rescheduled_meeting_date', operator: 'GTE', value: fMs },
      { propertyName: 'rescheduled_meeting_date', operator: 'LTE', value: tMs },
    ]},
  ], ['date_demo_booked','rescheduled_meeting_date','demo_attendance_status','hubspot_owner_id'], 200);
  return [...new Map(deals.map(d => [d.id, d])).values()];
}
async function fetchTodayDeals(token) {
  const todayStr = fmt(todayET());
  const deals = await fetchDealsByDemoDateWindow(token, todayStr, todayStr);
  return { deals, todayStr };
}
// Count of weekdays (Mon–Fri) in an inclusive [from, to] window. Used as
// the per-rep capacity denominator for window-scoped rep utilization
// (utilization = booked ÷ (10 × business_days_in_window)).
function countBusinessDays(fromStr, toStr) {
  if (!fromStr || !toStr) return 0;
  const f = new Date(fromStr + 'T00:00:00Z');
  const t = new Date(toStr + 'T00:00:00Z');
  if (isNaN(f) || isNaN(t)) return 0;
  let n = 0;
  for (let d = new Date(f); d <= t; d.setUTCDate(d.getUTCDate()+1)) {
    const dow = d.getUTCDay();
    if (dow !== 0 && dow !== 6) n++;
  }
  return n;
}

// Baseline value (Talar's "attended → closed won" benchmark) — stored in KV
// so the page's inline edit can persist across sessions.
async function readWebinarBaseline(env) {
  if (!env.CONTENT_STORE) return WEBINAR_BASELINE_DEFAULT;
  try {
    kvOp();
    const raw = await env.CONTENT_STORE.get(WEBINAR_BASELINE_KV_KEY);
    if (!raw) return WEBINAR_BASELINE_DEFAULT;
    const parsed = JSON.parse(raw);
    const v = typeof parsed === 'number' ? parsed : parsed?.value;
    return (typeof v === 'number' && isFinite(v)) ? v : WEBINAR_BASELINE_DEFAULT;
  } catch(e) { return WEBINAR_BASELINE_DEFAULT; }
}
async function saveWebinarBaseline(env, valuePct) {
  if (!env.CONTENT_STORE) return { ok: false, error: 'KV not configured' };
  const n = parseFloat(valuePct);
  if (!isFinite(n) || n < 0 || n > 100) return { ok: false, error: 'Value must be 0-100' };
  kvOp();
  await env.CONTENT_STORE.put(WEBINAR_BASELINE_KV_KEY, JSON.stringify({ value: n, savedAt: new Date().toISOString() }));
  return { ok: true, value: n };
}

async function processWebinarPerfRequest(windowType, customFrom, customTo, env, vsFrom, vsTo) {
  if (windowType === 'custom' && (!customFrom || !customTo)) {
    throw new Error('Custom window requires from + to date params');
  }
  const hsToken = env.HUBSPOT_TOKEN;
  const apiKey = env.WINDSOR_API_KEY;
  const { current, prior, priorMonth } = computeWindows(windowType, customFrom, customTo, vsFrom, vsTo);
  const todayMs = todayET().getTime();

  // Per-period metric builder — fetches webinar contacts + demo booker
  // contacts + demo deals (for downstream stages) + Windsor totals in
  // parallel, then derives funnel counts.
  async function periodMetrics(period) {
    if (!period) return null;
    const [registrants, demoBookers, demoDeals, windsor] = await Promise.all([
      fetchWebinarRegistrants(hsToken, period.from, period.to),
      fetchDemoBookerContacts(hsToken, period.from, period.to),
      fetchDemoFunnelDeals(hsToken, period.from, period.to),
      fetchAzCampaigns(apiKey, wFrom(period.from), period.to),
    ]);
    // ── Webinar funnel ──
    const registered = registrants.length;
    const attendees = registrants.filter(c => (c.properties?.webinar_has_attended || '').toString().toLowerCase() === 'true');
    const attended = attendees.length;
    let noShow = 0;
    for (const c of registrants) {
      const wasAtt = (c.properties?.webinar_has_attended || '').toString().toLowerCase() === 'true';
      if (wasAtt) continue;
      const wd = c.properties?.webinar_date;
      if (!wd) continue;
      const wdMs = new Date((String(wd)).split('T')[0] + 'T00:00:00Z').getTime();
      if (!isNaN(wdMs) && wdMs < todayMs) noShow++;
    }
    const attendeeIds = attendees.map(c => c.id).filter(Boolean);
    const webinarCW = await countAttendeesClosedWon(hsToken, attendeeIds);
    console.log(`Webinar funnel ${period.from}..${period.to}: registered=${registered} attended=${attended} noShow=${noShow} closedWon=${webinarCW}`);
    // ── Demo funnel (10K+ only) ──
    // "Booked" is CONTACT-based so it matches the Irfan Dashboard's
    // "Demos Booked per Day" exactly: contacts created in window with
    // date_demo_booked set AND web traffic NOT in small-brands set.
    // Downstream stages (Held / No-show / Closed Won) stay DEAL-based
    // since those statuses live on the deal record. Funnel ratios mix
    // contacts → deals as a deliberate trade-off.
    const demoBooked = demoBookers.filter(c => {
      const v = c.properties?.average_monthly_web_traffic;
      return !WEBINAR_PERF_SUB10K_TIERS.has(v || '');
    }).length;
    const scaleDeals = demoDeals.filter(d => {
      const v = d.properties?.average_monthly_web_traffic__cloned_;
      return !WEBINAR_PERF_SUB10K_TIERS.has(v || '');
    });
    let demoHeld = 0, demoNoShow = 0, demoQualified = 0, demoCW = 0;
    // Lead time accumulator (over current window — reused if periodMetrics
    // is called for current).
    let leadTimeSum = 0, leadTimeN = 0;
    for (const d of scaleDeals) {
      const p = d.properties || {};
      const att = (p.demo_attendance_status || '').trim();
      const qo = (p.demo_qualification_outcome || '').trim();
      if (att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)') demoHeld++;
      if (att === 'No Show' || att === 'Cancelled before demo') demoNoShow++;
      if (qo === 'Qualified') demoQualified++;
      if ((p.dealstage || '') === 'closedwon') demoCW++;
      const eff = p.rescheduled_meeting_date || p.date_demo_booked;
      const cd = p.hs_createdate || p.createdate;
      if (eff && cd) {
        const t1 = new Date(cd).getTime(), t2 = new Date(eff).getTime();
        if (!isNaN(t1) && !isNaN(t2) && t2 >= t1) { leadTimeSum += (t2 - t1) / 86400000; leadTimeN++; }
      }
    }
    // ── Shared clicks + spend ──
    let clicks = 0, spend = 0;
    for (const ch of DASH_CHANNELS) {
      const t = windsor[ch]?.totals;
      if (!t) continue;
      clicks += t.clicks || 0;
      spend  += t.spend  || 0;
    }
    // ── Spend allocation by form-fills ──
    const totalFills = registered + demoBooked;
    const wShare = totalFills > 0 ? (registered / totalFills) : 0;
    const dShare = totalFills > 0 ? (demoBooked / totalFills) : 0;
    return {
      clicks, spend,
      webinar: { registered, attended, noShow, closedWon: webinarCW, allocatedSpend: spend * wShare, spendSharePct: wShare * 100 },
      demo:    { booked: demoBooked, held: demoHeld, noShow: demoNoShow, qualified: demoQualified, closedWon: demoCW, allocatedSpend: spend * dShare, spendSharePct: dShare * 100 },
      leadTimeSum, leadTimeN,
    };
  }

  const [curM, priorM, pmM] = await Promise.all([
    periodMetrics(current),
    periodMetrics(prior),
    periodMetrics(priorMonth),
  ]);

  // ── Rep capacity (today, real-time, ignores page selector) ──
  // We also fetch deals by EFFECTIVE demo date over the page window for the
  // second "selected window" capacity card.
  const [ownerMap, todayBundle, windowDealsForCapacity] = await Promise.all([
    fetchOwners(hsToken),
    fetchTodayDeals(hsToken),
    fetchDealsByDemoDateWindow(hsToken, current.from, current.to),
  ]);
  // owner id → first name for the 4 watched reps
  const watchedById = {};
  for (const [oid, fullName] of Object.entries(ownerMap)) {
    const first = (fullName || '').trim().split(' ')[0];
    if (WEBINAR_PERF_REPS.indexOf(first) >= 0) watchedById[oid] = first;
  }
  const repCap = {};
  for (const name of WEBINAR_PERF_REPS) repCap[name] = { rep: name, booked: 0, held: 0 };
  for (const d of todayBundle.deals) {
    const oid = d.properties?.hubspot_owner_id;
    const repName = watchedById[oid];
    if (!repName) continue;
    repCap[repName].booked++;
    const att = (d.properties?.demo_attendance_status || '').trim();
    if (att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)') repCap[repName].held++;
  }
  const repCapacity = {
    today: todayBundle.todayStr,
    capacityPerRep: WEBINAR_PERF_DAILY_CAPACITY,
    perRep: WEBINAR_PERF_REPS.map(n => ({
      rep: n,
      booked: repCap[n].booked,
      held: repCap[n].held,
      // Utilization = booked ÷ 10-per-day capacity (capped 100 for display).
      // Dashboard renders a 2-color bar: held portion + booked-not-held
      // portion + empty capacity remainder.
      utilizationPct: Math.min(100, (repCap[n].booked / WEBINAR_PERF_DAILY_CAPACITY) * 100),
      heldPct: Math.min(100, (repCap[n].held / WEBINAR_PERF_DAILY_CAPACITY) * 100),
    })),
    avgLeadTimeDays: curM && curM.leadTimeN > 0 ? curM.leadTimeSum / curM.leadTimeN : null,
    leadTimeSampleSize: curM ? curM.leadTimeN : 0,
  };

  // ── Rep capacity for the page-selected window ──
  // Same per-rep / aggregate shape as the Today card, but counts demos whose
  // EFFECTIVE date (rescheduled_meeting_date || date_demo_booked) falls
  // within the page window. Per-rep utilization denominator scales with the
  // weekday count in the window (10/day × business_days), so percentages
  // are comparable across MTD / Last 7 Days / etc.
  const repCapWin = {};
  for (const name of WEBINAR_PERF_REPS) repCapWin[name] = { rep: name, booked: 0, held: 0 };
  for (const d of windowDealsForCapacity) {
    const oid = d.properties?.hubspot_owner_id;
    const repName = watchedById[oid];
    if (!repName) continue;
    repCapWin[repName].booked++;
    const att = (d.properties?.demo_attendance_status || '').trim();
    if (att === 'Demo Given (originally scheduled)' || att === 'Demo Given (rescheduled)') repCapWin[repName].held++;
  }
  const windowBusinessDays = countBusinessDays(current.from, current.to);
  const windowCapacityPerRep = WEBINAR_PERF_DAILY_CAPACITY * windowBusinessDays;
  const repCapacityWindow = {
    from: current.from,
    to: current.to,
    label: current.label,
    businessDays: windowBusinessDays,
    capacityPerRep: windowCapacityPerRep,
    dailyCapacityPerRep: WEBINAR_PERF_DAILY_CAPACITY,
    perRep: WEBINAR_PERF_REPS.map(n => ({
      rep: n,
      booked: repCapWin[n].booked,
      held: repCapWin[n].held,
      utilizationPct: windowCapacityPerRep > 0
        ? Math.min(100, (repCapWin[n].booked / windowCapacityPerRep) * 100)
        : 0,
      heldPct: windowCapacityPerRep > 0
        ? Math.min(100, (repCapWin[n].held / windowCapacityPerRep) * 100)
        : 0,
    })),
    avgLeadTimeDays: curM && curM.leadTimeN > 0 ? curM.leadTimeSum / curM.leadTimeN : null,
    leadTimeSampleSize: curM ? curM.leadTimeN : 0,
  };

  // ── Baseline ──
  const baselineValue = await readWebinarBaseline(env);

  // Strip lead-time accumulators from response (not needed client-side)
  function stripLT(p) { if (!p) return null; const { leadTimeSum, leadTimeN, ...rest } = p; return rest; }

  return {
    period: current,
    priorPeriod: prior,
    priorMonthPeriod: priorMonth,
    current: stripLT(curM),
    prior: stripLT(priorM),
    priorMonth: stripLT(pmM),
    repCapacity,
    repCapacityWindow,
    baseline: { attendedToClosedWonPct: baselineValue },
    meta: { generatedAt: new Date().toISOString(), windowType },
  };
}

// ---------------------------------------------------------------------------
// Worker Entry Point
// ---------------------------------------------------------------------------
// Content Studio static data — served by /api/content endpoint
const CONTENT_DATA = {
  posts: [
    {id:1,week:1,day:"Mon",date:"Mar 24",platform:"LinkedIn",format:"Text Post",pillar:"Trust Gap",hook:"46% of health shoppers verify product claims on ChatGPT before buying. Your PDP was not written for this.",time:"9:00 AM",score:9,script:"HOOK: 46% of health shoppers now verify product claims on ChatGPT before buying. Your PDP was not written for this.\n\nBODY: When a shopper sees an unfamiliar ingredient, they do not email support. They open ChatGPT. And ChatGPT gives a vague, unverified answer — or worse, a reason not to buy.\n\nThe brands winning right now answer the question before the shopper leaves.\n\nCTA: What is your number 1 unanswered shopper question? Drop it below.\n\n#DTCHealth #HealthMarketing #ClinicianAI",manifesto:"Stat-led hook. No product push until CTA. Engagement question. ✅"},
    {id:2,week:1,day:"Tue",date:"Mar 25",platform:"Instagram",format:"Reel 60s",pillar:"ClinicianAI Demo",hook:"Your wellness shoppers are fact-checking you on ChatGPT. Watch what they find.",time:"10:00 AM",score:10,script:"HOOK (0-3s): Your wellness shoppers are fact-checking you on ChatGPT right now.\n[TEXT: Are you passing the test?]\n\nBODY (3-45s): Screen recording — ChatGPT gives vague disclaimer. Then ClinicianAI gives specific, cited answer in 8 seconds.\n[CUT every 2-3s: face then screen]\n\nCTA (45-60s): Comment AUDIT — free PDP review.\n[SHOW: Clinicians Choice badge]",manifesto:"Audience called out. Face and screen cuts. Badge at CTA. DM trigger. ✅"},
    {id:3,week:1,day:"Wed",date:"Mar 26",platform:"LinkedIn",format:"Carousel",pillar:"DTC Intel",hook:"3 reasons wellness marketers are losing at the moment of decision.",time:"9:00 AM",score:8,script:"SLIDE 1: 3 reasons wellness marketers are losing at the moment of decision\nSLIDE 2: 1. Shoppers leave to Google ingredients. 50% never come back.\nSLIDE 3: 2. ChatGPT gives confident but unverified health answers.\nSLIDE 4: 3. Generic disclaimers signal you do not trust your own product.\nSLIDE 5: The fix: clinician-verified answers on your PDP — already live on leading wellness brands.\nCTA: Save this for your next product review.",manifesto:"Addresses wellness marketers. A-B-C logic. References live product. ✅"},
    {id:4,week:1,day:"Thu",date:"Mar 27",platform:"TikTok",format:"Talking Head 30s",pillar:"Trust Gap",hook:"3 questions your wellness shoppers are Googling about your product right now.",time:"11:00 AM",score:7,script:"HOOK (0-3s): 3 questions your wellness shoppers are Googling about your product right now.\n\nBODY: Can I take this with my blood pressure meds? Is this safe while breastfeeding? Will this interact with my thyroid medication?\n\nMost brands respond with a disclaimer, a ticket, or nothing.\n\nClinicianAI answers all three. On your product page. In 8 seconds.\n\nCTA: See it in action — link in bio.\n[SHOW: Clinicians Choice badge]",manifesto:"Audience in hook. Fast cuts. Badge at end. 30s. References live product. ✅"},
    {id:5,week:1,day:"Fri",date:"Mar 28",platform:"LinkedIn",format:"Repost + Commentary",pillar:"DTC Intel",hook:"ZOE just showed what happens when science becomes your marketing strategy.",time:"9:00 AM",score:6,script:"RESHARE: ZOE latest science-backed content\n\nCOMMENTARY: ZOE averages 132K Instagram plays. No ad spend. Just science.\n\nClinicianAI does this at the product level — clinician-reviewed answers, on your PDP, already live on brands like Moonbrew.",manifesto:"Tool: competitor case study. References existing customers. ✅"},
    {id:6,week:2,day:"Mon",date:"Mar 31",platform:"LinkedIn",format:"Results Post",pillar:"ClinicianAI Demo",hook:"We have been live for a while now. Here is what the data actually shows.",time:"9:00 AM",score:10,script:"HOOK: We have been live for a while now. Here is what the data actually shows.\n\nBrands using ClinicianAI are seeing:\n- 50% higher purchase likelihood from shoppers who interact with it\n- 90% of answers upvoted by shoppers (trust rate)\n- Major drop in support tickets about ingredient safety\n\nThe most surprising finding: it is not just about answering questions faster. It is about discovering questions brands never knew shoppers were asking.\n\nCTA: Want to see what questions YOUR shoppers are asking? Book a demo — link in comments.",manifesto:"Post-launch proof format. No launch language. Data-led. ✅"},
    {id:7,week:2,day:"Tue",date:"Apr 1",platform:"Instagram",format:"Reel 60s",pillar:"Clinician Authority",hook:"One wellness brand added clinician attribution to 12 PDPs. Here is what happened to conversion.",time:"10:00 AM",score:9,script:"HOOK (0-3s): One wellness brand added clinician attribution to their PDPs. Here is what happened.\n[TEXT: +50% purchase likelihood]\n\nBODY: Before: generic disclaimer. After: ClinicianAI — specific, sourced, 8 seconds.\n[DATA GRAPH: Purchase likelihood +50%]\n\nCTA (50-60s): Comment PROOF — I will send you the full case study.\n[SHOW: Clinicians Choice badge]",manifesto:"Tool: case study. Badge at CTA. Caption withholds answer. ✅"},
    {id:8,week:2,day:"Wed",date:"Apr 2",platform:"LinkedIn",format:"Text Post",pillar:"DTC Intel",hook:"Unilever shifted 50% of ad spend to influencers. Here is why wellness marketers need a different answer.",time:"9:00 AM",score:8,script:"73% of shoppers do not trust online reviews (McKinsey).\n\nThe brands gaining ground are not buying attention — they are buying credibility.\n\nClinician attribution is the most underpenetrated conversion lever in DTC health right now.\n\nBrands already using it are seeing 50% higher purchase likelihood.\n\nAgree or disagree?",manifesto:"Tool: 3rd party research (McKinsey). A-B-C logic. ✅"},
    {id:9,week:3,day:"Mon",date:"Apr 7",platform:"LinkedIn",format:"Partnership Announcement",pillar:"Clinician Authority",hook:"We are now live on another wellness brand. Here is what happened in the first 30 days.",time:"9:00 AM",score:10,script:"HOOK: We are now live on [Brand X] — and here is what happened in the first 30 days.\n\nShopper questions answered: [X]\nTrust rate (upvoted answers): 90%\nPurchase likelihood lift: 50%\n\nThe questions shoppers were asking that [Brand X] had never seen before:\n- [example question 1]\n- [example question 2]\n\nThis is what clinician intelligence at scale looks like.\n\nCTA: Want to see it for your brand? DM us or book a demo below.",manifesto:"Post-launch client announcement. Data-led. No launch language. ✅"},
    {id:10,week:3,day:"Wed",date:"Apr 9",platform:"LinkedIn",format:"Text Post",pillar:"DTC Intel",hook:"We analyzed 19 DTC health brand social accounts. Here is what separates the top 10%.",time:"9:00 AM",score:9,script:"OpenEvidence: 291 avg likes. Every post announces credibility.\nHuberman Lab: 1M+ plays. Every post is a science brief.\n\nThe pattern: top performers publish science before they publish CTAs.\n\nFrontrowMD has the science. We have the clinicians. We are already live.\n\nTime to publish.\n\nWhat DTC health content do you actually save and share?",manifesto:"Tool: original research. References live product. ✅"},
    {id:11,week:3,day:"Thu",date:"Apr 10",platform:"TikTok",format:"Talking Head 45s",pillar:"Trust Gap",hook:"Consult your clinician is the most damaging phrase on your wellness product page.",time:"11:00 AM",score:9,script:"HOOK (0-3s): THIS is the most damaging phrase on your wellness product page.\n[TEXT: Consult your clinician]\n\nWhen a wellness shopper asks Can I take this with my medication? and you say consult your clinician — you have told them you do not trust your own product.\n\n50% never come back.\n\nCTA: Comment ANSWER — I will show you what that looks like on a live PDP.\n[SHOW: Clinicians Choice badge]",manifesto:"Emphasis hook. Badge shown. References live solution. ✅"},
    {id:12,week:4,day:"Mon",date:"Apr 14",platform:"LinkedIn",format:"Benchmark Post",pillar:"DTC Intel",hook:"We analyzed 50 wellness brand product pages. The results are not great.",time:"9:00 AM",score:10,script:"HOOK: We analyzed 50 wellness brand product pages. The results are not great.\n\n% that answered a drug interaction question: [X]%\n% that gave clinician-verified answer: [X]%\n\nThe brands in the top quartile answer the question before the shopper leaves.\n\nClinicianAI is already live on brands doing exactly this.\n\nFull report dropping [date]. Comment REPORT to be first.",manifesto:"Tool: original research. References live product. DM trigger. ✅"},
    {id:13,week:4,day:"Wed",date:"Apr 16",platform:"Instagram",format:"Reel 60s",pillar:"ClinicianAI Demo",hook:"Watch ClinicianAI answer your hardest wellness shopper question in 8 seconds.",time:"10:00 AM",score:10,script:"HOOK (0-3s): Watch ClinicianAI answer your hardest wellness shopper question live.\n[TEXT: 8 seconds. No disclaimers.]\n\n[Screen recording] Can I take this if I am on Lexapro? — flags 5-HTP, explains serotonin syndrome risk, cites research — 7.8 seconds.\n\nThis is already live on wellness brands. Your competitors may already have it.\n\nCTA: Comment LIVE — free demo on your actual product page. 5 spots this week.\n[SHOW: Clinicians Choice badge]",manifesto:"Tool: live product demo. Badge shown. Creates urgency. ✅"},
    {id:14,week:4,day:"Fri",date:"Apr 18",platform:"LinkedIn",format:"CTA Post",pillar:"ClinicianAI Demo",hook:"We are offering 10 free PDP audits this month. Here is what you get.",time:"9:00 AM",score:8,script:"HOOK: We are offering 10 free PDP audits this month.\n\nHere is what you get:\n- Top 3 questions your wellness shoppers are Googling\n- How your current PDP answers (or does not answer) those questions\n- A side-by-side showing what a clinician-verified version looks like\n\nNo pitch. Just data.\n\nDM us AUDIT or comment below. 10 slots.\n\n#DTCHealth #WellnessMarketing",manifesto:"DM trigger. Benefit-led. No launch language. ✅"},
  ],
  irfan: [
    {id:"i1",date:"Mar 24",time:"9:00 AM",score:10,angle:"Macro Stat Hook",hook:"The global wellness economy just hit $6.8T. Here is what that means for wellness marketers right now.",why:"Fitt Insider format. Stat leads to operator implication.",post:"The global wellness economy just hit $6.8T.\n\nHere is what that means for wellness marketers right now.\n\nMost of that value is not captured by brands with the best formulas.\n\nIt is captured by the brands shoppers trust.\n\nAnd trust in health is shifting fast:\n- 73% of shoppers do not trust online reviews anymore\n- 46% now verify product claims on AI before buying\n- Brands without clinical credibility are losing at the moment of decision\n\nThe window to own clinician-backed positioning in your category is open.\n\nIt will not be open forever.\n\nWhat is your brand doing to close the trust gap?\n\n#DTCHealth #HealthMarketing #WellnessEconomy",manifesto:"No recommend. Addresses wellness marketers. A-B-C logic. Data cited. ✅"},
    {id:"i2",date:"Mar 26",time:"9:00 AM",score:9,angle:"Trend Implication",hook:"GLP-1 drugs just changed DTC health forever. Most wellness marketers do not realize it yet.",why:"40M+ Americans on GLP-1s. Every one has supplement questions.",post:"GLP-1 drugs just changed DTC health forever.\n\nMost wellness marketers do not realize it yet.\n\n40M+ Americans are now on GLP-1s like Ozempic or Mounjaro.\n\nEvery one of them is asking:\nWill this interact with my medication?\nIs this safe at my new weight?\nCan I still take this while on semaglutide?\n\nYour product page was not written for this shopper.\n\nThe brands that answer these questions with clinical backing will capture a category about to explode.\n\n#GLP1 #DTCHealth #HealthMarketing #ClinicianAI",manifesto:"Wellness marketers in hook. Logical chain. No doctor. ✅"},
    {id:"i3",date:"Mar 31",time:"9:00 AM",score:10,angle:"Category Report",hook:"Longevity just became a $100B consumer category. Here is who is winning and why.",why:"Fastest-growing wellness category. Connects to DTC credibility.",post:"Longevity just became a $100B consumer category.\n\nHere is who is winning and why it matters for every wellness brand.\n\nThe brands capturing this market are not winning on formulas.\n\nThey are winning on trust infrastructure:\n- Thorne: clinical-grade certifications, clinician partnerships\n- Momentous: NSF-certified, Huberman endorsement\n- AG1: published clinical trials, independent research\n\nNone of them lead with ingredients. They lead with proof.\n\nWhat is your credibility strategy for the longevity buyer?\n\n#Longevity #DTCHealth #WellnessTrends",manifesto:"Tool: competitor case studies. Clinician not doctor. ✅"},
    {id:"i4",date:"Apr 2",time:"9:00 AM",score:9,angle:"Industry Problem Frame",hook:"The supplement industry has a $300B healthwashing problem. Here is how smart wellness marketers are pulling ahead.",why:"Fitt Insider format. Stat lead, operator implication.",post:"The supplement industry has a $300B healthwashing problem.\n\nHere is how smart wellness marketers are pulling ahead.\n\nHealthwashing has made shoppers deeply skeptical of everyone.\n\nThe result:\n- Higher CAC as trust declines\n- Longer conversion cycles\n- More abandoned carts at the ingredient question\n\nOpenEvidence, ZOE, and Thorne all solved this the same way: clinical credibility built into the product.\n\nClinical credibility is the new moat in health commerce.\n\nWhat is yours?\n\n#HealthMarketing #Supplements #DTCBrands",manifesto:"Wellness marketers in hook. Tool: competitor cases. No doctor recommend. ✅"},
    {id:"i5",date:"Apr 7",time:"9:00 AM",score:9,angle:"Third-Party Data Drop",hook:"Adobe just published data that should concern every wellness marketer. Here is what it says.",why:"Highest-performing format. Third-party source plus operator implication.",post:"Adobe just published data that should concern every wellness marketer.\n\n46% of wellness shoppers now use AI to verify product claims before buying.\n\nNearly half your shoppers are leaving your product page mid-consideration to fact-check you on ChatGPT.\n\nChatGPT gives them a generic answer. Sometimes wrong. Sometimes scary.\n\nAnd then they do not come back.\n\nThe brands solving this are putting clinician-verified answers on their product pages now.\n\nSource: Adobe Digital Economy Index 2025\n\n#DTCHealth #HealthMarketing #ClinicianAI",manifesto:"Wellness marketer in hook. Tool: 3rd party research (Adobe). Source cited. ✅"},
    {id:"i6",date:"Apr 9",time:"9:00 AM",score:8,angle:"Original Research Post",hook:"I asked 5 top wellness brands one question. Here is what I found.",why:"Original analysis from Irfan is highest-signal content.",post:"I asked the top 5 DTC wellness brands one question:\n\nIs this safe if I am on blood pressure medication?\n\nBrand 1: These statements have not been evaluated by the FDA.\nBrand 2: No response field on PDP\nBrand 3: FAQ with no specific answer\nBrand 4: Support ticket. Response time: 3 days.\nBrand 5: Clinician-verified answer. Specific. Cited. 8 seconds.\n\nBrand 5 was a ClinicianAI client.\n\n#DTCHealth #HealthMarketing #ConversionRate",manifesto:"Tool: original research. Clinician-verified not doctor approved. ✅"},
    {id:"i7",date:"Apr 14",time:"9:00 AM",score:10,angle:"Category Trend Forecast",hook:"Mental health supplements are about to be the fastest-growing DTC category in 2026. Here is the data.",why:"Fitt Insider strongest format. Calling the trend early equals thought leadership.",post:"Mental health supplements are about to be the fastest-growing DTC category in 2026.\n\nHere is the data:\n- Anxiety supplement market: $2.1B globally, growing 8.4% YoY\n- Ashwagandha for anxiety search volume up 340% since 2021\n- GLP-1 users increasingly asking about mood and cognition supplements\n\nThe brands that will win this category answer the hard questions:\nCan I take this with my SSRI?\nIs this safe with my psychiatric medication?\n\nThe window to establish clinical credibility in mental health supplements is open right now.\n\n#MentalHealth #DTCHealth #Supplements",manifesto:"Tool: market data. Logical chain. No doctor recommend. ✅"},
    {id:"i8",date:"Apr 16",time:"9:00 AM",score:8,angle:"Intel Synthesis",hook:"Fitt Insider tracks 7,000+ wellness companies. Here is the signal I keep seeing.",why:"Positions Irfan as the insider operator with an extra insight layer.",post:"Fitt Insider tracks 7,000+ wellness companies.\n\nHere is the signal I keep seeing and what it means for your brand.\n\nThe companies growing fastest share one thing: they have built clinical credibility into their product, not just their marketing.\n\nThorne: NSF certification and clinician referral program\nZOE: Published microbiome research and clinician endorsement\nMomentous: Huberman and NSF-certified formulations\n\nThe brands at the bottom are still leading with clean ingredients, no fillers. That is table stakes now.\n\nWhat is your clinical credibility layer?\n\n#WellnessTrends #DTCHealth",manifesto:"Tool: competitor pattern analysis. Clinician not doctor. ✅"},
  ],
  benchmarks: [
    {account:"Huberman Lab",platform:"Instagram",avgLikes:"21,698",avgPlays:"1,011,059",notes:"Science + DM triggers",warn:false},
    {account:"Peter Attia MD",platform:"Instagram",avgLikes:"16,622",avgPlays:"703,876",notes:"Long-form clips, longevity",warn:false},
    {account:"Dr. Gabrielle Lyon",platform:"Instagram",avgLikes:"3,056",avgPlays:"147,454",notes:"Muscle-centric medicine",warn:false},
    {account:"ZOE",platform:"Instagram",avgLikes:"2,150",avgPlays:"132,114",notes:"Gut science, DM triggers",warn:false},
    {account:"OpenEvidence",platform:"LinkedIn",avgLikes:"291",avgPlays:"—",notes:"Partnership announcements",warn:false},
    {account:"HubSpot",platform:"LinkedIn",avgLikes:"422",avgPlays:"—",notes:"Humor + product demos",warn:false},
    {account:"Fitt Insider",platform:"Instagram",avgLikes:"948",avgPlays:"3,426",notes:"Industry trend reporting",warn:false},
    {account:"Irfan Alam",platform:"LinkedIn",avgLikes:"100",avgPlays:"—",notes:"DTC health/wellness ops",warn:false},
    {account:"FrontrowMD",platform:"LinkedIn",avgLikes:"27",avgPlays:"—",notes:"10-15x below peers — needs attention",warn:true},
  ],
  rules: [
    {section:"Hook Rules",icon:"🎣",items:["One sentence to stop scrolling","Question answered in the middle or end — never give it away immediately","Emphasis hook: THIS is the reason xyz","Must include wellness marketers or your wellness shoppers","Include abbreviated text hook on screen"]},
    {section:"Script Rules",icon:"📝",items:["30 seconds total — strict","Do not give away the resolution immediately","Stay focused on one topic only","Viewer must feel rewarded — would they forward this to their boss?","Do not be salesy about FrontrowMD until the very end","Every sentence connects logically (A then B then C)","Use at least one tool: research, stories, demos, testimonials, or competitor footage"]},
    {section:"Caption Rules",icon:"📸",items:["Keep it short — do not give away the answer","Frame as: here is what you will learn, but you have to watch","Can reuse the video hook as the caption hook"]},
    {section:"Video Visuals",icon:"🎬",items:["Authentic face/human-first — never stock photos","Keep ample space above head for icons and overlays","Cuts every few seconds","Motion in hook increases stop rate","Data: use graphs not raw numbers, show source on screen","At FrontrowMD pitch: show Clinicians Choice badge","Dress to match audience: fitness, workout, or work-from-home attire"]},
    {section:"Static Ad Rules",icon:"🖼️",items:["Clinicians Choice badge: large, at top or middle — NEVER bottom","No light font on light BG, no dark font on dark BG","Stick to brand colors: navy, steel blue, sky blue","Headline: large font, can be multi-line","Body copy: max 2 lines stacked","Text-light — 2 to 3 second decision window","ClinicianAI = search bar + blue button — NEVER full product UI"]},
    {section:"Language Rules",icon:"🚫",items:["NEVER say recommend (as in doctor recommend)","NEVER say doctor store","NEVER say medical advice","Use clinician not doctor","Clinicians submit reviews — NOT write reviews"]},
  ],
  ideas: [
    {id:1,title:"Clinicians are not marketers — and that is the point",hook:"Why FrontrowMD captures clinician feedback that is unbiased and unpaid for",why:"Audience misconception: people think we pay clinicians to market for us. This clears it up and becomes a trust-builder.",pillar:"Clinician Authority",platform:"LinkedIn",status:"approved",votes:5,submittedBy:"Irfan",comments:["This addresses the objection head on","Could pair with a real clinician testimonial — very powerful"]},
    {id:2,title:"What ChatGPT gets wrong about your ingredients",hook:"We ran the same 10 questions through ChatGPT and ClinicianAI. The differences were alarming.",why:"Direct comparison content always performs. Shows the gap without us just saying it.",pillar:"Trust Gap",platform:"TikTok",status:"new",votes:3,submittedBy:"Aurea",comments:["Good for TikTok, fast cuts between the two answers"]},
    {id:3,title:"The 90% trust rate explained",hook:"9 out of 10 shoppers upvoted ClinicianAI answers. Here is what that actually means.",why:"We have this stat but have not turned it into a dedicated piece of content yet.",pillar:"ClinicianAI Demo",platform:"Instagram",status:"new",votes:2,submittedBy:"Aurea",comments:[]},
  ],
  adComps: [
    {name:"Bazaarvoice",domain:"bazaarvoice.com",category:"User-Generated Content / Reviews"},
    {name:"Yotpo",domain:"yotpo.com",category:"eCommerce Marketing"},
    {name:"Okendo",domain:"okendo.io",category:"Customer Reviews & Loyalty"},
    {name:"Stamped.io",domain:"stamped.io",category:"Reviews & Loyalty for DTC"},
  ],
  brandContext: "FrontrowMD is a B2B SaaS platform for DTC health and wellness brands. It gives DTC health brands access to a network of 1,700+ vetted, uncompensated clinicians who organically share brand products on their personalized patient discount pages and write honest reviews. THREE PRODUCTS: 1. Clinicians Choice Badge 2. Clinician Reviews 3. ClinicianAI. KEY PROOF POINTS: 400+ brands, 1700+ clinicians, clinicians are NEVER compensated, Rootine: 2x CVR boost, YORO: 3x CVR, Profi: 74% CVR. TARGET: DTC health brand founders, CMOs, ecommerce directors. FORBIDDEN: Never say clinicians recommend.",
};


// AI proxy for Content Studio
async function proxyAnthropicAI(body, env) {
  const apiKey = env.ANTHROPIC_API_KEY;
  if (!apiKey) return { error: true, message: 'ANTHROPIC_API_KEY not configured in Cloudflare secrets' };
  for (let attempt = 0; attempt < 4; attempt++) {
    try {
      const r = await fetch('https://api.anthropic.com/v1/messages', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'x-api-key': apiKey, 'anthropic-version': '2023-06-01' },
        body: JSON.stringify(body),
      });
      if (r.status === 429 || r.status === 529) {
        const wait = Math.min(2000 * Math.pow(2, attempt), 8000);
        console.log(`Anthropic ${r.status} on attempt ${attempt+1}, retrying in ${wait}ms...`);
        await sleep(wait);
        continue;
      }
      const data = await r.json();
      if (!r.ok) return { error: true, message: 'Anthropic API ' + r.status + ': ' + (data.error?.message || JSON.stringify(data)) };
      return data;
    } catch(e) {
      if (attempt === 3) return { error: true, message: 'Proxy fetch failed: ' + e.message };
      await sleep(2000 * (attempt + 1));
    }
  }
  return { error: true, message: 'Anthropic API overloaded after 4 retries. Try again in a few minutes.' };
}

// ---------------------------------------------------------------------------
// Dashboard chat (POST /api/chat) — the "Ask the data" bubble on every signed-in
// page except Growth (2026-11-27, Alex). A Claude tool-use loop whose tools are
// READ-ONLY wrappers over figures the dashboards already compute (the sign book,
// the Brand Dashboard's Qualified Demos, the cron-warmed ad tables, the BD
// Tracker summary, the Clinician Funnel card, the Pilot Dashboard), so an answer
// ties out to the page. Raw HTTP, not the SDK: this worker is shipped unbundled
// (wrangler no_bundle), so it cannot import @anthropic-ai/sdk.
//   Sonnet answers by default; "why / analyze / recommend / plan" questions (or
//   the panel's Deep analysis toggle) go to Opus.
//   Streams Server-Sent Events to the page: status, text, done, error.
//   30 questions per person per Eastern day (KV counter, approximate).
//   Every question is logged to KV for 90 days (chat_log_*) with its thumbs.
// ---------------------------------------------------------------------------
const CHAT_MODELS = { quick: 'claude-sonnet-5-5', deep: 'claude-opus-5-5' };
const CHAT_EFFORT = { quick: 'low', deep: 'high' };
const CHAT_MAX_TOKENS = { quick: 16000, deep: 32000 };
const CHAT_API_VERSION = '2026-10-21';
// Refusal fallback, server side, on by default (routes by refusal category).
const CHAT_BETAS = 'server-side-fallback-2026-07-01';
const CHAT_DAILY_LIMIT = 30;
const CHAT_MAX_ROUNDS = 8;               // model calls per question (tool rounds)
const CHAT_TOOL_RESULT_MAX = 40000;      // characters of JSON per tool result
const CHAT_HISTORY_MAX = 600000;         // characters of history the page may send back
const CHAT_LOG_TTL = 90 * 86400;

const CHAT_DEEP_RE = /\b(why|analy[sz]\w*|recommend\w*|suggest\w*|advi[cs]e|plan|planning|strateg\w*|should (we|i)|what should|budget\w*|reallocat\w*|optimi[sz]\w*|forecast\w*|project(ed|ion)?s?|improve\w*|insight\w*|explain\w*|diagnos\w*|root cause|trade-?offs?|next month|next quarter)\b/i;
function chatTier(question, deep) {
  if (deep === true) return 'deep';
  return CHAT_DEEP_RE.test(String(question || '')) ? 'deep' : 'quick';
}

const CHAT_SYSTEM = `You answer questions about Frontrow's internal growth dashboards for the team that runs them. Frontrow sells brands a Clinician Certified badge (brands sign up, many start as paid pilots) and recruits clinicians. Every answer must rest on the read-only tools you have; they return the same figures the dashboards show.

## Rules
- Never invent, estimate or recall a number. Every figure you state must come from a tool result in this conversation. If no tool can answer, say so plainly and point to the dashboard page that has it.
- Call tools before answering any question about figures. Call several in parallel when they are independent (for example two date ranges).
- All dates are US Eastern time. Each question begins with a context line giving today's date and the page and date filter the person is looking at. When the question does not name a period, use that page's date filter. For your date math only (never write it out): this week = Monday through today, last week = the previous Monday to Sunday. Mark a period that runs to today as partial in the Source line.
- Label anything that is not a measured figure as inference or a judgment call ("likely", "my read"). The "why" behind ad performance is always inference: the ad data has names, spend, clicks, impressions, conversions, CPQD and fatigue flags, but no ad copy, headlines or images.
- Answers show in a narrow chat panel. Be direct and short: the first sentence is the answer. Never restate the question. Never open with, or write anywhere in prose, what the dates are or what "this week" / "last week" / "this month" means (wrong: "This week is Monday 2026-11-23 to today."); the dates appear only in the Source line. Do not repeat a table's numbers in bullets beneath it. Quick questions: under about 100 words. Analysis and recommendations can run longer but stay structured (short headings or bullets).
- Tables: use one when comparing periods, channels or items. At most 4 columns. Short row labels ("This week", "Last week", "Meta") and short headers ("MRR", not "Current MRR (Active)"). Put dates in the Source line, not in cells. Dollars as whole dollars with no cents ($15,523); $1.2M style only from $1M up.
- Recommendations are options for the team to weigh, not orders. Any budget recommendation must state the attribution caveats below.
- End every answer that uses data with one line that starts with "Source:" naming the dashboard figure(s), the dates used, and "partial" where a period runs to today. Name figures the way the dashboards do (for example "BD Tracker Signed Brands", "Brand Dashboard Qualified Demos", "Ad tables, Month to Date"), never tool names.
- After the Source line, add one final line that starts with "Follow-ups:" and gives 2 or 3 short follow-up questions the person might ask next, separated by " | " (for example "Follow-ups: Which brands churned? | Same for last month"). Each under 8 words, answerable with your tools. Nothing after it.
- If a tool returns an error, a "not cached" note, a warning or a stale flag, say so in the answer instead of guessing.

## Definitions (the dashboards' own)
- Signed Brands: the BD Tracker's count of brands that signed in a date range, as they stand today = Active Brands (live Recurly subscription) + Pilot Brands (pilot fee paid). A brand that signed and has since churned drops out. "MRR" for a signed cohort is the Current MRR (Recurly) of its Active Brands, as on the Revenue Outcome card; ACV = MRR / Active Brands; ARR = MRR x 12.
- Regular Demos (the Brand Dashboard's Key Metrics headline and monthly goal): demos booked in the range, by the booking contact's create date, including webinar registrants, from brands that are not pre-launch. When someone says "demos" without saying held or qualified, they mean Regular Demos. Pre-Launch Demos are the same count for pre-launch brands.
- Qualified Demos (Brand Dashboard "Qualified Regular Demos"), only when asked for qualified or held demos: demos held in the range (deals whose brand status is paying, signed or blank, pre-launch brands excluded) plus every deal that entered Webinar Happened in the range (webinars have no brand-status or pre-launch filter). A demo counts on its rescheduled date if it has one, else its booked date.
- Qualification rate (Brand Dashboard): Qualified Demos / (Qualified Demos + disqualified demos) x 100. Disqualified demos are held demos whose outcome was recorded as disqualified (too early, too small, not a fit); demos not yet evaluated and no-shows are not in it. It is not Qualified Demos / Regular Demos.
- BD Tracker Active Brands / Current MRR / ARR: today's totals from Recurly (or the app's own count when Recurly could not be read).
- Ad tables: spend, impressions, clicks, platform conversions ("demos" here are the platform's own conversion counts), and UTM-attributed outcomes. At CHANNEL level, qualified = held demos matched by UTM (pre-launch not excluded, so it differs from the Brand Dashboard's Qualified Demos) and CPQD = spend / those. At campaign, ad set and creative level, qualified = UTM-matched demos whose outcome is recorded as Qualified (the page's Qual column), so rows do not add up to the channel figure, and spendPerQualified is spend / that row figure (not a dashboard number; say so if you use it). Most ad sets outside LinkedIn have no qualified figure. CPD = spend / platform conversions. Total ad spend excludes the Clinician channel (clinician recruiting), as the dashboards do.
- Churned brands: a brand is churned when its Churn Status is exactly "Churned" (Paused is reported apart; there is no "(inferred)" status, the HubSpot deal stage comes first; never-paid brands are not churns), dated by the Billing tab's Churn Month column (the last month invoiced). "Churned since September" means churn month September or later (from_month), not brands first invoiced since September (that is the First Month filter). Use churn_waterfall for churn questions. Billing / retention view (BD Tracker Billing tab): Retention = share of each first-invoice cohort still active by month (Never Implemented brands excluded, as on the page). Invoiced amounts are net of credits, complete months only. This is a billing view and differs from Signed Brands, which counts signings.
- Clinician figures come from the Clinician Funnel card for a range (cohort on each deal's create date).

## Known data caveats (state the relevant ones)
- Attribution is UTM-only: a demo counts toward a channel only if its contact carries UTMs. In September 2026 about 19% of demos had no UTMs at all, so channel-level qualified counts and CPQD understate every channel.
- ChatGPT ad conversions are entered by hand per campaign; Reddit and ChatGPT ad data stopped flowing from Windsor on 2026-11-12, so recent spend for those two may read zero.
- About $734 of "Official Test" campaign spend is counted in Clinician spend.
- Ad tables are cached: Month to Date and Year to Date refresh every 20 minutes; other windows exist only if someone opened them on the Ad Analyzer in the last day.`;

const CHAT_TOOLS = [
  { name: 'signed_brands',
    description: 'BD Tracker Signed Brands for one or more date ranges (Eastern, inclusive): active, pilots, signed (= active + pilots), churned (signed in range, since ended), and the Active Brands\' Current MRR. Set list true to also get the brand names in each group (active with MRR, pilots, churned) with their signing day. Use one call with several ranges to compare periods. Cheap.',
    input_schema: { type: 'object', additionalProperties: false, required: ['ranges'], properties: {
      ranges: { type: 'array', minItems: 1, maxItems: 12, items: { type: 'object', additionalProperties: false, required: ['from', 'to'], properties: {
        from: { type: 'string', description: 'YYYY-MM-DD' }, to: { type: 'string', description: 'YYYY-MM-DD' }, label: { type: 'string' } } } },
      list: { type: 'boolean', description: 'Include brand names per group. Default false.' } } } },
  { name: 'demo_counts',
    description: 'Brand Dashboard demo counts for a date range (Eastern, inclusive; at most 186 days): Regular Demos (booked, not pre-launch; the default "demos"), Pre-Launch Demos, paid-UTM Regular Demos, Qualified Demos (held, excluding pre-launch, plus Webinars Happened), disqualified demos, qualification rate, held demos excluding pre-launch, webinars happened, all demos held, no-shows. Ranges over a month are counted month by month. A few seconds per month.',
    input_schema: { type: 'object', additionalProperties: false, required: ['from', 'to'], properties: {
      from: { type: 'string', description: 'YYYY-MM-DD' }, to: { type: 'string', description: 'YYYY-MM-DD' } } } },
  { name: 'ad_performance',
    description: 'Ad tables (the Ad Analyzer\'s cached data) for a window. level "channel" gives per-channel totals; "campaign", "adset" or "creative" give rows for one channel (or all channels), sorted and limited. Fields include spend, impressions, clicks, ctr, platform conversions (demos), cpd, qualified (channel: UTM-matched held demos; rows: UTM-matched demos with outcome Qualified), cpqd (channel only), spendPerQualified (rows), closed won, status, dates, fatigue flags (creatives). Windows mtd and ytd are always cached; 7d and lastMonth only if recently opened.',
    input_schema: { type: 'object', additionalProperties: false, required: ['window', 'level'], properties: {
      window: { type: 'string', enum: ['mtd', 'ytd', '7d', 'lastMonth'] },
      level: { type: 'string', enum: ['channel', 'campaign', 'adset', 'creative'] },
      channel: { type: 'string', enum: ['all', 'meta', 'google', 'linkedin', 'tiktok', 'clinician', 'reddit', 'chatgpt'], description: 'Default all (brand channels; clinician only when named).' },
      sort_by: { type: 'string', enum: ['spend', 'demos', 'qualified', 'cpqd', 'cpd', 'ctr', 'impressions', 'clicks'], description: 'Default spend. cpqd (spendPerQualified on rows) and cpd sort cheapest first and skip rows without qualified demos / conversions.' },
      limit: { type: 'integer', minimum: 1, maximum: 50, description: 'Rows to return, default 15.' } } } },
  { name: 'monthly_ad_spend',
    description: 'Ad spend by calendar month since January 2026, total and by channel (meta, linkedin, tiktok, google). Meta here includes Clinician campaigns; Reddit and ChatGPT are not included. Runs to yesterday.',
    input_schema: { type: 'object', additionalProperties: false, properties: {} } },
  { name: 'bd_tracker_summary',
    description: 'BD Tracker headline as of today: Active Brands, Current MRR, ARR, ACV, billing / trial / starting / paused counts, and pilot counts. Point in time only (use signed_brands for a date range). Several seconds.',
    input_schema: { type: 'object', additionalProperties: false, properties: {} } },
  { name: 'clinician_funnel',
    description: 'Clinician Funnel card for a date range (Eastern, inclusive; cohort on deal create date): top-of-funnel, nine funnel stages overall and for MD/DO vs non-MD/DO, flow comparison, clinician ad spend, composition and virtual no-shows. Tens of seconds.',
    input_schema: { type: 'object', additionalProperties: false, required: ['from', 'to'], properties: {
      from: { type: 'string', description: 'YYYY-MM-DD' }, to: { type: 'string', description: 'YYYY-MM-DD' } } } },
  { name: 'churn_waterfall',
    description: 'BD Tracker Billing tab (churn waterfall), from its cached copy. view "summary": brands, active, churned, paused, pilot brands, and per month invoiced $, brands invoiced, brands churned / paused (Churn Status "Churned" / "Paused", by the record\u2019s Churn Month), plus this month so far. view "churned_brands": the brands with Churn Status Churned or Paused whose Churn Month falls in a month range, with churn type, months until churn and last invoiced month. view "retention": the Retention Waterfall, share of each first-invoice cohort still active by month (Never Implemented excluded, as on the page). Months are YYYY-MM, complete months only.',
    input_schema: { type: 'object', additionalProperties: false, required: ['view'], properties: {
      view: { type: 'string', enum: ['summary', 'churned_brands', 'retention'] },
      from_month: { type: 'string', description: 'YYYY-MM. Summary / churned_brands: default 12 months back. Retention: first cohort, default all.' },
      to_month: { type: 'string', description: 'YYYY-MM, default the last complete month.' },
      pilots: { type: 'string', enum: ['incl', 'excl'], description: 'Unconverted pilots, default incl (as on the page).' },
      first_month_from: { type: 'string', description: 'YYYY-MM. The page\u2019s First Month filter: keep only brands first invoiced from this month. Use it only when asked about brands that STARTED in a period; "churned since X" uses from_month instead.' },
      first_month_to: { type: 'string', description: 'YYYY-MM, end of the First Month filter.' } } } },
  { name: 'pilot_summary',
    description: 'Pilot Dashboard, all time: pilot deals by status and stage, outreach, and won pilots (count, MRR, ARR). A few seconds.',
    input_schema: { type: 'object', additionalProperties: false, properties: {} } },
];

const _chatDay = v => (/^\d{4}-\d{2}-\d{2}$/.test(String(v || '')) && !isNaN(Date.parse(v + 'T00:00:00Z'))) ? String(v) : null;
function chatDays(from, to) { return Math.round((Date.parse(to + 'T00:00:00Z') - Date.parse(from + 'T00:00:00Z')) / 86400000) + 1; }
// Calendar-month pieces of [from, to].
function chatMonthChunks(from, to) {
  const out = []; let f = from;
  while (f <= to) {
    const [y, m] = f.split('-').map(Number);
    const end = fmt(new Date(Date.UTC(y, m, 0)));
    const t = end < to ? end : to;
    out.push({ from: f, to: t });
    f = fmt(new Date(Date.UTC(y, m, 1)));
  }
  return out;
}

const CHAT_WIN_LABEL = { '7d': 'Last 7 Days', mtd: 'Month to Date', lastMonth: 'Last Month', ytd: 'Year to Date', custom: 'Custom range' };
// The page's date filter as dates, or null when the page has none.
function chatResolveWindow(ctx) {
  const w = ctx && ctx.window;
  if (w === 'custom') {
    const f = _chatDay(ctx.from), t = _chatDay(ctx.to);
    const lab = String(ctx.windowLabel || '').replace(/[\r\n\[\]]/g, ' ').slice(0, 40) || 'Custom range';
    if (f && t) return f <= t ? { from: f, to: t, label: lab } : null;
    // Open-ended (the BD Tracker allows "signed on or before"): never invent the missing end.
    if (t) return { from: null, to: t, label: lab + ', on or before' };
    if (f) return { from: f, to: fmt(todayET()), label: lab };
    return null;
  }
  if (!CHAT_WIN_LABEL[w]) return null;
  try { const c = computeWindows(w).current; return { from: c.from, to: c.to, label: CHAT_WIN_LABEL[w] }; } catch (_) { return null; }
}
function chatContextLine(ctx) {
  const today = todayET();
  const dow = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'][today.getUTCDay()];
  const page = String((ctx && ctx.pageLabel) || 'Dashboard').replace(/[\r\n\[\]]/g, ' ').slice(0, 80);
  const win = chatResolveWindow(ctx);
  return '[Context: today is ' + dow + ' ' + fmt(today) + ' (Eastern). Page: ' + page + '. Date filter: '
    + (win ? win.label + ' (' + (win.from ? win.from + ' to ' + win.to : 'up to ' + win.to) + ')' : 'none') + '.'
    + ' Answer directly: do not restate these dates or say what this week / last week means; dates go only in the Source line.]';
}

function chatTrim(o) {
  const s = JSON.stringify(o);
  if (s.length <= CHAT_TOOL_RESULT_MAX) return s;
  return s.slice(0, CHAT_TOOL_RESULT_MAX) + ' …[truncated: result too large; ask for fewer rows or a narrower range]';
}
const _r2 = v => (typeof v === 'number' && isFinite(v)) ? Math.round(v * 100) / 100 : v;

// ── tools ──────────────────────────────────────────────────────────────────
async function chatToolSignedBrands(env, input) {
  const ranges = Array.isArray(input && input.ranges) ? input.ranges.slice(0, 12) : [];
  if (!ranges.length) return { error: 'Give at least one range.' };
  const bad = ranges.find(r => !_chatDay(r.from) || !_chatDay(r.to) || r.from > r.to);
  if (bad) return { error: 'Each range needs from <= to as YYYY-MM-DD.' };
  const book = await fetchSignBook(env, false);
  const LIST_MAX = 150;
  const cap = a => a.length > LIST_MAX ? a.slice(0, LIST_MAX).concat([{ name: '\u2026and ' + (a.length - LIST_MAX) + ' more' }]) : a;
  return { ranges: ranges.map(r => {
      const o = Object.assign({ label: r.label || null, from: r.from, to: r.to }, signBookCount(book.rows, r.from, r.to));
      if (input.list === true) { const l = signBookList(book.rows, r.from, r.to); o.brands = { active: cap(l.active), pilots: cap(l.pilots), churned: cap(l.churned) };
        if (book.rows.length && !book.rows.some(x => x.n)) o.brands.note = 'Brand names are not in this cached copy yet; they appear after the next refresh.'; }
      return o; }),
    asOf: book.asOf, recurlyRead: !!book.recurly, cached: !!book.cached, stale: book.stale || null, warn: book.warn || null };
}

async function chatToolDemoCounts(env, input) {
  const from = _chatDay(input && input.from), to = _chatDay(input && input.to);
  if (!from || !to || from > to) return { error: 'Give from <= to as YYYY-MM-DD.' };
  if (chatDays(from, to) > 186) return { error: 'Range too long: at most 186 days. Ask for a shorter range or split it.' };
  const token = env.HUBSPOT_TOKEN;
  if (!token) return { error: 'HubSpot is not configured.' };
  const chunks = chatMonthChunks(from, to);
  const one = async (c) => {
    const [deals, wb, sch] = await Promise.all([fetchPipelineDeals(token, c.from, c.to), fetchWebinarHeldCount(token, c.from, c.to).catch(() => null),
      fetchScheduledContacts(token, c.from, c.to).catch(() => null)]);
    // Regular Demos: the Key Metrics count (processScheduledContacts' regularTotal).
    const sc = sch ? processScheduledContacts(sch) : null;
    const pl = processPipelineDeals(filterActiveBrands(deals || []), toMsUTC(c.from), toMsUTC(c.to, true), toMsET(c.from), toMsET(c.to, true), new Set());
    const pd = { pipeline: pl }; applyWebinarHeld(pd, wb);
    return { from: c.from, to: c.to, regularDemos: sc ? sc.regularTotal : null, preLaunchDemos: sc ? sc.preTotal : null, regularPaidDemos: sc ? sc.regularPaid : null,
      regularCountFailed: !sc, qualifiedDemos: pl.qualifiedRawCount || 0, disqualifiedDemos: pl.disqualifiedRawCount || 0, heldExclPrelaunch: pl.qualifiedDemoOnlyCount || 0,
      webinarsHappened: wb, allDemosHeld: (pl.demoGivenOrigCount || 0) + (pl.demoGivenReschedCount || 0), noShows: pl.noShowCount || 0,
      // qualificationRate is already a percentage (applyWebinarHeld: ... * 100).
      qualificationRatePct: (typeof pl.qualificationRate === 'number' && isFinite(pl.qualificationRate)) ? Math.round(pl.qualificationRate * 10) / 10 : null, webinarCountFailed: wb == null };
  };
  const parts = [];
  for (let i = 0; i < chunks.length; i += 3) parts.push(...await Promise.all(chunks.slice(i, i + 3).map(one)));
  const sum = k => parts.reduce((a, p) => a + (p[k] || 0), 0);
  const total = { from, to, regularDemos: sum('regularDemos'), preLaunchDemos: sum('preLaunchDemos'), regularPaidDemos: sum('regularPaidDemos'), qualifiedDemos: sum('qualifiedDemos'), disqualifiedDemos: sum('disqualifiedDemos'), heldExclPrelaunch: sum('heldExclPrelaunch'), webinarsHappened: sum('webinarsHappened'),
    allDemosHeld: sum('allDemosHeld'), noShows: sum('noShows') };
  // The rate over the whole range, on the dashboard's definition (one month: the month's own).
  { const den = total.qualifiedDemos + total.disqualifiedDemos; total.qualificationRatePct = parts.length === 1 ? parts[0].qualificationRatePct : (den > 0 ? Math.round(total.qualifiedDemos / den * 1000) / 10 : null); }
  const warn = [parts.some(p => p.regularCountFailed) ? 'The booked-demo count failed for at least one month, so Regular Demos may be short.' : '',
    parts.some(p => p.webinarCountFailed) ? 'The Webinars Happened count failed for at least one month, so Qualified Demos may be short.' : ''].filter(Boolean).join(' ') || null;
  return { total, byMonth: parts.length > 1 ? parts : undefined, warn };
}

const CHAT_AD_ROW_FIELDS = ['name', 'campaign', 'campaignName', 'adsetName', 'status', 'spend', 'impressions', 'clicks', 'ctr', 'demos', 'cpd', 'qualified', 'cpqd',
  'noShow', 'pendingEval', 'closedWon', 'closedWonMRR', 'frequency', 'firstDate', 'lastDate', 'activeDays', 'createdDate', 'optTarget', 'fatigued', 'fatigueDecline', 'inquiries', 'cpi'];
function chatAdRow(r, ch) {
  const o = { channel: ch };
  CHAT_AD_ROW_FIELDS.forEach(k => { if (r[k] != null && r[k] !== '') o[k] = _r2(r[k]); });
  // Rows carry the outcome-Qualified count, not the channel's held demos, so
  // the derived cost is named apart from the dashboards' CPQD.
  delete o.cpqd;
  if (r.qualified > 0 && r.spend != null) o.spendPerQualified = _r2(r.spend / r.qualified);
  return o;
}
async function chatToolAdPerformance(env, input) {
  const win = ['mtd', 'ytd', '7d', 'lastMonth'].includes(input && input.window) ? input.window : null;
  const level = ['channel', 'campaign', 'adset', 'creative'].includes(input && input.level) ? input.level : null;
  if (!win || !level) return { error: 'window must be mtd, ytd, 7d or lastMonth; level must be channel, campaign, adset or creative.' };
  const channel = (input && input.channel) || 'all';
  if (channel !== 'all' && !DASH_CHANNELS.includes(channel)) return { error: 'Unknown channel ' + channel };
  let hit = null;
  try { kvOp(); hit = await env.CONTENT_STORE.get(azCacheKey(win, null, null, null, null), 'json'); } catch (_) { hit = null; }
  if (!hit || !hit.data || !hit.data.channels) return { notCached: true, note: 'The ad tables for ' + CHAT_WIN_LABEL[win] + ' are not cached right now. Month to Date and Year to Date refresh every 20 minutes; other windows only after someone opens them on the Ad Analyzer.' };
  const d = hit.data, chs = d.channels;
  const ageMin = Math.round((Date.now() - hit.t) / 60000);
  const base = { window: CHAT_WIN_LABEL[win], period: d.period || null, dataAgeMinutes: ageMin, stale: !!d._stale || ageMin > 90 };
  const brandChs = Object.keys(chs).filter(c => !(chs[c] && chs[c].kpiExcluded));
  const pick = channel === 'all' ? brandChs : [channel];
  if (level === 'channel') {
    const rows = Object.keys(chs).map(c => { const x = chs[c] || {};
      return { channel: c, label: x.label, spend: _r2(x.spend || 0), impressions: x.impressions || 0, clicks: x.clicks || 0, ctr: _r2(x.ctr), demos: x.demos || 0, cpd: _r2(x.cpd),
        qualified: x.qualified || 0, cpqd: _r2(x.cpqd), noShow: x.noShow || 0, closedWon: x.closedWon || 0, closedWonMRR: _r2(x.closedWonMRR || 0),
        budget: x.budget != null ? _r2(x.budget) : null, priorSpend: _r2(x.priorSpend), priorDemos: x.priorDemos,
        excludedFromTotals: !!x.kpiExcluded }; });
    const tot = rows.filter(r => !r.excludedFromTotals).reduce((a, r) => { a.spend += r.spend; a.demos += r.demos; a.qualified += r.qualified; a.clicks += r.clicks; a.impressions += r.impressions; a.closedWon += r.closedWon; return a; },
      { spend: 0, demos: 0, qualified: 0, clicks: 0, impressions: 0, closedWon: 0 });
    tot.spend = _r2(tot.spend); tot.cpqd = tot.qualified ? _r2(tot.spend / tot.qualified) : null; tot.cpd = tot.demos ? _r2(tot.spend / tot.demos) : null;
    return Object.assign(base, { brandTotals: tot, channels: rows, utmMatchRatePct: d.matchRate ? d.matchRate.pct : null });
  }
  const key = level === 'campaign' ? 'campaigns' : level === 'adset' ? 'audiences' : 'creatives';
  let rows = [];
  pick.forEach(c => { ((chs[c] || {})[key] || []).forEach(r => rows.push(chatAdRow(r, c))); });
  const sortBy = input.sort_by === 'cpqd' ? 'spendPerQualified' : (input.sort_by || 'spend');
  const asc = sortBy === 'spendPerQualified' || sortBy === 'cpd';
  if (asc) rows = rows.filter(r => r[sortBy] != null && r[sortBy] > 0);
  rows.sort((a, b) => asc ? (a[sortBy] - b[sortBy]) : ((b[sortBy] || 0) - (a[sortBy] || 0)));
  const limit = Math.max(1, Math.min(50, parseInt(input.limit, 10) || 15));
  const out = Object.assign(base, { level, channels: pick, sortBy, rowCount: rows.length, rows: rows.slice(0, limit) });
  if (level === 'creative') {
    const holes = azCreativeHoles(d).filter(c => pick.includes(c));
    if (holes.length) out.creativeGap = { channels: holes, note: 'These channels spent in this window but the cached creative list is empty: the creative fetch fell short on that run, so this is NOT evidence that no ads ran. Say so, and suggest opening the Ad Analyzer on this window to rebuild it.' };
  }
  return out;
}

async function chatToolMonthlyAdSpend(env) {
  const r = await kvCachedFetch(env, `monthly_adspend_${fmt(yesterdayET())}_v1`, 43200, async () => {
    const x = await fetchMonthlyAdSpend(env.WINDSOR_API_KEY);
    if (!x || !x.byMonth || !Object.keys(x.byMonth).length) throw new Error('monthlyAdSpend empty — not caching');
    return x;
  }, null);
  if (!r || !r.byMonth) return { error: 'Monthly ad spend could not be read just now.' };
  const byMonth = {}; Object.keys(r.byMonth).sort().forEach(m => { byMonth[m] = _r2(r.byMonth[m]); });
  const byChannelMonth = {}; Object.keys(r.byChannelMonth || {}).sort().forEach(m => { const o = {}; Object.keys(r.byChannelMonth[m]).forEach(c => { o[c] = _r2(r.byChannelMonth[m][c]); }); byChannelMonth[m] = o; });
  return { through: fmt(yesterdayET()), byMonth, byChannelMonth, note: 'Meta includes Clinician campaigns; Reddit and ChatGPT are not included.' };
}

async function chatToolBdSummary(env) {
  const key = 'chat_bdsum_v1';
  try { kvOp(); const hit = await env.CONTENT_STORE.get(key, 'json'); if (hit && hit.t && Date.now() - hit.t < 600000) return Object.assign(hit.data, { cachedMinutesAgo: Math.round((Date.now() - hit.t) / 60000) }); } catch (_) { /* miss */ }
  const app = await fetchBdApp(env, { lite: true });
  if (!app || !app.brands || !app.brands.length) return { error: 'The BD Tracker\'s brand list could not be read just now.' };
  const rc = _baSummaryRc(app.brands, app.meta), s = _baSummary(app.brands), ps = app.pilotStats || {};
  const out = rc
    ? { source: 'Recurly', activeBrands: rc.total, billing: rc.billing, trial: rc.trial, starting: rc.starting, paused: rc.paused, canceling: rc.canceling,
        currentMrr: rc.mrr, billedMrr: rc.billedMrr, idlePriceMrr: rc.idlePrice, arr: _r2(rc.arr), acv: _r2(rc.acv), recurlyStale: !!rc.stale }
    : { source: 'app (Recurly could not be read)', activeBrands: s.total, starting: s.starting, paused: s.paused, currentMrr: s.mrr, arr: _r2(s.arr), acv: _r2(s.acv) };
  out.pilots = { counted: ps.n != null ? ps.n : null, depositPaid: ps.deposit_paid, collectingData: ps.collecting_data, live: ps.live, awaitingSubmit: ps.awaiting, error: ps.error ? String(ps.detail || 'unavailable') : undefined };
  out.asOf = new Date().toISOString(); out.today = fmt(todayET());
  try { kvOp(); await env.CONTENT_STORE.put(key, JSON.stringify({ t: Date.now(), data: out }), { expirationTtl: 3600 }); } catch (_) { /* best effort */ }
  return out;
}

async function chatToolClinicianFunnel(env, input) {
  const from = _chatDay(input && input.from), to = _chatDay(input && input.to);
  if (!from || !to || from > to) return { error: 'Give from <= to as YYYY-MM-DD.' };
  if (chatDays(from, to) > 400) return { error: 'Range too long: at most about 13 months.' };
  const r = await processClinicianFunnel(env, { from, to });
  if (r.status !== 200) return { error: (r.out && (r.out.detail || r.out.error)) || 'Clinician funnel failed' };
  const o = r.out;
  return { range: o.range, topFunnel: o.topFunnel, clinicianAdSpend: _r2(o.clnSpend), stageOrder: o.stageOrder, all: o.all, mdDo: o.mddo, nonMdDo: o.nonmddo,
    flowCompare: o.flowCompare, flowMeta: o.flowMeta, composition: o.composition, virtualNoShow: o.virtualNoShow, dealsFetched: o.meta && o.meta.dealsFetched };
}

async function chatToolPilotSummary(env) {
  const token = env.HUBSPOT_TOKEN;
  if (!token) return { error: 'HubSpot is not configured.' };
  const [deals, stageMeta] = await Promise.all([fetchPilotDeals(token), fetchDealStageMeta(token)]);
  const history = await fetchPilotStatusHistory(token, deals.map(r => r.id));
  const p = buildPilotDashboard(deals, stageMeta, history);
  const out = Object.assign({}, p); const n = Array.isArray(p.deals) ? p.deals.length : null; delete out.deals; out.dealCount = n;
  return out;
}

// Billing tab (churn waterfall) by the page's own rules (bd-dashboard.html
// _bdWfAugment, _bdWfChurned, _bdWfChurnMonth, _bdWfIsNI, _bdWfCohorts,
// _bdWfW2Section), over the cached payload only: a cold build is a 60-100s+
// Metabase run, so on a miss the chat says to open the Billing tab instead.
const _wfDiff = (a, b) => (+b.slice(0, 4) - +a.slice(0, 4)) * 12 + (+b.slice(5, 7) - +a.slice(5, 7));
const _wfAdd = (m, n) => { let y = +m.slice(0, 4), mo = +m.slice(5, 7) - 1 + n; y += Math.floor(mo / 12); mo = ((mo % 12) + 12) % 12; return y + '-' + String(mo + 1).padStart(2, '0'); };
const _wfChurned = b => !/^active/i.test(b.st || '');
const _wfChurnMonth = b => { if (!_wfChurned(b)) return ''; const m = b.li || b.fm; return (b.fm && m < b.fm) ? b.fm : m; };
const _wfIsNI = b => b.impl === false || (_wfChurned(b) && b.ty === 'Never Implemented');
const _wfPct = p => p == null ? null : Math.round(p * 1000) / 10;
// The chat's churn (Alex, 2026-11-27): a brand is churned when its Churn Status
// is exactly "Churned" (Paused counted apart). Since 2026-12-14 there is no
// "(inferred)" status: the HubSpot deal stage comes first (chatWfHsStage), and a
// never-paid brand (every invoice credited, x 'credited') is not a churn, as the
// page's cards leave it out. Dated by the Billing tab's own Churn Month column: the last
// month invoiced (never before the first). The record's CHURN_MONTH (hsCh) is
// returned for reference only. The Retention view keeps the page's W2 rules.
const _wfIsChurnedSt = b => b.x !== 'credited' && String(b.st || '').trim().toLowerCase() === 'churned';
const _wfIsPausedSt = b => /pause/i.test(b.st || '');
const _wfStMonth = b => { const m = b.li || b.fm || ''; return (b.fm && m < b.fm) ? b.fm : m; };
function chatWfAugment(d) {
  const months = d.months || [], last = months[months.length - 1];
  const brands = (d.brands || []).map(b => Object.assign({}, b, { st: String(b.st || '').replace(/\s*\(inferred\)\s*$/i, '') }));   // never "(inferred)" (2026-12-14)
  const cur = d.current;
  const curM = (cur && !cur.error && cur.byKey && cur.m && cur.m > last) ? cur.m : '';
  if (curM) {
    const have = new Set(brands.map(b => b.k));
    brands.forEach(b => { const c = cur.byKey[b.k]; b.cur = c ? c.v : null; });
    Object.keys(cur.byKey).forEach(k => {
      if (have.has(k)) return;
      const c = cur.byKey[k];
      const x = c.fg === curM ? 'new' : !c.fg ? 'credited' : 'other';
      const fm = x === 'new' ? curM : (c.fg || c.fa);
      brands.push({ k, n: c.n || ('Brand ' + k), src: 'Recurly', st: c.live || x === 'new' ? 'Active' : 'Churned',
        pil: c.pilot ? (c.plan ? 'Pilot (converted)' : 'Pilot (not converted)') : '', li: '', mi: 0, impl: null, ty: '', it: '', ss: '', fm,
        a: months.map(m => (x !== 'new' && m >= fm) ? 0 : null), cur: c.v, x });
    });
  }
  // Converted means converted AFTER the pilot (2026-12-10): the page's _bdWfPilConv
  // (bd-dashboard.html), keep them alike. A card "Pilot (converted)" with no recurring
  // amount (invoiced less one-offs and pilot fees, bill.com included) in or after the
  // month of its first pilot fee reads "Pilot (not converted)". Only ever downgrades.
  const ch = d.charges;
  if (ch && !ch.error && ch.byKey) brands.forEach(b => {
    if (!/converted/i.test(b.pil || '') || /not converted/i.test(b.pil)) return;
    const bm = ch.byKey[b.k]; if (!bm) return;
    const pm = Object.keys(bm).filter(m => bm[m][1] > 0).sort()[0]; if (!pm) return;
    const rec = (m, v) => { if (v == null || m < pm) return false; const x = bm[m] || [0, 0]; return (Number(v) || 0) - x[0] - x[1] > 0.005; };
    const conv = months.some((m, i) => rec(m, b.a && b.a[i])) || (!!curM && rec(curM, b.cur));
    if (!conv) b.pil = 'Pilot (not converted)';
  });
  return { months, last, curM, brands };
}
// The app's running pilots, as the Billing tab's Pilot card counts them (2026-12-10):
// brand id -> 'live' | 'wait' (deposit paid / collecting data), demo and test names out.
// From the app brand book (lite), cached 10 minutes; null when it cannot be read.
async function chatWfAppPilots(env) {
  const key = 'chat_wfpil_v1';
  try { kvOp(); const hit = await env.CONTENT_STORE.get(key, 'json'); if (hit && hit.t && Date.now() - hit.t < 600000 && hit.m) return hit.m; } catch (_) { /* miss */ }
  try {
    const app = await fetchBdApp(env, { lite: true });
    if (!app || !app.brands || !app.brands.length) return null;
    const m = {};
    app.brands.forEach(b => { const p = b.pilot;
      if (p && BDAPP_PILOT_CURRENT.includes(p.status) && !/(demo|test)/i.test(String(b.name || ''))) m[String(b.id)] = p.status === 'live' ? 'live' : 'wait'; });
    try { kvOp(); await env.CONTENT_STORE.put(key, JSON.stringify({ t: Date.now(), m }), { expirationTtl: 900 }); } catch (_) { /* fine */ }
    return m;
  } catch (e) { console.error('chat pilots: app book failed:', (e && e.message) || e); return null; }
}
// The Billing tab's status rule (Alex, 2026-12-14): the HubSpot deal stage FIRST (churn stage =
// Churned, Closed Won = Active), else the card's status without "(inferred)". Deal stages come
// from the cached sign book (rows id + s); it is never built here (too slow for a chat turn), so
// with no cached book the statuses stay the card's and the result says so. Returns
// {churned, active} = how many the stage changed, or null when the book was not cached.
async function chatWfHsStage(env, brands) {
  let book = null;
  for (const k of [SIGN_BOOK_KV, SIGN_BOOK_LAST]) {
    try { kvOp(); const h = await env.CONTENT_STORE.get(k, 'json'); if (h && h.data && Array.isArray(h.data.rows) && h.data.rows.some(r => r.id)) { book = h.data.rows; break; } } catch (_) { /* next */ }
  }
  if (!book) return null;
  const sg = {}; book.forEach(r => { if (r.id && r.s) sg[r.id] = r.s === 1 ? 'c' : r.s; });
  const n = { churned: 0, active: 0 };
  brands.forEach(b => { const g = sg[String(b.k)], st = g === 'c' ? 'Churned' : g === 'w' ? 'Active' : b.st;
    if (st === b.st) return;
    b.stCard = b.st; b.st = st; n[st === 'Churned' ? 'churned' : 'active']++; });
  return n;
}
async function chatToolChurnWaterfall(env, input) {
  let hit = null;
  for (const k of [BD_WF_KV, BD_WF_LAST]) {
    try { kvOp(); const h = await env.CONTENT_STORE.get(k, 'json'); if (h && h.data && Array.isArray(h.data.brands) && Array.isArray(h.data.months) && h.data.months.length) { hit = h; break; } } catch (_) { /* next */ }
  }
  if (!hit) return { notCached: true, note: 'The Billing tab’s data is not built right now. Open the BD Tracker Billing tab once (it takes a minute or two), then ask again.' };
  const d = hit.data, view = input && input.view;
  const { months, last, curM, brands } = chatWfAugment(d);
  const hsN = await chatWfHsStage(env, brands);
  const mo = v => (/^\d{4}-\d{2}$/.test(String(v || '')) ? String(v) : null);
  let list = brands;
  // Pilots as the page counts them: the app's running pilots (live + waiting to start);
  // the Metabase fee label only when the app book cannot be read.
  const appPil = await chatWfAppPilots(env);
  if (input.pilots === 'excl') list = list.filter(b => !/not converted/i.test(b.pil || '') && !(appPil && appPil[b.k]));
  // The page's First Month filter: brands FIRST INVOICED in a month range (both ends inclusive).
  const ff = mo(input.first_month_from), ft = mo(input.first_month_to);
  if (ff || ft) list = list.filter(b => b.fm && (!ff || b.fm >= ff) && (!ft || b.fm <= ft));
  const meta = { asOf: (d.meta && d.meta.asOf) || new Date(hit.t).toISOString(), stale: d.stale ? (d.stale.asOf || true) : undefined,
    hubspotStageRule: hsN == null ? 'HubSpot deal stages were not cached, so Churn Status is the card\u2019s (the Billing tab puts the HubSpot deal stage first)'
      : 'Churn Status follows the HubSpot deal stage first, as on the Billing tab (churn stage = Churned, Closed Won = Active; no such deal = the card\u2019s status, never \u201c(inferred)\u201d): ' + hsN.churned + ' changed to Churned, ' + hsN.active + ' to Active',
    lastCompleteMonth: last, pilots: input.pilots === 'excl' ? 'unconverted pilots excluded' : 'pilots included',
    firstMonthFilter: (ff || ft) ? { from: ff || null, to: ft || null, note: 'Only brands first invoiced in this range (the page\u2019s First Month filter), not brands that churned in it.' } : undefined };
  if (view === 'retention') {
    const now = last;
    const gl = list.filter(b => b.k && b.fm && !b.x && !_wfIsNI(b));
    let first = months[0]; gl.forEach(b => { if (b.fm < first) first = b.fm; });
    let from = mo(input.from_month) && mo(input.from_month) > first ? mo(input.from_month) : first;
    if (from > now) from = now;
    const byM = {}; gl.forEach(b => { if (b.fm >= from && b.fm <= now) (byM[b.fm] = byM[b.fm] || []).push(b); });
    const cohorts = [];
    for (let m = from; m <= now; m = _wfAdd(m, 1)) {
      const pool = byM[m] || [], cells = [];
      for (let k = 1; k <= _wfDiff(m, now) + 1; k++) {
        const alive = pool.filter(b => { const c = _wfChurnMonth(b); return !c || _wfDiff(b.fm, c) >= k - 1; }).length;
        const prev = k === 1 ? pool.length : cells[k - 2].alive;
        cells.push({ alive, prev, pct: pool.length ? alive / pool.length : null });
      }
      cohorts.push({ m, n: pool.length, cells });
    }
    const W = _wfDiff(from, now) + 1, blend = [];
    for (let k = 1; k <= W; k++) {
      let a = 0, n = 0, pv = 0, c = 0;
      cohorts.forEach(co => { if (co.cells.length >= k && co.n) { a += co.cells[k - 1].alive; pv += co.cells[k - 1].prev; n += co.n; c++; } });
      const pct = n ? a / n : null;
      blend.push((pct === null || n < 30 || c < 2) ? null : { retainedPct: _wfPct(pct), churnedThisMonthPct: _wfPct(pv ? (pv - a) / pv : null), brands: n, cohorts: c });
    }
    const toM = mo(input.to_month);
    return Object.assign(meta, { view: 'retention', rule: 'Share of each first-invoice cohort still active in month 1, 2, 3...; a churned brand counts through its last invoiced month. Never Implemented excluded (page default). Cohort month 1 is the first invoiced month.',
      cohorts: cohorts.filter(co => co.n && (!toM || co.m <= toM)).map(co => ({ cohort: co.m, brands: co.n, retainedPctByMonth: co.cells.map(c => _wfPct(c.pct)) })),
      allCohorts: blend, neverImplementedExcluded: list.filter(b => !b.x && b.fm && b.fm >= from && b.fm <= now && _wfIsNI(b)).length });
  }
  const toM = mo(input.to_month) && mo(input.to_month) <= last ? mo(input.to_month) : last;
  const fromM = mo(input.from_month) || _wfAdd(toM, -11);
  if (view === 'churned_brands') {
    const rows = list.filter(b => { if (!_wfIsChurnedSt(b) && !_wfIsPausedSt(b)) return false; const c = _wfStMonth(b); return c && c >= fromM && c <= toM; })
      .map(b => ({ name: b.n || b.k, churnMonth: _wfStMonth(b), status: b.st, churnType: b.ty || null, firstMonth: b.fm,
        recordChurnMonth: /^\d{4}-\d{2}/.test(String(b.hsCh || '')) ? String(b.hsCh).slice(0, 7) : null,
        monthsUntilChurn: b.fm ? _wfDiff(b.fm, _wfStMonth(b)) : null, totalInvoiced: Math.round((b.a || []).reduce((s, v) => s + (v || 0), 0) * 100) / 100, pilot: b.pil || null }))
      .sort((x, y) => x.churnMonth.localeCompare(y.churnMonth) || String(x.name).localeCompare(String(y.name)));
    const MAX = 150;
    return Object.assign(meta, { view: 'churned_brands', from: fromM, to: toM, rule: 'Churned = Churn Status exactly "Churned" (Paused listed apart; never-paid brands are not churns), dated by the Billing tab\u2019s Churn Month column (the last month invoiced). recordChurnMonth is the HubSpot / Metabase churn month, for reference.',
      count: rows.length, churned: rows.filter(r => !/pause/i.test(r.status)).length, paused: rows.filter(r => /pause/i.test(r.status)).length,
      brands: rows.length > MAX ? rows.slice(0, MAX).concat([{ name: '…and ' + (rows.length - MAX) + ' more' }]) : rows });
  }
  // summary (the tiles + the table's month totals)
  let active = 0, ch = 0, pa = 0, inf = 0, pil = 0, stale = 0;
  list.forEach(b => {
    if (!_wfChurned(b)) { active++; if (!b.x && (!b.li || _wfDiff(b.li, last) >= 2)) stale++; }
    else if (_wfIsChurnedSt(b)) ch++;
    else if (_wfIsPausedSt(b)) pa++;
    else inf++;
    if (appPil ? appPil[b.k] : (b.pil && !/no pilot/i.test(b.pil))) pil++;
  });
  const pilLive = appPil ? list.filter(b => appPil[b.k] === 'live').length : null;
  const byMonth = months.map((m, i) => {
    if (m < fromM || m > toM) return null;
    let inv = 0, n = 0, chN = 0, paN = 0;
    list.forEach(b => { const v = b.a ? b.a[i] : null; if (v != null) { inv += v; if (v >= 0.01) n++; }
      if ((_wfIsChurnedSt(b) || _wfIsPausedSt(b)) && _wfStMonth(b) === m) { if (_wfIsPausedSt(b)) paN++; else chN++; } });
    return { month: m, invoiced: Math.round(inv * 100) / 100, brandsInvoiced: n, churned: chN, paused: paN };
  }).filter(Boolean);
  const sumCur = list.reduce((s, b) => s + (b.cur != null ? b.cur : 0), 0);
  return Object.assign(meta, { view: 'summary', rule: 'Churned = Churn Status exactly "Churned", dated by the Billing tab\u2019s Churn Month column (the last month invoiced); Paused apart; never-paid brands (every invoice credited) are not counted as churned, as the Billing tab\u2019s cards leave them out. Amounts are net invoiced (credits included); complete months only.',
    brands: list.length, active, activeNotInvoiced2Months: stale, churned: ch, paused: pa, neverPaidNotCounted: inf, pilotBrands: pil, pilotLive: pilLive, pilotWaitingToStart: pilLive == null ? null : pil - pilLive,
    pilotRule: appPil ? 'App pilot status: live + waiting to start (deposit paid / collecting data), as the Billing tab\u2019s Pilot card' : 'App pilot status could not be read: brands that paid a pilot fee',
    newThisMonth: list.filter(b => b.x === 'new').length, notInMetabase: list.filter(b => b.x === 'credited' || b.x === 'other').length,
    byMonth, currentMonthSoFar: curM ? { month: curM, invoiced: Math.round(sumCur * 100) / 100, brandsInvoiced: list.filter(b => b.cur != null && b.cur >= 0.01).length, note: 'Recurly only, approximate' } : null });
}

const CHAT_TOOL_FNS = { signed_brands: chatToolSignedBrands, demo_counts: chatToolDemoCounts, ad_performance: chatToolAdPerformance,
  monthly_ad_spend: chatToolMonthlyAdSpend, bd_tracker_summary: chatToolBdSummary, clinician_funnel: chatToolClinicianFunnel, pilot_summary: chatToolPilotSummary, churn_waterfall: chatToolChurnWaterfall };
const CHAT_TOOL_STATUS = { signed_brands: 'Counting signed brands', demo_counts: 'Counting demos', ad_performance: 'Reading the ad tables',
  monthly_ad_spend: 'Reading monthly ad spend', bd_tracker_summary: 'Reading the BD Tracker', clinician_funnel: 'Building the clinician funnel', pilot_summary: 'Reading the Pilot Dashboard', churn_waterfall: 'Reading the churn waterfall' };
function chatToolStatus(name, input) {
  const base = CHAT_TOOL_STATUS[name] || 'Fetching data';
  if (!input) return base;
  if (name === 'signed_brands' && Array.isArray(input.ranges)) return base + ' for ' + input.ranges.length + (input.ranges.length === 1 ? ' date range' : ' date ranges');
  if ((name === 'demo_counts' || name === 'clinician_funnel') && input.from) return base + ', ' + input.from + ' to ' + input.to;
  if (name === 'ad_performance') return base + ' (' + (CHAT_WIN_LABEL[input.window] || input.window) + ', ' + (input.level || '') + (input.channel && input.channel !== 'all' ? ', ' + input.channel : '') + ')';
  return base;
}
async function chatRunTool(env, name, input, memo) {
  const fn = CHAT_TOOL_FNS[name];
  if (!fn) return { content: 'Unknown tool ' + name, isError: true };
  const k = name + ':' + JSON.stringify(input || {});
  if (!memo[k]) memo[k] = (async () => {
    try { const r = await fn(env, input || {}); return { content: chatTrim(r), isError: !!(r && r.error) }; }
    catch (e) { console.error('chat tool ' + name + ':', e && e.message); return { content: 'Tool failed: ' + String(e && e.message || e).slice(0, 300), isError: true }; }
  })();
  return memo[k];
}

// ── Anthropic streaming ────────────────────────────────────────────────────
// Folds one SSE event into the turn being built. Content blocks keep every
// field the API sends (thinking signatures, fallback blocks), so the history
// the page sends back is byte-for-byte what the API produced.
function chatApplyEvent(st, ev) {
  switch (ev.type) {
    case 'message_start':
      st.model = ev.message && ev.message.model; st.usage = Object.assign({}, ev.message && ev.message.usage); break;
    case 'content_block_start':
      st.blocks[ev.index] = Object.assign({}, ev.content_block); break;
    case 'content_block_delta': {
      const b = st.blocks[ev.index]; const dl = ev.delta || {};
      if (!b) break;
      if (dl.type === 'text_delta') { b.text = (b.text || '') + dl.text; return { text: dl.text }; }
      if (dl.type === 'thinking_delta') b.thinking = (b.thinking || '') + dl.thinking;
      else if (dl.type === 'signature_delta') b.signature = dl.signature;
      else if (dl.type === 'input_json_delta') b._json = (b._json || '') + dl.partial_json;
      else if (dl.type === 'citations_delta') (b.citations = b.citations || []).push(dl.citation);
      break;
    }
    case 'content_block_stop': {
      const b = st.blocks[ev.index];
      if (b && b._json !== undefined) { try { b.input = b._json ? JSON.parse(b._json) : {}; } catch (_) { b.input = {}; b._bad = true; } delete b._json; }
      if (b && b.type === 'fallback') return { fallback: true };
      break;
    }
    case 'message_delta':
      if (ev.delta && ev.delta.stop_reason) st.stop = ev.delta.stop_reason;
      if (ev.delta && ev.delta.stop_details) st.stopDetails = ev.delta.stop_details;
      if (ev.usage) Object.assign(st.usage, ev.usage);
      break;
    case 'error':
      st.error = (ev.error && ev.error.message) || 'Stream error'; st.errorType = ev.error && ev.error.type; break;
  }
  return null;
}
// Parses an SSE byte stream into events; onEvent(obj) for every data line.
async function chatReadSSE(body, onEvent) {
  const reader = body.getReader(); const dec = new TextDecoder(); let buf = '';
  for (;;) {
    const { done, value } = await reader.read();
    if (value) buf += dec.decode(value, { stream: true });
    let i;
    while ((i = buf.indexOf('\n\n')) >= 0) {
      const chunk = buf.slice(0, i); buf = buf.slice(i + 2);
      const data = chunk.split('\n').filter(l => l.startsWith('data:')).map(l => l.slice(5).replace(/^ /, '')).join('\n');
      if (data) { try { await onEvent(JSON.parse(data)); } catch (e) { if (e && e._chatAbort) throw e; } }
    }
    if (done) break;
  }
}
async function chatCallModel(env, payload, onText, onNote) {
  let lastErr = '';
  for (let attempt = 0; attempt < 3; attempt++) {
    let r = null;
    try {
      r = await fetch('https://api.anthropic.com/v1/messages', { method: 'POST',
        headers: { 'Content-Type': 'application/json', 'x-api-key': env.ANTHROPIC_API_KEY, 'anthropic-version': CHAT_API_VERSION, 'anthropic-beta': CHAT_BETAS },
        body: JSON.stringify(payload) });
    } catch (e) { lastErr = String(e && e.message || e); r = null; }
    if (r && !r.ok) {
      let t = ''; try { t = await r.text(); } catch (_) {}
      let m = t; try { m = JSON.parse(t).error.message; } catch (_) {}
      lastErr = 'Claude API ' + r.status + ': ' + String(m).slice(0, 300);
      if (![408, 429, 500, 502, 503, 504, 529].includes(r.status)) break;
    }
    if (r && r.ok) {
      const st = { blocks: [], usage: {}, stop: null, model: null, error: null, errorType: null };
      let emitted = false;
      await chatReadSSE(r.body, async ev => { const o = chatApplyEvent(st, ev); if (o && o.text) { emitted = true; await onText(o.text); } if (o && o.fallback) await onNote('fallback'); });
      if (!st.error) { st.blocks = st.blocks.filter(Boolean); return st; }
      lastErr = st.error;
      // An overload inside the stream is retried only while nothing has reached
      // the page yet: streamed text cannot be taken back.
      if (emitted || !['overloaded_error', 'api_error'].includes(st.errorType)) break;
    }
    if (attempt < 2) await sleep(1500 * (attempt + 1));
  }
  throw new Error(lastErr || 'Claude API unavailable');
}

// Makes one model turn safe to send back to the API (and to keep in the
// page's history), following the API's rules:
//  - after a mid-stream fallback, only TEXT survives before the last fallback
//    block (the declined model's thinking and tool calls are dropped); the
//    fallback block itself stays in place;
//  - a turn that did not stop for tools keeps no tool_use blocks (a call cut off
//    by max_tokens has no result to pair with) and no thinking block that never
//    got its signature;
//  - parse scratch (_json, _bad) never leaves the worker.
// Returns {blocks, bad:Set of tool_use ids whose input did not parse}.
function chatCleanTurn(blocks, stop) {
  const bad = new Set();
  const fb = blocks.map(b => b && b.type).lastIndexOf('fallback');
  let out = blocks.filter((b, i) => b && (fb < 0 || i >= fb || b.type === 'text'));
  if (stop !== 'tool_use') out = out.filter(b => b.type !== 'tool_use' && !(b.type === 'thinking' && !b.signature));
  out = out.map(b => {
    if (b._bad) bad.add(b.id);
    if (b._json === undefined && b._bad === undefined) return b;
    const c = Object.assign({}, b); delete c._json; delete c._bad; return c;
  });
  return { blocks: out, bad };
}

// The question loop. send(obj) writes one SSE event to the page.
async function chatRun(env, opts, send) {
  const tier = opts.tier, model = CHAT_MODELS[tier];
  const messages = opts.history.concat([{ role: 'user', content: [{ type: 'text', text: chatContextLine(opts.ctx) + '\n\n' + opts.question }] }]);
  const memo = {}, toolsUsed = [], usage = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 };
  let servedBy = model, stop = null, answer = '';
  await send({ t: 'start', tier, model });
  for (let round = 0; round < CHAT_MAX_ROUNDS; round++) {
    const last = round === CHAT_MAX_ROUNDS - 1;
    const payload = { model, max_tokens: CHAT_MAX_TOKENS[tier], stream: true,
      system: [{ type: 'text', text: CHAT_SYSTEM, cache_control: { type: 'ephemeral' } }],
      tools: CHAT_TOOLS, messages, thinking: { type: 'adaptive' }, output_config: { effort: CHAT_EFFORT[tier] },
      fallbacks: 'default', cache_control: { type: 'ephemeral' } };
    if (last) payload.tool_choice = { type: 'none' };
    const roundStart = answer.length;
    const st = await chatCallModel(env, payload, async t => { answer += t; await send({ t: 'text', d: t }); },
      async () => { await send({ t: 'status', id: 'fb' + round, m: 'Switched to a backup model', done: true }); });
    if (st.model) servedBy = st.model;
    const u = st.usage || {};
    usage.input += u.input_tokens || 0; usage.output += u.output_tokens || 0; usage.cacheRead += u.cache_read_input_tokens || 0; usage.cacheWrite += u.cache_creation_input_tokens || 0;
    stop = st.stop;
    if (stop === 'refusal') {
      // A refusal's partial output is discarded: off the page (trunc), out of
      // the answer, and out of the history (a placeholder keeps turns alternating).
      if (answer.length > roundStart) { answer = answer.slice(0, roundStart); await send({ t: 'trunc', n: roundStart }); }
      messages.push({ role: 'assistant', content: [{ type: 'text', text: '(Declined.)' }] });
      const msg = (answer ? '\n\n' : '') + 'This question was declined by the model\u2019s safety check. Try rephrasing it.';
      answer += msg; await send({ t: 'text', d: msg });
      break;
    }
    const turn = chatCleanTurn(st.blocks, stop);
    // An empty turn can't be sent back as is.
    messages.push({ role: 'assistant', content: turn.blocks.length ? turn.blocks : [{ type: 'text', text: '(No answer.)' }] });
    const calls = turn.blocks.filter(b => b.type === 'tool_use');
    if (stop !== 'tool_use' || !calls.length) break;
    const results = await Promise.all(calls.map(async c => {
      toolsUsed.push(c.name);
      const sid = c.id;
      await send({ t: 'status', id: sid, m: chatToolStatus(c.name, c.input) });
      const res = turn.bad.has(c.id) ? { content: 'Tool input was not valid JSON. Call the tool again.', isError: true } : await chatRunTool(env, c.name, c.input, memo);
      await send({ t: 'status', id: sid, m: chatToolStatus(c.name, c.input), done: true, err: res.isError || undefined });
      return { type: 'tool_result', tool_use_id: c.id, content: res.content, is_error: res.isError || undefined };
    }));
    messages.push({ role: 'user', content: results });
    if (answer && !/\n$/.test(answer)) { answer += '\n\n'; await send({ t: 'text', d: '\n\n' }); }
  }
  if (stop === 'max_tokens') await send({ t: 'text', d: '\n\n_(The answer hit its length limit.)_' });
  return { messages, toolsUsed, usage, servedBy, stop, answer };
}

// Validates the history the page sends back: alternating user/assistant
// turns, starting with a user turn, within size. Content is passed through
// unchanged (thinking blocks must reach the API exactly as produced).
function chatCheckHistory(h) {
  if (h == null) return [];
  if (!Array.isArray(h)) return null;
  if (JSON.stringify(h).length > CHAT_HISTORY_MAX) return 'too_long';
  for (let i = 0; i < h.length; i++) {
    const m = h[i];
    if (!m || (m.role !== 'user' && m.role !== 'assistant') || (m.content == null)) return null;
    if (i === 0 && m.role !== 'user') return null;
  }
  if (h.length && h[h.length - 1].role !== 'assistant') return null;
  return h;
}
async function chatRateCheck(env, email) {
  const key = 'chat_rl_' + email + '_' + fmt(todayET());
  let n = 0;
  try { kvOp(); n = parseInt(await env.CONTENT_STORE.get(key), 10) || 0; } catch (_) { n = 0; }
  if (n >= CHAT_DAILY_LIMIT) return { ok: false, n };
  try { kvOp(); await env.CONTENT_STORE.put(key, String(n + 1), { expirationTtl: 2 * 86400 }); } catch (_) { /* best effort */ }
  return { ok: true, n: n + 1 };
}
// A question that failed upstream (not one the person stopped) gives its count back.
async function chatRateRefund(env, email) {
  const key = 'chat_rl_' + email + '_' + fmt(todayET());
  try { kvOp(); const n = parseInt(await env.CONTENT_STORE.get(key), 10) || 0; if (n > 0) { kvOp(); await env.CONTENT_STORE.put(key, String(n - 1), { expirationTtl: 2 * 86400 }); } } catch (_) { /* best effort */ }
}
function chatLogId() { return 'chat_log_' + fmt(todayET()) + '_' + Date.now() + '_' + Math.random().toString(36).slice(2, 8); }

// POST /api/chat handler body (auth already checked). Returns a Response.
async function handleChat(env, ctx, body, who) {
  if (!env.ANTHROPIC_API_KEY) return jr({ error: 'The chat is not configured (no API key).' }, 503);
  const question = String((body && body.question) || '').trim();
  if (!question) return jr({ error: 'Ask a question first.' }, 400);
  if (question.length > 2000) return jr({ error: 'That question is too long (2,000 characters at most).' }, 400);
  const history = chatCheckHistory(body.messages);
  if (history === 'too_long') return jr({ error: 'This chat is too long. Start a new chat.', code: 'too_long' }, 413);
  if (!history) return jr({ error: 'The chat history was not valid. Start a new chat.', code: 'bad_history' }, 400);
  const pageCtx = { pageLabel: body.page && body.page.label, window: body.page && body.page.window, windowLabel: body.page && body.page.windowLabel, from: body.page && body.page.from, to: body.page && body.page.to };
  const rl = await chatRateCheck(env, who.email);
  if (!rl.ok) return jr({ error: 'You have used today’s ' + CHAT_DAILY_LIMIT + ' questions. The limit resets at midnight Eastern.', code: 'limit' }, 429);
  const tier = chatTier(question, body.deep === true);
  const logId = chatLogId();
  const t0 = Date.now();
  const { readable, writable } = new TransformStream();
  const writer = writable.getWriter(); const enc = new TextEncoder();
  let closed = false;
  const send = async o => {
    if (closed) { const e = new Error('client gone'); e._chatAbort = true; throw e; }
    try { await writer.write(enc.encode('data: ' + JSON.stringify(o) + '\n\n')); }
    catch (_) { closed = true; const e = new Error('client gone'); e._chatAbort = true; throw e; }
  };
  const writeLog = async (res, err) => {
    try {
      kvOp();
      await env.CONTENT_STORE.put(logId, JSON.stringify({ at: new Date().toISOString(), email: who.email, page: pageCtx.pageLabel || null, window: pageCtx.window || null,
        q: question.slice(0, 1000), tier, model: res && res.servedBy, tools: res && res.toolsUsed, stop: res && res.stop, ms: Date.now() - t0,
        usage: res && res.usage, answer: res && String(res.answer || '').slice(0, 4000), err: err || undefined }), { expirationTtl: CHAT_LOG_TTL });
    } catch (_) { /* best effort */ }
  };
  const job = (async () => {
    try {
      const res = await chatRun(env, { tier, question, history, ctx: pageCtx }, send);
      // Logged BEFORE "done", so the answer's thumbs always find their record.
      await writeLog(res, null);
      await send({ t: 'done', id: logId, tier, model: res.servedBy, messages: res.messages, remaining: CHAT_DAILY_LIMIT - rl.n });
    } catch (e) {
      const err = String(e && e.message || e);
      if (e && e._chatAbort) await writeLog(null, 'stopped');
      else {
        console.error('chat:', err);
        await writeLog(null, err.slice(0, 300));
        await chatRateRefund(env, who.email);
        try { await send({ t: 'error', m: 'Something went wrong answering that: ' + err.slice(0, 200) }); } catch (_) { /* gone */ }
      }
    } finally { try { await writer.close(); } catch (_) { /* gone */ } }
  })();
  if (ctx && ctx.waitUntil) ctx.waitUntil(job);
  return new Response(readable, { headers: { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache, no-transform', 'X-Accel-Buffering': 'no' } });
}
// ── Saved chats (2026-11-27, Alex): each person's chats, kept 90 days ──────
// KV chat_conv_<email>_<id> = {id, title, page, updated, items, messages}; the
// key's metadata (title, page, updated, n) lets the history list skip the bodies.
// Keyed on the signed-in email, so nobody can list, open or delete another's.
const CHAT_CONV_TTL = 90 * 86400;
const CHAT_CONV_MAX = 2 * 1024 * 1024;
const CHAT_CONV_LIST_MAX = 50;
const chatConvId = v => (/^c[a-z0-9]{6,24}$/.test(String(v || '')) ? String(v) : null);
const chatConvKey = (email, id) => 'chat_conv_' + email + '_' + id;
async function handleChatSave(env, body, who) {
  const id = chatConvId(body && body.id);
  if (!id) return jr({ error: 'Bad chat id' }, 400);
  const items = Array.isArray(body.items) ? body.items : null;
  const messages = chatCheckHistory(body.messages);
  if (!items || !messages || messages === 'too_long') return jr({ error: 'Bad chat' }, 400);
  const title = String(body.title || 'Chat').replace(/\s+/g, ' ').trim().slice(0, 100) || 'Chat';
  const page = String(body.page || '').slice(0, 80);
  const updated = new Date().toISOString();
  const blob = JSON.stringify({ id, title, page, updated, items, messages });
  if (blob.length > CHAT_CONV_MAX) return jr({ error: 'This chat is too long to save. Start a new chat.', code: 'too_long' }, 413);
  const n = items.filter(x => x && x.role === 'user').length;
  try { await env.CONTENT_STORE.put(chatConvKey(who.email, id), blob, { expirationTtl: CHAT_CONV_TTL, metadata: { title, page, updated, n } }); }
  catch (e) { return jr({ error: 'Could not save the chat' }, 500); }
  return jr({ ok: true, id, updated });
}
async function handleChatList(env, who) {
  const prefix = 'chat_conv_' + who.email + '_';
  const out = []; let cursor;
  try {
    for (let page = 0; page < 5; page++) {
      const r = await env.CONTENT_STORE.list({ prefix, cursor, limit: 1000 });
      (r.keys || []).forEach(k => { const m = k.metadata || {}; out.push({ id: k.name.slice(prefix.length), title: m.title || 'Chat', page: m.page || '', updated: m.updated || '', n: m.n || 0 }); });
      if (r.list_complete || !r.cursor) break;
      cursor = r.cursor;
    }
  } catch (e) { return jr({ error: 'Could not list chats' }, 500); }
  out.sort((a, b) => String(b.updated).localeCompare(String(a.updated)));
  return jr({ chats: out.slice(0, CHAT_CONV_LIST_MAX) });
}
async function handleChatGet(env, body, who) {
  const id = chatConvId(body && body.id);
  if (!id) return jr({ error: 'Bad chat id' }, 400);
  let c = null;
  try { c = await env.CONTENT_STORE.get(chatConvKey(who.email, id), 'json'); } catch (_) { c = null; }
  if (!c) return jr({ error: 'That chat is no longer saved.' }, 404);
  return jr(c);
}
async function handleChatDelete(env, body, who) {
  const id = chatConvId(body && body.id);
  if (!id) return jr({ error: 'Bad chat id' }, 400);
  try { await env.CONTENT_STORE.delete(chatConvKey(who.email, id)); } catch (_) { return jr({ error: 'Could not delete' }, 500); }
  return jr({ ok: true });
}
// POST /api/chat/feedback {id, v: 'up' | 'down'} — the thumbs on an answer.
async function handleChatFeedback(env, body, who) {
  const id = String((body && body.id) || '');
  const v = body && body.v;
  if (!/^chat_log_\d{4}-\d{2}-\d{2}_\d+_[a-z0-9]+$/.test(id) || (v !== 'up' && v !== 'down')) return jr({ error: 'Bad feedback' }, 400);
  let rec = null;
  try { rec = await env.CONTENT_STORE.get(id, 'json'); } catch (_) { rec = null; }
  if (!rec) return jr({ error: 'Not found' }, 404);
  if (rec.email !== who.email) return jr({ error: 'Not yours' }, 403);
  rec.fb = v; rec.fbAt = new Date().toISOString();
  if (body.note) rec.fbNote = String(body.note).slice(0, 500);
  try { await env.CONTENT_STORE.put(id, JSON.stringify(rec), { expirationTtl: CHAT_LOG_TTL }); } catch (_) { return jr({ error: 'Could not save' }, 500); }
  return jr({ ok: true });
}

// ---------------------------------------------------------------------------
// Sales Dashboard — Data Fetching
// ---------------------------------------------------------------------------
const COMPANY_PROPS = ['name','domain','industry','company_time_zone','company_size_bucket','revenue_tier','monthly_visitor_tier','demo_prep_briefing','main_products','target_customer_description','description'];
const SALES_CONTACT_PROPS = ['firstname','lastname','date_demo_booked','email','website','company','role_at_company',
  'hs_sales_email_last_opened','hs_sales_email_last_clicked','hs_sales_email_last_replied',
  'notes_last_contacted','hs_sequences_is_enrolled','hs_latest_sequence_enrolled',
  'average_monthly_web_traffic','sl_last_demo_name','sl_last_demo_completion_percent'];

// BD Dashboard — fetch all closed-won deals with BD properties
const BD_DEAL_PROPS = [
  'dealname','dealstage','brand_status','amount','closedate','createdate',
  'price_per_review','package_type','setup_fee','months_until_upgrade',
  'fee_after_upgrade','clinician_ai_adopted_','clinician_ai_price_per_product',
  'hubspot_owner_id',
  // Added in v19: expanded BD column set
  'days_to_close','original_amount','average_monthly_web_traffic__cloned_',
  'of_products','month_minimum','of_free_reviews','of_total_reviews',
  'of_clinicianai','of_clinician_analysis','activation_fee','notes',
  // Added for "From Demo" column / KPI on BD Tracker. rescheduled_meeting_date
  // is needed for the "rescheduled overrides original" effective-date logic
  // (see bdFromDemo, the Date Demo Booked column highlight, and the date
  // filter "Demo Date" mode in bd-dashboard.html).
  'date_demo_booked','rescheduled_meeting_date',
  // Billing details group (new in v22)
  'invoice_date','approval_date','internal_recurly_link',
  'recurly_account_management_url','recurly_billing_intake_url',
  // Churn / Pause details group (new in v23). pausechurn_date is the only
  // column visible by default; the rest live behind the group-collapse
  // chevron in the BD Tracker table.
  'pausechurn_date','never_implemented_churn','churn_reason',
  'detailed_reason_for_churn','paused_billing_length_months',
  'temporary_pause_reason','paused_billing__billing_restart_date',
  // Churn analysis (Churn tab). ab_test is Yes/No/Unknown — "Unknown" is a
  // STORED value, distinct from blank, so the two must not be collapsed.
  // web_traffic__measured is a NUMBER; the reported one is a band enum, so the
  // two are not directly comparable without binning one of them.
  'ab_test','web_traffic__measured','monthly_web_traffic__reported_at_time_of_churn',
  // Which products a brand actually turned on. A MULTI-SELECT enum (Badge,
  // Banner, Reviews, CAI, CAS), so HubSpot returns it semicolon-delimited and
  // a brand can hold several. Powers the Churn tab's implemented-products
  // breakdown, which needs it on ACTIVE deals too — the denominator of a
  // per-product churn rate is every brand that implemented it, not just the
  // ones that left.
  'implemented_products',
  // Timestamp the deal first entered closed-won — the true signing date, which
  // PERSISTS after a brand churns (closedate is often blank on churned deals).
  // Used by the BD "Snapshot" chart to place churned brands in the months they
  // were actually active.
  'hs_v2_date_entered_closedwon',
];

// Company owner fields (Acct Mgr / SE Rep / Ops Rep) live on the associated
// company record and DO change (rep reassignments), but the company cache is
// otherwise permanent. Entries are re-fetched once older than this TTL, and
// immediately when the client passes fresh:true (the Refresh button) — so
// owner changes propagate on refresh instead of sticking to the cached value.
const BD_COMPANY_TTL_MS = 4 * 60 * 60 * 1000; // 4h
function _bdCompanyStale(entry, fresh, now){
  if (!entry) return true;              // not cached → fetch
  // fresh is checked BEFORE _unresolved: an explicit refresh is the user saying
  // "re-check this", and a placeholder written during a transient failure is
  // precisely what needs retrying. Bounded by MAX_BATCHES (3000) per wave.
  if (fresh) return true;               // explicit refresh → refetch owners
  if (entry._unresolved) return false;  // known-unresolvable → don't keep retrying
  // Cached before company_segment was requested. Refetched once, in place,
  // rather than by bumping the cache key — a bump discards every resolved NAME
  // too, blanking the Company column on every row until the cache refills.
  if (entry.company_segment === undefined) return true;
  return !entry.t || (now - entry.t) >= BD_COMPANY_TTL_MS;
}
async function fetchBDData(env, fresh) {
  const hsToken = env.HUBSPOT_TOKEN;
  // hsSearch defaults to maxPages=10 → 2000 deals. We bump to 50 (10k cap, matches hsSearch's hard cap)
  // since BD pulls every late-funnel/won/churned deal across all time.
  const deals = await hsSearch(hsToken, 'deals', [
    { filters: [{ propertyName: 'dealstage', operator: 'IN', values: ['appointmentscheduled','1084214349','decisionmakerboughtin','contractsent','closedwon','closedlost','3453957850','3453925110','1062974581','3517067985'] }] },
  ], BD_DEAL_PROPS, 200, [{ propertyName: 'hs_createdate', direction: 'ASCENDING' }], 50);
  console.log(`BD: ${deals.length} deals across all stages`);

  const ownerMap = {};
  try {
    const ownersRes = await fetch('https://api.hubapi.com/crm/v3/owners?limit=100', {
      headers: { Authorization: `Bearer ${hsToken}` },
    });
    const ownersData = await ownersRes.json();
    for (const o of (ownersData.results || [])) {
      ownerMap[o.id] = ((o.firstName || '') + ' ' + (o.lastName || '')).trim() || o.email || o.id;
    }
  } catch(e) { console.error('BD owner fetch error:', e); }

  const dealIds = deals.map(d => d.id);
  // Load cached associations from KV so we don't re-fetch deals that we've
  // already mapped to a company. Same pattern as the companies cache.
  // Cache value per deal:
  //   "12345"   → company ID string (the fallback when a live batch fails)
  //   {t: ts}   → tried at time ts and found no company; re-check after TTL
  //               (so deals that have a company added later in HubSpot
  //                eventually pick it up without a full cache wipe)
  //   null      → LEGACY no-company (pre-TTL). Treated as expired → re-fetch.
  //   missing   → never tried → fetch this load
  let assocCache = {};
  if (env.CONTENT_STORE) {
    try {
      kvOp();
      const raw = await env.CONTENT_STORE.get('bd_assoc_cache_v1');
      if (raw) assocCache = JSON.parse(raw);
    } catch(e) { console.warn('BD assoc cache load failed:', e.message); }
  }
  const ASSOC_NULL_TTL_MS = 24 * 60 * 60 * 1000; // 24 hours
  const nowMs = Date.now();
  // Re-fetch null entries either (a) legacy (no timestamp) or (b) older
  // than TTL. String entries (= known company ID) stay valid forever.
  function _assocStillValid(c) {
    if (typeof c === 'string') return true;
    if (c === null) return false; // legacy
    if (c && typeof c === 'object' && typeof c.t === 'number') {
      return (nowMs - c.t) < ASSOC_NULL_TTL_MS;
    }
    return false;
  }
  const companyAssociations = {};
  for (const id of dealIds) {
    const cached = assocCache[id];
    if (typeof cached === 'string') companyAssociations[id] = cached;
    // Object/null/expired → leave unset; will be re-fetched below
  }
  const cachedAssocCount = Object.keys(companyAssociations).length;
  const missingDealIds = dealIds.filter(id => !_assocStillValid(assocCache[id]));
  // LIVE every load (Alex, 2026-11-13): every deal's company association is
  // re-read from HubSpot on each load, so a deal moved to another company shows
  // up on the next load. The KV copy stays only as the FALLBACK for a batch that
  // fails, so a HubSpot hiccup cannot blank a company that is showing. 500 deals
  // per batch-read call (HubSpot allows 1,000), up to 6 calls in flight.
  const ASSOC_BATCH = 500, ASSOC_CONC = 6;
  const idsToFetch = dealIds.slice();
  const reverifyCount = 0;
  let assocMatched = 0, assocBatches = 0, assocFailures = 0, assocNoCompany = 0;
  const _assocBatch = async (batch, i) => {
    assocBatches++;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        SUBREQ.n++; SUBREQ.hubspot++;
        const assocRes = await fetch('https://api.hubapi.com/crm/v4/associations/deals/companies/batch/read', {
          method: 'POST',
          headers: { Authorization: `Bearer ${hsToken}`, 'Content-Type': 'application/json' },
          body: JSON.stringify({ inputs: batch.map(id => ({ id: String(id) })) }),
        });
        if (assocRes.status === 429) { await sleep(1000 * (attempt + 1)); continue; }
        if (!assocRes.ok) {
          const txt = await assocRes.text();
          console.error(`BD assoc batch ${i} HTTP ${assocRes.status}: ${txt.slice(0,200)}`);
          assocFailures++;
          return;
        }
        const assocData = await assocRes.json();
        const returnedIds = new Set();
        for (const r of (assocData.results || [])) {
          const dealId = r.from?.id;
          if (!dealId) continue;
          returnedIds.add(dealId);
          const to = r.to || [];
          // Prefer the PRIMARY company association (typeId 5 / label "Primary")
          let primaryId = null, firstId = null;
          for (const t of to) {
            const cId = t.toObjectId ?? t.id ?? t.companyId ?? null;
            if (cId == null) continue;
            if (firstId == null) firstId = cId;
            const types = t.associationTypes || t.types || [];
            if (types.some(at => at.typeId === 5 || /primary/i.test(at.label || ''))) {
              primaryId = cId; break;
            }
          }
          const companyId = primaryId ?? firstId;
          if (companyId != null) {
            const cidStr = String(companyId);
            companyAssociations[dealId] = cidStr;
            assocCache[dealId] = cidStr;
            assocMatched++;
          } else {
            // Live answer: no company now. Drop any cached one.
            delete companyAssociations[dealId];
            assocCache[dealId] = { t: nowMs };
            assocNoCompany++;
          }
        }
        // A deal HubSpot did not return has no association (or is archived).
        for (const id of batch) {
          if (!returnedIds.has(String(id)) && !returnedIds.has(id)) {
            delete companyAssociations[id];
            assocCache[id] = { t: nowMs };
            assocNoCompany++;
          }
        }
        return;
      } catch(e) { if (attempt === 2) { console.error('BD assoc batch error:', e); assocFailures++; } else await sleep(500 * (attempt + 1)); }
    }
    assocFailures++;
  };
  {
    const batches = [];
    for (let i = 0; i < idsToFetch.length; i += ASSOC_BATCH) batches.push([idsToFetch.slice(i, i + ASSOC_BATCH), i]);
    for (let k = 0; k < batches.length; k += ASSOC_CONC) {
      await Promise.all(batches.slice(k, k + ASSOC_CONC).map(([bt, i]) => _assocBatch(bt, i)));
    }
  }
  // Persist updated association cache
  if (env.CONTENT_STORE && idsToFetch.length > 0) {
    try {
      kvOp();
      await env.CONTENT_STORE.put('bd_assoc_cache_v1', JSON.stringify(assocCache));
    } catch(e) { console.warn('BD assoc cache save failed:', e.message); }
  }
  console.log(`BD associations (live): ${assocMatched} with a company · ${assocNoCompany} none · ${assocBatches} batches, ${assocFailures} failed (those keep the cached company) · ${dealIds.length} deals`);

  // Company names are loaded ONLY from KV cache in this endpoint — no live
  // HubSpot fetches here. Deal search + associations already eat most of
  // the per-invocation subrequest budget, so company fetches go to a
  // dedicated /api/bd/lookup-companies endpoint with its own fresh budget.
  // The client calls that endpoint after the initial render to fill in
  // missing names; the worker maintains the cache so each load is cheaper.
  const uniqueCompanyIds = [...new Set(Object.values(companyAssociations))];
  let companyMap = {};
  if (env.CONTENT_STORE) {
    try {
      kvOp();
      const raw = await env.CONTENT_STORE.get('bd_company_cache_v5');
      if (raw) companyMap = JSON.parse(raw);
    } catch(e) { console.warn('BD cache load failed:', e.message); }
  }
  const _now = Date.now();
  const cachedHits = uniqueCompanyIds.filter(id => companyMap[id]).length;
  // Include cache entries whose owner fields are stale (or every resolved entry
  // when fresh=true) so the client re-looks them up and Acct Mgr / SE Rep /
  // Ops Rep changes surface on refresh.
  const missingCompanyIds = uniqueCompanyIds.filter(id => _bdCompanyStale(companyMap[id], fresh, _now));
  console.log(`BD companies (cache-only): ${cachedHits} cache hits · ${missingCompanyIds.length} missing → client will lookup via /api/bd/lookup-companies (total unique: ${uniqueCompanyIds.length})`);

  const mappedDeals = deals.map(d => {
    const p = d.properties || {};
    const companyId = companyAssociations[d.id];
    const company = companyId ? companyMap[companyId] : null;
    return {
      id: d.id, dealname: p.dealname||'', dealstage: p.dealstage||'',
      brand_status: p.brand_status||'', amount: parseFloat(p.amount)||0,
      closedate: p.closedate||'', createdate: p.createdate||'', entered_closedwon: p.hs_v2_date_entered_closedwon||'',
      price_per_review: p.price_per_review||'', package_type: p.package_type||'',
      setup_fee: p.setup_fee||'', months_until_upgrade: p.months_until_upgrade||'',
      fee_after_upgrade: p.fee_after_upgrade||'',
      clinician_ai_adopted_: p.clinician_ai_adopted_||'',
      clinician_ai_price_per_product: p.clinician_ai_price_per_product||'',
      hubspot_owner_id: p.hubspot_owner_id||'',
      // v19: expanded BD column fields
      days_to_close: p.days_to_close||'',
      original_amount: parseFloat(p.original_amount)||0,
      average_monthly_web_traffic__cloned_: p.average_monthly_web_traffic__cloned_||'',
      of_products: p.of_products||'',
      month_minimum: parseFloat(p.month_minimum)||0,
      of_free_reviews: p.of_free_reviews||'',
      of_total_reviews: p.of_total_reviews||'',
      of_clinicianai: p.of_clinicianai||'',
      of_clinician_analysis: p.of_clinician_analysis||'',
      activation_fee: parseFloat(p.activation_fee)||0,
      notes: p.notes||'',
      date_demo_booked: p.date_demo_booked||'',
      rescheduled_meeting_date: p.rescheduled_meeting_date||'',
      // Billing details group (new in v22) — sourced from custom HubSpot
      // deal properties. Each is rendered as its own column on the BD
      // Tracker's "Billing Details" group.
      invoice_date: p.invoice_date||'',
      approval_date: p.approval_date||'',
      internal_recurly_link: p.internal_recurly_link||'',
      recurly_account_management_url: p.recurly_account_management_url||'',
      recurly_billing_intake_url: p.recurly_billing_intake_url||'',
      // Churn / Pause group — surfaced on the BD Tracker behind a
      // collapse chevron (only pausechurn_date is visible by default).
      pausechurn_date: p.pausechurn_date||'',
      never_implemented_churn: p.never_implemented_churn||'',
      churn_reason: p.churn_reason||'',
      detailed_reason_for_churn: p.detailed_reason_for_churn||'',
      paused_billing_length_months: p.paused_billing_length_months||'',
      temporary_pause_reason: p.temporary_pause_reason||'',
      paused_billing__billing_restart_date: p.paused_billing__billing_restart_date||'',
      ab_test: p.ab_test||'',
      // Kept as the raw delimited string; the client splits it, so the
      // delimiter handling lives in one place next to the grouping rules.
      implemented_products: p.implemented_products||'',
      monthly_web_traffic__reported_at_time_of_churn: p.monthly_web_traffic__reported_at_time_of_churn||'',
      // Numeric, so parsed like amount rather than passed through as a string.
      // NOTE a stored 0 and "not measured" are indistinguishable after this, and
      // 24 churned deals do store a literal 0 — almost all of them
      // churn_reason='Never Implemented', i.e. brands that never launched and
      // were never measured. The client must treat 0 as MISSING, or every
      // traffic cut is dragged toward zero by brands that were never live.
      web_traffic__measured: parseFloat(p.web_traffic__measured)||0,
      // Always include the associated companyId (from associations); the
      // companyName comes from the cache if available, else empty (client
      // will fill it in via /api/bd/lookup-companies).
      companyName: company?.name||'', companySegment: company?.company_segment||'',
      companyId: companyId ? String(companyId) : '',
      // ops_owner from the COMPANY record (resolved client-side via
      // ownerMap). Surfaces as the "Ops Rep" column on the deal table.
      ops_owner_id: company?.ops_owner||'',
      // se_rep_id from the COMPANY record's hubspot_owner_id (the company
      // owner — typically the SE assigned to that account).
      se_rep_id: company?.se_owner||'',
      // account_manager from the COMPANY record (resolved client-side via
      // ownerMap, falling back to the raw value). Surfaces as "Acct Mgr".
      account_manager: company?.account_manager||'',
    };
  });

  return { deals: mappedDeals, ownerMap, missingCompanyIds, meta: { generatedAt: new Date().toISOString(), dealCount: deals.length, partial: !!deals.partial } };
}

// Dedicated company-lookup endpoint. Each invocation gets its own fresh
// subrequest budget — separate from /api/bd's deal + association work —
// which is the only way to handle portals with 2500+ unique BD companies
// without blowing Cloudflare's per-invocation subrequest limit.
async function lookupBDCompanies(env, companyIds, fresh) {
  const hsToken = env.HUBSPOT_TOKEN;
  if (!Array.isArray(companyIds) || companyIds.length === 0) return { companies: {}, deferred: 0, fetched: 0, cacheHits: 0 };
  // Load cache
  let companyMap = {};
  if (env.CONTENT_STORE) {
    try {
      kvOp();
      const raw = await env.CONTENT_STORE.get('bd_company_cache_v5');
      if (raw) companyMap = JSON.parse(raw);
    } catch(e) { console.warn('BD lookup cache load failed:', e.message); }
  }
  // Filter to IDs not in cache
  const _now = Date.now();
  const cacheHits = companyIds.filter(id => companyMap[id]).length;
  // Re-fetch absent, stale, or (on fresh=true) all requested entries.
  const missingIds = companyIds.filter(id => _bdCompanyStale(companyMap[id], fresh, _now));
  // Cap to 30 batches (3000 companies) per request — plenty of headroom on
  // any plan, leaves room for the KV write at the end.
  const MAX_BATCHES = 30;
  const idsToFetch = missingIds.slice(0, MAX_BATCHES * 100);
  let fetched = 0;
  let attempted = new Set();
  for (let i = 0; i < idsToFetch.length; i += 100) {
    const batch = idsToFetch.slice(i, i + 100);
    try {
      // archived=true so we also pull metadata for archived/deleted companies
      // — without this HubSpot silently drops them from `results`, leaving
      // those deals' Company column permanently blank.
      const coRes = await fetch('https://api.hubapi.com/crm/v3/objects/companies/batch/read?archived=true', {
        method: 'POST',
        headers: { Authorization: `Bearer ${hsToken}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ inputs: batch.map(id => ({ id })), properties: ['name','domain','website','ops_owner','hubspot_owner_id','account_manager','company_segment'] }),
      });
      if (!coRes.ok) {
        const txt = await coRes.text();
        console.error(`BD lookup batch ${i} HTTP ${coRes.status}: ${txt.slice(0,200)}`);
        continue;
      }
      const coData = await coRes.json();
      // Mark attempted only now: a batch that 429'd, 5xx'd or threw must NOT
      // leave its ids looking "tried and unresolvable", or the placeholder loop
      // below freezes all 100 of them permanently.
      batch.forEach(id => attempted.add(id));
      for (const co of (coData.results || [])) {
        const name = co.properties?.name || co.properties?.domain || co.properties?.website || '';
        const ops_owner = co.properties?.ops_owner || '';
        // SE Rep = the company record's hubspot_owner_id
        const se_owner = co.properties?.hubspot_owner_id || '';
        const account_manager = co.properties?.account_manager || '';
        // Company Segment (VIP / Strategic / Enterprise / Mid-Market) lives on the
        // COMPANY, not the deal, so the BD table reads it through this cache
        // rather than paying an association walk per deal.
        const company_segment = co.properties?.company_segment || '';
        companyMap[co.id] = { name, id: co.id, archived: !!co.archived, ops_owner, se_owner, account_manager, company_segment, t: Date.now() };
        if (name) fetched++;
      }
    } catch(e) { console.error('BD lookup batch error:', e); }
  }
  // For IDs we ATTEMPTED but HubSpot didn't return (e.g., hard-deleted,
  // missing scope), stash a placeholder so we don't keep retrying them on
  // every page load. They'll show as "—" in the table but won't re-fetch.
  let unresolvedCount = 0;
  for (const id of attempted) {
    if (!companyMap[id]) {
      companyMap[id] = { name: '', id: String(id), _unresolved: true };
      unresolvedCount++;
    }
  }
  // Persist updated cache (always when we attempted anything, so the
  // unresolved-placeholder write also lands)
  if (env.CONTENT_STORE && attempted.size > 0) {
    try {
      kvOp();
      await env.CONTENT_STORE.put('bd_company_cache_v5', JSON.stringify(companyMap));
    } catch(e) { console.warn('BD lookup cache save failed:', e.message); }
  }
  // Build response: include every requested ID (resolved OR unresolved placeholder)
  const companies = {};
  for (const id of companyIds) {
    if (companyMap[id]) companies[id] = companyMap[id];
  }
  const deferred = missingIds.length - idsToFetch.length;
  console.log(`BD lookup: ${companyIds.length} requested · ${cacheHits} cache hits · ${fetched} newly fetched · ${unresolvedCount} unresolved (cached as placeholder) · ${deferred} deferred`);
  return { companies, deferred, fetched, cacheHits, unresolved: unresolvedCount };
}

async function fetchSalesData(mode, env) {
  const hsToken = env.HUBSPOT_TOKEN;
  const today = new Date();
  const todayStr = `${today.getUTCFullYear()}-${String(today.getUTCMonth()+1).padStart(2,'0')}-${String(today.getUTCDate()).padStart(2,'0')}`;
  const ownerMap = await fetchOwners(hsToken);

  if (mode === 'preDemoData') {
    // Fetch upcoming deals: date_demo_booked >= today OR rescheduled_meeting_date >= today
    // (the second filter group catches deals originally booked in the past but rescheduled into the future)
    const todayMs = String(new Date(todayStr + 'T00:00:00').getTime());
    const farFutureMs = String(new Date('2027-01-01T00:00:00').getTime());
    const dealsRaw = await hsSearch(hsToken, 'deals', [
      { filters: [
        { propertyName: 'date_demo_booked', operator: 'GTE', value: todayMs },
        { propertyName: 'date_demo_booked', operator: 'LTE', value: farFutureMs },
      ]},
      { filters: [
        { propertyName: 'rescheduled_meeting_date', operator: 'GTE', value: todayMs },
        { propertyName: 'rescheduled_meeting_date', operator: 'LTE', value: farFutureMs },
      ]},
    ], ['date_demo_booked','dealname','dealstage','demo_given__status','hubspot_owner_id','amount',
         'utm_source','utm_medium','utm_campaign','utm_content','createdate','hs_createdate','brand_status',
         'demo_attendance_status','demo_qualification_outcome','rescheduled_meeting_date']);
    const deals = [...new Map(dealsRaw.map(d => [d.id, d])).values()]; // dedup across filter groups
    console.log(`Sales preDemoData: ${deals.length} upcoming deals`);

    // Fetch contacts broadly — go back 90 days to catch rescheduled demos where
    // contact date_demo_booked doesn't match deal date_demo_booked
    const ninetyDaysAgo = new Date(today);
    ninetyDaysAgo.setDate(ninetyDaysAgo.getDate() - 90);
    const ninetyDaysMs = String(ninetyDaysAgo.getTime());
    const contacts = await hsSearch(hsToken, 'contacts', [{
      filters: [
        { propertyName: 'date_demo_booked', operator: 'GTE', value: ninetyDaysMs },
        { propertyName: 'date_demo_booked', operator: 'LTE', value: farFutureMs },
      ],
    }], SALES_CONTACT_PROPS);
    console.log(`Sales preDemoData: ${contacts.length} contacts`);

    // Build contact info map (keyed by company name + email domain)
    const contactInfoMap = {};
    const uniqueDomains = new Set();
    for (const c of contacts) {
      const p = c.properties || {};
      const company = (p.company || '').trim().toLowerCase();
      const email = (p.email || '');
      const domain = email.includes('@') ? email.split('@')[1].toLowerCase() : '';
      const info = {
        contactId: c.id,
        name: ((p.firstname||'') + ' ' + (p.lastname||'')).trim(),
        website: p.website || '', aboutContact: p.role_at_company || '',
        lastOpen: p.hs_sales_email_last_opened || null,
        lastClick: p.hs_sales_email_last_clicked || null,
        lastReply: p.hs_sales_email_last_replied || null,
        hasOpen: !!p.hs_sales_email_last_opened, hasClick: !!p.hs_sales_email_last_clicked,
        hasReply: !!p.hs_sales_email_last_replied,
        inSequence: p.hs_sequences_is_enrolled === 'true',
        sequenceName: p.hs_latest_sequence_enrolled || '',
        webTraffic: p.average_monthly_web_traffic || '',
        slName: p.sl_last_demo_name || '',
        slPct: p.sl_last_demo_completion_percent || '',
      };
      if (company) contactInfoMap[company] = info;
      const personalDomains = ['gmail.com','yahoo.com','hotmail.com','aol.com','outlook.com','icloud.com','protonmail.com'];
      if (domain && !personalDomains.includes(domain)) {
        contactInfoMap['_domain_' + domain] = info;
        uniqueDomains.add(domain);
      }
    }

    // Fetch company data by domain (batch)
    const companyInfoMap = {};
    const domainArr = [...uniqueDomains];
    for (let i = 0; i < domainArr.length; i += 50) {
      const batch = domainArr.slice(i, i + 50);
      try {
        const companies = await hsSearch(hsToken, 'companies', [{
          filters: [{ propertyName: 'domain', operator: 'IN', values: batch }],
        }], COMPANY_PROPS);
        for (const co of companies) {
          const cp = co.properties || {};
          const d = (cp.domain || '').toLowerCase();
          const n = (cp.name || '').toLowerCase();
          const info = {
            name: cp.name||'', industry: cp.industry||'', timezone: cp.company_time_zone||'',
            size: cp.company_size_bucket||'', revenue: cp.revenue_tier||'',
            traffic: cp.monthly_visitor_tier||'', demoPrep: cp.demo_prep_briefing||'',
            mainProducts: cp.main_products||'', targetCustomer: cp.target_customer_description||'',
            description: cp.description||'',
          };
          if (d) companyInfoMap[d] = info;
          if (n) companyInfoMap['_name_' + n] = info;
        }
      } catch(e) { console.error('Company batch fetch error:', e.message); }
    }
    console.log(`Sales preDemoData: ${Object.keys(companyInfoMap).length} companies matched`);

    // Map deals with properties
    const mappedDeals = deals.map(d => {
      const p = d.properties || {};
      return {
        id: d.id, dealname: p.dealname||'', dealstage: p.dealstage||'',
        demo_given__status: p.demo_given__status||'', date_demo_booked: p.date_demo_booked||'',
        hs_createdate: p.hs_createdate||'', createdate: p.createdate||'', hubspot_owner_id: p.hubspot_owner_id||'',
        utm_source: p.utm_source||'', utm_medium: p.utm_medium||'',
        utm_campaign: p.utm_campaign||'', utm_content: p.utm_content||'',
        amount: p.amount||'', brand_status: p.brand_status||'',
        demo_attendance_status: p.demo_attendance_status||'',
        demo_qualification_outcome: p.demo_qualification_outcome||'',
        rescheduled_meeting_date: p.rescheduled_meeting_date||'',
      };
    });

    return {
      mode: 'preDemoData', deals: mappedDeals, contactInfoMap, companyInfoMap,
      ownerMap, today: todayStr,
      meta: { generatedAt: new Date().toISOString(), dealCount: deals.length },
    };
  }

  if (mode === 'postDemoData') {
    // Fetch past deals: date_demo_booked OR rescheduled_meeting_date is in (today-90d, today)
    // (the second filter group catches deals originally booked outside the 90d window
    // but rescheduled INTO it — e.g. originally booked Jan 1, rescheduled to last week)
    const todayMs = String(new Date(todayStr + 'T00:00:00').getTime());
    const ninetyAgo = new Date(today);
    ninetyAgo.setDate(ninetyAgo.getDate() - 90);
    const ninetyAgoMs = String(ninetyAgo.getTime());
    const dealsRaw = await hsSearch(hsToken, 'deals', [
      { filters: [
        { propertyName: 'date_demo_booked', operator: 'GTE', value: ninetyAgoMs },
        { propertyName: 'date_demo_booked', operator: 'LT', value: todayMs },
      ]},
      { filters: [
        { propertyName: 'rescheduled_meeting_date', operator: 'GTE', value: ninetyAgoMs },
        { propertyName: 'rescheduled_meeting_date', operator: 'LT', value: todayMs },
      ]},
      { filters: [
        { propertyName: 'demo_attendance_status', operator: 'IN', values: ['No Show', 'Cancelled before demo'] },
        { propertyName: 'hs_createdate', operator: 'GTE', value: ninetyAgoMs },
        { propertyName: 'hs_createdate', operator: 'LT', value: todayMs },
      ]},
    ], ['date_demo_booked','dealname','dealstage','demo_given__status','hubspot_owner_id','amount',
         'utm_source','utm_medium','utm_campaign','utm_content','createdate','hs_createdate','brand_status',
         'disqualification_reason','demo_given_date','closedate',
         'demo_attendance_status','demo_qualification_outcome','rescheduled_meeting_date']);
    const deals = [...new Map(dealsRaw.map(d => [d.id, d])).values()]; // dedup across filter groups
    console.log(`Sales postDemoData: ${deals.length} past deals`);

    // Contacts: same 90-day window
    const contacts = await hsSearch(hsToken, 'contacts', [{
      filters: [
        { propertyName: 'date_demo_booked', operator: 'GTE', value: ninetyAgoMs },
        { propertyName: 'date_demo_booked', operator: 'LT', value: String(new Date('2027-01-01T00:00:00').getTime()) },
      ],
    }], SALES_CONTACT_PROPS);
    console.log(`Sales postDemoData: ${contacts.length} contacts`);

    const contactInfoMap = {};
    const uniqueDomains = new Set();
    for (const c of contacts) {
      const p = c.properties || {};
      const company = (p.company || '').trim().toLowerCase();
      const email = (p.email || '');
      const domain = email.includes('@') ? email.split('@')[1].toLowerCase() : '';
      const info = {
        contactId: c.id,
        name: ((p.firstname||'') + ' ' + (p.lastname||'')).trim(),
        website: p.website || '', aboutContact: p.role_at_company || '',
        lastOpen: p.hs_sales_email_last_opened || null,
        lastClick: p.hs_sales_email_last_clicked || null,
        lastReply: p.hs_sales_email_last_replied || null,
        hasOpen: !!p.hs_sales_email_last_opened, hasClick: !!p.hs_sales_email_last_clicked,
        hasReply: !!p.hs_sales_email_last_replied,
        inSequence: p.hs_sequences_is_enrolled === 'true',
        sequenceName: p.hs_latest_sequence_enrolled || '',
        webTraffic: p.average_monthly_web_traffic || '',
        slName: p.sl_last_demo_name || '',
        slPct: p.sl_last_demo_completion_percent || '',
      };
      if (company) contactInfoMap[company] = info;
      const personalDomains = ['gmail.com','yahoo.com','hotmail.com','aol.com','outlook.com','icloud.com','protonmail.com'];
      if (domain && !personalDomains.includes(domain)) {
        contactInfoMap['_domain_' + domain] = info;
        uniqueDomains.add(domain);
      }
    }

    // Company data
    const companyInfoMap = {};
    const domainArr = [...uniqueDomains];
    for (let i = 0; i < domainArr.length; i += 50) {
      const batch = domainArr.slice(i, i + 50);
      const companyResults = await hsSearch(hsToken, 'companies', [{
        filters: [{ propertyName: 'domain', operator: 'IN', values: batch }],
      }], ['domain','name','industry','company_time_zone','company_size_bucket','revenue_tier',
           'monthly_visitor_tier','demo_prep_briefing','main_products','target_customer_description','description']);
      for (const co of companyResults) {
        const cp = co.properties || {};
        const d = (cp.domain || '').toLowerCase();
        if (d) companyInfoMap[d] = {
          industry: cp.industry||'', timezone: cp.company_time_zone||'',
          size: cp.company_size_bucket||'', revenue: cp.revenue_tier||'',
          traffic: cp.monthly_visitor_tier||'', demoPrep: cp.demo_prep_briefing||'',
          mainProducts: cp.main_products||'', targetCustomer: cp.target_customer_description||'',
          description: cp.description||'',
        };
        const nm = (cp.name || '').trim().toLowerCase();
        if (nm) companyInfoMap['_name_' + nm] = companyInfoMap[d];
      }
    }

    const mappedDeals = deals.map(d => {
      const p = d.properties || {};
      return {
        id: d.id, dealname: p.dealname||'', dealstage: p.dealstage||'',
        demo_given__status: p.demo_given__status||'', date_demo_booked: p.date_demo_booked||'',
        hs_createdate: p.hs_createdate||'', createdate: p.createdate||'', hubspot_owner_id: p.hubspot_owner_id||'',
        utm_source: p.utm_source||'', utm_medium: p.utm_medium||'',
        amount: p.amount||'', brand_status: p.brand_status||'',
        disqualification_reason: p.disqualification_reason||'',
        demo_given_date: p.demo_given_date||'', closedate: p.closedate||'',
        demo_attendance_status: p.demo_attendance_status||'',
        demo_qualification_outcome: p.demo_qualification_outcome||'',
        rescheduled_meeting_date: p.rescheduled_meeting_date||'',
      };
    });

    return {
      mode: 'postDemoData', deals: mappedDeals, contactInfoMap, companyInfoMap,
      ownerMap, today: todayStr,
      meta: { generatedAt: new Date().toISOString(), dealCount: deals.length },
    };
  }

  return { error: 'Unknown mode: ' + mode };
}

// ── Slack changelog: request verification and event intake ──────────────────
//
// Step one of the changelog feed. Slack pushes a reaction event here the moment
// someone marks a message; this file verifies the request is genuinely Slack's
// and records what arrived. It deliberately does NOT yet fetch the message,
// summarise it or write a log entry — that lands once the Request URL is saved
// and we have confirmed real events are reaching the worker.
//
// The reaction that marks a message. Slack sends the emoji NAME without colons,
// identically whether it is a standard or a workspace-custom emoji, so this is a
// plain string match — with any ::skin-tone-N suffix stripped before comparing,
// which costs nothing and keeps the matcher correct if the trigger is ever
// changed to an emoji that has tone variants.
const SLACK_LOG_REACTION = 'wood';
const SLACK_EVT_KEY = 'slack_evt_recent_v1';
const SLACK_SIG_WINDOW_SEC = 300;

// Constant-time string compare. A plain === leaks, through its own timing, how
// much of a forged signature was correct, which is enough to reconstruct one
// byte at a time. The length check is not secret: these are fixed-length hex
// digests, so an attacker learns nothing from it.
function _slackEq(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string' || a.length !== b.length) return false;
  let d = 0;
  for (let i = 0; i < a.length; i++) d |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return d === 0;
}

// Verifies Slack's v0 signature over the RAW body. The body must be the exact
// bytes Slack sent — re-serialising a parsed object changes key order and
// whitespace and the signature will never match, which is why the route reads
// text() and parses afterwards rather than calling json().
async function slackVerify(raw, tsHeader, sigHeader, secret) {
  if (!secret) return { ok: false, why: 'SLACK_SIGNING_SECRET is not configured' };
  if (!tsHeader || !sigHeader) return { ok: false, why: 'missing Slack signature headers' };
  const ts = parseInt(tsHeader, 10);
  if (!isFinite(ts)) return { ok: false, why: 'unparseable timestamp' };
  // Slack signs the timestamp, so it cannot be forged — but without this a
  // captured request stays replayable for ever.
  const age = Math.abs(Math.floor(Date.now() / 1000) - ts);
  if (age > SLACK_SIG_WINDOW_SEC) return { ok: false, why: `timestamp ${age}s outside the ${SLACK_SIG_WINDOW_SEC}s window` };
  try {
    const enc = new TextEncoder();
    const key = await crypto.subtle.importKey('raw', enc.encode(secret),
      { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
    const mac = await crypto.subtle.sign('HMAC', key, enc.encode('v0:' + tsHeader + ':' + raw));
    const mine = 'v0=' + Array.from(new Uint8Array(mac))
      .map(b => b.toString(16).padStart(2, '0')).join('');
    return { ok: _slackEq(mine, sigHeader), why: 'signature mismatch' };
  } catch (e) {
    return { ok: false, why: 'verify threw: ' + (e && e.message) };
  }
}

// Records an event so the handshake can be confirmed without wrangler tail.
// Nothing here acts on the event yet; `matches` is the flag that will gate the
// capture step, surfaced now so we can see the reaction is being recognised.
async function slackRecordEvent(body, env) {
  const e = (body && body.event) || {};
  const rec = {
    at: Date.now(),
    eventId: body.event_id || '',
    type: e.type || '',
    reaction: String(e.reaction || '').replace(/::skin-tone-\d+$/, ''),
    user: e.user || '',
    channel: (e.item && e.item.channel) || e.channel || '',
    itemType: (e.item && e.item.type) || '',
    ts: (e.item && e.item.ts) || '',
    evTs: body.event_ts || e.event_ts || '',
  };
  rec.matches = (rec.type === 'reaction_added' || rec.type === 'reaction_removed')
    && rec.reaction === SLACK_LOG_REACTION && rec.itemType === 'message';
  console.log('slack event:', JSON.stringify(rec));
  if (!env.CONTENT_STORE) return;
  try {
    const prev = await env.CONTENT_STORE.get(SLACK_EVT_KEY, 'json');
    const list = Array.isArray(prev) ? prev : [];
    // Slack re-delivers anything it did not see a fast 200 for, reusing the same
    // event_id. Without this the same reaction is recorded several times.
    if (rec.eventId && list.some(x => x && x.eventId === rec.eventId)) return;
    list.unshift(rec);
    await env.CONTENT_STORE.put(SLACK_EVT_KEY, JSON.stringify(list.slice(0, 40)),
      { expirationTtl: 7 * 24 * 3600 });
  } catch (err) {
    console.error('slack event record failed:', err && err.message);
  }
}

// ── Slack changelog: capture ────────────────────────────────────────────────
//
// A wood reaction becomes a log entry. Everything here is driven by events, so it
// has to cope with a message of ANY age and with thread replies, neither of
// which a poll over conversations.history would ever see.
const SLACK_LOG_IDX = 'log_index_v1';
const SLACK_ERR_KEY = 'slack_err_recent_v1';
const SLACK_SWEEP_MAX = 12;
const SLACK_USER_KEY = 'slack_users_v1';
// Seed names only. The capture path has no channel allowlist — a reaction in any
// channel the bot sits in is logged — so this map exists purely so a known id
// renders as a name even if conversations.info is unavailable.
const SLACK_CH_NAMES = { C0A5366LG2D:'gtm', C0ADJP50GJE:'sessioninteractive', C0CBELQAZQA:'changelog',
                         C0BPCQWD00L:'virtualclinicians' };
const SLACK_CH_KEY = 'slack_channels_v1';

// Every call here is form-encoded. Slack documents x-www-form-urlencoded for the
// read methods this uses; a JSON body is accepted by some of them and rejected by
// others with a bare `invalid_arguments` that names neither the method's problem
// nor the offending field — which is precisely how the thread-reply capture died
// silently while top-level captures went through.
async function slackApi(method, params, env) {
  const form = new URLSearchParams();
  for (const k of Object.keys(params || {})) {
    const v = params[k];
    if (v !== undefined && v !== null) form.set(k, String(v));
  }
  const r = await fetch('https://slack.com/api/' + method, {
    method: 'POST',
    headers: { 'Content-Type':'application/x-www-form-urlencoded; charset=utf-8',
               Authorization: 'Bearer ' + env.SLACK_BOT_TOKEN },
    body: form.toString(),
  });
  const j = await r.json();
  if (!j.ok) {
    // A bare error code is not enough to act on. Slack puts the actionable part
    // in needed/provided for scope failures and in response_metadata elsewhere.
    const extra = [
      j.needed ? 'needed=' + j.needed : '',
      j.provided ? 'provided=' + j.provided : '',
      ((j.response_metadata && j.response_metadata.messages) || []).join('; '),
    ].filter(Boolean).join(' ');
    throw new Error(method + ': ' + (j.error || 'unknown') + (extra ? ' (' + extra + ')' : ''));
  }
  return j;
}

// Slack stores mentions and links as markup. Left raw, a summary comes back
// quoting <@U03DCGDJN8G|Irfan Alam> verbatim, so it is resolved before the
// model ever sees it.
function slackPlain(text) {
  return String(text || '')
    .replace(/<@([UW][A-Z0-9]+)\|([^>]+)>/g, '$2')
    .replace(/<#C[A-Z0-9]+\|([^>]+)>/g, '#$1')
    .replace(/<(https?:[^|>]+)\|([^>]+)>/g, '$2')
    .replace(/<(https?:[^>]+)>/g, '$1')
    .replace(/<!here>|<!channel>/g, '')
    .replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>')
    .replace(/[ \t]+/g, ' ').trim();
}

// Fetches the reacted message, and its thread parent when it is a reply.
// conversations.history only ever returns top-level messages, so a reply comes
// back empty there; conversations.replies accepts a REPLY's ts and returns the
// whole thread, which is how the parent is obtained in the same call.
// conversations.replies called with a REPLY's ts can come back holding only that
// reply and no parent. The parent is what carries the decision a reply like
// "great, im updating now" is confirming, so it is fetched from the message's own
// thread_ts rather than hoped for.
async function slackThreadParent(channel, msg, env) {
  const tt = msg && msg.thread_ts;
  if (!tt || tt === msg.ts) return null;
  try {
    const r = await slackApi('conversations.replies', { channel, ts: tt, limit: 1 }, env);
    const p = (r.messages || [])[0];
    return p && p.ts !== msg.ts ? p : null;
  } catch (e) { console.warn('slack thread parent:', e.message); return null; }
}

async function slackFetchForLog(channel, ts, env) {
  let msg = null;
  try {
    const h = await slackApi('conversations.history',
      { channel, latest: ts, oldest: ts, inclusive: true, limit: 1 }, env);
    const m = (h.messages || [])[0];
    if (m && m.ts === ts) msg = m;
  } catch (e) { console.warn('slack history lookup:', e.message); }
  let parent = null;
  if (!msg) {
    const r = await slackApi('conversations.replies', { channel, ts, limit: 100 }, env);
    const all = r.messages || [];
    msg = all.find(x => x && x.ts === ts);
    if (!msg) throw new Error('message ' + ts + ' not found in ' + channel);
    parent = all[0] && all[0].ts !== ts ? all[0] : null;
  }
  if (!parent) parent = await slackThreadParent(channel, msg, env);
  return { msg, parent, isReply: !!parent };
}

// Resolved from Slack and cached, so adding a channel to the changelog is an
// invite in Slack and nothing else. Falls back to the seed map and then to the
// raw id, because a missing name must never cost an entry.
async function slackChannelName(id, env) {
  if (!id) return '';
  if (SLACK_CH_NAMES[id]) return SLACK_CH_NAMES[id];
  let map = {};
  try { map = (await env.CONTENT_STORE.get(SLACK_CH_KEY, 'json')) || {}; } catch {}
  if (map[id]) return map[id];
  try {
    const c = await slackApi('conversations.info', { channel: id }, env);
    const nm = (c.channel && c.channel.name) || '';
    if (!nm) return id;
    map[id] = nm;
    await env.CONTENT_STORE.put(SLACK_CH_KEY, JSON.stringify(map), { expirationTtl: 30*24*3600 });
    return nm;
  } catch (e) {
    console.warn('slack conversations.info:', e.message);
    await slackRecordErr(id, 'conversations.info: ' + (e && e.message), env);
    return id;
  }
}

async function slackUserName(id, env) {
  if (!id) return '';
  let map = {};
  try { map = (await env.CONTENT_STORE.get(SLACK_USER_KEY, 'json')) || {}; } catch {}
  if (map[id]) return map[id];
  try {
    const u = await slackApi('users.info', { user: id }, env);
    const nm = (u.user && (u.user.real_name || u.user.name)) || id;
    map[id] = nm;
    await env.CONTENT_STORE.put(SLACK_USER_KEY, JSON.stringify(map), { expirationTtl: 30*24*3600 });
    return nm;
  } catch (e) {
    console.warn('slack users.info:', e.message);
    await slackRecordErr(id, 'users.info: ' + (e && e.message), env);
    return id;
  }
}

// A headline the model declined to write, taken from the summary instead. Used
// when the two-part format comes back malformed, and by the backfill for entries
// written before headlines existed.
function _slackDeriveHeadline(text) {
  let t = String(text || '').trim();
  const dot = t.indexOf('. ');
  if (dot > 0) t = t.slice(0, dot);
  t = t.replace(/\.$/, '').trim();
  if (t.length <= 52) return t;
  const cut = t.slice(0, 52), sp = cut.lastIndexOf(' ');
  return (sp > 20 ? cut.slice(0, sp) : cut).trim() + '\u2026';
}

// The model is asked for two labelled parts. It mostly complies, but a changelog
// that loses an entry because a label was missing is worse than one with a
// derived headline, so every malformed shape still yields something usable.
function _slackParseSummary(out) {
  const text = String(out || '');
  const hm = text.match(/^[ \t]*HEADLINE:[ \t]*(.+?)[ \t]*$/m);
  const sm = text.match(/^[ \t]*SUMMARY:[ \t]*([\s\S]+)$/m);
  let summary = sm ? sm[1].trim() : '';
  if (!summary) summary = text.replace(/^[ \t]*HEADLINE:.*$/m, '').trim();
  let headline = hm ? hm[1].trim() : '';
  if (!headline) headline = _slackDeriveHeadline(summary);
  headline = headline.replace(/^["'\u201c]+|["'\u201d]+$/g, '').replace(/\.$/, '').trim();
  return { headline, summary };
}

// One line, written once at capture and stored. The page never re-summarises:
// it would cost a call per view and the same entry could read differently on
// two loads. The prompt is deliberately anti-inventive — a changelog that
// embellishes is worse than one that is terse.
async function slackSummarize(text, parentText, env) {
  const ctx = parentText
    ? 'The message is a reply in a thread. Thread parent:\n"""' + parentText + '"""\n\nThe reply:\n"""' + text + '"""'
    : 'Message:\n"""' + text + '"""';
  const req = {
    model: 'claude-sonnet-5-5',
    // Sonnet 5.5 runs adaptive thinking whenever `thinking` is omitted. A
    // one-line changelog entry does not need it, and at a tight max_tokens the
    // thinking block ate the whole budget: responses came back as a lone
    // thinking block with stop_reason max_tokens and no text, or with the
    // sentence cut mid-clause. `between_tools` is how thinking is turned off on
    // this model — `{type:'disabled'}` is a 400 — and it is accepted only at
    // effort high or below, so the effort is pinned next to it. The ceiling is
    // generous on purpose; output is billed on what is actually produced.
    thinking: { type: 'between_tools' },
    output_config: { effort: 'low' },
    max_tokens: 400,
    system: 'You write entries for a company changelog. Given a Slack message, reply with '
      + 'EXACTLY two lines and nothing else:\n'
      + 'HEADLINE: <3 to 7 words naming the thing that changed. Sentence case. No trailing period.>\n'
      + 'SUMMARY: <ONE sentence of plain past tense saying what changed, shipped, broke or was decided.>\n'
      + 'Be concrete: name the feature, campaign, number or page involved. The headline must not '
      + 'simply repeat the first words of the summary — it names the subject, the summary gives the detail. '
      + 'Use ONLY what the message says — never infer a cause, a result or a next step that is not written. '
      + 'When the message is a thread reply, the decision usually sits in the parent and the reply only '
      + 'confirms it; describe the actual change, not the confirmation. '
      + 'No preamble, no bullet points, no quotes.',
    messages: [{ role: 'user', content: ctx }],
  };
  let why = '';
  for (let attempt = 0; attempt < 2; attempt++) {
    const res = await proxyAnthropicAI(req, env);
    if (res && res.error) throw new Error('summarise: ' + res.message);
    const out = ((res && res.content || []).map(c => c.text || '').join('') || '').trim();
    if (out) return _slackParseSummary(out);
    // Empty content is not an API error, so it arrives looking like success.
    // Record what the model actually returned before trying again.
    why = 'stop_reason=' + ((res && res.stop_reason) || 'none')
        + ' blocks=' + JSON.stringify(((res && res.content) || []).map(c => c && c.type));
  }
  throw new Error('summarise: empty response after 2 attempts (' + why + ')');
}

function slackLogKey(ms) {
  const d = new Date(ms);
  return 'log_' + d.getUTCFullYear() + '-' + String(d.getUTCMonth()+1).padStart(2,'0') + '_v1';
}

// Upsert by id, guarded on the event clock. Slack does not guarantee delivery
// order, and a remove/re-add pair one second apart can arrive inverted — which
// would delete an entry that should exist. Comparing event_ts rather than
// arrival time makes the outcome the same whichever order they land in.
async function slackLogWrite(entry, env) {
  const key = slackLogKey(entry.at);
  const list = (await env.CONTENT_STORE.get(key, 'json')) || [];
  const i = list.findIndex(x => x && x.id === entry.id);
  if (i >= 0 && parseFloat(list[i].evTs || 0) > parseFloat(entry.evTs || 0)) {
    console.log('slack log: ignoring out-of-order event for', entry.id);
    return;
  }
  if (i >= 0) list[i] = entry; else list.push(entry);
  list.sort((a, b) => parseFloat(b.ts) - parseFloat(a.ts));
  await env.CONTENT_STORE.put(key, JSON.stringify(list));
  const idx = (await env.CONTENT_STORE.get(SLACK_LOG_IDX, 'json')) || { months: {} };
  idx.months = idx.months || {};
  idx.months[key] = list.length;
  await env.CONTENT_STORE.put(SLACK_LOG_IDX, JSON.stringify(idx));
}

async function slackLogDelete(id, atMs, evTs, env) {
  const key = slackLogKey(atMs);
  const list = (await env.CONTENT_STORE.get(key, 'json')) || [];
  const i = list.findIndex(x => x && x.id === id);
  if (i < 0) return;
  if (parseFloat(list[i].evTs || 0) > parseFloat(evTs || 0)) {
    console.log('slack log: ignoring out-of-order removal for', id);
    return;
  }
  list.splice(i, 1);
  await env.CONTENT_STORE.put(key, JSON.stringify(list));
  const idx = (await env.CONTENT_STORE.get(SLACK_LOG_IDX, 'json')) || { months: {} };
  idx.months = idx.months || {};
  idx.months[key] = list.length;
  await env.CONTENT_STORE.put(SLACK_LOG_IDX, JSON.stringify(idx));
}

// A capture runs inside waitUntil, so a throw reaches no response and the only
// trace is a log line nobody is tailing. Keeping the last failures in KV is what
// makes a silent capture diagnosable after the fact.
async function slackRecordErr(id, message, env) {
  if (!env.CONTENT_STORE) return;
  try {
    const prev = await env.CONTENT_STORE.get(SLACK_ERR_KEY, 'json');
    const list = Array.isArray(prev) ? prev : [];
    list.unshift({ at: Date.now(), id, message: String(message || 'unknown').slice(0, 300) });
    await env.CONTENT_STORE.put(SLACK_ERR_KEY, JSON.stringify(list.slice(0, 25)));
  } catch (e) { console.warn('slack error log:', e && e.message); }
}

async function slackHandleReaction(body, env) {
  const e = (body && body.event) || {};
  const reaction = String(e.reaction || '').replace(/::skin-tone-\d+$/, '');
  if (reaction !== SLACK_LOG_REACTION) return;
  if (!e.item || e.item.type !== 'message') return;
  if (!env.SLACK_BOT_TOKEN) { console.warn('slack capture: SLACK_BOT_TOKEN not configured'); return; }
  const channel = e.item.channel, ts = e.item.ts;
  const id = channel + ':' + ts;
  const atMs = Math.round(parseFloat(ts) * 1000);
  const evTs = e.event_ts || body.event_ts || '0';
  try {
    if (e.type === 'reaction_removed') { await slackLogDelete(id, atMs, evTs, env); return; }
    const { msg, parent, isReply } = await slackFetchForLog(channel, ts, env);
    const raw = slackPlain(msg.text);
    const parentRaw = parent ? slackPlain(parent.text) : '';
    if (!raw && !parentRaw) {
      console.warn('slack capture: nothing to summarise for', id);
      await slackRecordErr(id, 'nothing to summarise — message carries no text', env);
      return;
    }
    let permalink = '';
    try { permalink = (await slackApi('chat.getPermalink', { channel, message_ts: ts }, env)).permalink || ''; }
    catch (err) { console.warn('slack permalink:', err.message); }
    const summarised = await slackSummarize(raw, parentRaw, env);
    const entry = {
      id, channel, ts, at: atMs,
      chName: await slackChannelName(channel, env),
      author: msg.user || '',
      authorName: await slackUserName(msg.user, env),
      permalink, raw, parentRaw, isReply,
      headline: summarised.headline,
      summary: summarised.summary,
      evTs, loggedAt: Date.now(), loggedBy: e.user || '', source: 'reaction',
    };
    await slackLogWrite(entry, env);
    console.log('slack log: captured', id, '—', entry.headline);
  } catch (err) {
    console.error('slack capture failed for', id, '—', err && err.message);
    await slackRecordErr(id, err && err.message, env);
  }
}

// A capture can die after the event was accepted — a Slack API hiccup, a missing
// scope, a summariser outage — and because the reaction is already in place,
// nothing ever retries it. The sweep re-runs any matched reaction whose entry is
// missing, using the diagnostic ring buffer as its worklist.
//
// This only recovers events that REACHED the worker and then failed downstream.
// Events Slack never delivered at all are a different gap, and need the trailing
// per-channel scan instead.
// Repairs entries captured by an earlier, more broken version of this code: a
// missing headline, and an author name left as a raw Slack id because users.info
// failed under the JSON body that also broke conversations.replies. Each entry is
// touched once — the conditions are both self-clearing.
async function slackBackfillEntries(env) {
  if (!env.CONTENT_STORE || !env.SLACK_BOT_TOKEN) return;
  const idx = (await env.CONTENT_STORE.get(SLACK_LOG_IDX, 'json')) || { months: {} };
  const keys = Object.keys(idx.months || {}).sort().reverse().slice(0, 3);
  let filled = 0;
  for (const key of keys) {
    const list = await env.CONTENT_STORE.get(key, 'json');
    if (!Array.isArray(list) || !list.length) continue;
    let touched = false;
    for (const e of list) {
      if (!e || filled >= SLACK_SWEEP_MAX) continue;
      let changed = false;
      if (!e.headline) {
        try {
          const s = await slackSummarize(e.raw || e.summary || '', e.parentRaw || '', env);
          e.headline = s.headline;
          if (s.summary) e.summary = s.summary;
        } catch (err) {
          // Settle for a derived headline rather than retrying forever on a
          // message the model will not summarise.
          e.headline = _slackDeriveHeadline(e.summary || '');
          await slackRecordErr(e.id, 'headline backfill: ' + (err && err.message), env);
        }
        changed = true;
      }
      // A raw id is what the page would otherwise have to hide.
      if (e.author && /^[UW][A-Z0-9]{6,}$/.test(String(e.authorName || ''))) {
        const nm = await slackUserName(e.author, env);
        if (nm && nm !== e.authorName) { e.authorName = nm; changed = true; }
      }
      if (e.channel && /^[CGD][A-Z0-9]{6,}$/.test(String(e.chName || ''))) {
        const cn = await slackChannelName(e.channel, env);
        if (cn && cn !== e.chName) { e.chName = cn; changed = true; }
      }
      if (changed) { touched = true; filled++; }
    }
    if (touched) await env.CONTENT_STORE.put(key, JSON.stringify(list));
  }
  if (filled) console.log('slack: repaired', filled, 'entr(ies)');
}

async function slackSweep(env) {
  if (!env.CONTENT_STORE || !env.SLACK_BOT_TOKEN) return;
  let evts = null;
  try { evts = await env.CONTENT_STORE.get(SLACK_EVT_KEY, 'json'); } catch {}
  if (!Array.isArray(evts) || !evts.length) return;

  // The buffer is newest-first, so the first sighting of a message is its latest
  // state. Collapsing to that keeps an added-then-removed reaction from being
  // resurrected by a replay of the older add.
  const latest = new Map();
  for (const e of evts) {
    if (!e || !e.matches || e.itemType !== 'message' || !e.channel || !e.ts) continue;
    const id = e.channel + ':' + e.ts;
    if (!latest.has(id)) latest.set(id, e);
  }

  let checked = 0, retried = 0;
  for (const [id, e] of latest) {
    if (e.type !== 'reaction_added') continue;
    if (checked >= SLACK_SWEEP_MAX) break;
    checked++;
    let list = null;
    try { list = await env.CONTENT_STORE.get(slackLogKey(Math.round(parseFloat(e.ts) * 1000)), 'json'); } catch {}
    if (Array.isArray(list) && list.some(x => x && x.id === id)) continue;
    // evTs was not recorded before this sweep existed. Arrival time sits within
    // milliseconds of the real event clock, and is only ever compared here
    // against an entry that is known to be absent.
    const evTs = e.evTs || String((e.at || Date.now()) / 1000);
    await slackHandleReaction({
      event: { type: 'reaction_added', reaction: SLACK_LOG_REACTION, user: e.user || '',
               item: { type: 'message', channel: e.channel, ts: e.ts }, event_ts: evTs },
    }, env);
    retried++;
  }
  if (retried) console.log('slack sweep: retried', retried, 'of', checked, 'matched reaction(s)');
}

// ─── Intranet homepage metrics (2026-12-04) ──────────────────────────────────
// Every 15 minutes (INTRANET_CRON) this worker sends the company intranet
// (frontrow-intranet, a separate Worker behind Cloudflare Access) a snapshot of
// finished company numbers for the stats bar on its homepage. The intranet
// never calls HubSpot, Recurly or Metabase itself. The contract is the intranet
// repo's docs/MARKETING_DASHBOARD_INTEGRATION.md:
//   POST {INTRANET_URL}/api/ingest/metrics, with the Access service token,
//   { generated_at, metrics: [{ key, value_display, value_numeric, unit, delta_pct, delta_label }] }
// All or nothing: one bad metric and the intranet saves none of them.
//
// The metrics are INTRANET_METRICS (Alex approved these eight on 2026-12-04).
// A key is permanent: the intranet files values under it, and a renamed key
// arrives there as a NEW metric, hidden until an admin names it and turns it on
// (Admin → Homepage metrics). To add a metric, add it to INTRANET_METRICS and
// to intranetPayload, deploy, then name it on the intranet. To drop one, hide
// it on the intranet first: a key that stops arriving keeps its last value.
//
//   * Every metric goes in every push. One whose source could not be read goes
//     as "—" with no numbers, so a stuck value cannot pass for a current one.
//     When nothing at all could be read, nothing is sent, and the intranet's
//     own "Data may be delayed" note takes over.
//   * generated_at is the OLDEST read behind the numbers, so a source serving
//     a last good copy ages the whole snapshot honestly. The one exception is
//     the Billing tab's copy (revenue growth): it covers complete months only
//     and is rebuilt once a day, so its age is not counted.
//   * Company-level numbers only: no brand names and no dollar amounts.
//   * Deltas are the relative change in percent (1 decimal), null when there is
//     nothing to compare against. delta_label is null whenever delta_pct is.
//
// Settings: INTRANET_URL and INTRANET_CLIENT_ID are wrangler.toml vars, and
// INTRANET_CLIENT_SECRET is a Worker secret (Alex sets it himself). The fetch
// needs the global_fetch_strictly_public compatibility flag: without it, a
// fetch to another Worker on this account fails with error 1042. Never use a
// service binding for this: it would skip Access, and the intranet accepts
// only the service token.
const INTRANET_CRON = '2,17,32,47 * * * *';   // = wrangler.toml [triggers], character for character
// Off the 20-minute ad warm's minutes (:00 :20 :40) on purpose: Cloudflare does
// not say what happens when two cron expressions match the same minute.
const INTRANET_METRICS = [
  { key: 'active_brands', unit: 'brands' },               // "Brand Partners": BD Tracker Active Brands + Pilot Brands (live + waiting to start), each brand once (Alex, 2026-12-11)
  { key: 'clinicians_in_network', unit: 'clinicians' },   // every clinician at an approved practice (Alex, 2026-12-15)
  { key: 'widget_views_total', unit: 'views' },           // every widget view since the data starts
  { key: 'widget_views_30d', unit: 'views' },             // widget views, last 30 complete days
  // Team metrics (2026-12-11): the keys the intranet's team pages suggest
  // (its docs/MARKETING_DASHBOARD_INTEGRATION.md, "Team metrics"). They arrive
  // hidden on the homepage; team pages follow them anyway.
  { key: 'demos_booked_mtd', unit: 'demos' },             // the Brand Dashboard's Demos Booked, this month
  { key: 'pilot_brands_active', unit: 'brands' },         // Pilot Brands: live + waiting to start (Brand Partners' pilot part)
  { key: 'pilot_conversion_pct', unit: 'percent' },       // paid pilots that ended in the last 90 days: % rolled over
  { key: 'clinician_signups_mtd', unit: 'clinicians' },   // the Clinician Dashboard's Sign Ups, this month
  { key: 'reviews_submitted_mtd', unit: 'reviews' },      // clinician reviews written (shared or approved), this month
  { key: 'reviews_total', unit: 'reviews' },              // clinician reviews written, all time
  { key: 'products_reviewed_total', unit: 'products' },   // products with at least one clinician review
  { key: 'widget_brands_live', unit: 'brands' },          // Brand Partners with a widget live, last 30 complete days
  { key: 'clinicianai_brands', unit: 'brands' },          // Brand Partners with ClinicianAI live, last 30 complete days
  { key: 'website_visitors_30d', unit: 'visitors' },      // the Brand Dashboard's Visitors (GA4), last 30 complete days
  { key: 'demo_click_rate_30d', unit: 'percent' },        // its demo clicks ÷ visitors, last 30 complete days
  // Added 2026-12-15, so no team page says "Coming soon".
  { key: 'clinicians_onboarded_mtd', unit: 'clinicians' },         // clinicians whose practice was approved this month (Clinicians in Network's rule)
  { key: 'brands_churned_90d', unit: 'brands' },                   // brands whose HubSpot deal churned in the last 90 days, less any that came back
  { key: 'clinicianai_conversations_30d', unit: 'conversations' }, // shopper chats with at least one question, last 30 complete days
  { key: 'invoices_on_time_pct', unit: 'percent' },                // Recurly invoices due last full month: % paid by the due day
  // Approved and built 2026-12-04, paused the same day, sent again from 2026-12-15.
  { key: 'brand_demos_goal_pct', unit: 'percent' },       // Regular Demos this month, % of the monthly goal
  { key: 'clinician_signups_goal_pct', unit: 'percent' }, // Clinician Sign Ups this month, % of the monthly goal
  { key: 'brands_signed_mtd', unit: 'brands' },           // Signed Brands this month (Growth Overview's count)
  { key: 'signed_per_demo_pct', unit: 'percent' },        // Signed ÷ Demos, last complete month (Growth Overview)
  { key: 'revenue_growth_pct', unit: 'percent' },         // invoiced revenue, last complete month vs the one before
];
// To pause a metric, move its line here: it is not sent and its read does not
// run. Keep the key exactly as it is (the intranet already knows it; a renamed
// key would arrive as a new hidden metric). A paused key keeps its last number
// on the intranet, which then goes out of date without saying so.
const INTRANET_METRICS_PAUSED = [];
// The monthly goals on the dashboard's goal bands (dashboard.html
// GOAL_BRAND_REGULAR_DEMOS and GOAL_CLINICIAN_SIGNUPS). Change both places
// together: tests/t_intranet.js fails when they differ.
const INTRANET_GOAL_REGULAR_DEMOS = 150;
const INTRANET_GOAL_CLINICIAN_SIGNUPS = 150;
// The intranet's own rules (its worker/metrics.js), checked here before
// sending, so a mistake is logged by name instead of coming back as a bare 400.
const INTRANET_KEY_RE = /^[a-z0-9][a-z0-9_.-]{0,63}$/;
const INTRANET_MAX_LEN = { value_display: 24, unit: 20, delta_label: 40 };
const INTRANET_USER_AGENT = 'frontrowmd-marketing-dashboard/1.0';   // workers.dev can refuse a request without one
const INTRANET_CACHE_SEC = 1800;                  // the reads this push owns; shared reads keep their own caches
const INTRANET_BILLING_REBUILD_SEC = 86400;       // the Billing tab copy: rebuilt at most once a day
const INTRANET_BILLING_MAX_AGE_SEC = 3 * 86400;   // any older and revenue growth goes out as "—"
const INTRANET_BILLING_RETRY_SEC = 4 * 3600;      // after a failed rebuild, the next try waits this long (not every push)
const INTRANET_BILLING_TRY = 'intranet_billing_try_v1';   // { t, error? }: the last rebuild this push started
// { 'YYYY-MM-DD': Brand Partners }, for its delta. v2 (2026-12-11): pilots
// joined the count, so v1's Active-Brands-only days are not compared with it.
const INTRANET_ACTIVE_HIST = 'intranet_active_hist_v2';
const INTRANET_ACTIVE_HIST_DAYS = 70;

// 'YYYY-MM-DD' moved by n days.
function intranetDay(day, n) { return fmt(new Date(Date.parse(day + 'T00:00:00Z') + n * 86400000)); }
// The same day last month, clamped to that month's length (Mar 31 → Feb 28),
// as computeWindows clamps the prior Month to Date window.
function intranetSameDayLastMonth(day) {
  const [y, m, d] = day.split('-').map(Number);
  const py = m === 1 ? y - 1 : y, pm = m === 1 ? 12 : m - 1;
  const last = new Date(Date.UTC(py, pm, 0)).getUTCDate();
  return py + '-' + String(pm).padStart(2, '0') + '-' + String(Math.min(d, last)).padStart(2, '0');
}
const intranetRound1 = v => { const r = Math.round(v * 10) / 10; return r === 0 ? 0 : r; };   // never -0
// Relative change in percent, 1 decimal; null without a base to compare against.
function intranetDelta(cur, base) {
  if (!Number.isFinite(cur) || !Number.isFinite(base) || base <= 0) return null;
  return intranetRound1((cur - base) / base * 100);
}
// 1742 → '1,742'
function intranetCount(n) { return String(Math.round(n)).replace(/\B(?=(\d{3})+(?!\d))/g, ','); }
// 878779355 → '878.8M', 1.2e9 → '1.2B', 12345 → '12.3K'; under 10,000 a plain count.
// The 0.99995 keeps 999,960,000 from reading '1000.0M'.
function intranetBig(n) {
  for (const [u, s] of [[1e9, 'B'], [1e6, 'M'], [1e3, 'K']]) {
    if (n >= u * 0.99995 && (u > 1e3 || n >= 1e4)) return (n / u).toFixed(1) + s;
  }
  return intranetCount(n);
}
const intranetPct = v => Math.round(v) + '%';   // 27.3 → '27%' (the dashboard's own rounding)
function intranetSignedPct(v) { const r = intranetRound1(v); return (r > 0 ? '+' : '') + r.toFixed(1) + '%'; }   // 6.1 → '+6.1%'

// The push's body from what intranetGather read. Pure, so the tests can check
// every key, length and type. Each r.<source> is null when that source could
// not be read; asOf is when the numbers were read from their sources.
function intranetPayload(r, asOf) {
  r = r || {};
  const got = {};
  const put = (key, numeric, display, delta, label) => {
    got[key] = { value_display: display, value_numeric: numeric, delta_pct: delta, delta_label: delta == null ? null : label };
  };
  const a = r.active;
  if (a && Number.isFinite(a.n)) put('active_brands', a.n, intranetCount(a.n), intranetDelta(a.n, a.prev), 'vs same day last month');
  const c = r.clinicians;
  if (c && Number.isFinite(c.n)) put('clinicians_in_network', c.n, intranetCount(c.n), intranetDelta(c.n, c.n30), 'vs 30 days ago');
  const w = r.widgets;
  if (w && Number.isFinite(w.total)) put('widget_views_total', w.total, intranetBig(w.total), intranetDelta(w.total, w.totalBefore), 'vs 30 days ago');
  if (w && Number.isFinite(w.last30)) put('widget_views_30d', w.last30, intranetBig(w.last30), intranetDelta(w.last30, w.prev30), 'vs prior 30 days');
  if (a && Number.isFinite(a.pilots)) put('pilot_brands_active', a.pilots, intranetCount(a.pilots), null, null);
  const cv = a && a.conv;   // no pilot ended in the window: no rate to send
  if (cv && cv.ended > 0) {
    const p = cv.converted / cv.ended * 100;
    const pp = cv.prevEnded > 0 ? cv.prevConverted / cv.prevEnded * 100 : null;
    put('pilot_conversion_pct', intranetRound1(p), intranetPct(p), intranetDelta(p, pp), 'vs prior 90 days');
  }
  const d = r.demos;
  if (d && Number.isFinite(d.booked)) put('demos_booked_mtd', d.booked, intranetCount(d.booked), intranetDelta(d.booked, d.bookedPrior), 'vs same days last month');
  const su = r.signups;
  if (su && Number.isFinite(su.cur)) put('clinician_signups_mtd', su.cur, intranetCount(su.cur), intranetDelta(su.cur, su.prior), 'vs same days last month');
  const rv = r.reviews;
  if (rv && Number.isFinite(rv.mtd)) put('reviews_submitted_mtd', rv.mtd, intranetCount(rv.mtd), intranetDelta(rv.mtd, rv.mtdPrior), 'vs same days last month');
  if (rv && Number.isFinite(rv.total)) put('reviews_total', rv.total, intranetBig(rv.total), intranetDelta(rv.total, rv.total30), 'vs 30 days ago');
  if (rv && Number.isFinite(rv.products)) put('products_reviewed_total', rv.products, intranetBig(rv.products), intranetDelta(rv.products, rv.products30), 'vs 30 days ago');
  const wb = r.widgetBrands;
  if (wb && Number.isFinite(wb.live)) put('widget_brands_live', wb.live, intranetCount(wb.live), null, null);
  if (wb && Number.isFinite(wb.cai)) put('clinicianai_brands', wb.cai, intranetCount(wb.cai), null, null);
  const web = r.web;
  if (web && web.users > 0) {
    put('website_visitors_30d', web.users, intranetBig(web.users), intranetDelta(web.users, web.prevUsers), 'vs prior 30 days');
    const p = web.clicks / web.users * 100;
    const pp = web.prevUsers > 0 && Number.isFinite(web.prevClicks) ? web.prevClicks / web.prevUsers * 100 : null;
    put('demo_click_rate_30d', intranetRound1(p), intranetRound1(p).toFixed(1) + '%', intranetDelta(p, pp), 'vs prior 30 days');
  }
  const ob = r.onboarded;
  if (ob && Number.isFinite(ob.mtd)) put('clinicians_onboarded_mtd', ob.mtd, intranetCount(ob.mtd), intranetDelta(ob.mtd, ob.mtdPrior), 'vs same days last month');
  const ch = r.churned;
  if (ch && Number.isFinite(ch.n)) put('brands_churned_90d', ch.n, intranetCount(ch.n), intranetDelta(ch.n, ch.prev), 'vs prior 90 days');
  const cc = r.chats;
  if (cc && Number.isFinite(cc.last30)) put('clinicianai_conversations_30d', cc.last30, intranetBig(cc.last30), intranetDelta(cc.last30, cc.prev30), 'vs prior 30 days');
  const iv = r.invoices;   // no invoice due in the month: no rate to send
  if (iv && iv.due > 0 && Number.isFinite(iv.onTime)) {
    const p = iv.onTime / iv.due * 100;
    const pp = iv.prevDue > 0 ? iv.prevOnTime / iv.prevDue * 100 : null;
    put('invoices_on_time_pct', intranetRound1(p), intranetPct(p), intranetDelta(p, pp), 'vs prior month');
  }
  const goal = (key, x, target) => {
    if (!x || !Number.isFinite(x.cur)) return;
    const p = x.cur / target * 100;
    put(key, intranetRound1(p), intranetPct(p), intranetDelta(x.cur, x.prior), 'vs same days last month');
  };
  goal('brand_demos_goal_pct', r.demos, INTRANET_GOAL_REGULAR_DEMOS);
  goal('clinician_signups_goal_pct', r.signups, INTRANET_GOAL_CLINICIAN_SIGNUPS);
  const s = r.signed;
  if (s && Number.isFinite(s.cur)) put('brands_signed_mtd', s.cur, intranetCount(s.cur), intranetDelta(s.cur, s.prior), 'vs same days last month');
  const q = r.rate;   // the last complete month and the one before
  if (q && Number.isFinite(q.signed) && q.demos > 0) {
    const p = q.signed / q.demos * 100;
    const pp = (Number.isFinite(q.prevSigned) && q.prevDemos > 0) ? q.prevSigned / q.prevDemos * 100 : null;
    put('signed_per_demo_pct', intranetRound1(p), intranetPct(p), intranetDelta(p, pp), 'vs prior month');
  }
  const v = r.revenue;   // net invoiced: the last complete month and the one before
  if (v && Number.isFinite(v.inv) && v.prevInv > 0) {
    const g = (v.inv - v.prevInv) / v.prevInv * 100;
    put('revenue_growth_pct', intranetRound1(g), intranetSignedPct(g), null, null);
  }
  const metrics = INTRANET_METRICS.map(m => Object.assign({ key: m.key },
    got[m.key] || { value_display: '—', value_numeric: null, delta_pct: null, delta_label: null }, { unit: m.unit }));
  return { generated_at: new Date(asOf).toISOString(), metrics };
}

// The intranet's checks on a push (cleanIngest in its worker/metrics.js), as a
// list of every problem; empty means it would be accepted.
function intranetProblems(body) {
  const list = body && body.metrics;
  if (!Array.isArray(list) || list.length < 1 || list.length > 50) return ['send 1 to 50 metrics'];
  const out = [];
  if (body.generated_at != null && (typeof body.generated_at !== 'string' || isNaN(Date.parse(body.generated_at)))) out.push('generated_at is not an ISO 8601 time');
  const seen = new Set();
  list.forEach((m, i) => {
    const name = (m && typeof m.key === 'string' && m.key) || ('metrics[' + i + ']');
    if (!m || typeof m !== 'object' || Array.isArray(m)) { out.push(name + ': not an object'); return; }
    if (typeof m.key !== 'string' || !INTRANET_KEY_RE.test(m.key)) out.push(name + ': key must be 1 to 64 of a-z 0-9 . _ - starting with a letter or number');
    else if (seen.has(m.key)) out.push(name + ': key sent twice');
    seen.add(m.key);
    ['value_numeric', 'delta_pct'].forEach(f => {
      if (m[f] != null && !(typeof m[f] === 'number' && Number.isFinite(m[f]))) out.push(name + ': ' + f + ' must be a number or null');
    });
    Object.keys(INTRANET_MAX_LEN).forEach(f => {
      if (m[f] != null && (typeof m[f] !== 'string' || m[f].length > INTRANET_MAX_LEN[f])) out.push(name + ': ' + f + ' must be text of ' + INTRANET_MAX_LEN[f] + ' characters or fewer');
    });
    if (m.value_display == null && m.value_numeric == null) out.push(name + ': no value');
  });
  return out;
}

// Brand Partners' history: one value per day (that day's latest), 70 days, so
// the delta can compare with the same day last month. Nothing else keeps a
// past count, so the delta stays null for the first month.
function intranetActiveHistory(hist, today, n) {
  const keep = intranetDay(today, -INTRANET_ACTIVE_HIST_DAYS);
  const out = {};
  Object.keys(hist || {}).forEach(d => { if (/^\d{4}-\d{2}-\d{2}$/.test(d) && d >= keep && d < today && Number.isFinite(hist[d])) out[d] = hist[d]; });
  if (Number.isFinite(n)) out[today] = n;
  const prev = out[intranetSameDayLastMonth(today)];
  return { hist: out, prev: prev == null ? null : prev };
}

// ── the reads ──
// Each returns its figures with asOf (when they were read from the source) or
// throws; intranetGather logs a failure and carries on with the rest.

// Brand Partners, sent as active_brands (Alex, 2026-12-11): the BD Tracker's
// Active Brands + Pilot Brands (live + waiting to start), each brand once
// (bdBrandPartners over the app brand book, as section 01 reads it). Kept 30
// minutes because the push runs every 15. Until 2026-12-11 it was Active
// Brands alone, read through the chat's BD Tracker summary.
async function intranetActiveBrands(env, today) {
  const s = await kvCachedFetch(env, 'intranet_active_v3_' + today, INTRANET_CACHE_SEC, async () => {
    const app = await fetchBdApp(env, { lite: true });
    if (!app || !app.brands || !app.brands.length) throw new Error('the BD Tracker brand book came back empty');
    const p = bdBrandPartners(app.brands, app.meta, true);
    p.conv = intranetPilotConversion(app.brands, today);
    console.log('intranet push: Brand Partners ' + p.n + ' = ' + p.active + ' active + ' + p.pilotsLive + ' live pilots + '
      + p.pilotsWaiting + ' waiting to start - ' + p.overlap + ' counted in both' + (p.recurly ? '' : ' (Recurly not read: the app’s active state)'));
    return Object.assign(p, { asOf: (app.meta && app.meta.generatedAt) || new Date().toISOString() });
  });
  if (!s || !Number.isFinite(s.n)) throw new Error('the BD Tracker brand book could not be read');
  let hist = {};
  try { kvOp(); hist = (await env.CONTENT_STORE.get(INTRANET_ACTIVE_HIST, 'json')) || {}; } catch (_) { hist = {}; }
  // Only a count on Recurly's basis goes into the history: when Recurly could
  // not be read the book falls back to the app's own active state, a different
  // basis that would skew next month's delta.
  const h = intranetActiveHistory(hist, today, s.recurly ? s.n : null);
  if (s.recurly) {
    try { kvOp(); await env.CONTENT_STORE.put(INTRANET_ACTIVE_HIST, JSON.stringify(h.hist)); }
    catch (e) { console.warn('intranet push: Brand Partners history not saved —', e && e.message); }
  }
  // pilots, conv, ids and cos ride along for pilot_brands_active,
  // pilot_conversion_pct, the widget brand counts and the churned brands.
  return { n: s.n, prev: h.prev, asOf: s.asOf, pilots: s.pilotsLive + s.pilotsWaiting, conv: s.conv || null, ids: s.ids || [], cos: s.cos || [] };
}

// Pilot conversion (pilot_conversion_pct, 2026-12-11): of the paid pilots that
// ENDED in the window (rolled over, opted out or canceled: the brand book's
// pilotHist `to`, an Eastern day), the share that rolled over. A rolled-over
// pilot is a paying customer (Alex, 2026-11-11, the BD Tracker's rule). The
// same brands as Pilot Brands: test accounts and demo/test names left out.
// The 90 days through today, and the 90 before them for the delta.
function intranetPilotConversion(brands, today) {
  const a = intranetDay(today, -90), b = intranetDay(today, -180);
  const o = { ended: 0, converted: 0, prevEnded: 0, prevConverted: 0 };
  for (const x of brands || []) {
    if (_baIsTest(x) || /(demo|test)/i.test(String(x.name || ''))) continue;
    for (const p of x.pilotHist || []) {
      const d = String(p.to || '').slice(0, 10);
      if (!/^\d{4}-\d{2}-\d{2}$/.test(d) || d > today || d <= b) continue;
      const won = p.status === 'rolled_over';
      if (d > a) { o.ended++; if (won) o.converted++; }
      else { o.prevEnded++; if (won) o.prevConverted++; }
    }
  }
  return o;
}

// Brand Partners with a widget live (widget_brands_live) and with ClinicianAI
// live (clinicianai_brands). "Live" is the Billing tab's rule (BD_WF_WIDGET_SQL):
// a widget type is live on a day it had 10+ viewers. Here, on any day of the
// last 30 complete days; any widget type for the first, ClinicianAI's gpt
// widgets for the second. Counted among today's Brand Partners (`ids`: app
// brand ids, which the usage table's brand_id is). `y` is fmt() output.
function intranetWidgetBrandsSql(from, y) {
  return `select brand_id::varchar as brand_key, max(iff(usage_type like 'widget_view:gpt%', 1, 0)) as cai
from analytics_production.intermediate.int_daily_widget_usage
where usage_type like 'widget_view:%' and users >= 10 and day >= '${from}'::date and day <= '${y}'::date
group by 1`;
}
async function intranetWidgetBrands(env, ids) {
  const y = fmt(yesterdayET()), from = intranetDay(y, -29);
  const d = await kvCachedFetch(env, 'intranet_wbrands_v1_' + y, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const rows = await mbQuery(env, intranetWidgetBrandsSql(from, y));
    if (!rows.length) throw new Error('no live widgets came back');
    return { live: rows.map(x => String(x.BRAND_KEY)), cai: rows.filter(x => Number(x.CAI) === 1).map(x => String(x.BRAND_KEY)), asOf: t0 };
  });
  if (!d || !Array.isArray(d.live)) throw new Error('the live widget query failed');
  const partner = new Set((ids || []).map(String));
  if (!partner.size) throw new Error('no Brand Partners to count');
  return { live: d.live.filter(k => partner.has(k)).length, cai: d.cai.filter(k => partner.has(k)).length, asOf: d.asOf };
}

// Clinician reviews: the Brand Category Dashboard's "reviews written" (its All
// categories view, SKN_MB_SQL_T 'reviewed'): notes shared or approved on any
// product, dated by CREATED_AT in Eastern time. Snowflake's nightly copy runs
// through yesterday, so this month counts the 1st to yesterday and last month
// the same days. Products reviewed = products with at least one. "30 days
// ago" = as the counts stood then, for the all-time deltas. The dates are
// always fmt() / intranetDay() output, never request input.
function intranetReviewsSql(cf, ct, pf, pt, ago) {
  return `with n as (select n.HEALTH_BRAND_PRODUCT_ID pid, convert_timezone('UTC', 'America/New_York', n.CREATED_AT)::date d
  from STAGING.STG_NOTES n join STAGING.STG_PRODUCTS p on p.ID = n.HEALTH_BRAND_PRODUCT_ID
  where n.STATUS in ('shared', 'approved'))
select count(*) as total, sum(iff(d <= '${ago}'::date, 1, 0)) as total_30d_ago,
  sum(iff(d >= '${cf}'::date and d <= '${ct}'::date, 1, 0)) as mtd,
  sum(iff(d >= '${pf}'::date and d <= '${pt}'::date, 1, 0)) as mtd_prior,
  count(distinct pid) as products, count(distinct iff(d <= '${ago}'::date, pid, null)) as products_30d_ago
from n`;
}
async function intranetReviews(env, w, today) {
  const d = await kvCachedFetch(env, 'intranet_reviews_v1_' + today, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const y = intranetDay(today, -1);
    const sql = intranetReviewsSql(w.current.from, y, w.prior.from, intranetDay(w.prior.to, -1), intranetDay(y, -30));
    const x = (await mbQuery(env, sql))[0] || {};
    const o = { total: Number(x.TOTAL), total30: Number(x.TOTAL_30D_AGO), mtd: Number(x.MTD), mtdPrior: Number(x.MTD_PRIOR),
      products: Number(x.PRODUCTS), products30: Number(x.PRODUCTS_30D_AGO), asOf: t0 };
    if (!(o.total > 0)) throw new Error('no reviews came back');
    return o;
  });
  if (!d) throw new Error('the reviews query failed');
  return d;
}

// Website visitors and demo clicks over the last 30 complete days and the 30
// before: the Brand Dashboard's Visitors (GA4 users) and Demo clicks (its
// click_schedule_demo_button conversion), read the way /api/data reads them
// (fetchGA4 + processGA4). The rate is the funnel's: clicks ÷ visitors.
// windsorFetch answers a failure with no rows, so zero visitors is a failed read.
async function intranetWebsite(env) {
  if (!env.WINDSOR_API_KEY) throw new Error('Windsor is not configured');
  const y = fmt(yesterdayET());
  const d = await kvCachedFetch(env, 'intranet_web_v1_' + y, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const cur = processGA4(await fetchGA4(env.WINDSOR_API_KEY, intranetDay(y, -29), y));
    if (!(cur.users > 0)) throw new Error('GA4 returned no visitors');
    const prev = processGA4(await fetchGA4(env.WINDSOR_API_KEY, intranetDay(y, -59), intranetDay(y, -30)));
    const ok = prev.users > 0;
    return { users: cur.users, clicks: cur.demoClicks, prevUsers: ok ? prev.users : null, prevClicks: ok ? prev.demoClicks : null, asOf: t0 };
  });
  if (!d) throw new Error('the GA4 read failed');
  return d;
}

// Widget impressions: every widget view (sticker, quant, brand, ClinicianAI,
// reviews, analysis) in the warehouse's daily widget usage table, which starts
// 2025-12-01 and fills in during the day, so only complete days count, through
// yesterday. `y` is always fmt() output, never request input.
function intranetWidgetSql(y) {
  return `select
  sum(iff(day <= '${y}'::date, views, 0)) as total,
  sum(iff(day <= dateadd(day, -30, '${y}'::date), views, 0)) as total_before,
  sum(iff(day > dateadd(day, -30, '${y}'::date) and day <= '${y}'::date, views, 0)) as last30,
  sum(iff(day > dateadd(day, -60, '${y}'::date) and day <= dateadd(day, -30, '${y}'::date), views, 0)) as prev30,
  to_char(max(day), 'YYYY-MM-DD') as last_day
from analytics_production.marts.fct_daily_widget_usage
where usage_type like 'widget_view:%'`;
}
async function intranetWidgetViews(env) {
  const y = fmt(yesterdayET());
  const d = await kvCachedFetch(env, 'intranet_widgets_v1_' + y, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const x = (await mbQuery(env, intranetWidgetSql(y)))[0] || {};
    const o = { total: Number(x.TOTAL), totalBefore: Number(x.TOTAL_BEFORE), last30: Number(x.LAST30), prev30: Number(x.PREV30),
      lastDay: String(x.LAST_DAY || ''), asOf: t0 };
    if (!(o.total > 0)) throw new Error('no widget views came back');
    return o;
  });
  if (!d) throw new Error('the widget views query failed');
  // When the warehouse has not reached yesterday yet, the figures stop short,
  // and the snapshot is only as current as the last day the table has.
  if (d.lastDay && d.lastDay < y) return Object.assign({}, d, { asOf: new Date(toMsET(d.lastDay, true)).toISOString() });
  return d;
}

// Clinicians in Network (Alex, 2026-12-15: "use Approved practices count"):
// every clinician at an approved practice, counted as the app's share count
// counts them. A practice is in when its account is active, its practice size
// is not 0 and it is approved: a virtual practice, or any that joined since
// Feb 11, 2026, once its extra form is done (credential approval stamps it).
// Practices from before May 2026 count their practice size, newer ones their
// signed clinicians. The share count's two waiting rules are left out: the 5
// days after approval, and the 5 store visitors a practice from Dec 2, 2026 on
// needs. 2026-12-15: 4,233 at 2,153 practices, 3,214 of them in office.
// It replaced "sign-up or active" (clinicians with their own record: 2,516).
// "30 days ago" = the practices approved by then at today's size, plus any
// removed since. One switched off without being removed has no date, so it is
// in neither figure. One row, counts only.
const INTRANET_CLINICIANS_SQL = `with o as (select u.status, u.discarded_at,
    iff(pp.created_at >= '2026-05-01', coalesce(pp.signed_clinician_count, 0), pp.providers_part_of_practice) as clinicians,
    greatest(u.created_at, pp.created_at,
      iff(pp.channel = 'virtual' or pp.created_at >= '2026-02-11', pp.extra_form_completed_at, pp.created_at)) as since
    from staging.stg_provider_profiles pp join staging.stg_users u on u.role_type = 'Provider' and u.role_id = pp.provider_id
    where pp.providers_part_of_practice <> 0
      and (pp.extra_form_completed_at is not null or (pp.created_at < '2026-02-11' and pp.channel <> 'virtual')))
select sum(iff(discarded_at is null and status = 'active', clinicians, 0)) as n,
  sum(iff(since <= dateadd(day, -30, sysdate()) and ((discarded_at is null and status = 'active')
    or (discarded_at > dateadd(day, -30, sysdate()) and status <> 'test')), clinicians, 0)) as n_30d_ago from o`;
async function intranetClinicians(env, today) {
  const d = await kvCachedFetch(env, 'intranet_clinicians_v2_' + today, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const x = (await mbQuery(env, INTRANET_CLINICIANS_SQL))[0] || {};
    const o = { n: Number(x.N), n30: Number(x.N_30D_AGO), asOf: t0 };
    if (!(o.n > 0)) throw new Error('no clinicians came back');
    return o;
  });
  if (!d) throw new Error('the clinicians query failed');
  return d;
}

// Clinicians onboarded this month (clinicians_onboarded_mtd, 2026-12-15):
// clinicians at practices APPROVED this month, by Clinicians in Network's rule
// (credential approval stamps the extra form), so these are the clinicians that
// count grew by. Dated by the approval, Eastern time. The copy is nightly, so
// the 1st to yesterday, and the same days last month. The dates in this and the
// next three queries are always fmt() / intranetDay() output.
function intranetOnboardedSql(cf, ct, pf, pt) {
  return `with o as (select iff(pp.created_at >= '2026-05-01', coalesce(pp.signed_clinician_count, 0), pp.providers_part_of_practice) as clinicians,
    convert_timezone('UTC', 'America/New_York', greatest(u.created_at, pp.created_at, pp.extra_form_completed_at))::date as d
    from staging.stg_provider_profiles pp join staging.stg_users u on u.role_type = 'Provider' and u.role_id = pp.provider_id
    where pp.providers_part_of_practice <> 0 and pp.extra_form_completed_at is not null and u.status <> 'test')
select count(*) as practices, coalesce(sum(iff(d >= '${cf}'::date and d <= '${ct}'::date, clinicians, 0)), 0) as mtd,
  coalesce(sum(iff(d >= '${pf}'::date and d <= '${pt}'::date, clinicians, 0)), 0) as mtd_prior from o`;
}
async function intranetOnboarded(env, w, today) {
  const d = await kvCachedFetch(env, 'intranet_onboarded_v1_' + today, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const x = (await mbQuery(env, intranetOnboardedSql(w.current.from, intranetDay(today, -1), w.prior.from, intranetDay(w.prior.to, -1))))[0] || {};
    if (!(Number(x.PRACTICES) > 0)) throw new Error('no approved practices came back');
    return { mtd: Number(x.MTD), mtdPrior: Number(x.MTD_PRIOR), asOf: t0 };
  });
  if (!d) throw new Error('the onboarded clinicians query failed');
  return d;
}

// Brands lost (brands_churned_90d, 2026-12-15): brands whose HubSpot deal sits
// in a churn stage with a Pause/Churn Date in the last 90 days, one per HubSpot
// company, less any that is a Brand Partner again today (`cos`). HubSpot's date
// and not the app's: the app stamps the day someone closed the brand's record,
// often weeks later and many at once, so the BD Tracker's Churn tab, which
// reads the app, shows more for the same days (2026-12-15: 85 there, 64 here;
// all 16 it put on Dec 1 left earlier). A churned deal with no date is not
// counted (44, none signed since June). Company ids only, no names.
function intranetChurnedSql(a, b, today) {
  return `select distinct coalesce(property_hs_primary_associated_company::number, -deal_id)::varchar as co,
  iff(convert_timezone('UTC', property_pausechurn_date)::date > '${a}'::date, 1, 0) as cur
from staging.stg_hubspot_deals
where not coalesce(is_deleted, false) and deal_pipeline_stage_id in (${SIGN_BOOK_CHURN_STAGES.map(x => `'${x}'`).join(', ')})
  and convert_timezone('UTC', property_pausechurn_date)::date > '${b}'::date
  and convert_timezone('UTC', property_pausechurn_date)::date <= '${today}'::date`;
}
async function intranetChurned(env, cos, today) {
  const d = await kvCachedFetch(env, 'intranet_churned_v1_' + today, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const rows = await mbQuery(env, intranetChurnedSql(intranetDay(today, -90), intranetDay(today, -180), today));
    if (!rows.length) throw new Error('no churned deals came back');
    const of = c => rows.filter(x => Number(x.CUR) === c).map(x => String(x.CO));
    return { cur: of(1), prev: of(0), asOf: t0 };
  });
  if (!d || !Array.isArray(d.cur)) throw new Error('the churned deals query failed');
  const back = new Set((cos || []).map(String));
  if (!back.size) throw new Error('no Brand Partners to check against');
  const lost = l => l.filter(c => !back.has(c)).length;
  return { n: lost(d.cur), prev: lost(d.prev), asOf: d.asOf };
}

// ClinicianAI conversations (clinicianai_conversations_30d, 2026-12-15): the
// app's chats in which the shopper asked at least one question, on a partner
// brand's widget, over the last 30 complete days and the 30 before. Test mode
// and FrontrowMD's own demo brand are out. Counts only: no message is read.
function intranetChatsSql(y) {
  return `with c as (select convert_timezone('UTC', 'America/New_York', c.created_at)::date as d
  from staging.stg_chats c join staging.stg_widgets w on w.id = c.widget_id
    left join staging.stg_products p on p.id = w.health_brand_product_id
    left join staging.stg_bundles u on u.id = w.bundle_id
    join staging.stg_brands b on b.id = coalesce(w.health_brand_id, p.health_brand_id, u.health_brand_id)
  where not coalesce(c.test_mode, false) and b.is_partner and not coalesce(b.demo, false)
    and c.created_at >= dateadd(day, -62, '${y}'::date)
    and exists (select 1 from staging.stg_messages m where m.chat_id = c.id and m.role = 'user'))
select sum(iff(d > dateadd(day, -30, '${y}'::date) and d <= '${y}'::date, 1, 0)) as last30,
  sum(iff(d > dateadd(day, -60, '${y}'::date) and d <= dateadd(day, -30, '${y}'::date), 1, 0)) as prev30,
  to_char(max(d), 'YYYY-MM-DD') as last_day from c`;
}
async function intranetChats(env) {
  const y = fmt(yesterdayET());
  const d = await kvCachedFetch(env, 'intranet_chats_v1_' + y, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const x = (await mbQuery(env, intranetChatsSql(y)))[0] || {};
    const o = { last30: Number(x.LAST30), prev30: Number(x.PREV30), lastDay: String(x.LAST_DAY || ''), asOf: t0 };
    if (!(o.last30 > 0)) throw new Error('no conversations came back');
    return o;
  });
  if (!d) throw new Error('the conversations query failed');
  // As for widget views: a copy that stops short is only as current as its last day.
  if (d.lastDay && d.lastDay < y) return Object.assign({}, d, { asOf: new Date(toMsET(d.lastDay, true)).toISOString() });
  return d;
}

// Invoices paid on time (invoices_on_time_pct, 2026-12-15): of the Recurly
// invoices that came due in the last full month, the share paid on or before
// the due DAY, Eastern time. By the day because Recurly charges a card minutes
// after the due time. Still unpaid, failed and paid later all count as not on
// time. Recurly only: bill.com invoices carry no due date in the warehouse (4
// invoices in November 2026, against 812). Counts only, no amount is sent.
function intranetInvoicesSql(lf, lt, pf, pt) {
  return `with i as (select convert_timezone('UTC', 'America/New_York', due_at)::date as d,
    iff(state = 'paid' and convert_timezone('UTC', 'America/New_York', closed_at)::date <= convert_timezone('UTC', 'America/New_York', due_at)::date, 1, 0) as ok
  from staging.stg_recurly_invoices where type = 'charge' and total > 0)
select sum(iff(d >= '${lf}'::date and d <= '${lt}'::date, 1, 0)) as due, sum(iff(d >= '${lf}'::date and d <= '${lt}'::date, ok, 0)) as on_time,
  sum(iff(d >= '${pf}'::date and d <= '${pt}'::date, 1, 0)) as prev_due, sum(iff(d >= '${pf}'::date and d <= '${pt}'::date, ok, 0)) as prev_on_time from i`;
}
async function intranetInvoices(env, today) {
  const lt = intranetDay(today.slice(0, 8) + '01', -1), lf = lt.slice(0, 8) + '01';
  const pt = intranetDay(lf, -1), pf = pt.slice(0, 8) + '01';
  const d = await kvCachedFetch(env, 'intranet_invoices_v1_' + today, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const x = (await mbQuery(env, intranetInvoicesSql(lf, lt, pf, pt)))[0] || {};
    const o = { due: Number(x.DUE), onTime: Number(x.ON_TIME), prevDue: Number(x.PREV_DUE), prevOnTime: Number(x.PREV_ON_TIME), asOf: t0 };
    if (!(o.due > 0)) throw new Error('no invoices came back');
    return o;
  });
  if (!d) throw new Error('the invoices query failed');
  return d;
}

// Regular Demos (regularTotal, the Key Metrics headline) and Demos Booked
// (total: contacts created with a demo set, webinars left out, the "Demos
// Booked" card) this month and over the same days last month, from one
// processScheduledContacts pass each, as the Brand Dashboard counts them.
async function intranetRegularDemos(env, w) {
  const tok = env.HUBSPOT_TOKEN;
  if (!tok) throw new Error('HubSpot is not configured');
  const t0 = new Date().toISOString();
  const cur = await fetchScheduledContacts(tok, w.current.from, w.current.to);
  const prior = await fetchScheduledContacts(tok, w.prior.from, w.prior.to);
  if (cur.partial || prior.partial) throw new Error('a HubSpot read came back short');
  const pc = processScheduledContacts(cur), pp = processScheduledContacts(prior);
  return { cur: pc.regularTotal, prior: pp.regularTotal, booked: pc.total, bookedPrior: pp.total, asOf: t0 };
}

// Clinician Sign Ups this month and over the same days last month: the
// Clinician Dashboard's Key Metrics count (composition.submission.contacts),
// read the way /api/clinician reads it. A sign up is dated by when its
// credentials were completed, so it can sit on a deal created months earlier:
// hence every clinician deal since CLINICIAN_HISTORY_FROM. About a hundred
// HubSpot calls, so kept 30 minutes.
async function intranetClinicianSignUps(env, w, today) {
  const tok = env.HUBSPOT_TOKEN;
  if (!tok) throw new Error('HubSpot is not configured');
  const d = await kvCachedFetch(env, 'intranet_cln_v1_' + today, INTRANET_CACHE_SEC, async () => {
    const t0 = new Date().toISOString();
    const from = w.prior.from < CLINICIAN_HISTORY_FROM ? w.prior.from : CLINICIAN_HISTORY_FROM;
    const deals = await fetchClinicianDealsByMonth(tok, from, today);
    if (deals.partial) throw new Error('the clinician deal read came back short');
    const contacts = await fetchClinicianContacts(tok, deals.map(x => x.id));
    const signUps = (f, t) => buildClinicianComposition(deals, contacts, f, t).submission.contacts;
    return { cur: signUps(w.current.from, w.current.to), prior: signUps(w.prior.from, w.prior.to), asOf: t0 };
  });
  if (!d) throw new Error('the clinician read failed');
  return d;
}

// Signed Brands this month and over the same days last month, counted as
// Growth Overview counts them: the sign book's `every` (each brand that signed
// in the range, whatever it is today).
function intranetSignedMtd(book, w) {
  return { cur: signBookCount(book.rows, w.current.from, w.current.to).every,
    prior: signBookCount(book.rows, w.prior.from, w.prior.to).every, asOf: book.asOf };
}

// Signed ÷ Demos for the last complete month and the one before, exactly as the
// Growth Overview table: Signed Brands (`every`) ÷ Demos Held (fetchGrowth's qd).
async function intranetSignedPerDemo(env, book, today) {
  const g = await fetchGrowth(env, false);
  const rows = (g && g.months) || [];
  const full = growthMonths(today).filter(m => !m.partial).slice(-2);
  if (full.length < 2) throw new Error('fewer than two complete months');
  const pick = m => {
    const row = rows.find(x => x.m === m.m && x.to === m.to);
    if (!row || row.demoErr) throw new Error('Demos Held is unavailable for ' + m.m);
    return { signed: signBookCount(book.rows, m.from, m.to).every, demos: row.qd, old: row.old || null };
  };
  const prev = pick(full[0]), last = pick(full[1]);
  // A month filled in from Growth's last good copy carries that copy's time (old).
  const asOf = [g.asOf, prev.old, last.old, book.asOf].filter(Boolean).sort()[0];
  return { signed: last.signed, demos: last.demos, prevSigned: prev.signed, prevDemos: prev.demos, asOf };
}

// Invoiced revenue growth from the BD Tracker's Billing tab copy (card 3565:
// net invoiced per brand per complete month). Complete months rarely move, and
// a rebuild is a one to two minute Metabase run on the shared warehouse, so it
// is rebuilt at most daily, and after a failed rebuild not again for
// INTRANET_BILLING_RETRY_SEC (it used to retry on every push, every 15
// minutes). Each try is recorded in KV before it starts, so a run that never
// returns still counts, and its failure is logged with the reason. The month
// totals are the Billing tab's own: every brand, pilots included.
async function intranetRevenue(env) {
  const kv = env.CONTENT_STORE;
  const iso = ms => new Date(ms).toISOString();
  let hit = null;
  try { kvOp(); hit = await kv.get(BD_WF_LAST, 'json'); } catch (_) { hit = null; }
  let d = hit && hit.data, t = hit && hit.t;
  let tried = null;   // the try that explains an old copy, for the error below
  if (!d || !t || Date.now() - t > INTRANET_BILLING_REBUILD_SEC * 1000) {
    try { kvOp(); tried = await kv.get(INTRANET_BILLING_TRY, 'json'); } catch (_) { tried = null; }
    if (!(tried && tried.t && Date.now() - tried.t < INTRANET_BILLING_RETRY_SEC * 1000)) {
      const note = async v => { try { kvOp(); await kv.put(INTRANET_BILLING_TRY, JSON.stringify(v), { expirationTtl: 7 * 86400 }); } catch (_) { /* best effort */ } };
      tried = { t: Date.now() };
      await note(tried);
      let fresh = null, error = null;
      try { fresh = await fetchBdWaterfall(env, true); }   // on a Metabase failure: the last good copy, marked stale
      catch (e) { error = String((e && e.message) || e).slice(0, 300); }
      if (fresh && !fresh.stale) { d = fresh; t = Date.now(); await note({ t: tried.t, ok: true }); tried = null; }
      else {
        if (fresh) {
          error = String(fresh.stale.error || 'unknown error').slice(0, 300);
          const st = Date.parse(fresh.stale.asOf);
          if (!t || st > t) { d = fresh; t = st; }
        }
        tried.error = error;
        await note(tried);
        console.error('intranet push: the Billing tab rebuild failed — ' + error + ' (next try after ' + iso(tried.t + INTRANET_BILLING_RETRY_SEC * 1000) + ')');
      }
    }
  }
  if (!d || !t || Date.now() - t > INTRANET_BILLING_MAX_AGE_SEC * 1000) {
    let why = d && t ? 'the newest Billing tab copy is from ' + iso(t) : 'there is no Billing tab copy';
    if (tried && tried.t) {
      const next = 'next try after ' + iso(tried.t + INTRANET_BILLING_RETRY_SEC * 1000);
      why += tried.error ? '; the rebuild at ' + iso(tried.t) + ' failed (' + next + '): ' + tried.error
        : tried.ok ? '; the rebuild at ' + iso(tried.t) + ' worked but its copy was not saved (' + next + ')'
        : '; the rebuild started at ' + iso(tried.t) + ' never finished (' + next + ')';
    }
    throw new Error(why);
  }
  const months = d.months || [];
  if (months.length < 2 || !Array.isArray(d.brands)) throw new Error('the Billing tab copy has fewer than two months');
  const total = i => d.brands.reduce((s, b) => s + ((b.a && b.a[i] != null) ? b.a[i] : 0), 0);
  return { inv: total(months.length - 1), prevInv: total(months.length - 2), month: months[months.length - 1] };
}

// Every read, one after another: several page through HubSpot, and nobody is
// waiting on this.
async function intranetGather(env) {
  const today = fmt(todayET());
  const w = computeWindows('mtd');
  const read = async (name, fn) => {
    try { return await fn(); }
    catch (e) { console.error('intranet push: ' + name + ' unavailable — ' + String((e && e.message) || e).slice(0, 300)); return null; }
  };
  // Only the reads a metric being sent needs (paused metrics cost nothing).
  const on = (...keys) => keys.some(k => INTRANET_METRICS.some(m => m.key === k));
  const r = {};
  if (on('active_brands', 'pilot_brands_active', 'pilot_conversion_pct', 'widget_brands_live', 'clinicianai_brands', 'brands_churned_90d')) r.active = await read('Brand Partners', () => intranetActiveBrands(env, today));
  if (on('clinicians_in_network')) r.clinicians = await read('Clinicians in Network', () => intranetClinicians(env, today));
  if (on('widget_views_total', 'widget_views_30d')) r.widgets = await read('widget views', () => intranetWidgetViews(env));
  if (on('brand_demos_goal_pct', 'demos_booked_mtd')) r.demos = await read('brand demos', () => intranetRegularDemos(env, w));
  if (on('clinician_signups_goal_pct', 'clinician_signups_mtd')) r.signups = await read('Clinician Sign Ups', () => intranetClinicianSignUps(env, w, today));
  if (on('reviews_submitted_mtd', 'reviews_total', 'products_reviewed_total')) r.reviews = await read('clinician reviews', () => intranetReviews(env, w, today));
  // Counted among today's Brand Partners, so it needs that read.
  if (on('widget_brands_live', 'clinicianai_brands')) r.widgetBrands = r.active ? await read('live widget brands', () => intranetWidgetBrands(env, r.active.ids)) : null;
  if (on('brands_churned_90d')) r.churned = r.active ? await read('churned brands', () => intranetChurned(env, r.active.cos, today)) : null;
  if (on('clinicians_onboarded_mtd')) r.onboarded = await read('onboarded clinicians', () => intranetOnboarded(env, w, today));
  if (on('clinicianai_conversations_30d')) r.chats = await read('ClinicianAI conversations', () => intranetChats(env));
  if (on('invoices_on_time_pct')) r.invoices = await read('invoices paid on time', () => intranetInvoices(env, today));
  if (on('website_visitors_30d', 'demo_click_rate_30d')) r.web = await read('website visitors', () => intranetWebsite(env));
  if (on('brands_signed_mtd', 'signed_per_demo_pct')) {
    const book = await read('the sign book', async () => {
      const b = await fetchSignBook(env, false);
      if (!b || !Array.isArray(b.rows)) throw new Error('no rows');
      return b;
    });
    if (on('brands_signed_mtd')) r.signed = book ? intranetSignedMtd(book, w) : null;
    if (on('signed_per_demo_pct')) r.rate = book ? await read('Signed ÷ Demos', () => intranetSignedPerDemo(env, book, today)) : null;
  }
  if (on('revenue_growth_pct')) r.revenue = await read('revenue growth', () => intranetRevenue(env));
  return r;
}

// Sends the payload. Never retried in a loop: the next run, 15 minutes later,
// sends fresh numbers anyway. Every outcome is logged for Workers Logs.
async function intranetPost(env, body) {
  const base = String(env.INTRANET_URL || '').trim().replace(/\/+$/, '');
  if (!base || !env.INTRANET_CLIENT_ID || !env.INTRANET_CLIENT_SECRET) {
    console.error('intranet push: NOT sent — INTRANET_URL, INTRANET_CLIENT_ID and the INTRANET_CLIENT_SECRET secret must all be set');
    return { ok: false };
  }
  let res;
  try {
    SUBREQ.n++;
    res = await fetch(base + '/api/ingest/metrics', {
      method: 'POST',
      headers: { 'CF-Access-Client-Id': env.INTRANET_CLIENT_ID, 'CF-Access-Client-Secret': env.INTRANET_CLIENT_SECRET,
        'Content-Type': 'application/json', 'User-Agent': INTRANET_USER_AGENT },
      body: JSON.stringify(body),
      redirect: 'manual',   // a redirect is Access sending us to its sign-in page: the token was not accepted
    });
  } catch (e) {
    console.error('intranet push: no answer from ' + base + ' — ' + String((e && e.message) || e).slice(0, 200));
    return { ok: false };
  }
  const text = await res.text().catch(() => '');
  let j = null;
  try { j = JSON.parse(text); } catch (_) { j = null; }
  if (res.status === 200) {
    const nk = (j && Array.isArray(j.new_keys)) ? j.new_keys : [];
    console.log('intranet push: saved ' + (j && j.saved) + ' metric(s), generated_at ' + body.generated_at
      + (nk.length ? '; new keys waiting under Hidden in Admin → Homepage metrics: ' + nk.join(', ') : ''));
    return { ok: true, status: 200, saved: j && j.saved, newKeys: nk };
  }
  if (res.status === 401 || res.status === 403 || (res.status >= 300 && res.status < 400)) {
    console.error('intranet push: Access did not accept the service token (' + res.status + '). Check INTRANET_CLIENT_ID and the '
      + 'INTRANET_CLIENT_SECRET secret, that the token is not revoked, and the Service Auth policy on the intranet’s Access application.');
  } else if (res.status === 400) {
    console.error('intranet push: the intranet saved NOTHING — ' + ((j && j.error) || '') + ' ' + JSON.stringify((j && j.problems) || []).slice(0, 1500));
  } else {
    console.error('intranet push: the intranet answered ' + res.status + ': ' + text.slice(0, 300).replace(/\s+/g, ' '));
  }
  return { ok: false, status: res.status };
}

async function intranetPush(env) {
  subreqReset();   // this invocation's own budget
  const t0 = Date.now();
  const r = await intranetGather(env);
  const times = Object.keys(r).filter(k => k !== 'revenue' && r[k] && r[k].asOf).map(k => r[k].asOf).sort();
  const body = intranetPayload(r, times[0] || new Date().toISOString());
  if (!body.metrics.some(m => m.value_numeric != null)) {
    console.error('intranet push: nothing could be read, so nothing was sent (the intranet shows "Data may be delayed" after 2 hours)');
    return;
  }
  const bad = intranetProblems(body);
  if (bad.length) { console.error('intranet push: NOT sent, the payload breaks the intranet’s rules: ' + bad.join(' | ')); return; }
  console.log('intranet push: ' + body.metrics.map(m => m.key + '=' + m.value_display).join(' '));
  await intranetPost(env, body);
  console.log('intranet push took ' + (Date.now() - t0) + 'ms — ' + subreqSummary());
}

// ─── Sign-in: Cloudflare Access (Google), 2026-11-10 ─────────────────────────
// The team password is gone. Every data route instead requires the signed
// token Cloudflare Access attaches after a Google sign-in, and checks it HERE
// rather than trusting that Access sat in front of the request: the Access app
// covers the plain workers.dev hostname only, so a version preview URL
// (<ver>-frontrowmd-dashboard-api.….workers.dev) reaches this code with no
// sign-in at all. A request without a valid token for a company account gets
// 401, whatever hostname it came in on.
//
// Checked: RS256 signature against the team's published keys, issuer = the
// team domain, audience = the Dashboard Access app, not expired, and an
// @thefrontrowhealth.com email. The AUD tag is public (it is in every login
// redirect), not a secret. A second Access app — e.g. a future custom domain —
// has its own AUD; add it to ACCESS_AUD (comma-separated var) rather than here.
const ACCESS_TEAM = 'https://frontrowmd.cloudflareaccess.com';
const ACCESS_AUDS = ['7daa3d49c47e143739e3a8fbf4e43e9ccb4ff2ad9c434fc866495c8bdb29209e'];
const ACCESS_EMAIL_DOMAIN = '@thefrontrowhealth.com';
const ACCESS_SKEW_S = 60;
let _accessKeys = null, _accessKeysAt = 0, _accessForcedAt = 0;
function _b64uBytes(s) {
  s = String(s).replace(/-/g, '+').replace(/_/g, '/');
  while (s.length % 4) s += '=';
  const b = atob(s), u = new Uint8Array(b.length);
  for (let i = 0; i < b.length; i++) u[i] = b.charCodeAt(i);
  return u;
}
function _b64uJson(s) { return JSON.parse(new TextDecoder().decode(_b64uBytes(s))); }
// Keys are cached for an hour. An unknown kid (key rotation) forces a refetch,
// but at most once a minute, so a stream of forged kids cannot turn every
// request into a certs fetch.
async function accessKeys(force) {
  const now = Date.now();
  if (_accessKeys && now - _accessKeysAt < 3600e3 && !(force && now - _accessForcedAt > 60e3)) return _accessKeys;
  if (force) _accessForcedAt = now;
  const r = await fetch(ACCESS_TEAM + '/cdn-cgi/access/certs');
  if (!r.ok) { azDrain(r); throw new Error('Access certs HTTP ' + r.status); }
  const j = await r.json();
  const m = new Map();
  for (const k of (j && j.keys) || []) {
    if (!k || k.kty !== 'RSA' || !k.kid || !k.n || !k.e) continue;
    m.set(k.kid, await crypto.subtle.importKey('jwk', { kty: 'RSA', n: k.n, e: k.e, alg: 'RS256', ext: true },
      { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' }, false, ['verify']));
  }
  _accessKeys = m; _accessKeysAt = now;
  return m;
}
function accessAuds(env) {
  const extra = String((env && env.ACCESS_AUD) || '').split(',').map(s => s.trim()).filter(Boolean);
  return ACCESS_AUDS.concat(extra);
}
// The sign-in cookie rides along on ANY request the browser sends here,
// including one a different website triggers (a form POST, a no-cors fetch).
// The old password lived only in the page, so it doubled as a cross-site
// request forgery guard; without it, a signed-in teammate visiting a hostile
// page could have it wipe content_state or pq_results, or run the paid AI
// routes. So a data request must come from this site's own pages. Browsers
// stamp Sec-Fetch-Site and Origin themselves and pages cannot forge them;
// a request with neither (curl, a server) has no cookie to ride on anyway and
// still needs a valid token.
function sameOriginRequest(request, url) {
  const sfs = request.headers.get('Sec-Fetch-Site');
  if (sfs && sfs !== 'same-origin') return false;
  const origin = request.headers.get('Origin');
  if (origin && origin !== url.origin) return false;
  return true;
}
// → { email } for a valid company sign-in, else null. Never throws: a certs
// outage fails CLOSED (null → 401), it does not wave requests through.
async function accessIdentity(request, env) {
  try {
    const tok = request.headers.get('Cf-Access-Jwt-Assertion');
    if (!tok) return null;
    const parts = tok.split('.');
    if (parts.length !== 3) return null;
    const h = _b64uJson(parts[0]), p = _b64uJson(parts[1]);
    if (!h || h.alg !== 'RS256' || !h.kid || !p || typeof p !== 'object') return null;
    let key = (await accessKeys(false)).get(h.kid);
    if (!key) key = (await accessKeys(true)).get(h.kid);
    if (!key) return null;
    const ok = await crypto.subtle.verify('RSASSA-PKCS1-v1_5', key, _b64uBytes(parts[2]),
      new TextEncoder().encode(parts[0] + '.' + parts[1]));
    if (!ok) return null;
    const now = Math.floor(Date.now() / 1000);
    if (p.iss !== ACCESS_TEAM) return null;
    const aud = Array.isArray(p.aud) ? p.aud : [p.aud];
    const want = accessAuds(env);
    if (!aud.some(a => want.includes(a))) return null;
    if (typeof p.exp !== 'number' || p.exp + ACCESS_SKEW_S < now) return null;
    if (typeof p.nbf === 'number' && p.nbf - ACCESS_SKEW_S > now) return null;
    const email = String(p.email || '').trim().toLowerCase();
    if (!email.endsWith(ACCESS_EMAIL_DOMAIN) || email.length <= ACCESS_EMAIL_DOMAIN.length) return null;
    return { email };
  } catch (e) {
    console.error('access check:', e && e.message);
    return null;
  }
}

export default {
  // Cron. The browser aborts at a fixed timeout and cannot wait for a Year to
  // Date rebuild, so compute those windows here and leave them in KV for the
  // dashboard to pick up. Nothing user-facing depends on this succeeding — a
  // miss just falls through to the live path.
  async scheduled(event, env, ctx) {
    // The intranet push has its own schedule, so its own invocation: Cloudflare
    // runs scheduled() once per matching cron expression, and event.cron says
    // which one. It must not run the warm loop below.
    if (event.cron === INTRANET_CRON) {
      ctx.waitUntil(intranetPush(env).catch(e => console.error('intranet push failed:', e && e.message)));
      return;
    }
    ctx.waitUntil((async () => {
      for (const win of AZ_PRECOMPUTED_WINDOWS) {
        subreqReset();   // each window gets its own budget
        const t0 = Date.now();
        try {
          const result = await processAzRequest(win, null, null, env, null, null);
          // Same health gate as the request path: never warm the cache with a
          // degraded payload, or every reader inherits the gap for the full TTL.
          // Dropped chunks and an exhausted pool mean whole date ranges are
          // missing, which is never cacheable. A couple of soft failures are a
          // small gap, and worth keeping over serving nothing.
          const ok = !SUBREQ.exhausted && !SUBREQ.windsorDropped
                     && SUBREQ.softFail <= AZ_CRON_SOFTFAIL_TOLERANCE;
          const _holes = azCreativeHoles(result);
          if (_holes.length) { console.warn(`cron warm ${win}: NOT caching — no creatives for spending channel(s): ${_holes.join(', ')}`); continue; }
          if (!ok) { console.warn(`cron warm ${win}: NOT caching — ${subreqSummary()}`); continue; }
          if (SUBREQ.softFail) console.warn(`cron warm ${win}: caching WITH ${SUBREQ.softFail} soft failure(s) — ${subreqSummary()}`);
          if (env.CONTENT_STORE) {
            const blob = JSON.stringify({ t: Date.now(), data: result });
            if (blob.length < 20*1024*1024) {
              kvOp();
              await env.CONTENT_STORE.put(azCacheKey(win, null, null, null, null), blob,
                { expirationTtl: AZ_CACHE_RETAIN_SEC });
              console.log(`cron warm ${win}: cached in ${Date.now()-t0}ms — ${subreqSummary()}`);
            }
          }
        } catch (e) { console.error(`cron warm ${win} failed after ${Date.now()-t0}ms:`, e && e.message); }
      }
    })());
    // Separate from the warm loop on purpose: neither should be able to starve
    // or fail the other.
    ctx.waitUntil((async () => {
      try { await slackSweep(env); }
      catch (e) { console.error('slack sweep failed:', e && e.message); }
      try { await slackBackfillEntries(env); }
      catch (e) { console.error('slack entry backfill failed:', e && e.message); }
    })());
  },

  async fetch(request, env, ctx) {
    subreqReset();   // the pool is per-invocation, so the counters are too
    const url = new URL(request.url);
    // One sign-in check per request, run only by the routes that need it (the
    // Slack events route and the HTML pages do not). See accessIdentity.
    let _authP = null;
    const authed = () => (_authP || (_authP = (sameOriginRequest(request, url) ? accessIdentity(request, env) : Promise.resolve(null))));

    // CORS preflight
    if (request.method === 'OPTIONS') return new Response(null, { headers: { 'Access-Control-Allow-Origin':'*','Access-Control-Allow-Methods':'POST, OPTIONS','Access-Control-Allow-Headers':'Content-Type','Access-Control-Max-Age':'86400' } });

    // GET → serve the dashboard HTML
    if (request.method === 'GET' && (url.pathname === '/' || url.pathname === '')) {
      return new Response(DASHBOARD_HTML, { headers: { 'Content-Type':'text/html;charset=UTF-8','Cache-Control':'no-cache' } });
    }

    // GET /sales → serve the sales dashboard HTML
    if (request.method === 'GET' && url.pathname === '/sales') {
      return new Response(SALES_HTML, { headers: { 'Content-Type':'text/html;charset=UTF-8','Cache-Control':'no-cache' } });
    }

    // GET /bd → serve the BD dashboard HTML
    if (request.method === 'GET' && url.pathname === '/bd') {
      return new Response(BD_HTML, { headers: { 'Content-Type':'text/html;charset=UTF-8','Cache-Control':'no-cache' } });
    }

    // GET /growth → Growth Overview (month-by-month demos and signings)
    if (request.method === 'GET' && url.pathname === '/growth') {
      return new Response(GROWTH_HTML, { headers: { 'Content-Type':'text/html;charset=UTF-8','Cache-Control':'no-cache' } });
    }

    // GET /chat-widget.js → the "Ask the data" bubble (dashboard, BD Tracker and
    // Sales pages load it; Growth and its share links never do). Signed-in only.
    if (request.method === 'GET' && url.pathname === '/chat-widget.js') {
      if (!(await authed())) return new Response('/* signed out */', { status: 401, headers: { 'Content-Type': 'application/javascript;charset=UTF-8', 'Cache-Control': 'no-store' } });
      return new Response(CHAT_WIDGET_JS, { headers: { 'Content-Type': 'application/javascript;charset=UTF-8', 'Cache-Control': 'no-cache' } });
    }

    // POST /api/chat → one question to the dashboard chat (SSE stream). See handleChat.
    if (request.method === 'POST' && url.pathname === '/api/chat') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      const who = await authed();
      if (!who) return jr({ error: 'Unauthorized' }, 401);
      try { return await handleChat(env, ctx, body, who); }
      catch (err) { console.error('chat endpoint error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    // POST /api/chat/list → saved chats (list); the signed-in person's own only.
    if (request.method === 'POST' && url.pathname === '/api/chat/list') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      const who = await authed();
      if (!who) return jr({ error: 'Unauthorized' }, 401);
      return handleChatList(env, who);
    }

    // POST /api/chat/get → saved chats (get); the signed-in person's own only.
    if (request.method === 'POST' && url.pathname === '/api/chat/get') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      const who = await authed();
      if (!who) return jr({ error: 'Unauthorized' }, 401);
      return handleChatGet(env, body, who);
    }

    // POST /api/chat/save → saved chats (save); the signed-in person's own only.
    if (request.method === 'POST' && url.pathname === '/api/chat/save') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      const who = await authed();
      if (!who) return jr({ error: 'Unauthorized' }, 401);
      return handleChatSave(env, body, who);
    }

    // POST /api/chat/delete → saved chats (delete); the signed-in person's own only.
    if (request.method === 'POST' && url.pathname === '/api/chat/delete') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      const who = await authed();
      if (!who) return jr({ error: 'Unauthorized' }, 401);
      return handleChatDelete(env, body, who);
    }

    // POST /api/chat/feedback → thumbs up / down on one answer.
    if (request.method === 'POST' && url.pathname === '/api/chat/feedback') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      const who = await authed();
      if (!who) return jr({ error: 'Unauthorized' }, 401);
      return handleChatFeedback(env, body, who);
    }

    // GET /g/<key> → the same page, read-only, for a share link. The page checks
    // nothing itself: its data routes below check the key.
    if (request.method === 'GET' && /^\/g\/[A-Za-z0-9_-]+$/.test(url.pathname)) {
      return new Response(GROWTH_HTML, { headers: { 'Content-Type':'text/html;charset=UTF-8','Cache-Control':'no-store','X-Robots-Tag':'noindex, nofollow','Referrer-Policy':'same-origin' } });
    }

    // POST /api/g/growth, /api/g/growth-signed → a share link's data: the key in
    // the body, the cached payloads only (fresh is ignored), no sign-in.
    if (request.method === 'POST' && (url.pathname === '/api/g/growth' || url.pathname === '/api/g/growth-signed' || url.pathname === '/api/g/growth-waterfall')) {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!sameOriginRequest(request, url) || !(await growthShareValid(env, body && body.k))) return jr({ error: 'This link is invalid or has been revoked.' }, 401);
      try { return jr(growthSharePublic(url.pathname === '/api/g/growth' ? await fetchGrowth(env, false, true) : url.pathname === '/api/g/growth-waterfall' ? await fetchGrowthWaterfall(env, false, true) : await fetchGrowthSigned(env, false, true))); }
      catch (err) { console.error('Growth share endpoint error:', err); return jr({ error: 'Data unavailable right now' }, 502); }
    }

    // POST /api/growth-waterfall → Growth Overview's Retention Waterfall tab (signed-in).
    if (request.method === 'POST' && url.pathname === '/api/growth-waterfall') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try { return jr(await fetchGrowthWaterfall(env, body && body.fresh === true, false)); }
      catch (err) { console.error('Growth waterfall endpoint error:', err); return jr({ error: 'Retention Waterfall unavailable', detail: String(err && err.message || err).slice(0, 300) }, 502); }
    }

    // POST /api/growth-share → make, list or revoke share links (signed-in only).
    if (request.method === 'POST' && url.pathname === '/api/growth-share') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      const who = await authed();
      if (!who) return jr({ error: 'Unauthorized' }, 401);
      try {
        const act = body && body.action;
        if (act === 'create') return jr(await growthShareCreate(env, who.email, body.note));
        if (act === 'revoke') return jr(await growthShareRevoke(env, body.key));
        return jr({ links: await growthShareList(env) });
      } catch (err) { console.error('Growth share admin error:', err); return jr({ error: String(err && err.message || err).slice(0, 200) }, 400); }
    }

    // POST /api/data → Dashboard API
    // ── Slack changelog intake ───────────────────────────────────────────
    // Unauthenticated by design: Slack cannot send a password, so the SIGNATURE
    // is the authentication. Nothing downstream of the verify runs for a request
    // that fails it.
    if (request.method === 'POST' && url.pathname === '/api/slack/events') {
      // text(), not json(): the signature covers the exact bytes sent.
      const raw = await request.text();
      const v = await slackVerify(raw, request.headers.get('X-Slack-Request-Timestamp'),
                                  request.headers.get('X-Slack-Signature'), env.SLACK_SIGNING_SECRET);
      if (!v.ok) {
        console.warn('slack events: REJECTED \u2014', v.why);
        return jr({ error: 'Unauthorized' }, 401);
      }
      let body;
      try { body = JSON.parse(raw); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      // The one-time handshake Slack runs when the Request URL is saved. It is
      // signed like any other request, so it is verified above before replying.
      if (body.type === 'url_verification') {
        console.log('slack events: url_verification handshake answered');
        return jr({ challenge: body.challenge });
      }
      if (body.type === 'event_callback') {
        // Slack allows 3 seconds and retries anything slower, so the answer goes
        // back now and the work hangs off waitUntil. That ordering is what makes
        // the eventual fetch + summarise step safe to add here.
        ctx.waitUntil(slackRecordEvent(body, env));
        ctx.waitUntil(slackHandleReaction(body, env));
        return jr({ ok: true });
      }
      return jr({ ok: true, ignored: body.type || 'unknown' });
    }

    // Read back what Slack has sent, to confirm the wiring without wrangler tail.
    if (request.method === 'POST' && url.pathname === '/api/slack/recent') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      const list = env.CONTENT_STORE ? await env.CONTENT_STORE.get(SLACK_EVT_KEY, 'json') : null;
      const events = Array.isArray(list) ? list : [];
      const errList = env.CONTENT_STORE ? await env.CONTENT_STORE.get(SLACK_ERR_KEY, 'json') : null;
      return jr({
        ok: true,
        reaction: SLACK_LOG_REACTION,
        signingSecretConfigured: !!env.SLACK_SIGNING_SECRET,
        botTokenConfigured: !!env.SLACK_BOT_TOKEN,
        matched: events.filter(e => e && e.matches).length,
        errors: Array.isArray(errList) ? errList : [],
        events,
      });
    }

    // Changelog entries for the Resources page. Months newest-first; `months`
    // bounds how far back to read so the page is not forced to pull the whole
    // archive to render the current week.
    if (request.method === 'POST' && url.pathname === '/api/changelog') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      if (!env.CONTENT_STORE) return jr({ ok: true, entries: [], months: [] });
      // The index is a convenience, not the source of truth. It is a second,
      // non-atomic put after the month blob, and a concurrent capture can lose
      // it to a read-modify-write — which would hide a whole month from this
      // page until something else happened to be logged in that same month.
      // Listing the keys cannot go stale that way; the index only tops it up.
      const idx = (await env.CONTENT_STORE.get(SLACK_LOG_IDX, 'json')) || { months: {} };
      let listed = { keys: [] };
      try { listed = await env.CONTENT_STORE.list({ prefix: 'log_' }); } catch (e) { console.warn('changelog list:', e && e.message); }
      const keys = Array.from(new Set(
        (listed.keys || []).map(k => k && k.name).filter(n => /^log_\d{4}-\d{2}_v1$/.test(n))
          .concat(Object.keys(idx.months || {}))
      )).sort().reverse();
      const want = Math.max(1, Math.min(parseInt(body.months, 10) || 6, 36));
      const entries = [];
      for (const k of keys.slice(0, want)) {
        const list = await env.CONTENT_STORE.get(k, 'json');
        if (Array.isArray(list)) entries.push(...list);
      }
      entries.sort((a, b) => parseFloat(b.ts) - parseFloat(a.ts));
      // raw/parentRaw stay server-side: the page shows the summary, and the
      // permalink is what a reader follows for the original.
      return jr({ ok: true, months: keys, total: keys.reduce((t,k)=>t+(idx.months[k]||0),0),
        entries: entries.map(e => ({ id:e.id, ts:e.ts, at:e.at, chName:e.chName,
          authorName:e.authorName, permalink:e.permalink,
          headline:e.headline || _slackDeriveHeadline(e.summary), summary:e.summary,
          isReply:!!e.isReply, source:e.source || 'reaction' })) });
    }

    if (request.method === 'POST' && url.pathname === '/api/data') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      // Short (60s) response cache. Rapid refreshes / tab-switches otherwise
      // re-run the full HubSpot fetch chain every time; under repeated use that
      // rate-limits HubSpot and makes the worker slow/unresponsive, which froze
      // the dashboard (the fetch never returns) and returned partial data. A
      // recent payload is served instead. The Refresh button sends fresh:true to
      // bypass; only successful (non-error) payloads are cached.
      const _win = body.window || '7d';
      // BUMP API_CACHE_VER whenever the payload SHAPE changes (new channels,
      // renamed fields, changed metric definitions). The key is otherwise
      // deploy-independent, so a new build would keep serving the previous
      // build's cached payload until the TTL lapsed — which reads as "I
      // deployed/refreshed but the data didn't change".
      const _ck = 'apidata_resp_' + API_CACHE_VER + '_' + _win + '_' + (body.from||'') + '_' + (body.to||'') + '_' + (body.vsFrom||'') + '_' + (body.vsTo||'');
      if (!body.fresh && env.CONTENT_STORE) {
        try {
          kvOp();
          const raw = await env.CONTENT_STORE.get(_ck);
          if (raw) { const p = JSON.parse(raw); if (p && typeof p.t === 'number' && (Date.now() - p.t) < 60000 && p.data) return jr(p.data); }
        } catch(e) { /* fall through to live compute */ }
      }
      try {
        const result = await processRequest(_win, body.from||null, body.to||null, env, body.vsFrom||null, body.vsTo||null);
        // Only cache COMPLETE responses. A transient partial fetch (subrequest
        // budget / HubSpot rate limit) yields blank current metrics (True CPD)
        // and/or missing prior data; caching that would persist blank cards and
        // dead vs-prior / vs-LM deltas across every page for the full TTL.
        // Healthy = current True CPD present AND, when a prior window exists,
        // its prior comparison present. Degraded responses are still returned
        // (so the user sees something) but NOT cached, so the next load retries.
        const _tc = result && result.executiveSummary && result.executiveSummary.trueCpd;
        // The trueCpd test alone was NOT enough, and it let the exact failure the
        // user was reporting get cached and re-served for the full TTL:
        // trueCpd = spend / scheduled, and on a Year to Date load BOTH of those
        // fetch fine — it is the DEAL fetches that get starved. With prior=null
        // on ytd the second clause is vacuously true, so a payload with
        // pipelineDeals 0 / closedWon 0 sailed through as "healthy", got cached,
        // and every refresh re-served the zeros instead of retrying. Requiring an
        // unexhausted subrequest pool is the direct test.
        const _sq = result && result.meta && result.meta.fetchDiag && result.meta.fetchDiag.subrequests;
        const _hs = result && result.meta && result.meta.fetchDiag && result.meta.fetchDiag.hubspot;
        const _poolOk = !_sq || _sq.exhausted !== true;
        const _dealsOk = !_hs || (_hs.pipelineDeals > 0 || _hs.scheduledContacts === 0);
        const _healthy = result && !result.error && _tc && _tc.value != null
          && (!result.priorPeriod || _tc.sameTimePrior != null)
          && _poolOk && _dealsOk;
        if (!_healthy) console.warn(`NOT caching this payload — poolOk=${_poolOk} dealsOk=${_dealsOk} ${subreqSummary()}`);
        if (env.CONTENT_STORE && _healthy) {
          kvOp();
          try { const blob = JSON.stringify({ t: Date.now(), data: result }); if (blob.length < 20*1024*1024) await env.CONTENT_STORE.put(_ck, blob, { expirationTtl: 120 }); } catch(e) { /* best-effort */ }
        }
        return jr(result);
      } catch(err) { console.error('Error:', err); return jr({ error: 'Internal error', detail: (err && (err.message || String(err))) || 'unknown', stack: (err && err.stack ? String(err.stack).split('\n').slice(0,4).join(' | ') : null) }, 500); }
    }

    // POST /api/revenue-outcome → dedicated, UNCACHED Revenue Outcome endpoint.
    // Its own fresh subrequest budget computes current/prior/last-month
    // closed-won MRR + count live, so the card's vs-prior / vs-LM deltas are
    // always accurate (not starved by /api/data's big fetch chain, not cached).
    if (request.method === 'POST' && url.pathname === '/api/revenue-outcome') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const result = await processRevenueOutcome(env, body.window||'mtd', body.from||null, body.to||null, body.vsFrom||null, body.vsTo||null);
        return jr(result);
      } catch(err) { console.error('revenue-outcome error:', err); return jr({ error: 'Internal error', detail: (err && (err.message || String(err))) || 'unknown' }, 500); }
    }

    // POST /api/signup-cohorts → dedicated SignUp Rate endpoint.
    // Runs JUST the per-month cohort fetch + owners, builds cohorts. No
    // Phase 2 / Windsor / Irfan PCM work. Lets older months (Feb, March)
    // get a fresh subrequest budget so they actually return data.
    // POST /api/clinician → Clinician Funnel. Cohorts on clinician_meeting_date
    // (the meeting day) within the selected window, and joins each deal to its
    // associated contact so the funnel can be segmented by Clinician Type.
    // POST /api/clinician-funnel → the Clinician Funnel card's own date filter.
    // Its own invocation and its own subrequest pool, so narrowing the funnel
    // never disturbs (or is starved by) the main page fetch.
    if (request.method === 'POST' && url.pathname === '/api/clinician-funnel') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const r = await processClinicianFunnel(env, body);
        return jr(r.out, r.status);
      } catch(err) { console.error('Clinician funnel endpoint error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    if (request.method === 'POST' && url.pathname === '/api/clinician') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const token = env.HUBSPOT_TOKEN;
        const { current: cur, prior, priorMonth } = computeWindows(body.window || 'mtd', body.from || null, body.to || null, body.vsFrom || null, body.vsTo || null);
        // ONE fetch spanning both scopes: the page window AND the history range.
        // Splitting them into two searches would double the HubSpot page cost
        // against a 50-subrequest ceiling for data we can just slice in memory.
        const _today = fmt(todayET());
        // Widen to cover the comparison windows too. The deals fetch is ONE search
        // over a superset that is then sliced in memory, so prior/last-month deal
        // counts cost no extra HubSpot page — only their ad spend needs new calls.
        // Trend Analysis reaches back a fixed 100 days whatever the page filter
        // says, so the deal fetch has to cover it too — otherwise the section is
        // empty on any window shorter than its own.
        const trendWin = clnTrendWindow(_today);
        let histFrom = CLINICIAN_HISTORY_FROM < cur.from ? CLINICIAN_HISTORY_FROM : cur.from;
        for (const _w of [prior, priorMonth, trendWin]) if (_w && _w.from < histFrom) histFrom = _w.from;
        const histTo = cur.to > _today ? cur.to : _today;
        // Month by month, like All Time. This span reaches back to Jul 1 and held
        // 3,695 deals on 2026-10-28 against fetchClinicianDeals' 4,000-deal stop;
        // past it, the oldest deals would have fallen silently out of the history
        // funnel and the All Clinicians table.
        const deals = await fetchClinicianDealsByMonth(token, histFrom, histTo);
        const contactsByDeal = await fetchClinicianContacts(token, deals.map(d => d.id));
        // Slice by the deal's createdate — the same cohort field fetchClinicianDeals
        // filters on, so these subsets are exactly what a narrower fetch would return.
        const _inWin = (d, f, t) => { const k = _clnDayKey((d.properties || {}).createdate); return !!k && k >= f && k <= t; };
        const dealsPage = deals.filter(d => _inWin(d, cur.from, cur.to));
        const dealsHist = deals.filter(d => _inWin(d, CLINICIAN_HISTORY_FROM, histTo));
        // Only the deals whose Form-vs-Demo is a same-day tie need a meeting time.
        const _ambiguous = dealsHist.filter(d => clinicianFormVsDemo(d.properties || {}) === 'Same Day').map(d => d.id);
        const meetingStarts = await fetchClinicianMeetingStarts(token, _ambiguous);
        // Funnel + table are history-scoped; everything else follows the page.
        const funnel = buildClinicianFunnel(dealsHist, contactsByDeal, meetingStarts);
        const funnelPage = buildClinicianFunnel(dealsPage, contactsByDeal, meetingStarts, { splits: true });
        const daily = buildClinicianDaily(dealsPage, contactsByDeal, cur.from, cur.to);
        // `deals`, the whole fetched superset, NOT dealsPage. Sign Up is dated by
        // Clinician Credentials Complete, and a clinician whose deal was created
        // before the window can complete credentials inside it. Inquiries are
        // unaffected: they filter on the contact's own createdate either way.
        const composition = buildClinicianComposition(deals, contactsByDeal, cur.from, cur.to);
        // The Verification Funnel is a HISTORY view like the Funnel and the All
        // Clinicians table, so it gets its own pass over dealsHist. `composition`
        // itself stays PAGE-scoped because Clinician Composition and Acquisition
        // read the same object — repointing it would silently move those two
        // sections' windows as well.
        const _compHist = buildClinicianComposition(dealsHist, contactsByDeal, CLINICIAN_HISTORY_FROM, histTo);
        const verification = {
          verifContacts: _compHist.verifContacts,
          credentials: _compHist.credentials,
          photoVerification: _compHist.photoVerification,
          // The Form-vs-Demo mix now comes off the funnel's rsMeet rows
          // (deal-based, demo-flow) so it reconciles with the Before-Demo stat.
          range: { from: CLINICIAN_HISTORY_FROM, to: histTo },
        };
        // KPI comparison windows. Only the three numbers the Key Metrics row needs:
        // ad spend, deals that reached Fully Onboarded, and clinicians added. The
        // deal-side pair is sliced from `deals`, already in hand; only the Windsor
        // spend is a new fetch, and the comparison windows are months, not years.
        const _clnKpiFor = async (w) => {
          if (!w) return null;
          const dw = deals.filter(d => _inWin(d, w.from, w.to));
          const fp = buildClinicianFunnel(dw, contactsByDeal, meetingStarts);
          const dl = buildClinicianDaily(dw, contactsByDeal, w.from, w.to);
          // Acquisition's two populations: unique contacts created in the window,
          // and contacts whose credentials were completed in it. CONTACT-based and
          // deduped per person — deliberately NOT the funnel's deal-based stages.
          // Over `deals`, not `dw`, for the same reason as the page composition.
          const cp = buildClinicianComposition(deals, contactsByDeal, w.from, w.to);
          const fullSub = (cp.submission && cp.submission.contacts) || 0;
          const paidNonLal = (cp.submission && cp.submission.paidNonLookalike) || 0;
          const lalSub = (cp.submission && cp.submission.lookalike) || 0;
          const dermSub = (cp.submission && cp.submission.derm) || 0;
          const dermInq = cp.dermInquiries || 0;
          let spend = null, spendCore = null, spendLal = null, spendDerm = null;
          try {
            const wr = await fetchWindsorAds(env.WINDSOR_API_KEY, wFrom(w.from), w.to);
            const a = buildClinicianAds(wr, getBudgetsForMonth(w.from), fp.all && fp.all.funnel, dl.total || 0, fp.rows || [], w.from, w.to);
            spend = a && typeof a.spend === 'number' ? a.spend : null;
            if (spend != null) { spendCore = a.spendCore; spendLal = a.spendLal; spendDerm = a.spendDerm; }
          } catch (e) { console.error('Clinician KPI spend ' + w.from + '..' + w.to + ':', e && e.message); }
          return { spend, fullSub, paidNonLal, inquiries: cp.contacts || 0,
                   spendCore, spendLal, spendDerm, lalSub, dermSub, dermInq };
        };
        const [kpiPrior, kpiPriorMonth] = await Promise.all([_clnKpiFor(prior), _clnKpiFor(priorMonth)]);
        const topFunnel = await fetchClinicianTopFunnel(env.WINDSOR_API_KEY, cur.from, cur.to);
        // `deals`, not `dealsPage`: the window is on the BOOKED date, so a deal
        // created before the window but booked inside it belongs to it.
        const virtualNoShow = buildClinicianVirtualNoShow(deals, cur.from, cur.to);
        const ownerMap = await fetchClinicianOwners(token);
        const table = buildClinicianTable(dealsHist, contactsByDeal, ownerMap, meetingStarts);
        // Percent of the window elapsed, so pacing can be compared against spend.
        const _wEnd = Math.min(Date.now(), toMsET(cur.to, true));
        const _wStart = toMsET(cur.from);
        const elapsedPct = _wEnd > _wStart ? Math.min(100, ((_wEnd - _wStart) / (toMsET(cur.to, true) - _wStart)) * 100) : 100;
        let ads = null;
        try {
          // ONE fetch covering both the page window and the (fixed, wider) trend
          // window. buildClinicianAds now filters to the window it is handed, so
          // the page's own figures are unaffected by the wider pull.
          const _adsFrom = trendWin.from < cur.from ? trendWin.from : cur.from;
          const _adsTo = trendWin.to > cur.to ? trendWin.to : cur.to;
          const wRows = await fetchWindsorAds(env.WINDSOR_API_KEY, wFrom(_adsFrom), _adsTo);
          // PAGE-scoped funnel, deliberately: spend is the page window's spend, so
          // CPD / CPS / CAC must divide by that window's clinicians. Handing it the
          // history funnel would divide one month of spend by three months of
          // signups and silently report costs a third of their real value.
          ads = buildClinicianAds(wRows, getBudgetsForMonth(cur.from), funnelPage.all && funnelPage.all.funnel, daily.total || 0, funnelPage.rows || [], cur.from, cur.to);
          ads.elapsedPct = elapsedPct;
          // Same wRows — the Trend Analysis series costs no extra subrequest.
          // Contacts come from the PAGE deals over the page window, the same pair
          // buildClinicianComposition gets, so the series sums to Key Metrics.
          // `deals` and the TREND window, not dealsPage and the page window: this
          // section is independent of the page's date filter by design.
          ads.trend = buildClinicianTrend(deals, contactsByDeal, wRows, trendWin.from, trendWin.to);
          ads.trendRange = trendWin;
        } catch (e) { console.error('Clinician ads fetch:', e.message); ads = { error: e.message, elapsedPct }; }
        return jr({
          period: cur,
          // Comparison windows for the Key Metrics row. null when the selected
          // window has no counterpart (computeWindows gives ytd/allTime no prior).
          kpiPrior, kpiPriorMonth,
          // Nine-stage funnel + the Virtual No Show Rate that replaced the
          // No Call Scheduled Yet stat. funnel9 is attached after `ads` resolves
          // so cost per stage divides by the same window's spend.
          virtualNoShow,
          topFunnel,
          funnelStages: CLN_FUNNEL9,
          clnSpend: (ads && !ads.error && typeof ads.spend === 'number') ? ads.spend : null,
          priorPeriod: prior || null, priorMonthPeriod: priorMonth || null,
          // PAGE-scoped: the funnel section's own date filter defaults to the page
          // window, so shipping the history funnel here made the section ignore it
          // until Apply was pressed. The All Clinicians table keeps its own
          // history-scoped `table` and `historyRange`.
          ...funnelPage,
          // The range the funnel and table actually cover, so the UI can label
          // them honestly instead of implying they follow the page filter.
          historyRange: { from: CLINICIAN_HISTORY_FROM, to: histTo },
          daily,
          composition,
          verification,
          table,
          ads,
          meta: {
            generatedAt: new Date().toISOString(),
            dealsFetched: deals.length,
            dealsInPageWindow: dealsPage.length,
            dealsInHistory: dealsHist.length,
            cohortField: 'createdate',
            historyFrom: CLINICIAN_HISTORY_FROM,
            pipeline: CLINICIAN_PIPELINE_ID,
          },
        });
      } catch(err) { console.error('Clinician endpoint error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    if (request.method === 'POST' && url.pathname === '/api/signup-cohorts') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const result = await processSignupRequest(env);
        return jr(result);
      } catch(err) { console.error('SignUp endpoint error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    // POST /api/special1-cohorts → dedicated Irfan Special #1 endpoint.
    // Always builds Last Month + MTD cohorts from a dedicated deal fetch,
    // independent of the page time selector. Dashboard caches the result
    // and doesn't refetch when the user changes page windows — so the
    // Special #1 card's numbers stay fixed regardless of page state.
    if (request.method === 'POST' && url.pathname === '/api/special1-cohorts') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const result = await processSpecial1Request(env);
        return jr(result);
      } catch(err) { console.error('Special1 endpoint error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    // POST /api/pilot → Pilot Dashboard: every deal with a Pilot Waitlist
    // Status, no window. Live on every load (search + pipelines + ~5 history
    // batches for ~200 deals), nothing cached.
    if (request.method === 'POST' && url.pathname === '/api/pilot') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const hsToken = env.HUBSPOT_TOKEN;
        const [deals, stageMeta] = await Promise.all([fetchPilotDeals(hsToken), fetchDealStageMeta(hsToken)]);
        const history = await fetchPilotStatusHistory(hsToken, deals.map(r => r.id));
        return jr(Object.assign(buildPilotDashboard(deals, stageMeta, history), { meta: { generatedAt: new Date().toISOString() } }));
      } catch (err) { console.error('Pilot endpoint error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    // POST /api/skincare → Skincare Dashboard (Phase 1: HubSpot only). Live per
    // load, like the Pilot page; a few HubSpot calls, so no KV cache.
    // POST /api/metabase-check → is the Metabase key working (signed-in only).
    // Recurly site check (read-only, summary counts): POST {} from a signed-in tab.
    if (request.method === 'POST' && url.pathname === '/api/recurly-check') {
      let body = {}; try { body = await request.json(); } catch { body = {}; }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      return jr(await recurlyCheck(env, body && body.brandId != null ? body.brandId : null));
    }
    if (request.method === 'POST' && url.pathname === '/api/metabase-check') {
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try { return jr(await metabaseCheck(env)); }
      catch (err) { console.error('Metabase check error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    if (request.method === 'POST' && url.pathname === '/api/skincare') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try { return jr(await processSkincareRequest(body, env)); }
      catch (err) { console.error('Skincare endpoint error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    // POST /api/webinar-performance → Webinar vs Demo funnel comparison page
    if (request.method === 'POST' && url.pathname === '/api/webinar-performance') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const result = await processWebinarPerfRequest(body.window||'mtd', body.from||null, body.to||null, env, body.vsFrom||null, body.vsTo||null);
        return jr(result);
      } catch(err) { console.error('Webinar perf error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    // POST /api/baseline → load editable webinar-funnel baselines from KV
    if (request.method === 'POST' && url.pathname === '/api/baseline') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const v = await readWebinarBaseline(env);
        return jr({ ok: true, attendedToClosedWonPct: v });
      } catch(err) { return jr({ error: 'Internal error', detail: err.message }, 500); }
    }
    // POST /api/baseline/save → persist a new baseline value to KV
    if (request.method === 'POST' && url.pathname === '/api/baseline/save') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const res = await saveWebinarBaseline(env, body.attendedToClosedWonPct);
        return jr(res);
      } catch(err) { return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    // POST /api/analyzer → Paid Channel Analyzer API
    if (request.method === 'POST' && url.pathname === '/api/analyzer') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      // This endpoint had NO cache, so every load recomputed a fetch chain that
      // measured 70s+ on a Year to Date window — past the dashboard's 75s abort.
      // Ad data barely moves intraday, so a short TTL turns every load after the
      // first into an instant one. Keyed on the window + custom dates, and on
      // API_CACHE_VER so a payload-shape change cannot be served from the
      // previous build's cache.
      const _azWin = body.window || 'mtd';
      const _azCk = azCacheKey(_azWin, body.from, body.to, body.vsFrom, body.vsTo);
      // An expired-but-present entry is held as a FALLBACK rather than
      // discarded. A Year to Date rebuild cannot finish inside the browser's
      // abort, so when one fails the choice is between day-old ad data and no
      // ad data at all — and ad data barely moves intraday.
      let _azStale = null;
      if (!body.fresh && env.CONTENT_STORE) {
        try {
          kvOp();
          const raw = await env.CONTENT_STORE.get(_azCk);
          if (raw) {
            const pcache = JSON.parse(raw);
            if (pcache && typeof pcache.t === 'number' && pcache.data) {
              const age = Date.now() - pcache.t;
              if (age < azCacheTtlMs(_azWin)) {
                console.log(`analyzer cache HIT (${_azWin}, age ${Math.round(age/1000)}s)`);
                return jr(pcache.data);
              }
              _azStale = pcache;
            }
          }
        } catch(e) { /* fall through to live compute */ }
      }
      // Serving stale is a REPORTED outcome, never a silent one: the payload
      // says so and the dashboard labels it, so nobody reads day-old spend as
      // current without being told.
      const _azServeStale = (why) => {
        const ageSec = Math.round((Date.now() - _azStale.t) / 1000);
        console.warn(`analyzer serving STALE (${_azWin}, age ${ageSec}s) — ${why}`);
        return jr(Object.assign({}, _azStale.data, { _stale: true, _staleAgeSec: ageSec }));
      };
      // EXPENSIVE WINDOWS NEVER REBUILD ON THE REQUEST PATH when a previous
      // payload exists. These measured past the browser's abort, so computing
      // synchronously does not produce a slow answer — it produces no answer,
      // and the abort kills the run before it can cache, so the next request is
      // in exactly the same position. Returning last-good immediately and
      // refreshing behind the response breaks that loop: the reader gets data
      // now, and the cache is fresh for the next reader.
      if (_azStale && AZ_PRECOMPUTED_WINDOWS.includes(_azWin)) {
        if (ctx && ctx.waitUntil && !AZ_REFRESHING.has(_azCk)) {
          AZ_REFRESHING.add(_azCk);
          ctx.waitUntil((async () => {
            try {
              subreqReset();
              const fresh = await processAzRequest(_azWin, body.from||null, body.to||null, env, body.vsFrom||null, body.vsTo||null);
              // Same health gate as the cron: never warm the cache with a
              // payload that is missing rows, or every reader inherits the gap.
              const ok = !SUBREQ.exhausted && !SUBREQ.windsorDropped && SUBREQ.softFail <= AZ_CRON_SOFTFAIL_TOLERANCE;
              const _holes = azCreativeHoles(fresh);
              if (_holes.length) { console.warn(`bg refresh ${_azWin}: NOT caching — no creatives for spending channel(s): ${_holes.join(', ')}`); return; }
              if (!ok) { console.warn(`bg refresh ${_azWin}: NOT caching — ${subreqSummary()}`); return; }
              if (env.CONTENT_STORE) {
                const blob = JSON.stringify({ t: Date.now(), data: fresh });
                if (blob.length < 20*1024*1024) {
                  kvOp();
                  await env.CONTENT_STORE.put(_azCk, blob, { expirationTtl: AZ_CACHE_RETAIN_SEC });
                  console.log(`bg refresh ${_azWin}: cached — ${subreqSummary()}`);
                }
              }
            } catch (e) { console.error(`bg refresh ${_azWin} failed:`, e && e.message); }
            finally { AZ_REFRESHING.delete(_azCk); }
          })());
        }
        return _azServeStale('rebuilding behind the response');
      }
      try {
        const result = await processAzRequest(body.window||'mtd', body.from||null, body.to||null, env, body.vsFrom||null, body.vsTo||null);
        // Never cache a payload that is MISSING DATE RANGES: an exhausted pool
        // or dropped Windsor chunks mean whole stretches of the window are
        // absent, and caching that serves the gap for the full TTL.
        //
        // A SOFT failure is different, and this used to treat them the same.
        // One connector returning an error is a small, known hole — and when it
        // is PERSISTENT (Windsor has been answering 400 for LinkedIn on every
        // run) strictness means the request path can never cache anything at
        // all. Every load then recomputes a chain that measured past the
        // browser's abort, so nothing is cached, so the next load recomputes:
        // the exact loop behind "no response after 75s". The cron already
        // tolerates a few soft failures for this reason; the request path now
        // uses the same tolerance rather than a stricter one that cannot be met.
        //
        // NOTE: SUBREQ is module-global and subreqReset() runs per request, so a
        // concurrent request can zero these mid-flight and make a degraded run look
        // clean. A per-request counter is the real fix; until then the short TTL
        // bounds how long any missed degradation can persist.
        const _azHoles = azCreativeHoles(result);
        const _azOk = !SUBREQ.exhausted && !SUBREQ.windsorDropped
                      && SUBREQ.softFail <= AZ_CRON_SOFTFAIL_TOLERANCE && !_azHoles.length;
        if (_azHoles.length) console.warn(`NOT caching analyzer payload (${_azWin}) — no creatives for spending channel(s): ${_azHoles.join(', ')}`);
        // Connectors Windsor refused (not connected): named on the payload so the
        // page can say why a channel is empty instead of implying no spend.
        if (result && Object.keys(SUBREQ.unavail || {}).length) result.unavailableConnectors = Object.assign({}, SUBREQ.unavail);
        if (!_azOk) console.warn(`NOT caching analyzer payload (${_azWin}) — ${subreqSummary()}`);
        else if (SUBREQ.softFail) console.warn(`caching analyzer payload (${_azWin}) WITH ${SUBREQ.softFail} soft failure(s) — ${subreqSummary()}`);
        // A degraded run can come back MISSING WHOLE CHANNELS, and the dashboard
        // renders that as "No <channel> data available for this window" — which
        // reads as "there was no spend", not as "the fetch fell short". When the
        // last good payload covers a channel this one lost, it is the more
        // truthful answer even though it is older.
        if (_azStale) {
          const _chOf = (x) => Object.keys((x && x.channels) || {});
          const _lost = _chOf(_azStale.data).filter(c => _chOf(result).indexOf(c) < 0);
          if (_lost.length) return _azServeStale(`live run lost channel(s): ${_lost.join(', ')}`);
          // Same for a lost creative list, when the older payload still has it.
          const _staleHas = _azHoles.filter(c => ((((_azStale.data.channels || {})[c]) || {}).creatives || []).length);
          if (_staleHas.length) return _azServeStale(`live run lost creatives for: ${_staleHas.join(', ')}`);
        }
        if (env.CONTENT_STORE && _azOk) {
          kvOp();
          try {
            const blob = JSON.stringify({ t: Date.now(), data: result });
            if (blob.length < 20*1024*1024) await env.CONTENT_STORE.put(_azCk, blob, { expirationTtl: AZ_CACHE_RETAIN_SEC });
          } catch(e) { /* best-effort */ }
        }
        return jr(result);
      } catch(err) {
        console.error('Analyzer error:', err);
        // Last good payload beats an error banner. Only when there is none does
        // this report the failure.
        if (_azStale) return _azServeStale(err && err.message);
        return jr({ error: 'Internal error', detail: err.message }, 500);
      }
    }

    // POST /api/content → Content Studio static data
    if (request.method === 'POST' && url.pathname === '/api/content') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      // Merge saved state if KV is available
      let saved = null;
      if (env.CONTENT_STORE) {
        try {
          kvOp();
          const raw = await env.CONTENT_STORE.get('content_state');
          if (raw) saved = JSON.parse(raw);
        } catch(e) { /* KV read failed, use defaults */ }
      }
      const response = { ...CONTENT_DATA };
      if (saved) response._saved = saved;
      return jr(response);
    }

    // POST /api/content/ai → Anthropic API proxy for Content Studio AI features
    if (request.method === 'POST' && url.pathname === '/api/content/ai') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const result = await proxyAnthropicAI(body.aiBody, env);
        return jr(result);
      } catch(err) { return jr({ error: 'AI proxy error', detail: err.message }, 500); }
    }

    // POST /api/pq → Read prequalification results from KV (synced across devices)
    // Returns the global PQ map: { [dealId]: { pq: 'Y'|'N'|'S'|'?', reason: '...' } }
    if (request.method === 'POST' && url.pathname === '/api/pq') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      if (!env.CONTENT_STORE) return jr({ pqMap: {}, _kvAvailable: false });
      try {
        kvOp();
        const raw = await env.CONTENT_STORE.get('pq_results');
        const pqMap = raw ? JSON.parse(raw) : {};
        return jr({ pqMap, _kvAvailable: true });
      } catch(err) { return jr({ pqMap: {}, _kvAvailable: true, _readError: err.message }); }
    }

    // POST /api/pq/save → Save prequalification results to KV (synced across devices)
    // Body: { password, pqMap: {[dealId]: {pq, reason}}, mode: 'merge'|'replace' }
    // - 'merge' (default): merges body.pqMap into stored map, body wins on conflict
    // - 'replace': overwrites stored map entirely (used by Clear All)
    // POST /api/csession/actions → Creative Session per-creative action log.
    // Body shape:
    //   { password, load: true }                          → returns { ok, actions }
    //   { password, actions: { '<name>': {action,ts,...} } }  → merges into KV
    //   { password, actions: { '<name>': null } }         → removes that entry
    // Stored at KV key 'csession_actions' as a flat { creativeName -> entry } map.
    if (request.method === 'POST' && url.pathname === '/api/csession/actions') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      if (!env.CONTENT_STORE) return jr({ ok: false, error: 'KV not configured' }, 200);
      try {
        let existing = {};
        try {
          kvOp();
          const raw = await env.CONTENT_STORE.get('csession_actions');
          if (raw) existing = JSON.parse(raw);
        } catch(e) { /* treat as empty */ }
        // Load-only request
        if (body.load) return jr({ ok: true, actions: existing });
        // Save: merge incoming, allow null to delete
        const incoming = body.actions || {};
        const final = { ...existing };
        for (const k of Object.keys(incoming)) {
          if (incoming[k] == null) { delete final[k]; }
          else { final[k] = incoming[k]; }
        }
        kvOp();
        await env.CONTENT_STORE.put('csession_actions', JSON.stringify(final));
        return jr({ ok: true, count: Object.keys(final).length, savedAt: new Date().toISOString(), actions: final });
      } catch(err) { return jr({ ok: false, error: 'Save error', detail: err.message }, 500); }
    }

    if (request.method === 'POST' && url.pathname === '/api/pq/save') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      if (!env.CONTENT_STORE) {
        return jr({ ok: false, error: 'KV not configured. Run: npx wrangler kv namespace create CONTENT_STORE' }, 200);
      }
      try {
        const incoming = body.pqMap || {};
        const mode = body.mode === 'replace' ? 'replace' : 'merge';
        let final = incoming;
        if (mode === 'merge') {
          let existing = {};
          try {
            kvOp();
            const raw = await env.CONTENT_STORE.get('pq_results');
            if (raw) existing = JSON.parse(raw);
          } catch(e) { /* read failed, treat as empty */ }
          final = { ...existing, ...incoming };
        }
        kvOp();
        await env.CONTENT_STORE.put('pq_results', JSON.stringify(final));
        return jr({ ok: true, count: Object.keys(final).length, savedAt: new Date().toISOString() });
      } catch(err) { return jr({ ok: false, error: 'Save error', detail: err.message }, 500); }
    }

    // POST /api/content/save → Save content modifications to KV
    if (request.method === 'POST' && url.pathname === '/api/content/save') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        if (env.CONTENT_STORE) {
          kvOp();
          await env.CONTENT_STORE.put('content_state', JSON.stringify({
            posts: body.posts || [],
            irfan: body.irfan || [],
            ideas: body.ideas || [],
            done: body.done || {},
            savedAt: new Date().toISOString(),
          }));
          return jr({ ok: true, savedAt: new Date().toISOString() });
        } else {
          return jr({ ok: false, error: 'KV not configured. Run: npx wrangler kv namespace create CONTENT_STORE' }, 200);
        }
      } catch(err) { return jr({ error: 'Save error', detail: err.message }, 500); }
    }

    // POST /api/websites → Lazy website URL lookup (separate invocation, own subrequest budget)
    // Takes deal IDs, returns {dealId: domain} map via v3 company associations
    if (request.method === 'POST' && url.pathname === '/api/websites') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      const dealIds = (body.dealIds || []).slice(0, 10); // max 10 per batch
      if (!dealIds.length) return jr({ websites: {} });
      const hsToken = env.HUBSPOT_TOKEN;
      if (!hsToken) return jr({ websites: {} });
      try {
        const companyAssoc = {};
        // Sequential association lookups (1 at a time to avoid 429s and subrequest limits)
        for (let i = 0; i < dealIds.length; i++) {
          const did = dealIds[i];
          for (let attempt = 0; attempt < 3; attempt++) {
            try {
              const r = await fetch(`https://api.hubapi.com/crm/v3/objects/deals/${did}/associations/companies`, {
                headers: { 'Authorization': `Bearer ${hsToken}` }
              });
              if (r.status === 429) { await sleep(500 * (attempt + 1)); continue; }
              if (!r.ok) { azDrain(r); break; }
              const data = await r.json();
              const cid = data.results?.[0]?.id || data.results?.[0]?.toObjectId;
              if (cid) companyAssoc[String(did)] = String(cid);
              break;
            } catch(e) { break; }
          }
        }
        // Batch read companies
        const uniqueIds = [...new Set(Object.values(companyAssoc))];
        const websites = {};
        if (uniqueIds.length) {
          const r = await fetch('https://api.hubapi.com/crm/v3/objects/companies/batch/read', {
            method: 'POST',
            headers: { 'Authorization': `Bearer ${hsToken}`, 'Content-Type': 'application/json' },
            body: JSON.stringify({ inputs: uniqueIds.map(id => ({ id })), properties: ['domain', 'website'] }),
          });
          if (r.ok) {
            const d = await r.json();
            const companyDomains = {};
            for (const c of (d.results || [])) {
              companyDomains[String(c.id)] = c.properties?.domain || c.properties?.website || '';
            }
            for (const [did, cid] of Object.entries(companyAssoc)) {
              if (companyDomains[cid]) websites[did] = companyDomains[cid];
            }
          }
        }
        console.log(`/api/websites: ${dealIds.length} in → ${Object.keys(companyAssoc).length} assoc → ${Object.keys(websites).length} domains`);
        return jr({ websites });
      } catch(err) { console.error('Website API error:', err.message); return jr({ websites: {} }); }
    }

    // POST /api/engagement → HubSpot contact email engagement data for deals
    if (request.method === 'POST' && url.pathname === '/api/engagement') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      const dealIds = (body.dealIds || []).slice(0, 10);
      if (!dealIds.length) return jr({ engagement: {} });
      const hsToken = env.HUBSPOT_TOKEN;
      if (!hsToken) return jr({ engagement: {} });
      try {
        // Step 1: Sequential association lookups (deal → contact)
        const dealContactMap = {};
        for (let i = 0; i < dealIds.length; i++) {
          const did = dealIds[i];
          for (let attempt = 0; attempt < 3; attempt++) {
            try {
              const r = await fetch(`https://api.hubapi.com/crm/v3/objects/deals/${did}/associations/contacts`, {
                headers: { Authorization: `Bearer ${hsToken}` },
              });
              if (r.status === 429) { await sleep(500 * (attempt + 1)); continue; }
              if (!r.ok) { azDrain(r); break; }
              const d = await r.json();
              const cid = d.results?.[0]?.id || d.results?.[0]?.toObjectId;
              if (cid) dealContactMap[String(did)] = String(cid);
              break;
            } catch { break; }
          }
        }
        // Step 2: Batch-read contacts with engagement properties
        const contactIds = [...new Set(Object.values(dealContactMap))];
        const engagementProps = [
          'hs_sales_email_last_opened','hs_sales_email_last_clicked','hs_sales_email_last_replied',
          'notes_last_contacted',
          'hs_sequences_is_enrolled','hs_latest_sequence_enrolled','hs_latest_sequence_enrolled_date'
        ];
        const contactData = {};
        if (contactIds.length) {
          const batchBody = { inputs: contactIds.map(id => ({ id })), properties: engagementProps };
          const batchRes = await fetch('https://api.hubapi.com/crm/v3/objects/contacts/batch/read', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${hsToken}` },
            body: JSON.stringify(batchBody),
          });
          if (batchRes.ok) {
            const bd = await batchRes.json();
            for (const c of (bd.results || [])) {
              const p = c.properties || {};
              contactData[c.id] = {
                lastOpen: p.hs_sales_email_last_opened || null,
                lastClick: p.hs_sales_email_last_clicked || null,
                lastReply: p.hs_sales_email_last_replied || null,
                lastContacted: p.notes_last_contacted || null,
                hasOpen: !!p.hs_sales_email_last_opened,
                hasClick: !!p.hs_sales_email_last_clicked,
                hasReply: !!p.hs_sales_email_last_replied,
                inSequence: p.hs_sequences_is_enrolled === 'true',
                sequenceName: p.hs_latest_sequence_enrolled || '',
                seqEnrolledDate: p.hs_latest_sequence_enrolled_date || null,
              };
            }
          }
        }
        // Step 3: Map back to deal IDs
        const engagement = {};
        for (const [did, cid] of Object.entries(dealContactMap)) {
          engagement[did] = contactData[cid] || null;
        }
        console.log(`/api/engagement: ${dealIds.length} deals → ${contactIds.length} contacts → ${Object.keys(engagement).length} with data`);
        return jr({ engagement });
      } catch(err) { console.error('Engagement error:', err.message); return jr({ engagement: {}, error: err.message }); }
    }

    // POST /api/outbound → Apollo sequence data
    if (request.method === 'POST' && url.pathname === '/api/outbound') {
      console.log('/api/outbound: handler reached');
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) { console.log('/api/outbound: not signed in'); return jr({ error: 'Unauthorized' }, 401); }
      const apolloKey = env.APOLLO_API_KEY;
      if (!apolloKey) { console.log('/api/outbound: no APOLLO_API_KEY'); return jr({ error: 'APOLLO_API_KEY not configured. Run: npx wrangler secret put APOLLO_API_KEY' }); }
      console.log('/api/outbound: key present, length=' + apolloKey.length);
      try {
        // Fetch all sequences (this has built-in stats — main data source)
        const seqRes = await fetch('https://api.apollo.io/api/v1/emailer_campaigns/search', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'x-api-key': apolloKey },
          body: JSON.stringify({ per_page: '50' }),
        });
        if (!seqRes.ok) {
          const errTxt = await seqRes.text().catch(()=>'');
          console.error(`Apollo seq failed: ${seqRes.status} ${errTxt.substring(0,300)}`);
          return jr({ error: `Apollo API error: ${seqRes.status}`, detail: errTxt.substring(0,200) });
        }
        const seqData = await seqRes.json();
        const sequences = (seqData.emailer_campaigns || []).map(s => ({
          id: s.id, name: s.name, active: s.active, num_steps: s.num_steps,
          scheduled: s.unique_scheduled||0, delivered: s.unique_delivered||0,
          opened: s.unique_opened_unfiltered||s.unique_opened||0,
          clicked: s.unique_clicked_unfiltered||s.unique_clicked||0,
          replied: s.unique_replied||0, bounced: s.unique_bounced||0,
          unsubscribed: s.unique_unsubscribed||0, demoed: s.unique_demoed||0,
          spam_blocked: s.unique_spam_blocked||0,
          // Use Apollo's pre-calculated rates (unfiltered = includes bots, matches Apollo UI)
          open_rate: (s.open_rate_unfiltered||s.open_rate||0)*100,
          click_rate: (s.click_rate_unfiltered||s.click_rate||0)*100,
          reply_rate: (s.reply_rate||0)*100,
          bounce_rate: (s.bounce_rate||0)*100,
          demo_rate: (s.demo_rate||0)*100,
          last_used: s.last_used_at||'', created: s.created_at||'',
        }));
        console.log(`/api/outbound: ${sequences.length} sequences (${sequences.filter(s=>s.active).length} active)`);

        // Fetch HubSpot deals with utm_medium = 'abm' for demo count
        let abmDemos = 0;
        const hsToken = env.HUBSPOT_TOKEN;
        if (hsToken) {
          try {
            const abmRes = await fetch('https://api.hubapi.com/crm/v3/objects/deals/search', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${hsToken}` },
              body: JSON.stringify({
                filterGroups: [{ filters: [
                  { propertyName: 'utm_medium', operator: 'EQ', value: 'abm' },
                  { propertyName: 'date_demo_booked', operator: 'HAS_PROPERTY' },
                ]}],
                properties: ['utm_medium'],
                limit: 1,
              }),
            });
            if (abmRes.ok) {
              const abmData = await abmRes.json();
              abmDemos = abmData.total || 0;
            }
            console.log(`/api/outbound: ABM demos = ${abmDemos}`);
          } catch(e) { console.log('ABM demo count error (non-fatal):', e.message); }
        }

        // Try analytics trend (optional — skip if fails)
        let trend = [];
        try {
          const trendRes = await fetch('https://api.apollo.io/api/v1/analytics/report/sync', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'x-api-key': apolloKey },
            body: JSON.stringify({
              metrics: ['num_emails_sent','num_emails_opened','num_emails_replied','num_emails_clicked'],
              date_range: { modality: 'last_3_months' },
              group_by: ['smart_datetime_week'],
            }),
          });
          if (trendRes.ok) {
            const td = await trendRes.json();
            trend = (td.data || td.results || td.rows || []).map(r => {
              const dims = r.dimension_values || r.dimensions || [];
              return { week: dims[0]||r.group||'', sent: r.num_emails_sent||r.metrics?.[0]||0, opened: r.num_emails_opened||r.metrics?.[1]||0, replied: r.num_emails_replied||r.metrics?.[2]||0, clicked: r.num_emails_clicked||r.metrics?.[3]||0 };
            });
          } else { console.log('Apollo trend skipped:', trendRes.status); }
        } catch(e) { console.log('Apollo trend error (non-fatal):', e.message); }

        // Try step-level data per active sequence (optional)
        const activeSeqs = sequences.filter(s => s.active);
        let stepData = {};
        for (const seq of activeSeqs.slice(0, 3)) {
          try {
            const stepRes = await fetch('https://api.apollo.io/api/v1/analytics/report/sync', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json', 'x-api-key': apolloKey },
              body: JSON.stringify({
                metrics: ['num_emails_sent','num_emails_opened','num_emails_replied','num_emails_clicked'],
                date_range: { modality: 'all_time' },
                filters: { emailer_campaign_ids: [seq.id] },
                group_by: ['emailer_touch_id'],
              }),
            });
            if (stepRes.ok) {
              const sd = await stepRes.json();
              stepData[seq.id] = (sd.data || sd.results || sd.rows || []).map(r => {
                const dims = r.dimension_values || r.dimensions || [];
                return { step: dims[0]||r.group||'', sent: r.num_emails_sent||0, opened: r.num_emails_opened||0, replied: r.num_emails_replied||0, clicked: r.num_emails_clicked||0 };
              });
            }
          } catch(e) { /* step data optional */ }
        }
        return jr({ sequences, trend, stepData, abmDemos, generatedAt: new Date().toISOString() });
      } catch(err) { console.error('Outbound error:', err.message); return jr({ error: 'Outbound error', detail: err.message }, 500); }
    }

    // POST /api/content/adlibrary → Meta Ad Library API (real competitor ads)
    if (request.method === 'POST' && url.pathname === '/api/content/adlibrary') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      if (!env.META_AD_LIBRARY_TOKEN) return jr({ error: 'META_AD_LIBRARY_TOKEN not configured. Run: npx wrangler secret put META_AD_LIBRARY_TOKEN' }, 200);
      try {
        const searchTerm = body.search_term || '';
        const country = body.country || 'US';
        const limit = body.limit || 5;
        const fields = [
          'id', 'ad_creative_bodies', 'ad_creative_link_titles',
          'ad_creative_link_descriptions', 'ad_creative_link_captions',
          'ad_snapshot_url', 'ad_delivery_start_time', 'ad_delivery_stop_time',
          'page_name', 'publisher_platforms', 'impressions', 'spend',
          'estimated_audience_size', 'languages'
        ].join(',');

        const graphUrl = `https://graph.facebook.com/v25.0/ads_archive?` +
          `search_terms=${encodeURIComponent(searchTerm)}` +
          `&ad_reached_countries=['${country}']` +
          `&ad_type=ALL` +
          `&ad_active_status=ACTIVE` +
          `&fields=${fields}` +
          `&limit=${limit}` +
          `&access_token=${env.META_AD_LIBRARY_TOKEN}`;

        const res = await fetch(graphUrl);
        const data = await res.json();

        if (data.error) {
          return jr({ error: 'Meta API error', detail: data.error.message || JSON.stringify(data.error).substring(0, 300), code: data.error.code }, 200);
        }

        // Transform to clean format
        const ads = (data.data || []).map(ad => ({
          id: ad.id,
          page_name: ad.page_name || searchTerm,
          headline: (ad.ad_creative_link_titles || [])[0] || '',
          body: (ad.ad_creative_bodies || [])[0] || '',
          description: (ad.ad_creative_link_descriptions || [])[0] || '',
          caption: (ad.ad_creative_link_captions || [])[0] || '',
          snapshot_url: ad.ad_snapshot_url || '',
          started: ad.ad_delivery_start_time || '',
          stopped: ad.ad_delivery_stop_time || null,
          platforms: ad.publisher_platforms || [],
          impressions: ad.impressions || null,
          spend: ad.spend || null,
          audience_size: ad.estimated_audience_size || null,
          library_url: `https://www.facebook.com/ads/library/?id=${ad.id}`,
        }));

        return jr({ ok: true, search_term: searchTerm, country, count: ads.length, ads, has_more: !!data.paging?.next });
      } catch(err) { return jr({ error: 'Ad Library fetch error', detail: err.message }, 500); }
    }

    // POST /api/content/imagegen → Gemini image generation
    if (request.method === 'POST' && url.pathname === '/api/content/imagegen') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      if (!env.GEMINI_API_KEY) return jr({ error: 'GEMINI_API_KEY not configured. Run: npx wrangler secret put GEMINI_API_KEY' }, 200);
      try {
        const prompt = body.prompt || 'A professional marketing ad creative';
        const aspectRatio = body.aspectRatio || '1:1';

        // Gemini 3.1 Flash Image Preview (Nano Banana 2) — matches Google's exact REST format
        const geminiRes = await fetch(
          `https://generativelanguage.googleapis.com/v1beta/models/gemini-3.1-flash-image-preview:generateContent?key=${env.GEMINI_API_KEY}`,
          {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              contents: [{ role: 'user', parts: [{ text: prompt }] }],
              generationConfig: {
                responseModalities: ['IMAGE', 'TEXT'],
                thinkingConfig: { thinkingLevel: 'MINIMAL' },
                imageConfig: { aspectRatio: aspectRatio }
              }
            })
          }
        );

        if (geminiRes.ok) {
          const data = await geminiRes.json();
          const parts = data.candidates?.[0]?.content?.parts || [];
          const imgPart = parts.find(p => p.inlineData);
          if (imgPart) {
            return jr({ ok: true, image: imgPart.inlineData.data, mimeType: imgPart.inlineData.mimeType || 'image/png', model: 'gemini-3.1-flash-image-preview' });
          }
          // Model returned text but no image
          const textPart = parts.find(p => p.text);
          return jr({ error: 'No image generated', detail: textPart?.text || 'Model returned no image data' }, 200);
        }

        const errText = await geminiRes.text().catch(() => 'Unknown error');
        return jr({ error: 'Image generation failed', detail: errText.substring(0, 400) }, 200);
      } catch(err) { return jr({ error: 'Image generation error', detail: err.message }, 500); }
    }

    // POST /api/content/social → Live organic social data from Windsor
    if (request.method === 'POST' && url.pathname === '/api/content/social') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const apiKey = env.WINDSOR_API_KEY;
        const period = body.period || 'last_30d';
        const baseUrl = 'https://connectors.windsor.ai';
        // Support explicit date range for prior period comparison
        const dateParam = body.dateFrom && body.dateTo
          ? `date_from=${body.dateFrom}&date_to=${body.dateTo}`
          : `date_preset=${period}`;

        // Fetch all 3 organic channels in parallel
        const [liDaily, liPosts, igDaily, igPosts, ttDaily, ttPosts] = await Promise.all([
          fetch(`${baseUrl}/linkedin_organic?api_key=${apiKey}&${dateParam}&fields=date,organization_follower_count,account_analytics_impression_count,account_analytics_click_count,account_analytics_like_count,account_analytics_comment_count,account_analytics_share_count,account_analytics_engagement&page_size=5000`).then(r=>r.json()).then(d=>d.data||[]).catch(()=>[]),
          fetch(`${baseUrl}/linkedin_organic?api_key=${apiKey}&${dateParam}&fields=share_text,share_impression_count,share_clicks_count,share_like_count,share_comment_count,share_published_time,share_url&page_size=5000`).then(r=>r.json()).then(d=>d.data||[]).catch(()=>[]),
          fetch(`${baseUrl}/instagram?api_key=${apiKey}&${dateParam}&fields=date,followers_count,reach,likes,comments,shares,saves&page_size=5000`).then(r=>r.json()).then(d=>d.data||[]).catch(()=>[]),
          fetch(`${baseUrl}/instagram?api_key=${apiKey}&${dateParam}&fields=media_caption,media_like_count,media_comments_count,media_shares,media_saved,media_reach,media_plays,media_type,media_permalink,media_thumbnail_url&page_size=5000`).then(r=>r.json()).then(d=>d.data||[]).catch(()=>[]),
          fetch(`${baseUrl}/tiktok_organic?api_key=${apiKey}&${dateParam}&fields=date,total_followers_count,followers_count,likes,comments,shares,profile_views,video_views&page_size=5000`).then(r=>r.json()).then(d=>d.data||[]).catch(()=>[]),
          fetch(`${baseUrl}/tiktok_organic?api_key=${apiKey}&${dateParam}&fields=video_caption,video_likes,video_comments,video_shares,video_views_count,video_share_url,video_thumbnail_url,video_create_datetime&page_size=5000`).then(r=>r.json()).then(d=>d.data||[]).catch(()=>[]),
        ]);

        // Aggregate LinkedIn daily
        let liImps=0,liClicks=0,liLikes=0,liComments=0,liShares=0,liFollowers=0;
        for (const r of liDaily) {
          liImps+=parseFloat(r.account_analytics_impression_count)||0;
          liClicks+=parseFloat(r.account_analytics_click_count)||0;
          liLikes+=parseFloat(r.account_analytics_like_count)||0;
          liComments+=parseFloat(r.account_analytics_comment_count)||0;
          liShares+=parseFloat(r.account_analytics_share_count)||0;
          const fc=parseInt(r.organization_follower_count);if(fc>liFollowers)liFollowers=fc;
        }

        // Aggregate Instagram daily
        let igReach=0,igLikes=0,igComments=0,igShares=0,igSaves=0,igFollowers=0;
        for (const r of igDaily) {
          igReach+=parseFloat(r.reach)||0;
          igLikes+=parseFloat(r.likes)||0;
          igComments+=parseFloat(r.comments)||0;
          igShares+=parseFloat(r.shares)||0;
          igSaves+=parseFloat(r.saves)||0;
          const fc=parseInt(r.followers_count);if(fc>igFollowers)igFollowers=fc;
        }

        // Aggregate TikTok daily
        let ttViews=0,ttLikes=0,ttComments=0,ttShares=0,ttFollowers=0,ttNewFollowers=0;
        for (const r of ttDaily) {
          ttViews+=parseFloat(r.video_views)||0;
          ttLikes+=parseFloat(r.likes)||0;
          ttComments+=parseFloat(r.comments)||0;
          ttShares+=parseFloat(r.shares)||0;
          const tfc=parseInt(r.total_followers_count);if(tfc>ttFollowers)ttFollowers=tfc;
          ttNewFollowers+=parseInt(r.followers_count)||0;
        }

        // Top posts by engagement
        const liTopPosts = liPosts.filter(p=>p.share_text).sort((a,b)=>((b.share_like_count||0)+(b.share_comment_count||0)+(b.share_clicks_count||0))-((a.share_like_count||0)+(a.share_comment_count||0)+(a.share_clicks_count||0))).slice(0,5).map(p=>({
          text:(p.share_text||'').substring(0,120),impressions:p.share_impression_count||0,clicks:p.share_clicks_count||0,likes:p.share_like_count||0,comments:p.share_comment_count||0,date:p.share_published_time,url:p.share_url
        }));
        const igTopPosts = igPosts.filter(p=>p.media_caption).sort((a,b)=>((b.media_like_count||0)+(b.media_comments_count||0)+(b.media_shares||0))-((a.media_like_count||0)+(a.media_comments_count||0)+(a.media_shares||0))).slice(0,5).map(p=>({
          text:(p.media_caption||'').substring(0,120),likes:p.media_like_count||0,comments:p.media_comments_count||0,shares:p.media_shares||0,saves:p.media_saved||0,reach:p.media_reach||0,type:p.media_type,url:p.media_permalink,thumb:p.media_thumbnail_url
        }));
        const ttTopPosts = ttPosts.filter(p=>p.video_caption).sort((a,b)=>((b.video_likes||0)+(b.video_comments||0)+(b.video_shares||0))-((a.video_likes||0)+(a.video_comments||0)+(a.video_shares||0))).slice(0,5).map(p=>({
          text:(p.video_caption||'').substring(0,120),likes:p.video_likes||0,comments:p.video_comments||0,shares:p.video_shares||0,views:p.video_views_count||0,date:p.video_create_datetime,url:p.video_share_url,thumb:p.video_thumbnail_url
        }));

        return jr({
          period,
          linkedin:{followers:liFollowers,impressions:liImps,clicks:liClicks,likes:liLikes,comments:liComments,shares:liShares,ctr:liImps>0?(liClicks/liImps*100):0,days:liDaily.length,topPosts:liTopPosts,daily:liDaily.map(r=>({date:r.date,impressions:parseFloat(r.account_analytics_impression_count)||0,clicks:parseFloat(r.account_analytics_click_count)||0,likes:parseFloat(r.account_analytics_like_count)||0}))},
          instagram:{followers:igFollowers,reach:igReach,likes:igLikes,comments:igComments,shares:igShares,saves:igSaves,days:igDaily.length,topPosts:igTopPosts,daily:igDaily.map(r=>({date:r.date,reach:parseFloat(r.reach)||0,likes:parseFloat(r.likes)||0}))},
          tiktok:{followers:ttFollowers,views:ttViews,likes:ttLikes,comments:ttComments,shares:ttShares,days:ttDaily.length,topPosts:ttTopPosts,daily:ttDaily.map(r=>({date:r.date,views:parseFloat(r.video_views)||0,likes:parseFloat(r.likes)||0}))},
        });
      } catch(err) { return jr({ error: 'Social data error', detail: err.message }, 500); }
    }

    // POST /api/sales → Sales Dashboard API
    if (request.method === 'POST' && url.pathname === '/api/sales') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const result = await fetchSalesData(body.mode || 'preDemoData', env);
        return jr(result);
      } catch(err) { console.error('Sales API error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    // POST /api/bd → BD Dashboard API
    if (request.method === 'POST' && url.pathname === '/api/bd') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const result = await fetchBDData(env, body.fresh === true);
        return jr(result);
      } catch(err) { console.error('BD API error:', err); return jr({ error: 'Internal error', detail: err.message }, 500); }
    }

    // POST /api/bd-app → the app brand book from Metabase, for the BD Tracker's
    // brand count, MRR, Future MRR, churn and Reconciliation tab. Same guard as
    // /api/bd. A Metabase failure comes back as {error} with a 502, never as an
    // empty book, so the page can say the app data is missing instead of
    // drawing zeros.
    // POST /api/bd-waterfall → the Metabase Churn Waterfall question, live
    // (BD Tracker's Churn Waterfall tab). {fresh:true} skips the 30-min cache.
    if (request.method === 'POST' && url.pathname === '/api/bd-waterfall') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try { return jr(await fetchBdWaterfall(env, body && body.fresh === true)); }
      catch (err) { console.error('BD waterfall endpoint error:', err); return jr({ error: 'Churn Waterfall unavailable', detail: String(err && err.message || err).slice(0, 300) }, 502); }
    }

    // POST /api/growth → Growth Overview months. {fresh:true} skips the 30-min cache.
    if (request.method === 'POST' && url.pathname === '/api/growth') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try { return jr(await fetchGrowth(env, body && body.fresh === true)); }
      catch (err) { console.error('Growth endpoint error:', err); return jr({ error: 'Growth data unavailable', detail: String(err && err.message || err).slice(0, 300) }, 502); }
    }

    // POST /api/growth-signed → Growth Overview's Signed Brands per month (the BD
    // Tracker's card), on its own request: it reads the BD deals and the app book.
    if (request.method === 'POST' && url.pathname === '/api/growth-signed') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try { return jr(await fetchGrowthSigned(env, body && body.fresh === true)); }
      catch (err) { console.error('Growth signed endpoint error:', err); return jr({ error: 'Signed Brands unavailable', detail: String(err && err.message || err).slice(0, 300) }, 502); }
    }

    // POST /api/signed-brands → the BD Tracker's Signed Brands card for the Brand
    // Dashboard's window, prior window and last month (Revenue Outcome counts).
    if (request.method === 'POST' && url.pathname === '/api/signed-brands') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try { return jr(await fetchSignedBrands(env, body || {})); }
      catch (err) { console.error('Signed brands endpoint error:', err); return jr({ error: 'Signed Brands unavailable', detail: String(err && err.message || err).slice(0, 300) }, 502); }
    }

    if (request.method === 'POST' && url.pathname === '/api/bd-app') {
      try { await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try { return jr(await fetchBdApp(env)); }
      catch (err) { console.error('BD app endpoint error:', err); return jr({ error: 'App data unavailable', detail: String(err && err.message || err).slice(0, 300) }, 502); }
    }

    // POST /api/bd/lookup-companies → fetch company names for a list of IDs.
    // Dedicated endpoint so it gets its own fresh subrequest budget,
    // separate from /api/bd which spends most of its budget on deal
    // pagination + association batches. Results are written to KV
    // (key 'bd_company_cache_v5') so /api/bd picks them up on next load.
    if (request.method === 'POST' && url.pathname === '/api/bd/lookup-companies') {
      let body;
      try { body = await request.json(); } catch { return jr({ error: 'Invalid JSON' }, 400); }
      if (!(await authed())) return jr({ error: 'Unauthorized' }, 401);
      try {
        const result = await lookupBDCompanies(env, body.companyIds || [], body.fresh === true);
        return jr({ ok: true, ...result });
      } catch(err) { console.error('BD lookup error:', err); return jr({ ok: false, error: 'Internal error', detail: err.message }, 500); }
    }

    return jr({ error: 'Not found' }, 404);
  },
};

// __DASHBOARD_HTML_PLACEHOLDER__ — build.js replaces this line
const _DASHBOARD_B64 = '';
const DASHBOARD_HTML = (() => { try { const b = atob(_DASHBOARD_B64); const bytes = new Uint8Array(b.length); for(let i=0;i<b.length;i++) bytes[i]=b.charCodeAt(i); return new TextDecoder().decode(bytes); } catch(e) { return '<html><body>Dashboard failed to load: '+e.message+'</body></html>'; } })();

const _SALES_B64 = '';
const SALES_HTML = (() => { try { const b = atob(_SALES_B64); const bytes = new Uint8Array(b.length); for(let i=0;i<b.length;i++) bytes[i]=b.charCodeAt(i); return new TextDecoder().decode(bytes); } catch(e) { return '<html><body>Sales Dashboard failed to load: '+e.message+'</body></html>'; } })();

const _BD_B64 = '';
const BD_HTML = (() => { try { const b = atob(_BD_B64); const bytes = new Uint8Array(b.length); for(let i=0;i<b.length;i++) bytes[i]=b.charCodeAt(i); return new TextDecoder().decode(bytes); } catch(e) { return '<html><body>BD Dashboard failed to load: '+e.message+'</body></html>'; } })();
const _GROWTH_B64 = '';
const GROWTH_HTML = (() => { try { const b = atob(_GROWTH_B64); const bytes = new Uint8Array(b.length); for(let i=0;i<b.length;i++) bytes[i]=b.charCodeAt(i); return new TextDecoder().decode(bytes); } catch(e) { return '<html><body>Growth Overview failed to load: '+e.message+'</body></html>'; } })();
// The chat bubble's script (chat-widget.js), inlined by build.js.
const _CHATW_B64 = '';
const CHAT_WIDGET_JS = (() => { try { const b = atob(_CHATW_B64); const bytes = new Uint8Array(b.length); for(let i=0;i<b.length;i++) bytes[i]=b.charCodeAt(i); return new TextDecoder().decode(bytes); } catch(e) { return '/* chat widget failed to load */'; } })();

function jr(data, status=200) {
  return new Response(JSON.stringify(data), { status, headers: { 'Content-Type':'application/json','Access-Control-Allow-Origin':'*' } });
}
