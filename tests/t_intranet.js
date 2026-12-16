// Intranet homepage metrics (2026-12-04): the payload the 15-minute cron sends
// to the company intranet. Checked against the intranet's rules as its contract
// states them (frontrow-intranet docs/MARKETING_DASHBOARD_INTEGRATION.md),
// written out again here rather than through the worker's own intranetProblems,
// so one mistake in both places cannot agree with itself.
const fs=require('fs'),vm=require('vm');
let pass=0,fail=0;
const ck=(n,g,w)=>{const ok=JSON.stringify(g)===JSON.stringify(w);console.log((ok?'PASS ':'FAIL ')+n+'  got='+JSON.stringify(g)+(ok?'':' want='+JSON.stringify(w)));ok?pass++:fail++;};
const src=fs.readFileSync(process.env.WORKER_SRC||'worker.js','utf8');
const logs=[];
const say=k=>(...a)=>logs.push(k+' '+a.join(' '));
const W={console:{log:say('log'),warn:say('warn'),error:say('error')},TextEncoder,TextDecoder,TransformStream,ReadableStream,Response,setTimeout,URL};
vm.createContext(W);
vm.runInContext(src.slice(0,src.indexOf('\nexport default'))+'\nObject.assign(globalThis,{INTRANET_CRON,INTRANET_METRICS,INTRANET_METRICS_PAUSED,INTRANET_CLINICIANS_SQL,INTRANET_GOAL_REGULAR_DEMOS,INTRANET_GOAL_CLINICIAN_SIGNUPS,intranetPayload,intranetProblems,bdBrandKind,bdBrandPartners,intranetActiveBrands,INTRANET_ACTIVE_HIST,intranetPilotConversion,intranetWidgetBrands,intranetWidgetBrandsSql,intranetReviews,intranetReviewsSql,intranetWebsite,intranetOnboarded,intranetChurned,intranetChats,intranetInvoices,intranetTickets,PYLON_PAGE,PYLON_MAX_PAGES,_baSummaryRc,_baSummary,intranetDelta,intranetBig,intranetCount,intranetSameDayLastMonth,intranetActiveHistory,intranetPost,intranetPush,intranetWidgetSql,intranetRevenue,BD_WF_LAST,INTRANET_BILLING_TRY,INTRANET_BILLING_RETRY_SEC,INTRANET_BILLING_REBUILD_SEC,INTRANET_BRANDS_MINUTE,INTRANET_BRANDS_PER_QUERY,MB_ROW_CAP,intranetBrandsSql,intranetBrandSite,intranetBrandName,intranetBrandList,intranetPushBrands,intranetPushAll});',W);

// ── The intranet's rules, from its contract ─────────────────────────────────
const KEY=/^[a-z0-9][a-z0-9_.-]{0,63}$/;
function contract(body){
  const p=[];
  if(!body||!Array.isArray(body.metrics)||body.metrics.length<1||body.metrics.length>50)return['1 to 50 metrics'];
  if(typeof body.generated_at!=='string'||!/(Z|[+-]\d\d:\d\d)$/.test(body.generated_at)||isNaN(Date.parse(body.generated_at)))p.push('generated_at is not ISO 8601 with a zone');
  const seen=new Set();
  body.metrics.forEach(m=>{
    if(!KEY.test(m.key))p.push(m.key+': key');
    if(seen.has(m.key))p.push(m.key+': twice');seen.add(m.key);
    if(typeof m.value_display!=='string'||m.value_display.length<1||m.value_display.length>24)p.push(m.key+': value_display');
    for(const f of['value_numeric','delta_pct'])if(!(m[f]===null||(typeof m[f]==='number'&&Number.isFinite(m[f]))))p.push(m.key+': '+f);
    if(!(m.unit===null||(typeof m.unit==='string'&&m.unit.length<=20)))p.push(m.key+': unit');
    if(!(m.delta_label===null||(typeof m.delta_label==='string'&&m.delta_label.length<=40)))p.push(m.key+': delta_label');
    const extra=Object.keys(m).filter(k=>!['key','value_display','value_numeric','unit','delta_pct','delta_label'].includes(k));
    if(extra.length)p.push(m.key+': extra fields '+extra.join(','));
  });
  return p;
}

// ── 1. The keys, in order. Keys are permanent on the intranet: renaming one
// here makes a NEW hidden metric there, so these lists are literal. Alex
// approved eight; five were paused from 2026-12-04 to 2026-12-15.
// clinicians_in_network added second (Alex, 2026-12-04). The eleven team
// metrics (2026-12-11) are the intranet's own keys, from its "Team metrics"
// table, spelled exactly as there.
const SENT=['active_brands','clinicians_in_network','widget_views_total','widget_views_30d',
  'demos_booked_mtd','pilot_brands_active','pilot_conversion_pct','clinician_signups_mtd','reviews_submitted_mtd','reviews_total',
  'products_reviewed_total','widget_brands_live','clinicianai_brands','website_visitors_30d','demo_click_rate_30d',
  'clinicians_onboarded_mtd','brands_churned_90d','clinicianai_conversations_30d','invoices_on_time_pct',
  'brand_demos_goal_pct','clinician_signups_goal_pct','brands_signed_mtd','signed_per_demo_pct','revenue_growth_pct',
  'tickets_answered_30d'];
const PAUSED=[];
const APPROVED=SENT.concat(PAUSED);
ck('the keys sent, in order',W.INTRANET_METRICS.map(m=>m.key),SENT);
ck('nothing is paused',W.INTRANET_METRICS_PAUSED.map(m=>m.key),PAUSED);
ck('every key fits the intranet\u2019s key rule',APPROVED.every(k=>KEY.test(k)&&k.length<=64),true);
// The intranet's own contract, read from its repo beside this one (skipped,
// and said so, where that repo is not checked out).
const DOC=process.env.INTRANET_DOC||'../../Claude Apps/frontrow-intranet/docs/MARKETING_DASHBOARD_INTEGRATION.md';
if(fs.existsSync(DOC)){
  const t=fs.readFileSync(DOC,'utf8');const tm=t.slice(t.indexOf('## Team metrics')).split(/\n## /)[0];   // that section only
  const keys=[...tm.matchAll(/^\| `([a-z0-9_.-]+)` \|/gm)].map(m=>m[1]);
  ck('every team metric the intranet suggests is sent: no team page says "Coming soon"',
    keys.length>20?keys.filter(k=>!SENT.includes(k)):['the Team metrics table was not found'],[]);
}else console.log('SKIP the intranet\u2019s Team metrics table: '+DOC+' is not here');
ck('at most 50 metrics',APPROVED.length<=50,true);
ck('every unit fits in 20 characters',W.INTRANET_METRICS.concat(W.INTRANET_METRICS_PAUSED).every(m=>typeof m.unit==='string'&&m.unit.length<=20),true);

// ── 2. A full read ──────────────────────────────────────────────────────────
const FULL={
  active:{n:214,prev:200,asOf:'2026-12-04T15:00:00.000Z',pilots:154,conv:{ended:8,converted:3,prevEnded:4,prevConverted:1},ids:['1','2']},
  clinicians:{n:4233,n30:4003,asOf:'2026-12-04T15:00:30.000Z'},
  widgets:{total:878779355,totalBefore:679788088,last30:198991267,prev30:105066259,asOf:'2026-12-04T15:01:00.000Z'},
  demos:{cur:41,prior:50,booked:97,bookedPrior:120,asOf:'2026-12-04T15:02:00.000Z'},
  signups:{cur:0,prior:0,asOf:'2026-12-04T14:40:00.000Z'},
  reviews:{total:12480,total30:11200,mtd:310,mtdPrior:400,products:2105,products30:2000,asOf:'2026-12-04T15:03:00.000Z'},
  widgetBrands:{live:640,cai:118,asOf:'2026-12-04T15:04:00.000Z'},
  web:{users:48210,clicks:868,prevUsers:51000,prevClicks:765,asOf:'2026-12-04T15:05:00.000Z'},
  onboarded:{mtd:98,mtdPrior:123,asOf:'2026-12-04T15:05:10.000Z'},
  churned:{n:64,prev:57,asOf:'2026-12-04T15:05:20.000Z'},
  chats:{last30:24447,prev30:18724,asOf:'2026-12-04T15:05:30.000Z'},
  invoices:{due:812,onTime:610,prevDue:754,prevOnTime:548,asOf:'2026-12-04T15:05:40.000Z'},
  signed:{cur:9,prior:12,asOf:'2026-12-04T14:50:00.000Z'},
  rate:{signed:53,demos:140,prevSigned:50,prevDemos:150,asOf:'2026-12-04T14:50:00.000Z'},
  revenue:{inv:106100,prevInv:100000},
  tickets:{n:1284,asOf:'2026-12-04T15:05:50.000Z'},
};
const LIVE=W.intranetPayload(FULL,'2026-12-04T14:40:00.000Z');
ck('the live payload carries only the keys being sent',LIVE.metrics.map(m=>m.key),SENT);
ck('  and breaks none of the intranet\u2019s rules',contract(LIVE),[]);
const P=LIVE;
const by=k=>P.metrics.find(m=>m.key===k);
ck('a full payload breaks none of the intranet\u2019s rules',contract(P),[]);
ck('  and the worker\u2019s own check agrees',W.intranetProblems(P),[]);
ck('generated_at is ISO 8601 with a zone',P.generated_at,'2026-12-04T14:40:00.000Z');
ck('every value_display stays short enough for six to share a row (7 chars max)',P.metrics.filter(m=>m.value_display.length>7).map(m=>m.key),[]);
ck('the body survives JSON unchanged (no NaN, no Infinity, no -0)',JSON.parse(JSON.stringify(P)),P);
ck('Active Brands',by('active_brands'),{key:'active_brands',value_display:'214',value_numeric:214,delta_pct:7,delta_label:'vs same day last month',unit:'brands'});
ck('Clinicians in Network, with its 30-day growth',by('clinicians_in_network'),{key:'clinicians_in_network',value_display:'4,233',value_numeric:4233,delta_pct:5.7,delta_label:'vs 30 days ago',unit:'clinicians'});
ck('widget views, all time',by('widget_views_total'),{key:'widget_views_total',value_display:'878.8M',value_numeric:878779355,delta_pct:29.3,delta_label:'vs 30 days ago',unit:'views'});
ck('widget views, last 30 days',by('widget_views_30d'),{key:'widget_views_30d',value_display:'199.0M',value_numeric:198991267,delta_pct:89.4,delta_label:'vs prior 30 days',unit:'views'});
ck('Regular Demos, % of the 150 goal; delta on the counts',by('brand_demos_goal_pct'),{key:'brand_demos_goal_pct',value_display:'27%',value_numeric:27.3,delta_pct:-18,delta_label:'vs same days last month',unit:'percent'});
ck('Clinician Sign Ups at 0 of 0: 0%, and no delta (nothing to compare with)',by('clinician_signups_goal_pct'),{key:'clinician_signups_goal_pct',value_display:'0%',value_numeric:0,delta_pct:null,delta_label:null,unit:'percent'});
ck('Signed Brands this month',by('brands_signed_mtd'),{key:'brands_signed_mtd',value_display:'9',value_numeric:9,delta_pct:-25,delta_label:'vs same days last month',unit:'brands'});
ck('Signed ÷ Demos rounds like Growth Overview (53/140 = 37.86 → 38%)',by('signed_per_demo_pct'),{key:'signed_per_demo_pct',value_display:'38%',value_numeric:37.9,delta_pct:13.6,delta_label:'vs prior month',unit:'percent'});
ck('revenue growth is a signed rate with no delta',by('revenue_growth_pct'),{key:'revenue_growth_pct',value_display:'+6.1%',value_numeric:6.1,delta_pct:null,delta_label:null,unit:'percent'});
ck('  and a fall reads with a minus sign',W.intranetPayload({revenue:{inv:98000,prevInv:100000}},Date.now()).metrics.find(m=>m.key==='revenue_growth_pct').value_display,'-2.0%');
ck('Demos Booked this month',by('demos_booked_mtd'),{key:'demos_booked_mtd',value_display:'97',value_numeric:97,delta_pct:-19.2,delta_label:'vs same days last month',unit:'demos'});
ck('Pilot Brands: no delta (no past count is kept)',by('pilot_brands_active'),{key:'pilot_brands_active',value_display:'154',value_numeric:154,delta_pct:null,delta_label:null,unit:'brands'});
ck('pilot conversion: 3 of 8 ended pilots rolled over (38%), vs 1 of 4 before',by('pilot_conversion_pct'),{key:'pilot_conversion_pct',value_display:'38%',value_numeric:37.5,delta_pct:50,delta_label:'vs prior 90 days',unit:'percent'});
ck('Clinician Sign Ups this month: 0, no delta against 0',by('clinician_signups_mtd'),{key:'clinician_signups_mtd',value_display:'0',value_numeric:0,delta_pct:null,delta_label:null,unit:'clinicians'});
ck('reviews this month',by('reviews_submitted_mtd'),{key:'reviews_submitted_mtd',value_display:'310',value_numeric:310,delta_pct:-22.5,delta_label:'vs same days last month',unit:'reviews'});
ck('reviews, all time, shortened',by('reviews_total'),{key:'reviews_total',value_display:'12.5K',value_numeric:12480,delta_pct:11.4,delta_label:'vs 30 days ago',unit:'reviews'});
ck('products reviewed',by('products_reviewed_total'),{key:'products_reviewed_total',value_display:'2,105',value_numeric:2105,delta_pct:5.3,delta_label:'vs 30 days ago',unit:'products'});
ck('Brand Partners with a widget live: no delta',by('widget_brands_live'),{key:'widget_brands_live',value_display:'640',value_numeric:640,delta_pct:null,delta_label:null,unit:'brands'});
ck('Brand Partners with ClinicianAI live',by('clinicianai_brands'),{key:'clinicianai_brands',value_display:'118',value_numeric:118,delta_pct:null,delta_label:null,unit:'brands'});
ck('website visitors, last 30 days',by('website_visitors_30d'),{key:'website_visitors_30d',value_display:'48.2K',value_numeric:48210,delta_pct:-5.5,delta_label:'vs prior 30 days',unit:'visitors'});
ck('demo click rate, 1 decimal like the funnel (868 / 48,210 = 1.8%)',by('demo_click_rate_30d'),{key:'demo_click_rate_30d',value_display:'1.8%',value_numeric:1.8,delta_pct:20,delta_label:'vs prior 30 days',unit:'percent'});
ck('clinicians onboarded this month',by('clinicians_onboarded_mtd'),{key:'clinicians_onboarded_mtd',value_display:'98',value_numeric:98,delta_pct:-20.3,delta_label:'vs same days last month',unit:'clinicians'});
ck('brands lost, last 90 days',by('brands_churned_90d'),{key:'brands_churned_90d',value_display:'64',value_numeric:64,delta_pct:12.3,delta_label:'vs prior 90 days',unit:'brands'});
ck('ClinicianAI conversations, last 30 days',by('clinicianai_conversations_30d'),{key:'clinicianai_conversations_30d',value_display:'24.4K',value_numeric:24447,delta_pct:30.6,delta_label:'vs prior 30 days',unit:'conversations'});
ck('invoices paid on time: 610 of 812 = 75%, vs 548 of 754 the month before',by('invoices_on_time_pct'),{key:'invoices_on_time_pct',value_display:'75%',value_numeric:75.1,delta_pct:3.4,delta_label:'vs prior month',unit:'percent'});
ck('  no invoice due in the month is "\u2014", not 0%',W.intranetPayload({invoices:{due:0,onTime:0,prevDue:5,prevOnTime:5}},Date.now()).metrics.find(m=>m.key==='invoices_on_time_pct').value_display,'\u2014');
ck('  no brand lost is a real 0',W.intranetPayload({churned:{n:0,prev:0}},Date.now()).metrics.find(m=>m.key==='brands_churned_90d').value_display,'0');
ck('no ended pilot: the conversion rate is "\u2014", not 0%',W.intranetPayload({active:{n:5,pilots:2,conv:{ended:0,converted:0,prevEnded:0,prevConverted:0}}},Date.now()).metrics.find(m=>m.key==='pilot_conversion_pct').value_display,'\u2014');
ck('  and with no earlier ended pilot, no delta',W.intranetPayload({active:{n:5,conv:{ended:2,converted:1,prevEnded:0,prevConverted:0}}},Date.now()).metrics.find(m=>m.key==='pilot_conversion_pct').delta_pct,null);
ck('zero visitors is a failed read: both website keys are "\u2014"',W.intranetPayload({web:{users:0,clicks:0}},Date.now()).metrics.filter(m=>/^(website|demo_click)/.test(m.key)).map(m=>m.value_display),['\u2014','\u2014']);
ck('the Brand Partners ids never reach the body',/"ids"|"cos"/.test(JSON.stringify(W.intranetPayload(Object.assign({},FULL,{active:Object.assign({},FULL.active,{cos:['100']})}),Date.now()))),false);
ck('no dollar figure anywhere in the body',/\$/.test(JSON.stringify(P)),false);

ck('tickets answered: a plain count, no delta',by('tickets_answered_30d'),{key:'tickets_answered_30d',value_display:'1,284',value_numeric:1284,delta_pct:null,delta_label:null,unit:'tickets'});
const NC=W.intranetPayload(Object.assign({},FULL,{tickets:undefined,notConnected:['tickets_answered_30d']}),Date.now());
ck('  before Pylon is connected it is left out, so the intranet says "Coming soon", and the rest goes as ever',[NC.metrics.map(m=>m.key),contract(NC)],[SENT.filter(k=>k!=='tickets_answered_30d'),[]]);

// ── 3. Nothing read: every metric still goes, as "—" ────────────────────────
const E=W.intranetPayload({},'2026-12-04T15:00:00Z');
ck('an empty read still sends every key',E.metrics.map(m=>m.key),APPROVED);
ck('  each as "—" with no numbers',E.metrics.every(m=>m.value_display==='\u2014'&&m.value_numeric===null&&m.delta_pct===null&&m.delta_label===null),true);
ck('  and is still a valid push',contract(E),[]);
ck('Signed ÷ Demos with no demos is "—", not Infinity',W.intranetPayload({rate:{signed:3,demos:0}},Date.now()).metrics.find(m=>m.key==='signed_per_demo_pct').value_display,'\u2014');
ck('revenue growth with no prior month is "—"',W.intranetPayload({revenue:{inv:5,prevInv:0}},Date.now()).metrics.find(m=>m.key==='revenue_growth_pct').value_display,'\u2014');

// ── 4. Formatting ───────────────────────────────────────────────────────────
ck('counts get thousands separators',[W.intranetCount(1742),W.intranetCount(0),W.intranetCount(1234567)],['1,742','0','1,234,567']);
ck('big numbers shorten',[W.intranetBig(9999),W.intranetBig(12345),W.intranetBig(999949),W.intranetBig(999960),W.intranetBig(999960000),W.intranetBig(1234567890)],['9,999','12.3K','999.9K','1.0M','1.0B','1.2B']);
ck('deltas: relative %, 1 decimal, null without a base',[W.intranetDelta(110,100),W.intranetDelta(5,0),W.intranetDelta(5,null),W.intranetDelta(100,100)],[10,null,null,0]);
ck('  a zero change is 0, never -0',Object.is(W.intranetDelta(100.0001,100),0),true);

// ── 5. The worker's own check catches what the intranet would refuse ────────
const bad=W.intranetProblems({generated_at:'yesterday',metrics:[
  {key:'Bad Key',value_display:'1'},{key:'dup',value_display:'1'},{key:'dup',value_display:'1'},
  {key:'long',value_display:'x'.repeat(25)},{key:'nan',value_display:'1',delta_pct:NaN},{key:'str',value_numeric:'5'},{key:'empty'}]});
ck('it names every problem',bad.length,7);
ck('  a bad key',bad.some(s=>s.startsWith('Bad Key: key')),true);
ck('  a repeated key',bad.some(s=>s==='dup: key sent twice'),true);
ck('  a display over 24 characters',bad.some(s=>s.startsWith('long: value_display')),true);
ck('  NaN',bad.some(s=>s.startsWith('nan: delta_pct')),true);
ck('  a numeric value sent as text',bad.some(s=>s.startsWith('str: value_numeric')),true);
ck('  no value at all',bad.some(s=>s==='empty: no value'),true);
ck('more than 50 metrics',W.intranetProblems({metrics:Array.from({length:51},(_,i)=>({key:'k'+i,value_display:'1'}))}),['send 1 to 50 metrics']);

// ── 6. Settings agree with each other ───────────────────────────────────────
const dash=fs.readFileSync('dashboard.html','utf8');
const goal=n=>{const m=new RegExp('const '+n+'=(\\d+)').exec(dash);return m?+m[1]:null;};
ck('the Regular Demos goal matches the dashboard\u2019s goal band',W.INTRANET_GOAL_REGULAR_DEMOS,goal('GOAL_BRAND_REGULAR_DEMOS'));
ck('the Clinician Sign Ups goal matches the dashboard\u2019s goal band',W.INTRANET_GOAL_CLINICIAN_SIGNUPS,goal('GOAL_CLINICIAN_SIGNUPS'));
const toml=fs.readFileSync('wrangler.toml','utf8');
const crons=JSON.parse((/^crons\s*=\s*(\[.*\])/m.exec(toml)||[,'[]'])[1]);
ck('wrangler.toml schedules INTRANET_CRON exactly (Cloudflare matches it character for character)',crons.includes(W.INTRANET_CRON),true);
ck('  and still schedules the 20-minute ad warm',crons.includes('*/20 * * * *'),true);
const mins=W.INTRANET_CRON.split(' ')[0].split(',').map(Number);
ck('  on minutes the warm never uses',mins.some(m=>m%20===0),false);
ck('  four times an hour, 15 minutes apart',mins.map((m,i)=>i?m-mins[i-1]:15),[15,15,15,15]);
ck('the global_fetch_strictly_public flag is on (without it: error 1042)',/^compatibility_flags\s*=\s*\[[^\]]*"global_fetch_strictly_public"/m.test(toml),true);
const url=(/^INTRANET_URL\s*=\s*"([^"]*)"/m.exec(toml)||[])[1]||'';
ck('INTRANET_URL is https with no trailing slash',/^https:\/\/[^/]+$/.test(url),true);
ck('INTRANET_CLIENT_ID is a service token Client ID',/^INTRANET_CLIENT_ID\s*=\s*"[0-9a-f]{32}\.access"/m.test(toml),true);
ck('the Client Secret is never in wrangler.toml',/^\s*INTRANET_CLIENT_SECRET\s*=/m.test(toml),false);
const sched=src.slice(src.indexOf('async scheduled('),src.indexOf('async fetch('));
ck('scheduled() sends INTRANET_CRON to the push and returns before the warm loop',
  /if \(event\.cron === INTRANET_CRON\) \{\s*ctx\.waitUntil\(intranetPushAll\(env, event\.scheduledTime\)\);\s*return;\s*\}/.test(sched)&&sched.indexOf('INTRANET_CRON')<sched.indexOf('AZ_PRECOMPUTED_WINDOWS'),true);
ck('no service binding (it would skip Access)',/^\s*\[\[services\]\]/m.test(toml),false);

// ── 7. Dates and the Active Brands history ──────────────────────────────────
ck('same day last month clamps to the month\u2019s length',[W.intranetSameDayLastMonth('2026-03-31'),W.intranetSameDayLastMonth('2028-03-31'),W.intranetSameDayLastMonth('2027-01-15'),W.intranetSameDayLastMonth('2026-12-04')],['2026-02-28','2028-02-29','2026-12-15','2026-11-04']);
const H=W.intranetActiveHistory({'2026-09-01':150,'2026-11-04':200,'2026-12-03':212,'junk':1,'2026-12-04':1},'2026-12-04',214);
ck('history: keeps 70 days, today replaced by the latest read, junk dropped',H.hist,{'2026-11-04':200,'2026-12-03':212,'2026-12-04':214});
ck('  and finds the same day last month',H.prev,200);
ck('  null without one',W.intranetActiveHistory({},'2026-12-04',214).prev,null);
ck('a read that is not Recurly\u2019s is not written into the history',W.intranetActiveHistory({'2026-12-03':212},'2026-12-04',null).hist,{'2026-12-03':212});

// ── 8. The widget query ─────────────────────────────────────────────────────
const sql=W.intranetWidgetSql('2026-12-03');
// Clinicians in Network: every clinician at an approved practice (Alex,
// 2026-12-15), by the app's share-count rule without its two waiting rules.
const cq=W.INTRANET_CLINICIANS_SQL;
ck('clinicians: today\u2019s count is active practices that were not removed',/select sum\(iff\(discarded_at is null and status = 'active', clinicians, 0\)\) as n,/.test(cq),true);
ck('  practice size before May 2026, signed clinicians after',/iff\(pp\.created_at >= '2026-05-01', coalesce\(pp\.signed_clinician_count, 0\), pp\.providers_part_of_practice\) as clinicians/.test(cq),true);
ck('  approved: the extra form is done, or an older practice that is not virtual',/pp\.extra_form_completed_at is not null or \(pp\.created_at < '2026-02-11' and pp\.channel <> 'virtual'\)/.test(cq),true);
ck('  a practice size of 0 is out',/where pp\.providers_part_of_practice <> 0/.test(cq),true);
ck('  the waiting rules are not applied (5 days, 5 store visitors)',/store_users|, 5,|2026-12-02/.test(cq),false);
ck('  30 days ago counts practices approved by then, adding back any removed since',/since <= dateadd\(day, -30, sysdate\(\)\)/.test(cq)&&/discarded_at > dateadd\(day, -30, sysdate\(\)\) and status <> 'test'/.test(cq),true);
ck('  the old rule is gone',/preferences_completed_at|eligible_for_samples|stg_notes|accepted_samples/.test(cq),false);
ck('  counts only: no name, email or other practice field comes back',/\)\)\s*\nselect sum\([\s\S]*\) as n,\s+sum\([\s\S]*\) as n_30d_ago from o$/.test(cq)&&!/name|email/.test(cq),true);
ck('  under a new cache key, so the old count is never served as the new one',/'intranet_clinicians_v2_' \+ today/.test(src)&&!/intranet_clinicians_v1_/.test(src),true);
ck('the widget query counts every widget view type and no page views',/usage_type like 'widget_view:%'/.test(sql)&&!/page_view/.test(sql),true);
ck('  through yesterday only (today is still filling in)',/day <= '2026-12-03'::date/.test(sql),true);

(async()=>{
// ── 9. Sending ──────────────────────────────────────────────────────────────
const SECRET='test-secret-not-real';
const ENV={INTRANET_URL:'https://intranet.example.test/',INTRANET_CLIENT_ID:'abc.access',INTRANET_CLIENT_SECRET:SECRET};
let calls=[];
const answer=(status,body,headers)=>async(u,init)=>{calls.push({u,init});return new Response(body==null?null:JSON.stringify(body),{status,headers:Object.assign({'content-type':'application/json'},headers||{})});};
W.fetch=answer(200,{saved:8,new_keys:['active_brands'],source_updated_at:'2026-12-04 14:40:00'});
logs.length=0;
const ok=await W.intranetPost(ENV,P);
const c=calls[0];
ck('one POST to /api/ingest/metrics (trailing slash on the URL tolerated)',[calls.length,c.u,c.init.method],[1,'https://intranet.example.test/api/ingest/metrics','POST']);
ck('  with the service token, JSON and a User-Agent',[c.init.headers['CF-Access-Client-Id'],c.init.headers['CF-Access-Client-Secret'],c.init.headers['Content-Type'],c.init.headers['User-Agent']],['abc.access',SECRET,'application/json','frontrowmd-marketing-dashboard/1.0']);
ck('  without following redirects (a redirect means Access refused the token)',c.init.redirect,'manual');
ck('  carrying exactly the payload',JSON.parse(c.init.body),P);
ck('a 200 is reported with the new keys',[ok.ok,ok.saved,ok.newKeys],[true,8,['active_brands']]);
ck('  and logged',logs.some(l=>/saved 8 metric/.test(l)&&/active_brands/.test(l)),true);
for(const [st,hdr] of [[302,{location:'https://frontrowmd.cloudflareaccess.com/cdn-cgi/access/login'}],[401],[403]]){
  calls=[];logs.length=0;W.fetch=answer(st,null,hdr);
  const r=await W.intranetPost(ENV,P);
  ck('a '+st+' is logged as the token not being accepted',[r.ok,logs.some(l=>l.startsWith('error')&&l.includes('did not accept the service token ('+st+')'))],[false,true]);
}
calls=[];logs.length=0;W.fetch=answer(400,{error:'Nothing was saved. Fix these and send again.',problems:['"x": delta_pct must be a number or null.']});
await W.intranetPost(ENV,P);
ck('a 400 logs every problem the intranet listed',logs.some(l=>/saved NOTHING/.test(l)&&/delta_pct must be a number/.test(l)),true);
calls=[];logs.length=0;W.fetch=async()=>{throw new Error('connect timeout');};
ck('no answer is logged, not thrown',[(await W.intranetPost(ENV,P)).ok,logs.some(l=>/no answer from/.test(l))],[false,true]);
calls=[];logs.length=0;W.fetch=answer(200,{saved:8});
await W.intranetPost(Object.assign({},ENV,{INTRANET_CLIENT_SECRET:''}),P);
ck('without the secret nothing is sent, and the log says why',[calls.length,logs.some(l=>/must all be set/.test(l))],[0,true]);
ck('the secret never reaches the logs',logs.concat([]).some(l=>l.includes(SECRET)),false);

// ── 10. The push end to end, with the reads stubbed ─────────────────────────
W.subreqSummary=()=>'stub';
calls=[];logs.length=0;W.fetch=answer(200,{saved:8,new_keys:[]});
const realGather=W.intranetGather;
W.intranetGather=async()=>({active:null,widgets:null,demos:null,signups:null,signed:null,rate:null,revenue:null});
await W.intranetPush(ENV);
ck('nothing read: nothing sent (the intranet\u2019s own "delayed" note takes over)',[calls.length,logs.some(l=>/nothing could be read/.test(l))],[0,true]);
calls=[];logs.length=0;
W.intranetGather=async()=>({active:FULL.active,widgets:FULL.widgets,revenue:{inv:106100,prevInv:100000,asOf:'2020-01-01T00:00:00.000Z'}});
await W.intranetPush(ENV);
const sent=calls.length?JSON.parse(calls[0].init.body):null;
ck('a read is sent once',calls.length,1);
ck('  as a valid push',contract(sent),[]);
ck('  dated by its OLDEST read, not counting the Billing copy',sent&&sent.generated_at,'2026-12-04T15:00:00.000Z');
ck('  carrying only the keys being sent',sent&&sent.metrics.map(m=>m.key),SENT);
calls=[];logs.length=0;
W.intranetGather=async()=>({widgets:FULL.widgets});
await W.intranetPush(ENV);
const part=calls.length?JSON.parse(calls[0].init.body):null;
ck('a partial read still sends every key, the unread ones as "—"',part&&part.metrics.map(m=>m.value_display),['\u2014','\u2014','878.8M','199.0M'].concat(Array(SENT.length-4).fill('\u2014')));

// ── 11. Revenue growth: the Billing tab rebuild ─────────────────────────────
// A failed rebuild is tried again after INTRANET_BILLING_RETRY_SEC, not on every
// push, and why it failed is logged and carried in the "unavailable" reason.
const H1=3600e3,D1=86400e3;
const kvStore=()=>{const m=new Map();return {m,get:async(k,type)=>{const v=m.get(k);return v==null?null:(type==='json'?JSON.parse(v):v);},put:async(k,v)=>{m.set(k,String(v));}};};
const copy=(ageMs)=>JSON.stringify({t:Date.now()-ageMs,data:{months:['2026-10','2026-11'],brands:[{a:[100,110]},{a:[50,null]},{}]}});
let rebuilds=0,atStart=null,rebuild=null;
W.fetchBdWaterfall=async(env,fresh)=>{rebuilds++;atStart=env.CONTENT_STORE?await env.CONTENT_STORE.get(W.INTRANET_BILLING_TRY,'json'):null;return rebuild(env,fresh);};
const staleAnswer=(msg,asOfMs)=>async()=>({months:['2026-10','2026-11'],brands:[{a:[1,2]}],cached:true,stale:{error:msg,asOf:new Date(asOfMs).toISOString()}});
const goodAnswer=async()=>({months:['2026-10','2026-11','2026-12'],brands:[{a:[100,200,300]}]});
const revenue=async(env)=>{try{return {ok:await W.intranetRevenue(env)};}catch(e){return {err:e.message};}};
ck('the retry wait is a few hours, not the 15-minute push',W.INTRANET_BILLING_RETRY_SEC>=2*3600&&W.INTRANET_BILLING_RETRY_SEC<W.INTRANET_BILLING_REBUILD_SEC,true);

let kv=kvStore(),env={CONTENT_STORE:kv};
kv.m.set(W.BD_WF_LAST,copy(2*H1));rebuilds=0;rebuild=goodAnswer;
let rv=await revenue(env);
ck('a copy under a day old is used as is, no rebuild',[rebuilds,rv.ok],[0,{inv:110,prevInv:150,month:'2026-11'}]);

kv=kvStore();env={CONTENT_STORE:kv};
const OLD=Date.now()-5*D1;
kv.m.set(W.BD_WF_LAST,JSON.stringify({t:OLD,data:{months:['2026-10','2026-11'],brands:[{a:[1,2]}]}}));
rebuilds=0;logs.length=0;rebuild=staleAnswer('Metabase /api/card/3565/query 500: boom',OLD);
rv=await revenue(env);
const rec=JSON.parse(kv.m.get(W.INTRANET_BILLING_TRY)||'null');
ck('a copy too old starts one rebuild',rebuilds,1);
ck('  recorded in KV BEFORE it runs (a run that never returns still counts)',[!!(atStart&&atStart.t),atStart&&atStart.error],[true,undefined]);
ck('  and its failure recorded with the reason',[!!(rec&&rec.t),rec&&rec.error],[true,'Metabase /api/card/3565/query 500: boom']);
ck('  logged as an error, with the reason and the next try',logs.some(l=>l.startsWith('error')&&/Billing tab rebuild failed — Metabase \/api\/card\/3565\/query 500: boom \(next try after \d{4}-/.test(l)),true);
ck('  revenue growth unavailable, saying how old the copy is and why',[!!rv.err,/^the newest Billing tab copy is from \d{4}-.*; the rebuild at .* failed \(next try after .*\): Metabase .* boom$/.test(rv.err||'')],[true,true]);
ck('  the copy age and next try come first, so the 300-character log cut keeps them',/^the newest Billing tab copy is from .*next try after \d{4}-/.test((rv.err||'').slice(0,140)),true);

rebuilds=0;logs.length=0;
rv=await revenue(env);
ck('the next push does NOT rebuild again',rebuilds,0);
ck('  but still says why (from the KV record)',/failed .*: Metabase .* boom$/.test(rv.err||''),true);
ck('  and logs no new rebuild failure',logs.some(l=>/rebuild failed/.test(l)),false);

kv.m.set(W.INTRANET_BILLING_TRY,JSON.stringify({t:Date.now()-W.INTRANET_BILLING_RETRY_SEC*1000-60e3,error:'old failure'}));
rebuilds=0;rebuild=goodAnswer;logs.length=0;
rv=await revenue(env);
const rec2=JSON.parse(kv.m.get(W.INTRANET_BILLING_TRY)||'null');
ck('once the wait is over it rebuilds again',rebuilds,1);
ck('  and a good rebuild is used',rv.ok,{inv:300,prevInv:200,month:'2026-12'});
ck('  recorded as worked, nothing logged',[rec2&&rec2.ok,rec2&&rec2.error,logs.some(l=>/rebuild failed/.test(l))],[true,undefined,false]);

kv=kvStore();env={CONTENT_STORE:kv};
kv.m.set(W.BD_WF_LAST,copy(2*D1));
kv.m.set(W.INTRANET_BILLING_TRY,JSON.stringify({t:Date.now()-H1,error:'Metabase did not answer in time'}));
rebuilds=0;
rv=await revenue(env);
ck('a copy one to three days old is still sent while the retry waits',[rebuilds,rv.ok&&rv.ok.inv],[0,110]);

kv=kvStore();env={CONTENT_STORE:kv};
rebuilds=0;logs.length=0;rebuild=async()=>{throw new Error('METABASE_API_KEY is not set');};
rv=await revenue(env);
ck('no copy at all and the rebuild throws: recorded, logged, unavailable',[rebuilds,JSON.parse(kv.m.get(W.INTRANET_BILLING_TRY)||'{}').error,logs.some(l=>/rebuild failed — METABASE_API_KEY is not set/.test(l)),/^there is no Billing tab copy; the rebuild at .* failed .*: METABASE_API_KEY is not set$/.test(rv.err||'')],[1,'METABASE_API_KEY is not set',true,true]);

kv=kvStore();env={CONTENT_STORE:kv};
kv.m.set(W.BD_WF_LAST,JSON.stringify({t:OLD,data:{months:['2026-10','2026-11'],brands:[]}}));
kv.m.set(W.INTRANET_BILLING_TRY,JSON.stringify({t:Date.now()-10*60e3}));
rebuilds=0;
rv=await revenue(env);
ck('a recent try with no outcome is reported as never finished, not retried',[rebuilds,/the rebuild started at .* never finished \(next try after /.test(rv.err||'')],[0,true]);

kv=kvStore();env={CONTENT_STORE:kv};
const NEWER=Date.now()-2*D1;
kv.m.set(W.BD_WF_LAST,JSON.stringify({t:OLD,data:{months:['2026-10','2026-11'],brands:[{a:[1,2]}]}}));
rebuilds=0;logs.length=0;rebuild=staleAnswer('timeout',NEWER);
rv=await revenue(env);
ck('a failed rebuild still uses a newer last-good copy it fell back to',[rebuilds,rv.ok&&rv.ok.inv,logs.some(l=>/rebuild failed — timeout/.test(l))],[1,2,true]);

rebuilds=0;
rv=await revenue({});
ck('no KV binding: the KV calls never throw, the rebuild\u2019s fallback copy is used',[rebuilds,rv.ok&&rv.ok.inv],[1,2]);

// ── 11b. Brand Partners (active_brands): Active Brands + Pilot Brands ──────
// Alex, 2026-12-11: "include active Pilot Brands too (live + waiting to
// start)". Each brand counts once; ended and converted pilots are not pilots.
const rcB=(basis,mrr)=>({mrr:mrr==null?0:mrr,subs:[{basis}]});
const BOOK=[
  {id:1,name:'Billing Co',active:true,recurly:rcB('invoice',500)},
  {id:2,name:'Trial Co',active:true,recurly:rcB('trial')},
  {id:3,name:'Paused Co',active:true,state:'paused',recurly:rcB('paused')},
  {id:4,name:'Ended Co',active:false,recurly:rcB('expired')},
  {id:5,name:'Live Pilot',active:false,state:'pilot',pilot:{status:'live'}},
  {id:6,name:'Deposit Pilot',active:false,state:'pilot',pilot:{status:'deposit_paid'}},
  {id:7,name:'Collecting Pilot',active:false,state:'pilot',pilot:{status:'collecting_data'}},
  {id:8,name:'Both Co',active:false,state:'pilot',pilot:{status:'live'},recurly:rcB('trial')},
  {id:9,name:'Converted Co',active:true,pilot:{status:'rolled_over'},recurly:rcB('invoice',900)},
  {id:10,name:'Opted Out Co',active:false,pilot:{status:'opted_out'}},
  {id:11,name:'Awaiting Co',active:false,state:'pending',pilot:{status:'awaiting_submit'}},
  {id:12,name:'Vincent',active:true,pilot:{status:'live'},recurly:rcB('invoice',100)},
  {id:13,name:'Acme Demo',active:false,state:'pilot',pilot:{status:'live'}},
  {id:14,name:'App Only Co',active:true},
  {id:15,name:'Gone Co',active:true,discardedAt:'2026-10-01'},
];
const RC={recurly:{ok:true}},NORC={recurly:{ok:false}};
ck('a brand’s kind: billing, live pilot, waiting pilot, both, converted, ended, test',
  [1,5,6,8,9,10,12].map(i=>W.bdBrandKind(BOOK.find(b=>b.id===i),true)),
  [{a:true,p:''},{a:false,p:'live'},{a:false,p:'wait'},{a:true,p:'live'},{a:true,p:''},{a:false,p:''},{a:false,p:''}]);
const BP=W.bdBrandPartners(BOOK,RC);
ck('Brand Partners with Recurly: 5 active + 2 live + 2 waiting − 1 in both = 8',BP,{n:8,active:5,pilotsLive:2,pilotsWaiting:2,overlap:1,recurly:true});
ck('  its active part is exactly the Active Brands card (_baSummaryRc)',BP.active,W._baSummaryRc(BOOK,RC).total);
ck('  and n = active + pilots − overlap',BP.n,BP.active+BP.pilotsLive+BP.pilotsWaiting-BP.overlap);
const BN=W.bdBrandPartners(BOOK,NORC);
ck('without Recurly the app’s active state counts (discarded and test brands out)',BN,{n:9,active:5,pilotsLive:2,pilotsWaiting:2,overlap:0,recurly:false});
ck('  its active part is exactly the app’s Active Brands card (_baSummary)',BN.active,W._baSummary(BOOK).total);
const BC=W.bdBrandPartners([{id:1,name:'A',hubspotCompanyId:55,recurly:rcB('invoice',5)},{id:2,name:'B',recurly:rcB('trial')},{id:3,name:'C',hubspotCompanyId:77,recurly:rcB('expired')}],RC,true);
ck('with ids: the partners\u2019 app ids, their names in step and the HubSpot companies they have, an ended brand\u2019s left out',[BC.ids,BC.names,BC.cos],[['1','2'],['A','B'],['55']]);
ck('  and which of them are Pilot Brands: live or waiting, also when billing, never converted or ended',W.bdBrandPartners(BOOK,RC,true).pilotIds,['5','6','7','8']);
ck('no meta at all is read as Recurly not read',W.bdBrandPartners(BOOK).recurly,false);
ck('an empty book counts nothing',W.bdBrandPartners([],RC).n,0);

{
  const realFetchBdApp=W.fetchBdApp;
  let book={brands:BOOK,meta:{recurly:{ok:true},generatedAt:'2026-12-11T17:00:00.000Z'}},reads=0;
  W.fetchBdApp=async(env,o)=>{reads++;if(!(o&&o.lite))throw new Error('not lite');if(book instanceof Error)throw book;return book;};
  let kv=kvStore();
  kv.m.set('intranet_active_hist_v1',JSON.stringify({'2026-11-11':735}));
  logs.length=0;
  const r1=await W.intranetActiveBrands({CONTENT_STORE:kv},'2026-12-11');
  ck('the read sends Brand Partners, dated by the brand book',[r1.n,r1.prev,r1.asOf],[8,null,'2026-12-11T17:00:00.000Z']);
  ck('  with the pilot count (live + waiting) and the partners\u2019 app ids',[r1.pilots,r1.ids],[4,['1','2','3','5','6','7','8','9']]);
  ck('  and, for the brand list, their names in step and whether Recurly was read',[r1.names[3],r1.names.length,r1.recurly],['Live Pilot',8,true]);
  ck('  and as many pilot ids as pilot_brands_active counts',[r1.pilotIds.length,r1.pilotIds],[r1.pilots,['5','6','7','8']]);
  ck('  and their HubSpot company ids, where they have one',r1.cos,[]);
  ck('  and the pilot conversion counts',r1.conv,{ended:0,converted:0,prevEnded:0,prevConverted:0});
  ck('  from the lite brand book, once',reads,1);
  ck('  logging its parts',logs.some(l=>l.includes('Brand Partners 8 = 5 active + 2 live pilots + 2 waiting to start - 1 counted in both')),true);
  ck('  into a NEW history: the Active-Brands-only v1 days are never compared with it',[W.INTRANET_ACTIVE_HIST,JSON.parse(kv.m.get(W.INTRANET_ACTIVE_HIST))],['intranet_active_hist_v2',{'2026-12-11':8}]);
  await W.intranetActiveBrands({CONTENT_STORE:kv},'2026-12-11');
  ck('  kept 30 minutes (a second push does not read again)',reads,1);
  kv=kvStore();kv.m.set('intranet_active_hist_v2',JSON.stringify({'2026-11-11':800}));
  ck('  the delta base is the same day last month in the v2 history',(await W.intranetActiveBrands({CONTENT_STORE:kv},'2026-12-11')).prev,800);
  kv=kvStore();book={brands:BOOK,meta:{recurly:{ok:false},generatedAt:'2026-12-11T17:00:00.000Z'}};
  const r2=await W.intranetActiveBrands({CONTENT_STORE:kv},'2026-12-11');
  ck('without Recurly: the app’s count is sent, and kept out of the history',[r2.n,kv.m.has(W.INTRANET_ACTIVE_HIST)],[9,false]);
  ck('  and says so, which holds back the brand list',r2.recurly,false);
  kv=kvStore();book=new Error('Grafana down');
  let err='';try{await W.intranetActiveBrands({CONTENT_STORE:kv},'2026-12-11');}catch(e){err=e.message;}
  ck('a brand book that cannot be read throws (the push sends "—")',err,'the BD Tracker brand book could not be read');
  W.fetchBdApp=realFetchBdApp;
}

// ── 11c. The team metric reads ─────────────────────────────────────────────
{
  // Pilot conversion: paid pilots that ENDED in the last 90 days, % rolled over.
  const ph=(to,status)=>({from:'2026-10-25',to,price:1000,status});
  const PB=[
    {id:1,name:'A',pilotHist:[ph('2026-12-01','rolled_over'),ph('2026-11-05','canceled')]},
    {id:2,name:'B',pilotHist:[ph('2026-09-13','opted_out'),ph('2026-09-12','rolled_over'),ph('','live')]},
    {id:3,name:'C',pilotHist:[ph('2026-08-01','opted_out'),ph('2026-06-14','rolled_over'),ph('2026-06-13','canceled')]},
    {id:4,name:'Vincent',pilotHist:[ph('2026-12-01','rolled_over')]},
    {id:5,name:'Glow Demo',pilotHist:[ph('2026-12-01','opted_out')]},
    {id:6,name:'D',pilotHist:[ph('2026-12-12','rolled_over')]},
  ];
  ck('pilot conversion: last 90 days (Sep 13 to Dec 11) and the 90 before (Jun 15 to Sep 12); test, demo and future ends out',
    W.intranetPilotConversion(PB,'2026-12-11'),{ended:3,converted:1,prevEnded:2,prevConverted:1});
  ck('  a pilot still running has no end and is not counted',W.intranetPilotConversion([{id:1,name:'A',pilotHist:[ph('','live'),ph('','deposit_paid')]}],'2026-12-11'),{ended:0,converted:0,prevEnded:0,prevConverted:0});

  // Live widget brands, among the Brand Partners only.
  const realMb=W.mbQuery,realY=W.yesterdayET;let sqls=[];
  W.yesterdayET=()=>new Date(Date.UTC(2026,11,10));
  W.mbQuery=async(env,sql)=>{sqls.push(sql);return [{BRAND_KEY:'1',CAI:1},{BRAND_KEY:'2',CAI:0},{BRAND_KEY:'99',CAI:1}];};
  const wbx=await W.intranetWidgetBrands({CONTENT_STORE:kvStore()},['1','2','3']);
  ck('widget brands: live and ClinicianAI live, counted among the partners only',[wbx.live,wbx.cai],[2,1]);
  ck('  the Billing tab’s live rule (10+ viewers in a day), any widget; ClinicianAI = gpt widgets',
    /usage_type like 'widget_view:%' and users >= 10/.test(sqls[0])&&/usage_type like 'widget_view:gpt%'/.test(sqls[0]),true);
  ck('  over the last 30 complete days',/day >= '2026-11-11'::date and day <= '2026-12-10'::date/.test(sqls[0]),true);
  ck('  ids only: no brand name is read',/name/i.test(sqls[0]),false);
  let we='';try{await W.intranetWidgetBrands({CONTENT_STORE:kvStore()},[]);}catch(e){we=e.message;}
  ck('  no partners to count against is an error, not 0',we,'no Brand Partners to count');

  // Reviews: the Brand Category Dashboard's "reviews written".
  sqls=[];
  W.mbQuery=async(env,sql)=>{sqls.push(sql);return [{TOTAL:12480,TOTAL_30D_AGO:11200,MTD:310,MTD_PRIOR:400,PRODUCTS:2105,PRODUCTS_30D_AGO:2000}];};
  const wm={current:{from:'2026-12-01',to:'2026-12-11'},prior:{from:'2026-11-01',to:'2026-11-11'}};
  const rvx=await W.intranetReviews({CONTENT_STORE:kvStore()},wm,'2026-12-11');
  ck('reviews: every count read',[rvx.total,rvx.total30,rvx.mtd,rvx.mtdPrior,rvx.products,rvx.products30],[12480,11200,310,400,2105,2000]);
  ck('  shared or approved notes on a product, Eastern dates',/n\.STATUS in \('shared', 'approved'\)/.test(sqls[0])&&/join STAGING\.STG_PRODUCTS p on p\.ID = n\.HEALTH_BRAND_PRODUCT_ID/.test(sqls[0])&&/convert_timezone\('UTC', 'America\/New_York', n\.CREATED_AT\)/.test(sqls[0]),true);
  ck('  this month to yesterday (the copy is nightly) vs the same days last month',/d >= '2026-12-01'::date and d <= '2026-12-10'::date/.test(sqls[0])&&/d >= '2026-11-01'::date and d <= '2026-11-10'::date/.test(sqls[0]),true);
  ck('  "30 days ago" for the all-time deltas',(sqls[0].match(/d <= '2026-11-10'::date/g)||[]).length,3);
  W.mbQuery=async()=>[{TOTAL:0}];
  let re='';try{await W.intranetReviews({CONTENT_STORE:kvStore()},wm,'2026-12-11');}catch(e){re=e.message;}
  ck('  no reviews back is a failed read',re,'the reviews query failed');
  W.mbQuery=realMb;

  // Website: GA4 users and demo clicks, the Brand Dashboard's way.
  const realGa=W.fetchGA4;const gaCalls=[];
  W.fetchGA4=async(k,f,t)=>{gaCalls.push([f,t]);return f==='2026-11-11'?[{datasource:'googleanalytics4',users:'48210',conversions_click_schedule_demo_button:'868'}]:[{datasource:'googleanalytics4',users:'51000',conversions_click_schedule_demo_button:'765'}];};
  const wx=await W.intranetWebsite({WINDSOR_API_KEY:'k',CONTENT_STORE:kvStore()});
  ck('website: visitors and demo clicks, last 30 complete days and the 30 before',[wx.users,wx.clicks,wx.prevUsers,wx.prevClicks,gaCalls],[48210,868,51000,765,[['2026-11-11','2026-12-10'],['2026-10-12','2026-11-10']]]);
  W.fetchGA4=async()=>[];
  let ge='';try{await W.intranetWebsite({WINDSOR_API_KEY:'k',CONTENT_STORE:kvStore()});}catch(e){ge=e.message;}
  ck('  Windsor’s empty answer (its way of failing) is a failed read, not 0 visitors',ge,'the GA4 read failed');
  let ne='';try{await W.intranetWebsite({});}catch(e){ne=e.message;}
  ck('  no Windsor key is said plainly',ne,'Windsor is not configured');
  W.fetchGA4=realGa;

  // Clinicians onboarded, brands lost, ClinicianAI conversations, invoices on
  // time (2026-12-15).
  const fails=async f=>{try{await f();return '';}catch(e){return e.message;}};
  const one=row=>async(env,sql)=>{sqls.push(sql);return row;};
  const E=()=>({CONTENT_STORE:kvStore()});
  sqls=[];W.mbQuery=one([{PRACTICES:1800,MTD:98,MTD_PRIOR:123}]);
  const obx=await W.intranetOnboarded(E(),wm,'2026-12-11');
  ck('onboarded clinicians: this month and the same days last month',[obx.mtd,obx.mtdPrior],[98,123]);
  ck('  dated by the approval, Eastern, to yesterday',/greatest\(u\.created_at, pp\.created_at, pp\.extra_form_completed_at\)\)::date as d/.test(sqls[0])&&/d >= '2026-12-01'::date and d <= '2026-12-10'::date/.test(sqls[0])&&/d >= '2026-11-01'::date and d <= '2026-11-10'::date/.test(sqls[0]),true);
  const size=q=>(/iff\(pp\.created_at >= '2026-05-01'.*?providers_part_of_practice\)/.exec(q)||[''])[0];
  ck('  a practice counts as many clinicians as it does in Clinicians in Network',!!size(sqls[0])&&size(sqls[0])===size(W.INTRANET_CLINICIANS_SQL),true);
  W.mbQuery=one([{PRACTICES:0,MTD:0,MTD_PRIOR:0}]);
  ck('  nothing back is a failed read, not 0',await fails(()=>W.intranetOnboarded(E(),wm,'2026-12-11')),'the onboarded clinicians query failed');
  W.mbQuery=one([{PRACTICES:1800,MTD:0,MTD_PRIOR:4}]);
  ck('  but no approval yet this month is a real 0',(await W.intranetOnboarded(E(),wm,'2026-12-01')).mtd,0);

  sqls=[];W.mbQuery=one([{CO:'100',CUR:1},{CO:'200',CUR:1},{CO:'300',CUR:1},{CO:'400',CUR:0},{CO:'100',CUR:0}]);
  const chx=await W.intranetChurned(E(),['300','999'],'2026-12-15');
  ck('brands lost: one per company, less any that is a Brand Partner again',[chx.n,chx.prev],[2,2]);
  ck('  churn-stage deals by HubSpot\u2019s Pause/Churn Date, 90 days and the 90 before',/deal_pipeline_stage_id in \('3453925110', '3517067985'\)/.test(sqls[0])&&/pausechurn_date\)::date > '2026-09-16'::date, 1, 0\) as cur/.test(sqls[0])&&/::date > '2026-06-18'::date/.test(sqls[0])&&/::date <= '2026-12-15'::date/.test(sqls[0]),true);
  ck('  ids only: no deal or company name is read',/name/i.test(sqls[0]),false);
  ck('  without the Brand Partners to check against it is an error, not a higher count',await fails(()=>W.intranetChurned(E(),[],'2026-12-15')),'no Brand Partners to check against');
  W.mbQuery=one([]);
  ck('  nothing back is a failed read, not 0',await fails(()=>W.intranetChurned(E(),['1'],'2026-12-15')),'the churned deals query failed');

  sqls=[];W.mbQuery=one([{LAST30:24447,PREV30:18724,LAST_DAY:'2026-12-11'}]);
  const ccx=await W.intranetChats(E());
  ck('ClinicianAI conversations: last 30 complete days and the 30 before',[ccx.last30,ccx.prev30],[24447,18724]);
  ck('  at least one shopper question; test mode and the demo brand out',/m\.role = 'user'/.test(sqls[0])&&/not coalesce\(c\.test_mode, false\)/.test(sqls[0])&&/b\.is_partner and not coalesce\(b\.demo, false\)/.test(sqls[0]),true);
  ck('  no message text is read',/content|summary|\.name/i.test(sqls[0]),false);
  W.mbQuery=one([{LAST30:24000,PREV30:18000,LAST_DAY:'2026-12-08'}]);
  ck('  a copy that stops short is dated by its last day',(await W.intranetChats(E())).asOf,'2026-12-09T04:59:59.999Z');
  W.mbQuery=one([{LAST30:null,PREV30:null}]);
  ck('  nothing back is a failed read, not 0',await fails(()=>W.intranetChats(E())),'the conversations query failed');

  sqls=[];W.mbQuery=one([{DUE:812,ON_TIME:610,PREV_DUE:754,PREV_ON_TIME:548}]);
  const ivx=await W.intranetInvoices(E(),'2026-12-15');
  ck('invoices: due and paid on time, last full month and the one before',[ivx.due,ivx.onTime,ivx.prevDue,ivx.prevOnTime],[812,610,754,548]);
  ck('  by the Eastern DAY, whole months',/closed_at\)::date <= convert_timezone\('UTC', 'America\/New_York', due_at\)::date/.test(sqls[0])&&/d >= '2026-11-01'::date and d <= '2026-11-30'::date/.test(sqls[0])&&/d >= '2026-10-01'::date and d <= '2026-10-31'::date/.test(sqls[0]),true);
  sqls=[];await W.intranetInvoices(E(),'2027-01-01');
  ck('  across a year end',/d >= '2026-12-01'::date and d <= '2026-12-31'::date/.test(sqls[0])&&/d >= '2026-11-01'::date and d <= '2026-11-30'::date/.test(sqls[0]),true);
  ck('  no amount comes back',/sum\((total|paid|balance|subtotal)/.test(sqls[0]),false);
  W.mbQuery=one([{DUE:0}]);
  ck('  nothing back is a failed read, not 0%',await fails(()=>W.intranetInvoices(E(),'2026-12-15')),'the invoices query failed');
  W.mbQuery=realMb;W.yesterdayET=realY;

  // Tickets answered (2026-12-16), against a stand-in for Pylon.
  const realFetch=W.fetch,TOK='pylon_api_test_only';let asked=[];
  const pylon=(...pages)=>async(u,init)=>{asked.push({u,auth:init.headers.Authorization,body:JSON.parse(init.body)});const p=pages[Math.min(asked.length,pages.length)-1];return {ok:(p.status||200)===200,status:p.status||200,json:async()=>p.body};};
  const tix=(...ids)=>ids.map(id=>({id,title:'Private subject',body_html:'<p>Private words</p>',requester:{email:'someone@example.test'}}));
  const TE=()=>({PYLON_API_TOKEN:TOK,CONTENT_STORE:kvStore()});
  const more=c=>({cursor:c,has_next_page:true});
  W.fetch=pylon({body:{data:tix('a','b'),pagination:more('p2')}},{body:{data:tix('b','c'),pagination:{cursor:'',has_next_page:false}}});
  const te=TE(),t0=Date.now(),tx=await W.intranetTickets(te);
  ck('tickets: every page is read and each ticket counts once',[tx.n,asked.length,asked.map(a=>a.body.cursor||null)],[3,2,[null,'p2']]);
  ck('  asked of Pylon\u2019s search with the token, the same filter on both pages',[asked[0].u,asked[0].auth,JSON.stringify(asked[0].body.filter)===JSON.stringify(asked[1].body.filter),asked[0].body.limit],['https://api.usepylon.com/issues/search','Bearer '+TOK,true,W.PYLON_PAGE]);
  const [rep,cust]=asked[0].body.filter.subfilters;
  ck('  a customer wrote in and the team\u2019s latest message is from the last 30 days',[asked[0].body.filter.operator,rep.field,rep.operator,/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/.test(rep.value),Math.abs(t0-30*86400000-Date.parse(rep.value))<5000,cust],['and','latest_vendor_message_activity_at','time_is_after',true,true,{field:'number_of_customer_messages',operator:'greater_than',value:'0'}]);
  ck('  only the count and its time are kept: no subject, text or address',[Object.keys(tx).sort(),/Private|example\.test/.test(JSON.stringify(tx))],[['asOf','n'],false]);
  asked=[];const again=await W.intranetTickets(te);
  ck('  the next push within half an hour asks nothing',[again.n,asked.length],[3,0]);
  asked=[];W.fetch=pylon({body:{data:tix('a')}});
  await W.intranetTickets({PYLON_API_TOKEN:'pylon_api_eu_test_only',CONTENT_STORE:kvStore()});
  ck('  a European token goes to the European address; no pagination at all is the last page',[asked[0].u,asked.length],['https://api.eu.usepylon.com/issues/search',1]);
  const badly=async(...pages)=>{asked=[];logs.length=0;W.fetch=pylon(...pages);const m=await fails(()=>W.intranetTickets(TE()));return [m,logs.join(' ')];};
  let [bm,bl]=await badly({status:403,body:{errors:['No access'],code:'permission_denied'}});
  ck('  a refused token is a failed read, logged with Pylon\u2019s reason and never the token',[bm,/Pylon answered 403: permission_denied/.test(bl),bl.includes(TOK)],['the Pylon ticket count failed',true,false]);
  [bm,bl]=await badly({body:{data:tix('a'),pagination:more('p2')}},{status:429,body:{errors:['Slow down'],code:'rate_limited'}});
  ck('  a later page that fails never leaves part of a count',[bm,/Pylon answered 429/.test(bl)],['the Pylon ticket count failed',true]);
  [bm,bl]=await badly({body:{data:[]}});
  ck('  nothing back is a failed read, not 0',[bm,/no tickets came back/.test(bl)],['the Pylon ticket count failed',true]);
  [bm,bl]=await badly({body:{data:tix('a'),pagination:more('same')}});
  ck('  pages that never end stop at the limit instead of sending part of the count',[bm,asked.length,/more than 20000 tickets/.test(bl)],['the Pylon ticket count failed',W.PYLON_MAX_PAGES,true]);
  W.fetch=realFetch;
}

// ── 12. Which reads run; a paused metric's does not ────────────────────────
const ran=[];
W.intranetActiveBrands=async()=>{ran.push('active');return null;};
W.intranetClinicians=async()=>{ran.push('clinicians');return null;};
W.intranetWidgetViews=async()=>{ran.push('widgets');return null;};
W.intranetRegularDemos=async()=>{ran.push('demos');return null;};
W.intranetClinicianSignUps=async()=>{ran.push('signups');return null;};
W.fetchSignBook=async()=>{ran.push('book');return {rows:[]};};
W.intranetSignedMtd=()=>{ran.push('signed');return null;};
W.intranetSignedPerDemo=async()=>{ran.push('rate');return null;};
W.intranetRevenue=async()=>{ran.push('revenue');return null;};
W.intranetReviews=async()=>{ran.push('reviews');return null;};
W.intranetWidgetBrands=async()=>{ran.push('widgetBrands');return null;};
W.intranetWebsite=async()=>{ran.push('web');return null;};
W.intranetOnboarded=async()=>{ran.push('onboarded');return null;};
W.intranetChurned=async(env,cos)=>{ran.push('churned:'+cos);return null;};
W.intranetChats=async()=>{ran.push('chats');return null;};
W.intranetInvoices=async()=>{ran.push('invoices');return null;};
W.intranetTickets=async()=>{ran.push('tickets');return null;};
await realGather({});
ck('every read runs, but nothing that counts against the Brand Partners when they did not come back',ran,['active','clinicians','widgets','demos','signups','reviews','onboarded','chats','invoices','web','book','signed','rate','revenue']);
W.intranetActiveBrands=async()=>{ran.push('active');return {n:1,ids:['1'],cos:['100'],asOf:'x'};};ran.length=0;
await realGather({});
ck('  the live widget brands and the brands lost are read once they did',ran,['active','clinicians','widgets','demos','signups','reviews','widgetBrands','churned:100','onboarded','chats','invoices','web','book','signed','rate','revenue']);
const tk=async env=>{ran.length=0;const r=await realGather(env);return [ran.includes('tickets'),r.notConnected||null,W.intranetPayload(r,Date.now()).metrics.filter(m=>m.key==='tickets_answered_30d').map(m=>m.value_display)];};
ck('without a Pylon token the tickets are not read and the key is left out',await tk({}),[false,['tickets_answered_30d'],[]]);
ck('  a blank one is no token',await tk({PYLON_API_TOKEN:'  '}),[false,['tickets_answered_30d'],[]]);
ck('  with one they are read, and a failed read goes as "\u2014" like any other',await tk({PYLON_API_TOKEN:'x'}),[true,null,['\u2014']]);
const ALL=W.INTRANET_METRICS.slice(),OFF=['brands_signed_mtd','signed_per_demo_pct','revenue_growth_pct','invoices_on_time_pct'];
W.INTRANET_METRICS.length=0;W.INTRANET_METRICS.push(...ALL.filter(m=>!OFF.includes(m.key)));ran.length=0;
await realGather({});
ck('a paused metric costs nothing: its read does not run',ran,['active','clinicians','widgets','demos','signups','reviews','widgetBrands','churned:100','onboarded','chats','web']);
ck('  and it is not in the payload',W.intranetPayload(FULL,Date.now()).metrics.some(m=>OFF.includes(m.key)),false);
W.INTRANET_METRICS.length=0;W.INTRANET_METRICS.push(...ALL);

// ── 13. The brand list for the intranet's Brands page ───────────────────────
// Every brand here is made up.
{
  const site=(n,d,h)=>W.intranetBrandSite(n,d,h);
  ck('website: HubSpot’s address when a product link agrees, the shorter of the two',
    [site('Larkmoor','larkmoor.com','shop.larkmoor.com'),site('Larkmoor','https://www.Larkmoor.com/home','www.larkmoor.com'),site('Larkmoor','partner.larkmoor.com','larkmoor.com')].map(x=>x.website),['larkmoor.com','larkmoor.com','larkmoor.com']);
  ck('  another company’s address (a parent, an agency) loses to the product links, and its logo is not the brand’s',
    site('Larkmoor','bigagency.com','trylarkmoor.com|bigagency-offers.com'),{website:'trylarkmoor.com',ownCompany:false});
  ck('  a product link with the brand’s name beats a busier one without',site('Larkmoor','bigagency.com','dealsite.com|getlarkmoor.com').website,'getlarkmoor.com');
  ck('  HubSpot’s address with the brand’s name beats links without it, and its logo is used',site('Larkmoor Labs','larkmoor.com','zentova.com'),{website:'larkmoor.com',ownCompany:true});
  ck('  else the address most products are on',site('Larkmoor','bigagency.com','zentova.com|other.com').website,'zentova.com');
  ck('  an agency’s address alone is no website at all',site('Larkmoor','bigagency.com',''),{website:null,ownCompany:false});
  ck('  marketplaces, link shorteners and store previews never count',
    ['www.amazon.com','amazon.co.uk','bit.ly','larkmoor.myshopify.com','x1.shopifypreview.com','docs.google.com','dev.wpenginepowered.com'].map(h=>site('Zed',null,h).website),Array(7).fill(null));
  ck('  but a name that only ends like one does',site('Natpamazon','','natpamazon.com').website,'natpamazon.com');
  ck('  names match through accents, marks, & and "The"',
    [['Éstaroux®','estaroux.com'],['Salt & Fern','saltandfern.com'],['The Quillby','quillby.co'],['Orrin-Vale™','orrinvalehealth.com']].map(([n,d])=>site(n,d,'').website),['estaroux.com','saltandfern.com','quillby.co','orrinvalehealth.com']);
  ck('names: pilot and restart notes and stray spaces come off, other brackets stay',
    ['Joymoor ( Pilot) ','Brack Labs (restart)','Tessel (Pilot)','Dune - New Deal',' Two  Spaces ','Sleep(ish)','Vale Ritual (KetoVale)'].map(W.intranetBrandName),['Joymoor','Brack Labs','Tessel','Dune','Two Spaces','Sleep(ish)','Vale Ritual (KetoVale)']);

  const ROWS=[
    {BRAND_KEY:'1',PRODUCTS:4,HOSTS:'larkmoor.com',TYPES:'Topicals|Vitamins / supplements',CONCERNS:'Gut health',LIVE:'reviews|badge',DOM:'larkmoor.com',LOGO:'https://logos.example.test/1'},
    {BRAND_KEY:'2',PRODUCTS:null,HOSTS:null,TYPES:null,CONCERNS:null,LIVE:null,DOM:'bigagency.com',LOGO:'https://logos.example.test/2'},
    {BRAND_KEY:'3',PRODUCTS:1,HOSTS:'quillby.co',TYPES:'Topicals',CONCERNS:'Other',LIVE:'clinicianai|something_new',DOM:'quillby.co',LOGO:'http://logos.example.test/3'},
  ];
  const L=W.intranetBrandList(['1','2','3','4','5','6'],['Larkmoor (pilot)','Fennimore','Quillby','Signed Today','Acme Demo','Testosil'],['2','4'],ROWS);
  ck('a brand with everything',L[0],{id:'1',name:'Larkmoor',website:'larkmoor.com',logo_url:'https://logos.example.test/1',product_types:['Topicals','Vitamins / supplements'],concerns:['Gut health'],product_count:4,live_products:['badge','reviews'],pilot:false});
  ck('  a brand with no products yet: no agency website or logo, no count of 0',L[1],{id:'2',name:'Fennimore',website:null,logo_url:null,product_types:[],concerns:[],product_count:null,live_products:[],pilot:true});
  ck('  pilot is a plain true or false for every brand',L.map(b=>b.pilot),[false,true,false,true,false]);
  ck('  a product group the intranet does not know and a plain http logo are left out',[L[2].live_products,L[2].logo_url],[['clinicianai'],null]);
  ck('  a brand too new for the nightly copy goes with its name; demo and test names do not go, Testosil does',L.slice(3).map(b=>b.name),['Signed Today','Testosil']);
  const FIELDS=['concerns','id','live_products','logo_url','name','pilot','product_count','product_types','website'];
  ck('only the nine agreed fields ever leave',L.every(b=>JSON.stringify(Object.keys(b).sort())===JSON.stringify(FIELDS)),true);
  if(fs.existsSync(DOC)){
    const sec=fs.readFileSync(DOC,'utf8').split('\n## The brand list')[1].split(/\n## /)[0].split('`live_products` follows')[0];
    const doc=[...sec.matchAll(/^\| (`[a-z_`, ]+) \|/gm)].flatMap(m=>m[1].match(/[a-z_]+/g)).filter(k=>!['generated_at','brands'].includes(k)).sort();
    ck('  and they are the fields in the intranet’s own contract',doc,FIELDS);
  }else console.log('SKIP the intranet’s brand list fields: '+DOC+' is not here');

  const q=W.intranetBrandsSql(['1','22'],'2026-11-11','2026-12-10');
  ck('the query: these brands only, live products, 10+ viewers in the last 30 complete days',
    [/where ID in \(1,22\)/.test(q),/DISCARDED_AT is null and REJECTED_AT is null/.test(q),/users >= 10 and day >= '2026-11-11'::date and day <= '2026-12-10'::date/.test(q)],[true,true,true]);
  const bd=src.slice(src.indexOf('const BD_WF_WIDGET_SQL'),src.indexOf('bt as (select brand_key')),grp=/\('quant', 'sticker', 'brand', 'popup'\)/;
  ck('  the Clinicians’ Choice widgets are the Billing tab’s group',grp.test(bd)&&grp.test(q),true);
  ck('  nothing private is read: no price, contact, plan, status, email, lawsuit or note',/price|contact|subscription|pilot|email|lawsuit|fda|payment|owner|manager|note|status/i.test(q),false);
  ck('  one query stays under Metabase’s row cap',W.INTRANET_BRANDS_PER_QUERY<W.MB_ROW_CAP,true);

  const mins=W.INTRANET_CRON.split(' ')[0].split(',').map(Number);
  ck('it goes on one of the push’s own minutes',mins.includes(W.INTRANET_BRANDS_MINUTE),true);
  const realPush=W.intranetPush,realPB=W.intranetPushBrands,runs=[];
  W.intranetPush=async()=>{runs.push('metrics');return {ids:['1']};};W.intranetPushBrands=async(env,a)=>{runs.push('brands:'+(a&&a.ids));throw new Error('x');};
  for(const m of mins)await W.intranetPushAll({},Date.UTC(2026,11,11,15,m));
  ck('  once an hour, after the metrics, with the Brand Partners they read; a failure never throws',runs,['metrics','metrics','brands:1','metrics','metrics']);
  W.intranetPush=async()=>{throw new Error('y');};runs.length=0;await W.intranetPushAll({},Date.UTC(2026,11,11,15,W.INTRANET_BRANDS_MINUTE));
  ck('  a failed metrics push leaves no Brand Partners to send',runs,['brands:null']);
  W.intranetPush=realPush;W.intranetPushBrands=realPB;

  const realMb=W.mbQuery,realY=W.yesterdayET;let asks=[],back=ROWS;
  W.yesterdayET=()=>new Date(Date.UTC(2026,11,10));
  W.mbQuery=async(env,sql)=>{asks.push(sql);if(back instanceof Error)throw back;return back;};
  const ACTIVE={ids:['1','2','3','4'],names:['Larkmoor','Fennimore','Quillby','Signed Today'],pilotIds:['2'],recurly:true,asOf:'2026-12-11T15:00:00.000Z'};
  const go=async(active,status,body)=>{calls=[];logs.length=0;asks=[];W.fetch=answer(status||200,body||{saved:4,changed:2,added:1,removed:0,warnings:[]});return W.intranetPushBrands(ENV,active);};
  const r=await go(ACTIVE),b=JSON.parse(calls[0].init.body);
  ck('one POST to /api/ingest/brands with the same token',[calls.length,calls[0].u,calls[0].init.headers['CF-Access-Client-Id'],calls[0].init.redirect],[1,'https://intranet.example.test/api/ingest/brands','abc.access','manual']);
  ck('  the full list, dated by its older read, and nothing else',[b.brands.map(x=>x.id),b.generated_at,Object.keys(b)],[['1','2','3','4'],'2026-12-11T15:00:00.000Z',['generated_at','brands']]);
  ck('  logged with what changed, and no brand name',[r.ok,logs.some(l=>/saved 4 \(1 new, 0 gone, 2 changed\)/.test(l)),logs.some(l=>/Larkmoor|Fennimore/.test(l))],[true,true,false]);
  const held=async(a,m)=>{const x=await go(a);return [x.ok,calls.length,logs.some(l=>l.startsWith('error')&&l.includes(m))];};
  ck('nothing is sent without the Brand Partners',await held(null,'could not be read'),[false,0,true]);
  ck('  without Recurly (a different count: brands would flicker)',await held({...ACTIVE,recurly:false},'Recurly was not read'),[false,0,true]);
  ck('  without knowing which are pilots (an older cached read)',await held({...ACTIVE,pilotIds:null},'pilots could not be read'),[false,0,true]);
  ck('  with an id that is not a number, which never reaches the SQL',[await held({...ACTIVE,ids:['1','2','3','4) or (1=1']},'unexpected ids'),asks.length],[[false,0,true],0]);
  back=new Error('Metabase query failed: x');ck('  when Metabase fails',await held(ACTIVE,'could not be read: Metabase query failed'),[false,0,true]);
  back=ROWS.slice(0,1);ck('  when fewer than half the brands come back',await held(ACTIVE,'only 1 of 4'),[false,0,true]);
  back=ROWS.map(x=>({...x,LIVE:null}));ck('  when no brand has a product live (an empty usage table)',await held(ACTIVE,'no brand has any LIVE'),[false,0,true]);
  back=ROWS;
  const cut=await go(ACTIVE,409,{error:'This list has 4 brands and the catalog has 900.'});
  ck('a list refused as cut short is logged and never forced',[cut.ok,calls.length,logs.some(l=>/cut short — This list has 4/.test(l)),/allow_shrink/.test(calls[0].init.body)],[false,1,true,false]);
  await go(ACTIVE,404,{error:'Not found'});
  ck('an intranet without the Brands page yet is logged, not thrown',logs.some(l=>/intranet brands: the intranet answered 404/.test(l)),true);
  const many=Array.from({length:W.INTRANET_BRANDS_PER_QUERY+1},(_,i)=>String(i+1));
  back=ROWS;await go({...ACTIVE,ids:many,names:many.map(x=>'Brand '+x)});
  ck('a longer list is read in parts',asks.length,2);
  W.mbQuery=realMb;W.yesterdayET=realY;
}

console.log(pass+' passed, '+fail+' failed');
if(fail)process.exit(1);
})();
