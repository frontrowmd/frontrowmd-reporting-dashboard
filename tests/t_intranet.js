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
vm.runInContext(src.slice(0,src.indexOf('\nexport default'))+'\nObject.assign(globalThis,{INTRANET_CRON,INTRANET_METRICS,INTRANET_METRICS_PAUSED,INTRANET_CLINICIANS_SQL,INTRANET_GOAL_REGULAR_DEMOS,INTRANET_GOAL_CLINICIAN_SIGNUPS,intranetPayload,intranetProblems,intranetDelta,intranetBig,intranetCount,intranetSameDayLastMonth,intranetActiveHistory,intranetPost,intranetPush,intranetWidgetSql,intranetRevenue,BD_WF_LAST,INTRANET_BILLING_TRY,INTRANET_BILLING_RETRY_SEC,INTRANET_BILLING_REBUILD_SEC});',W);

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
// approved eight; five are paused (2026-12-04), not sent and not read.
// clinicians_in_network added second (Alex, 2026-12-04).
const SENT=['active_brands','clinicians_in_network','widget_views_total','widget_views_30d'];
const PAUSED=['brand_demos_goal_pct','clinician_signups_goal_pct','brands_signed_mtd','signed_per_demo_pct','revenue_growth_pct'];
const APPROVED=SENT.concat(PAUSED);
ck('the keys sent, in order',W.INTRANET_METRICS.map(m=>m.key),SENT);
ck('the paused keys, kept exactly as approved',W.INTRANET_METRICS_PAUSED.map(m=>m.key),PAUSED);
ck('every key fits the intranet\u2019s key rule',APPROVED.every(k=>KEY.test(k)&&k.length<=64),true);
ck('every unit fits in 20 characters',W.INTRANET_METRICS.concat(W.INTRANET_METRICS_PAUSED).every(m=>typeof m.unit==='string'&&m.unit.length<=20),true);

// ── 2. A full read ──────────────────────────────────────────────────────────
const FULL={
  active:{n:214,prev:200,asOf:'2026-12-04T15:00:00.000Z'},
  clinicians:{n:2331,n30:1743,asOf:'2026-12-04T15:00:30.000Z'},
  widgets:{total:878779355,totalBefore:679788088,last30:198991267,prev30:105066259,asOf:'2026-12-04T15:01:00.000Z'},
  demos:{cur:41,prior:50,asOf:'2026-12-04T15:02:00.000Z'},
  signups:{cur:0,prior:0,asOf:'2026-12-04T14:40:00.000Z'},
  signed:{cur:9,prior:12,asOf:'2026-12-04T14:50:00.000Z'},
  rate:{signed:53,demos:140,prevSigned:50,prevDemos:150,asOf:'2026-12-04T14:50:00.000Z'},
  revenue:{inv:106100,prevInv:100000},
};
const LIVE=W.intranetPayload(FULL,'2026-12-04T14:40:00.000Z');
ck('the live payload carries only the keys being sent',LIVE.metrics.map(m=>m.key),SENT);
ck('  and breaks none of the intranet\u2019s rules',contract(LIVE),[]);
// The paused metrics, switched back on: they still format as approved, so
// sending one again is a one-line move. Switched off again after section 3.
W.INTRANET_METRICS.push(...W.INTRANET_METRICS_PAUSED);
const P=W.intranetPayload(FULL,'2026-12-04T14:40:00.000Z');
ck('with the paused metrics switched on, all eight in order',P.metrics.map(m=>m.key),APPROVED);
const by=k=>P.metrics.find(m=>m.key===k);
ck('a full payload breaks none of the intranet\u2019s rules',contract(P),[]);
ck('  and the worker\u2019s own check agrees',W.intranetProblems(P),[]);
ck('generated_at is ISO 8601 with a zone',P.generated_at,'2026-12-04T14:40:00.000Z');
ck('every value_display stays short enough for six to share a row (7 chars max)',P.metrics.filter(m=>m.value_display.length>7).map(m=>m.key),[]);
ck('the body survives JSON unchanged (no NaN, no Infinity, no -0)',JSON.parse(JSON.stringify(P)),P);
ck('Active Brands',by('active_brands'),{key:'active_brands',value_display:'214',value_numeric:214,delta_pct:7,delta_label:'vs same day last month',unit:'brands'});
ck('Clinicians in Network, with its 30-day growth',by('clinicians_in_network'),{key:'clinicians_in_network',value_display:'2,331',value_numeric:2331,delta_pct:33.7,delta_label:'vs 30 days ago',unit:'clinicians'});
ck('widget views, all time',by('widget_views_total'),{key:'widget_views_total',value_display:'878.8M',value_numeric:878779355,delta_pct:29.3,delta_label:'vs 30 days ago',unit:'views'});
ck('widget views, last 30 days',by('widget_views_30d'),{key:'widget_views_30d',value_display:'199.0M',value_numeric:198991267,delta_pct:89.4,delta_label:'vs prior 30 days',unit:'views'});
ck('Regular Demos, % of the 150 goal; delta on the counts',by('brand_demos_goal_pct'),{key:'brand_demos_goal_pct',value_display:'27%',value_numeric:27.3,delta_pct:-18,delta_label:'vs same days last month',unit:'percent'});
ck('Clinician Sign Ups at 0 of 0: 0%, and no delta (nothing to compare with)',by('clinician_signups_goal_pct'),{key:'clinician_signups_goal_pct',value_display:'0%',value_numeric:0,delta_pct:null,delta_label:null,unit:'percent'});
ck('Signed Brands this month',by('brands_signed_mtd'),{key:'brands_signed_mtd',value_display:'9',value_numeric:9,delta_pct:-25,delta_label:'vs same days last month',unit:'brands'});
ck('Signed ÷ Demos rounds like Growth Overview (53/140 = 37.86 → 38%)',by('signed_per_demo_pct'),{key:'signed_per_demo_pct',value_display:'38%',value_numeric:37.9,delta_pct:13.6,delta_label:'vs prior month',unit:'percent'});
ck('revenue growth is a signed rate with no delta',by('revenue_growth_pct'),{key:'revenue_growth_pct',value_display:'+6.1%',value_numeric:6.1,delta_pct:null,delta_label:null,unit:'percent'});
ck('  and a fall reads with a minus sign',W.intranetPayload({revenue:{inv:98000,prevInv:100000}},Date.now()).metrics.find(m=>m.key==='revenue_growth_pct').value_display,'-2.0%');
ck('no dollar figure anywhere in the body',/\$/.test(JSON.stringify(P)),false);

// ── 3. Nothing read: every metric still goes, as "—" ────────────────────────
const E=W.intranetPayload({},'2026-12-04T15:00:00Z');
ck('an empty read still sends every key',E.metrics.map(m=>m.key),APPROVED);
ck('  each as "—" with no numbers',E.metrics.every(m=>m.value_display==='\u2014'&&m.value_numeric===null&&m.delta_pct===null&&m.delta_label===null),true);
ck('  and is still a valid push',contract(E),[]);
ck('Signed ÷ Demos with no demos is "—", not Infinity',W.intranetPayload({rate:{signed:3,demos:0}},Date.now()).metrics.find(m=>m.key==='signed_per_demo_pct').value_display,'\u2014');
ck('revenue growth with no prior month is "—"',W.intranetPayload({revenue:{inv:5,prevInv:0}},Date.now()).metrics.find(m=>m.key==='revenue_growth_pct').value_display,'\u2014');
W.INTRANET_METRICS.length=SENT.length;
ck('(paused metrics switched off again)',W.INTRANET_METRICS.map(m=>m.key),SENT);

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
  /if \(event\.cron === INTRANET_CRON\) \{[\s\S]*?intranetPush\(env\)[\s\S]*?return;\s*\}/.test(sched)&&sched.indexOf('INTRANET_CRON')<sched.indexOf('AZ_PRECOMPUTED_WINDOWS'),true);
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
// Clinicians in Network: Alex's "sign-up or active" (2026-12-04).
const cq=W.INTRANET_CLINICIANS_SQL;
ck('clinicians: finished the sign-up intake (Preferences Complete)',/nullif\(trim\(pp\.preferences_completed_at\), ''\) is not null/.test(cq),true);
ck('  or wrote a review (shared or approved)',/stg_notes where status in \('shared', 'approved'\)/.test(cq),true);
ck('  or accepted samples',/stg_review_group_commitments where accepted_samples = true/.test(cq),true);
ck('  or approved for samples',/c\.eligible_for_samples = 'eligible'/.test(cq),true);
ck('  counts only: no name, email or other clinician field comes back',/select count\(\*\) as n, sum\(iff\(since <= dateadd\(day, -30, sysdate\(\)\), 1, 0\)\) as n_30d_ago from net$/.test(cq),true);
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
ck('a partial read still sends every key, the unread ones as "—"',part&&part.metrics.map(m=>m.value_display),['\u2014','\u2014','878.8M','199.0M']);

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

// ── 12. Paused metrics cost nothing: their reads do not run ────────────────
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
await realGather({});
ck('only the reads the sent metrics need run (no HubSpot, sign book or Billing)',ran,['active','clinicians','widgets']);
W.INTRANET_METRICS.push(...W.INTRANET_METRICS_PAUSED);ran.length=0;
await realGather({});
ck('switching the paused ones back on runs their reads again',ran,['active','clinicians','widgets','demos','signups','book','signed','rate','revenue']);
W.INTRANET_METRICS.length=SENT.length;

console.log(pass+' passed, '+fail+' failed');
if(fail)process.exit(1);
})();
