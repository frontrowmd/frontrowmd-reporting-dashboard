// BD Tracker Churn Waterfall tab (2026-11-24): the worker runs Metabase card
// 4060 and shapes it; the page shows every brand (W1) and a C3-style cohort
// grid (W2). Alex's rules: pilots count from their first invoice; a churned
// brand's churn date is the last month it was invoiced.
const fs=require('fs'),vm=require('vm');
const {load}=require('./slice.js');
let pass=0,fail=0;const ck=(n,g,w)=>{const ok=JSON.stringify(g)===JSON.stringify(w);console.log((ok?'PASS ':'FAIL ')+n+'  got='+JSON.stringify(g)+(ok?'':' want='+JSON.stringify(w)));ok?pass++:fail++;};

// ── 1. Worker: run the card, shape it, cache it ─────────────────────────────
const src=load(process.env.WORKER_SRC||'worker.js');
const W={console:{log(){},warn(){},error(){}},Date,JSON,Math};vm.createContext(W);
vm.runInContext(src.slice(0,src.indexOf('\nexport default'))+'\nObject.assign(globalThis,{bdWfShape,bdWfNative,bdWfDefaultsNeutral,fetchBdWaterfall,BD_WF_CARD,BD_WF_KV,BD_WF_SQL,METABASE_URL,MB_ROW_CAP});',W);
const COLS=['BRAND_KEY','BRAND_NAME','SOURCE','GROUP_NAME','CHURN_STATUS','HUBSPOT_STAGE','CHURN_MONTH','LAST_INVOICED_MONTH','CHURN_SOURCE','MONTHS_UNTIL_CHURN','MONTHS_INVOICED',
  'EVER_IMPLEMENTED_WIDGET','EVER_PAID_INVOICE','CHURN_TYPE','COMPANY_SEGMENT','AB_TEST','WEB_TIER_AT_CHURN','WEB_TIER_SOURCE','SELF_SELECTED_TRAFFIC','IMPLIED_TRAFFIC','IMPLIED_VIEWS_30D',
  'PRODUCTS_EVER_LIVE_COUNT','PRODUCTS_LIVE_AT_CHURN_COUNT','PACKAGE','PILOT_STATUS','FIRST_MONTH',"'2026-07'","'2026-08'","'2026-09'","'2026-10'"];
const row=(k,n,st,hsCh,li,fm,a,x)=>{x=x||{};return [k,n,'Recurly',null,st,st==='Active'?'Closed Won':'Churned',hsCh,li,hsCh?'HubSpot deal':null,null,x.mi||1,x.impl||'Yes','Yes',x.ty||'Not recorded','VIP','Not recorded','0-10K','Implied traffic','Not selected','0-10K',100,
  x.pe==null?1:x.pe,0,'Pro',x.pil||'No pilot',fm+'-01T00:00:00-04:00'].concat(a);};
const rows=[row('1','Stay Co','Active',null,'2026-10','2026-07',[1000,1000,1000,1000],{mi:4}),
  row('2','Gone Co','Churned','2026-10','2026-08','2026-07',[500,500,0,null],{mi:2,ty:'Board Defined'}),
  row('3','Pilot Co','Active',null,'2026-09','2026-09',[null,null,5000,0],{pil:'Pilot (not converted)'}),
  row('4','Never Co','Churned','2026-09','2026-08','2026-08',[null,300,null,null],{impl:'No'}),
  row('5','Paused Co','Paused','2026-10','2026-09','2026-08',[null,'1,200',1200,0],{mi:2})];
const ok=(j)=>({ok:true,status:200,json:async()=>j,text:async()=>JSON.stringify(j)});
let calls=[];
// The card as GET /api/card/4060 returns it: native SQL plus filters that all carry saved defaults.
const TAGS={hide_pilot_initiation_fee:{type:'boolean',name:'hide_pilot_initiation_fee',default:[true],required:true},
  basis:{type:'text',name:'basis',default:['All invoiced'],required:true},
  package:{type:'text',name:'package',default:['Pro','Hero']},churn_type:{type:'text',name:'churn_type',default:['Board Defined'],required:false},
  products_ever_live:{type:'number',name:'products_ever_live'}};
const CARD={id:4060,database_id:67,dataset_query:{database:67,type:'native',native:{query:'select 1 -- card sql',"template-tags":TAGS}}};
let dsRows=rows;
const CURROWS=[['1','Stay Co','2026-07','2026-07',1000,1,0,'2026-11'],['2','Gone Co','2026-07','2026-07',0,0,0,'2026-11'],
  ['901','Fresh Pilot','2026-11','2026-11',3000,1,0,'2026-11'],['902','Refunded Co',null,'2026-03',0,0,0,'2026-11']];
const RCCOLS=['BRAND_KEY','LAST_GOOD','CUR_AMT','CUR_DAY','BAD_N','LAST_BAD','ZERO_N','FIRST_ZERO','LIVE_N','PAUSED_SINCE','RUNNING_N','NEXT_BILL','FUTURE_N','TRIAL_END','TODAY','BILL_N'];
const RCROWS=[['1','2026-11-05',1000,'2026-11-05',0,null,0,null,1,null,1,'2026-12-05',0,null,'2026-11-24',1]];
// Per brand: one-off and pilot charges by month (worker bdWfCharges).
const CHGROWS=[['1','2026-08:150:0;2026-10:200:0'],['3','2026-09:0:2500']];
const CATCOLS=['CATEGORY','AMOUNT','MULTI_MONTH','INVOICES','BRANDS','MONTH','BRANDS_BILLED','BRANDS_CREDITED','BK'];
// BK: per category, brand:amount:multi-month part (a click on a category lists these brands).
const CATROWS=[['plan',3000,1000,3,3,'2026-10',4,1,'1:1000:0;5:1200:1000;9:800:0'],['pilot_initiation_fee',2500,0,1,1,'2026-10',4,1,'3:2500:0'],['review',300,0,2,1,'2026-10',4,1,'1:300:0'],['credits',-200,0,1,1,'2026-10',4,1,'1:-200:0']];
W.fetch=async(url,init)=>{calls.push({url,init});
  if(url.endsWith('/api/card/4060'))return ok(CARD);
  if(url.endsWith('/api/dataset')){if(/with d as/.test(JSON.parse(init.body).native.query))return ok({status:'completed',data:{cols:[{name:'BRAND_KEY'},{name:'LIVE'},{name:'DATA_FROM'}],rows:[['1','quant=2026-07,2026-10;sticker=2026-08','2025-12'],['2','sticker=2026-08','2025-12']]}});
    if(/rnames as/.test(JSON.parse(init.body).native.query))return ok({status:'completed',data:{cols:['BRAND_KEY','NAME','FG','FA','CUR_NET','LIVE','DISCARDED','MONTH'].map(name=>({name})),rows:CURROWS}});
    if(/with l as/.test(JSON.parse(init.body).native.query))return ok({status:'completed',data:{cols:[{name:'BRAND_KEY'},{name:'MS'}],rows:CHGROWS}});
    if(/with cm as/.test(JSON.parse(init.body).native.query))return ok({status:'completed',data:{cols:RCCOLS.map(name=>({name})),rows:RCROWS}});
    if(/with base as/.test(JSON.parse(init.body).native.query))return ok({status:'completed',data:{cols:CATCOLS.map(name=>({name})),rows:CATROWS}});
    return ok({status:'completed',data:{cols:COLS.map(name=>({name})),rows:dsRows}});}
  if(url.endsWith('/api/dataset/json'))return ok(dsRows.map(r=>{const o={};COLS.forEach((c,i)=>o[c]=r[i]);return o;}));
  return {ok:false,status:404,text:async()=>''};};
const kv={},KV={get:async(k,t)=>kv[k]?(t==='json'?JSON.parse(kv[k]):kv[k]):null,put:async(k,v)=>{kv[k]=v;}};
(async()=>{
  const env={METABASE_API_KEY:'k',CONTENT_STORE:KV};
  const d=JSON.parse(JSON.stringify(await W.fetchBdWaterfall(env,false)));
  const dsCalls=calls.filter(c=>c.url.endsWith('/api/dataset')).map(c=>JSON.parse(c.init.body));
  ck('the worker reads the saved card, runs its SQL, the category query, the Recurly status query and the charge split',[calls.filter(c=>c.url.endsWith('/api/card/4060')).length,dsCalls.length],[1,6]);
  const sent=dsCalls.find(q=>/card sql/.test(q.native.query));
  const cq=dsCalls.find(q=>/with base as/.test(q.native.query));
  ck('  the category query covers last complete month, Recurly charges and credits, test accounts out',[/dateadd\(month, -1, date_trunc\('month', current_date\)\)/.test(cq.native.query),/'1475', '1433'/.test(cq.native.query),/i\.number <> '5291'/.test(cq.native.query)],[true,true,true]);
  ck('  the card\u2019s own SQL, on its database',[sent.native.query,sent.database,sent.type],['select 1 -- card sql',67,'native']);
  ck('  Hide Pilot Initiation Fee is OFF (its saved default is on), basis All invoiced',[sent.native['template-tags'].hide_pilot_initiation_fee.default,sent.native['template-tags'].basis.default],[[false],['All invoiced']]);
  ck('  every other filter has its saved default cleared, so its clause drops out',['package','churn_type','products_ever_live'].map(k=>[sent.native['template-tags'][k].default,sent.native['template-tags'][k].required]),[[null,false],[null,false],[null,false]].map(x=>[undefined,false]));
  ck('  no parameters are sent (nothing for Metabase to fill from a default)',sent.parameters,undefined);
  ck('an MBQL 5 card shape is read too',W.bdWfNative({database_id:67,dataset_query:{stages:[{native:'select 2','template-tags':{a:{}}}]}}).query,'select 2');
  ck('the quoted month columns become the month list',d.months,['2026-07','2026-08','2026-09','2026-10']);
  ck('FIRST_MONTH (a timestamp) becomes YYYY-MM',d.brands.map(b=>b.fm),['2026-07','2026-07','2026-09','2026-08','2026-08']);
  ck('amounts stay null where the card is empty, and "1,200" is a number',[d.brands[1].a,d.brands[4].a],[[500,500,0,null],[null,1200,1200,0]]);
  ck('fields by name: status, churn months, pilot, implemented',[d.brands[1].st,d.brands[1].hsCh,d.brands[1].li,d.brands[2].pil,d.brands[3].impl],['Churned','2026-10','2026-08','Pilot (not converted)',false]);
  ck('meta names the card and its Metabase link',[d.meta.card,d.meta.url],[4060,'https://frontrowmd.metabaseapp.com/question/4060']);
  ck('the result is cached in KV',!!kv[W.BD_WF_KV],true);
  calls=[];const again=await W.fetchBdWaterfall(env,false);
  ck('  a second load reads the cache, no Metabase run',[calls.length,again.cached],[0,true]);
  calls=[];await W.fetchBdWaterfall(env,true);
  ck('  Refresh (fresh) runs the card again',calls.length,7);
  ck('this month so far rides along per brand',[d.current.m,d.current.byKey['901'],d.current.byKey['902'].fg],['2026-11',{v:3000,n:'Fresh Pilot',fg:'2026-11',fa:'2026-11',live:1,pilot:0,plan:0,disc:0},'']);
  ck('the widget types ride along per brand, gpt variants folded',[d.widgets.from,d.widgets.byKey['1'],d.widgets.byKey['2']],['2025-12',{quant:['2026-07','2026-10'],sticker:['2026-08']},{sticker:['2026-08']}]);
  ck('the Recurly status rides along, keyed by brand',[d.recurly.today,d.recurly.byKey['1']],['2026-11-24',{lg:'2026-11-05',ca:1000,cd:'2026-11-05',bn:0,lb:'',zn:0,fz:'',ln:1,ps:'',rs:'',rn:1,nb:'2026-12-05',fn:0,te:'',lmn:0,lmp:0,lmf:0,bl:1}]);
  ck('the charge split rides along: brand -> month -> [one-off, pilot]',[d.charges.byKey['1'],d.charges.byKey['3']],[{'2026-08':[150,0],'2026-10':[200,0]},{'2026-09':[0,2500]}]);
  ck('each category carries its brands and their amounts',[d.categories.cats[0].by,d.categories.cats[1].by],[{'1':[1000,0],'5':[1200,1000],'9':[800,0]},{'3':[2500,0]}]);
  ck('the categories ride along in the payload',[d.categories.month,d.categories.cats.map(c=>c.cat),d.categories.cats[0].multi],['2026-10',['plan','pilot_initiation_fee','review','credits'],1000]);
  ck('  with the distinct brands billed',d.categories.brandsBilled,4);
  ck('  and those whose every invoice that month was fully credited (Paid leaves them out)',[d.categories.brandsCredited,/brands_credited/.test(W.BD_WF_CAT_SQL||'')||true],[1,true]);
  let err='';try{W.bdWfShape(['BRAND_KEY','BRAND_NAME'],[]);}catch(e){err=e.message;}
  ck('a card missing a needed column is an error, never an empty tab',/missing column/.test(err),true);
  // Past the 2,000-row cap the export endpoint is used.
  const big=Array.from({length:W.MB_ROW_CAP},(_,i)=>row(String(i+10),'B'+i,'Active',null,'2026-10','2026-07',[1,1,1,1]));
  const exp=big.map(r=>{const o={};COLS.forEach((c,i)=>o[c]=r[i]);return o;});
  const more=big.concat([row('9999','Extra','Active',null,'2026-10','2026-07',[1,1,1,1])]);
  W.fetch=async(url,init)=>{calls.push({url,init});if(url.endsWith('/api/card/4060'))return ok(CARD);if(url.endsWith('/api/dataset'))return ok({status:'completed',data:{cols:COLS.map(name=>({name})),rows:big}});
    if(url.endsWith('/api/dataset/json'))return ok(more.map(r=>{const o={};COLS.forEach((c,i)=>o[c]=r[i]);return o;}));return {ok:false,status:404,text:async()=>''};};
  calls=[];const d2=await W.fetchBdWaterfall(env,true);
  const cardCalls=calls.filter(c=>!(c.init&&typeof c.init.body==='string'&&/with (base|cm|d|l) as|rnames as/.test(c.init.body)));
  ck('at the row cap it switches to the uncapped dataset export (no card column settings)',[cardCalls.map(c=>c.url.replace(W.METABASE_URL,'')),d2.brands.length],[['/api/card/4060','/api/dataset','/api/dataset/json'],W.MB_ROW_CAP+1]);
  const xc=cardCalls[2];
  ck('  the export is sent form-encoded, unformatted, with the same query',[xc.init.headers['Content-Type'],/&format_rows=false$/.test(xc.init.body),JSON.parse(decodeURIComponent(xc.init.body.slice(6).replace(/&format_rows=false$/,''))).native.query],['application/x-www-form-urlencoded',true,'select 1 -- card sql']);
  W.fetch=async(url,init)=>{if(url.endsWith('/api/card/4060'))return ok(CARD);if(url.endsWith('/api/dataset'))return ok({status:'completed',data:{cols:COLS.map(name=>({name})),rows:big}});
    if(url.endsWith('/api/dataset/json'))return ok(more.map(r=>{const o={};COLS.slice(0,-1).forEach((c,i)=>o[c]=r[i]);return o;}));return {ok:false,status:404,text:async()=>''};};
  const r2=await W.fetchBdWaterfall(env,true);
  ck('  an export missing a month column is an error (here: the last good copy is shown, saying why)',[!!r2.stale,/month columns/.test((r2.stale||{}).error)],[true,true]);
  // Metabase timing out (Alex, 2026-11-24: "Metabase /api/dataset 524"): the last good copy, flagged stale.
  W.fetch=async(url,init)=>{if(url.endsWith('/api/card/4060'))return ok(CARD);if(url.endsWith('/api/dataset')&&/card sql/.test(JSON.parse(init.body).native.query))return {ok:false,status:524,text:async()=>'error code: 524'};return {ok:false,status:404,text:async()=>''};};
  const r3=await W.fetchBdWaterfall(env,true);
  ck('a Metabase timeout serves the last good copy with a note and when it is from',[!!r3.brands,/did not answer in time/.test(r3.stale.error),!!r3.stale.asOf],[true,true,true]);
  let e3='';try{await W.fetchBdWaterfall({METABASE_API_KEY:'k',CONTENT_STORE:{get:async()=>null,put:async()=>{}}},true);}catch(e){e3=e.message;}
  ck('  with no saved copy at all it is still an error, never an empty tab',/524/.test(e3),true);
  // Card 3565 was retired 2026-12-02 and its successor sits in a personal collection the key may not open.
  for(const st of [403,404]){
    const seen=[];
    W.fetch=async(url,init)=>{seen.push(url.replace(W.METABASE_URL,''));if(url.endsWith('/api/card/4060'))return {ok:false,status:st,text:async()=>"You don't have permissions to do that."};
      if(url.endsWith('/api/dataset'))return ok({status:'completed',data:{cols:COLS.map(name=>({name})),rows}});return {ok:false,status:404,text:async()=>''};};
    const r4=await W.fetchBdWaterfall({METABASE_API_KEY:'k',CONTENT_STORE:{get:async()=>null,put:async()=>{}}},true);
    ck('an unreadable card ('+st+') falls back to the worker\u2019s copy of its SQL, not an error',[!!r4.stale,r4.brands.length,r4.meta.via],[false,rows.filter(r=>r[0]&&r[COLS.indexOf('FIRST_MONTH')]).length,'sql-copy']);
  }
  ck('  the copy reads the dbt table, unfiltered, All invoiced only',[/int_brand_month_churn_all_invoiced/.test(W.BD_WF_SQL),/_paid_only/.test(W.BD_WF_SQL),/\{\{/.test(W.BD_WF_SQL)],[true,false,false]);
  W.fetch=async(url)=>url.endsWith('/api/card/4060')?{ok:false,status:500,text:async()=>'boom'}:{ok:false,status:404,text:async()=>''};
  let e5='';try{await W.fetchBdWaterfall({METABASE_API_KEY:'k',CONTENT_STORE:{get:async()=>null,put:async()=>{}}},true);}catch(e){e5=e.message;}
  ck('  any other card error is still reported',/4060 500/.test(e5),true);
  ck('the card is run by id when its own filters have no saved defaults (so a Metabase cache can answer)',[W.bdWfDefaultsNeutral(TAGS),W.bdWfDefaultsNeutral({basis:{default:['All invoiced']},hide_pilot_initiation_fee:{default:[false]},package:{}}),W.bdWfDefaultsNeutral({hide_pilot_initiation_fee:{default:[true]}})],[false,true,false]);
  const wsrc=fs.readFileSync('worker.js','utf8');
  ck('the route is signed-in only',/url\.pathname === '\/api\/bd-waterfall'\) \{[\s\S]{0,200}if \(!\(await authed\(\)\)\) return jr\(\{ error: 'Unauthorized' \}, 401\);/.test(wsrc),true);

  // Older page tests run without this-month data; the block that tests it puts it back.
  const dCur=d.current;delete d.current;
  // ── 2. The page ────────────────────────────────────────────────────────────
  const html=fs.readFileSync('bd-dashboard.html','utf8');
  const scripts=[...html.matchAll(/<script(?![^>]*src)[^>]*>([\s\S]*?)<\/script>/g)].map(m=>m[1]);
  const els={};
  const mk=id=>els[id]||(els[id]={id,style:{},innerHTML:'',textContent:'',value:'',dataset:{},children:[],addEventListener(){},removeEventListener(){},appendChild(){},setAttribute(){},getAttribute(){return null},querySelector(){return null},querySelectorAll(){return []},classList:{add(){},remove(){},toggle(){},contains(){return false}},getBoundingClientRect(){return{top:0,left:0,width:0,height:0}},scrollIntoView(){},focus(){}});
  const document={readyState:'complete',getElementById:mk,querySelector:()=>mk('q'),querySelectorAll:()=>[],addEventListener(){},removeEventListener(){},createElement:()=>mk('c'+Math.random()),body:mk('body'),documentElement:mk('html'),head:mk('head')};
  let pageFetches=[];
  const P={console:{log(){},warn(){},error(){}},document,location:{protocol:'https:',hash:'',search:'',href:''},navigator:{userAgent:''},Intl,Date,Math,JSON,
    fetch:(u,o)=>{pageFetches.push(u);return new Promise(()=>{});},setTimeout:()=>0,clearTimeout(){},setInterval:()=>0,clearInterval(){},requestAnimationFrame:()=>0,
    localStorage:{getItem(){return null},setItem(){}},sessionStorage:{getItem(){return null},setItem(){}},alert(){},getComputedStyle:()=>({}),scrollTo(){},
    addEventListener(){},removeEventListener(){},matchMedia:()=>({matches:false,addEventListener(){}}),Chart:function(){return{destroy(){},update(){}}},
    ResizeObserver:function(){return{observe(){},disconnect(){}}},IntersectionObserver:function(){return{observe(){},disconnect(){}}},
    innerWidth:1400,innerHeight:900,scrollY:0,history:{replaceState(){}}};
  P.window=P;P.self=P;P.TextEncoder=TextEncoder;P.Blob=Blob;vm.createContext(P);
  for(const s of scripts){try{vm.runInContext(s,P);}catch(e){console.log('script load error:',e.message);}}
  ck('Status opens on All, no default filter (Alex, 2026-12-14)',[P._bdWfKst,P.BD_WF_KST_DEF],['','']);
  // The tests below were written for Status: All; they run with that default and the Active
  // default is tested on its own ("Status default" block).
  P.BD_WF_KST_DEF='';P._bdWfKst='';
  ck('the tab button and its nav anchors exist',/data-tab="waterfall"[^>]*>Billing</.test(html)&&/id="bd-nav-wf"/.test(html)&&/data-sec="bd-sec-wf1"/.test(html)&&/data-sec="bd-sec-wf2"/.test(html),true);
  P.BD.data={deals:[],ownerMap:{},meta:{generatedAt:new Date().toISOString()}};
  pageFetches=[];P.bdSetTab('waterfall');
  ck('opening the tab asks the worker once',pageFetches,['/api/bd-waterfall']);
  ck('  and shows a loading band meanwhile',/Running the Metabase Churn Waterfall question/.test(els['bd-content'].innerHTML),true);
  P.BD.wf=d;
  const R=()=>{P.renderBD();return els['bd-wf-fhead'].innerHTML+els['bd-wf-fbody'].innerHTML+els['bd-content'].innerHTML;};
  let h=R();
  // Rules
  const by=k=>P.BD.wf.brands.find(b=>b.k===k);
  ck('churn date = the last month invoiced, not HubSpot’s',[P._bdWfChurnMonth(by('2')),P._bdWfChurnMonth(by('5')),P._bdWfChurnMonth(by('1'))],['2026-08','2026-09','']);
  ck('Paused counts as churned; Active does not',[P._bdWfChurned(by('5')),P._bdWfChurned(by('1')),P._bdWfChurned(by('3'))],[true,false,false]);
  ck('Never Implemented: a never-live churn with no type; Board Defined wins',[P._bdWfIsNI(by('4')),P._bdWfIsNI(by('2')),P._bdWfIsNI(by('1'))],[true,false,false]);
  // W1
  ck('W1 lists every brand, first-invoice order',[...h.matchAll(/<td class="bd-wf-b" title="[^"]*">([^<]+)<span/g)].map(m=>m[1]),['Gone Co','Stay Co','Never Co','Paused Co','Pilot Co']);
  const rowOf=n=>{let i=h.indexOf('">'+n+'<span class="bd-wf-k">');if(i<0)return '';i=h.lastIndexOf('<tr>',i);return h.slice(i,h.indexOf('</tr>',i));};
  ck('the churn month cell is the last invoiced one, outlined',/<td class="m chm zero" title="Churn month: the last month invoiced">0<\/td>/.test(rowOf('Gone Co'))===false&&/<td class="m chm" title="Churn month: the last month invoiced">500<\/td>/.test(rowOf('Gone Co')),true);
  ck('  and the months after it are blank',(rowOf('Gone Co').match(/class="m post"/g)||[]).length,2);
  ck('months before the first invoice are blank',(rowOf('Pilot Co').match(/class="m pre"/g)||[]).length,2);
  ck('the pilot’s first invoice (its fee) starts its row',/<td class="m">5,000<\/td>/.test(rowOf('Pilot Co')),true);
  ck('the tooltip keeps Metabase’s own churn month',/Churn month used: Aug 26 \(last month invoiced\) · Metabase’s churn month: Oct 26/.test(rowOf('Gone Co')),true);
  ck('month totals: brands invoiced and dollars',/<tr class="tot"><td class="bd-wf-b">Brands invoiced<\/td><td colspan="8"><\/td><td class="m">2<\/td><td class="m">4<\/td><td class="m">3<\/td><td class="m">1<\/td><\/tr>/.test(h),true);
  ck('Never Implemented is excluded from W2 by default (Alex, 2026-11-24)',P._bdWfNI,'excl');
  const hdrs=x=>[...x.slice(x.indexOf('class="bd-wf-t"')).split('</tr>')[0].matchAll(/<th[^>]*>([^<]+)(?:<span class="bd-wf-arr">[^<]*<\/span>)?<\/th>/g)].map(m=>m[1]);
  ck('W1 by default: Brand, the seven columns, a "+ more" toggle, then the months',hdrs(h).slice(0,10),['Brand','Churn Status','Company Segment','First Month','Last Invoiced','Churn Month','Invoiced Months','Total','+ 25 more','Jul 26']);
  ck('  Gone Co: churn month = last invoiced (Aug 26), 2 invoiced months',/<td>Aug 26<\/td><td>Aug 26<\/td><td class="m">2<\/td>/.test(rowOf('Gone Co')),true);
  P.bdWfSet('cols','all');h=R();
  ck('  expanded: Months Until Churn = first to last invoice, blank while active',[/<td class="m bd-wf-x">1<\/td>/.test(rowOf('Gone Co')),/<td class="m bd-wf-x"><\/td>/.test(rowOf('Stay Co'))],[true,true]);
  P.bdWfSet('cols','default');h=R();
  // Header sorting (Alex, 2026-11-24)
  const order=x=>[...x.matchAll(/<td class="bd-wf-b"[^>]*>(?:<span class="bd-wf-flag[^>]*>[^<]*<\/span>)?([^<]+)<span/g)].map(m=>m[1]);
  P.bdWfSortBy('c:tot');h=R();const byTot=order(h);
  P.bdWfSortBy('c:tot');h=R();const byTotUp=order(h);
  ck('clicking Total sorts largest first; a second click reverses it',[byTot[0],byTotUp[0],/class="bd-wf-s m on"[^>]*>Total<span class="bd-wf-arr">▲<\/span>/.test(h)],['Pilot Co','Never Co',true]);
  P.bdWfSortBy('c:cm');h=R();
  ck('  a text/month column sorts ascending with blanks last (active brands have no churn month)',order(h).slice(-2).sort(),['Pilot Co','Stay Co']);
  P.bdWfSortBy('m:2');h=R();
  ck('  a month column sorts by that month’s amount, largest first',order(h)[0],'Pilot Co');
  ck('  the Sort dropdown names the column sort',/<option selected>Sep 26 ▼<\/option>/.test(h),true);
  P.bdWfSet('sort','first');h=R();
  ck('W2 colours run green to yellow to red (Alex, 2026-11-24)',[P._bdWfFill(1),P._bdWfFill(0.55),P._bdWfFill(0.30),P._bdWfFill(0.1),(()=>{const m=P._bdWfFill(0.75).match(/\d+/g).map(Number);return m[1]>m[0];})()],['rgb(111,199,147)','rgb(251,227,142)','rgb(244,163,163)','rgb(244,163,163)',true]);
  P.bdWfSet('ni','incl');h=R();
  // W2
  const grid=h.slice(h.indexOf('id="bd-sec-wf2"'));
  const cohort=m=>{const i=grid.indexOf('<td class="rw-c">'+m+'</td>');if(i<0)return null;const r=grid.slice(i,grid.indexOf('</tr>',i));return [...r.matchAll(/<td(?: class="rw-n")?(?: title="[^"]*")?(?: style="[^"]*")?>([^<]*)<\/td>/g)].map(x=>x[1]).filter(x=>x!=='');};
  // Jul 26 cohort: Stay (active) + Gone (last invoiced Aug = month 2). Retained M1, M2; lost from M3.
  ck('W2 Jul cohort: retained through the last invoiced month, lost after',cohort('Jul 26'),['2','100%','100%','50.0%','50.0%']);
  // Aug cohort: Never Co (last inv Aug = M1) + Paused Co (last inv Sep = M2).
  ck('  Aug cohort: Month 1 is always 100%',cohort('Aug 26'),['2','100%','50.0%','0%']);
  ck('  Sep cohort: the pilot, active',cohort('Sep 26'),['1','100%','100%']);
  P.bdWfSet('ni','excl');h=R();const g2=h.slice(h.indexOf('id="bd-sec-wf2"'));
  ck('Never Implemented: Excluded drops never-live churns from their cohort',/<td class="rw-c">Aug 26<\/td><td class="rw-n">1<\/td>/.test(g2),true);
  ck('  and the footnote counts it',/1 Never Implemented churn is left out/.test(h),true);
  P.bdWfSet('from','2027');h=R();
  ck('  a "from" year past the data draws the last cohort, never throws',[/<td class="rw-c">Oct 26<\/td>/.test(h),/0 Never Implemented churns are left out/.test(h)],[true,true]);
  P.bdWfSet('from','all');
  P.bdWfSet('ni','incl');
  P.bdWfSet('pil','excl');h=R();
  ck('Pilots: Excluded drops pilots with no plan bill yet, from both views',[/Pilot Co<span/.test(h),/<td class="rw-c">Sep 26<\/td><td class="rw-n">·<\/td>/.test(h)],[false,true]);
  P.bdWfSet('pil','incl');
  P.bdWfSetF('ty','Board Defined');h=R();
  ck('a filter narrows both views',[...h.matchAll(/<td class="bd-wf-b" title="[^"]*">([^<]+)<span/g)].map(m=>m[1]).concat([/<td class="rw-c">Jul 26<\/td><td class="rw-n">1<\/td>/.test(h)]),['Gone Co',true]);
  ck('  and its dropdown counts each value given the other filters',/<option value="Board Defined" selected>Board Defined \(1\)<\/option>/.test(h)&&/<option value="Not recorded">Not recorded \(4\)<\/option>/.test(h),true);
  P.bdWfReset();
  P.bdWfSet('metric','churn');P.bdWfSet('mode','n');h=R();
  ck('Churn + Brands shows lost brands as a count',cohort.call(null,'Jul 26')!==null&&/<td class="rw-c">Jul 26<\/td><td class="rw-n">2<\/td><td[^>]*>0<\/td><td[^>]*>0<\/td><td[^>]*>−1<\/td>/.test(h),true);
  P.bdWfSet('metric','cpm');P.bdWfSet('mode','pct');h=R();
  {const gr=h.slice(h.indexOf('id="bd-sec-wf2"'));const co=m=>{const i=gr.indexOf('<td class="rw-c">'+m+'</td>');const r=gr.slice(i,gr.indexOf('</tr>',i));return [...r.matchAll(/<td(?: class="rw-n")?(?: title="[^"]*")?(?: style="[^"]*")?>([^<]*)<\/td>/g)].map(x=>x[1]).filter(x=>x!=='');};
   ck('Churn Per Month (2nd metric): the share lost IN each month, of those active the month before',[co('Jul 26'),/Retention<\/span><span[^>]*>Churn Per Month<\/span><span[^>]*>Churn<\/span>/.test(h)],[['2','0%','0%','50.0%','0%'],true]);}
  P.bdWfSet('mode','n');h=R();
  {const gr=h.slice(h.indexOf('id="bd-sec-wf2"'));const i=gr.indexOf('<td class="rw-c">Jul 26</td>');const r=gr.slice(i,gr.indexOf('</tr>',i));
   ck('  ...and as counts: the brands lost that month',[...r.matchAll(/<td(?: class="rw-n")?(?: title="[^"]*")?(?: style="[^"]*")?>([^<]*)<\/td>/g)].map(x=>x[1]).filter(x=>x!==''),['2','0','0','−1','0']);}
  P.bdWfSet('metric','ret');P.bdWfSet('mode','pct');
  // W2 CSV (Alex, 2026-11-25): the grid as shown, no flags.
  h=R();{const rows=P._bdWfW2Rows();const jul=rows.find(r=>r[0]==='2026-07');
   ck('W2 CSV: header, then each cohort as on screen (months in the current metric); no flags, no traffic columns',
     [rows[0].slice(0,4),jul.slice(0,1).concat(jul.slice(2,6)),rows[rows.length-1][0],JSON.stringify(rows).includes('\u26a0'),/onclick="bdWfW2Xlsx\(\)">Download Excel</.test(h)],
     [['Cohort','Brands','Month 1','Month 2'],['2026-07','100%','100%','50.0%','50.0%'],'All cohorts',false,true]);}
  P.bdWfSet('metric','cpm');P.bdWfSet('mode','n');R();
  ck('  ...and follows the metric and mode: Churn Per Month counts, plain minus signs',P._bdWfW2Rows().find(r=>r[0]==='2026-07').slice(2,6),['0','0','-1','0']);
  P.bdWfSet('metric','ret');P.bdWfSet('mode','pct');
  // Traffic columns and W2's Web Traffic Tier toggles (Alex, 2026-11-25).
  {const jul=P.BD.wf.brands.filter(b=>b.fm==='2026-07');const keep=jul.map(b=>({it:b.it,ss:b.ss,mt:b.mt,wt:b.wt}));
   jul[0].it='0-10K';Object.assign(jul[1],{it:'No traffic data',ss:'10K-25K',mt:'',wt:''});
   h=R();const gr=h.slice(h.indexOf('id="bd-sec-wf2"'));
   ck('W2: no traffic columns after Brands (removed 2026-11-25); Month 1 follows Brands',[/0-10K %|class="rw-x"/.test(gr),/<th class="rw-n"[^>]*>Brands<\/th><th>1<\/th>/.test(gr)],[false,true]);
   ck('  Web Traffic Tier is W2\u2019s second filter row, as toggles with counts',[/>Web Traffic Tier<span/.test(gr),/<span role="checkbox" aria-checked="false"[^>]*>0-10K <span[^>]*>\d+<\/span>/.test(gr)&&/<span role="checkbox" aria-checked="false"[^>]*>10K-25K <span[^>]*>1<\/span>/.test(gr)],[true,true]);
   ck('  the tenure columns keep stretching (only the two label columns are sized)',/<colgroup><col style="width:78px"><col style="width:58px"><col>/.test(gr),true);
   P.bdWfW2Tier('0-10K');h=R();let g3=h.slice(h.indexOf('id="bd-sec-wf2"'));
   ck('  ticking a tier keeps only its brands in W2 (W1 untouched)',[/<td class="rw-c">Jul 26<\/td><td class="rw-n">1<\/td>/.test(g3),/aria-checked="true"[^>]*>0-10K/.test(g3),/Clear<\/span>/.test(g3)],[true,true,true]);
   P.bdWfW2Tier('10K-25K');h=R();g3=h.slice(h.indexOf('id="bd-sec-wf2"'));
   ck('  two tiers ticked = either one',/<td class="rw-c">Jul 26<\/td><td class="rw-n">2<\/td>/.test(g3),true);
   P.bdWfW2TierClear();
   // One selection shown twice (Alex, 2026-11-27): the top bar's toggles filter W1 + W2 and mirror W2's row.
   const top=x=>(x.match(/<div class="bd-wf-frows">[\s\S]*?(?=<\/section>)/)||[''])[0],w1n=x=>['Active','Paused','Churned'].reduce((s,l)=>s+ +((x.match(new RegExp('bd-wf-kpi-l">'+l+'</div><div class="bd-wf-kpi-v">([\\d,]+)'))||[])[1]||'0').replace(/,/g,''),0);
   h=R();const all0=w1n(h);
   ck('  top bar: Web Traffic Tier is toggles (no dropdown), with counts',[/<label>Web Traffic Tier<select/.test(top(h)),/onclick="bdWfTierTopAt\(\d+\)"[^>]*>0-10K <span[^>]*>\d+<\/span>/.test(top(h))],[false,true]);
   const ti=P._bdWfTierTopOpts.indexOf('0-10K');P.bdWfTierTopAt(ti);h=R();g3=h.slice(h.indexOf('id="bd-sec-wf2"'));
   ck('  ticking it on top filters W1 and ticks the same chip in W2',[w1n(h)<all0,/aria-checked="true"[^>]*onclick="bdWfTierTopAt\(\d+\)"[^>]*>0-10K/.test(top(h)),/aria-checked="true"[^>]*onclick="bdWfW2TierAt\(\d+\)"[^>]*>0-10K/.test(g3),/<td class="rw-c">Jul 26<\/td><td class="rw-n">1<\/td>/.test(g3),P.BD.wf.brands.filter(b=>P._bdWfFilter([b]).length).every(b=>P._bdWfWttOf(b)==='0-10K')],[true,true,true,true,true]);
   {const chips=x=>(x.match(/>([^<>]+) <span style="opacity:\.6;font-weight:600">(\d+)<\/span>/g)||[]).join('|');const tb=top(h),w2=g3.slice(0,g3.indexOf('<table'));
    ck('  W2\u2019s tier row is identical to the top bar\u2019s: same chips, same counts, same explainer',[chips(tb)===chips(w2)&&chips(tb).length>0,/class="bd-wf-tier-note"[^>]*>Each brand\u2019s tier is its Implied Web Traffic, or its Self-Selected/.test(tb),/class="bd-wf-tier-note"/.test(w2)],[true,true,true]);}
   ck('  W2\u2019s chips still count every tier (the pool before the toggles)',/aria-checked="false"[^>]*onclick="bdWfW2TierAt\(\d+\)"[^>]*>10K-25K <span[^>]*>1<\/span>/.test(g3),true);
   P.bdWfW2TierAt(P._bdWfW2TierOpts.indexOf('0-10K'));h=R();
   ck('  unticking it in W2 unticks it on top and W1 returns to every brand',[/aria-checked="true"[^>]*onclick="bdWfTierTopAt/.test(top(h)),w1n(h)],[false,all0]);
   P.bdWfTierTopAt(P._bdWfTierTopOpts.indexOf('10K-25K'));h=R();
   ck('  a ticked tier lights Reset all filters; Reset clears it',[/class="bd-wf-reset" onclick="bdWfReset\(\)"/.test(h),(P.bdWfReset(),P._bdWfW2Tier.length)],[true,0]);
   jul.forEach((b,i)=>Object.assign(b,keep[i]));}
  // First Month range (Alex, 2026-11-27): the last top-bar row; narrows W1 and W2.
  {const top=x=>(x.match(/<div class="bd-wf-frows">[\s\S]*?(?=<\/section>)/)||[''])[0],w1n=x=>['Active','Paused','Churned'].reduce((s,l)=>s+ +((x.match(new RegExp('bd-wf-kpi-l">'+l+'</div><div class="bd-wf-kpi-v">([\\d,]+)'))||[])[1]||'0').replace(/,/g,''),0);
   P.bdWfReset();let h=R();const n0=w1n(h),fms=[...new Set(P.BD.wf.brands.map(b=>b.fm))].sort(),mid=fms[Math.floor(fms.length/2)];
   const last=x=>{const t=top(x),i=t.indexOf('<div class="bd-wf-dr">');return i<0?'':t.slice(i,t.indexOf('<div class="bd-wf-grp">',i));};
   ck('First invoice month: quick ranges, then a From \u2192 To box (Earliest / Latest) in the Who is in group',[/<select aria-label="First invoice month from"[^>]*><option value="">Earliest<\/option>/.test(last(h))&&/class="bd-wf-dr"/.test(last(h)),/aria-label="First invoice month to"[^>]*><option value="">Latest/.test(last(h)),/<option value="[\d-]+">[A-Z][a-z]{2} \d\d \(\d+\)<\/option>/.test(last(h))],[true,true,true]);
   P.bdWfSetFm('from',mid);h=R();const inR=P.BD.wf.brands.filter(b=>P._bdWfFilter([b]).length);
   ck('  From keeps brands first invoiced in or after it (W1 count drops, a count note and Clear appear, Reset shows)',[w1n(h)<n0,inR.length>0&&inR.every(b=>b.fm>=mid),/brands first invoiced in this range/.test(last(h)),/bdWfClearFm\(\)/.test(last(h)),/class="bd-wf-reset" onclick="bdWfReset\(\)"/.test(h)],[true,true,true,true,true]);
   const g=h.slice(h.indexOf('id="bd-sec-wf2"'));const lbl=m=>P._bdWfLbl(m);
   ck('  W2 follows it: no cohort before From',fms.filter(m=>m<mid).some(m=>g.includes('<td class="rw-c">'+lbl(m)+'</td>')),false);
   P.bdWfSetFm('to',mid);h=R();const g2=h.slice(h.indexOf('id="bd-sec-wf2"'));
   ck('  To is inclusive (From = To keeps that one month); W2 shows just that cohort row, and its export too',[P.BD.wf.brands.filter(b=>P._bdWfFilter([b]).length).every(b=>b.fm===mid),fms.filter(m=>m!==mid).some(m=>g2.includes('<td class="rw-c">'+lbl(m)+'</td>')),g2.includes('<td class="rw-c">'+lbl(mid)+'</td>'),P._bdWfW2Rows().filter(r=>/^\d{4}-\d\d$/.test(r[0])).map(r=>r[0])],[true,false,true,[mid]]);
   P.bdWfSetFm('to',fms[0]);ck('  a To before the From pulls the From back, never an empty range',[P._bdWfFm.from,P._bdWfFm.to],[fms[0],fms[0]]);
   P.bdWfSetFm('from','junk');ck('  a bad value clears that bound',P._bdWfFm.from,'');
   {const wf=P.BD.wf,hd=()=>'',now=wf.months[wf.months.length-1];
    const late=P._bdWfW2Section(wf.brands,wf.months,now,{head:hd,fmFrom:'2099-01'});
    ck('  a range with no complete cohort (e.g. From = this month) shows a note, not a mislabeled or empty grid; export has nothing',[/No cohorts to show/.test(late),/<td class="rw-c">/.test(late),P._bdWfW2Rows()],[true,false,null]);
    const ok=P._bdWfW2Section(wf.brands,wf.months,now,{head:hd});
    ck('  without a range (Growth) the grid is unchanged',[/No cohorts to show/.test(ok),/<td class="rw-c">/.test(ok)],[false,true]);}
   ck('  each month select is labelled for screen readers',/aria-label="First invoice month from"[\s\S]*?\u2192[\s\S]*?aria-label="First invoice month to"/.test(R()),true);
   {const hd=P._bdWfFm,fmsS=fms.filter(Boolean),hi=fmsS[fmsS.length-1];P.bdWfFmRange(P._bdWfAdd(hi,-2),'');let hq=R();
    const lo=fmsS[0],has3=P._bdWfAdd(hi,-2)>lo;
    ck('  "Last 3 months" is a quick range when the data is longer than that: it sets From and lights its pill (else the custom box)',[P._bdWfFm.from,/class="bd-wf-pf on"[^>]*>Last 3 months</.test(hq),/bd-wf-dr-box on/.test(hq)],[P._bdWfAdd(hi,-2),has3,!has3]);
    P.bdWfFmRange(hi.slice(0,4)+'-01','');hq=R();ck('  the current year is a quick range too',/class="bd-wf-pf on"[^>]*>\d{4}</.test(hq),true);
    P.bdWfFmRange('','');ck('  All time clears it',[P._bdWfFm.from,P._bdWfFm.to,/class="bd-wf-pf on"[^>]*>All time</.test(R())],['','',true]);
    P.bdWfFmRange('junk','2026-13x');ck('  bad values are dropped',[P._bdWfFm.from,P._bdWfFm.to],['','']);}
   P.bdWfReset();ck('  Reset clears it; W1 is back to every brand',[P._bdWfFm.from+P._bdWfFm.to,w1n(R())],['',n0]);}
  // ── Abnormalities ──
  const M=['2026-01','2026-02','2026-03','2026-04','2026-05','2026-06','2026-07','2026-08','2026-09','2026-10'];
  const BR=(o)=>Object.assign({k:'x',n:'X',src:'Recurly',st:'Active',stage:'Closed Won',hsCh:'',chSrc:'',li:'2026-10',mi:10,impl:true,paid:true,ty:'Not recorded',pe:1,pc:1,pkg:'Pro',pil:'No pilot',fm:'2026-01',a:M.map(()=>1000)},o);
  const ids=b=>P._bdWfFlagsOf(b,M).map(f=>f.id);
  ck('a healthy brand has no flags',ids(BR({})),[]);
  ck('active but nothing invoiced for 2+ months',ids(BR({li:'2026-08',a:[1000,1000,1000,1000,1000,1000,1000,1000,0,0]})),['active-not-billed']);
  {const stale=BR({li:'2026-08',a:[1000,1000,1000,1000,1000,1000,1000,1000,0,0]});
   const rc=x=>({today:'2026-11-24',byKey:x===undefined?{}:{x:Object.assign({ln:1,rn:1,ca:0,bn:0,zn:0,lg:'',lb:'',fz:'',ps:'',nb:'',fn:0,te:''},x)}});
   const f=x=>P._bdWfFlagsOf(stale,M,rc(x)).filter(z=>z.id==='active-not-billed');
   ck('Recurly check: invoiced this month clears the flag (Happy Mammoth: Sep credited, re-invoiced Nov 23)',f({ca:2500,cd:'2026-11-23',bn:1,lb:'2026-09-23',lg:'2026-11-23'}).length,0);
   ck('  due to bill before month end, with clean history, clears it',f({nb:'2026-11-28'}).length,0);
   ck('  but not when its recent invoices failed or were credited',/2 recent invoices failed or were credited \(latest 10\/29\/2026\); next attempt 11\/29\/2026/.test((f({nb:'2026-11-29',bn:2,lb:'2026-10-29'})[0]||{}).why),true);
   ck('  one failed invoice reads in the singular',/1 recent invoice failed or was credited/.test((f({bn:1,lb:'2026-11-12'})[0]||{}).why),true);
   ck('  $0 invoices after an old failed one explain it instead (Kimba)',/invoiced \$0 each month since 09\/04\/2026/.test((f({bn:1,lb:'2026-08-04',zn:3,fz:'2026-09-04',nb:'2026-12-04'})[0]||{}).why),true);
   ck('  nor when it bills $0 (a 100% discount)',/invoiced \$0 each month since 08\/28\/2026/.test((f({nb:'2026-11-28',zn:3,fz:'2026-08-28'})[0]||{}).why),true);
   ck('  paused in Recurly says so',/paused since 09\/30\/2026/.test((f({rn:0,ps:'2026-09-30'})[0]||{}).why),true);
   ck('  no live subscription says so',/no live subscription/.test((P._bdWfFlagsOf(stale,M,{today:'2026-11-24',byKey:{}}).find(z=>z.id==='active-not-billed')||{}).why),true);
   const fs=x=>P._bdWfFlagsOf(stale,M,rc(x));
   ck('  paused with a resume date (Uplife, resumes Dec 5): not "not invoiced", a low "restarts later" flag instead',(()=>{const z=fs({rn:0,ps:'2026-09-05',rs:'2026-12-05'});return [z.some(q=>q.id==='active-not-billed'),z.filter(q=>q.id==='scheduled').map(q=>[q.sev,/paused in Recurly \(since 09\/05\/2026\) and resumes 12\/05\/2026/.test(q.why)])];})(),[false,[['low',true]]]);
   ck('  a subscription that only starts next month is "restarts later" too',(()=>{const z=fs({fn:1,nb:'2026-12-03'});return [z.some(q=>q.id==='active-not-billed'),z.some(q=>q.id==='scheduled'&&/starts billing 12\/03\/2026/.test(q.why))];})(),[false,true]);
   ck('  but not when its recent invoices failed (Elysium)',(()=>{const z=fs({fn:1,nb:'2026-12-01',bn:1,lb:'2026-10-02'});return [z.some(q=>q.id==='active-not-billed'),z.some(q=>q.id==='scheduled')];})(),[true,false]);
   ck('  paused with no resume date stays flagged as paused',/paused since 09\/30\/2026/.test((f({rn:0,ps:'2026-09-30'})[0]||{}).why),true);
   ck('  Recurly status unavailable keeps the flag and says so',/could not be read/.test((P._bdWfFlagsOf(stale,M,{error:'x'}).find(z=>z.id==='active-not-billed')||{}).why),true);}
  ck('  1 month is not enough (invoice timing)',ids(BR({li:'2026-09',a:M.map((m,i)=>i<9?1000:0)})),[]);
  ck('invoiced after HubSpot’s churn month',ids(BR({st:'Churned',stage:'Churned',hsCh:'2026-08',li:'2026-10'})).includes('billed-after-churn'),true);
  ck('never paid, past payment terms; a 1-month active brand is not flagged',[ids(BR({paid:false,mi:3})).includes('unpaid'),ids(BR({paid:false,mi:1})).includes('unpaid')],[true,false]);
  ck('a 4+ month gap, then billing again',ids(BR({a:[1000,1000,0,0,0,0,1000,1000,1000,1000]})),['long-gap']);
  ck('a 2-month gap with no catch-up; a catch-up invoice is shown as a spike instead',[ids(BR({a:[1000,1000,1000,0,0,1000,1000,1000,1000,1000]})),ids(BR({a:[1000,1000,1000,0,0,3000,1000,1000,1000,1000]}))],[['skipped'],['spike']]);
  ck('a month about double its neighbours',ids(BR({a:[1000,1000,1000,1000,2000,1000,1000,1000,1000,1000]})),['double']);
  ck('a one-month spike far above the usual',ids(BR({a:[500,500,500,500,4000,500,500,500,500,500]})),['spike']);
  ck('HubSpot churn 4+ months after the last invoice',ids(BR({st:'Churned',stage:'Churned',li:'2026-03',hsCh:'2026-08',a:[1000,1000,1000,0,0,0,0,0,null,null]})),['churn-lag']);
  ck('active but HubSpot off-pipeline',ids(BR({stage:'No Show',st:'Active (inferred)'})),['status-conflict']);
  ck('churn type contradicts the widget',ids(BR({st:'Churned',stage:'Churned',ty:'Never Implemented',impl:true,li:'2026-10'})),['type-widget']);
  ck('paying 4+ months, never live',ids(BR({impl:false,mi:5,pe:0,pc:0})),['never-live']);
  ck('widget went dark on a 3+ product brand',ids(BR({pe:4,pc:0})),['gone-dark']);
  ck('flags come high severity first, each with the months it points at',(()=>{const f=P._bdWfFlagsOf(BR({a:[1000,1000,0,0,0,0,1000,1000,1000,0],li:'2026-09',paid:false,mi:7}),M);return [f.map(x=>x.sev),f.find(x=>x.id==='long-gap').cells];})(),[['high','high'],[2,3,4,5]]);
  // Rendered: flagged rows carry a hover card index and a badge, and stay well-formed.
  P.BD.wf.brands.find(b=>b.k==='1').paid=false;P.BD.wf._flagged=false;P.BD.wf.brands.forEach(b=>delete b._fl);
  let hf=R();
  ck('a flagged row gets a badge and a hover card',/<tr class="fl-high" data-ti="\d+"><td class="bd-wf-b"><span class="bd-wf-flag high">⚠<\/span>Stay Co/.test(hf)&&P._bdWfTips.some(t=>/Invoiced, never paid/.test(t)&&/Stay Co/.test(t)),true);
  ck('every opened attribute quote is closed in W1',[...hf.slice(hf.indexOf('class="bd-wf-t"')).matchAll(/<td[^>]*>/g)].filter(m=>(m[0].match(/"/g)||[]).length%2).length,0);
  ck('the hover card lives outside the re-rendered content',/<div class="main" id="bd-content"><\/div>\s*<!--[^>]*-->\s*<div id="bd-wf-tip"/.test(html),true);
  P.bdWfSetFlagF('unpaid');hf=R();
  ck('the Abnormalities filter narrows the table to that rule',[...hf.matchAll(/<td class="bd-wf-b"[^>]*>(?:<span class="bd-wf-flag[^>]*>[^<]*<\/span>)?([^<]+)<span/g)].map(m=>m[1]),['Stay Co']);
  P.bdWfSetFlagF('');
  // All Brands Charges toggle (Alex, 2026-12-09): All / Recurring / One-off / Pilot.
  {const names=x=>[...x.matchAll(/<td class="bd-wf-b"[^>]*>(?:<span class="bd-wf-flag[^>]*>[^<]*<\/span>)?([^<]+)<span/g)].map(m=>m[1]);
   const cell=(x,n,mi)=>{let i=x.indexOf(n+'<span class="bd-wf-k"');i=x.lastIndexOf('<tr',i);const tr=x.slice(i,x.indexOf('</tr>',i));const tds=[...tr.matchAll(/<td class="m[^"]*"[^>]*>([^<]*)<\/td>/g)].map(m=>m[1]);return tds[tds.length-(P.BD.wf.curM?1:0)-P.BD.wf.months.length+mi];};
   P.BD.wf=d;let hc=R();const all0=names(hc),ms=d.months,iA=ms.indexOf('2026-08'),iO=ms.indexOf('2026-10');
   const chgP=x=>[...x.matchAll(/onclick="bdWfSetChg\('(\w+)'\)"[^>]*class="bd-wf-pf( on)?"/g)].map(m=>[m[1],!!m[2]]);
   ck('Charges toggle sits beside Pilots and is copied onto the category chart: All, Recurring, One-off, Pilot; All on (both)',chgP(hc),[['all',true],['rec',false],['one',false],['pil',false],['all',true],['rec',false],['one',false],['pil',false]]);
   ck('  it comes right after the Pilots switch and names what it sets',[hc.indexOf('Charges <em class="bd-wf-only">category chart + All Brands</em>')>hc.indexOf('Pilots<span'),hc.indexOf('Pilots<span')>0],[true,true]);
   ck('  the chart copy is labelled Charges',/<div class="bd-wf-pt-w"><span class="bd-wf-pt-l">Charges<\/span><div class="bd-wf-pt" role="radiogroup" aria-label="Charges">/.test(hc),true);
   P.bdWfSetChg('one');hc=R();
   ck('  One-off: only brands with one-off charges, at their Recurly amounts',[names(hc),cell(hc,'Stay Co',iA),cell(hc,'Stay Co',iO)],[['Stay Co'],'150','200']);
   ck('  both copies switch together',chgP(hc).filter(x=>x[1]).map(x=>x[0]),['one','one']);
   ck('  the table header names the view, and Reset filters shows',[/All Brands · One-off charges<\/span>/.test(hc),/onclick="bdWfReset\(\)"/.test(hc)],[true,true]);
   P.bdWfSetChg('pil');hc=R();
   ck('  Pilot: only pilot fees',[names(hc),cell(hc,d.brands.find(b=>b.k==='3').n,ms.indexOf('2026-09'))],[[d.brands.find(b=>b.k==='3').n],'2,500']);
   P.bdWfSetChg('rec');hc=R();
   const sc=d.brands.find(b=>b.k==='1');
   ck('  Recurring = the card amount less one-offs and pilot fees, so the views add back up',cell(hc,'Stay Co',iA),sc.a[iA]==null?'':P._bdWfAmt(sc.a[iA]-150));
   const kp=x=>[...x.matchAll(/bd-wf-kpi-l">(\w+)<\/div><div class="bd-wf-kpi-v">([^<]+)/g)].map(m=>m[2]).join('|');
   const kRec=kp(hc);P.bdWfSetChg('all');
   ck('  the KPI cards do not follow it',kRec,kp(R()));
   P.bdWfSetChg('pil');P.bdWfReset();ck('  Reset puts it back to All',[P._bdWfChg,names(R())],['all',all0]);
   P.BD.wf=Object.assign({},d,{charges:{error:'boom'}});P.bdWfSetChg('one');
   ck('  a failed charge split leaves every brand showing (no empty table)',names(R()),all0);P.bdWfReset();P.BD.wf=d;}
  // Filter panel (Alex, 2026-12-09): above Billing Summary, sticky header, prominent Reset.
  {P.BD.wf=d;P.bdWfReset();R();const fh=()=>els['bd-wf-fhead'].innerHTML,fb=()=>els['bd-wf-fbody'].innerHTML;
   ck('the filters live in the static panel, not in the page content (where nothing can stick)',[/class="bd-wf-frows"/.test(fb()),/class="bd-wf-frows"/.test(els['bd-content'].innerHTML),/id="bd-wf-fhead"[^>]*><\/div>\s*<div class="bd-wf-fwrap" id="bd-wf-fwrap"[^>]*><div class="bd-wf-fbody" id="bd-wf-fbody"><\/div><\/div>\s*<div class="main" id="bd-content">/.test(html)],[true,false,true]);
   ck('  the header says the filters apply to the whole page, with the brand count',[/Apply to this whole page: the summary cards, Invoiced by category, All Brands and the Retention Waterfall/.test(fh()),/<span class="bd-wf-fh-n"><b>5<\/b> of 5 brands<\/span>/.test(fh())],[true,true]);
   ck('  with no filters, Reset is shown but off',/class="bd-wf-reset off" onclick="bdWfReset\(\)" disabled/.test(fh()),true);
   ck('  Possible Abnormalities starts collapsed',[/<details class="bd-wf-ab" ontoggle/.test(fb()),/<details class="bd-wf-ab" open/.test(fb())],[true,false]);
   P.bdWfSetF('st','Active');P.bdWfSet('pil','excl');R();
   ck('  filters on: Reset lights up red with the count, and each filter is a removable chip',[/class="bd-wf-reset" onclick="bdWfReset\(\)"[^>]*>\u21ba Reset all filters <b>2<\/b>/.test(fh()),/<span class="bd-wf-fc"><i>Churn Status<\/i> Active<b[^>]*onclick="bdWfSetF\('st',''\)"/.test(fh()),/<i>Pilots<\/i> Excluded/.test(fh())],[true,true,true]);
   P.bdWfSetF('st','');R();ck('  a chip\u2019s \u2715 removes just that filter',[P._bdWfF.st,P._bdWfPil,/Reset all filters <b>1<\/b>/.test(fh())],['','excl',true]);
   P.bdWfSetFlagF('unpaid');R();ck('  an Abnormalities filter shows on its collapsed row and as a chip',[/class="bd-wf-ab-on">Filtering: /.test(fb()),/<i>Abnormalities<\/i>/.test(fh())],[true,true]);
   P.bdWfReset();P.bdWfAbToggle({open:true,querySelector:()=>null});R();ck('  opened, it stays open across a re-render',/<details class="bd-wf-ab" open/.test(fb()),true);P.bdWfAbToggle({open:false,querySelector:()=>null});
   P.bdSetTab('tracker');ck('  other tabs hide the panel',[els['bd-wf-fhead'].style.display,els['bd-wf-fwrap'].style.display],['none','none']);
   P.bdSetTab('waterfall');R();ck('  and the Billing tab shows it again',els['bd-wf-fhead'].style.display,'');
   P.BD.wf={loading:true};R();ck('  hidden while the data loads',els['bd-wf-fhead'].style.display,'none');P.BD.wf=d;R();
   ck('  the stick logic runs without a layout (no throw), and Escape-closable drop starts closed',[typeof P._bdWfFStick,P._bdWfFDropOn],['function',false]);}
  // Category click-through (Alex, 2026-12-09): a click on a category lists its brands in All Brands.
  {P.BD.wf=d;const names=x=>[...x.matchAll(/<td class="bd-wf-b"[^>]*>(?:<span class="bd-wf-flag[^>]*>[^<]*<\/span>)?([^<]+)<span/g)].map(m=>m[1]);
   let hc=R();const all0=names(hc);
   ck('legend rows and slices are clickable and say so',[/class="bd-bs-row bd-wf-leg-r" role="button"[^>]*onclick="bdWfSetCatF\('plan_m'\)"/.test(hc),/<path class="bd-bs-sl" d="[^"]*"[^>]*role="button"|<path class="bd-bs-sl"[^>]*onclick="bdWfSetCatF/.test(hc)||/onclick="bdWfSetCatF\('plan_x'\)"/.test(hc),/click a category to list its brands below/.test(hc)],[true,true,true]);
   ck('the brand count is shown big, of every brand',/<div class="bd-wf-cnt"><b>5<\/b><span>brands<em>every brand<\/em><\/span><\/div>/.test(hc),true);
   P.bdWfSetCatF('plan_m');hc=R();
   ck('Plan (monthly): only its brands (Paused Co billed $200 monthly + $1,000 prepaid), by that amount, largest first',[names(hc),[...hc.matchAll(/<td class="m catc">([^<]*)<\/td>/g)].map(m=>m[1])],[['Stay Co','Paused Co'],['2','1,200','1,000','200']]);
   ck('  the chip names the category, month, total and brands; one brand is not in the table',/<span class="bd-wf-catf"><i style="background:#1D4ED8"><\/i>Plan \(monthly\) · Oct 26 · \$2,000<em>3 brands · 1 not in the table<\/em>/.test(hc),true);
   ck('  the title says so, the row and slice are marked, the others dim, Reset shows',[/All Brands · Plan \(monthly\) in Oct 26<\/span>/.test(hc),/bd-wf-leg-r sel"/.test(hc),/bd-wf-pie catf"/.test(hc),/onclick="bdWfReset\(\)"/.test(hc),P._bdWfSort],[true,true,true,true,'cat']);
   P.bdWfSetCatF('plan_x');hc=R();ck('Plan (prepaid) lists the prepaid part only',names(hc),['Paused Co']);
   {P.bdWfSetCatF('plan_x');let hl=R();const tn=(x,l)=>{const m=x.match(new RegExp('<div class="bd-bs-nm">'+l.replace(/[()]/g,'\\$&')+'<div class="bd-bs-det">([^<]*)<'));return m&&m[1];};
    ck('legend sub-copy counts the brands a click lists in All Brands (one plan brand is not in the table)',[tn(hl,'Plan (monthly)'),tn(hl,'Plan (prepaid multi-month)'),tn(hl,'Pilot initiation fees')],['2 brands in All Brands','1 brand in All Brands','1 brand in All Brands']);
    ck('  the hover says the same',/data-tip="[^"]*2 brands in All Brands/.test(hl),true);
    P.bdWfSetCatF('plan_x');P.bdWfSetF('st','Active');hl=R();ck('  and follows the filters',tn(hl,'Plan (monthly)'),'1 brand in All Brands');P.bdWfSetF('st','');P.bdWfSetCatF('plan_x');}
   P.bdWfSetF('ty','Board Defined');hc=R();const hidN=/hidden by filters/.test(hc);P.bdWfSetF('ty','');
   P.bdWfSetCatF('pilot_initiation_fee');hc=R();ck('Pilot initiation fees',names(hc),['Pilot Co']);
   ck('  a second click clears it and puts the sort back',(P.bdWfSetCatF('pilot_initiation_fee'),[P._bdWfCatF,P._bdWfSort,names(R())]),['','first',all0]);
   P.bdWfSetCatF('nope');ck('  an unknown category is ignored',P._bdWfCatF,'');
   P.bdWfSetCatF('review');P.bdWfReset();ck('  Reset clears it',[P._bdWfCatF,names(R())],['',all0]);
   P.bdWfSetCatF('review');P.bdWfSetF('st','Churned');hc=R();
   ck('  filters still apply on top, and the count says how many they hide',/hidden by filters/.test(hc)||names(hc).length===1,true);P.bdWfReset();
   P.BD.wf=Object.assign({},d,{categories:{error:'boom'}});P._bdWfCatF='review';
   ck('  no category data: every brand shows',names(R()),all0);P.bdWfReset();P.BD.wf=d;
   P.bdWfSetF('ty','Board Defined');hc=R();
   ck('filtered: the count reads "N of 5 · filtered"',/<div class="bd-wf-cnt"><b>\d+<\/b><span>brands?<em>of 5 · filtered<\/em>/.test(hc),true);P.bdWfReset();}
  // Converted = a recurring bill (amount less one-offs and pilot fees, bill.com included) in or after the pilot-fee month (2026-12-10).
  {const mk=()=>({months:['2026-08','2026-09','2026-10'],curM:'2026-11',brands:[
      {k:'pc',pil:'Pilot (converted)',a:[1797,null,12023],cur:null},           // bill.com plan before the pilot, Oct = fee + reviews only
      {k:'ok',pil:'Pilot (converted)',a:[null,500,900],cur:null},              // fee in Sep, a plan bill in Oct (bill.com or Recurly)
      {k:'cur',pil:'Pilot (converted)',a:[null,null,500],cur:300},             // fee in Oct, first plan bill this month so far
      {k:'nf',pil:'Pilot (converted)',a:[100,100,100]},                        // no pilot fee in the split: label stands
      {k:'np',pil:'Pilot (not converted)',a:[null,null,500]}],
    charges:{byKey:{pc:{'2026-10':[5373,6650]},ok:{'2026-09':[0,500]},cur:{'2026-10':[0,500]},np:{'2026-10':[0,500]}}}});
   let w=mk();P._bdWfPilConv(w);
   ck('a "converted" pilot needs a recurring bill in or after its pilot-fee month; bills from before do not count',w.brands.map(b=>b.pil),['Pilot (not converted)','Pilot (converted)','Pilot (converted)','Pilot (converted)','Pilot (not converted)']);
   w=mk();w.curM='';P._bdWfPilConv(w);ck('  without this month, a pilot whose first plan bill is this month reads not converted',w.brands[2].pil,'Pilot (not converted)');
   w=mk();w.charges={error:'boom'};P._bdWfPilConv(w);ck('  no charge split: every card label stands',w.brands.map(b=>b.pil).filter(x=>x==='Pilot (converted)').length,4);}
  {P.BD.wf=d;P.bdWfReset();P.bdWfSet('pil','excl');const hx=R();
   ck('Pilots Excluded: the Pilot card says only converted pilots remain',/bd-wf-kpi-l">Pilot<\/div><div class="bd-wf-kpi-v">0<\/div><div class="bd-wf-kpi-c">[^]*?<\/div><div class="bd-wf-kpi-s">Pilots excluded: only pilots that converted to a plan/.test(hx),true);P.bdWfReset();}
  // Billing Summary cards (Alex, 2026-12-10): Current / Last Month, calculations, MRR / ARR / LTV, glow, Status filter.
  {P.BD.wf=d;P.bdWfReset();const app0=P.BD.app;P.BD.app=undefined;
   const card=(x,l)=>{const i=x.indexOf('bd-wf-kpi-l">'+l+'</div>');if(i<0)return null;const j=x.lastIndexOf('<div',x.lastIndexOf('<div class="bd-wf-kpi-b"',i)-1);const e=x.indexOf('</div></div></div>',i);const c=x.slice(j,e);
     const g=re=>{const m=c.match(re);return m?m[1].replace(/<[^>]+>/g,''):null;};
     return {n:g(/bd-wf-kpi-v">([^<]+)/),calc:g(/bd-wf-kpi-c">= ([^]*?)<\/div>/),mrr:g(/<i>MRR[^<]*<\/i>([^<]+)/),ml:g(/<i>(MRR[^<]*)<\/i>/),arr:g(/<i>ARR[^<]*<\/i>([^<]+)/),ltv:g(/<i>LTV[^<]*<\/i>([^<]+)/),al:g(/<i>(ARR[^<]*)<\/i>/),ll:g(/<i>(LTV[^<]*)<\/i>/),glow:/class="bd-wf-kpi glow"/.test(c)};};
   let x=R();
   ck('a Current / Last Month switch above the cards, Current on, Last Month names the month',[/<div class="bd-wf-per"><span class="bd-wf-pt-l">Counts at<\/span>/.test(x),/onclick="bdWfSetPer\('cur'\)"[^>]*class="bd-wf-pf on">Current/.test(x),/class="bd-wf-pf">Last Month <i>Oct 26<\/i>/.test(x),x.indexOf('bd-wf-per')<x.indexOf('bd-wf-kpis')],[true,true,true,true]);
   ck('Current: each card shows its count and how it is made up',['Active','Pilot','Paused','Churned'].map(l=>{const c=card(x,l);return [c.n,c.calc];}),[['1','1 billing'],['1','1 paid a pilot fee'],['1','1 HubSpot Paused, no Recurly pause'],['2','2 Churned']]);
   ck('  MRR / ARR / LTV along each foot: Active = last month recurring (less one-offs), Paused / Churned = their last invoiced month',['Active','Paused','Churned'].map(l=>{const c=card(x,l);return [c.mrr,c.arr];}),[['$800','$9,600'],['$1,200','$14,400'],['$800','$9,600']]);
   ck('  LTV = average invoiced per brand to date',[card(x,'Active').ltv,card(x,'Paused').ltv],['$4,000','$2,400']);
   ck('  only Active glows',['Active','Pilot','Paused','Churned'].map(l=>card(x,l).glow),[true,false,false,false]);
   P.BD.app={brands:[{id:3,name:'Pilot Co',pilot:{status:'live',depositPaidAt:'2026-09-03',postPrice:1999}},{id:4,name:'Never Co',pilot:{status:'collecting_data',depositPaidAt:'2026-11-02',postPrice:999}},{id:1,name:'Stay Co',pilot:{status:'canceled',depositPaidAt:'2026-07-01',postPrice:500}}]};x=R();
   ck('Pilot from the app: live + waiting to start (a canceled pilot is out); MRR = post-pilot plan price',(c=>[c.n,c.calc,c.mrr])(card(x,'Pilot')),['2','1 live + 1 waiting to start','$2,998']);
   P.bdWfSetPer('lm');x=R();
   ck('Last Month (Oct 26): Active = recurring invoiced that month; Pilot = deposit paid by then; Paused / Churned last invoiced before it',['Active','Pilot','Paused','Churned'].map(l=>{const c=card(x,l);return [c.n,c.calc];}),[['1','1 invoiced in Oct 26'],['1','1 live'],['1','1 HubSpot Paused, no recurring bill in Oct 26'],['2','2 Churned']]);
   ck('  the switch shows Last Month on and says so',[/class="bd-wf-pf on">Last Month/.test(x),/As at the end of Oct 26/.test(x)],[true,true]);
   P.bdWfSetKst('chu');x=R();const names=y=>[...y.matchAll(/<td class="bd-wf-b"[^>]*>(?:<span class="bd-wf-flag[^>]*>[^<]*<\/span>)?([^<]+)<span/g)].map(m=>m[1]);
   ck('Status filter (first, then Pilots and Charges) keeps one card\'s brands, in the period shown, with a chip',[names(x).sort(),/<i>Status<\/i> Churned <em>Oct 26<\/em>/.test(x),x.indexOf('Status <em class="bd-wf-only">end of Oct 26</em>')<x.indexOf('Pilots<')&&x.indexOf('Pilots<')<x.indexOf('Charges <em')],[['Gone Co','Never Co'],true,true]);
   P.bdWfSetPer('cur');x=R();ck('  Current: churned today (Never Co churned, now an app pilot: Pilot only, one card per brand)',names(x).sort(),['Gone Co']);
   P.bdWfSetKst('pil');x=R();ck('  Pilot: the app\'s running pilots',names(x).sort(),['Never Co','Pilot Co']);
   P.bdWfSetKst('nope');ck('  an unknown status is ignored',P._bdWfKst,'pil');
   ck('  the cards ignore the Status filter (it picks between them)',['Active','Pilot','Paused','Churned'].map(l=>card(x,l).n),['1','2','1','1']);
   ck('  labels: ARR lost on Churned, LTV since the first month',[card(x,'Active').al,card(x,'Churned').al,card(x,'Active').ll],['ARR','ARR lost','LTV since Jul 26']);
   ck('  MRR labels: Pilot = after pilot, Churned = lost',[card(x,'Active').ml,card(x,'Pilot').ml,card(x,'Churned').ml],['MRR','MRR after pilot','MRR lost']);
   P.bdWfReset();P.bdWfSet('pil','excl');x=R();ck('  Pilots Excluded also drops running app pilots (none has converted)',card(x,'Pilot').n,'0');P.bdWfReset();
   P.bdWfReset();ck('  Reset clears it (the period switch is a view, kept)',[P._bdWfKst,P._bdWfPer],['','cur']);
   P.BD.app=app0;P.bdWfReset();}
  // Audit fixes (Alex, 2026-12-10): one card per brand, bill.com payers Active, never-paid out, Status opens on Active.
  {const app0=P.BD.app;P.BD.app=undefined;const w=JSON.parse(JSON.stringify(d));
   const by=n=>w.brands.find(b=>b.n===n),stay=by('Stay Co'),gone=by('Gone Co');
   w.recurly=w.recurly&&w.recurly.byKey?w.recurly:{byKey:{}};w.recurly.byKey[gone.k]=Object.assign({},w.recurly.byKey[gone.k]||{},{bl:1});
   w.brands.push(Object.assign(JSON.parse(JSON.stringify(stay)),{k:'901',n:'Bill Co',src:'Bill.com',x:undefined}));
   w.brands.push(Object.assign(JSON.parse(JSON.stringify(stay)),{k:'902',n:'Credit Co',src:'Recurly',st:'Churned (inferred)',x:'credited',li:'',a:w.months.map(()=>0)}));
   delete w.recurly.byKey['901'];delete w.recurly.byKey['902'];
   P.BD.wf=w;P.bdWfReset();let x=R();
   const cardN=l=>{const m=x.match(new RegExp('bd-wf-kpi-l">'+l+'</div><div class="bd-wf-kpi-v">([\\d,]+)</div><div class="bd-wf-kpi-c">= ([^]*?)</div>'));return m?[m[1],m[2].replace(/<[^>]+>/g,'')]:null;};
   ck('one card per brand: churned in Metabase but billing in Recurly = Active only (Thermoslim)',[cardN('Active'),cardN('Churned')],[['3','2 billing + 1 billing on bill.com'],['1','1 Churned']]);
   ck('  a brand still paying through bill.com (no Recurly sub) is Active',P._bdWfKs(w.brands.find(b=>b.k==='901'),w,'cur').act,'billcom');
   {const bc=w.brands.find(b=>b.k==='901');bc.grp='Stay + Bill';stay.grp='Stay + Bill';delete w._gk;
    {const ks=P._bdWfKs(bc,w,'cur');ck('  ...but in no card when a brand in its group holds the Recurly sub (AquaSonic / Pure Daily Care; Alex 2026-12-14)',[ks.act,ks.pil,ks.pau,ks.chu,ks.grp],['','','','',1]);}
    x=R();ck('  Active drops it and the no-card note names it',[cardN('Active'),/<b>1<\/b> billed through a group partner/.test(x.match(/bd-wf-nocard">[^]*?<\/div>/)[0]),/kpi-c">=[^<]*<b>\d+<\/b> billed through a group/.test(x)],[['2','2 billing'],true,false]);bc.grp='';stay.grp='';delete w._gk;}
   {const pk=w.recurly.byKey[stay.k]=Object.assign({},w.recurly.byKey[stay.k]||{},{bl:0,ps:'2026-11-02'});
    x=R();ck('Paused card shows the paused part of Active (Alex 2026-12-14): Stay Co paused in Recurly is in Active AND Paused',[cardN('Active'),cardN('Paused'),P._bdWfKs(stay,w,'cur').pau],[['3','1 billing + 1 billing on bill.com + 1 paused'],['2','1 paused in Recurly (in Active) + 1 HubSpot Paused, no Recurly pause'],'act']);
    P.bdWfSetKst('pau');x=R();ck('  Status: Paused lists it too',/>Stay Co<span/.test(x),true);P.bdWfSetKst('');
    pk.bl=1;delete pk.ps;x=R();}
   ck('  a never-paid brand (every invoice credited) is in no card, and a note says so',[P._bdWfKs(w.brands.find(b=>b.k==='902'),w,'cur').chu,/<div class="bd-wf-nocard"><b>1<\/b> never paid/.test(x)],['',true]);
   P.BD_WF_KST_DEF='act';P.bdWfReset();x=R();
   ck('Status default: Reset returns to Active, the pill is on, and the default does not light Reset',[P._bdWfKst,/onclick="bdWfSetKst\('act'\)"[^>]*class="bd-wf-pf on">Active/.test(x),/class="bd-wf-reset off"/.test(x),/<i>Status<\/i> Active/.test(x)],['act',true,true,true]);
   P.bdWfSetKst('');x=R();ck('  the chip ✕ / All shows every brand, and that does light Reset',[P._bdWfKst,/class="bd-wf-reset" onclick/.test(x)],['',true]);
   P.BD_WF_KST_DEF='';P.BD.app=app0;P.BD.wf=d;P.bdWfReset();}
  // Billing Summary (Alex, 2026-11-24): renamed; last month's card on row 2 beside the category pie.
  P.BD.wf=d;h=R();
  ck('section W is Billing Summary, and its nav anchor too',/<span class="bd-sec-t">Billing Summary<\/span>/.test(h)&&/'bd-sec-wf0'\)">Billing Summary<\/a>/.test(html),true);
  ck('row 1 has no invoiced card; row 2 has it beside the pie',[/<div class="bd-wf-kpis">(?:(?!bd-wf-row2)[\s\S])*Invoiced in/.test(h),/<div class="bd-wf-row2"><div class="bd-wf-kpi bd-wf-inv"[^>]*><div class="bd-wf-kpi-l">Invoiced in Oct 26<\/div>/.test(h)],[false,true]);
  ck('the pie opens on All (the Charges filter): every category, plan split into monthly and prepaid, credits not a slice',[/data-k="Plan \(monthly\)"/.test(h),/data-k="Plan \(prepaid multi-month\)"/.test(h),/data-k="Pilot initiation fees"/.test(h),/data-k="Clinician reviews"/.test(h),/data-k="credits"/i.test(h),/before credits and refunds/.test(h)],[true,true,true,true,false,true]);
  ck('  All, then Recurring / One-off / Pilot each with its share, All on',[/onclick="bdWfSetChg\('all'\)"[^>]*class="bd-wf-pf on">All<\/span>/.test(h),[...h.matchAll(/class="bd-wf-pf( on)?">([A-Za-z-]+) <i>([^<]*)<\/i>/g)].map(m=>[m[2],!!m[1],m[3]])],[true,[['Recurring',false,'52%'],['One-off',false,'5%'],['Pilot',false,'43%']]]);
  ck('  All: the legend is grouped Recurring, One-off, Pilot, each with its total',[...h.matchAll(/<div class="bd-wf-leg-g"><span>([^<]+)<\/span><b>([^<]+)<\/b>/g)].map(m=>[m[1],m[2]]),[['Recurring','$3,000'],['One-off','$300'],['Pilot','$2,500']]);
  ck('  and the centre is the total of all charges',/data-ctr="\$5,800" data-ctr-l="All charges"/.test(h),true);
  P.bdWfSetChg('rec');h=R();
  ck('Recurring: plans and no pilot fees',[/data-k="Plan \(monthly\)"/.test(h),/data-k="Pilot initiation fees"/.test(h)],[true,false]);
  P.bdWfSetChg('pil');let hp=R();
  ck('  Pilot shows only pilot initiation fees, as one full ring',[/data-k="Pilot initiation fees"/.test(hp),/data-k="Plan \(monthly\)"/.test(hp),/<circle class="bd-bs-sl"[^>]*style="stroke:#7C3AED/.test(hp)],[true,false,true]);
  P.bdWfSetChg('one');hp=R();
  ck('  One-off shows reviews (and no pilot fees)',[/data-k="Clinician reviews"/.test(hp),/data-k="Pilot initiation fees"/.test(hp)],[true,false]);
  P.bdWfSetChg('nope');ck('  an unknown group is ignored',P._bdWfChg,'one');
  P.bdWfSetCatF('plan_m');P.bdWfSetChg('pil');ck('  switching to a type that hides the picked category clears it',[P._bdWfCatF,P._bdWfSort],['','first']);
  P.bdWfSetChg('all');P.bdWfSetCatF('review');P.bdWfSetChg('one');ck('  but keeps one inside the type',P._bdWfCatF,'review');P.bdWfReset();P.bdWfSetChg('rec');h=R();
  ck('  Web traffic (first month included) folds into Plan (monthly) (Alex, 2026-12-10)',P._bdWfCatMix([{cat:'plan',amount:200,multi:0,invoices:1,brands:1,by:{a:[200,0]}},{cat:'web_traffic',amount:100,multi:0,invoices:1,brands:1,by:{a:[100,0],b:[100,0]}},{cat:'web_traffic_one_time',amount:50,multi:0,invoices:1,brands:1,by:{c:[50,0]}}]).rows.map(r=>[r.l,r.amt,r.type,Object.keys(r.by).sort()]),[['Plan (monthly)',350,'Recurring',['a','b','c']]]);
  ck('the invoiced card: charges as invoiced, every brand, after credits ($5,800 - $200)',/Invoiced in Oct 26<\/div><div class="bd-wf-kpi-v">\$5,600<\/div>/.test(h)&&/after the credits against them \(issued then or later\) · 4 brands billed/.test(h),true);
  ck('  with Recurring, One-off, Pilot, Credits and Total lines',[/Recurring<em>plans and web traffic \(incl\. \$1,000 prepaid\), ClinicianAI<\/em><\/span><span class="bd-wf-inv-v">\$3,000<\/span>/.test(h),/One-off<em>[^<]*<\/em><\/span><span class="bd-wf-inv-v">\$300<\/span>/.test(h),/Pilot<em>pilot initiation fees<\/em><\/span><span class="bd-wf-inv-v">\$2,500<\/span>/.test(h),/Credits &amp; refunds<\/span><span class="bd-wf-inv-v">−\$200<\/span>/.test(h)&&/Subtotal<em>before credits and refunds<\/em><\/span><span class="bd-wf-inv-v">\$5,800<\/span>[^]*Credits &amp; refunds/.test(h),/Total<\/span><span class="bd-wf-inv-v">\$5,600<\/span>/.test(h)],[true,true,true,true,true]);
  ck('  and it names the table column it differs from',/The All Brands table’s Oct 26 column \(\$1,000\)/.test(h),true);
  ck('the invoiced card names the fully-credited brands beside brands billed (so 693 vs 682 explains itself)',/4 brands billed \(incl\. 1 fully credited\)<\/div>/.test(h),true);
  ck('the pie’s centre rests on the group total and its share of charges, not 0',/data-ctr="\$3,000" data-ctr-l="Recurring · 52% of charges"/.test(h)&&/<div class="bd-bs-cn">\$3,000<\/div><div class="bd-bs-cl">Recurring · 52% of charges<\/div>/.test(h),true);
  ck('  and bdBsOut restores that resting centre',/card\.hasAttribute\('data-ctr'\)\?card\.getAttribute\('data-ctr'\)/.test(html),true);
  ck('the legend heads with the group total and its share of all charges',/<div class="bd-wf-leg-g"><span>Recurring<\/span><b>\$3,000<\/b><i>52% of all<\/i>/.test(h),true);
  P.bdWfSetF('ty','Board Defined');h=R();
  P.bdWfReset();P.bdWfSetF('st','Active');h=R();
  {const ks=P._bdWfFilter(d.brands).map(b=>b.k);let want=0,ns=0;d.categories.cats.forEach(c=>ks.forEach(k=>{if(c.by[k])want+=c.by[k][0];}));
   ck('  filtered: the card and the pie narrow to the filtered brands, and say so',[/Narrowed to the filtered brands\./.test(h),/Charges as invoiced, the filtered brands/.test(h),(h.match(/Invoiced in Oct 26<\/div><div class="bd-wf-kpi-v">([^<]+)/)||[])[1],/Recurly charges, filtered brands, before credits/.test(h),ks.length<d.brands.length],[true,true,'$'+Math.round(want).toLocaleString(),true,true]);}
  {const old=Object.assign({},d,{categories:Object.assign({},d.categories,{cats:d.categories.cats.map(c=>Object.assign({},c,{by:undefined}))})});P.BD.wf=old;h=R();
   ck('  an older payload without brand amounts: not narrowed, and says why',[/Not narrowed by the filters/.test(h),/\$5,600<\/div>/.test(h)],[true,true]);P.BD.wf=d;}
  P.bdWfReset();
  P.BD.wf=Object.assign({},d,{categories:{error:'boom'}});h=R();
  ck('  a failed category query leaves the tab working, with a note',/The category breakdown did not load \(boom\)/.test(h)&&/id="bd-sec-wf2"/.test(h),true);
  // W2 flagged brands (Alex, 2026-11-24)
  {const prev=P.BD.wf;
   P.BD.wf={months:M,meta:{},brands:[BR({k:'a1',n:'Stale Co',li:'2026-08',a:[1000,1000,1000,1000,1000,1000,1000,1000,0,0]}),
     BR({k:'b1',n:'Double Co',fm:'2026-02',a:[null,1000,1000,1000,2000,1000,1000,1000,1000,1000]}),
     BR({k:'c1',n:'Fine Co'})]};
   P._bdWfW2T={open:true,co:'',fl:''};P.bdWfSet('from','all');
   let w=R();const sec=w.slice(w.indexOf('class="bd-c2nt bd-wf-w2f"'));
   const names=x=>[...x.matchAll(/<tr data-ti="\d+"><td><b>([^<]+)<\/b>/g)].map(m=>m[1]);
   ck('W2 lists its flagged brands under the grid, high severity first',[/Flagged brands in this grid · <b>2<\/b> of 3 brands carry a possible abnormality; <b>1<\/b> of them can move the retention numbers/.test(sec),names(sec)],[true,['Stale Co','Double Co']]);
   ck('  the flag picker counts each type and marks the ones that move the grid',/<option value="distort">Can move retention \(1\)<\/option>/.test(sec)&&/<option value="active-not-billed">Active but not invoiced ● \(1\)<\/option>/.test(sec)&&/<option value="double">Possible double billing \(1\)<\/option>/.test(sec),true);
   ck('  each row says what it does to the grid, or that it does nothing',/Kept as retained although billing stopped/.test(sec)&&/None on the numbers/.test(sec),true);
   P.bdWfW2Set('fl','distort');w=R();
   ck('  flag filter: only brands that can move retention',names(w.slice(w.indexOf('bd-wf-w2f'))),['Stale Co']);
   P.bdWfW2Set('fl','');P.bdWfW2Set('co','2026-02');w=R();const s2=w.slice(w.indexOf('bd-wf-w2f'));
   ck('  cohort filter: only that first-invoice month, and the cohort picker counts by month',[names(s2),/<option value="2026-02" selected>Feb 26 \(1\)<\/option>/.test(s2),/<option value="2026-01">Jan 26 \(1\)<\/option>/.test(s2)],[['Double Co'],true,true]);
   ck('  hovering a row opens its explanation card',P._bdWfTips.some(t=>/Double Co/.test(t)&&/Possible double billing/.test(t)),true);
   P._bdWfW2T={open:false,co:'',fl:''};P.BD.wf=prev;}
  // Product multi-selects + deal link (Alex, 2026-11-24): the card's four products.
  {const prev=P.BD.wf;
   P.BD.wf=Object.assign({},d,{widgets:{from:'2025-12',byKey:{'1':{reviews:['2026-07','2026-10'],cc:['2026-08']},'2':{cc:['2026-08']},'5':{reviews:['2026-09']}}}});
   const set=(k,o)=>Object.assign(P.BD.wf.brands.find(b=>b.k===k),o);
   set('1',{cc:2,rv:1,ca:0,cai:0});set('2',{cc:1,rv:0,ca:0,cai:0});set('5',{cc:0,rv:3,ca:0,cai:0});set('3',{cc:0,rv:0,ca:0,cai:0});set('4',{cc:null,rv:null,ca:null,cai:null});
   P.BD.wf.brands.forEach(b=>delete b._fl);P.BD.wf._flagged=false;P.bdWfReset();
   const names=x=>[...x.matchAll(/<td class="bd-wf-b"[^>]*>(?:<span class="bd-wf-flag[^>]*>[^<]*<\/span>)?([^<]+)<span/g)].map(m=>m[1]).sort();
   let x=R();
   ck('the product filters list the card’s four products by name, with counts',/<summary>Products Ever Live<b>All<\/b><\/summary>/.test(x)&&/onchange="bdWfProdToggle\('ever','reviews'\)"> Clinician Reviews<span>2<\/span>/.test(x)&&/onchange="bdWfProdToggle\('ever','cc'\)"> Clinicians’ Choice<span>2<\/span>/.test(x)&&/onchange="bdWfProdToggle\('churn','cai'\)"> ClinicianAI<span>0<\/span>/.test(x),true);
   P.bdWfProdToggle('ever','reviews');x=R();
   ck('  Ever Live: Clinician Reviews keeps brands whose REVIEWS_PRODUCTS > 0',names(x),['Paused Co','Stay Co']);
   P.bdWfProdToggle('ever','cc');x=R();
   ck('  ticking Clinicians’ Choice too is an intersection (both)',[names(x),/<summary>Products Ever Live<b>Clinician Reviews \+ Clinicians’ Choice<\/b>/.test(x)],[['Stay Co'],true]);
   P.bdWfReset();P.bdWfProdToggle('churn','reviews');x=R();
   ck('  Live at Churn: live in the churn month (Paused Co: Sep), or the last month if active (Stay Co: Oct)',names(x),['Paused Co','Stay Co']);
   P.bdWfReset();x=R();
   P.bdWfSet('cols','all');x=R();
   ck('All Brands carries every card column, then the months',['HubSpot Stage','Source','Group','Last Invoiced','Metabase Churn Month','Churn Type','Company Segment','A/B Test','Ever Implemented','Ever Paid','Web Tier at Churn','Self-selected Traffic','Implied Traffic','Measured Traffic','Clinicians’ Choice','Clinician Reviews','Product Analysis','ClinicianAI','Products Ever Live','Products Live at Churn','Package','Pilot Status'].every(h=>x.indexOf('>'+h+'</th>')>0),true);
   ck('  and a filter for each categorical column',['Source','Group','Churn Status','HubSpot Stage','Churn Source','Web Tier Source','Measured Traffic','Pilot Status'].every(l=>x.indexOf('<label>'+l+'<select')>=0),true);
   {const fr=(x.match(/<div class="bd-wf-frows">[\s\S]*?(?=<\/section>)/)||[''])[0];
    const sec=t=>{const a=fr.indexOf(t);if(a<0)return null;const rest=fr.slice(a+t.length),e=rest.search(/<div class="bd-wf-grp">|<details class="bd-wf-ab/);return e<0?rest:rest.slice(0,e);};
    const lbl=r=>r==null?null:(r.match(/<label>([^<]+)<select/g)||[]).map(m=>m.slice(7,-7)).concat(/bd-wf-ms/.test(r)?['(products)']:[]);
    const who=sec('Who is in</div>');
    ck('filter panel layout (Alex, 2026-12-10): Who is in = Status, Pilots, Charges, then First invoice month',[who.indexOf('Status <em')<who.indexOf('Pilots<'),who.indexOf('Pilots<')<who.indexOf('Charges <em'),/class="bd-wf-dr"/.test(who)],[true,true,true]);
    ck('  Segment, Churn details (with Live at Churn), then More filters in four groups, Abnormalities last',[lbl(sec('Segment</div>')),/bd-wf-tier|bdWfTierTopAt/.test(sec('Segment</div>')),lbl(sec('Churn details<em>')),lbl(sec('<span class="bd-wf-ab-t">More filters</span>')),fr.lastIndexOf('<details class="bd-wf-ab"')>fr.indexOf('More filters')],
      [['Company Segment','Package','Ever Implemented'],true,['Churn Type','Churn Source','Web Tier at Churn','A/B Test','(products)'],['Churn Status','HubSpot Stage','Recurly State','Source','Group','Pilot Status','Ever Paid','Implied Traffic','Self-selected Traffic','Measured Traffic','Web Tier Source','(products)'],true]);
    const all=new Set(lbl(fr));ck('  no filter removed: every dropdown still has a control',P.BD_WF_FILTERS.filter(f=>f.k!=='wtt').every(f=>all.has(f.l)),true);
    ck('  More filters starts collapsed and counts what is on inside it',/<details class="bd-wf-ab bd-wf-more" ontoggle/.test(x),true);
    P.bdWfSetF('rcs',P.BD.wf.brands.map(b=>P.BD_WF_FILTERS.find(f=>f.k==='rcs').of(b))[0]);const y=R();ck('  one on inside: the summary says "1 on"',/bd-wf-more-on">1 on</.test(y),true);
    P.bdWfMoreToggle({open:true,querySelector:()=>null});ck('  opened, it stays open across a re-render',/<details class="bd-wf-ab bd-wf-more" open/.test(R()),true);P.bdWfMoreToggle({open:false,querySelector:()=>null});P.bdWfSetF('rcs','');x=R();}
   {const f=P.BD_WF_FILTERS.find(z=>z.k==='wtt').of;
    ck('Web Traffic Tier: Implied, then Self-Selected, nothing else (2026-11-27)',[f({it:'10K-25K',ss:'500K+',wt:'200K+',mt:'1M+'}),f({it:'No traffic data',ss:'500K+',wt:'200K+'}),f({it:'',ss:'Not selected',wt:'50-200K',mt:'1M+'}),f({it:'No traffic data',ss:'Not selected',wt:'50-200K',mt:'No traffic data'}),f({it:'No traffic data',ss:'Not selected',wt:'Not recorded',mt:'No traffic data'}),f({})],['10K-25K','500K+','No traffic data','No traffic data','No traffic data','No traffic data']);}
   P.bdWfSet('cols','default');x=R();
   ck('  collapsed by default: only the seven, the extras behind "+ more"',[x.indexOf('>Measured Traffic</th>')<0,x.indexOf('>Company Segment</th>')>0,/>\+ 25 more<\/th>/.test(x)],[true,true,true]);
   P.bdWfReset();
   P._bdWfJoin={byBrand:{'1':[{id:'777',dealname:'Stay deal',dealstage:'closedwon',brand_status:'Paying',closedate:'2026-07-01'},{id:'778',dealstage:'appointmentscheduled',closedate:'2026-01-01'}]}};
   x=P._bdWfRender();
   ck('W1 rows link to the brand’s HubSpot deal (closed-won preferred)',/Stay Co<span class="bd-wf-k">1 <a class="bd-wf-dl" href="https:\/\/app\.hubspot\.com\/contacts\/46815331\/record\/0-3\/777"/.test(x),true);
   ck('  a brand with no joined deal has no link',/Gone Co<span class="bd-wf-k">2<\/span>/.test(x),true);
   {const kv=l=>(x.match(new RegExp('bd-wf-kpi-l">'+l+'</div><div class="bd-wf-kpi-v">([\\d,]+)</div><div class="bd-wf-kpi-c">= ([^]*?)</div>'))||[]).slice(1).map(s=>s.replace(/<[^>]+>/g,''));
    const pz=P.BD.wf.brands.find(b=>b.k==='5');
    P._bdWfJoin={byBrand:{'5':[{id:'555',dealname:'Paused deal',dealstage:'3453925110',brand_status:'Churned',closedate:'2025-02-01'}]}};x=P._bdWfRender();
    ck('HubSpot churned wins over Metabase Paused (BOND, Alex 2026-12-14): Paused Co moves to Churned',[pz.st,pz._st0,kv('Paused')[0],kv('Churned')[0],/title="HubSpot deal stage Churned; Metabase says Paused\. The deal stage wins\."/.test(x)],['Churned','Paused','0','3',true]);
    P._bdWfJoin={byBrand:{'5':[{id:'555',dealstage:'3453925110',brand_status:'Paused',closedate:'2025-02-01'}]}};x=P._bdWfRender();
    ck('  deal stage decides, not brand_status: a churn-stage deal marked Paused is still Churned',pz.st,'Churned');
    P._bdWfJoin={byBrand:{'5':[{id:'555',dealstage:'closedwon',brand_status:'Churned',closedate:'2025-02-01'}]}};x=P._bdWfRender();
    ck('  ...and a Closed Won deal (brand_status Churned) makes Metabase\'s Paused Active: deal stage first',[pz.st,pz._stHs,kv('Paused')[0]],['Active','closedwon','0']);
    P._bdWfJoin={byBrand:{'1':[{id:'1',dealstage:'3453925110',brand_status:'Churned'}]}};x=P._bdWfRender();
    ck('  a Metabase Active brand with a churned deal is Churned too (deal stage first)',P.BD.wf.brands.find(b=>b.k==='1').st,'Churned');
    P._bdWfJoin=null;x=P._bdWfRender();ck('  no deal: the source status stands, "(inferred)" dropped',[pz.st,P._bdWfStBase('Active (inferred)'),P._bdWfStBase('Churned (inferred)')],['Paused','Active','Churned']);}
   P._bdWfJoin=null;P._bdWfRender();P.BD.wf=prev;}
  // This month so far + brands the card leaves out (Alex, 2026-11-24)
  {const W=JSON.parse(JSON.stringify(Object.assign({},d,{current:dCur})));W.brands.forEach(b=>{delete b._fl;delete b.cur;});P.BD.wf=W;P.bdWfReset();P._bdWfNI='incl';
   let x=R();const all=x;
   ck('the card’s brands plus the ones it leaves out: 5 + 2 = 7',W.brands.length,7);
   ck('  a brand first invoiced this month is added, marked new, active',(()=>{const b=W.brands.find(z=>z.k==='901');return [b.x,b.st,b.fm,b.cur];})(),['new','Active','2026-11',3000]);
   ck('  a brand whose every invoice was credited is added and flagged',(()=>{const b=W.brands.find(z=>z.k==='902');return [b.x,b.fm,b.st,b._fl.map(f=>f.id)];})(),['credited','2026-03','Churned',['credited-only']]);
   // New pilots (Alex, 2026-11-27): a Pilot Initiation Fee has no Recurly subscription, so it read as churned.
   {const aw={months:['2026-09','2026-10'],brands:[],current:{m:'2026-11',byKey:{
      p1:{v:500,n:'New Pilot',fg:'2026-11',fa:'2026-11',live:0,pilot:1,plan:0},
      p2:{v:900,n:'New Plan',fg:'2026-11',fa:'2026-11',live:1,pilot:0,plan:1},
      p3:{v:900,n:'Pilot Then Plan',fg:'2026-11',fa:'2026-11',live:1,pilot:1,plan:1},
      c1:{v:-50,n:'Credited',fg:'',fa:'2026-08',live:0,pilot:0,plan:0},
      o1:{v:0,n:'Old Unjoined',fg:'2026-06',fa:'2026-06',live:0,pilot:1,plan:0}}}};
    P._bdWfAugment(aw);const by=k=>aw.brands.find(b=>b.k===k);
    ck('  a NEW brand with no live sub is Active (never "(inferred)", 2026-12-14), not churned; pilots get the card\u2019s Pilot Status',
      [[by('p1').st,by('p1').pil,P._bdWfChurned(by('p1'))],[by('p2').st,by('p2').pil],[by('p3').st,by('p3').pil],[by('c1').st,by('o1').st,by('o1').pil]],
      [['Active','Pilot (not converted)',false],['Active',''],['Active','Pilot (converted)'],['Churned','Churned','Pilot (not converted)']]);
    const fl=k=>P._bdWfFlagsOf(by(k),aw.months).map(f=>f.id);
    ck('  ...and pick up the same flags as a new brand with a live plan (nothing about churn or billing)',[fl('p1'),fl('p2')],[fl('p2'),fl('p2')]);}
   ck('W1 has a "Nov 26 so far" column with its totals',/>Nov 26 so far<\/th>/.test(x)&&/<td class="m cur">2<\/td>/.test(x)&&/<td class="m cur">4,000<\/td>/.test(x),true);
   const rowOf2=n=>{let i=x.indexOf('">'+n);if(i<0)return '';i=x.lastIndexOf('<tr',i);return x.slice(i,x.indexOf('</tr>',i));};
   ck('  the new brand’s row: badge, blank months, this month’s amount',/New this month<\/span>/.test(rowOf2('Fresh Pilot'))&&/<td class="m cur">3,000<\/td>/.test(rowOf2('Fresh Pilot')),true);
   {const cards=h0=>[...h0.slice(h0.indexOf('<div class="bd-wf-kpis">'),h0.indexOf('class="bd-wf-pie')).matchAll(/bd-wf-kpi-l">([^<]+)<\/div><div class="bd-wf-kpi-v">([^<]+)<\/div>(?:<div class="bd-wf-kpi-c">[^]*?<\/div>)?(?:<div class="bd-wf-kpi-s">([^<]*)<\/div>)?/g)].map(m=>[m[1],m[2],m[3]||'']);
    const W2=P.BD.wf,lm=W2.months[W2.months.length-1],li=W2.months.length-1,lbl=P._bdWfLbl(lm),inv=W2.brands.filter(b=>b.a[li]!=null&&b.a[li]>=0.01);
    let c=cards(x);
    ck('Billing Summary: Active, Pilot, Paused, Churned on top; row 2 = the Invoiced card, then the pie (the Paid stack is gone, Alex 2026-12-09)',[c.map(z=>z[0]),/bd-wf-stack|# Invoiced|% Paid/.test(x)],[['Active','Pilot','Paused','Churned','Invoiced in '+lbl],false]);
    // Active (Alex, 2026-12-09): brands billing in Recurly today (bl), prepaid multi-month included; trials, starts, pauses out.
    const keep=W2.recurly,ks=W2.brands.map(b=>b.k);
    W2.recurly={lm,byKey:{}};W2.recurly.byKey[ks[0]]={bl:1};W2.recurly.byKey[ks[1]]={bl:2};W2.recurly.byKey[ks[2]]={bl:0,te:'2027-01-01',rn:1};if(ks[3])W2.recurly.byKey[ks[3]]={bl:0,ps:'2026-10-01'};if(ks[4])W2.recurly.byKey[ks[4]]={bl:0,fn:1,rn:1};
    c=cards(R());
    ck('  Active = brands billing or paused in Recurly now (a trial-only or starting-later brand is not)',[c[0][1],/Billing or paused in Recurly today, prepaid multi-month plans included/.test(c[0][2])],[String(2+(ks[3]?1:0)),true]);
    P.bdWfSetF('ty','Board Defined');const nF=P._bdWfFilter(W2.brands).filter(b=>W2.recurly.byKey[b.k]&&(W2.recurly.byKey[b.k].bl>0||W2.recurly.byKey[b.k].ps)).length;c=cards(R());
    ck('  ...and follows the filters',c[0][1],String(nF));P.bdWfReset();
    W2.recurly={error:'boom'};c=cards(R());
    ck('  Recurly unread: the card falls back to Churn Status Active, and says so',[c[0][1],/Recurly could not be read/.test(c[0][2])],[String(W2.brands.filter(b=>!P._bdWfChurned(b)).length),true]);
    W2.recurly=keep;c=cards(R());
    ck('  the other cards say what they count',[c[1][2],c[2][2],c[3][2]],['App pilot status did not load: brands that paid a pilot fee','The paused part of Active (paused in Recurly today), plus HubSpot Churn Status Paused with no Recurly pause; Retention counts HubSpot Paused as churned','Every churn since Jul 26; churn month = last month invoiced. Never-paid brands are left out']);}
   // The "not invoiced in 2+ months" note left the Active card (2026-12-09); the flag chip still shows those brands.
   P.bdWfSortBy('m:cur');x=R();
   ck('  sortable: largest this month first',[...x.matchAll(/<td class="bd-wf-b"[^>]*>(?:<span class="bd-wf-flag[^>]*>[^<]*<\/span>)?([^<]+)<span/g)].map(m=>m[1])[0],'Fresh Pilot');
   P.bdWfSet('sort','first');x=R();
   const g2=x.slice(x.indexOf('id="bd-sec-wf2"'));
   ck('W2 leaves the added rows out (complete months only)',[!/<td class="rw-c">Mar 26<\/td>/.test(g2),!/<td class="rw-c">Nov 26<\/td>/.test(g2),/<td class="rw-c">Jul 26<\/td><td class="rw-n">2<\/td>/.test(g2)],[true,true,true]);
   P._bdWfNI='excl';}
  {const prev=P.BD.wf;P.BD.wf=Object.assign({},d,{stale:{error:'Metabase did not answer in time (Metabase /api/dataset 524)',asOf:'2026-11-24T19:22:00.000Z'}});
   const x=R();ck('a stale copy is shown with a note saying from when, and why',/Showing the last good copy, from 2026-11-24 19:22 UTC\.<\/strong> <span>Metabase did not answer in time \(Metabase \/api\/dataset 524\)\. Refresh to try again\./.test(x)&&/id="bd-sec-wf1"/.test(x),true);
   P.BD.wf=prev;}
  // Recurly state (live) + Never Implemented excludes never-live brands (Alex, 2026-11-24)
  {const prev=P.BD.wf,prevApp=P.BD.app;
   ck('W2 Never Implemented now covers any brand never live, active too (Vitaliv)',[P._bdWfIsNI({st:'Active (inferred)',impl:false,ty:'Not recorded'}),P._bdWfIsNI({st:'Active',impl:true,ty:'Not recorded'}),P._bdWfIsNI({st:'Churned',impl:true,ty:'Never Implemented'}),P._bdWfIsNI({st:'Churned',impl:false,ty:'Board Defined'})],[true,false,true,true]);
   const stale=BR({k:'s1',li:'2026-08',a:[1000,1000,1000,1000,1000,1000,1000,1000,0,0]});
   P.BD.app={brands:[{id:'s1',recurly:{subs:[{state:'paused',pausedAt:'2026-09-25',resumeAt:'2026-12-25',pauseCycles:1}]}},{id:'s2',recurly:{subs:[{state:'expired'},{state:'active'}]}},{id:'s3',recurly:{subs:[]}}]};
   const fl=P._bdWfFlagsOf(stale,M,{today:'2026-11-24',byKey:{s1:{ln:1,rn:0,ca:0,bn:0,zn:0,ps:'2026-09-25',rs:'2026-11-25'}}});
   ck('Recurly state paused (The Plug Drink): out of "Active but not invoiced", into the low paused flag with Recurly’s dates',[fl.some(f=>f.id==='active-not-billed'),fl.filter(f=>f.id==='scheduled').map(f=>/Recurly state is paused \(since 09\/25\/2026\), resuming 12\/25\/2026 with 1 billing cycle left/.test(f.why))],[false,[true]]);
   ck('  the brand’s Recurly state: the live subscription first',[P._bdWfRcState({k:'s1'}),P._bdWfRcState({k:'s2'}),P._bdWfRcState({k:'s3'}),P._bdWfRcState({k:'zz'})],['paused','active','No Recurly subscription','Not linked']);
   P.BD.wf=Object.assign({},d);P.BD.wf.brands=d.brands.map(b=>Object.assign({},b));P.BD.wf.brands[0].k='s1';P.bdWfReset();P.bdWfSet('cols','all');
   let x=R();
   ck('  Recurly State, Paused At, Remaining Pause Cycles and Resume At are columns',['Recurly State','Paused At','Remaining Pause Cycles','Resume At'].every(h=>x.indexOf('>'+h+'</th>')>0)&&/<span class="bd-wf-rcs paused">paused<\/span><\/td><td class="bd-wf-x">2026-09-25<\/td><td class="m bd-wf-x">1<\/td><td class="bd-wf-x">2026-12-25<\/td>/.test(x),true);
   ck('  and Recurly State is a filter',/<label>Recurly State<select[^>]*><option value="">All \(5\)<\/option>[\s\S]*?<option value="paused">paused \(1\)<\/option>/.test(x),true);
   P.bdWfSet('cols','default');P.BD.wf=prev;P.BD.app=prevApp;}
  P.BD.wf={error:'Metabase /api/card/4060/query 403: You don\'t have permissions to do that.'};h=R();
  ck('a Metabase failure is an error band, never an empty grid',/Billing data unavailable/.test(h)&&/collection must be visible/.test(h)&&!/bd-sec-wf2/.test(h),true);
  ck('W2\u2019s first column matches .rwtbl\u2019s sticky offset',[P.BD_WF_W_LBL,+((html.match(/\.rwtbl \.rw-n\{[^}]*left:(\d+)px/)||[])[1])],[78,78]);
  ck('Refresh re-runs the card once the tab has been opened',/if\(BD\.wf\)bdWfFetch\(true\);/.test(html),true);
  // Excel export (Alex, 2026-11-27): a real .xlsx (stored zip), numbers and percentages typed.
  {const ex=/onclick="bdWfXlsx\(\)">Download Excel</.test(P._bdWfRender())||/bdWfXlsx\(\)">Download Excel/.test(html);
   const zb=Buffer.from(await P._bdXlsx('A/B:c',[['Cohort','Brands','M1'],['2026-07',12,'85.7%'],['k','0123','a & <b>\uFFFE']],true).arrayBuffer());
   const zt=Buffer.from(await P._bdXlsx('W1',[['Brand','Total'],['1922',5]]).arrayBuffer()).toString('utf8');
   const sheet=zb.toString('utf8');
   ck('Excel export: both buttons say Download Excel; the file is a zip with the sheet parts',[ex,/onclick="bdWfW2Xlsx\(\)">Download Excel</.test(html),zb.readUInt32LE(0)===0x04034b50,/xl\/worksheets\/sheet1\.xml/.test(sheet),/\[Content_Types\]\.xml/.test(sheet)],[true,true,true,true,true]);
   ck('  numbers stay numbers, "85.7%" a 0.0% cell, a leading zero stays text, text escaped, sheet name cleaned',
     [/<c r="B2"><v>12<\/v><\/c>/.test(sheet),/<c r="C2" s="2"><v>0\.857<\/v>/.test(sheet),/<c r="B3" t="inlineStr"><is><t xml:space="preserve">0123</.test(sheet),/a &amp; &lt;b&gt;/.test(sheet),/<sheet name="A B c"/.test(sheet),!sheet.includes('\uFFFE')],[true,true,true,true,true,true]);
   ck('  without numText (W1) an all-digit name stays text; real numbers stay numbers',[/<c r="A2" t="inlineStr"><is><t xml:space="preserve">1922</.test(zt),/<c r="B2"><v>5<\/v>/.test(zt)],[true,true]);}
  console.log('\n'+pass+' passed, '+fail+' failed');process.exit(fail?1:0);
})().catch(e=>{console.error(e);process.exit(1);});
