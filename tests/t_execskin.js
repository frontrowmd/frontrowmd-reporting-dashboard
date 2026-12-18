// Executive Dashboard "Skin Care Brands" (2026-12-18): the third pill. It is the
// Brand view on payloads the worker cuts to skin care (segment 'skin'), so the
// risks are (a) the default All Brands path changing, (b) the two views sharing
// a cache slot and showing each other's figures, and (c) the campaign rule
// drifting between the worker (Key Metrics spend) and the page (Ad Tables).
const {load,fn}=require('./slice.js');const vm=require('vm');
const cli=load(process.env.DASH_SRC||'dashboard.html');
const src=load('worker.js');
let pass=0,fail=0;
const ck=(n,g,w)=>{const ok=JSON.stringify(g)===JSON.stringify(w);console.log((ok?'PASS ':'FAIL ')+n+'  got='+JSON.stringify(g)+(ok?'':' want='+JSON.stringify(w)));ok?pass++:fail++;};

// ── 1. The campaign rule, both copies, on the real campaign names ─────────
const W={};vm.createContext(W);
vm.runInContext(/const CLINICIAN_CAMPAIGN_ID_NAMES = \{[\s\S]*?\n\};/.exec(src)[0]+fn(src,'resolveUtmCampaign')+';'+/const CLINICIAN_CAMPAIGN_NAMES = new Set\(\[[\s\S]*?\]\);/.exec(src)[0]
  +fn(src,'isClinicianCampaign')+';'+fn(src,'isSkincareCampaign')+';globalThis.w=isSkincareCampaign;',W);
const C={};vm.createContext(C);
vm.runInContext("var SKINCARE_CHANNELS=['meta','tiktok'];"+fn(cli,'isSkincareCampaign')+';'+fn(cli,'_skinMetaView')+';globalThis.c=isSkincareCampaign;globalThis.v=_skinMetaView;',C);
const NAMES={
  'S01 - TOF - Cold - Skincare & Beauty Brands - CAPI Funnel':true,
  'S01 - TOF - Cold - Skincare & Beauty Brands - OLD':true,
  'S01 | Skincare Interests | Video':true,
  'S01 | Skincare ABM | Video':true,
  'FrontrowMD - Audience Expansion: Skincare & Beauty - 020626':true,
  'S01 - TOF - Cold - Supplements & Neutraceuticals - CAPI':false,
  'S01 - TOF - Dermatologists - CAPI':false,
  'S01 - TOF - Clinician Targeting - CAPI':false,
  'FrontrowMD - Audience Expansion: Hair & Physical Wellness - 020626':false,
  'FrontrowMD | Brand':false,
  '':false,
};
for(const n of Object.keys(NAMES)){
  ck('worker: '+(n||'(blank)'),W.w(n),NAMES[n]);
  ck('page:   '+(n||'(blank)'),C.c(n),NAMES[n]);
}

// ── 2. Ad Tables cut ────────────────────────────────────────────────────
{
  const sk='s01 - tof - cold - skincare & beauty brands - capi funnel',ot='s01 - tof - 2% lookalikes - capi';
  const m={campaigns:[{name:'S01 - TOF - Cold - Skincare & Beauty Brands - CAPI Funnel'},{name:'S01 - TOF - 2% Lookalikes - CAPI'}],
    audiences:[{campaign:'S01 - TOF - Cold - Skincare & Beauty Brands - CAPI Funnel',name:'A'},{campaign:'S01 - TOF - 2% Lookalikes - CAPI',name:'B'}],
    creatives:[{name:'X',spend:300,campaignName:'S01 - TOF - 2% Lookalikes - CAPI'}],
    creativeByCampaign:{[sk]:[{name:'X',spend:100,campaignName:'S01 - TOF - Cold - Skincare & Beauty Brands - CAPI Funnel'}],[ot]:[{name:'X',spend:200}]},
    creativeByAdset:{[sk+'::a']:[1],[ot+'::b']:[2]},fatigueMap:{k:1}};
  const o=C.v(m,'meta');
  ck('LinkedIn is not counted for skincare: its tab is empty',C.v(m,'linkedin').campaigns.length,0);
  ck('campaigns: skincare only',o.campaigns.map(x=>x.name),['S01 - TOF - Cold - Skincare & Beauty Brands - CAPI Funnel']);
  ck('ad sets: under skincare campaigns only',o.audiences.map(x=>x.name),['A']);
  ck('creatives: the skincare campaign\u2019s own row and spend, not the merged one',o.creatives.map(x=>[x.name,x.spend]),[['X',100]]);
  ck('creative drop-downs cut the same way',[Object.keys(o.creativeByCampaign),Object.keys(o.creativeByAdset)],[[sk],[sk+'::a']]);
  ck('the full payload is left alone (a flip back needs no refetch)',[m.campaigns.length,m.creatives[0].spend],[2,300]);
}

// ── 3. The default path is unchanged; the skin path is separate ───────────
const PR=fn(src,'processRequest');
ck('the segment is opt-in',/const _skin = !!\(opts && opts\.segment === 'skin'\);/.test(PR),true);
ck('  every filter is a no-op without it',
   [/_skC = a => \(!_skin/.test(PR),/_skW = a => \(!_skin/.test(PR),/_skL = v => _skin \? null : v/.test(PR)],[true,true,true]);
ck('skin ad rows: skincare channels only (not LinkedIn)',/SKINCARE_CHANNELS\.has\(ch\) && isSkincareCampaign/.test(PR),true);
ck('  and the worker\u2019s channel list matches the page\u2019s',
   [/const SKINCARE_CHANNELS = new Set\(\['meta', 'tiktok'\]\);/.test(src),/var SKINCARE_CHANNELS=\['meta','tiktok'\];/.test(cli)],[true,true]);
ck('skin paces against the skincare budget, never the channel\u2019s whole one',
   /c\._segment === 'skin' \? \(SKINCARE_BUDGET_BY_MONTH\[/.test(src),true);
ck('the all-time closed-won override is skipped on skin (it would put All Brands back)',/if \(!_skin && allTimeClosedWon/.test(PR),true);
ck('the default trend key is the one it always was',/`brand_trend_\$\{_btWin\.from\}_\$\{_btWin\.to\}_v8`/.test(PR),true);
ck('  and skin has its own',/`trend_skin_\$\{_btWin\.from\}_\$\{_btWin\.to\}_v1`/.test(PR),true);
ck('the /api/data cache key gains the segment only when set',
   /\(body\.vsTo\|\|''\) \+ \(_seg \? '_' \+ _seg : ''\);/.test(src),true);
ck('prior-window caches renamed (old rows carry no category)',
   ['pm_sch_v2_','pm_pipe_v2_','pm_cw_v2_','p_sch_v2_','p_pipe_v2_','p_cw_v2_'].every(k=>src.includes("'"+k+"' + _")),true);
ck('the category is fetched on contacts and both deal reads',
   (src.match(/'brand_product_category'/g)||[]).length>=4,true);
const SB=fn(src,'fetchSignedBrands');
ck('Revenue Outcome brands: skin filters the sign book by app brand id',/skin \? book\.rows\.filter\(r => r\.id && skin\.has\(String\(r\.id\)\)\) : book\.rows/.test(SB),true);
const SK=fn(src,'fetchSkinBrandIds');
ck('an unknown skin list throws rather than reading as All Brands',/if \(!rows \|\| !rows\.length\) throw/.test(SK),true);
ck('  and the list is the Skin & haircare concern rule, demo brands out',
   /sknSkCte\(SKN_CATEGORIES\.skin\)/.test(SK)&&/COALESCE\(b\.DEMO, FALSE\) = FALSE/.test(SK),true);

// ── 4. Page wiring ──────────────────────────────────────────────────────
ck('the Revenue Outcome key carries the mode',/\+\(\(typeof _execSkin==='function'&&_execSkin\(\)\)\?'\|skin':''\);\}/.test(cli),true);
ck('all three requests send the segment',(cli.match(/if\(_execSkin\(\)\)b\.segment='skin';/g)||[]).length,3);
ck('the page remembers which view S.exec.data is',/if\(AP==='exec'\)S\.exec\.dataSeg=b\.segment\|\|'';/.test(cli),true);
ck('  and refetches when it is the other one',/if\(S\.exec\.data&&\(S\.exec\.dataSeg\|\|''\)===seg\)\{renderPage\(\);return;\}/.test(cli),true);
ck('Skin Care drops CVR, and paces only when a skincare budget is set',[/if\(!skin\)kmh\+=_kmTile\('CVR/.test(cli),/const _kmPace=\(skin&&!\(_kmBudget>0\)\)\?'':/.test(cli)],[true,true]);

console.log('\n'+pass+' passed, '+fail+' failed');
process.exit(fail?1:0);
