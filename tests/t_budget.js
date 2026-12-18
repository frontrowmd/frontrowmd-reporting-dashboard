// Budget table: every funded month must be explicit, because an unlisted month
// silently falls back to BUDGET_FALLBACK and the dashboard then paces against a
// stale plan with no warning.
const fs=require('fs');
let pass=0,fail=0;
function ck(n,g,w){const ok=JSON.stringify(g)===JSON.stringify(w);ok?pass++:fail++;
  console.log((ok?'PASS ':'FAIL ')+n+'  got='+JSON.stringify(g)+(ok?'':' want='+JSON.stringify(w)));}
const src=fs.readFileSync('worker.js','utf8');

function monthBudget(key){
  const i=src.indexOf("'"+key+"': {");
  if(i<0) return null;
  const m=[null,src.slice(src.indexOf('{',i)+1,src.indexOf('}',i))];
  if(!m) return null;
  const o={};
  for(const part of m[1].split(',')){const [k,v]=part.split(':'); if(k&&v) o[k.trim()]=Number(v);}
  return o;
}
const EXCL=new Set(['clinician']);   // KPI_EXCLUDED_CHANNELS

const oct=monthBudget('2026-10');
ck('October is listed',oct!==null,true);
ck('Meta Brand',oct.meta,12000);
ck('Meta Clinician',oct.clinician,9000);   // raised from 6000 on 2026-10-15
ck('Google',oct.google,3000);
ck('LinkedIn, ChatGPT and Reddit are explicitly zero',
   [oct.linkedin,oct.chatgpt,oct.reddit],[0,0,0]);
ck('TikTok and YouTube stay off',[oct.tiktok,oct.youtube],[0,0]);
ck('the plan totals $24,000',Object.values(oct).reduce((a,b)=>a+b,0),24000);
// The pacing card divides by the KPI roll-up, which skips clinician — so
// raising the Clinician line moves the plan total WITHOUT moving this.
ck('the KPI roll-up is $15,000, unmoved by the Clinician raise',
   Object.entries(oct).reduce((a,[k,v])=>a+(EXCL.has(k)?0:v),0),15000);
ck('clinician is still the only KPI-excluded channel',
   /const KPI_EXCLUDED_CHANNELS = new Set\(\['clinician'\]\);/.test(src),true);
// Every channel the table knows about must be named, or it inherits nothing and
// reads 0 by accident rather than by instruction.
const sept=monthBudget('2026-09');
ck('October names every channel September does',
   Object.keys(sept).filter(k=>!(k in oct)),[]);
// Guard the silent-fallback hazard.
// Pinned to a literal month, the fallback silently aged: August's plan would
// have stood in for November. It now tracks the newest month in the table.
ck('the fallback tracks the newest month, not a literal',
   /const BUDGET_FALLBACK = BUDGET_BY_MONTH\[Object\.keys\(BUDGET_BY_MONTH\)\.sort\(\)\.pop\(\)\];/.test(src),true);
ck('no literal month is pinned as the fallback',/BUDGET_FALLBACK = BUDGET_BY_MONTH\['/.test(src),false);
// A gap should be visible, not just least-wrong.
ck('an unlisted month logs a warning',/budget: no plan for \$\{key\}/.test(src),true);
ck('and names what to do about it',/Add the month to BUDGET_BY_MONTH/.test(src),true);
// The newest key must resolve to the month we just added.
ck('newest key is December',
   [...src.slice(src.indexOf('const BUDGET_BY_MONTH')).matchAll(/'(\d{4}-\d{2})':/g)].map(m=>m[1]).sort().pop(),'2026-12');

// December plan, set 2026-12-18: Meta Brand = core $50,000 + skincare $30,000.
const dec=monthBudget('2026-12');
ck('Dec: Meta Brand / Meta Clinician / Google / LinkedIn',
   dec&&[dec.meta,dec.clinician,dec.google,dec.linkedin],[80000,7800,10000,361]);
ck('Dec: ChatGPT, Reddit, TikTok and YouTube are explicitly zero',
   dec&&[dec.chatgpt,dec.reddit,dec.tiktok,dec.youtube],[0,0,0,0]);
ck('Dec: the skincare part is listed apart (it is not summed into the roll-up)',
   /const SKINCARE_BUDGET_BY_MONTH = \{\s*'2026-12': \{ meta: 30000 \},/.test(src),true);

// November plan, set 2026-11-02.
const nov=monthBudget('2026-11');
ck('November is listed',nov!==null,true);
ck('Nov: Meta Brand / Meta Clinician / Google / LinkedIn',
   [nov.meta,nov.clinician,nov.google,nov.linkedin],[40000,10000,10000,6500]);
ck('Nov: ChatGPT, Reddit, TikTok and YouTube are explicitly zero',
   [nov.chatgpt,nov.reddit,nov.tiktok,nov.youtube],[0,0,0,0]);
ck('Nov: the plan totals $66,500',Object.values(nov).reduce((a,b)=>a+b,0),66500);
ck('Nov: the KPI roll-up (clinician excluded) is $56,500',
   Object.entries(nov).reduce((a,[k,v])=>a+(EXCL.has(k)?0:v),0),56500);
ck('November names every channel September does',
   Object.keys(sept).filter(k=>!(k in nov)),[]);

console.log('\n'+pass+' passed, '+fail+' failed');
process.exit(fail?1:0);
