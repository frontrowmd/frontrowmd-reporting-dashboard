// What the intranet's ticket count includes, straight from Pylon. It reads only and
// prints counts only: no ticket, name, address or token. Not a test suite (run.js
// skips it). From this folder, in zsh; nothing shows while you paste the token:
//
//   read -rs "PYLON_API_TOKEN?Pylon token: "; export PYLON_API_TOKEN; node tests/pylon-check.js; unset PYLON_API_TOKEN
//
// It counts with the worker's own code (pylonCount in worker.js), so line 1 is the
// number the intranet gets. The other lines show what moves it:
//   2 much higher than 1: many tickets the team started, with no message from a customer
//   3 much lower than 1:  internal notes count as replies, so tighten the filter
//   4 and 5:              Pylon's own split between tickets and conversations
const fs = require('fs'), vm = require('vm'), path = require('path');

const token = (process.env.PYLON_API_TOKEN || '').trim();
if (!token) { console.error('Set PYLON_API_TOKEN first (see the top of this file).'); process.exit(2); }

const src = fs.readFileSync(path.join(__dirname, '..', 'worker.js'), 'utf8');
const W = { console, fetch, URL, TextEncoder, TextDecoder, TransformStream, ReadableStream, Response, setTimeout };
vm.createContext(W);
vm.runInContext(src.slice(0, src.indexOf('\nexport default')) + '\nObject.assign(globalThis, { pylonCount, intranetTicketsFilter });', W);

(async () => {
  const since = new Date(Date.now() - 30 * 86400000).toISOString().slice(0, 19) + 'Z';
  const sent = W.intranetTicketsFilter(since);
  const and = (...more) => ({ operator: 'and', subfilters: [...sent.subfilters, ...more] });
  const lines = [
    ['1. Tickets answered, last 30 days (what the intranet gets)', sent],
    ['2. The same, with tickets no customer wrote in', sent.subfilters[0]],
    ['3. Of 1, with a public message in the last 30 days', and({ field: 'latest_public_message_activity_at', operator: 'time_is_after', value: since })],
    ['4. Of 1, Pylon calls it a ticket', and({ field: 'issue_type', operator: 'equals', value: 'ticket' })],
    ['5. Of 1, Pylon calls it a conversation', and({ field: 'issue_type', operator: 'equals', value: 'conversation' })],
  ];
  for (const [name, filter] of lines) {
    try { console.log(name + ': ' + await W.pylonCount(token, filter)); }
    catch (e) { console.log(name + ': ' + e.message); process.exitCode = 1; }
  }
})();
