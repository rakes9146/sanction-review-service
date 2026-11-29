// ONE-OFF, local POC: fills review_db.payment_records for payments that happened before the review service stored them.
// The status topic no longer holds them, so this reads the orchestrator database once. Safe to run again: it never replaces
// a record that is as new or newer. The category rule must match PaymentCategory.java.
//   docker exec -i sanction-mongo mongosh --quiet < scripts/backfill-payment-records.js
const source = db.getSiblingDB('orchestrator_db').payment_requests;
const target = db.getSiblingDB('review_db').payment_records;
const waiting = ['REVIEW_PENDING_L3', 'RFI_PENDING', 'SCREENING_INCOMPLETE'];

function category(p) {
  if (p.state === 'RELEASED') return p.review_tier === 'OFFICER' ? 'L3_RELEASED' : (p.ai_level ? 'AI_RELEASED' : 'AUTO_RELEASED');
  if (waiting.includes(p.state)) return 'PENDING_L3';
  return ['REJECTED', 'BLOCKED'].includes(p.state) ? 'REJECTED_OR_BLOCKED' : 'IN_PROGRESS';
}

let written = 0;
let skipped = 0;
let batch = [];
function flush() {
  if (!batch.length) return;
  const stored = {};
  target.find({ _id: { $in: batch.map((d) => d._id) } }, { payment_version: 1 }).forEach((d) => { stored[d._id] = Number(d.payment_version); });
  const ops = batch.filter((d) => !(d._id in stored) || stored[d._id] < Number(d.payment_version))
    .map((d) => ({ replaceOne: { filter: { _id: d._id }, replacement: d, upsert: true } }));
  if (ops.length) target.bulkWrite(ops);
  written += ops.length;
  skipped += batch.length - ops.length;
  batch = [];
}

source.find().forEach((p) => {
  const parsed = p.parsed_message || {};
  const parties = {};
  (parsed.parties || []).forEach((x) => {
    if (x.role === 'DEBTOR') parties.debtor = x.name;
    if (x.role === 'CREDITOR') parties.creditor = x.name;
  });
  batch.push({
    _id: p.payment_id || String(p._id), txn_ref: p.txn_ref, format: p.format,
    amount: parsed.amount ? { value: String(parsed.amount.value), currency: parsed.amount.currency } : null, parties: parties,
    state: p.state, category: category(p), ai_level: p.ai_level || null, reason_code: p.reason_code || null,
    payment_version: Long(String(p.payment_version || 0)), updated_at: p.updated_at || p.created_at || new Date(),
    _class: 'com.poc.sanction.review.domain.PaymentRecord'
  });
  if (batch.length >= 500) flush();
});
flush();
target.createIndex({ category: 1, updated_at: -1 }, { name: 'by_category' });
print(`payment_records written: ${written}, already up to date: ${skipped}`);
