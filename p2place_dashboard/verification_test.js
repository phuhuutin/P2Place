'use strict';
// Node test for the dual-verification normalization (P2Place_Dashboard_Dual_Verification_Handoff.md
// acceptance criteria). Loads app.js in a VM and exercises the pure helpers
// against handoff fixtures — no experiment repo required.
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const code = fs.readFileSync(path.join(__dirname, 'app.js'), 'utf8');
const ctx = { console, crypto: require('crypto').webcrypto, Number, String,
              Array, Object, JSON, Math, Set, Date, Map, Promise,
              setTimeout, clearTimeout, URL, Blob };
vm.createContext(ctx);
vm.runInContext(code, ctx);

const eq = (label, actual, expected) => {
  if (JSON.stringify(actual) !== JSON.stringify(expected)) {
    throw new Error(label + ' — expected ' + JSON.stringify(expected) + ', got ' + JSON.stringify(actual));
  }
};
const ok = (label, cond) => { if (!cond) throw new Error(label + ' — assertion failed'); };
const pass = (label) => console.log('PASS: ' + label);

vm.runInContext(`
(() => {
  const eq = ${eq.toString()};
  const ok = ${ok.toString()};
  const pass = ${pass.toString()};

  // ---- fixtures ----------------------------------------------------------
  const NEW_B = { summary: {
    strategy: 'B', seed: 43, nodes: 10, duration_s: 660, acked: 14400, attempts: 14400,
    verification_immediate: { sampled_pixels: 1500, checked_nodes: [1,2,3], missing: 189,
      read_failures: [], examples: [], elapsed_since_writes_s: 1.2 },
    verification_after_settle: { sampled_pixels: 1500, checked_nodes: [1,2,3], missing: 0,
      read_failures: [], examples: [], elapsed_since_writes_s: 60.4 },
    verification_comparison: { same_sample: true, requested_settle_s: 60,
      immediate_missing_comparisons: 189, followup_missing_comparisons: 0,
      net_mismatch_reduction: 189,
      note: 'Counts are pixel-reader comparisons, not necessarily unique pixels.' },
    verification: { sampled_pixels: 1500, checked_nodes: [1,2,3], missing: 0,
      read_failures: [], examples: [] },
    final_placement: {}
  }, config: {}, rows: [], faultPlan: [] };

  const LEGACY_A = { summary: {
    strategy: 'A', seed: 42, nodes: 10, duration_s: 300, acked: 7200, attempts: 7200,
    verification: { sampled_pixels: 1000, checked_nodes: [1,2,3], missing: 0,
      read_failures: [], examples: [] },
    final_placement: {}
  }, config: {}, rows: [], faultPlan: [] };

  // ---- 1. new B profile: dual checkpoints parse --------------------------
  {
    const v = getVerificationStages(NEW_B.summary);
    eq('1a immediate.missing', v.immediate.missing, 189);
    eq('1a immediate.sampled', v.immediate.sampled_pixels, 1500);
    eq('1a immediate.checked', v.immediate.checked_nodes, [1,2,3]);
    eq('1b afterSettle.missing', v.afterSettle.missing, 0);
    eq('1b afterSettle.elapsed', v.afterSettle.elapsed_since_writes_s, 60.4);
    eq('1c legacy alias not a third event', v.legacyFinal, null);
    eq('1d comparison.same_sample', v.comparison.same_sample, true);
    eq('1d comparison.requested_settle_s', v.comparison.requested_settle_s, 60);
    const nr = netReduction(v);
    eq('1e netReduction paired', nr, { value: 189, paired: true });
    pass('1. new B profile: dual checkpoints parse (189 → 0, alias ignored)');
  }

  // ---- 2. legacy A profile: only verification -> legacy final -------------
  {
    const v = getVerificationStages(LEGACY_A.summary);
    eq('2a immediate absent', v.immediate, null);
    eq('2b afterSettle absent', v.afterSettle, null);
    eq('2c legacyFinal.missing', v.legacyFinal.missing, 0);
    eq('2d no paired reduction', netReduction(v), null);
    eq('2e missing text for absent stage', verifMissingText(v.immediate), 'Not recorded');
    eq('2f legacy shows its real value', verifMissingText(v.legacyFinal), '0');
    pass('2. legacy A profile: Final verification (legacy) = 0, immediate Not recorded');
  }

  // ---- 3. A/B mix compares without errors / duplication / zero-faking ----
  {
    const pB = normalize(NEW_B, 'B_10_seed43_timeline_v2');
    const pA = normalize(LEGACY_A, 'A_10_seed42');
    ok('3a raw summary kept unchanged', pB.summary.verification_immediate.missing === 189
       && pB.summary.verification.missing === 0 && pB.summary.verification_comparison.net_mismatch_reduction === 189);
    const dB = verificationData(pB), dA = verificationData(pA);
    eq('3b B bars', dB.bars.map(b => b.kind), ['immediate', 'settle']);
    eq('3c B labels use elapsed times', dB.bars.map(b => b.label),
       ['After workload (+1.2s)', 'After recovery (+60.4s)']);
    eq('3d B net', [dB.net, dB.paired], [189, true]);
    eq('3e A bars', dA.bars.map(b => b.kind), ['legacy']);
    eq('3f A bar label', dA.bars[0].label, 'Final verification (legacy)');
    eq('3g A net none', [dA.net, dA.paired], [null, false]);
    eq('3h A immediate text', verifMissingText(dA.stages.immediate), 'Not recorded');
    eq('3i no duplicated legacy-as-immediate', dA.stages.legacyFinal.missing, 0);
    pass('3. A/B compare: new + legacy coexist, checkpoints stay separate');
  }

  // ---- 4. read failures must warn ----------------------------------------
  {
    const sum = { verification_immediate: { sampled_pixels: 1500, checked_nodes: [1,2,3],
                   missing: 0, read_failures: [{ node: 2, error: 'timeout' }] },
                  verification_after_settle: { sampled_pixels: 1500, checked_nodes: [1,2,3],
                   missing: 0, read_failures: [] } };
    const w = stageWarnings(getVerificationStages(sum).immediate, 10, 'Immediate check');
    ok('4a warns about read failures', w.some(x => /reader-snapshot read/.test(x)));
    ok('4b no false pass: missing===0 alone is not enough', w.length >= 1);
    pass('4. read failures with missing=0 still warn (no PASS badge)');
  }

  // ---- 5. zero sample must warn ------------------------------------------
  {
    const sum = { verification_immediate: { sampled_pixels: 0, checked_nodes: [1,2,3],
                   missing: 0, read_failures: [] } };
    const w = stageWarnings(getVerificationStages(sum).immediate, 10, 'Immediate check');
    ok('5a zero-sample warning', w.some(x => /zero pixels sampled/.test(x)));
    pass('5. zero sampled_pixels warns instead of showing success');
  }

  // ---- 6. incomplete reader coverage warns --------------------------------
  {
    const sum = { verification_after_settle: { sampled_pixels: 1500, checked_nodes: [1,2],
                   missing: 0, read_failures: [] } };
    const w = stageWarnings(getVerificationStages(sum).afterSettle, 10, 'After recovery');
    ok('6a coverage warning', w.some(x => /2 of 10 nodes/.test(x)));
    const none = stageWarnings(getVerificationStages(sum).afterSettle, 2, 'After recovery');
    ok('6b full coverage is silent', !none.some(x => /coverage incomplete/.test(x)));
    pass('6. incomplete reader coverage warns');
  }

  // ---- 7. invalid / missing numbers -> N/A (never zero) -------------------
  {
    for (const bad of ['abc', null, undefined, -5, '']) {
      const v = getVerificationStages({ verification_immediate: { sampled_pixels: 1500,
        checked_nodes: [1,2,3], missing: bad } });
      eq('7a invalid missing stays null for ' + JSON.stringify(bad), v.immediate.missing, null);
      eq('7b shows N/A, not 0, for ' + JSON.stringify(bad), verifMissingText(v.immediate), 'N/A');
    }
    const v = getVerificationStages({ verification_after_settle: { missing: 0 } });
    eq('7c zero is preserved as a valid value', v.afterSettle.missing, 0);
    eq('7d zero displays as 0', verifMissingText(v.afterSettle), '0');
    eq('7e null elapsed never becomes 0s',
       getVerificationStages({ verification_immediate: { elapsed_since_writes_s: null } }).immediate.elapsed_since_writes_s, null);
    const nothing = getVerificationStages(undefined);
    eq('7f missing summary is safe', [nothing.immediate, nothing.afterSettle, nothing.legacyFinal, nothing.comparison],
       [null, null, null, null]);
    pass('7. missing/invalid numbers show N/A — zero stays reserved for real zeros');
  }

  // ---- 8. after_settle absent but verification present -> legacy ----------
  {
    const v = getVerificationStages({ verification_immediate: { sampled_pixels: 100,
      checked_nodes: [1], missing: 5 }, verification: { sampled_pixels: 100,
      checked_nodes: [1], missing: 2 } });
    eq('8a immediate parsed', v.immediate.missing, 5);
    eq('8b verification promoted to legacy final', v.legacyFinal.missing, 2);
    ok('8c no invented after-settle stage', v.afterSettle === null);
    pass('8. verification without verification_after_settle -> legacy final');
  }

  // ---- 9. same_sample false/absent: no paired claim -----------------------
  {
    const v = getVerificationStages({ verification_immediate: { missing: 9 },
      verification_after_settle: { missing: 4 },
      verification_comparison: { same_sample: false } });
    const nr = netReduction(v);
    eq('9a unpaired diff still computable', nr, { value: 5, paired: false });
    const vAbsent = getVerificationStages({ verification_immediate: { missing: 9 },
      verification_after_settle: { missing: 4 } });
    eq('9b absent comparison -> unpaired', netReduction(vAbsent), { value: 5, paired: false });
    eq('9c legacy alone -> no reduction', netReduction(getVerificationStages(LEGACY_A.summary)), null);
    pass('9. net reduction claimed as paired only when same_sample is true');
  }

  // ---- 10. settle label fallbacks ----------------------------------------
  {
    const cmp = { requested_settle_s: 60, same_sample: true };
    eq('10a requested settle used when elapsed absent',
       settleLabel({ elapsed_since_writes_s: null, missing: 0 }, cmp), 'After recovery (≥60s requested)');
    eq('10b elapsed preferred over requested',
       settleLabel({ elapsed_since_writes_s: 60.4, missing: 0 }, cmp), 'After recovery (+60.4s)');
    eq('10c bare label', settleLabel({ missing: 0 }, null), 'After recovery');
    eq('10d workload label', workloadLabel({ elapsed_since_writes_s: 1.2 }), 'After workload (+1.2s)');
    pass('10. checkpoint labels use recorded elapsed, else requested settle — never invented');
  }

  // ---- 11. charts never substitute zero for missing -----------------------
  {
    const d = verificationData(normalize({ summary: { verification_immediate: { missing: null,
      sampled_pixels: 1500, checked_nodes: [1,2,3] } }, config: {}, rows: [] }, 'x'));
    ok('11a unrecorded count is excluded from plotted bars',
       d.bars.filter(b => b.missing != null).length === 0);
    pass('11. unrecorded counts plot as no bar, not as zero');
  }

  console.log('ALL VERIFICATION TESTS PASS');
})();`, ctx);
