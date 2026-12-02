'use strict';
// Node test for the dashboard's replication-timeline logic.
// Loads app.js in a VM (DOM code is guarded) and exercises the pure
// functions against real experiment CSVs when the repo is present.
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const assert = require('assert');

const ROOT = path.join(__dirname, '..', '..', '..', '..', 'wsl.localhost', 'Ubuntu', 'home', 'phuhuutin', 'projects', 'p2place');
let repo = fs.existsSync(ROOT) ? ROOT : '/home/phuhuutin/projects/p2place';
const csvAFile = path.join(repo, 'experiments', 'results', 'TL_smoke_A', 'replication_summary.csv');
const hasRepo = fs.existsSync(csvAFile);

const code = fs.readFileSync(path.join(__dirname, 'app.js'), 'utf8');
let csvA = '', eventsA = '', nodeB = '';
if (hasRepo) {
  csvA = fs.readFileSync(csvAFile, 'utf8');
  eventsA = fs.readFileSync(path.join(repo, 'experiments', 'results',
                                      'TL_smoke_A', 'region_replication_events.csv'), 'utf8');
  nodeB = fs.readFileSync(path.join(repo, 'experiments', 'results',
                                    'TL_smoke_B', 'node_replication_timeline.csv'), 'utf8');
}
const ctx = { console, crypto: require('crypto').webcrypto, Number, String,
              Array, Object, JSON, Math, Set, Date, Map, Promise,
              setTimeout, clearTimeout, URL, Blob, csvA, eventsA, nodeB };
vm.createContext(ctx);
vm.runInContext(code, ctx);

// ---- synthetic regionTimeline checks -------------------------------------
vm.runInContext(`
(() => {
  const ev = [];
  for (let r = 0; r < 256; r++) ev.push({t: -5, region: r, newN: 2});
  ev.push({t: 10, region: 0, oldN: 2, newN: 4});
  ev.push({t: 20, region: 0, oldN: 4, newN: 3});
  const rt = regionTimeline(ev, 40, 4); // bucket centers: 5, 15, 25, 35
  if (rt.grid.length !== 256) throw new Error('grid must have 256 regions');
  if (rt.grid[0][0] !== 2) throw new Error('region 0 must start at N2 (t=5)');
  if (rt.grid[0][1] !== 4) throw new Error('N4 change at t=10 must apply by t=15');
  if (rt.grid[0][2] !== 3) throw new Error('N3 change at t=20 must apply by t=25');
  if (rt.grid[0][3] !== 3) throw new Error('region 0 must stay N3 at t=35');
  if (rt.grid[5][3] !== 2) throw new Error('region 5 stays N2');
  const st = regionStep(ev, 0, 40);
  if (st.X.length !== st.Y.length || st.X.length < 2) throw new Error('bad step chart');
  if (st.Y[st.Y.length - 1] !== 3) throw new Error('final N must be 3');
})();`, ctx);
console.log('PASS: synthetic regionTimeline / regionStep reconstruction');

// ---- real CSV parsing + invariants (only when the repo is mounted) -------
if (hasRepo) {
  vm.runInContext(`
  (() => {
    const rows = csvParse(csvA);
    if (rows.length !== 26) throw new Error('expected 26 cluster samples, got ' + rows.length);
    for (const r of rows) {
      if (Number(r.n2_regions) + Number(r.n3_regions) + Number(r.n4_regions) !== 256)
        throw new Error('n2+n3+n4 != 256');
      if (Number(r.n3_regions) !== 256)
        throw new Error('Strategy A must stay N3');
    }
  })();`, ctx);
  console.log('PASS: real TL_smoke_A replication_summary.csv (26 samples, A stays N3)');

  vm.runInContext(`
  (() => {
    const rows = csvParse(eventsA);
    const initials = rows.filter(r => r.event_type === 'initial');
    const placements = rows.filter(r => r.event_type === 'placement_change');
    const changes = rows.filter(r => r.event_type === 'n_change');
    if (initials.length !== 256) throw new Error('A must emit 256 initial rows, got ' + initials.length);
    if (!placements.length) throw new Error('A must emit placement events');
    if (changes.length) throw new Error('A must emit no n_change rows');
  })();`, ctx);
  console.log('PASS: real TL_smoke_A region_replication_events.csv '
              + '(256 initial + placement events, no n_change)');

  vm.runInContext(`
  (() => {
    const rows = csvParse(nodeB);
    const t0 = rows.filter(r => Number(r.time_s) === 0);
    if (t0.length !== 10) throw new Error('expected 10 node rows at t=0, got ' + t0.length);
    for (const r of t0) {
      if (!(r.membership_state === 'member' || r.membership_state === 'unknown'))
        throw new Error('unexpected membership_state: ' + r.membership_state);
    }
  })();`, ctx);
  console.log('PASS: real TL_smoke_B node_replication_timeline.csv (10 nodes at t=0)');
} else {
  console.log('SKIP: real-CSV checks — experiment repo not found at ' + repo
              + ' (synthetic checks above still ran)');
}

console.log('ALL DASHBOARD TESTS PASS');
