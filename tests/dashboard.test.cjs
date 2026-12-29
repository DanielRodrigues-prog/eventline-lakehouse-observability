// Test the generated report's browser-independent JS rendering with a minimal
// DOM contract, not a substitute for visual browser or accessibility testing.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');

const report = process.env.DASHBOARD_PATH || path.join(__dirname, '..', 'docs/index.html');
const html = fs.readFileSync(report, 'utf8');
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
function mount() {
  const elements = {};
  function element() {
    return {
      innerHTML: '', textContent: '', value: 'all', options: [], listeners: {},
      classList: { added: [], add(x) { this.added.push(x); } },
      append(v) { this.options.push(v); },
      addEventListener(key, fn) { this.listeners[key] = fn; },
    };
  }
  const document = {
    querySelector(key) { return elements[key] ??= element(); },
    createElement() { return element(); },
  };
  vm.runInNewContext(script, { document });
  return elements;
}
test('reconciled dashboard renders business and pipeline cards', () => {
  const e = mount();
  assert.match(e['#reconcile'].textContent, /Reconciliation passed/);
  assert.match(e['#businessCards'].innerHTML, /Booked revenue/);
  assert.match(e['#pipelineCards'].innerHTML, /Quarantined/);
  assert.match(e['#runRows'].innerHTML, /skipped/);
  assert.match(e['#funnel'].innerHTML, /Silver/);
});
test('channel and region filters update business view', () => {
  const e = mount();
  const unfiltered = e['#businessCards'].innerHTML;
  assert.ok(e['#channel'].options.length > 0);
  assert.ok(e['#region'].options.length > 0);
  e['#channel'].value = e['#channel'].options[0].value;
  e['#channel'].listeners.change();
  assert.notEqual(e['#businessCards'].innerHTML, unfiltered);
  assert.match(e['#dailyChart'].innerHTML, /<svg/);
  e['#region'].value = '__no_such_region__';
  e['#region'].listeners.change();
  assert.match(e['#dailyChart'].innerHTML, /No records/);
});
test('embedded JSON cannot terminate the script with a batch name', () => {
  // The Python renderer escapes markup from serialized data. The only
  // actual closing script tag should be the template's own.
  assert.equal((html.match(/<\/script>/gi)||[]).length,1);
  assert.doesNotMatch(script, /\/\*__REPORT_DATA__\*\//);
});

test('incident queue and status filter expose actionable runs', () => {
  const e = mount();
  assert.match(e['#incidentQueue'].innerHTML, /REVIEW|No actionable runs/);
  e['#runFilter'].value = 'skipped';
  e['#runFilter'].listeners.change();
  assert.match(e['#runRows'].innerHTML, /skipped/);
  assert.doesNotMatch(e['#runRows'].innerHTML, /pill warning/);
  assert.match(e['#runScope'].textContent, /of .*run attempts/);
});
