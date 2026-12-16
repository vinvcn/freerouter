const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const install = fs.readFileSync(0, 'utf8');
let nextId = 0;
const native = new Map();
const context = {
  // Node does not supply a script filename to Error.stack in a bare VM context.
  // Model the browser's captured requester stack explicitly for both paths.
  Error: class {
    constructor() { this.stack = context.requestSource || ''; }
  },
  document: {querySelectorAll: () => []},
  requestAnimationFrame(callback) {
    const id = ++nextId;
    native.set(id, callback);
    return id;
  },
  cancelAnimationFrame(id) { native.delete(id); },
};
context.window = context;
const originalRequest = context.requestAnimationFrame;
const originalCancel = context.cancelAnimationFrame;
vm.createContext(context);
vm.runInContext(install, context);
const state = () => context.__nebulaRafControl.state();
function step(id) {
  const callback = native.get(id);
  assert.equal(typeof callback, 'function');
  native.delete(id);
  callback(100);
}
function requestNebula(callback) {
  context.requestSource = 'at https://build.nvidia.com/_next/static/chunks/2byb0u2k1gvgd.js:1:16427';
  try { return context.requestAnimationFrame(callback); }
  finally { context.requestSource = ''; }
}
function requestLegacy(callback) {
  context.requestSource = 'at https://build.nvidia.com/_next/static/chunks/2pu-5ges11duc.js:1:16092';
  try { return context.requestAnimationFrame(callback); }
  finally { context.requestSource = ''; }
}
function requestCurrent(callback) {
  context.requestSource = 'at https://build.nvidia.com/_next/static/chunks/0zm327vdmyxvy.js:1:8000';
  try { return context.requestAnimationFrame(callback); }
  finally { context.requestSource = ''; }
}
function requestHk05(callback) {
  context.requestSource = 'at https://build.nvidia.com/_next/static/chunks/1-6pvhbnk6lq-.js:1:8000';
  try { return context.requestAnimationFrame(callback); }
  finally { context.requestSource = ''; }
}
function requestHk05Current(callback) {
  context.requestSource = 'at https://build.nvidia.com/_next/static/chunks/42fbteaand2v2.js:1:6046';
  try { return context.requestAnimationFrame(callback); }
  finally { context.requestSource = ''; }
}
function requestLatest(callback) {
  context.requestSource = 'at https://build.nvidia.com/_next/static/chunks/27ux9loe0rq5z.js:1:8594';
  try { return context.requestAnimationFrame(callback); }
  finally { context.requestSource = ''; }
}
function requestOther(callback) {
  context.requestSource = 'at https://example.invalid/other.js:1:1';
  try { return context.requestAnimationFrame(callback); }
  finally { context.requestSource = ''; }
}

let targetFrames = 0;
let otherFrames = 0;
const targetId = requestNebula(() => {
  targetFrames++;
  requestNebula(() => { targetFrames++; });
});
const otherId = requestOther(() => {
  otherFrames++;
  requestOther(() => { otherFrames++; });
});
assert.equal(native.size, 2);
step(targetId);
step(otherId);
assert.equal(targetFrames, 1);
assert.equal(otherFrames, 1);

// Tabs opened before the site redeploy retain the exact old chunk. Match that
// known migration source, but keep the state explicit rather than relabeling it.
let legacyFrames = 0;
const legacyId = requestLegacy(() => { legacyFrames++; });
step(legacyId);
assert.equal(legacyFrames, 1);
assert.equal(state().chunkSource, 'chunks/2pu-5ges11duc.js');
assert.equal(state().legacyNebulaRequests, 1);
assert.equal(state().legacyNebulaCallbacks, 1);

const pause = context.__nebulaRafControl.pause();
assert.equal(pause.cancelled, 1);
assert.equal(state().pendingNebula, 1);
assert.equal(state().pendingNativeNebula, 0);
assert.equal(native.size, 1);
assert.equal(context.__nebulaRafControl.pause().alreadyPaused, true);

// Exercise the actual unrelated probe through the wrapper while paused.
let externalFrames = 0;
requestOther(() => {
  externalFrames++;
  requestOther(() => { externalFrames++; });
});
for (const id of [...native.keys()]) step(id);
assert(externalFrames >= 1);
assert.equal(targetFrames, 1);
assert.equal(requestNebula(() => { targetFrames++; }), 0);
assert.equal(state().pausedRequests, 1);
assert.equal(state().pendingNebula, 2);
context.cancelAnimationFrame(0); // A page cancellation of 0 cannot drop the held callback.

const resume = context.__nebulaRafControl.resume();
assert.equal(resume.scheduled, 2);
assert.equal(state().pendingNativeNebula, 2);
assert.equal(context.__nebulaRafControl.resume().resumed, false);
for (const id of [...native.keys()]) {
  if (state().pendingNativeNebula && native.has(id)) step(id);
}
assert.equal(targetFrames, 3);

// External cancellation of a real target ID removes its saved callback too.
let cancelledFrames = 0;
const cancelledId = requestNebula(() => { cancelledFrames++; });
context.cancelAnimationFrame(cancelledId);
assert.equal(state().nebulaCancels, 1);
assert.equal(native.has(cancelledId), false);
context.__nebulaRafControl.pause();
context.__nebulaRafControl.resume();
assert.equal(cancelledFrames, 0);

// The current compact Nebula build has the same rAF/cancel ownership. Pause it
// without affecting unrelated callbacks that must stay native.
let currentFrames = 0;
requestCurrent(() => { currentFrames++; });
const beforeCurrentPause = state().otherCallbacks;
context.__nebulaRafControl.pause();
for (const id of [...native.keys()]) step(id);
assert.equal(currentFrames, 0);
assert.equal(state().chunkSource, 'chunks/0zm327vdmyxvy.js');
assert.equal(state().legacyNebulaRequests, 1);
requestOther(() => {});
for (const id of [...native.keys()]) step(id);
assert(state().otherCallbacks > beforeCurrentPause);
context.__nebulaRafControl.resume();

// The observed hk05 site update is compatible: pause its callbacks just like
// the other known builds, while retaining the new source in health evidence.
let hk05Frames = 0;
requestHk05(() => { hk05Frames++; });
context.__nebulaRafControl.pause();
for (const id of [...native.keys()]) step(id);
assert.equal(hk05Frames, 0);
assert.equal(state().chunkSource, 'chunks/1-6pvhbnk6lq-.js');
context.__nebulaRafControl.resume();

// The reloaded hk05 page has the same rAF ownership as the known compact
// build, verified from its mounted script source. Preserve legacy support too.
let hk05CurrentFrames = 0;
requestHk05Current(() => { hk05CurrentFrames++; });
context.__nebulaRafControl.pause();
for (const id of [...native.keys()]) step(id);
assert.equal(hk05CurrentFrames, 0);
assert.equal(state().chunkSource, 'chunks/42fbteaand2v2.js');
context.__nebulaRafControl.resume();

// The verified current site chunk owns the same native rAF/cancel loop.
let latestFrames = 0;
const beforeLatestPending = state().pendingNebula;
requestLatest(() => { latestFrames++; });
context.__nebulaRafControl.pause();
for (const id of [...native.keys()]) step(id);
assert.equal(latestFrames, 0);
assert.equal(state().chunkSource, 'chunks/27ux9loe0rq5z.js');
assert.equal(state().pendingNebula, beforeLatestPending + 1);
context.__nebulaRafControl.resume();

// Unknown chunks fail open and are never retained by the targeted pause.
const beforeUnknownPause = state().otherCallbacks;
requestOther(() => {});
context.__nebulaRafControl.pause();
for (const id of [...native.keys()]) step(id);
assert(state().otherCallbacks > beforeUnknownPause);

// Restore hands back native APIs and schedules held callbacks, without a
// leftover controller or a duplicate animation chain.
context.__nebulaRafControl.resume();
let restoredFrames = 0;
requestNebula(() => { restoredFrames++; });
context.__nebulaRafControl.pause();
const restore = context.__nebulaRafControl.restore();
assert.equal(restore.restored, true);
assert.equal(context.__nebulaRafControl, undefined);
assert.equal(context.requestAnimationFrame, originalRequest);
assert.equal(context.cancelAnimationFrame, originalCancel);
for (const id of [...native.keys()]) step(id);
assert.equal(restoredFrames, 1);
console.log('Nebula rAF controller: all assertions passed');
