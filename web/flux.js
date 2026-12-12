"use strict";
/* FluxDB visualiser — vanilla JS, zero external resources.
   Simulates the engine's policy (see CONTRACT.md):
     temp  = exp(-age_s / tau) + min(heat, 1)
     score = overlap_ratio * mean(temp)   for adjacent segment pairs
     merge best pair when score >= 0.25 (background run once 4+ segments)
   Point reads: memtable -> segments newest-to-oldest, bloom-gated,
   learned-index prediction + bounded scan inside the error window. */

var KEY_MAX = 999;
var FLUSH_AT = 36;          /* memtable records that trigger a seal */
var WRITES_PER_TICK = 6;
var TICK_SECONDS = 2;       /* simulated seconds per tick */
var TAU_SECONDS = 28;       /* decay tau, scaled down so decay is visible */
var MERGE_THRESHOLD = 0.25; /* contract threshold */
var AUTO_COMPACT_MIN_SEGMENTS = 4;
var MAX_SEGMENTS_GUARD = 10;
var FRAME_BYTES = 40;       /* approximate on-disk frame size for offsets */
var REDUCED_MOTION = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

/* ---------------- deterministic RNG (mulberry32) ---------------- */
function makeRng(seed) {
  var a = seed >>> 0;
  return function () {
    a |= 0; a = (a + 0x6D2B79F5) | 0;
    var t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/* ---------------- state ---------------- */
var state = null;
function freshState(seed, preset) {
  return {
    seed: seed, preset: preset, rng: makeRng(seed),
    simSeconds: 0, tickCount: 0, seq: 0, nextSegmentId: 1,
    memtable: new Map(),          /* key -> {value, deleted} */
    segments: [],                 /* oldest -> newest */
    recentWrites: [],
    archiveCursor: 0,
    puts: 0, gets: 0, deletes: 0,
    bloomProbes: 0, bloomSkips: 0,
    compactions: 0, recordsCompacted: 0,
    playing: false, speed: 1, timer: null, busy: false, prerunning: false,
    lastProbe: null, newSegmentId: null, mergingIds: []
  };
}

function fmtKey(k) { return "k" + String(k).padStart(3, "0"); }
function $(id) { return document.getElementById(id); }
function clamp(v, lo, hi) { return Math.max(lo, Math.min(hi, v)); }

/* ---------------- segment model ---------------- */
function temperature(seg, now) {
  var age = Math.max(0, now - seg.createdAt);
  return Math.exp(-age / TAU_SECONDS) + Math.min(seg.heat, 1.0);
}
function tempLabel(t) {
  if (t >= 1.05) return "HOT";
  if (t >= 0.65) return "WARM";
  if (t >= 0.35) return "COOL";
  return "COLD";
}
function segRange(seg) {
  var keys = seg.sortedKeys;
  return { min: keys[0], max: keys[keys.length - 1] };
}
function overlapRatio(a, b) {
  var ra = segRange(a), rb = segRange(b);
  var lo = Math.max(ra.min, rb.min), hi = Math.min(ra.max, rb.max);
  if (hi < lo) return 0;
  var smaller = Math.min(ra.max - ra.min, rb.max - rb.min);
  if (smaller <= 0) return 1;
  return clamp((hi - lo) / smaller, 0, 1);
}

/* Bloom filter: double hashing, 10 bits/key, k = round(10*ln2) = 7. */
function bloomHashes(key, bits, k) {
  var h1 = (Math.imul(key + 1, 2654435761) >>> 0);
  var h2 = (Math.imul(key + 0x9e37, 2246822519) >>> 0) | 1;
  var out = [];
  for (var i = 0; i < k; i++) out.push(((h1 + i * h2) >>> 0) % bits);
  return out;
}
function buildBloom(keys) {
  var bits = Math.max(64, keys.length * 10), k = 7;
  var data = new Uint8Array(Math.ceil(bits / 8));
  keys.forEach(function (key) {
    bloomHashes(key, bits, k).forEach(function (b) { data[b >> 3] |= (1 << (b & 7)); });
  });
  return { bits: bits, k: k, data: data };
}
function bloomMaybe(bloom, key) {
  return bloomHashes(key, bloom.bits, bloom.k).every(function (b) {
    return (bloom.data[b >> 3] >> (b & 7)) & 1;
  });
}

/* Learned index: piecewise-linear key -> rank, pieces of ~12 records.
   Prediction carries a measured error bound; the scan is bounded by it. */
function buildLearned(sortedKeys) {
  var pieces = [], size = 12;
  for (var i = 0; i < sortedKeys.length; i += size) {
    var chunk = sortedKeys.slice(i, i + size);
    var firstKey = chunk[0], lastKey = chunk[chunk.length - 1];
    var slope = lastKey > firstKey ? (chunk.length - 1) / (lastKey - firstKey) : 0;
    var maxErr = 2;
    chunk.forEach(function (key, j) {
      var predicted = Math.round(slope * (key - firstKey));
      maxErr = Math.max(maxErr, Math.abs(predicted - j));
    });
    pieces.push({ firstKey: firstKey, lastKey: lastKey, firstRank: i, slope: slope, maxError: maxErr });
  }
  return pieces;
}
function learnedPredict(seg, key) {
  var pieces = seg.learned, piece = pieces[pieces.length - 1];
  for (var i = 0; i < pieces.length; i++) {
    if (key <= pieces[i].lastKey || i === pieces.length - 1) { piece = pieces[i]; break; }
  }
  var rank = piece.firstRank + Math.round(piece.slope * (key - piece.firstKey));
  rank = clamp(rank, 0, seg.sortedKeys.length - 1);
  return { rank: rank, offset: rank * FRAME_BYTES, error: piece.maxError, pieces: pieces.length };
}

function makeSegment(records, heat) {
  var sortedKeys = Array.from(records.keys()).sort(function (a, b) { return a - b; });
  return {
    id: state.nextSegmentId++, records: records, sortedKeys: sortedKeys,
    createdAt: state.simSeconds, heat: heat || 0,
    bloom: buildBloom(sortedKeys), learned: buildLearned(sortedKeys),
    tombstones: sortedKeys.filter(function (k) { return records.get(k).deleted; }).length
  };
}

/* ---------------- engine operations (simulated) ---------------- */
function doPut(key, quiet) {
  state.seq++;
  var overwrite = state.memtable.has(key) ||
    state.segments.some(function (s) { return s.records.has(key) && !s.records.get(key).deleted; });
  state.memtable.set(key, { value: "v" + state.seq, deleted: false });
  state.puts++;
  pushRecent(key, overwrite ? "overwrite" : "put");
  if (!quiet) setStatus("PUT " + fmtKey(key) + " → active.log + memtable" + (overwrite ? " (overwrite; stale version remains in older segment)" : ""));
  maybeAutoFlush();
}
function doDelete(key) {
  state.memtable.set(key, { value: null, deleted: true });
  state.deletes++;
  pushRecent(key, "delete");
  setStatus("DELETE " + fmtKey(key) + " → tombstone in active.log; older versions are suppressed, not erased.");
  maybeAutoFlush();
}
function pushRecent(key, kind) {
  state.recentWrites.unshift({ key: key, kind: kind });
  state.recentWrites = state.recentWrites.slice(0, 10);
}
function maybeAutoFlush() {
  if (state.memtable.size >= FLUSH_AT) flush("memtable reached " + FLUSH_AT + " records");
}
function flush(reason) {
  if (state.memtable.size === 0) {
    setStatus("Flush requested but the memtable is empty — nothing to seal.", true);
    return null;
  }
  var seg = makeSegment(new Map(state.memtable), 0);
  state.memtable.clear();
  state.segments.push(seg);
  state.newSegmentId = seg.id;
  var r = segRange(seg);
  logEvent("flush", "FLUSH sealed seg-" + padId(seg.id) + " · " + seg.sortedKeys.length +
    " records · " + fmtKey(r.min) + "–" + fmtKey(r.max) + " (" + reason + "); active.log truncated");
  setStatus("Flushed: seg-" + padId(seg.id) + " sealed (" + seg.sortedKeys.length + " sorted records, bloom " +
    seg.bloom.bits + " bits, " + seg.learned.length + " learned-index pieces).");
  renderAll();
  maybeAutoCompact();
  return seg;
}
function padId(id) { return String(id).padStart(6, "0"); }

function candidatePairs() {
  var pairs = [];
  for (var i = 0; i + 1 < state.segments.length; i++) {
    var a = state.segments[i], b = state.segments[i + 1];
    var overlap = overlapRatio(a, b);
    var meanTemp = (temperature(a, state.simSeconds) + temperature(b, state.simSeconds)) / 2;
    pairs.push({ a: a, b: b, index: i, overlap: overlap, meanTemp: meanTemp, score: overlap * meanTemp });
  }
  return pairs;
}
function bestPair() {
  var pairs = candidatePairs();
  if (!pairs.length) return null;
  return pairs.reduce(function (best, p) { return p.score > best.score ? p : best; });
}

function compact(force) {
  if (state.busy && !state.prerunning) return;
  if (state.segments.length < 2) {
    setStatus("Compact requested but fewer than two segments exist — nothing to merge.", true);
    return;
  }
  var merging, reason;
  if (force) {
    merging = state.segments.slice();
    reason = "forced merge of all " + merging.length + " segments";
  } else {
    var best = bestPair();
    if (!best || best.score < MERGE_THRESHOLD) {
      var s = best ? best.score.toFixed(2) : "—";
      logEvent("compact", "COMPACT refused by policy · best score " + s + " < " + MERGE_THRESHOLD +
        " · cold/disjoint segments left alone");
      setStatus("Flux policy refused: best pair score " + s + " is below the " + MERGE_THRESHOLD +
        " threshold. Tick “Force merge all” to override.", true);
      renderAll();
      return;
    }
    merging = [best.a, best.b];
    reason = "score " + best.score.toFixed(2) + " = overlap " + best.overlap.toFixed(2) +
      " × mean temp " + best.meanTemp.toFixed(2);
  }
  runMerge(merging, reason);
}

function runMerge(merging, reason) {
  var apply = function () {
    var merged = new Map(), recordsIn = 0;
    merging.forEach(function (seg) {           /* oldest first: newest wins */
      recordsIn += seg.sortedKeys.length;
      seg.sortedKeys.forEach(function (k) { merged.set(k, seg.records.get(k)); });
    });
    var dropTombstones = merging.indexOf(state.segments[0]) !== -1;
    var dropped = 0;
    if (dropTombstones) {
      Array.from(merged.keys()).forEach(function (k) {
        if (merged.get(k).deleted) { merged.delete(k); dropped++; }
      });
    }
    var meanHeat = merging.reduce(function (s, seg) { return s + seg.heat; }, 0) / merging.length;
    var insertAt = state.segments.indexOf(merging[0]);
    var fresh = merged.size ? makeSegment(merged, meanHeat) : null;
    state.segments = state.segments.filter(function (s) { return merging.indexOf(s) === -1; });
    if (fresh) state.segments.splice(insertAt, 0, fresh);
    state.compactions++;
    state.recordsCompacted += recordsIn;
    state.mergingIds = [];
    state.newSegmentId = fresh ? fresh.id : null;
    logEvent("compact", "COMPACT " + merging.map(function (s) { return "seg-" + padId(s.id); }).join(" + ") +
      " → " + (fresh ? "seg-" + padId(fresh.id) : "∅") + " · " + recordsIn + " → " + merged.size +
      " records" + (dropped ? " · " + dropped + " tombstone(s) dropped" : "") + " · " + reason);
    setStatus("Compacted " + merging.length + " segments → " + (fresh ? "seg-" + padId(fresh.id) : "nothing") +
      " (" + recordsIn + " → " + merged.size + " records; " + reason + ").");
    state.busy = false;
    renderAll();
  };
  if (REDUCED_MOTION || state.prerunning) { apply(); return; }
  state.busy = true;
  state.mergingIds = merging.map(function (s) { return s.id; });
  renderSegments();
  setTimeout(apply, 620 / state.speed);
}

function maybeAutoCompact() {
  if (state.segments.length >= MAX_SEGMENTS_GUARD) {
    runMerge(state.segments.slice(0, 2), "segment-count guard (" + MAX_SEGMENTS_GUARD + "+ segments)");
    return;
  }
  if (state.segments.length < AUTO_COMPACT_MIN_SEGMENTS) return;
  var best = bestPair();
  if (best && best.score >= MERGE_THRESHOLD) {
    runMerge([best.a, best.b], "background flux compaction · score " + best.score.toFixed(2) +
      " = overlap " + best.overlap.toFixed(2) + " × mean temp " + best.meanTemp.toFixed(2));
  }
}

/* Point read with full probe trace. */
function doGet(key, animate) {
  state.gets++;
  var steps = [], result = null, resultWhere = null;

  if (state.memtable.has(key)) {
    var m = state.memtable.get(key);
    steps.push({ kind: m.deleted ? "miss" : "hit", segId: null,
      title: "memtable",
      verdict: m.deleted ? "TOMBSTONE" : "HIT",
      detail: m.deleted ? "newest version is a delete — read stops here"
                        : "value " + m.value + " · newest version, no segment probed" });
    result = m.deleted ? null : m.value; resultWhere = "memtable";
  } else {
    steps.push({ kind: "skip", segId: null, title: "memtable", verdict: "MISS",
      detail: "key not in memtable — probing segments newest → oldest" });
    for (var i = state.segments.length - 1; i >= 0; i--) {
      var seg = state.segments[i];
      state.bloomProbes++;
      if (!bloomMaybe(seg.bloom, key)) {
        state.bloomSkips++;
        steps.push({ kind: "skip", segId: seg.id, title: "seg-" + padId(seg.id), verdict: "BLOOM SKIP",
          detail: "bloom filter says definitely absent · no disk read, no heat added" });
        continue;
      }
      seg.heat += 0.12;
      var pred = learnedPredict(seg, key);
      var lo = Math.max(0, pred.rank - pred.error), hi = Math.min(seg.sortedKeys.length - 1, pred.rank + pred.error);
      var scanned = 0, foundAt = -1;
      for (var r = lo; r <= hi; r++) {
        scanned++;
        if (seg.sortedKeys[r] === key) { foundAt = r; break; }
        if (seg.sortedKeys[r] > key) break;
      }
      if (foundAt !== -1) {
        var rec = seg.records.get(key);
        steps.push({ kind: rec.deleted ? "miss" : "hit", segId: seg.id, title: "seg-" + padId(seg.id),
          verdict: rec.deleted ? "TOMBSTONE" : "HIT",
          detail: "bloom maybe → learned index predicted rank " + pred.rank + " (offset ≈" + pred.offset +
            " B, ±" + pred.error + " records) → bounded scan of " + scanned + " frame(s) found rank " + foundAt +
            (rec.deleted ? " · delete wins" : " · value " + rec.value) + " · heat +0.12" });
        result = rec.deleted ? null : rec.value; resultWhere = "seg-" + padId(seg.id);
        break;
      }
      steps.push({ kind: "miss", segId: seg.id, title: "seg-" + padId(seg.id), verdict: "FALSE POSITIVE",
        detail: "bloom maybe → predicted rank " + pred.rank + " (offset ≈" + pred.offset + " B, ±" + pred.error +
          ") → bounded scan of " + scanned + " frame(s), key absent · heat +0.12 · trying older segment" });
    }
  }
  state.lastProbe = { key: key, steps: steps, result: result, where: resultWhere };
  state.probeAnimating = !!(animate && !REDUCED_MOTION && !state.prerunning);
  logEvent("read", "GET " + fmtKey(key) + " → " + (result ? result + " (" + resultWhere + ")" : "not found") +
    " · " + steps.filter(function (s) { return s.verdict === "BLOOM SKIP"; }).length + " bloom skip(s)");
  setStatus("GET " + fmtKey(key) + " → " + (result ? result + " from " + resultWhere : "not found") + ".");
  renderAll();
  if (animate && !REDUCED_MOTION && !state.prerunning) animateProbe(steps);
  else showAllProbeSteps();
  return result;
}

/* ---------------- workload tick ---------------- */
function nextWriteKey() {
  var r = state.rng();
  if (state.preset === "hot-key") {
    return r < 0.8 ? 400 + Math.floor(state.rng() * 100) : Math.floor(state.rng() * (KEY_MAX + 1));
  }
  if (state.preset === "cold-archive") {
    var k = state.archiveCursor;
    state.archiveCursor = (state.archiveCursor + 1) % (KEY_MAX + 1);
    return k;
  }
  return Math.floor(state.rng() * (KEY_MAX + 1));
}
function nextReadKey() {
  var r = state.rng();
  if (state.preset === "hot-key" && r < 0.75) return 400 + Math.floor(state.rng() * 100);
  if (state.preset === "cold-archive" && r < 0.5) {
    return Math.floor(state.rng() * Math.max(1, state.archiveCursor)); /* old, cold keys */
  }
  return Math.floor(state.rng() * (KEY_MAX + 1));
}
function tick() {
  if (state.busy && !state.prerunning) return;
  state.tickCount++;
  state.simSeconds += TICK_SECONDS;
  for (var i = 0; i < WRITES_PER_TICK; i++) doPut(nextWriteKey(), true);
  if (state.rng() < 0.55) doGet(nextReadKey(), true);
  renderAll();
}

/* ---------------- rendering ---------------- */
var TEMP_STOPS = [
  { t: 0.0, bgA: "#22384e", bgB: "#182636", edge: "#4a7fb5" },
  { t: 0.35, bgA: "#1d4542", bgB: "#142e30", edge: "#3ec6b8" },
  { t: 0.65, bgA: "#5c421c", bgB: "#3d2c13", edge: "#e8a33d" },
  { t: 1.0, bgA: "#74301a", bgB: "#4c1f10", edge: "#e4572e" }
];
function lerpColor(a, b, f) {
  function ch(hex, i) { return parseInt(hex.substr(i, 2), 16); }
  var out = "#";
  [1, 3, 5].forEach(function (i) {
    var v = Math.round(ch(a, i) + (ch(b, i) - ch(a, i)) * f);
    out += v.toString(16).padStart(2, "0");
  });
  return out;
}
function tempColors(temp) {
  var t = clamp(temp / 1.7, 0, 1);
  for (var i = 1; i < TEMP_STOPS.length; i++) {
    if (t <= TEMP_STOPS[i].t) {
      var a = TEMP_STOPS[i - 1], b = TEMP_STOPS[i];
      var f = (t - a.t) / (b.t - a.t);
      return { bgA: lerpColor(a.bgA, b.bgA, f), bgB: lerpColor(a.bgB, b.bgB, f), edge: lerpColor(a.edge, b.edge, f) };
    }
  }
  var last = TEMP_STOPS[TEMP_STOPS.length - 1];
  return { bgA: last.bgA, bgB: last.bgB, edge: last.edge };
}
function esc(s) {
  return String(s).replace(/[&<>"']/g, function (c) {
    return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
  });
}

function renderSegments() {
  var lane = $("segments-lane");
  lane.innerHTML = state.segments.map(function (seg) {
    var temp = temperature(seg, state.simSeconds);
    var label = tempLabel(temp);
    var colors = tempColors(temp);
    var r = segRange(seg);
    var age = Math.round(state.simSeconds - seg.createdAt);
    var classes = "segment" +
      (seg.id === state.newSegmentId ? " is-new" : "") +
      (state.mergingIds.indexOf(seg.id) !== -1 ? " is-merging" : "");
    return '<article class="' + classes + '" data-seg-id="' + seg.id + '" ' +
      'style="--seg-bg-a:' + colors.bgA + ';--seg-bg-b:' + colors.bgB + ';--seg-edge:' + colors.edge + '" ' +
      'aria-label="Segment ' + seg.id + ', ' + label.toLowerCase() + ', temperature ' + temp.toFixed(2) +
      ', keys ' + fmtKey(r.min) + ' to ' + fmtKey(r.max) + '">' +
      "<header><span class=\"seg-id\">seg-" + padId(seg.id) + "</span>" +
      '<span class="temp-chip temp-' + label.toLowerCase() + '">' + label + "</span></header>" +
      '<p class="seg-temp">' + temp.toFixed(2) + ' <small>TEMP</small></p>' +
      '<p class="seg-range">' + fmtKey(r.min) + " – " + fmtKey(r.max) + "</p>" +
      '<div class="range-track" aria-hidden="true"><div class="range-fill" style="left:' +
        (r.min / KEY_MAX * 100).toFixed(1) + "%;width:" + Math.max(0.6, (r.max - r.min) / KEY_MAX * 100).toFixed(1) + '%"></div></div>' +
      '<p class="seg-meta"><b>' + seg.sortedKeys.length + "</b> records" +
        (seg.tombstones ? " · <b>" + seg.tombstones + "</b> tombstone(s)" : "") + "<br>" +
        "age <b>" + age + "s</b> · heat <b>" + seg.heat.toFixed(2) + "</b><br>" +
        "bloom <b>" + seg.bloom.bits + "</b> bits · index <b>" + seg.learned.length + "</b> piece(s)</p>" +
      "</article>";
  }).join("");
  $("empty-state").hidden = state.segments.length > 0;
  state.newSegmentId = null;
}

function renderMemtable() {
  $("memtable-count").textContent = state.memtable.size;
  $("memtable-fill-bar").style.width = clamp(state.memtable.size / FLUSH_AT * 100, 0, 100) + "%";
  $("memtable-meta").textContent = state.memtable.size >= FLUSH_AT
    ? "Sealing…"
    : "Flush seals at " + FLUSH_AT + " records (" + (FLUSH_AT - state.memtable.size) +
      " to go). Writes append here first (WAL), then update the memtable.";
  $("recent-writes").innerHTML = state.recentWrites.map(function (w) {
    var cls = w.kind === "overwrite" ? "is-overwrite" : w.kind === "delete" ? "is-delete" : "";
    var mark = w.kind === "delete" ? "del " : w.kind === "overwrite" ? "↻ " : "";
    return '<li class="' + cls + '">' + mark + fmtKey(w.key) + "</li>";
  }).join("");
}

function liveAndStored() {
  var live = new Map();
  state.segments.forEach(function (seg) {
    seg.sortedKeys.forEach(function (k) { live.set(k, seg.records.get(k).deleted); });
  });
  state.memtable.forEach(function (rec, k) { live.set(k, rec.deleted); });
  var liveCount = 0;
  live.forEach(function (deleted) { if (!deleted) liveCount++; });
  var stored = state.memtable.size +
    state.segments.reduce(function (s, seg) { return s + seg.sortedKeys.length; }, 0);
  return { live: liveCount, stored: stored };
}

function renderStats() {
  var ls = liveAndStored();
  $("stat-segments").textContent = state.segments.length;
  $("stat-records").textContent = ls.live;
  $("stat-records-note").textContent = ls.stored + " stored incl. stale versions";
  $("stat-space-amp").textContent = ls.live ? (ls.stored / ls.live).toFixed(2) + "×" : "—";
  $("stat-bloom-skips").textContent = state.bloomSkips;
  $("stat-bloom-note").textContent = "of " + state.bloomProbes + " segment probes";
  $("stat-ops").textContent = state.puts + " / " + state.gets;
  $("stat-deletes-note").textContent = state.deletes + " deletes · t=" + state.simSeconds + "s simulated";
  $("stat-compactions").textContent = state.compactions;
  $("stat-compacted-note").textContent = state.recordsCompacted + " records merged";
}

function renderPolicy() {
  var pairs = candidatePairs();
  var best = bestPair();
  $("policy-empty").hidden = pairs.length > 0;
  $("policy-table").hidden = pairs.length === 0;
  $("policy-body").innerHTML = pairs.map(function (p) {
    var isBest = best && p.index === best.index;
    var merge = isBest && p.score >= MERGE_THRESHOLD;
    return '<tr class="' + (isBest ? "is-best" : "") + '">' +
      "<td>seg-" + padId(p.a.id) + " + seg-" + padId(p.b.id) + "</td>" +
      "<td>" + p.overlap.toFixed(2) + "</td>" +
      "<td>" + p.meanTemp.toFixed(2) + "</td>" +
      "<td>" + p.score.toFixed(2) +
        '<span class="score-bar" aria-hidden="true"><span style="width:' + clamp(p.score * 100, 0, 100) + '%"></span></span></td>' +
      '<td class="' + (merge ? "verdict-merge" : "verdict-leave") + '">' +
        (merge ? "MERGE (≥0.25)" : isBest ? "best, still &lt;0.25" : "leave") + "</td></tr>";
  }).join("");
}

function renderProbe() {
  var probe = state.lastProbe;
  $("probe-empty").hidden = !!probe;
  var box = $("probe-result");
  box.hidden = !probe;
  if (!probe) { box.innerHTML = ""; return; }
  box.innerHTML =
    '<p class="probe-head">GET ' + fmtKey(probe.key) + " → " +
      (probe.result
        ? '<span class="found">' + esc(probe.result) + "</span> from " + esc(probe.where)
        : '<span class="missing">not found</span>') + "</p>" +
    '<ol class="probe-steps">' + probe.steps.map(function (s, i) {
      return '<li class="probe-step step-' + s.kind + '" data-step="' + i + '">' +
        '<span class="step-title">' + esc(s.title) + "</span>" +
        '<span class="verdict verdict-' + s.kind + '">' + esc(s.verdict) + "</span>" +
        '<span class="step-detail">' + esc(s.detail) + "</span></li>";
    }).join("") + "</ol>";
}
function showAllProbeSteps() {
  document.querySelectorAll(".probe-step").forEach(function (el) { el.classList.add("shown"); });
}
function animateProbe(steps) {
  var els = document.querySelectorAll(".probe-step");
  setTimeout(function () { state.probeAnimating = false; }, steps.length * (300 / state.speed) + 50);
  steps.forEach(function (step, i) {
    setTimeout(function () {
      if (els[i]) els[i].classList.add("shown");
      if (step.segId !== null) {
        var block = document.querySelector('[data-seg-id="' + step.segId + '"]');
        if (block) {
          var cls = step.kind === "skip" ? "is-probe-skip" : step.kind === "hit" ? "is-probe-hit" : "is-probing";
          block.classList.add(cls);
          setTimeout(function () { block.classList.remove(cls); }, 520 / state.speed);
        }
      }
    }, i * (300 / state.speed));
  });
}

function renderAll() {
  renderSegments();
  renderMemtable();
  renderStats();
  renderPolicy();
  renderProbe();
  if (!state.prerunning && state.lastProbe && !state.probeAnimating) showAllProbeSteps();
  $("keyspace-hotspot").classList.toggle("on", state.preset === "hot-key");
}

function logEvent(kind, text) {
  if (state.prerunning && state.tickCount % 1 !== 0) return;
  var log = $("event-log");
  var li = document.createElement("li");
  li.innerHTML = "<time>t=" + state.simSeconds + 's</time><span class="ev-' + kind + '">' + esc(text) + "</span>";
  log.insertBefore(li, log.firstChild);
  while (log.children.length > 30) log.removeChild(log.lastChild);
}
function setStatus(text, isError) {
  var el = $("status-line");
  el.textContent = text;
  el.classList.toggle("is-error", !!isError);
}

/* ---------------- benchmark chart ---------------- */
function pickNumber(obj, keys) {
  for (var i = 0; i < keys.length; i++) {
    var v = obj && obj[keys[i]];
    if (typeof v === "number" && isFinite(v)) return v;
    if (v && typeof v === "object") {
      var nested = pickNumber(v, ["ops_s", "ops_per_sec", "opsPerSec", "throughput"]);
      if (nested !== null) return nested;
    }
  }
  return null;
}
function renderBenchmark(data) {
  var body = $("benchmark-body");
  var workloads = data && Array.isArray(data.workloads) ? data.workloads : null;
  if (!workloads || !workloads.length) {
    body.innerHTML = '<p class="benchmark-error">Benchmark file found, but it contains no workloads to chart yet. ' +
      "Benchmark results land with integration.</p>";
    return;
  }
  var rows = workloads.map(function (w) {
    return {
      name: (w && (w.name || w.workload)) || "unnamed workload",
      flux: pickNumber(w, ["fluxdb_ops_s", "fluxdb", "flux_ops_s"]),
      sqlite: pickNumber(w, ["sqlite_ops_s", "sqlite", "sqlite3_ops_s"])
    };
  }).filter(function (r) { return r.flux !== null || r.sqlite !== null; });
  if (!rows.length) {
    body.innerHTML = '<p class="benchmark-error">Benchmark file found, but no ops/sec values could be read from it. ' +
      "Benchmark results land with integration.</p>";
    return;
  }
  var max = Math.max.apply(null, rows.flatMap(function (r) { return [r.flux || 0, r.sqlite || 0]; }));
  var generated = typeof data.generated_ms === "number"
    ? "generated " + new Date(data.generated_ms).toISOString().slice(0, 10) + " · " : "";
  var html = '<p class="bench-meta">' + esc(generated) + "source: benchmark/results.json · higher is better</p>" +
    '<div class="bench-legend"><span><span class="swatch swatch-flux"></span>FluxDB (Python)</span>' +
    '<span><span class="swatch swatch-sqlite"></span>SQLite (C)</span></div>';
  rows.forEach(function (r) {
    html += '<div class="bench-group"><p class="bench-name">' + esc(r.name) + "</p>";
    [["FluxDB", r.flux, "flux"], ["SQLite", r.sqlite, "sqlite"]].forEach(function (pair) {
      var value = pair[1];
      html += '<div class="bench-row"><span class="who">' + pair[0] + '</span>' +
        '<div class="bench-track"><div class="bench-bar bench-bar-' + pair[2] + '" style="width:' +
        (value !== null && max > 0 ? clamp(value / max * 100, 0.5, 100) : 0) + '%"></div></div>' +
        '<span class="bench-value">' + (value !== null ? Math.round(value).toLocaleString("en-US") + " ops/s" : "not measured") + "</span></div>";
    });
    html += "</div>";
  });
  body.innerHTML = html;
}
function loadBenchmark() {
  if (typeof fetch !== "function") return; /* placeholder already in the DOM */
  fetch("../benchmark/results.json", { cache: "no-cache" })
    .then(function (res) { if (!res.ok) throw new Error("HTTP " + res.status); return res.json(); })
    .then(renderBenchmark)
    .catch(function () {
      /* Keep the clearly labelled placeholder from index.html:
         "Benchmark results land with integration". */
      var ph = $("benchmark-placeholder");
      if (ph) ph.hidden = false;
    });
}

/* ---------------- controls ---------------- */
function setPlaying(playing) {
  state.playing = playing;
  var btn = $("btn-play");
  btn.setAttribute("aria-pressed", String(playing));
  $("btn-play-label").textContent = playing ? "Pause" : "Play";
  $("btn-play-icon").textContent = playing ? "❚❚" : "▶";
  if (state.timer) { clearInterval(state.timer); state.timer = null; }
  if (playing) state.timer = setInterval(tick, 1150 / state.speed);
}
function parseKeyInput() {
  var raw = $("key-input").value.trim().toLowerCase().replace(/^k/, "");
  var n = Number(raw);
  if (raw === "" || !Number.isInteger(n) || n < 0 || n > KEY_MAX) {
    setStatus("Invalid key “" + $("key-input").value + "” — enter k000 to k999.", true);
    $("key-input").focus();
    return null;
  }
  return n;
}
function reset(seed, preset) {
  var wasPlaying = state && state.playing, speed = state ? state.speed : 1;
  if (state && state.timer) clearInterval(state.timer);
  state = freshState(seed, preset);
  state.speed = speed;
  $("event-log").innerHTML = "";
  logEvent("flush", "RESET · preset=" + preset + " · seed=" + seed + " · empty active.log, no segments");
  setStatus("Reset. Preset “" + preset + "”, seed " + seed + ". Press Play or Step.");
  renderAll();
  setPlaying(wasPlaying && !REDUCED_MOTION);
}

function bindControls() {
  $("btn-play").addEventListener("click", function () {
    setPlaying(!state.playing);
    setStatus(state.playing ? "Playing — " + WRITES_PER_TICK + " writes per tick, a read most ticks." : "Paused at t=" + state.simSeconds + "s.");
  });
  $("btn-step").addEventListener("click", function () { setPlaying(false); tick(); });
  $("speed-select").addEventListener("change", function (e) {
    state.speed = Number(e.target.value) || 1;
    if (state.playing) setPlaying(true);
  });
  $("preset-select").addEventListener("change", function (e) {
    reset(state.seed, e.target.value);
  });
  $("btn-reset").addEventListener("click", function () { reset(state.seed, state.preset); });
  $("manual-form").addEventListener("submit", function (e) {
    e.preventDefault();
    var key = parseKeyInput();
    if (key !== null) { doPut(key, false); renderAll(); }
  });
  $("btn-get").addEventListener("click", function () {
    var key = parseKeyInput();
    if (key !== null) doGet(key, true);
  });
  $("btn-delete").addEventListener("click", function () {
    var key = parseKeyInput();
    if (key !== null) { doDelete(key); renderAll(); }
  });
  $("btn-flush").addEventListener("click", function () { flush("manual flush"); renderAll(); });
  $("btn-compact").addEventListener("click", function () {
    compact($("force-compact").checked);
    renderAll();
  });
  document.addEventListener("keydown", function (e) {
    var tag = (e.target && e.target.tagName) || "";
    if (tag === "INPUT" || tag === "SELECT" || tag === "TEXTAREA" || e.metaKey || e.ctrlKey || e.altKey) return;
    var k = e.key.toLowerCase();
    if (k === "p") $("btn-play").click();
    else if (k === "s") $("btn-step").click();
    else if (k === "f") $("btn-flush").click();
    else if (k === "c") $("btn-compact").click();
    else if (k === "g") $("btn-get").click();
  });
}

/* ---------------- init + query params ----------------
   ?preset=hot-key&autoplay=0&seed=7&prerun=80&speed=2&probe=k420
   prerun applies ticks instantly (deterministic screenshot state). */
function init() {
  var params = new URLSearchParams(window.location.search);
  var preset = ["uniform", "hot-key", "cold-archive"].indexOf(params.get("preset")) !== -1
    ? params.get("preset") : "uniform";
  var seed = Number.parseInt(params.get("seed"), 10);
  if (!Number.isInteger(seed)) seed = 42;
  var speed = Number(params.get("speed"));
  if ([0.5, 1, 2, 4].indexOf(speed) === -1) speed = 1;
  var prerun = clamp(Number.parseInt(params.get("prerun"), 10) || 0, 0, 500);

  state = freshState(seed, preset);
  state.speed = speed;
  $("preset-select").value = preset;
  $("speed-select").value = String(speed);
  bindControls();

  if (prerun > 0) {
    state.prerunning = true;
    for (var i = 0; i < prerun; i++) tick();
    state.prerunning = false;
  }
  var probeParam = params.get("probe");
  if (probeParam) {
    var pk = Number.parseInt(String(probeParam).toLowerCase().replace(/^k/, ""), 10);
    if (Number.isInteger(pk) && pk >= 0 && pk <= KEY_MAX) {
      $("key-input").value = fmtKey(pk);
      doGet(pk, false);
    }
  }
  renderAll();
  showAllProbeSteps();
  logEvent("flush", "READY · preset=" + preset + " · seed=" + seed +
    (prerun ? " · prerun " + prerun + " ticks" : "") +
    (REDUCED_MOTION ? " · reduced motion: step mode, autoplay off" : ""));
  if (REDUCED_MOTION) {
    setStatus("Reduced motion detected — autoplay is off and animations are disabled. Use Step to advance one tick at a time.");
  } else if (prerun > 0) {
    setStatus("Prerun applied: " + prerun + " ticks, t=" + state.simSeconds + "s, " +
      state.segments.length + " segment(s). Press Play to continue.");
  } else {
    setStatus("Ready. Press Play, or Step to advance one tick at a time.");
  }

  var autoplay = params.get("autoplay");
  var shouldPlay = autoplay === "1" || (autoplay === null && prerun === 0);
  if (shouldPlay && !REDUCED_MOTION) setPlaying(true);
  else setPlaying(false);

  loadBenchmark();

  requestAnimationFrame(function () {
    $("loading-state").classList.add("done");
    $("app").setAttribute("aria-busy", "false");
    setTimeout(function () { $("loading-state").remove(); }, 450);
  });
}

try {
  init();
} catch (err) {
  var loading = $("loading-state");
  if (loading) {
    loading.innerHTML = '<div class="loading-card"><p class="loading-title">The visualiser failed to start.</p>' +
      '<p class="loading-sub">Error: ' + esc(err && err.message ? err.message : String(err)) +
      " — the real engine is the Python package; this page is only its policy simulation.</p></div>";
  }
}
