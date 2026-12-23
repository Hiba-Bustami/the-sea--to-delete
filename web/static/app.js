// STEP 6, in the browser. The dashboard. Every 1.5 seconds it asks /api/live for the newest results and redraws each panel.
// Changes made by the visitor are sent to /api/settings or /api/scenario.

// ---------------------------------------------------------------- small helpers
const $ = id => document.getElementById(id);
// Makes text safe to put into HTML.
const esc = s => String(s).replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`);
const num = n => Math.round(n).toLocaleString("en-US");
const words = s => String(s).replaceAll("_", " ");
const title = s => words(s).replace(/^./, c => c.toUpperCase());
const clock = ms => new Date(ms).toLocaleTimeString("en-GB");
const EPSILONS = [0.05, 0.02, 0.01, 0.005, 0.002, 0.001, 0.0005, 0.0002];
const LEVEL = { soft_blue: "Soft blue glow", blue_purple: "Blue-purple flow", bright_purple: "Brighter purple patterns" };
const EVENT = { product_view: "Product view", rfid_interaction: "RFID touch", fitting_room_activity: "Fitting room", purchase: "Purchase", return: "Return" };
// live: the latest answer of the server. zone, device: what the visitor is looking at.
// dragging: the slider in use, which must not jump back while it is moved.
let live = null, zone = "atrium", device = "dev_01", dragging = null;

async function api(path, body) {
  const r = await fetch(path, body && { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  const data = await r.json();
  if (!r.ok) throw new Error(data.error || "The request failed.");
  return data;
}
function notice(text) { $("notice").textContent = text; $("notice").hidden = !text; }
async function send(path, body) { try { await api(path, body); notice(""); await refresh(); } catch (e) { notice(e.message); } }

// ---------------------------------------------------------------- charts

// The small dark box beside the mouse pointer.
function tip(e, text) {
  $("tip").hidden = !text;
  if (!text) return;
  $("tip").textContent = text;
  $("tip").style.left = Math.min(e.clientX + 14, innerWidth - $("tip").offsetWidth - 8) + "px";
  $("tip").style.top = e.clientY + 16 + "px";
}
// A horizontal bar chart. rows: [{name, count}]
function bars(id, rows) {
  const max = Math.max(1, ...rows.map(r => r.count)), total = rows.reduce((a, r) => a + r.count, 0) || 1;
  $(id).innerHTML = rows.map(r => `<div class="bar" data-tip="${esc(r.tip || `${r.name}: ${num(r.count)} events, ${(100 * r.count / total).toFixed(1)}% of this chart`)}">
    <span class="name">${esc(r.name)}</span><span class="track"><span class="fill" style="width:${80 * r.count / max}%"></span><span class="n">${num(r.count)}</span></span></div>`).join("")
    || `<p class="note">Waiting for the first window.</p>`;
}
document.addEventListener("mousemove", e => {
  const t = e.target.closest?.("[data-tip]");
  if (t) tip(e, t.dataset.tip); else if (!e.target.closest?.(".chart")) tip(e, "");
});

// A line chart over time.
// points: [{x: ms, y, tip}], refs: [{y, label}]
function line(id, points, { refs = [], min, max, digits = 0 } = {}) {
  const box = $(id);
  if (points.length < 2) { box.innerHTML = `<p class="note">Collecting data.</p>`; return; }
  const W = box.clientWidth || 500, H = 190, L = 46, R = 58, T = 14, B = 24;
  const ys = points.map(p => p.y).concat(refs.map(r => r.y));
  let lo = min ?? Math.min(...ys), hi = max ?? Math.max(...ys);
  if (hi - lo < 1e-9) hi = lo + 1;
  if (max === undefined) hi += (hi - lo) * 0.08;
  const x0 = points[0].x, x1 = points.at(-1).x;
  const X = v => L + (v - x0) / (x1 - x0) * (W - L - R), Y = v => T + (hi - v) / (hi - lo) * (H - T - B);
  const grid = [0, 0.5, 1].map(k => lo + k * (hi - lo));
  const last = points.at(-1);
  box.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Line chart, latest value ${last.y.toFixed(digits)}">
    ${grid.map(v => `<line x1="${L}" x2="${W - R}" y1="${Y(v)}" y2="${Y(v)}" stroke="#e3e6f5"/><text x="${L - 8}" y="${Y(v) + 4}" text-anchor="end">${v.toFixed(digits)}</text>`).join("")}
    ${refs.map(r => `<line x1="${L}" x2="${W - R}" y1="${Y(r.y)}" y2="${Y(r.y)}" stroke="#5b6288" stroke-width="1.5" stroke-dasharray="6 4"/><text x="${L + 4}" y="${Y(r.y) - 5}">${esc(r.label)}</text>`).join("")}
    <polyline fill="none" stroke="var(--series)" stroke-width="2" stroke-linejoin="round" points="${points.map(p => `${X(p.x)},${Y(p.y)}`).join(" ")}"/>
    <circle cx="${X(last.x)}" cy="${Y(last.y)}" r="4" fill="var(--series)" stroke="#fff" stroke-width="2"/>
    <text x="${X(last.x) + 9}" y="${Y(last.y) + 4}" style="fill:var(--ink);font-weight:600">${last.y.toFixed(digits)}</text>
    <text x="${L}" y="${H - 5}">${clock(x0)}</text><text x="${W - R}" y="${H - 5}" text-anchor="end">${clock(x1)}</text>
    <line class="cross" y1="${T}" y2="${H - B}" stroke="#5b6288" visibility="hidden"/></svg>`;
  const svg = box.firstChild, cross = svg.querySelector(".cross");
  svg.onmousemove = e => {
    const px = (e.clientX - svg.getBoundingClientRect().left) * W / svg.clientWidth;
    const p = points.reduce((a, b) => Math.abs(X(b.x) - px) < Math.abs(X(a.x) - px) ? b : a);
    cross.setAttribute("x1", X(p.x)); cross.setAttribute("x2", X(p.x)); cross.setAttribute("visibility", "visible");
    tip(e, `${clock(p.x)}  ${p.tip || p.y.toFixed(digits)}`);
  };
  svg.onmouseleave = e => { cross.setAttribute("visibility", "hidden"); tip(e, ""); };
}
function table(id, heads, rows) { // heads: [label, isNumber]
  $(id).innerHTML = `<thead><tr>${heads.map(([h, n]) => `<th${n ? ' class="num"' : ""}>${h}</th>`).join("")}</tr></thead><tbody>${rows.join("")}</tbody>`;
}
const cells = (values, heads) => values.map((v, i) => `<td${heads[i][1] ? ' class="num"' : ""}>${v}</td>`).join("");

// ---------------------------------------------------------------- panels

// Fills a drop-down list, but leaves it alone while the visitor has it open.
function options(id, items, value) {
  const html = items.map(([v, t]) => `<option value="${esc(v)}">${esc(t)}</option>`).join("");
  if ($(id).dataset.html !== html) { $(id).innerHTML = html; $(id).dataset.html = html; }
  if (document.activeElement !== $(id)) $(id).value = value;
}
// Top right: speed and latency, and a warning when Spark is silent.
function showHealth() {
  const m = live.metrics, latency = m["latency-fashion_events"];
  const reactions = Object.values(live.commands).filter(c => c.kind === "garment").map(c => c.reaction_ms).sort((a, b) => a - b);
  const items = [
    ["Events sent", m.producer ? num(m.producer.sent_per_s) + " /s" : "none"],
    ["Event to database, median", latency ? (latency.p50_ms / 1000).toFixed(1) + " s" : "none"],
    ["Signal to garment, median", reactions.length ? (reactions[reactions.length >> 1] / 1000).toFixed(1) + " s" : "none"],
    ["Dropped as too late, 5 min", num(live.dropped_late)]];
  $("health").innerHTML = items.map(([k, v]) => `<div><dt>${k}</dt><dd>${v}</dd></div>`).join("");
  const age = m.trends ? live.now - m.trends.ts : Infinity;
  if (age > 30000) notice(age === Infinity ? "Spark is starting. The first results appear after about a minute."
    : `Spark has not reported for ${Math.round(age / 1000)} seconds. The values below may be old.`);
  else if (/^Spark/.test($("notice").textContent)) notice("");
}
// The dress and the room, drawn from the current design commands.
function showOutputs() {
  options("device", live.devices.map(d => [d._id, `${d._id} in ${words(d.zone_id)}`]), device);
  options("zone", Object.keys(live.capacity).map(z => [z, title(z)]), zone);
  const g = live.commands[`garment:${device}`], r = live.commands[`interior:${zone}`];
  if (document.activeElement !== $("override")) $("override").value = live.settings.garment_overrides[device] || "";
  if (g) {
    Scenes.garment(g.output);
    $("garment-state").textContent = LEVEL[g.output.level];
    $("garment-detail").textContent = `LEDs at ${g.output.led_brightness}%. ${g.reason}.`;
  }
  if (r) {
    const people = live.zones[zone]?.occupancy.avg ?? 0;
    Scenes.interior(r.output, people / live.capacity[zone]);
    $("interior-state").textContent = title(r.output.atmosphere);
    $("interior-detail").textContent = `Lamps at ${r.output.light_brightness}%, art shows ${words(r.output.digital_art.scene)}, ventilation ${r.output.ventilation}. ${r.reason}.`;
  }
}
// Sliders show the stored settings, also when another browser window changed them.
function showControls() {
  const s = live.settings;
  for (const id of ["event_rate", "epsilon", "threshold_low", "threshold_high", "co2_limit"]) {
    if (dragging === id) continue;
    $(id).value = id === "epsilon" ? EPSILONS.indexOf(EPSILONS.reduce((a, b) => Math.abs(b - s.epsilon) < Math.abs(a - s.epsilon) ? b : a)) : s[id];
    label($(id));
  }
  const name = { surge: "crowd in", activation: "activation of", trend: "viral garment" };
  const active = Object.entries(live.scenarios || {}).filter(([k, v]) => name[k] && v && v.until * 1000 > live.now);
  $("running").textContent = active.map(([k, v]) => `${title(name[k])} ${words(v.target)}, ${Math.ceil(v.until - live.now / 1000)} s left`).join(" · ");
}
// The number beside a slider.
function label(input) {
  const v = +input.value;
  input.parentElement.querySelector("output").textContent = {
    event_rate: () => num(v), epsilon: () => EPSILONS[v], co2_limit: () => num(v) + " ppm" }[input.id]?.() ?? v.toFixed(2);
}
// Fashion trends: five charts from one fashion_trends document.
function showTrends() {
  const t = live.trend;
  if (!t) return;
  $("top-note").textContent = `${num(t.total_events)} events from about ${num(t.unique_customers)} customers between ${clock(t.window_start)} and ${clock(t.window_end)}. Counts are Count-Min Sketch estimates.`;
  bars("top", t.top_garments.map(g => ({ ...g, tip: `${g.name}: about ${num(g.count)} events, ${(100 * g.count / t.total_events).toFixed(1)}% of all` })));
  bars("colors", t.colors); bars("styles", t.styles.map(s => ({ ...s, name: title(s.name) })));
  bars("types", t.event_types.map(s => ({ ...s, name: EVENT[s.name] || s.name })));
  bars("fitting", t.zones.map(z => ({ name: title(z.zone_id), count: z.fitting_room })).sort((a, b) => b.count - a.count));
}
// The Count-Min Sketch compared with exact counts of the same window.
function showAccuracy() {
  const a = live.accuracy.at(-1);
  if (!a) { $("sketch-note").textContent = "The first check runs about 35 seconds after the first window closes."; return; }
  const s = a.sketch;
  $("sketch-note").textContent = `With ε = ${s.epsilon} the sketch has ${num(s.width)} columns and ${s.depth} rows and uses ${num(s.bytes / 1024)} KB. Its counts were ${num(a.mean_overcount)} events too high on average (accepted: ${num(s.epsilon * a.total_events)}), and it found ${a.same_top10} of the true top 10. Overcount of the ten counts together, in percent:`;
  line("error-chart", live.accuracy.map(x => ({ x: x.window_start, y: x.overcount_pct, tip: `${x.overcount_pct.toFixed(2)}% with ε = ${x.sketch.epsilon}` })), { min: Math.min(0, ...live.accuracy.map(x => x.overcount_pct)), digits: 1 });
  const heads = [["Garment"], ["Sketch", 1], ["Exact", 1], ["Difference", 1]];
  $("audit").innerHTML = `<details${showAccuracy.open ? " open" : ""}><summary>Compare the counts from ${clock(a.window_start)} to ${clock(a.window_end)}</summary><table id="audit-table"></table></details>`;
  $("audit").firstChild.ontoggle = e => { showAccuracy.open = e.target.open; };
  table("audit-table", heads, a.rows.map(r => `<tr>${cells([esc(r.garment_id), num(r.estimate), num(r.exact), num(r.estimate - r.exact)], heads)}</tr>`));
}
// field, label, digits, lowest and highest value of the gauge
const MEASURES = [["occupancy", "People", 0, 0, 100], ["light_lux", "Light, lux", 0, 0, 1000], ["temperature_c", "Temp., °C", 1, 15, 30],
  ["humidity_pct", "Humidity, %", 0, 20, 80], ["noise_db", "Noise, dB", 0, 30, 90], ["co2_ppm", "CO₂, ppm", 0, 400, 1500]];
// Statements a store manager can act on. The server writes them, see advice() in app.py.
function showAdvice() {
  $("advice").innerHTML = live.advice.map(a => `<div><h3>${esc(a.title)}</h3><p>${esc(a.detail)}</p><p class="do">${esc(a.action)}</p></div>`).join("")
    || `<p class="note">Nothing needs attention yet.</p>`;
}
function gauge(value, digits, share, name, limit) { // a half circle; limit is a tick from 0 to 1
  const at = (s, r) => `${50 - r * Math.cos(Math.PI * s)} ${50 - r * Math.sin(Math.PI * s)}`;
  const s = Math.max(0.01, Math.min(1, share));
  return `<div data-tip="${esc(`${name}: ${value.toFixed(digits)}`)}"><svg viewBox="0 0 100 56" aria-hidden="true">
    <path d="M ${at(0, 42)} A 42 42 0 0 1 ${at(1, 42)}" fill="none" stroke="#e4e7f7" stroke-width="9"/>
    <path d="M ${at(0, 42)} A 42 42 0 0 1 ${at(s, 42)}" fill="none" stroke="var(--series)" stroke-width="9"/>
    ${limit === undefined ? "" : `<path d="M ${at(limit, 34)} L ${at(limit, 50)}" stroke="var(--ref)" stroke-width="2"/>`}</svg>
    <b>${value.toFixed(digits)}</b><span>${name}</span></div>`;
}
function showGauges() {
  const d = live.zones[zone];
  if (!d) return;
  $("gauges").innerHTML = MEASURES.map(([k, name, digits, lo, hi]) => gauge(d[k].avg, digits,
    k === "occupancy" ? d[k].avg / live.capacity[zone] : (d[k].avg - lo) / (hi - lo), name,
    k === "co2_ppm" ? (live.settings.co2_limit - lo) / (hi - lo) : undefined)).join("");
}
// How fast the system answers, and how many garments show each level.
function showResponse() {
  const median = kind => { const v = Object.values(live.commands).filter(c => c.kind === kind).map(c => c.reaction_ms).sort((a, b) => a - b); return v[v.length >> 1]; };
  const counts = Object.values(live.commands).filter(c => c.kind === "garment").reduce((m, c) => ({ ...m, [c.output.level]: (m[c.output.level] || 0) + 1 }), {});
  const heads = [["Response"], ["Now", 1]], sec = v => v === undefined ? "none" : (v / 1000).toFixed(1) + " s", l = live.metrics["latency-fashion_events"];
  table("response", heads, [["Newest signal to garment command", sec(median("garment"))], ["Newest signal to room command", sec(median("interior"))],
    ["95% of events stored within", sec(l?.p95_ms)],
    ...Object.keys(LEVEL).map(k => [`Garments showing ${LEVEL[k].toLowerCase()}`, counts[k] || 0])].map(r => `<tr>${cells(r, heads)}</tr>`));
}
// All zones as a table, and one measure of the chosen zone over time.
function showSpace() {
  const heads = [["Zone"], ...MEASURES.map(m => [m[1], 1])];
  table("space", heads, Object.entries(live.zones).map(([z, d]) => `<tr data-zone="${esc(z)}" class="${z === zone ? "on" : ""}">${cells([title(z),
    ...MEASURES.map(([k, , digits, lo, hi]) => {
      const share = k === "occupancy" ? d[k].avg / live.capacity[z] : (d[k].avg - lo) / (hi - lo);
      return `${d[k].avg.toFixed(digits)}<span class="meter"><i style="width:${Math.max(0, Math.min(1, share)) * 100}%"></i></span>`;
    })], heads)}</tr>`));
  const key = $("measure").value, digits = MEASURES.find(m => m[0] === key)[2];
  $("zone-name").textContent = title(zone);
  line("zone-chart", live.zone_history.map(d => ({ x: +new Date(d.window_start), y: d[key].avg })),
    { digits, refs: key === "co2_ppm" ? [{ y: live.settings.co2_limit, label: "Ventilation limit" }] : [] });
}
// Activation of the chosen wearer with both thresholds.
function showActivation() {
  const h = live.device_history, s = live.settings, d = h.at(-1);
  $("device-name").textContent = device;
  line("activation-chart", h.map(x => ({ x: x.window_start, y: x.activation })), { min: 0, max: 1, digits: 2,
    refs: [{ y: s.threshold_low, label: "Blue-purple" }, { y: s.threshold_high, label: "Bright purple" }] });
  if (d) $("vitals").textContent = `Heart rate ${d.heart_rate_bpm.toFixed(0)} bpm, HRV ${d.hrv_ms.toFixed(0)} ms, skin conductance ${d.eda_us.toFixed(1)} µS, skin ${d.skin_temp_c.toFixed(1)} °C, movement ${d.movement_accel.toFixed(2)} g`;
}
function showCommands() {
  const heads = [["Time"], ["Target"], ["New state"], ["Reason"]];
  const state = c => c.kind === "garment" ? LEVEL[c.state] : title(c.state.replace("/", ", ventilation "));
  table("commands", heads, live.history.slice(0, 8).map(c => `<tr>${cells([clock(c.issued_at), esc(words(c.target_id)), esc(state(c)), esc(c.reason)], heads)}</tr>`));
}
function showBatchState() {
  const b = live.batch;
  $("run-batch").disabled = b?.state === "running";
  $("batch-state").textContent = !b ? "Not run yet." : b.state === "running" ? "Running." :
    b.state === "failed" ? `Failed: ${b.message}` : `Finished at ${clock(b.at)} in ${b.message}.`;
  if (b && b.at !== showBatchState.seen) { showBatchState.seen = b.at; showInsights(); }
}
async function showInsights() {
  const all = await api("/api/insights");
  const order = ["style_funnel", "tried_not_bought", "comfort_and_purchases", "rising_garments", "long_term_top", "color_by_zone", "suggested_thresholds"];
  $("insights").innerHTML = order.filter(k => all[k]?.rows.length).map(k => {
    const d = all[k], keys = Object.keys(d.rows[0]), heads = keys.map(c => [esc(title(c)), typeof d.rows[0][c] === "number"]);
    const x = d.details, extra = k === "long_term_top"
      ? `<p class="note">${x.minutes} one-minute sketches with ${num(x.events)} events. Merging took ${num(x.sketch_ms)} ms, exact counting took ${num(x.exact_ms)} ms. ${x.same_top10} of 10 garments agree.</p>` : "";
    const apply = k === "suggested_thresholds" ? `<p><button data-low="${d.rows[0].threshold_low}" data-high="${d.rows[0].threshold_high}">Use these thresholds</button></p>` : "";
    return `<div><h3>${esc(d.question)}</h3>${extra}<div class="scroll"><table><thead><tr>${heads.map(([h, n]) => `<th${n ? ' class="num"' : ""}>${h}</th>`).join("")}</tr></thead><tbody>${
      d.rows.map(r => `<tr>${cells(keys.map(c => typeof r[c] === "number" ? r[c].toLocaleString("en-US") : esc(r[c] ?? "")), heads)}</tr>`).join("")}</tbody></table></div>${apply}</div>`;
  }).join("");
}

// ---------------------------------------------------------------- events

// Get the newest data and redraw everything.
async function refresh() {
  try { live = await api(`/api/live?zone=${zone}&device=${device}`); }
  catch { notice("The interface cannot reach the database. It keeps trying."); return; }
  if (/^The interface/.test($("notice").textContent)) notice("");
  for (const show of [showHealth, showOutputs, showControls, showTrends, showAccuracy, showAdvice, showSpace, showGauges, showActivation, showResponse, showCommands, showBatchState]) show();
}
$("device").onchange = e => { device = e.target.value; e.target.blur(); refresh(); };
$("zone").onchange = e => { zone = e.target.value; e.target.blur(); refresh(); };
$("measure").onchange = () => live && showSpace();
$("override").onchange = e => { e.target.blur(); send("/api/settings", { override: { device, level: e.target.value || null } }); };
$("space").onclick = e => { const r = e.target.closest("[data-zone]"); if (r) { zone = r.dataset.zone; refresh(); } };
document.querySelectorAll(".sliders input").forEach(i => {
  i.oninput = () => { dragging = i.id; label(i); };
  i.onchange = async () => { await send("/api/settings", { [i.id]: i.id === "epsilon" ? EPSILONS[i.value] : +i.value }); dragging = null; refresh(); };
});
document.querySelectorAll("[data-scenario]").forEach(b => b.onclick = () => {
  const kind = b.dataset.scenario;
  const target = kind === "surge" ? zone : kind === "activation" ? device : `grm_rose_${String(8 * Math.floor(Math.random() * 25000) + 7).padStart(6, "0")}`;
  send("/api/scenario", { kind, target });
});
$("run-batch").onclick = () => { $("run-batch").disabled = true; send("/api/batch", {}); };
$("insights").onclick = e => { const b = e.target.closest("[data-low]"); if (b) send("/api/settings", { threshold_low: +b.dataset.low, threshold_high: +b.dataset.high }); };
$("lookup").onsubmit = async e => {
  e.preventDefault();
  try {
    const d = await api("/api/garment/" + encodeURIComponent($("lookup-id").value.trim()));
    const parts = Object.entries(EVENT).map(([k, v]) => `${v.toLowerCase()} ${num(d.events[k] || 0)}`);
    $("lookup-result").textContent = `${d.info._id}, ${d.info.style}, ${d.info.color}. Last ten minutes: ${parts.join(", ")}.`;
  } catch (err) { $("lookup-result").textContent = err.message; }
};
refresh(); setInterval(refresh, 1500);
