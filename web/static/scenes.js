// Draws the two physical outputs from the current design commands.
const Scenes = (() => {
  const still = matchMedia("(prefers-reduced-motion: reduce)").matches;
  const garment = { color: [95, 168, 255], led: 30, pattern: "slow_glow" };
  const room = { color: [79, 179, 232], light: 40, speed: 0.5, scene: "deep_blue_waves", crowd: 0, vent: "normal" };
  const target = { garment: { ...garment }, room: { ...room } };
  const rgb = hex => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16));
  const css = (c, a) => `rgba(${c.map(Math.round).join(",")},${a})`;
  const mix = (a, b, k) => a + (b - a) * k;

  // Matches the drawing area to its size on the screen, also on sharp displays.
  function fit(canvas) {
    const r = canvas.getBoundingClientRect(), d = Math.min(devicePixelRatio || 1, 2);
    const w = Math.round(r.width * d), h = Math.round(r.height * d);
    if (canvas.width !== w || canvas.height !== h) { canvas.width = w; canvas.height = h; }
    const g = canvas.getContext("2d");
    g.setTransform(d, 0, 0, d, 0, 0);
    return [g, r.width, r.height];
  }
  // A soft round light.
  function glow(g, x, y, r, c, a) {
    const s = g.createRadialGradient(x, y, 0, x, y, r);
    s.addColorStop(0, css(c, a)); s.addColorStop(1, css(c, 0));
    g.fillStyle = s; g.fillRect(x - r, y - r, 2 * r, 2 * r);
  }

  // Half width of the dress at height v (0 = shoulders, 1 = hem).
  const half = v => v < 0.3 ? mix(0.15, 0.085, v / 0.3) : 0.085 + 0.36 * Math.pow((v - 0.3) / 0.7, 1.25);

  function dressPath(g, cx, top, H, t) {
    const n = 40, sway = v => Math.sin(t * 0.8 + v * 3) * 7 * v * v;
    g.beginPath();
    for (let i = 0; i <= n; i++) { const v = i / n; g.lineTo(cx - half(v) * H + sway(v), top + v * H); }
    for (let i = 0; i <= 24; i++) {
      const u = i / 24;
      g.lineTo(cx + (2 * u - 1) * half(1) * H + sway(1), top + H + Math.sin(u * 15 + t) * 4 + Math.sin(u * Math.PI) * 9);
    }
    for (let i = n; i >= 0; i--) { const v = i / n; g.lineTo(cx + half(v) * H + sway(v), top + v * H); }
    g.quadraticCurveTo(cx + 0.06 * H, top + 0.1 * H, cx, top + 0.12 * H); // neckline
    g.quadraticCurveTo(cx - 0.06 * H, top + 0.1 * H, cx - half(0) * H, top);
    g.closePath();
    return sway;
  }

  // slow_glow: few calm strands. flow: more, moving. pulse_bloom: many, bright and fast.
  function drawGarment(canvas, t) {
    const [g, w, h] = fit(canvas), c = garment.color, led = garment.led / 100;
    g.fillStyle = "#0b1033"; g.fillRect(0, 0, w, h);
    const cx = w / 2, top = h * 0.17, H = h * 0.74;
    glow(g, cx, h * 0.62, h * 0.62, c, 0.12 + 0.35 * led);
    g.fillStyle = "#cfd3f2"; // mannequin
    g.beginPath(); g.ellipse(cx, h * 0.075, h * 0.033, h * 0.045, 0, 0, 7); g.fill();
    g.fillRect(cx - h * 0.012, h * 0.11, h * 0.024, h * 0.08);
    g.beginPath(); g.ellipse(cx, top + 0.045 * H, 0.12 * H, 0.05 * H, 0, 0, 7); g.fill();

    g.save();
    const sway = dressPath(g, cx, top, H, t);
    const base = g.createLinearGradient(0, top, 0, top + H);
    base.addColorStop(0, css(c.map(x => x * 0.55), 1)); base.addColorStop(1, css(c.map(x => x * 0.28), 1));
    g.fillStyle = base; g.fill(); g.clip();
    g.globalCompositeOperation = "lighter";

    const bloom = garment.pattern === "pulse_bloom", flow = garment.pattern === "flow";
    const strands = bloom ? 26 : flow ? 18 : 11, speed = bloom ? 2.4 : flow ? 1.3 : 0.45;
    for (let s = 0; s < strands; s++) {
      const u = (s + 0.5) / strands * 2 - 1;
      g.beginPath();
      for (let i = 0; i <= 46; i++) {
        const v = i / 46, wave = Math.sin(v * 7 + s * 1.7 - t * speed) * (bloom ? 0.07 : flow ? 0.05 : 0.02) * v;
        g.lineTo(cx + (u * half(v) + wave) * H + sway(v), top + v * H);
      }
      const beat = 0.6 + 0.4 * Math.sin(t * speed * 1.4 + s * (bloom ? 0.9 : 0.4));
      g.strokeStyle = css(c.map(x => Math.min(255, x + 50)), (0.12 + 0.7 * led) * beat);
      g.lineWidth = bloom ? 2.2 : 1.5; g.stroke();
    }
    const lights = bloom ? 90 : flow ? 50 : 24; // LEDs
    for (let i = 0; i < lights; i++) {
      const v = 0.12 + 0.86 * ((i * 0.618 + (still ? 0 : t * speed * 0.03)) % 1);
      const x = cx + Math.sin(i * 12.9) * half(v) * 0.92 * H + sway(v), y = top + v * H;
      glow(g, x, y, bloom ? 11 : 8, [225, 225, 255], led * (0.45 + 0.55 * Math.sin(t * speed * 2 + i * 2.1)));
    }
    g.restore();
  }

  // The digital art on the wall: waves, then jellyfish, then glowing particles.
  function sea(g, x, y, w, h, t) {
    const c = room.color, s = room.speed;
    g.save(); g.beginPath(); g.rect(x, y, w, h); g.clip();
    const deep = g.createLinearGradient(0, y, 0, y + h);
    deep.addColorStop(0, css(c.map(v => v * 0.5), 1)); deep.addColorStop(1, "#0a1446");
    g.fillStyle = deep; g.fillRect(x, y, w, h);
    for (let k = 0; k < 5; k++) { // waves
      g.beginPath(); g.moveTo(x, y + h);
      for (let i = 0; i <= 40; i++) {
        const u = i / 40;
        g.lineTo(x + u * w, y + h * (0.52 + k * 0.1) + Math.sin(u * 7 + t * s * (1 + k * 0.2) + k * 1.4) * h * 0.06);
      }
      g.lineTo(x + w, y + h); g.closePath(); g.fillStyle = css(c, 0.16); g.fill();
    }
    g.globalCompositeOperation = "lighter";
    if (room.scene !== "deep_blue_waves") for (let j = 0; j < 4; j++) { // jellyfish
      const jx = x + w * (0.16 + j * 0.23), jy = y + h * (0.36 + 0.13 * Math.sin(t * s * 0.6 + j * 2)), r = h * 0.075;
      glow(g, jx, jy, r * 2.4, c, 0.5);
      g.fillStyle = css([215, 215, 255], 0.55); g.beginPath(); g.arc(jx, jy, r, Math.PI, 0); g.fill();
      g.strokeStyle = css([215, 215, 255], 0.4); g.lineWidth = 1.2;
      for (let q = -2; q <= 2; q++) {
        g.beginPath();
        for (let i = 0; i < 9; i++) g.lineTo(jx + q * r * 0.36 + Math.sin(i * 0.8 + t * s * 2 + q) * 3, jy + i * r * 0.3);
        g.stroke();
      }
    }
    if (room.scene === "bioluminescent_bloom") for (let i = 0; i < 60; i++) {
      const px = x + w * ((i * 0.618) % 1), py = y + h * (1 - ((i * 0.37 + t * s * 0.05) % 1));
      glow(g, px, py, 7, [225, 190, 255], 0.35 + 0.35 * Math.sin(t * 3 + i));
    }
    g.restore();
  }

  // Lamps, wall display, sofa, one figure for every few visitors, moving air when ventilating.
  function drawInterior(canvas, t) {
    const [g, w, h] = fit(canvas), c = room.color, l = room.light / 100;
    const wall = g.createLinearGradient(0, 0, 0, h);
    wall.addColorStop(0, css(c.map(v => v * (0.1 + 0.24 * l)), 1)); wall.addColorStop(1, "#0b1033");
    g.fillStyle = "#0b1033"; g.fillRect(0, 0, w, h); g.fillStyle = wall; g.fillRect(0, 0, w, h * 0.74);
    const floor = g.createLinearGradient(0, h * 0.74, 0, h);
    floor.addColorStop(0, css(c.map(v => v * (0.16 + 0.3 * l)), 1)); floor.addColorStop(1, "#0b1033");
    g.fillStyle = floor; g.fillRect(0, h * 0.74, w, h * 0.26);
    const sx = w * 0.12, sy = h * 0.2, sw = w * 0.76, sh = h * 0.42;
    glow(g, w / 2, sy + sh / 2, w * 0.62, c, 0.3 * l);
    sea(g, sx, sy, sw, sh, t);
    for (const lx of [0.2, 0.5, 0.8]) { // lamps
      g.strokeStyle = "#8d94c8"; g.lineWidth = 1; g.beginPath(); g.moveTo(w * lx, 0); g.lineTo(w * lx, h * 0.08); g.stroke();
      g.fillStyle = css(c.map(v => Math.min(255, v + 70)), 1);
      g.beginPath(); g.arc(w * lx, h * 0.1, h * 0.028, Math.PI, 0); g.fill();
      glow(g, w * lx, h * 0.11, h * 0.28, c, 0.75 * l);
    }
    g.fillStyle = "#c9cdf0"; // sofa
    g.beginPath(); g.roundRect(w * 0.3, h * 0.77, w * 0.4, h * 0.07, 8); g.fill();
    g.fillStyle = "#a8aede"; g.beginPath(); g.roundRect(w * 0.27, h * 0.82, w * 0.46, h * 0.075, 8); g.fill();
    const people = Math.round(Math.min(1.25, room.crowd) * 16);
    g.fillStyle = "#070a24";
    for (let i = 0; i < people; i++) { // visitors
      const px = w * (0.05 + 0.9 * ((i * 0.618) % 1)), py = h * (0.83 + 0.09 * ((i * 0.37) % 1)), s = h * 0.03;
      g.beginPath(); g.arc(px, py - s * 2.6, s * 0.6, 0, 7); g.fill();
      g.beginPath(); g.roundRect(px - s * 0.75, py - s * 1.8, s * 1.5, s * 4.2, s * 0.6); g.fill();
    }
    if (room.vent !== "normal") { // moving air
      g.strokeStyle = "rgba(220,240,255,.55)"; g.lineWidth = 1.5;
      for (let k = 0; k < 4; k++) {
        g.beginPath();
        for (let i = 0; i <= 20; i++) g.lineTo(w * i / 20, h * (0.68 + k * 0.018) + Math.sin(i * 0.7 - t * 3 + k) * 3);
        g.stroke();
      }
    }
  }

  // Moves the picture slowly towards the newest command, so that nothing jumps.
  function ease(state, goal) {
    for (const k in goal) {
      if (Array.isArray(goal[k])) state[k] = state[k].map((v, i) => mix(v, goal[k][i], 0.04));
      else state[k] = typeof goal[k] === "number" ? mix(state[k], goal[k], 0.04) : goal[k];
    }
  }
  const a = document.getElementById("garment"), b = document.getElementById("interior");
  function frame(ms) {
    ease(garment, target.garment); ease(room, target.room);
    const t = still ? 1 : ms / 1000;
    drawGarment(a, t); drawInterior(b, t);
    requestAnimationFrame(frame);
  }
  requestAnimationFrame(frame);

  return {
    garment(o) { target.garment = { color: rgb(o.color), led: o.led_brightness, pattern: o.pattern }; },
    interior(o, crowd) {
      target.room = { color: rgb(o.light_color), light: o.light_brightness, speed: o.digital_art.speed,
        scene: o.digital_art.scene, crowd, vent: o.ventilation };
    }
  };
})();
