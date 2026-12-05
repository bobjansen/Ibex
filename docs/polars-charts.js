// Speedup chart for polars.html: IbexEngine against Polars 2.2.0 streaming.
//
// The figures are copied by hand from python/performance.md ("Current
// figures: v0.5.4"), measured with the published v0.5.4 wheel. Each value is
// IbexEngine time divided by Polars time, so below 1 means Ibex is faster.
// Refresh them from that file, never from a different sitting.
(function () {
  "use strict";

  const SHAPES = ["K=1e2", "K=1e2, 5% NA", "K=1e2, sorted", "K=1e1", "K=2e0"];

  // h2o groupby: [8 threads per shape], [1 thread per shape].
  const H2O_GROUPBY = [
    ["q1 sum v1 by id1", [0.32, 0.52, 0.58, 0.41, 0.38], [0.17, 0.38, 0.52, 0.19, 0.24]],
    ["q2 sum v1 by id1:id2", [0.53, 0.63, 0.65, 0.37, 0.37], [0.26, 0.51, 0.37, 0.16, 0.19]],
    ["q3 sum v1, mean v3 by id3", [0.77, 0.84, 0.81, 0.70, 0.91], [0.39, 0.49, 0.39, 0.32, 0.46]],
    ["q4 mean v1:v3 by id4", [0.61, 0.67, 0.57, 0.67, 0.80], [0.36, 0.53, 0.36, 0.36, 0.50]],
    ["q5 sum v1:v3 by id6", [0.70, 0.76, 0.71, 0.77, 0.90], [0.42, 0.50, 0.42, 0.51, 0.68]],
    ["q6 median, sd v3 by id4:id5", [0.55, 0.62, 0.57, 0.37, 0.46], [0.51, 0.56, 0.52, 0.52, 0.74]],
    ["q7 max v1 - min v2 by id3", [0.99, 1.07, 1.00, 0.91, 0.99], [0.49, 0.60, 0.51, 0.47, 0.58]],
    ["q8 largest two v3 by id6", [0.30, 0.30, 0.30, 0.13, 0.06], [0.45, 0.55, 0.44, 0.27, 0.18]],
    ["q9 regression v1, v2 by id2:id4", [0.62, 0.77, 0.76, 0.88, 1.35], [0.42, 0.52, 0.44, 0.43, 0.46]],
    ["q10 sum v3, count by id1:id6", [1.10, 1.19, 1.17, 1.17, 1.17], [1.09, 1.20, 1.12, 1.09, 1.24]],
  ];

  // PDS-H scale 10: [query, 8 threads, 1 thread].
  const PDSH = [
    ["Q01", 0.97, 0.84], ["Q02", 0.84, 1.07], ["Q03", 0.97, 0.94], ["Q04", 1.00, 1.14],
    ["Q05", 1.04, 0.97], ["Q06", 0.90, 0.91], ["Q07", 1.05, 0.94], ["Q08", 1.05, 0.99],
    ["Q09", 1.14, 1.01], ["Q10", 0.81, 0.75], ["Q11", 0.71, 0.75], ["Q12", 0.96, 0.98],
    ["Q13", 0.72, 0.67], ["Q14", 1.09, 0.98], ["Q15", 0.98, 0.96], ["Q16", 1.37, 1.15],
    ["Q17", 1.04, 1.05], ["Q18", 0.59, 0.52], ["Q19", 1.00, 1.04], ["Q20", 0.86, 0.85],
    ["Q21", 1.13, 1.00], ["Q22", 1.02, 1.15],
  ];

  // h2o joins: [question, 8 threads, 1 thread].
  const H2O_JOINS = [
    ["q1 small inner on int", 1.48, 1.00],
    ["q2 medium inner on int", 1.51, 1.09],
    ["q3 medium left on int", 0.77, 0.58],
    ["q4 medium inner on factor", 1.36, 0.95],
    ["q5 big inner on int", 0.80, 0.50],
  ];

  const geomean = (xs) => Math.exp(xs.reduce((s, x) => s + Math.log(x), 0) / xs.length);

  function rows(suite, threads) {
    const t = threads === 8 ? 0 : 1;
    if (suite === "groupby") {
      return H2O_GROUPBY.map(([name, eight, one]) => {
        const cells = t === 0 ? eight : one;
        return {
          name,
          ratio: geomean(cells),
          detail: SHAPES.map((s, i) => `${s}: ${fmtSpeed(cells[i])}`).join("<br>"),
          note: "Geometric mean over five data shapes",
          cells,
        };
      });
    }
    const src = suite === "pdsh" ? PDSH : H2O_JOINS;
    return src.map((r) => ({ name: r[0], ratio: r[1 + t] }));
  }

  const SUITES = {
    pdsh: {
      title: "PDS-H, scale factor 10, all 22 queries",
      foot: "Upstream polars-benchmark query code on Parquet; median of six interleaved rounds.",
    },
    groupby: {
      title: "h2o groupby, 10M rows, ten questions",
      foot: "Unchanged h2o db-benchmark Polars code on resident frames; each bar is the geometric mean over five data shapes (hover for each).",
    },
    joins: {
      title: "h2o joins, 10M rows, five questions",
      foot: "Unchanged h2o db-benchmark Polars code on resident frames; minimum of five runs.",
    },
  };

  function fmtSpeed(ratio) {
    const s = 1 / ratio;
    if (Math.abs(ratio - 1) < 0.005) return "level with Polars";
    return s >= 1 ? `${s.toFixed(s >= 10 ? 0 : 2)}× faster` : `${ratio.toFixed(2)}× slower`;
  }

  const NS = "http://www.w3.org/2000/svg";
  function el(name, attrs, parent) {
    const node = document.createElementNS(NS, name);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    if (parent) parent.appendChild(node);
    return node;
  }

  function render(root) {
    const suite = root.dataset.suite;
    const threads = Number(root.dataset.threads);
    const data = rows(suite, threads);
    const meta = SUITES[suite];

    root.querySelector("[data-chart-title]").textContent =
      `${meta.title}, ${threads} ${threads === 1 ? "core" : "cores"}`;
    root.querySelector("[data-chart-foot]").textContent = meta.foot;

    const all = geomean(data.map((d) => d.ratio));
    // Count every measured case (all 50 h2o groupby cells, not the per-question means).
    const cases = data.flatMap((d) => d.cells || [d.ratio]);
    const faster = cases.filter((r) => r < 0.995).length;
    root.querySelector("[data-chart-summary]").innerHTML =
      `Geometric mean: <strong>${fmtSpeed(all)}</strong> · Ibex faster on ${faster} of ${cases.length} cases`;

    const holder = root.querySelector("[data-chart-svg]");
    holder.textContent = "";

    // Log-scale speedup axis; the domain follows the data, always showing parity.
    const logs = data.map((d) => Math.log(1 / d.ratio));
    const LO = Math.min(-Math.log(1.6), Math.min(...logs) * 1.15);
    const HI = Math.max(Math.log(1.6), Math.max(...logs) * 1.15);
    const width = 760;
    const labelW = suite === "pdsh" ? 48 : 210;
    const valueW = 110;
    const plotX = labelW + 8;
    const plotW = width - plotX - valueW;
    const rowH = suite === "pdsh" ? 22 : 30;
    const barH = Math.min(rowH - 8, 18);
    const top = 26;
    const height = top + data.length * rowH + 30;
    // Leave room left of the longest loss bar for its "1.37× slower" label.
    const minLog = Math.min(...logs);
    const LEFT = minLog < 0 ? Math.min(LO, (minLog * plotW - 90 * HI) / (plotW - 90)) : LO;
    const x = (ratio) => plotX + ((Math.log(1 / ratio) - LEFT) / (HI - LEFT)) * plotW;
    const mid = x(1);

    const svg = el("svg", {
      viewBox: `0 0 ${width} ${height}`,
      role: "img",
      "aria-label": `${meta.title}, ${threads} cores: IbexEngine speed relative to Polars streaming`,
      class: "speed-svg",
    }, holder);

    // Gridlines at clean speedup factors.
    const ticks = [1 / 8, 1 / 4, 1 / 2, 1 / 1.5, 1, 1.5, 2, 4, 8]
      .filter((t) => Math.log(t) >= LEFT && Math.log(t) <= HI)
      .filter((t) => (HI - LEFT) < Math.log(6) || (t !== 1.5 && t !== 1 / 1.5));
    for (const s of ticks) {
      const gx = x(1 / s);
      el("line", { x1: gx, x2: gx, y1: top - 6, y2: height - 26, class: s === 1 ? "speed-parity" : "speed-grid" }, svg);
      const t = el("text", { x: gx, y: height - 10, class: "speed-tick", "text-anchor": "middle" }, svg);
      t.textContent = s === 1 ? "parity" : s > 1 ? `${+s.toFixed(2)}× faster` : `${+(1 / s).toFixed(2)}× slower`;
    }
    const lh = el("text", { x: plotX, y: 12, class: "speed-side" }, svg);
    lh.textContent = "← Polars faster";
    const rh = el("text", { x: plotX + plotW, y: 12, class: "speed-side", "text-anchor": "end" }, svg);
    rh.textContent = "Ibex faster →";

    const tip = root.querySelector("[data-chart-tip]");

    data.forEach((d, i) => {
      const cy = top + i * rowH + rowH / 2;
      const name = el("text", { x: labelW, y: cy + 4, class: "speed-label", "text-anchor": "end" }, svg);
      name.textContent = d.name;

      const end = x(d.ratio);
      const win = d.ratio < 0.995;
      const lo = Math.min(mid, end);
      const w = Math.max(Math.abs(end - mid), 2);
      // Rounded at the data end, square at the parity baseline.
      const r = Math.min(4, w / 2);
      const y0 = cy - barH / 2;
      const path = win
        ? `M${mid},${y0} H${mid + w - r} Q${mid + w},${y0} ${mid + w},${y0 + r} V${y0 + barH - r} Q${mid + w},${y0 + barH} ${mid + w - r},${y0 + barH} H${mid} Z`
        : `M${mid},${y0} H${lo + r} Q${lo},${y0} ${lo},${y0 + r} V${y0 + barH - r} Q${lo},${y0 + barH} ${lo + r},${y0 + barH} H${mid} Z`;
      el("path", { d: path, class: win ? "speed-bar win" : "speed-bar loss" }, svg);

      const val = el("text", {
        x: win ? end + 6 : end - 6, y: cy + 4,
        class: "speed-value", "text-anchor": win ? "start" : "end",
      }, svg);
      val.textContent = fmtSpeed(d.ratio);

      // Full-row hit target for hover and keyboard focus.
      const hit = el("rect", {
        x: 0, y: cy - rowH / 2, width, height: rowH, class: "speed-hit", tabindex: "0",
        "aria-label": `${d.name}: ${fmtSpeed(d.ratio)}`,
      }, svg);
      const show = () => {
        tip.innerHTML = `<strong>${d.name}</strong><br>${fmtSpeed(d.ratio)}` +
          `<br><span>IbexEngine / Polars time: ${d.ratio.toFixed(2)}</span>` +
          (d.detail ? `<br><span>${d.note}</span><br>${d.detail}` : "");
        tip.hidden = false;
        const box = holder.getBoundingClientRect();
        const scale = box.width / width;
        tip.style.left = `${Math.min(end * scale + 12, box.width - 220)}px`;
        const below = (cy + rowH / 2) * scale + 6;
        tip.style.top = below + tip.offsetHeight > box.height
          ? `${(cy - rowH / 2) * scale - tip.offsetHeight - 6}px`
          : `${below}px`;
      };
      const hide = () => { tip.hidden = true; };
      hit.addEventListener("mouseenter", show);
      hit.addEventListener("focus", show);
      hit.addEventListener("mouseleave", hide);
      hit.addEventListener("blur", hide);
    });
  }

  function init(root) {
    root.querySelectorAll("[data-suite-btn]").forEach((b) => {
      b.addEventListener("click", () => {
        root.dataset.suite = b.dataset.suiteBtn;
        root.querySelectorAll("[data-suite-btn]").forEach((o) => o.setAttribute("aria-pressed", String(o === b)));
        render(root);
      });
    });
    root.querySelectorAll("[data-threads-btn]").forEach((b) => {
      b.addEventListener("click", () => {
        root.dataset.threads = b.dataset.threadsBtn;
        root.querySelectorAll("[data-threads-btn]").forEach((o) => o.setAttribute("aria-pressed", String(o === b)));
        render(root);
      });
    });
    render(root);
  }

  document.addEventListener("DOMContentLoaded", () => {
    document.querySelectorAll("[data-speed-chart]").forEach(init);
  });
})();
