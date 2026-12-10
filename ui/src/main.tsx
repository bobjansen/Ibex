// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

import {
  type MouseEvent as ReactMouseEvent,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { createRoot } from "react-dom/client";
import Editor, { type OnMount } from "@monaco-editor/react";
import type {
  editor as MonacoEditor,
  Position as MonacoPosition,
} from "monaco-editor";
import { useVirtualizer } from "@tanstack/react-virtual";
import "./styles.css";

type Column = { name: string; type: string };
type Page = {
  kind: "table";
  columns: Column[];
  rows: unknown[][];
  offset: number;
  limit: number;
  total_rows: number;
};
type EnvironmentTable = {
  name: string;
  /** Absent for a plan binding, which has run nothing. */
  rows?: number;
  lazy: boolean;
  plan?: boolean;
  columns: Column[];
};
type Environment = { tables: EnvironmentTable[] };
type FileEntry = {
  name: string;
  path: string;
  relative_path: string;
  directory: boolean;
};
type FileListing = { path: string; entries: FileEntry[] };
type TableResult = { result_id: string; result: Page };
type ExecuteResponse = {
  ok: boolean;
  result?: Page | { kind: "scalar"; value: unknown } | { kind: "none" };
  result_id?: string;
  results?: TableResult[];
  elapsed_ms: number;
  environment: Environment;
  error?: { message: string; line?: number; column?: number };
};

const initialQuery = "trades[select { price, symbol }];";

type Example = { label: string; source: string };
const examples: Example[] = [
  {
    label: "Select columns",
    source: "trades[select { symbol, price, volume }];",
  },
  {
    label: "Filter rows",
    source: "trades[filter price > 100, select { timestamp, symbol, price }];",
  },
  {
    label: "Aggregate by group",
    source:
      "trades[select { ticks = count(), avg_price = mean(price), total_volume = sum(volume) }, by symbol];",
  },
  {
    label: "Top 10 by price",
    source: "trades[order { price desc }, head 10];",
  },
  {
    label: "Join reference data",
    source:
      "trades[select { avg_price = mean(price), total_volume = sum(volume) }, by symbol]\n  join reference on symbol;",
  },
  {
    label: "Rolling 1-minute mean",
    source:
      'let tf = as_timeframe(trades, "timestamp");\ntf[window 1m, update { avg_1m = rolling_mean(price) }];',
  },
  {
    label: "Summary stats",
    source:
      "samples[select { n = count(), mean = mean(value), min = min(value), max = max(value) }];",
  },
];

// Surface vocabulary the interpreter understands so the editor can complete it.
const KEYWORDS = [
  "let",
  "fn",
  "extern",
  "from",
  "import",
  "filter",
  "select",
  "update",
  "distinct",
  "order",
  "head",
  "tail",
  "by",
  "window",
  "resample",
  "rename",
  "join",
  "left",
  "right",
  "outer",
  "semi",
  "anti",
  "cross",
  "asof",
  "on",
  "suffix",
  "asc",
  "desc",
  "as",
  "case",
  "else",
  "panic",
  "map",
  "in",
];

type Builtin = { name: string; signature: string; summary: string };
const BUILTINS: Builtin[] = [
  {
    name: "mean",
    signature: "mean(col) -> Float64",
    summary: "Aggregate mean.",
  },
  { name: "sum", signature: "sum(col)", summary: "Aggregate sum." },
  {
    name: "count",
    signature: "count() | count(col) -> Int64",
    summary: "Rows in the group, or non-null values of col.",
  },
  { name: "min", signature: "min(col)", summary: "Aggregate minimum." },
  { name: "max", signature: "max(col)", summary: "Aggregate maximum." },
  {
    name: "first",
    signature: "first(col)",
    summary: "First value in group order.",
  },
  {
    name: "last",
    signature: "last(col)",
    summary: "Last value in group order.",
  },
  {
    name: "median",
    signature: "median(col) -> Float64",
    summary: "Aggregate median.",
  },
  {
    name: "std",
    signature: "std(col) -> Float64",
    summary: "Sample standard deviation.",
  },
  {
    name: "quantile",
    signature: "quantile(col, p) -> Float64",
    summary: "Interpolated aggregate quantile.",
  },
  {
    name: "as_timeframe",
    signature: 'as_timeframe(table, "ts_col") -> TimeFrame',
    summary: "Mark a table as time-indexed and sorted.",
  },
  {
    name: "lag",
    signature: "lag(col, n)",
    summary: "Value n rows before the current row.",
  },
  {
    name: "lead",
    signature: "lead(col, n)",
    summary: "Value n rows after the current row.",
  },
  {
    name: "rank",
    signature: "rank(expr, method = dense, ascending = true)",
    summary: "Row rank, optionally partitioned by a by clause.",
  },
  {
    name: "round",
    signature: "round(value, mode)",
    summary: "nearest / bankers / floor / ceil / trunc.",
  },
  { name: "strip_chars", signature: "strip_chars(value[, characters])", summary: "Trim characters from both ends." },
  { name: "strip_chars_start", signature: "strip_chars_start(value[, characters])", summary: "Trim leading characters." },
  { name: "strip_chars_end", signature: "strip_chars_end(value[, characters])", summary: "Trim trailing characters." },
  { name: "from_code_point", signature: "from_code_point(n)", summary: "Encode a Unicode scalar value." },
  { name: "pad_start", signature: "pad_start(value, width[, fill])", summary: "Pad leading characters." },
  { name: "pad_end", signature: "pad_end(value, width[, fill])", summary: "Pad trailing characters." },
  { name: "zfill", signature: "zfill(value, width)", summary: "Pad with zeros after a leading sign." },
  { name: "regex_escape", signature: "regex_escape(value)", summary: "Quote regex metacharacters." },
  { name: "regex_extract", signature: "regex_extract(value, pattern, group)", summary: "Extract a numbered RE2 capture." },
  { name: "regex_contains", signature: "regex_contains(value, pattern)", summary: "Search for an RE2 pattern." },
  { name: "regex_replace", signature: "regex_replace(value, pattern, replacement[, limit])", summary: "Replace RE2 matches." },
  {
    name: "contains_fragments",
    signature: "contains_fragments(value, pattern) -> Bool",
    summary: "Find ordered literals with line-feed-free .* gaps.",
  },
  {
    name: "like",
    signature: "like(value, pattern) -> Bool",
    summary: "SQL-LIKE match: % any run, _ one char.",
  },
  {
    name: "columns",
    signature: "columns(table) -> DataFrame",
    summary: "Metadata table of column names.",
  },
  {
    name: "scalar",
    signature: "scalar(table, column)",
    summary: "Extract a scalar from a one-row table.",
  },
  { name: "print", signature: "print(value)", summary: "Print a value." },
  {
    name: "rolling_mean",
    signature: "rolling_mean(col)",
    summary: "Mean over the surrounding window clause.",
  },
  {
    name: "rolling_sum",
    signature: "rolling_sum(col)",
    summary: "Sum over the surrounding window clause.",
  },
  {
    name: "rolling_count",
    signature: "rolling_count()",
    summary: "Row count over the surrounding window clause.",
  },
  {
    name: "rolling_min",
    signature: "rolling_min(col)",
    summary: "Minimum over the surrounding window clause.",
  },
  {
    name: "rolling_max",
    signature: "rolling_max(col)",
    summary: "Maximum over the surrounding window clause.",
  },
  {
    name: "rolling_std",
    signature: "rolling_std(col)",
    summary: "Std deviation over the surrounding window clause.",
  },
];

type CheatEntry = { title: string; code: string; note: string };
const cheatsheet: CheatEntry[] = [
  {
    title: "Select columns",
    code: "trades[select { symbol, price }]",
    note: "Pick or compute columns. Bare `trades[{ symbol, price }]` is shorthand.",
  },
  {
    title: "Filter rows",
    code: "trades[filter price > 100]",
    note: "Keep rows where the predicate holds. Combine with `&&`, `||`, `!`.",
  },
  {
    title: "Computed columns",
    code: "trades[select { notional = price * volume }]",
    note: "`select` replaces the schema; `update` adds to it.",
  },
  {
    title: "Group and aggregate",
    code: "trades[select { avg = mean(price), n = count() }, by symbol]",
    note: "`by` needs a `select` or `update`. Group keys come through automatically.",
  },
  {
    title: "Order and limit",
    code: "trades[order { price desc }, head 10]",
    note: "`order { col asc/desc, ... }`, then `head n` / `tail n`.",
  },
  {
    title: "Distinct",
    code: "trades[distinct { symbol }]",
    note: "One row per distinct combination of the listed columns.",
  },
  {
    title: "Join",
    code: "trades join reference on symbol",
    note: '`left/right/outer/semi/anti/cross join`. Add `suffix { "", "_r" }` when non-key names collide.',
  },
  {
    title: "Time series",
    code: 'let tf = as_timeframe(trades, "timestamp");\ntf[window 5m, update { avg = rolling_mean(price) }]',
    note: "`window` for trailing windows, `resample 1m` for fixed bars. Needs a TimeFrame.",
  },
  {
    title: "Lag / lead",
    code: "trades[update { prev = lag(price, 1) }, by symbol]",
    note: "Row-relative access within each group.",
  },
];

// Monaco language providers are global; register the completion provider once
// even if the editor component remounts.
let completionRegistered = false;

const WELCOME_KEY = "ibex-ui-welcome";
function welcomeDismissed(): boolean {
  try {
    return localStorage.getItem(WELCOME_KEY) === "dismissed";
  } catch {
    return false;
  }
}
function dismissWelcome(): void {
  try {
    localStorage.setItem(WELCOME_KEY, "dismissed");
  } catch {
    // Ignore storage failures (private mode, blocked site data).
  }
}

const THEME_KEY = "ibex-ui-theme";
function readTheme(): "dark" | "light" {
  try {
    const stored = localStorage.getItem(THEME_KEY);
    if (stored === "light" || stored === "dark") return stored;
  } catch {
    // fall through to system preference
  }
  return window.matchMedia?.("(prefers-color-scheme: light)").matches
    ? "light"
    : "dark";
}

async function api<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...init,
    headers: { "Content-Type": "application/json", ...(init?.headers ?? {}) },
  });
  if (!response.ok) throw new Error(await response.text());
  return response.json() as Promise<T>;
}

const integerFormatter = new Intl.NumberFormat(undefined, {
  maximumFractionDigits: 0,
});
const floatFormatter = new Intl.NumberFormat(undefined, {
  maximumSignificantDigits: 6,
});

function rawCellValue(value: unknown): string {
  if (typeof value === "string") return value;
  if (value === null) return "NULL";
  return String(value);
}

function displayCellValue(value: unknown, type: string): string {
  if (typeof value !== "number" || !Number.isFinite(value))
    return rawCellValue(value);
  return type === "Int64"
    ? integerFormatter.format(value)
    : floatFormatter.format(value);
}

// ---- charts, stats, CSV -------------------------------------------------------

const NUMERIC_TYPES = new Set(["Int64", "Float64"]);
const TEMPORAL_TYPES = new Set(["Date", "Timestamp"]);

const compactNumber = new Intl.NumberFormat(undefined, {
  notation: "compact",
  maximumFractionDigits: 2,
});

function parseTime(value: unknown): number {
  if (typeof value !== "string") return NaN;
  return Date.parse(value.replace(" ", "T").replace(/(\.\d{3})\d+/, "$1"));
}

// Evenly spaced "nice" tick values across [min, max].
function niceTicks(min: number, max: number, count: number): number[] {
  if (!Number.isFinite(min) || !Number.isFinite(max) || min === max)
    return [min];
  const step0 = (max - min) / count;
  const mag = 10 ** Math.floor(Math.log10(step0));
  const norm = step0 / mag;
  const step = (norm >= 5 ? 10 : norm >= 2 ? 5 : norm >= 1 ? 2 : 1) * mag;
  const ticks: number[] = [];
  for (
    let t = Math.ceil(min / step) * step;
    t <= max + step * 1e-9;
    t += step
  ) {
    ticks.push(Number(t.toFixed(10)));
  }
  return ticks;
}

// Largest-Triangle-Three-Buckets downsample, keeping visual shape.
function lttb(
  points: { x: number; y: number; label: string }[],
  threshold: number,
): typeof points {
  const n = points.length;
  if (threshold >= n || threshold < 3) return points;
  const sampled = [points[0]];
  const bucket = (n - 2) / (threshold - 2);
  let a = 0;
  for (let i = 0; i < threshold - 2; i += 1) {
    const start = Math.floor((i + 1) * bucket) + 1;
    const end = Math.min(Math.floor((i + 2) * bucket) + 1, n);
    let avgX = 0;
    let avgY = 0;
    for (let j = start; j < end; j += 1) {
      avgX += points[j].x;
      avgY += points[j].y;
    }
    const len = end - start || 1;
    avgX /= len;
    avgY /= len;
    const rangeStart = Math.floor(i * bucket) + 1;
    const rangeEnd = Math.floor((i + 1) * bucket) + 1;
    const pa = points[a];
    let best = rangeStart;
    let bestArea = -1;
    for (let j = rangeStart; j < rangeEnd; j += 1) {
      const area = Math.abs(
        (pa.x - avgX) * (points[j].y - pa.y) -
          (pa.x - points[j].x) * (avgY - pa.y),
      );
      if (area > bestArea) {
        bestArea = area;
        best = j;
      }
    }
    sampled.push(points[best]);
    a = best;
  }
  sampled.push(points[n - 1]);
  return sampled;
}

function useElementWidth() {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(720);
  useEffect(() => {
    const element = ref.current;
    if (!element) return;
    const observer = new ResizeObserver((entries) => {
      const measured = entries[0]?.contentRect.width;
      if (measured) setWidth(measured);
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return [ref, width] as const;
}

type Mark = "line" | "area" | "bar" | "scatter";

function Chart({ page }: { page: Page }) {
  const tagged = page.columns.map((column, index) => ({ ...column, index }));
  const numeric = tagged.filter((column) => NUMERIC_TYPES.has(column.type));
  const temporal = tagged.filter((column) => TEMPORAL_TYPES.has(column.type));
  const categorical = tagged.filter(
    (column) =>
      !NUMERIC_TYPES.has(column.type) && !TEMPORAL_TYPES.has(column.type),
  );

  const defaultX = temporal[0]?.index ?? categorical[0]?.index ?? -1;
  const [xIndex, setXIndex] = useState(defaultX);
  const [yIndex, setYIndex] = useState(
    numeric.find((column) => column.index !== defaultX)?.index ??
      numeric[0]?.index ??
      -1,
  );
  const xColumn = xIndex >= 0 ? page.columns[xIndex] : null;
  const xIsCategory =
    !!xColumn &&
    !NUMERIC_TYPES.has(xColumn.type) &&
    !TEMPORAL_TYPES.has(xColumn.type);
  const [mark, setMark] = useState<Mark>(xIsCategory ? "bar" : "line");

  const [wrapRef, width] = useElementWidth();
  const svgRef = useRef<SVGSVGElement>(null);
  const [hover, setHover] = useState<{
    px: number;
    py: number;
    label: string;
    y: number;
  } | null>(null);

  if (yIndex < 0) {
    return (
      <div className="chart" ref={wrapRef}>
        <p className="chart-empty">
          No numeric column to plot — add an aggregate to the query.
        </p>
      </div>
    );
  }

  const xValue = (row: unknown[], position: number): number => {
    if (xIndex < 0) return position;
    const cell = row[xIndex];
    if (TEMPORAL_TYPES.has(xColumn!.type)) return parseTime(cell);
    return typeof cell === "number" ? cell : NaN;
  };

  const collected: { x: number; y: number; label: string }[] = [];
  page.rows.forEach((row, position) => {
    const y = row[yIndex];
    if (typeof y !== "number" || !Number.isFinite(y)) return;
    const x = xIsCategory ? position : xValue(row, position);
    if (!xIsCategory && !Number.isFinite(x)) return;
    collected.push({
      x,
      y,
      label: xIndex >= 0 ? rawCellValue(row[xIndex]) : String(position + 1),
    });
  });

  let points = collected;
  let truncated = 0;
  if (xIsCategory) {
    if (points.length > 60) {
      truncated = points.length - 60;
      points = points.slice(0, 60);
    }
  } else {
    points = [...collected].sort((a, b) => a.x - b.x);
    if (points.length > 2000) points = lttb(points, 2000);
  }

  const height = Math.min(460, Math.max(240, Math.round(width * 0.5)));
  const margin = { top: 12, right: 18, bottom: 42, left: 62 };
  const innerW = Math.max(1, width - margin.left - margin.right);
  const innerH = Math.max(1, height - margin.top - margin.bottom);

  if (points.length === 0) {
    return (
      <div className="chart" ref={wrapRef}>
        <ChartToolbar
          {...{ xIndex, setXIndex, yIndex, setYIndex, mark, setMark }}
          columns={page.columns}
          numeric={numeric}
        />
        <p className="chart-empty">No plottable rows in this result.</p>
      </div>
    );
  }

  const ys = points.map((point) => point.y);
  let yMin = Math.min(...ys);
  let yMax = Math.max(...ys);
  if (yMin === yMax) {
    yMin -= 1;
    yMax += 1;
  }
  if (mark === "bar" || mark === "area") {
    if (yMin > 0) yMin = 0;
    if (yMax < 0) yMax = 0;
  } else {
    const pad = (yMax - yMin) * 0.06;
    yMin -= pad;
    yMax += pad;
  }
  const yTicks = niceTicks(yMin, yMax, 4);
  const yScale = (value: number) =>
    margin.top + innerH - ((value - yMin) / (yMax - yMin)) * innerH;

  const step = innerW / points.length;
  const xs = points.map((point) => point.x);
  let xMin = Math.min(...xs);
  let xMax = Math.max(...xs);
  if (xMin === xMax) {
    xMin -= 1;
    xMax += 1;
  }
  const linearX = (value: number) =>
    margin.left + ((value - xMin) / (xMax - xMin)) * innerW;

  const plotted = points.map((point, index) => ({
    ...point,
    px: xIsCategory ? margin.left + step * (index + 0.5) : linearX(point.x),
    py: yScale(point.y),
  }));

  const baselineY = yScale(Math.max(yMin, Math.min(0, yMax)));
  const linePath = plotted
    .map((point, index) => `${index ? "L" : "M"}${point.px},${point.py}`)
    .join(" ");

  const isTime = !!xColumn && TEMPORAL_TYPES.has(xColumn.type);
  const spanMs = xMax - xMin;
  const formatX = (value: number, label: string): string => {
    if (xIsCategory)
      return label.length > 12 ? `${label.slice(0, 11)}…` : label;
    if (xIndex < 0) return String(Math.round(value));
    if (isTime) {
      const date = new Date(value);
      return spanMs < 86_400_000
        ? date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })
        : date.toLocaleDateString();
    }
    return compactNumber.format(value);
  };

  const xTicks = xIsCategory
    ? plotted
        .filter(
          (_, index) =>
            index % Math.ceil(plotted.length / 12) === 0 ||
            plotted.length <= 12,
        )
        .map((point) => ({ x: point.px, text: formatX(point.x, point.label) }))
    : niceTicks(xMin, xMax, 6).map((value) => ({
        x: linearX(value),
        text: formatX(value, ""),
      }));
  const rotateX = xIsCategory && plotted.length > 8;

  const handleMove = (event: ReactMouseEvent) => {
    const svg = svgRef.current;
    if (!svg) return;
    const mx = event.clientX - svg.getBoundingClientRect().left;
    let nearest = plotted[0];
    for (const point of plotted) {
      if (Math.abs(point.px - mx) < Math.abs(nearest.px - mx)) nearest = point;
    }
    setHover({
      px: nearest.px,
      py: nearest.py,
      label: nearest.label,
      y: nearest.y,
    });
  };

  return (
    <div className="chart" ref={wrapRef}>
      <ChartToolbar
        {...{ xIndex, setXIndex, yIndex, setYIndex, mark, setMark }}
        columns={page.columns}
        numeric={numeric}
      />
      <div className="chart-canvas">
        <svg
          ref={svgRef}
          width={width}
          height={height}
          onMouseMove={handleMove}
          onMouseLeave={() => setHover(null)}
        >
          {yTicks.map((tick) => {
            const y = yScale(tick);
            return (
              <g key={tick}>
                <line
                  className="chart-grid"
                  x1={margin.left}
                  x2={width - margin.right}
                  y1={y}
                  y2={y}
                />
                <text
                  className="chart-axis"
                  x={margin.left - 8}
                  y={y + 3}
                  textAnchor="end"
                >
                  {compactNumber.format(tick)}
                </text>
              </g>
            );
          })}
          {xTicks.map((tick, index) => (
            <text
              key={index}
              className="chart-axis"
              x={tick.x}
              y={height - margin.bottom + 16}
              textAnchor={rotateX ? "end" : "middle"}
              transform={
                rotateX
                  ? `rotate(-30 ${tick.x} ${height - margin.bottom + 16})`
                  : undefined
              }
            >
              {tick.text}
            </text>
          ))}

          {mark === "area" && (
            <path
              className="chart-area"
              d={`${linePath} L${plotted[plotted.length - 1].px},${baselineY} L${plotted[0].px},${baselineY} Z`}
            />
          )}
          {(mark === "line" || mark === "area") && (
            <path className="chart-line" d={linePath} />
          )}
          {mark === "bar" &&
            plotted.map((point, index) => (
              <rect
                key={index}
                className="chart-bar"
                x={point.px - Math.min(step * 0.4, 22)}
                width={Math.min(step * 0.8, 44)}
                y={Math.min(point.py, baselineY)}
                height={Math.abs(baselineY - point.py)}
              />
            ))}
          {mark === "scatter" &&
            plotted.map((point, index) => (
              <circle
                key={index}
                className="chart-dot"
                cx={point.px}
                cy={point.py}
                r={2.5}
              />
            ))}

          {hover && (
            <line
              className="chart-crosshair"
              x1={hover.px}
              x2={hover.px}
              y1={margin.top}
              y2={margin.top + innerH}
            />
          )}
        </svg>
        {hover && (
          <div
            className="chart-tip"
            style={{ left: hover.px + 10, top: hover.py }}
          >
            <strong>
              {displayCellValue(hover.y, page.columns[yIndex].type)}
            </strong>
            <span>{hover.label}</span>
          </div>
        )}
      </div>
      {truncated > 0 && (
        <p className="chart-note">
          Showing the first 60 categories (+{truncated} more).
        </p>
      )}
    </div>
  );
}

function ChartToolbar({
  columns,
  numeric,
  xIndex,
  setXIndex,
  yIndex,
  setYIndex,
  mark,
  setMark,
}: {
  columns: Column[];
  numeric: { name: string; index: number }[];
  xIndex: number;
  setXIndex: (value: number) => void;
  yIndex: number;
  setYIndex: (value: number) => void;
  mark: Mark;
  setMark: (value: Mark) => void;
}) {
  return (
    <div className="chart-toolbar">
      <label>
        x
        <select
          value={xIndex}
          onChange={(event) => setXIndex(Number(event.target.value))}
        >
          <option value={-1}>(row index)</option>
          {columns.map((column, index) => (
            <option key={column.name} value={index}>
              {column.name}
            </option>
          ))}
        </select>
      </label>
      <label>
        y
        <select
          value={yIndex}
          onChange={(event) => setYIndex(Number(event.target.value))}
        >
          {numeric.map((column) => (
            <option key={column.name} value={column.index}>
              {column.name}
            </option>
          ))}
        </select>
      </label>
      <label>
        mark
        <select
          value={mark}
          onChange={(event) => setMark(event.target.value as Mark)}
        >
          <option value="line">line</option>
          <option value="area">area</option>
          <option value="bar">bar</option>
          <option value="scatter">scatter</option>
        </select>
      </label>
    </div>
  );
}

function csvField(value: unknown): string {
  if (value === null || value === undefined) return "";
  const text = String(value);
  return /[",\r\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
}

function toCsv(page: Page): string {
  const header = page.columns.map((column) => csvField(column.name)).join(",");
  const body = page.rows.map((row) => row.map(csvField).join(",")).join("\r\n");
  return `${header}\r\n${body}`;
}

function computeStats(page: Page, index: number): [string, string][] {
  const type = page.columns[index].type;
  const values = page.rows.map((row) => row[index]);
  const present = values.filter((value) => value !== null);
  const stats: [string, string][] = [
    ["n", String(present.length)],
    ["nulls", String(values.length - present.length)],
  ];
  if (NUMERIC_TYPES.has(type)) {
    const nums = present.filter(
      (value): value is number => typeof value === "number",
    );
    if (nums.length) {
      const sorted = [...nums].sort((a, b) => a - b);
      const mid = Math.floor(sorted.length / 2);
      const median =
        sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
      const mean = nums.reduce((a, b) => a + b, 0) / nums.length;
      stats.push(
        ["min", displayCellValue(sorted[0], type)],
        ["max", displayCellValue(sorted[sorted.length - 1], type)],
        ["mean", displayCellValue(mean, "Float64")],
        ["median", displayCellValue(median, "Float64")],
      );
    }
  } else if (TEMPORAL_TYPES.has(type)) {
    const sorted = present.map(String).sort();
    if (sorted.length) {
      stats.push(["min", sorted[0]], ["max", sorted[sorted.length - 1]]);
    }
  } else {
    const counts = new Map<string, number>();
    for (const value of present) {
      const key = String(value);
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }
    let top = "";
    let topCount = 0;
    for (const [key, count] of counts) {
      if (count > topCount) {
        top = key;
        topCount = count;
      }
    }
    stats.push(["distinct", String(counts.size)]);
    if (top) stats.push(["top", `${top} (${topCount})`]);
  }
  return stats;
}

function ColumnStats({
  page,
  index,
  onClose,
}: {
  page: Page;
  index: number;
  onClose: () => void;
}) {
  const stats = computeStats(page, index);
  const partial = page.rows.length < page.total_rows;
  return (
    <div className="column-stats">
      <strong>{page.columns[index].name}</strong>
      {stats.map(([key, value]) => (
        <span key={key}>
          <i>{key}</i> {value}
        </span>
      ))}
      {partial && (
        <span className="column-stats-scope">
          over {page.rows.length.toLocaleString()} loaded rows
        </span>
      )}
      <button onClick={onClose}>×</button>
    </div>
  );
}

function Grid({ page }: { page: Page }) {
  const parentRef = useRef<HTMLDivElement>(null);
  const [statsColumn, setStatsColumn] = useState<number | null>(null);
  const virtualizer = useVirtualizer({
    count: page.rows.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => 30,
    overscan: 12,
  });
  const columns = {
    gridTemplateColumns: `repeat(${page.columns.length}, minmax(140px, 1fr))`,
  };
  // Execute responses are deliberately capped at 200 rows. Rendering that
  // bounded first page directly avoids relying on a scroll-container size
  // measurement before the result pane is laid out; accumulated pages remain
  // virtualized.
  const isBoundedPage = page.rows.length <= 200;
  const bodyStyle = isBoundedPage
    ? undefined
    : { height: virtualizer.getTotalSize() };
  const renderRow = (
    row: unknown[],
    key: string | number,
    transform?: string,
  ) => (
    <div
      className={`grid-row${isBoundedPage ? " direct-row" : ""}`}
      key={key}
      style={{ ...columns, transform }}
    >
      {row.map((value, index) => {
        const column = page.columns[index];
        const raw = rawCellValue(value);
        return (
          <span
            className="cell-value"
            key={column.name}
            title={raw}
            onCopy={(event) => {
              event.clipboardData.setData("text/plain", raw);
              event.preventDefault();
            }}
          >
            {value === null ? (
              <em>NULL</em>
            ) : (
              displayCellValue(value, column.type)
            )}
          </span>
        );
      })}
    </div>
  );
  return (
    <div className="grid-wrap">
      {statsColumn !== null && (
        <ColumnStats
          page={page}
          index={statsColumn}
          onClose={() => setStatsColumn(null)}
        />
      )}
      <div className="result-grid" ref={parentRef}>
        <div className="grid-header" style={columns}>
          {page.columns.map((column, index) => (
            <button
              className={statsColumn === index ? "active" : ""}
              key={column.name}
              title={`Column stats for ${column.name}`}
              onClick={() =>
                setStatsColumn(statsColumn === index ? null : index)
              }
            >
              {column.name} <small>{column.type}</small>
            </button>
          ))}
        </div>
        <div className="grid-body" style={bodyStyle}>
          {isBoundedPage
            ? page.rows.map((row, index) => renderRow(row, index))
            : virtualizer
                .getVirtualItems()
                .map((item) =>
                  renderRow(
                    page.rows[item.index],
                    String(item.key),
                    `translateY(${item.start}px)`,
                  ),
                )}
        </div>
      </div>
    </div>
  );
}

function App() {
  const [source, setSource] = useState(initialQuery);
  const [tableResults, setTableResults] = useState<TableResult[]>([]);
  const [activeResultId, setActiveResultId] = useState<string>();
  const [environment, setEnvironment] = useState<EnvironmentTable[]>([]);
  const [error, setError] = useState<string>();
  const [errorAt, setErrorAt] = useState<{ line: number; column?: number }>();
  const [scalar, setScalar] = useState<unknown>();
  const [running, setRunning] = useState(false);
  const [elapsedMs, setElapsedMs] = useState<number>();
  const [files, setFiles] = useState<FileListing>();
  const [filesError, setFilesError] = useState<string>();
  const [demo, setDemo] = useState(false);
  const [demoLoading, setDemoLoading] = useState(false);
  const [showWelcome, setShowWelcome] = useState(() => !welcomeDismissed());
  const [showCheatsheet, setShowCheatsheet] = useState(false);
  const [resultView, setResultView] = useState<"table" | "chart">("table");
  const [copied, setCopied] = useState(false);
  const [theme, setTheme] = useState<"dark" | "light">(readTheme);
  const runRef = useRef<() => void>(() => {});
  const editorRef = useRef<MonacoEditor.IStandaloneCodeEditor | null>(null);
  const monacoRef = useRef<Parameters<OnMount>[1] | null>(null);
  const environmentRef = useRef<EnvironmentTable[]>([]);

  const refreshEnvironment = useCallback(async () => {
    const response = await api<Environment>("/api/v1/environment");
    setEnvironment(response.tables);
  }, []);
  useEffect(() => {
    void refreshEnvironment();
  }, [refreshEnvironment]);

  useEffect(() => {
    api<{ demo: boolean }>("/api/v1/config")
      .then((config) => setDemo(config.demo))
      .catch(() => setDemo(false));
  }, []);

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    try {
      localStorage.setItem(THEME_KEY, theme);
    } catch {
      // Ignore storage failures.
    }
  }, [theme]);

  const loadExample = useCallback((label: string) => {
    const example = examples.find((entry) => entry.label === label);
    if (!example) return;
    setSource(example.source);
    editorRef.current?.focus();
  }, []);

  const loadDemo = useCallback(async () => {
    setDemoLoading(true);
    setError(undefined);
    try {
      const response = await api<Environment>("/api/v1/demo", {
        method: "POST",
      });
      setEnvironment(response.tables);
      setDemo(true);
    } catch (cause) {
      const raw =
        cause instanceof Error ? cause.message : "Could not load sample data";
      let message = raw;
      try {
        message = (JSON.parse(raw) as { error?: string }).error ?? raw;
      } catch {
        // Not JSON; use the raw text.
      }
      setError(message);
    } finally {
      setDemoLoading(false);
    }
  }, []);

  const refreshFiles = useCallback(async (path = "") => {
    try {
      const response = await api<FileListing>(
        `/api/v1/files?path=${encodeURIComponent(path)}`,
      );
      setFiles(response);
      setFilesError(undefined);
    } catch (cause) {
      setFilesError(
        cause instanceof Error ? cause.message : "Could not list files",
      );
    }
  }, []);
  useEffect(() => {
    void refreshFiles();
  }, [refreshFiles]);

  const setEditorMarkers = useCallback(
    (err?: { message: string; line?: number; column?: number }) => {
      const monaco = monacoRef.current;
      const model = editorRef.current?.getModel();
      if (!monaco || !model) return;
      const markers =
        err && err.line
          ? [
              {
                message: err.message,
                severity: monaco.MarkerSeverity.Error,
                startLineNumber: err.line,
                startColumn: err.column ?? 1,
                endLineNumber: err.line,
                endColumn: (err.column ?? 1) + 1,
              },
            ]
          : [];
      monaco.editor.setModelMarkers(model, "ibex", markers);
    },
    [],
  );

  const run = useCallback(async () => {
    setRunning(true);
    setError(undefined);
    setErrorAt(undefined);
    setEditorMarkers(undefined);
    setScalar(undefined);
    setElapsedMs(undefined);
    setTableResults([]);
    setActiveResultId(undefined);
    try {
      const response = await api<ExecuteResponse>("/api/v1/execute", {
        method: "POST",
        body: JSON.stringify({ source, limit: 200 }),
      });
      setEnvironment(response.environment.tables);
      setElapsedMs(response.elapsed_ms);
      if (!response.ok) {
        setError(response.error?.message ?? "Query failed");
        if (response.error?.line !== undefined) {
          setErrorAt({
            line: response.error.line,
            column: response.error.column,
          });
        }
        setEditorMarkers(response.error);
        return;
      }
      const tables =
        response.results ??
        (response.result?.kind === "table" && response.result_id
          ? [{ result_id: response.result_id, result: response.result }]
          : []);
      setTableResults(tables);
      setActiveResultId(tables[0]?.result_id);
      if (response.result?.kind === "scalar") setScalar(response.result.value);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : "Request failed");
    } finally {
      setRunning(false);
    }
  }, [source, setEditorMarkers]);
  runRef.current = () => {
    void run();
  };
  environmentRef.current = environment;

  const remove = useCallback(async (name: string) => {
    const response = await api<Environment>(
      `/api/v1/environment/${encodeURIComponent(name)}`,
      { method: "DELETE" },
    );
    setEnvironment(response.tables);
  }, []);

  const loadMore = useCallback(async () => {
    const current = tableResults.find(
      (result) => result.result_id === activeResultId,
    );
    if (!current || current.result.rows.length >= current.result.total_rows)
      return;
    try {
      const next = await api<Page>(
        `/api/v1/results/${current.result_id}?offset=${current.result.rows.length}&limit=200`,
      );
      setTableResults((results) =>
        results.map((result) =>
          result.result_id === current.result_id
            ? {
                ...result,
                result: {
                  ...next,
                  rows: [...result.result.rows, ...next.rows],
                  offset: 0,
                },
              }
            : result,
        ),
      );
    } catch (cause) {
      setError(
        cause instanceof Error ? cause.message : "Could not load more rows",
      );
    }
  }, [activeResultId, tableResults]);

  const onMount: OnMount = (editor, monaco) => {
    editorRef.current = editor;
    monacoRef.current = monaco;
    monaco.languages.register({ id: "ibex" });
    monaco.languages.setMonarchTokensProvider("ibex", {
      keywords: KEYWORDS,
      tokenizer: {
        root: [
          [/\/\/.*$/, "comment"],
          [/"([^"\\]|\\.)*"/, "string"],
          [
            /\b(Int|Int32|Int64|Float32|Float64|String|Bool|Date|Timestamp|Series|DataFrame|TimeFrame|Stream)\b/,
            "type",
          ],
          [/\d+(\.\d+)?[smhd]?/, "number"],
          [
            /[a-zA-Z_]\w*/,
            { cases: { "@keywords": "keyword", "@default": "identifier" } },
          ],
        ],
      },
    });
    monaco.editor.setModelLanguage(editor.getModel()!, "ibex");
    editor.addAction({
      id: "run-query",
      label: "Run query",
      keybindings: [monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter],
      run: () => runRef.current(),
    });

    if (!completionRegistered) {
      completionRegistered = true;
      monaco.languages.registerCompletionItemProvider("ibex", {
        provideCompletionItems: (
          model: MonacoEditor.ITextModel,
          position: MonacoPosition,
        ) => {
          const word = model.getWordUntilPosition(position);
          const range = {
            startLineNumber: position.lineNumber,
            endLineNumber: position.lineNumber,
            startColumn: word.startColumn,
            endColumn: word.endColumn,
          };
          const K = monaco.languages.CompletionItemKind;
          const suggestions = [
            ...KEYWORDS.map((label) => ({
              label,
              kind: K.Keyword,
              insertText: label,
              range,
            })),
            ...BUILTINS.map((fn) => ({
              label: fn.name,
              kind: K.Function,
              detail: fn.signature,
              documentation: fn.summary,
              insertText: fn.name,
              range,
            })),
            ...environmentRef.current.map((table) => ({
              label: table.name,
              kind: K.Struct,
              detail: table.plan
                ? "plan"
                : table.lazy
                  ? "lazy source"
                  : `${table.rows ?? 0} rows`,
              insertText: table.name,
              range,
            })),
            ...[
              ...new Map(
                environmentRef.current
                  .flatMap((table) => table.columns)
                  .map((column) => [column.name, column]),
              ).values(),
            ].map((column) => ({
              label: column.name,
              kind: K.Field,
              detail: column.type,
              insertText: column.name,
              range,
            })),
          ];
          return { suggestions };
        },
      });
    }
  };

  // Drop a starter query onto the current line if it is blank, otherwise onto
  // the next blank line, otherwise appended on a fresh line at the end. Never
  // overwrites what the user has already typed.
  const setStarterQuery = useCallback((table: EnvironmentTable) => {
    const columns = table.columns
      .slice(0, 4)
      .map((column) => column.name)
      .join(", ");
    const snippet = `${table.name}[select { ${columns} }];`;
    const editor = editorRef.current;
    const model = editor?.getModel();
    if (!editor || !model) {
      setSource((current) =>
        current.trim()
          ? `${current.replace(/\n*$/, "")}\n${snippet}\n`
          : snippet,
      );
      return;
    }
    const lineCount = model.getLineCount();
    const cursorLine = editor.getPosition()?.lineNumber ?? lineCount;
    const isBlank = (line: number) => model.getLineContent(line).trim() === "";

    let target = isBlank(cursorLine) ? cursorLine : 0;
    for (
      let line = cursorLine + 1;
      target === 0 && line <= lineCount;
      line += 1
    ) {
      if (isBlank(line)) target = line;
    }

    if (target !== 0) {
      editor.executeEdits("environment", [
        {
          range: {
            startLineNumber: target,
            startColumn: 1,
            endLineNumber: target,
            endColumn: model.getLineMaxColumn(target),
          },
          text: snippet,
          forceMoveMarkers: true,
        },
      ]);
      editor.setPosition({ lineNumber: target, column: snippet.length + 1 });
    } else {
      const endColumn = model.getLineMaxColumn(lineCount);
      editor.executeEdits("environment", [
        {
          range: {
            startLineNumber: lineCount,
            startColumn: endColumn,
            endLineNumber: lineCount,
            endColumn,
          },
          text: `\n${snippet}`,
          forceMoveMarkers: true,
        },
      ]);
      editor.setPosition({
        lineNumber: lineCount + 1,
        column: snippet.length + 1,
      });
    }
    editor.focus();
  }, []);

  const insertSnippet = useCallback((text: string) => {
    const editor = editorRef.current;
    if (!editor) {
      setSource((current) => (current ? `${current}\n${text}` : text));
      return;
    }
    const selection = editor.getSelection();
    if (selection)
      editor.executeEdits("environment", [
        { range: selection, text, forceMoveMarkers: true },
      ]);
    editor.focus();
  }, []);
  const insertFilePath = useCallback(
    (path: string) => insertSnippet(JSON.stringify(path)),
    [insertSnippet],
  );

  const jumpToError = useCallback(() => {
    const editor = editorRef.current;
    if (!editor || !errorAt) return;
    editor.revealLineInCenter(errorAt.line);
    editor.setPosition({
      lineNumber: errorAt.line,
      column: errorAt.column ?? 1,
    });
    editor.focus();
  }, [errorAt]);

  const page = tableResults.find(
    (result) => result.result_id === activeResultId,
  )?.result;
  const resultSummary = useMemo(
    () =>
      page
        ? `${page.total_rows.toLocaleString()} rows`
        : scalar !== undefined
          ? "Scalar result"
          : "No result",
    [page, scalar],
  );

  const exportCsv = useCallback(() => {
    if (!page) return;
    const blob = new Blob([toCsv(page)], { type: "text/csv;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = "ibex-result.csv";
    document.body.append(anchor);
    anchor.click();
    anchor.remove();
    URL.revokeObjectURL(url);
  }, [page]);
  const copyCsv = useCallback(async () => {
    if (!page) return;
    try {
      await navigator.clipboard.writeText(toCsv(page));
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1200);
    } catch {
      // Clipboard unavailable (blocked / insecure context); ignore.
    }
  }, [page]);

  return (
    <main>
      <aside>
        <header>
          <strong>Environment</strong>
          <button onClick={() => void refreshEnvironment()}>↻</button>
        </header>
        {!demo && (
          <button
            className="load-demo"
            disabled={demoLoading}
            onClick={() => void loadDemo()}
          >
            {demoLoading ? "Loading…" : "＋ Load sample data"}
          </button>
        )}
        {environment.map((table) => (
          <section className="binding" key={table.name}>
            <div>
              <button
                className="binding-name"
                title={`Load a starter query for ${table.name}`}
                onClick={() => setStarterQuery(table)}
              >
                {table.name}
              </button>
              <button
                title={`Remove ${table.name}`}
                onClick={() => void remove(table.name)}
              >
                ×
              </button>
            </div>
            <small>
              {table.plan
                ? "plan"
                : table.lazy
                  ? "lazy source"
                  : `${(table.rows ?? 0).toLocaleString()} rows`}
            </small>
            {table.columns.map((column) => (
              <button
                className="binding-column"
                key={column.name}
                title={`Insert ${column.name}`}
                onClick={() => insertSnippet(column.name)}
              >
                {column.name} <i>{column.type}</i>
              </button>
            ))}
          </section>
        ))}
        <section className="file-explorer">
          <header>
            <strong>Files</strong>
            <button onClick={() => void refreshFiles(files?.path)}>↻</button>
          </header>
          {files?.path && (
            <button
              className="file-entry parent"
              onClick={() =>
                void refreshFiles(files.path.split("/").slice(0, -1).join("/"))
              }
            >
              ..
            </button>
          )}
          {files?.entries.map((entry) => (
            <button
              className="file-entry"
              key={entry.relative_path}
              onClick={() =>
                entry.directory && void refreshFiles(entry.relative_path)
              }
              onDoubleClick={() =>
                !entry.directory && insertFilePath(entry.path)
              }
              title={entry.path}
            >
              {entry.directory ? "▸ " : ""}
              {entry.name}
            </button>
          ))}
          {!files && !filesError && (
            <small className="files-loading">Loading…</small>
          )}
          {filesError && <small className="files-error">{filesError}</small>}
        </section>
      </aside>
      <section className="workspace">
        <header className="toolbar">
          <div className="brand">
            <strong>Ibex</strong>
            <small>Typed columnar DataFrame &amp; TimeFrame DSL</small>
            <nav className="brand-links">
              <a
                href="https://ibexlang.org/docs.html"
                target="_blank"
                rel="noreferrer"
              >
                Docs
              </a>
              <a
                href="https://ibexlang.org/cheatsheet.html"
                target="_blank"
                rel="noreferrer"
              >
                Cheatsheet
              </a>
              <a
                href="https://github.com/bobjansen/Ibex"
                target="_blank"
                rel="noreferrer"
              >
                GitHub
              </a>
            </nav>
          </div>
          <div className="toolbar-actions">
            <select
              className="examples"
              value=""
              onChange={(event) => loadExample(event.target.value)}
            >
              <option value="">Examples…</option>
              {examples.map((example) => (
                <option key={example.label} value={example.label}>
                  {example.label}
                </option>
              ))}
            </select>
            <button onClick={() => setShowCheatsheet(true)}>Cheatsheet</button>
            <button
              className="icon-button"
              title={`Switch to ${theme === "dark" ? "light" : "dark"} theme`}
              onClick={() =>
                setTheme((current) => (current === "dark" ? "light" : "dark"))
              }
            >
              {theme === "dark" ? "☾" : "☀"}
            </button>
            <button
              className="run"
              disabled={running}
              onClick={() => void run()}
            >
              {running ? "Running…" : "Run"}
              <kbd>⌘↵</kbd>
            </button>
          </div>
        </header>
        <div className="editor">
          <Editor
            height="100%"
            theme={theme === "light" ? "light" : "vs-dark"}
            defaultLanguage="ibex"
            value={source}
            onChange={(value) => setSource(value ?? "")}
            onMount={onMount}
            options={{
              minimap: { enabled: false },
              fontSize: 14,
              automaticLayout: true,
            }}
          />
        </div>
        <section className="output-pane">
          {error && (
            <div className="error">
              <div className="error-head">
                <strong>Query error</strong>
                {errorAt && (
                  <button onClick={jumpToError}>
                    Line {errorAt.line}
                    {errorAt.column ? `, col ${errorAt.column}` : ""}
                  </button>
                )}
              </div>
              <pre>{error}</pre>
            </div>
          )}
          <section className="results">
            <header>
              <strong>Results</strong>
              <span>{running ? "Running…" : resultSummary}</span>
              {running && <span className="run-bar" />}
              {elapsedMs !== undefined && (
                <span className="query-timing">
                  {elapsedMs.toFixed(elapsedMs < 10 ? 2 : 1)} ms
                </span>
              )}
              {page && page.rows.length < page.total_rows && (
                <button onClick={() => void loadMore()}>Load more</button>
              )}
              {page && (
                <div className="result-view-toggle">
                  <button
                    className={resultView === "table" ? "active" : ""}
                    onClick={() => setResultView("table")}
                  >
                    Table
                  </button>
                  <button
                    className={resultView === "chart" ? "active" : ""}
                    onClick={() => setResultView("chart")}
                  >
                    Chart
                  </button>
                </div>
              )}
              {page && (
                <div className="results-export">
                  <button onClick={exportCsv}>
                    {page.rows.length < page.total_rows
                      ? `Export CSV (first ${page.rows.length.toLocaleString()})`
                      : "Export CSV"}
                  </button>
                  <button onClick={() => void copyCsv()}>
                    {copied ? "Copied" : "Copy"}
                  </button>
                </div>
              )}
            </header>
            {tableResults.length > 1 && (
              <nav className="result-tabs">
                {tableResults.map((result, index) => (
                  <button
                    className={
                      result.result_id === activeResultId ? "active" : ""
                    }
                    key={result.result_id}
                    onClick={() => setActiveResultId(result.result_id)}
                  >
                    Table {index + 1}
                  </button>
                ))}
              </nav>
            )}
            {running ? (
              <div className="results-skeleton">
                {Array.from({ length: 9 }, (_, index) => (
                  <div className="skeleton-row" key={index} />
                ))}
              </div>
            ) : page ? (
              resultView === "chart" ? (
                <Chart key={activeResultId} page={page} />
              ) : (
                <Grid page={page} />
              )
            ) : scalar !== undefined ? (
              <output>{String(scalar)}</output>
            ) : (
              !error && (
                <div className="results-empty">
                  Run a query (⌘↵) to see results — or pick one from the
                  Examples menu.
                </div>
              )
            )}
          </section>
        </section>
      </section>
      {showCheatsheet && (
        <div
          className="welcome-backdrop"
          onClick={() => setShowCheatsheet(false)}
        >
          <div
            className="cheatsheet-card"
            onClick={(event) => event.stopPropagation()}
          >
            <header>
              <strong>Ibex bracket syntax</strong>
              <button onClick={() => setShowCheatsheet(false)}>Close</button>
            </header>
            <p className="cheatsheet-intro">
              A table expression is <code>name[clause, clause, …]</code>.
              Clauses run left to right. Click an entry to load it into the
              editor.
            </p>
            <dl>
              {cheatsheet.map((entry) => (
                <div
                  className="cheatsheet-entry"
                  key={entry.title}
                  onClick={() => {
                    setSource(entry.code);
                    setShowCheatsheet(false);
                    editorRef.current?.focus();
                  }}
                >
                  <dt>{entry.title}</dt>
                  <dd>
                    <pre>{entry.code}</pre>
                    <span>{entry.note}</span>
                  </dd>
                </div>
              ))}
            </dl>
            <p className="cheatsheet-more">
              Full reference:{" "}
              <a
                href="https://ibexlang.org/cheatsheet.html"
                target="_blank"
                rel="noreferrer"
              >
                cheatsheet
              </a>{" "}
              ·{" "}
              <a
                href="https://ibexlang.org/docs.html"
                target="_blank"
                rel="noreferrer"
              >
                docs
              </a>
            </p>
          </div>
        </div>
      )}
      {showWelcome && (
        <div className="welcome-backdrop">
          <div className="welcome-card">
            <strong>Welcome to Ibex</strong>
            <p>
              Ibex is a statically typed DSL for columnar DataFrame and
              time-series work, with a fast parallel interpreter. Write a query
              on the left, press <kbd>Run</kbd>, and inspect the result grid
              below.
            </p>
            <p>
              {demo ? (
                <>
                  Four tables are preloaded: <code>trades</code>,{" "}
                  <code>reference</code> (symbol master data),{" "}
                  <code>prices</code>, and <code>samples</code>. Press Run to
                  execute the sample query, or pick one from the{" "}
                  <em>Examples</em> menu.
                </>
              ) : (
                <>
                  Load the sample tables (<code>trades</code>,{" "}
                  <code>reference</code>, <code>prices</code>,{" "}
                  <code>samples</code>) that the <em>Examples</em> menu is
                  written against, or open a data file from the Files panel.
                </>
              )}
            </p>
            <div className="welcome-actions">
              {!demo && (
                <button
                  disabled={demoLoading}
                  onClick={() => {
                    void loadDemo();
                    dismissWelcome();
                    setShowWelcome(false);
                  }}
                >
                  {demoLoading ? "Loading…" : "Load sample data"}
                </button>
              )}
              <button
                className="run"
                onClick={() => {
                  dismissWelcome();
                  setShowWelcome(false);
                }}
              >
                Get started
              </button>
            </div>
          </div>
        </div>
      )}
    </main>
  );
}

export default App;

createRoot(document.getElementById("root")!).render(<App />);
