// Draws two published Philly Data Commons tables. Every number shown is a value read from one of
// them; this file only formats and places those values.
import { parquetReadObjects } from "https://cdn.jsdelivr.net/npm/hyparquet@1.25.6/+esm";
import { compressors } from "https://cdn.jsdelivr.net/npm/hyparquet-compressors@1.1.5/+esm";

// Where the tables are published: the only setting. For a local run the page also accepts
// ?base=<url>, for example ?base=/data/public/.
// The HTTPS address of the Lake (data.phl.io): a page served over HTTPS can only read HTTPS.
const DATA_BASE_URL = "https://storage.googleapis.com/data.phl.io/";

const base = new URL(new URLSearchParams(location.search).get("base") || DATA_BASE_URL, location.href);
const tableUrl = (id) => new URL(`public_safety/${id}/${id}.parquet`, base).href;

const COLORS = { nonfatal: "#257de0", fatal: "#f47230", text: "#4a4f57", grid: "#eceef1" };
const fmt = new Intl.NumberFormat("en-US");
const $ = (id) => document.getElementById(id);
// "2026-12-13" as "December 13, 2026", without time zone shifts.
const fmtDay = (iso, opts = { month: "long", day: "numeric", year: "numeric" }) =>
  new Date(`${iso.slice(0, 10)}T00:00:00Z`).toLocaleDateString("en-US", { ...opts, timeZone: "UTC" });

async function readTable(id, columns) {
  const res = await fetch(tableUrl(id));
  if (!res.ok) throw new Error(`${id}: HTTP ${res.status}`);
  const file = await res.arrayBuffer();
  return { rows: await parquetReadObjects({ file, columns, compressors }), bytes: file.byteLength };
}

const [statsTable, shootingsTable] = await Promise.all([
  readTable("philly_gun_violence_dashboard_stats"),
  readTable("philly_gun_violence_dashboard_shootings", ["year", "date", "fatal", "lon", "lat"]),
]).catch((err) => {
  $("status").textContent = `Could not load the data (${err.message}).`;
  throw err;
});
const stats = statsTable.rows[0];
const kb = Math.round((statsTable.bytes + shootingsTable.bytes) / 1024);
$("status").textContent = `Read 2 tables (${fmt.format(kb)} KB) from ${base.href}`;
$("files-link").href = new URL("catalog.json", base).href;

// --- This year so far ---------------------------------------------------------------------------
$("ytd-year").textContent = stats.current_year;
$("ytd-total").textContent = fmt.format(stats.current_total);
$("ytd-fatal").textContent = fmt.format(stats.current_fatal);
$("ytd-nonfatal").textContent = fmt.format(stats.current_nonfatal);
$("ytd-through").textContent = fmtDay(stats.shootings_data_through);
if (stats.shootings_previous_ytd != null) {
  const pct = stats.shooting_percent_change;
  const prev = `the ${fmt.format(stats.shootings_previous_ytd)} people shot by the same day in ${stats.previous_year}`;
  $("ytd-compare").textContent = pct == null ? `Compare ${prev}.`
    : pct === 0 ? `About the same as ${prev}.`
    : `${Math.abs(pct)}% ${pct < 0 ? "fewer" : "more"} than ${prev}.`;
}

// --- Per year -------------------------------------------------------------------------------------
const yearLabel = (y) => (y === stats.current_year ? `${y} (to date)` : String(y));
new Chart($("years-chart"), {
  type: "bar",
  data: {
    labels: stats.years.map((r) => yearLabel(r.year)),
    datasets: [{ label: "People shot", data: stats.years.map((r) => r.victims),
                 backgroundColor: COLORS.nonfatal, borderRadius: 4 }],
  },
  options: {
    maintainAspectRatio: false,
    plugins: { legend: { display: false } },
    scales: {
      x: { grid: { display: false }, ticks: { color: COLORS.text } },
      y: { ticks: { color: COLORS.text }, grid: { color: COLORS.grid } },
    },
  },
});
$("years-table").tBodies[0].innerHTML = stats.years.map((r) =>
  `<tr><th scope="row">${yearLabel(r.year)}</th><td>${fmt.format(r.victims)}</td></tr>`).join("");

// --- Year picker: categories and map ------------------------------------------------------------
const select = $("year-select");
select.innerHTML = [...stats.years].reverse()
  .map((r) => `<option value="${r.year}">${yearLabel(r.year)}</option>`).join("")
  + `<option value="all">All years since ${stats.minimum_year}</option>`;

// Display labels for the category keys the table uses.
const CHARTS = [
  ["outcome", "Outcome", [["true", "Fatal"], ["false", "Nonfatal"]]],
  ["gender", "Sex", [["M", "Male"], ["F", "Female"]]],
  ["race", "Race and ethnicity", [["B", "Black (non-Hispanic)"], ["H", "Hispanic"], ["W", "White (non-Hispanic)"],
                                  ["A", "Asian"], ["Other/Unknown", "Other or unknown"]]],
  ["age", "Age", [["Younger than 18", "Under 18"], ["18 to 30", "18 to 30"], ["31 to 45", "31 to 45"],
                  ["Older than 45", "Over 45"], ["Unknown", "Unknown"]]],
];

function drawCategories(year) {
  const summary = stats.category_summaries.find((s) => s.year === year);
  $("categories").innerHTML = CHARTS.map(([key, title, labels]) => `
    <div class="category"><h3>${title}</h3>${labels.map(([value, label]) => {
      const n = summary[key][value];
      const share = ((n / summary.total) * 100).toFixed(1);
      const cls = key === "outcome" ? (value === "true" ? "fatal" : "") : "";
      return `<div class="bar-row" title="${label}: ${fmt.format(n)}">
        <span class="bar-label">${label}</span>
        <span class="bar-track"><span class="bar ${cls}" style="width:${share}%"></span></span>
        <span class="bar-value">${fmt.format(n)} <small>${share}%</small></span>
      </div>`;
    }).join("")}</div>`).join("");
}

const map = L.map("map", { preferCanvas: true }).setView([39.99, -75.13], 11);
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 18,
  attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
}).addTo(map);
const layer = L.layerGroup().addTo(map);

function drawPoints(year) {
  layer.clearLayers();
  for (const p of shootingsTable.rows) {
    if ((year !== null && p.year !== year) || p.lat == null) continue;
    L.circleMarker([p.lat, p.lon], {
      radius: 3.5, weight: 0.5, color: "#fff", fillOpacity: 0.8,
      fillColor: p.fatal ? COLORS.fatal : COLORS.nonfatal,
    }).bindPopup(`<strong>${fmtDay(p.date)}</strong><br>${p.fatal ? "Fatal" : "Nonfatal"}`).addTo(layer);
  }
}

function show() {
  const year = select.value === "all" ? null : Number(select.value);
  const name = year === null ? `all years since ${stats.minimum_year}` : yearLabel(year);
  document.querySelectorAll(".year-name").forEach((el) => { el.textContent = name; });
  drawCategories(year);
  drawPoints(year);
}
select.addEventListener("change", show);
show();
