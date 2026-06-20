const DATA_URL = "./data/aggregation_result.csv";

const fallbackRows = [
  { statDate: "2018-08-30", statHour: "19", airlineCode: "CA", successCount: 5 },
  { statDate: "2018-08-30", statHour: "19", airlineCode: "CZ", successCount: 3 },
  { statDate: "2018-08-30", statHour: "19", airlineCode: "MU", successCount: 2 }
];

const airlineNames = {
  "3U": "四川航空",
  "8L": "祥鹏航空",
  "9C": "春秋航空",
  CA: "中国国际航空",
  CZ: "中国南方航空",
  MU: "中国东方航空",
  HU: "海南航空",
  MF: "厦门航空",
  FM: "上海航空",
  SC: "山东航空",
  ZH: "深圳航空",
  JD: "首都航空",
  GS: "天津航空",
  HX: "香港航空",
  CX: "国泰航空",
  KA: "港龙航空",
  BR: "长荣航空",
  CI: "中华航空"
};

const state = {
  rows: [],
  source: "loading",
  invalidRows: 0,
  currentPage: 1
};

const formatNumber = new Intl.NumberFormat("zh-CN");

function parseCsv(text) {
  const lines = text.replace(/^\uFEFF/, "").split(/\r?\n/).filter((line) => line.trim().length > 0);
  const rows = [];
  let invalidRows = 0;

  lines.forEach((line, index) => {
    if (index === 0 && line.toLowerCase().startsWith("statdate")) return;
    const parts = line.split(",");
    if (parts.length < 4) {
      invalidRows++;
      return;
    }

    const successCount = Number(parts[3].trim());
    if (!Number.isFinite(successCount)) {
      invalidRows++;
      return;
    }

    rows.push({
      statDate: parts[0].trim(),
      statHour: String(parts[1].trim()).padStart(2, "0"),
      airlineCode: parts[2].trim(),
      successCount
    });
  });

  return { rows, invalidRows };
}

async function loadRows() {
  try {
    const response = await fetch(DATA_URL, { cache: "no-store" });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const parsed = parseCsv(await response.text());
    const rows = parsed.rows;
    if (!rows.length) throw new Error("CSV is empty");
    state.rows = rows;
    state.invalidRows = parsed.invalidRows;
    state.source = "csv";
  } catch (error) {
    state.rows = fallbackRows;
    state.invalidRows = 0;
    state.source = "fallback";
    console.warn("Failed to load CSV, fallback rows are used.", error);
  }
}

function groupBy(rows, key) {
  return rows.reduce((acc, row) => {
    const groupKey = row[key];
    acc[groupKey] = (acc[groupKey] || 0) + row.successCount;
    return acc;
  }, {});
}

function getFilteredRows() {
  const date = document.querySelector("#dateFilter").value;
  const hour = document.querySelector("#hourFilter").value;
  const airline = document.querySelector("#airlineFilter").value;

  return state.rows
    .filter((row) => row.statDate === date)
    .filter((row) => hour === "all" || row.statHour === hour)
    .filter((row) => airline === "all" || row.airlineCode === airline)
    .sort((a, b) => b.successCount - a.successCount);
}

function getAirlineLabel(code) {
  return airlineNames[code] ? `${code} · ${airlineNames[code]}` : code;
}

function populateFilters() {
  const dateFilter = document.querySelector("#dateFilter");
  const hourFilter = document.querySelector("#hourFilter");
  const airlineFilter = document.querySelector("#airlineFilter");
  const dates = [...new Set(state.rows.map((row) => row.statDate))].sort();
  const hours = [...new Set(state.rows.map((row) => row.statHour))].sort();
  const airlines = [...new Set(state.rows.map((row) => row.airlineCode))].sort();

  dateFilter.innerHTML = dates.map((date) => `<option value="${date}">${date}</option>`).join("");
  hourFilter.innerHTML = [
    `<option value="all">全部小时</option>`,
    ...hours.map((hour) => `<option value="${hour}">${hour}:00</option>`)
  ].join("");
  airlineFilter.innerHTML = [
    `<option value="all">全部航司</option>`,
    ...airlines.map((code) => `<option value="${code}">${getAirlineLabel(code)}</option>`)
  ].join("");
}

function renderSourceStatus() {
  const status = document.querySelector("#dataStatus");
  if (state.source === "csv") {
    status.textContent = `真实聚合数据 · ${formatNumber.format(state.rows.length)} 条`;
  } else {
    status.textContent = "备用演示数据";
  }
}

function renderMetrics(rows) {
  const total = rows.reduce((sum, row) => sum + row.successCount, 0);
  const airlineCount = new Set(rows.map((row) => row.airlineCode)).size;
  const hourTotals = groupBy(rows, "statHour");
  const peak = Object.entries(hourTotals).sort((a, b) => b[1] - a[1])[0] || ["--", 0];

  document.querySelector("#totalSuccess").textContent = formatNumber.format(total);
  document.querySelector("#airlineCount").textContent = formatNumber.format(airlineCount);
  document.querySelector("#peakHour").textContent = peak[0] === "--" ? "--" : `${peak[0]}:00`;
  document.querySelector("#peakHint").textContent = `${formatNumber.format(peak[1])} 次成功预订`;
  document.querySelector("#recordCount").textContent = formatNumber.format(rows.length);
}

function renderQualitySummary() {
  const dates = [...new Set(state.rows.map((row) => row.statDate))].sort();
  const hours = [...new Set(state.rows.map((row) => row.statHour))].sort();
  const dateRange = dates.length > 1 ? `${dates[0]} ~ ${dates[dates.length - 1]}` : (dates[0] || "--");
  const hourRange = hours.length ? `${hours[0]}:00 ~ ${hours[hours.length - 1]}:00 · ${hours.length} 小时` : "--";

  document.querySelector("#qualityDateRange").textContent = dateRange;
  document.querySelector("#qualityHourRange").textContent = hourRange;
  document.querySelector("#qualityInvalid").textContent = formatNumber.format(state.invalidRows);
  document.querySelector("#qualityGranularity").textContent = "日期 + 小时 + 航司";
}

function renderTrendChart(rows) {
  const hourTotals = groupBy(rows, "statHour");
  const entries = Object.keys(hourTotals).sort().map((hour) => ({ label: `${hour}:00`, value: hourTotals[hour] }));
  const chart = document.querySelector("#trendChart");
  const width = 720;
  const height = 330;
  const padding = { top: 24, right: 22, bottom: 38, left: 68 };
  const max = Math.max(...entries.map((item) => item.value), 1);
  const plotWidth = width - padding.left - padding.right;
  const plotHeight = height - padding.top - padding.bottom;
  const points = entries.map((item, index) => {
    const x = padding.left + (entries.length === 1 ? plotWidth / 2 : index * (plotWidth / (entries.length - 1)));
    const y = padding.top + plotHeight - (item.value / max) * plotHeight;
    return { ...item, x, y };
  });
  const path = points.map((point, index) => `${index === 0 ? "M" : "L"} ${point.x} ${point.y}`).join(" ");
  const area = `${path} L ${points.at(-1)?.x || padding.left} ${height - padding.bottom} L ${points[0]?.x || padding.left} ${height - padding.bottom} Z`;
  const grid = [0, 0.25, 0.5, 0.75, 1].map((ratio) => {
    const y = padding.top + plotHeight - ratio * plotHeight;
    const value = Math.round(max * ratio);
    return `<line class="chart-grid-line" x1="${padding.left}" y1="${y}" x2="${width - padding.right}" y2="${y}"></line>
      <text class="chart-axis" x="8" y="${y + 4}">${formatNumber.format(value)}</text>`;
  }).join("");
  const labelStep = entries.length > 12 ? 2 : 1;
  const labels = points.map((point, index) => index % labelStep === 0
    ? `<text class="chart-axis" x="${point.x}" y="${height - 8}" text-anchor="middle">${point.label}</text>`
    : "").join("");
  const circles = points.map((point) => `<circle class="chart-point" cx="${point.x}" cy="${point.y}" r="5"><title>${point.label} ${formatNumber.format(point.value)}</title></circle>`).join("");

  chart.innerHTML = `
    <svg viewBox="0 0 ${width} ${height}" preserveAspectRatio="none">
      ${grid}
      <path class="chart-fill" d="${area}"></path>
      <path class="chart-line" d="${path}"></path>
      ${circles}
      ${labels}
    </svg>
  `;
}

function renderRankingChart(rows) {
  const topN = Number(document.querySelector("#topNFilter").value || 12);
  const totals = Object.entries(groupBy(rows, "airlineCode"))
    .sort((a, b) => b[1] - a[1])
    .slice(0, topN);
  const max = Math.max(...totals.map(([, value]) => value), 1);
  document.querySelector("#rankingTitle").textContent = `Top ${topN} 航司成功量排行`;
  document.querySelector("#rankingChart").innerHTML = totals.map(([code, value]) => {
    const percent = Math.max(4, Math.round(value / max * 100));
    return `
      <div class="bar-row">
        <span class="bar-label">${getAirlineLabel(code)}</span>
        <span class="bar-track"><span class="bar-fill" style="width:${percent}%"></span></span>
        <span class="bar-value">${formatNumber.format(value)}</span>
      </div>
    `;
  }).join("");
}

function renderInsights(rows) {
  const date = document.querySelector("#dateFilter").value;
  const hour = document.querySelector("#hourFilter").value;
  const airline = document.querySelector("#airlineFilter").value;
  const contextRows = state.rows
    .filter((row) => row.statDate === date)
    .filter((row) => hour === "all" || row.statHour === hour);
  const total = rows.reduce((sum, row) => sum + row.successCount, 0);
  const topAirline = Object.entries(groupBy(rows, "airlineCode")).sort((a, b) => b[1] - a[1])[0];
  const topHour = Object.entries(groupBy(rows, "statHour")).sort((a, b) => b[1] - a[1])[0];
  const avg = rows.length ? Math.round(total / rows.length) : 0;
  let items;

  if (airline !== "all") {
    const contextTotal = contextRows.reduce((sum, row) => sum + row.successCount, 0);
    const airlineTotals = Object.entries(groupBy(contextRows, "airlineCode")).sort((a, b) => b[1] - a[1]);
    const airlineRank = airlineTotals.findIndex(([code]) => code === airline) + 1;
    const hourTotals = Object.entries(groupBy(rows, "statHour")).sort((a, b) => b[1] - a[1]);
    const peak = hourTotals[0] || ["--", 0];
    const low = hourTotals[hourTotals.length - 1] || ["--", 0];
    const contribution = contextTotal ? ((total / contextTotal) * 100).toFixed(2) : "0.00";
    const fluctuation = avg ? (peak[1] / avg).toFixed(2) : "0.00";

    items = [
      ["航司贡献", `${getAirlineLabel(airline)} 在当前口径下成功预订 ${formatNumber.format(total)} 次，占全部航司的 ${contribution}%，排名第 ${airlineRank || "--"}。`],
      ["峰谷时段", `峰值为 ${peak[0]}:00 的 ${formatNumber.format(peak[1])} 次，低谷为 ${low[0]}:00 的 ${formatNumber.format(low[1])} 次，可用于分析该航司的小时波动。`],
      ["波动强度", `该航司平均每条聚合记录 ${formatNumber.format(avg)} 次，峰值约为均值的 ${fluctuation} 倍，适合在报告中解释业务高峰。`]
    ];
  } else {
    items = [
      ["最高航司", `${getAirlineLabel(topAirline?.[0] || "--")} 成功预订量最高，占当前筛选总量的 ${total ? Math.round(topAirline[1] / total * 100) : 0}%。`],
      ["峰值时段", `${topHour?.[0] || "--"}:00 是当前统计口径下的业务高峰，适合用于报告中的小时级聚合分析。`],
      ["数据规模", `当前筛选包含 ${formatNumber.format(rows.length)} 条聚合记录，平均每条记录成功预订量约为 ${formatNumber.format(avg)}。`]
    ];
  }

  document.querySelector("#insightList").innerHTML = items.map((item, index) => `
    <div class="insight-item">
      <div class="insight-index">0${index + 1}</div>
      <div>
        <strong>${item[0]}</strong>
        <span>${item[1]}</span>
      </div>
    </div>
  `).join("");
}

function renderTable(rows) {
  const pageSize = Number(document.querySelector("#pageSizeFilter").value || 50);
  const totalPages = Math.max(1, Math.ceil(rows.length / pageSize));
  state.currentPage = Math.min(Math.max(state.currentPage, 1), totalPages);
  const start = (state.currentPage - 1) * pageSize;
  const pageRows = rows.slice(start, start + pageSize);
  const total = rows.reduce((sum, row) => sum + row.successCount, 0);
  document.querySelector("#resultTable").innerHTML = pageRows.map((row) => {
    const share = total ? Math.max(1, Math.round((row.successCount / total) * 100)) : 0;
    return `
      <tr>
        <td>${row.statDate}</td>
        <td>${row.statHour}:00</td>
        <td>${getAirlineLabel(row.airlineCode)}</td>
        <td>${formatNumber.format(row.successCount)}</td>
        <td>
          <div class="share-bar" aria-label="${share}%"><span style="width:${share}%"></span></div>
        </td>
      </tr>
    `;
  }).join("");

  const end = rows.length ? Math.min(start + pageRows.length, rows.length) : 0;
  document.querySelector("#tableSummary").textContent = rows.length
    ? `当前筛选 ${formatNumber.format(rows.length)} 条，显示第 ${formatNumber.format(start + 1)}-${formatNumber.format(end)} 条`
    : "当前筛选无匹配记录";
  document.querySelector("#pageInfo").textContent = `第 ${state.currentPage} / ${totalPages} 页`;
  document.querySelector("#prevPageButton").disabled = state.currentPage <= 1;
  document.querySelector("#nextPageButton").disabled = state.currentPage >= totalPages;
}

function exportCsv() {
  const rows = getFilteredRows();
  const csv = [
    "statDate,statHour,airlineCode,successCount",
    ...rows.map((row) => `${row.statDate},${row.statHour},${row.airlineCode},${row.successCount}`)
  ].join("\n");
  const blob = new Blob([csv], { type: "text/csv;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = "airline_aggregated_result.csv";
  link.click();
  URL.revokeObjectURL(url);
}

function render() {
  const rows = getFilteredRows();
  renderSourceStatus();
  renderQualitySummary();
  renderMetrics(rows);
  renderTrendChart(rows);
  renderRankingChart(rows);
  renderInsights(rows);
  renderTable(rows);
}

async function init() {
  hydrateIcons();
  await loadRows();
  populateFilters();
  ["#dateFilter", "#hourFilter", "#airlineFilter", "#topNFilter", "#pageSizeFilter"].forEach((selector) => {
    document.querySelector(selector).addEventListener("change", () => {
      state.currentPage = 1;
      render();
    });
  });
  document.querySelector("#refreshButton").addEventListener("click", async () => {
    await loadRows();
    populateFilters();
    state.currentPage = 1;
    render();
  });
  document.querySelector("#exportButton").addEventListener("click", exportCsv);
  document.querySelector("#prevPageButton").addEventListener("click", () => {
    state.currentPage--;
    render();
  });
  document.querySelector("#nextPageButton").addEventListener("click", () => {
    state.currentPage++;
    render();
  });
  render();
}

function hydrateIcons() {
  const paths = {
    "layout-dashboard": "<rect x='3' y='3' width='7' height='7' rx='1.5'></rect><rect x='14' y='3' width='7' height='7' rx='1.5'></rect><rect x='3' y='14' width='7' height='7' rx='1.5'></rect><rect x='14' y='14' width='7' height='7' rx='1.5'></rect>",
    "line-chart": "<path d='M3 19h18'></path><path d='M4 15l5-5 4 3 6-8'></path>",
    "bar-chart-3": "<path d='M3 19h18'></path><path d='M7 16V9'></path><path d='M12 16V5'></path><path d='M17 16v-3'></path>",
    "table-2": "<rect x='3' y='4' width='18' height='16' rx='2'></rect><path d='M3 10h18'></path><path d='M9 4v16'></path>",
    "chevron-right": "<path d='M9 18l6-6-6-6'></path>",
    "refresh-cw": "<path d='M21 12a9 9 0 0 1-15.5 6.2'></path><path d='M3 12A9 9 0 0 1 18.5 5.8'></path><path d='M18 2v4h-4'></path><path d='M6 22v-4h4'></path>",
    "ticket-check": "<path d='M3 9a3 3 0 0 0 0 6v3a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-3a3 3 0 0 0 0-6V6a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2z'></path><path d='M9 12l2 2 4-4'></path>",
    "plane": "<path d='M17.8 19.2L16 11l5-5-2-2-5 5-8.2-1.8L4.5 8.5 11 12l-4 4H3l-1 1 5 2 2 5 1-1v-4l4-4 3.5 6.5z'></path>",
    "clock-3": "<circle cx='12' cy='12' r='9'></circle><path d='M12 7v5h4'></path>",
    "database": "<ellipse cx='12' cy='5' rx='8' ry='3'></ellipse><path d='M4 5v6c0 1.7 3.6 3 8 3s8-1.3 8-3V5'></path><path d='M4 11v6c0 1.7 3.6 3 8 3s8-1.3 8-3v-6'></path>",
    "download": "<path d='M12 3v12'></path><path d='M7 10l5 5 5-5'></path><path d='M5 21h14'></path>"
  };

  document.querySelectorAll("[data-lucide]").forEach((icon) => {
    const name = icon.getAttribute("data-lucide");
    icon.outerHTML = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths[name] || ""}</svg>`;
  });
}

init();
