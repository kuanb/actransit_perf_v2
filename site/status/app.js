const statusChecks = {
  vehicle_locations: "Vehicle locations",
  ridership: "Ridership",
  published_kpis: "Published KPIs",
};
const statusLabels = {
  current: ["Current", "is-healthy"],
  stale: ["Stale", "is-unhealthy"],
  missing: ["Snapshot missing", "is-unhealthy"],
  unknown: ["Status unknown", "is-degraded"],
};
const statusClock = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Los_Angeles", month: "short", day: "numeric",
  hour: "numeric", minute: "2-digit", timeZoneName: "short",
});
const minuteMs = 60_000;
const statusExpiresMs = 30 * minuteMs;
const statusOverview = document.getElementById("status-overview");
const statusSummary = document.getElementById("status-summary");
const statusChecked = document.getElementById("status-checked");
const statusGrid = document.getElementById("status-checks");
let statusSnapshot = null;
let statusFetchFailed = false;

function statusTime(timestamp) {
  const ms = Date.parse(timestamp);
  return Number.isFinite(ms) ? statusClock.format(ms) : "Unavailable";
}

function statusDuration(start, end) {
  const minutes = Math.floor((Date.parse(end) - Date.parse(start)) / minuteMs);
  if (!Number.isFinite(minutes) || minutes < 0) return "unknown duration";
  if (minutes < 1) return "under 1 min";
  const days = Math.floor(minutes / 1440);
  const hours = Math.floor(minutes % 1440 / 60);
  const remainder = minutes % 60;
  return [days && `${days}d`, hours && `${hours}h`, remainder && `${remainder}m`].filter(Boolean).join(" ");
}

function statusElement(tag, text, className) {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (text) element.textContent = text;
  return element;
}

function statusCard(id, check, checkedAt, expired) {
  const card = statusElement("article", "", "status-card");
  const state = expired ? "unknown" : check?.state;
  const [label, style] = statusLabels[state] || statusLabels.unknown;
  card.append(statusElement("h3", statusChecks[id]), statusElement("span", label, `api-health-status ${style}`));
  const values = statusElement("dl");
  const published = check?.last_published_at;
  const lastUpdated = published ? statusTime(published) : (state === "missing" ? "No snapshot found" : "Unavailable");
  values.append(statusElement("dt", "Last published"), statusElement("dd", lastUpdated));
  if (state === "stale" || state === "missing") {
    const since = check.stale_since;
    values.append(statusElement("dt", state === "missing" ? "Missing since" : "Stale since"));
    values.append(statusElement("dd", since ? `${statusTime(since)} · ${statusDuration(since, checkedAt)} at last check` : "Unavailable"));
  }
  card.append(values);
  return card;
}

function renderPipelineStatus(snapshot, failed) {
  const checkedAt = snapshot?.checked_at;
  const checkedTime = Date.parse(checkedAt);
  const expired = !Number.isFinite(checkedTime) || Date.now() - checkedTime >= statusExpiresMs;
  const checks = new Map((snapshot?.checks || []).map(check => [check.id, check]));
  const states = Object.keys(statusChecks).map(id => checks.get(id)?.state);
  const unavailable = states.filter(state => state === "stale" || state === "missing").length;
  const allCurrent = states.every(state => state === "current");
  statusOverview.dataset.state = expired || !unavailable && !allCurrent ? "unknown" : unavailable ? "stale" : "current";

  if (!snapshot) {
    statusSummary.textContent = "Status data unavailable";
    statusChecked.textContent = "The public status snapshot could not be loaded.";
  } else {
    statusSummary.textContent = expired ? "Status updates are delayed" : unavailable
      ? `${unavailable} ${unavailable === 1 ? "snapshot needs" : "snapshots need"} attention`
      : allCurrent ? "All snapshots current" : "Some checks could not be completed";
    statusChecked.textContent = `Last checked ${statusTime(checkedAt)}.${failed ? " The latest refresh could not be loaded." : ""}`;
  }
  statusGrid.replaceChildren(...Object.keys(statusChecks).map(id => statusCard(id, checks.get(id), checkedAt, expired)));

  const items = (snapshot?.recoveries || []).filter(item => Object.hasOwn(statusChecks, item.check_id));
  document.getElementById("status-history").hidden = !snapshot;
  document.getElementById("status-no-recoveries").hidden = items.length > 0;
  document.getElementById("status-recoveries").replaceChildren(...items.map(item => {
    const row = statusElement("li");
    row.append(statusElement("strong", `${statusChecks[item.check_id]} recovered ${statusTime(item.recovered_at)}`));
    row.append(statusElement("span", `Stale since ${statusTime(item.stale_since)} · ${statusDuration(item.stale_since, item.recovered_at)}`));
    return row;
  }));
}

async function loadPipelineStatus() {
  try {
    const data = await fetchJSON(`${GCS_BASE}/stats/status/latest.json`);
    if (!Number.isFinite(Date.parse(data.checked_at)) || !Array.isArray(data.checks) || !Array.isArray(data.recoveries)) {
      throw new Error("Invalid status snapshot");
    }
    statusSnapshot = data;
    statusFetchFailed = false;
  } catch {
    statusFetchFailed = true;
  }
  renderPipelineStatus(statusSnapshot, statusFetchFailed);
}

const feedDetail = document.getElementById("feed-detail");
let feedLoading = false;
feedDetail.addEventListener("toggle", async () => {
  const section = document.getElementById("api-health-section");
  if (!feedDetail.open || !section.hidden || feedLoading) return;
  const message = document.getElementById("feed-message");
  feedLoading = true;
  message.hidden = false;
  message.textContent = "Loading seven-day feed health…";
  try {
    renderAPIHealth(await fetchJSON(`${GCS_BASE}/stats/api-health/latest.json`));
    message.textContent = section.hidden ? "Feed health data is unavailable." : "";
    message.hidden = !section.hidden;
  } catch {
    section.hidden = true;
    message.textContent = "Feed health data is unavailable.";
  } finally {
    feedLoading = false;
  }
});

loadPipelineStatus();
setInterval(() => {
  if (document.hidden) return;
  if (statusSnapshot && Date.now() - Date.parse(statusSnapshot.checked_at) >= statusExpiresMs) {
    renderPipelineStatus(statusSnapshot, statusFetchFailed);
  }
  loadPipelineStatus();
}, 5 * minuteMs);
document.addEventListener("visibilitychange", () => {
  if (!document.hidden && (statusFetchFailed || Date.now() - Date.parse(statusSnapshot?.checked_at) >= statusExpiresMs)) {
    loadPipelineStatus();
  }
});
