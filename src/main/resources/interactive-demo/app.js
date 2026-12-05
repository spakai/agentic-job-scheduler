const history = { lag: [], accepted: [], errors: [] };
const form = document.querySelector("#demo-form");
const startButton = document.querySelector("#start");
const stopButton = document.querySelector("#stop");
const formError = document.querySelector("#form-error");
const activeStates = new Set(["STARTING","BUILDING","SEEDING","SCALING","RUNNING","DRAINING","STOPPING"]);

form.addEventListener("submit", async event => {
  event.preventDefault();
  formError.textContent = "";
  const payload = Object.fromEntries(new FormData(form));
  for (const key of Object.keys(payload)) payload[key] = Number(payload[key]);
  payload.partitions = 12;
  try {
    const response = await fetch("/api/demo/runs", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(payload)});
    const body = await response.json();
    if (!response.ok) throw new Error(body.error?.message || "Could not start run");
    history.lag.length = history.accepted.length = history.errors.length = 0;
  } catch (error) { formError.textContent = error.message; }
});

stopButton.addEventListener("click", async () => {
  stopButton.disabled = true;
  try { await fetch("/api/demo/stop", {method:"POST"}); }
  catch (error) { formError.textContent = error.message; }
});

function push(series, value) {
  series.push(Number(value) || 0);
  if (series.length > 90) series.shift();
}

async function poll() {
  try {
    const response = await fetch("/api/demo/state", {cache:"no-store"});
    if (!response.ok) throw new Error("State unavailable");
    render(await response.json());
  } catch (error) { formError.textContent = `Controller unavailable: ${error.message}`; }
}

function render(snapshot) {
  const active = activeStates.has(snapshot.status);
  const badge = document.querySelector("#status");
  badge.textContent = snapshot.status;
  badge.className = `status ${snapshot.status.toLowerCase()}`;
  document.querySelector("#run-id").textContent = snapshot.runId || "No run";
  document.querySelector("#message").textContent = snapshot.error || snapshot.message || "Ready";
  startButton.disabled = active;
  stopButton.disabled = !active;

  const lag = snapshot.kafka?.totalLag ?? 0;
  push(history.lag, lag);
  push(history.accepted, snapshot.http?.accepted ?? 0);
  push(history.errors, snapshot.http?.errors ?? 0);
  drawCharts();

  text("#lag", snapshot.kafka?.observed ? lag.toLocaleString() : "—");
  text("#lag-detail", snapshot.kafka?.observed ? `${snapshot.kafka.partitionsWithLag} of 12 partitions have lag` : "Not observed");
  text("#workers", snapshot.activeWorkerContainers ?? 0);
  text("#workers-detail", `${snapshot.workerPods || 0} selected · ${snapshot.pods?.length || 0} reporting`);
  text("#http-accepted", (snapshot.http?.accepted ?? 0).toLocaleString());
  text("#http-detail", `${snapshot.http?.activeInFlight || 0} in flight · ${snapshot.http?.errors || 0} errors`);
  text("#direct-accepted", (snapshot.directAccepted ?? 0).toLocaleString());
  text("#direct-detail", `${snapshot.requested?.initialKafkaRecords || 0} requested`);
  renderPods(snapshot.pods || []);
  renderPartitions(snapshot.kafka?.partitions || []);
}

function renderPods(pods) {
  const sorted = [...pods].sort((a,b) => a.pod.localeCompare(b.pod));
  document.querySelector("#pod-summary").textContent = sorted.length ? `${sorted.length} pods reporting · limits are per process` : "Waiting for limiter windows";
  const host = document.querySelector("#pods");
  host.innerHTML = "";
  for (const pod of sorted) {
    const usage = pod.limit ? Math.min(100,pod.activeHandlers / pod.limit * 100) : 0;
    const card = document.createElement("article");
    card.className = "pod";
    card.style.setProperty("--usage", `${usage}%`);
    card.innerHTML = `<div class="pod-title"><h3 title="${safe(pod.pod)}">${safe(pod.pod)}</h3><span class="limit">${pod.limit || "—"}</span></div>
      <dl><dt>Latest reason</dt><dd>${safe(pod.reason || "STARTING")}</dd>
      <dt>p95 handler</dt><dd>${pod.p95HandlerMillis.toLocaleString()} ms</dd>
      <dt>Active / retained</dt><dd>${pod.activeHandlers} / ${pod.retainedRecords}</dd>
      <dt>Window samples</dt><dd>${pod.samples}</dd>
      <dt>Peak / completed</dt><dd>${pod.peakActive} / ${pod.completed}</dd></dl>`;
    host.append(card);
  }
}

function renderPartitions(partitions) {
  const host = document.querySelector("#partitions");
  host.innerHTML = "";
  const observed = new Map(partitions.map(row => [row.partition,row.lag]));
  const max = Math.max(1,...observed.values());
  for (let index = 0; index < 12; index++) {
    const lag = observed.get(index);
    const element = document.createElement("div");
    element.className = "partition";
    element.innerHTML = `<span>P${index}</span><strong>${lag == null ? "—" : lag.toLocaleString()}</strong><div class="bar"><span class="fill" style="width:${lag == null ? 0 : Math.max(3,lag / max * 100)}%"></span></div>`;
    host.append(element);
  }
}

function drawCharts() {
  drawLine("#lag-chart", history.lag, "#ffb15a", true);
  drawLine("#http-chart", history.accepted, "#43d9d2", false, history.errors, "#ff6b78");
}

function drawLine(selector, values, color, area, second = [], secondColor = "#ff6b78") {
  const canvas = document.querySelector(selector);
  const ratio = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  if (!rect.width || !rect.height) return;
  canvas.width = Math.floor(rect.width * ratio);
  canvas.height = Math.floor(rect.height * ratio);
  const context = canvas.getContext("2d");
  context.scale(ratio,ratio);
  const width = rect.width, height = rect.height;
  context.clearRect(0,0,width,height);
  context.strokeStyle = "#27405f";
  for (let row=1; row<4; row++) {
    const y = row * height / 4;
    context.beginPath(); context.moveTo(0,y); context.lineTo(width,y); context.stroke();
  }
  plot(context,values,color,width,height,area);
  if (second.length) plot(context,second,secondColor,width,height,false);
}

function plot(context, values, color, width, height, area) {
  if (!values.length) return;
  const max = Math.max(1,...values);
  const points = values.map((value,index) => [index / Math.max(1,values.length-1) * width, height - value / max * (height-16) - 8]);
  context.beginPath();
  context.moveTo(points[0][0],points[0][1]);
  for (const point of points.slice(1)) context.lineTo(point[0],point[1]);
  context.strokeStyle = color; context.lineWidth = 2.5; context.stroke();
  if (area) {
    context.lineTo(width,height); context.lineTo(0,height); context.closePath();
    context.fillStyle = `${color}18`; context.fill();
  }
}

function text(selector, value) { document.querySelector(selector).textContent = value; }
function safe(value) { return String(value).replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#039;"}[c])); }
window.addEventListener("resize", drawCharts);
poll();
setInterval(poll,1500);
