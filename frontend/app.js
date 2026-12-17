"use strict";
const $ = (id) => document.getElementById(id);

function baseUrl() {
  return $("apiUrl").value.trim().replace(/\/+$/, "");
}

function notify(text, ok = true) {
  const m = $("msg");
  m.textContent = text;
  m.className = ok ? "ok" : "err";
}

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

async function api(method, path, body) {
  const base = baseUrl();
  if (!base) throw new Error("Önce EventHubApiUrl girin.");
  const opts = { method, headers: {} };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(base + path, opts);
  const text = await res.text();
  const data = text ? JSON.parse(text) : {};
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

async function simulate(kind) {
  const amount = parseFloat($("amount").value) || 0;
  const evt = {
    event_type: kind === "fraud" ? "fraud.blocked" : "payment.settled",
    merchant_id: $("merchant").value.trim(),
    amount,
    currency: $("currency").value,
    payload: { source: "dashboard", note: "Simülasyon" },
    simulate_failure: kind === "fail",
  };
  try {
    const r = await api("POST", "/events/publish", evt);
    notify(`Olay yayınlandı: ${r.event_id} → ${r.queues.join(", ") || "kuyruk yok"}`);
    setTimeout(loadEvents, 1500);
  } catch (e) { notify(e.message, false); }
}

async function loadEvents() {
  try {
    const { events } = await api("GET", "/events");
    const rows = $("rows");
    if (!events.length) { rows.innerHTML = '<tr><td colspan="7">Veri yok</td></tr>'; return; }
    rows.innerHTML = events.map((e) => `<tr>
      <td title="${esc(e.event_id)}">${esc(e.event_id).slice(0, 8)}…</td>
      <td>${esc(e.event_type)}</td><td>${esc(e.merchant_id)}</td>
      <td>${esc(e.amount)} ${esc(e.currency)}</td>
      <td>${esc((e.rules || []).join(", ") || "-")}</td>
      <td>${esc((e.queues || []).join(", ") || "-")}</td>
      <td><span class="badge ${esc(e.delivery_status)}">${esc(e.delivery_status)}</span></td></tr>`).join("");
  } catch (e) { notify(e.message, false); }
}

async function replay() {
  try {
    const r = await api("POST", "/dlq/replay");
    notify(`${r.replayed} olay DLQ'dan yeniden işleme alındı.`);
    setTimeout(loadEvents, 2000);
  } catch (e) { notify(e.message, false); }
}

async function addSubscription() {
  try {
    await api("POST", "/subscriptions", {
      merchant_id: $("subMerchant").value.trim(),
      channel: $("subChannel").value,
      target: $("subTarget").value.trim(),
      event_types: $("subTypes").value.split(",").map((s) => s.trim()).filter(Boolean),
    });
    notify("Abonelik kaydedildi.");
  } catch (e) { notify(e.message, false); }
}

document.querySelectorAll("[data-sim]").forEach((b) => b.addEventListener("click", () => simulate(b.dataset.sim)));
$("refresh").addEventListener("click", loadEvents);
$("replay").addEventListener("click", replay);
$("subBtn").addEventListener("click", addSubscription);
$("saveUrl").addEventListener("click", () => {
  $("apiUrl").value = baseUrl();
  localStorage.setItem("eventHubApiUrl", $("apiUrl").value);
  loadEvents();
});
$("apiUrl").value = localStorage.getItem("eventHubApiUrl") || "";
