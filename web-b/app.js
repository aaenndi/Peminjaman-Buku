const API_B = "http://localhost:8002";

let authToken = localStorage.getItem("app_b_token") || "";
let currentUser = localStorage.getItem("app_b_user") || "";
let selectedTxId = "";

function esc(val) {
  return String(val ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function showAlert(msg, type = "info") {
  const box = document.getElementById("globalAlert");
  box.textContent = msg;
  box.className = `alert ${type}`;
  box.classList.remove("hidden");
  setTimeout(() => box.classList.add("hidden"), 6000);
}

function updateAuthUI() {
  const outBox = document.getElementById("loggedOutBox");
  const inBox = document.getElementById("loggedInBox");
  const badge = document.getElementById("userBadge");
  if (authToken) {
    outBox.classList.add("hidden");
    inBox.classList.remove("hidden");
    badge.textContent = `Operator: ${currentUser} (operator)`;
  } else {
    outBox.classList.remove("hidden");
    inBox.classList.add("hidden");
  }
}

async function apiFetch(path, options = {}) {
  const headers = { "Content-Type": "application/json", ...(options.headers || {}) };
  if (authToken) {
    headers["Authorization"] = `Bearer ${authToken}`;
  }
  const resp = await fetch(`${API_B}${path}`, { ...options, headers });
  const text = await resp.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = { detail: text };
  }
  if (!resp.ok) {
    throw new Error(data?.detail || `HTTP ${resp.status}`);
  }
  return data;
}

async function checkHealth() {
  const el = document.getElementById("healthStatus");
  try {
    const resp = await fetch(`${API_B}/health`);
    const data = await resp.json();
    el.textContent = `App B: ${data.status} (API:${data.api_status} Worker:${data.worker_state})`;
  } catch {
    el.textContent = "App B: tidak terjangkau";
  }
}

async function loadSummaryAndLoans() {
  if (!authToken) {
    document.getElementById("loansTableBody").innerHTML =
      "<tr><td colspan='7'>Silakan login sebagai Operator B (<code>petugas1</code>) untuk melihat antrean peminjaman.</td></tr>";
    return;
  }
  try {
    const sum = await apiFetch("/v1/operator/summary");
    document.getElementById("statTitles").textContent = String(sum.books?.total_titles ?? "-");
    document.getElementById("statAvail").textContent = `${sum.books?.available_copies ?? 0} / ${sum.books?.total_copies ?? 0}`;
    document.getElementById("statCmdReady").textContent = String(sum.queues?.command_ready ?? "-");
    document.getElementById("statFailedReady").textContent = String(sum.queues?.failed_ready ?? "-");
    document.getElementById("failedCount").textContent = String(sum.queues?.failed_ready ?? 0);
    document.getElementById("statWorker").textContent = sum.worker_paused ? "PAUSED" : String(sum.worker_state).toUpperCase();

    const corr = document.getElementById("filterCorrId").value.trim();
    const st = document.getElementById("filterStatus").value;
    const params = new URLSearchParams();
    if (corr) params.set("correlation_id", corr);
    if (st) params.set("status", st);
    const qs = params.toString() ? `?${params.toString()}` : "";

    const loans = await apiFetch(`/v1/operator/loans${qs}`);
    const tbody = document.getElementById("loansTableBody");
    if (loans.length === 0) {
      tbody.innerHTML = "<tr><td colspan='7'>Belum ada transaksi peminjaman masuk.</td></tr>";
      return;
    }
    tbody.innerHTML = loans
      .map(
        (l) => `
      <tr>
        <td><code>${esc(l.transaction_id)}</code></td>
        <td>${esc(l.username)}</td>
        <td><strong>${esc(l.book_id)}</strong> · ${esc(l.book_title)}<br/><small>Eksemplar: <code>${esc(l.allocated_copy_code || "-")}</code></small></td>
        <td><span class="badge ${esc(l.status)}">${esc(l.status)}</span></td>
        <td>v${esc(l.aggregate_version)}</td>
        <td><code>${esc(l.correlation_id)}</code></td>
        <td><button class="btn secondary small" onclick="openAction('${esc(l.transaction_id)}')">Tindakan</button></td>
      </tr>
    `
      )
      .join("");
  } catch (err) {
    showAlert(`Gagal memuat data operator: ${err.message}`, "error");
  }
}

window.openAction = async function (txId) {
  selectedTxId = txId;
  switchView("action");
  await loadActionDetail();
};

async function loadActionDetail() {
  if (!selectedTxId || !authToken) return;
  const box = document.getElementById("actionDetailBox");
  const controls = document.getElementById("actionControls");
  try {
    const data = await apiFetch(`/v1/operator/loans/${encodeURIComponent(selectedTxId)}`);
    const l = data.loan;
    const evHtml = (data.outbox_events || [])
      .map(
        (e) =>
          `<div class="audit-card">v${esc(e.aggregate_version)} · Outbox: <strong>${esc(e.status)}</strong> · Event ID: <code>${esc(e.event_id)}</code></div>`
      )
      .join("");
    box.innerHTML = `
      <div class="stat-card" style="margin-bottom:12px;">
        <div><strong>${esc(l.transaction_id)}</strong> · <span class="badge ${esc(l.status)}">${esc(l.status)}</span> (v${esc(l.aggregate_version)})</div>
        <div>Buku: <strong>${esc(l.book_id)}</strong> — ${esc(l.book_title)} | Eksemplar: <code>${esc(l.allocated_copy_code || "-")}</code></div>
        <div>Peminjam: ${esc(l.username)} | Catatan: ${esc(l.notes || "-")}</div>
        <div>Correlation ID: <code>${esc(l.correlation_id)}</code></div>
        <div>Alasan terakhir: ${esc(l.reason)}</div>
      </div>
      <h3>Outbox Event Kafka (B &rarr; A)</h3>
      <div class="stack">${evHtml}</div>
    `;
    controls.classList.remove("hidden");
  } catch (err) {
    box.innerHTML = `<div class="alert error">${esc(err.message)}</div>`;
    controls.classList.add("hidden");
  }
}

window.submitStatusUpdate = async function (newStatus) {
  if (!selectedTxId) return;
  const reason = document.getElementById("actionReason").value.trim();
  try {
    const data = await apiFetch(`/v1/operator/loans/${encodeURIComponent(selectedTxId)}/status`, {
      method: "POST",
      body: JSON.stringify({ status: newStatus, reason }),
    });
    showAlert(data.message, "success");
    document.getElementById("actionReason").value = "";
    await loadActionDetail();
    await loadSummaryAndLoans();
  } catch (err) {
    showAlert(`Gagal memperbarui status: ${err.message}`, "error");
  }
};

async function loadFailedQueue() {
  if (!authToken) return;
  const listEl = document.getElementById("failedList");
  const auditEl = document.getElementById("auditTransfersList");
  try {
    const data = await apiFetch("/v1/operator/failed-messages");
    const msgs = data.failed_messages || [];
    if (msgs.length === 0) {
      listEl.innerHTML = "<div class='hint'>Queue gagal kosong.</div>";
    } else {
      listEl.innerHTML = msgs
        .map(
          (m) => `
        <div class="failed-card">
          <div><strong>Message ID:</strong> <code>${esc(m.message_id || "-")}</code></div>
          <div><strong>Transaction ID:</strong> <code>${esc(m.transaction_id || "-")}</code> · <strong>Correlation:</strong> <code>${esc(m.correlation_id || "-")}</code></div>
          <div><strong>Alasan Gagal:</strong> ${esc(m.failure_reason || "-")} (Attempt: ${esc(m.attempt_count ?? "-")})</div>
          <div style="margin-top:8px;">
            <button class="btn primary small" onclick="republishMsg('${esc(m.message_id || "next")}')">Republish ke Command Queue</button>
          </div>
        </div>
      `
        )
        .join("");
    }

    const audits = data.audit_transfers || [];
    if (audits.length === 0) {
      auditEl.innerHTML = "<div class='hint'>Belum ada riwayat transfer pesan gagal.</div>";
    } else {
      auditEl.innerHTML = audits
        .map(
          (a) => `
        <div class="audit-card">
          <strong>${esc(a.action)}</strong> · ${esc(a.created_at)}<br/>
          Msg: <code>${esc(a.message_id)}</code> · Tx: <code>${esc(a.transaction_id)}</code><br/>
          <small>${esc(a.detail)}</small>
        </div>
      `
        )
        .join("");
    }
  } catch (err) {
    listEl.innerHTML = `<div class="alert error">${esc(err.message)}</div>`;
  }
}

window.republishMsg = async function (msgId) {
  try {
    const data = await apiFetch(`/v1/operator/failed-messages/${encodeURIComponent(msgId)}/republish`, {
      method: "POST",
      body: JSON.stringify({ reset_retry_budget: true }),
    });
    showAlert(`Republish sukses (${data.proof}) untuk tx=${data.transaction_id}`, "success");
    await loadFailedQueue();
    await loadSummaryAndLoans();
  } catch (err) {
    showAlert(`Gagal republish: ${err.message}`, "error");
  }
};

function switchView(name) {
  document.querySelectorAll(".tab").forEach((t) => t.classList.toggle("active", t.dataset.view === name));
  document.querySelectorAll(".view").forEach((v) => v.classList.toggle("active", v.id === `view-${name}`));
}

document.querySelectorAll(".tab").forEach((btn) => {
  btn.addEventListener("click", () => {
    switchView(btn.dataset.view);
    if (btn.dataset.view === "failed") loadFailedQueue();
  });
});

document.getElementById("btnLogin").addEventListener("click", async () => {
  const username = document.getElementById("loginUser").value.trim();
  const password = document.getElementById("loginPass").value;
  try {
    const data = await apiFetch("/v1/auth/login", {
      method: "POST",
      body: JSON.stringify({ username, password }),
    });
    authToken = data.access_token;
    currentUser = data.username;
    localStorage.setItem("app_b_token", authToken);
    localStorage.setItem("app_b_user", currentUser);
    updateAuthUI();
    showAlert(`Login berhasil sebagai operator ${currentUser}`, "success");
    await loadSummaryAndLoans();
  } catch (err) {
    showAlert(`Login operator gagal: ${err.message}`, "error");
  }
});

document.getElementById("btnLogout").addEventListener("click", () => {
  authToken = "";
  currentUser = "";
  localStorage.removeItem("app_b_token");
  localStorage.removeItem("app_b_user");
  updateAuthUI();
  loadSummaryAndLoans();
});

document.getElementById("btnPauseWorker").addEventListener("click", async () => {
  try {
    const data = await apiFetch("/v1/operator/worker/pause", { method: "POST" });
    showAlert(data.message, "info");
    await loadSummaryAndLoans();
    await checkHealth();
  } catch (err) {
    showAlert(err.message, "error");
  }
});

document.getElementById("btnResumeWorker").addEventListener("click", async () => {
  try {
    const data = await apiFetch("/v1/operator/worker/resume", { method: "POST" });
    showAlert(data.message, "success");
    await loadSummaryAndLoans();
    await checkHealth();
  } catch (err) {
    showAlert(err.message, "error");
  }
});

document.getElementById("btnRefreshQueue").addEventListener("click", loadSummaryAndLoans);
document.getElementById("btnApplyFilter").addEventListener("click", loadSummaryAndLoans);
document.getElementById("btnReloadDetail").addEventListener("click", loadActionDetail);
document.getElementById("btnRefreshFailed").addEventListener("click", loadFailedQueue);

updateAuthUI();
checkHealth();
loadSummaryAndLoans();
setInterval(() => {
  checkHealth();
  if (authToken) loadSummaryAndLoans();
}, 3000);
