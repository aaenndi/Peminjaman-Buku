const API_A = "http://localhost:8001";

let authToken = localStorage.getItem("app_a_token") || "";
let currentUser = localStorage.getItem("app_a_user") || "";
let selectedTxId = "";
let pollTimer = null;

function esc(val) {
  return String(val ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function showGlobalAlert(msg, type = "info") {
  const box = document.getElementById("globalAlert");
  box.textContent = msg;
  box.className = `alert ${type}`;
  box.classList.remove("hidden");
  setTimeout(() => box.classList.add("hidden"), 6000);
}

function updateAuthUI() {
  const loggedOut = document.getElementById("loggedOutBox");
  const loggedIn = document.getElementById("loggedInBox");
  const badge = document.getElementById("userBadge");
  if (authToken) {
    loggedOut.classList.add("hidden");
    loggedIn.classList.remove("hidden");
    badge.textContent = `Pengguna: ${currentUser} (member)`;
  } else {
    loggedOut.classList.remove("hidden");
    loggedIn.classList.add("hidden");
  }
}

async function apiFetch(path, options = {}) {
  const headers = { "Content-Type": "application/json", ...(options.headers || {}) };
  if (authToken) {
    headers["Authorization"] = `Bearer ${authToken}`;
  }
  const resp = await fetch(`${API_A}${path}`, { ...options, headers });
  const text = await resp.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = { detail: text };
  }
  if (!resp.ok) {
    const errMsg = data?.detail || `HTTP ${resp.status}`;
    throw new Error(errMsg);
  }
  return data;
}

async function checkHealth() {
  const el = document.getElementById("healthStatus");
  try {
    const resp = await fetch(`${API_A}/health`);
    const data = await resp.json();
    el.textContent = `App A: ${data.status} (RMQ:${data.checks?.rabbitmq ? "OK" : "ERR"} Kafka:${data.checks?.kafka ? "OK" : "ERR"})`;
  } catch {
    el.textContent = "App A: tidak terjangkau";
  }
}

async function loadBooks() {
  const q = document.getElementById("searchQuery").value.trim();
  const errBox = document.getElementById("catalogError");
  const listEl = document.getElementById("catalogList");
  errBox.classList.add("hidden");
  listEl.innerHTML = "<div class='hint'>Memuat katalog buku dari Aplikasi B...</div>";
  try {
    const query = q ? `?q=${encodeURIComponent(q)}` : "";
    const data = await apiFetch(`/v1/books${query}`);
    if (!data.books || data.books.length === 0) {
      listEl.innerHTML = "<div class='hint'>Tidak ada buku yang cocok dengan pencarian Anda.</div>";
      return;
    }
    listEl.innerHTML = data.books
      .map((b) => {
        const availClass = b.available_copies > 0 ? "ok" : "REJECTED";
        return `
          <div class="book-item">
            <div>
              <strong>${esc(b.book_id)} · ${esc(b.title)}</strong>
              <div class="book-meta">${esc(b.author)} · ${esc(b.category)} · ${esc(b.shelf_location)}</div>
            </div>
            <div class="inline-form">
              <span class="badge ${availClass}">${b.available_copies}/${b.total_copies} tersedia</span>
              <button class="btn secondary small" onclick="selectBook('${esc(b.book_id)}', '${esc(b.title)}')">Pilih</button>
            </div>
          </div>
        `;
      })
      .join("");
  } catch (err) {
    listEl.innerHTML = "";
    errBox.textContent = `Gagal memuat katalog REST dari Aplikasi B: ${err.message}`;
    errBox.classList.remove("hidden");
  }
}

window.selectBook = function (bookId, title) {
  document.getElementById("resBookId").value = bookId;
  document.getElementById("resBookTitle").value = title;
};

async function runPrecheck() {
  const box = document.getElementById("precheckResult");
  const bookId = document.getElementById("resBookId").value.trim();
  const copies = Number(document.getElementById("resCopies").value || 1);
  const deadlineMsRaw = document.getElementById("resDeadlineMs").value.trim();
  const delayMs = Number(document.getElementById("resDelayMs").value || 0);

  if (!bookId) {
    showGlobalAlert("Pilih atau isi ID Buku terlebih dahulu", "error");
    return;
  }
  box.className = "result-box";
  box.textContent = "Memanggil gRPC CheckCopyAvailability ke Aplikasi B...";
  box.classList.remove("hidden");

  try {
    const payload = { book_id: bookId, requested_copies: copies, simulate_delay_ms: delayMs };
    if (deadlineMsRaw) payload.deadline_ms = Number(deadlineMsRaw);
    const data = await apiFetch("/v1/reservations/precheck", {
      method: "POST",
      body: JSON.stringify(payload),
    });
    box.className = `result-box ${data.is_available ? "ok" : "error"}`;
    box.innerHTML = `
      <strong>gRPC ${esc(data.grpc_status)}:</strong> ${esc(data.message)}<br/>
      <small>Correlation ID: <code>${esc(data.correlation_id)}</code> · Checked at: ${esc(data.checked_at)}</small>
    `;
  } catch (err) {
    box.className = "result-box error";
    box.textContent = `Pre-check gRPC gagal: ${err.message}`;
  }
}

async function submitReservation(e) {
  e.preventDefault();
  const box = document.getElementById("submitResult");
  const bookId = document.getElementById("resBookId").value.trim();
  const bookTitle = document.getElementById("resBookTitle").value.trim();
  const copies = Number(document.getElementById("resCopies").value || 1);
  const notes = document.getElementById("resNotes").value.trim();
  const deadlineMsRaw = document.getElementById("resDeadlineMs").value.trim();
  const delayMs = Number(document.getElementById("resDelayMs").value || 0);
  const bypass = document.getElementById("resBypassPrecheck").checked;

  box.className = "result-box";
  box.textContent = "Mengirim permintaan reservasi (gRPC pre-check + outbox RabbitMQ)...";
  box.classList.remove("hidden");

  try {
    const payload = {
      book_id: bookId,
      book_title: bookTitle || null,
      requested_copies: copies,
      notes,
      bypass_precheck_block: bypass,
      simulate_delay_ms: delayMs,
    };
    if (deadlineMsRaw) payload.deadline_ms = Number(deadlineMsRaw);
    const data = await apiFetch("/v1/reservations", {
      method: "POST",
      body: JSON.stringify(payload),
    });
    box.className = "result-box ok";
    box.innerHTML = `
      <strong>HTTP 202 Accepted · Status: ${esc(data.status)}</strong><br/>
      Transaction ID: <code>${esc(data.transaction_id)}</code><br/>
      Correlation ID: <code>${esc(data.correlation_id)}</code>
    `;
    selectedTxId = data.transaction_id;
    await loadReservations();
  } catch (err) {
    box.className = "result-box error";
    box.textContent = `Reservasi ditolak/gagal: ${err.message}`;
  }
}

async function loadReservations() {
  if (!authToken) {
    document.getElementById("requestsTableBody").innerHTML =
      "<tr><td colspan='8'>Silakan login sebagai Pengguna A (<code>mahasiswa1</code>) untuk melihat permintaan reservasi.</td></tr>";
    return;
  }
  try {
    const rows = await apiFetch("/v1/reservations");
    document.getElementById("reqCount").textContent = String(rows.length);
    const tbody = document.getElementById("requestsTableBody");
    if (rows.length === 0) {
      tbody.innerHTML = "<tr><td colspan='8'>Belum ada transaksi reservasi.</td></tr>";
      return;
    }
    tbody.innerHTML = rows
      .map(
        (r) => `
      <tr>
        <td><code>${esc(r.transaction_id)}</code></td>
        <td><strong>${esc(r.book_id)}</strong><br/><small>${esc(r.book_title)}</small></td>
        <td><span class="badge ${esc(r.status)}">${esc(r.status)}</span></td>
        <td>${esc(r.allocated_copy_code || "-")}</td>
        <td>v${esc(r.aggregate_version)}</td>
        <td><code>${esc(r.correlation_id)}</code></td>
        <td>${esc(r.outbox_status || "-")}</td>
        <td><button class="btn secondary small" onclick="openDetail('${esc(r.transaction_id)}')">Detail</button></td>
      </tr>
    `
      )
      .join("");

    if (selectedTxId && document.getElementById("view-detail").classList.contains("active")) {
      await loadDetail(selectedTxId);
    }
  } catch (err) {
    console.warn("Polling error:", err.message);
  }
}

window.openDetail = async function (txId) {
  selectedTxId = txId;
  switchView("detail");
  await loadDetail(txId);
};

async function loadDetail(txId) {
  if (!txId || !authToken) return;
  const container = document.getElementById("detailContent");
  try {
    const data = await apiFetch(`/v1/reservations/${encodeURIComponent(txId)}`);
    const r = data.reservation;
    const timelineHtml = data.timeline
      .map(
        (t) => `
      <div class="timeline-item">
        <div><span class="badge ${esc(t.status)}">${esc(t.status)}</span> <strong>v${esc(t.aggregate_version)}</strong> · <small>${esc(t.occurred_at)}</small></div>
        <div>${esc(t.note)}</div>
        ${t.event_id ? `<small>Event ID: <code>${esc(t.event_id)}</code></small>` : ""}
      </div>
    `
      )
      .join("");

    container.innerHTML = `
      <div class="result-box" style="margin-top:0; margin-bottom:12px;">
        <strong>${esc(r.transaction_id)}</strong> · <span class="badge ${esc(r.status)}">${esc(r.status)}</span> (v${esc(r.aggregate_version)})<br/>
        Buku: <strong>${esc(r.book_id)}</strong> — ${esc(r.book_title)}<br/>
        Eksemplar Dialokasikan: <code>${esc(r.allocated_copy_code || "-")}</code><br/>
        Correlation ID: <code>${esc(r.correlation_id)}</code><br/>
        Alasan/Status Terakhir: ${esc(r.reason)}
      </div>
      <h3>Timeline Event &amp; Outbox</h3>
      ${timelineHtml}
    `;
  } catch (err) {
    container.innerHTML = `<div class="alert error">${esc(err.message)}</div>`;
  }
}

async function runReplay() {
  const sumEl = document.getElementById("replaySummary");
  const listEl = document.getElementById("replayList");
  sumEl.className = "result-box";
  sumEl.textContent = "Menjalankan Kafka replay ke consumer group dan database demo terpisah...";
  sumEl.classList.remove("hidden");
  try {
    const data = await apiFetch("/v1/replay", { method: "POST" });
    sumEl.className = "result-box ok";
    sumEl.innerHTML = `
      <strong>Replay Berhasil (${esc(data.run_id)})</strong><br/>
      Consumer Group: <code>${esc(data.consumer_group)}</code><br/>
      DB Demo Terpisah: <code>${esc(data.replay_db_path)}</code><br/>
      Event Dibaca: ${data.events_read} · Diterapkan: ${data.events_applied} · Stale Diabaikan: ${data.stale_ignored} · Gap Terdeteksi: ${data.gaps_detected}
    `;
    listEl.innerHTML = (data.read_model || [])
      .map(
        (m) => `
      <div class="timeline-item">
        <strong>${esc(m.transaction_id)}</strong> · <span class="badge ${esc(m.status)}">${esc(m.status)}</span> (v${esc(m.aggregate_version)})<br/>
        Buku: ${esc(m.book_id)} · Copy: <code>${esc(m.allocated_copy_code || "-")}</code> · Corr: <code>${esc(m.correlation_id)}</code>
      </div>
    `
      )
      .join("");
  } catch (err) {
    sumEl.className = "result-box error";
    sumEl.textContent = `Gagal menjalankan replay: ${err.message}`;
  }
}

function switchView(name) {
  document.querySelectorAll(".tab").forEach((t) => t.classList.toggle("active", t.dataset.view === name));
  document.querySelectorAll(".view").forEach((v) => v.classList.toggle("active", v.id === `view-${name}`));
}

document.querySelectorAll(".tab").forEach((btn) => {
  btn.addEventListener("click", () => switchView(btn.dataset.view));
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
    localStorage.setItem("app_a_token", authToken);
    localStorage.setItem("app_a_user", currentUser);
    updateAuthUI();
    showGlobalAlert(`Login berhasil sebagai ${currentUser}`, "success");
    await loadReservations();
  } catch (err) {
    showGlobalAlert(`Login gagal: ${err.message}`, "error");
  }
});

document.getElementById("btnLogout").addEventListener("click", () => {
  authToken = "";
  currentUser = "";
  localStorage.removeItem("app_a_token");
  localStorage.removeItem("app_a_user");
  updateAuthUI();
  loadReservations();
});

document.getElementById("btnSearchBooks").addEventListener("click", loadBooks);
document.getElementById("btnPrecheck").addEventListener("click", runPrecheck);
document.getElementById("reservationForm").addEventListener("submit", submitReservation);
document.getElementById("btnRefreshReq").addEventListener("click", loadReservations);
document.getElementById("btnRefreshDetail").addEventListener("click", () => loadDetail(selectedTxId));
document.getElementById("btnRunReplay").addEventListener("click", runReplay);
document.getElementById("btnFillTransientError").addEventListener("click", () => {
  document.getElementById("resNotes").value = "[FORCE_TRANSIENT_ERROR] Uji retry habis";
});

updateAuthUI();
checkHealth();
loadBooks();
loadReservations();
pollTimer = setInterval(() => {
  checkHealth();
  if (authToken) loadReservations();
}, 3000);
