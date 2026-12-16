const STATE = {
    products: [],
    fulfillments: [],
    summary: {},
    selectedTxId: null,
    auth: loadStoredAuth(),
};

function loadStoredAuth() {
    try {
        const raw = localStorage.getItem("gudang_kampus_auth");
        return raw ? JSON.parse(raw) : null;
    } catch {
        return null;
    }
}

function saveAuth(auth) {
    STATE.auth = auth;
    if (auth) {
        localStorage.setItem("gudang_kampus_auth", JSON.stringify(auth));
    } else {
        localStorage.removeItem("gudang_kampus_auth");
    }
    renderAuth();
    renderQueue();
    renderInventory();
    if (auth && auth.role === "operator_gudang") {
        loadFailedMessages();
    }
}

function rupiah(value) {
    return "Rp" + Number(value || 0).toLocaleString("id-ID");
}

function escapeHtml(text) {
    return String(text ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;");
}

function showToast(text, type = "success") {
    const el = document.getElementById("toast");
    el.className = `toast ${type}`;
    el.innerHTML = `<span>${escapeHtml(text)}</span><button class="icon-close" onclick="hideToast()">&times;</button>`;
    el.classList.remove("hidden");
}

function hideToast() {
    document.getElementById("toast").classList.add("hidden");
}

function switchView(viewName) {
    document.querySelectorAll(".view-section").forEach(sec => sec.classList.remove("active"));
    document.querySelectorAll(".tab-btn").forEach(btn => {
        btn.classList.toggle("active", btn.dataset.view === viewName);
    });
    const target = document.getElementById(`view-${viewName}`);
    if (target) target.classList.add("active");
}

function renderAuth() {
    const area = document.getElementById("auth-area");
    if (STATE.auth && STATE.auth.access_token) {
        area.innerHTML = `
            <div class="user-pill">
                <span>${escapeHtml(STATE.auth.username)}</span>
                <button class="btn-link-sm" onclick="logout()">Keluar</button>
            </div>
        `;
    } else {
        area.innerHTML = `<button class="btn-primary" onclick="openLoginModal()">Login Operator</button>`;
    }
}

function openLoginModal() {
    document.getElementById("login-error").classList.add("hidden");
    document.getElementById("login-modal").classList.remove("hidden");
}

function closeLoginModal() {
    document.getElementById("login-modal").classList.add("hidden");
}

function fillDemoOperator() {
    document.getElementById("login-username").value = "operator";
    document.getElementById("login-password").value = "operator123";
}

function logout() {
    saveAuth(null);
    document.getElementById("dlq-content").innerHTML =
        `<div class="state-box">Login sebagai <strong>operator_gudang</strong> untuk memeriksa dan memulihkan pesan gagal.</div>`;
    showToast("Sesi operator ditutup.", "success");
}

async function submitLogin(event) {
    event.preventDefault();
    const username = document.getElementById("login-username").value.trim();
    const password = document.getElementById("login-password").value;
    const errBox = document.getElementById("login-error");
    errBox.classList.add("hidden");

    try {
        const res = await fetch("/v1/auth/login", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ username, password }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Login gagal");
        saveAuth(data);
        closeLoginModal();
        showToast(`Masuk sebagai ${data.username} (${data.role})`, "success");
    } catch (err) {
        errBox.textContent = err.message;
        errBox.classList.remove("hidden");
    }
}

function authHeaders() {
    if (!STATE.auth || !STATE.auth.access_token) return {};
    return { "Authorization": `Bearer ${STATE.auth.access_token}` };
}

async function checkHealth() {
    const pill = document.getElementById("health-pill");
    const badge = document.getElementById("worker-badge");
    const btnPause = document.getElementById("btn-pause-worker");
    const btnResume = document.getElementById("btn-resume-worker");
    try {
        const res = await fetch("/health");
        const data = await res.json();
        pill.textContent = res.ok ? "API & gRPC OK" : "Degraded";
        const paused = Boolean(data.worker_paused);
        badge.className = `worker-state ${paused ? "paused" : "running"}`;
        badge.textContent = paused ? "PAUSED (Antre di RabbitMQ)" : "RUNNING";
        btnPause.disabled = paused;
        btnResume.disabled = !paused;
    } catch {
        pill.textContent = "Offline";
    }
}

async function toggleWorker(pause) {
    if (!STATE.auth || !STATE.auth.access_token) {
        openLoginModal();
        showToast("Login sebagai operator_gudang untuk mengatur worker.", "error");
        return;
    }
    try {
        const endpoint = pause ? "/v1/operator/worker/pause" : "/v1/operator/worker/resume";
        const res = await fetch(endpoint, {
            method: "POST",
            headers: authHeaders(),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Aksi worker ditolak");
        showToast(
            data.worker_paused
                ? "Worker B dijeda. Pesan akan mengantre di RabbitMQ, API & gRPC tetap aktif."
                : "Worker B dilanjutkan. Pesan antrean mulai diproses.",
            "success"
        );
        await checkHealth();
        await loadFulfillments();
    } catch (err) {
        showToast(err.message, "error");
    }
}

async function loadFulfillments() {
    const holder = document.getElementById("fulfillments-list");
    try {
        const res = await fetch("/v1/fulfillments");
        if (!res.ok) throw new Error("Gagal mengambil antrean gudang");
        const data = await res.json();
        STATE.summary = data.summary || {};
        STATE.fulfillments = data.fulfillments || [];
        document.getElementById("queue-badge").textContent = STATE.fulfillments.length;
        document.getElementById("dlq-badge").textContent = STATE.summary.failed_dlq_count || 0;
        renderKpis();
        renderQueue();
        if (STATE.selectedTxId) {
            await openDetail(STATE.selectedTxId, false);
        }
    } catch (err) {
        holder.innerHTML = `<div class="state-box error">${escapeHtml(err.message)}</div>`;
    }
}

function formatStatus(status) {
    const labels = {
        allocated: "Dialokasikan",
        dikemas: "Dikemas",
        siap_diambil: "Siap Diambil",
        selesai: "Selesai",
        rejected: "Ditolak",
        failed: "Gagal",
        requeued: "Diantrekan Ulang",
        dismissed: "Ditutup",
    };
    return labels[status] || String(status || "-").replace(/_/g, " ");
}

function canReject(status) {
    return status === "allocated" || status === "dikemas" || status === "siap_diambil";
}

function renderKpis() {
    const s = STATE.summary;
    document.getElementById("kpi-grid").innerHTML = `
        <div class="kpi-card"><div class="kpi-label">Jenis Produk</div><div class="kpi-value">${s.total_products ?? 0}</div></div>
        <div class="kpi-card"><div class="kpi-label">Total Unit Stok</div><div class="kpi-value">${s.total_stock ?? 0}</div></div>
        <div class="kpi-card"><div class="kpi-label">Siap Dikemas</div><div class="kpi-value">${s.allocated_count ?? 0}</div></div>
        <div class="kpi-card"><div class="kpi-label">Sedang Dikemas</div><div class="kpi-value">${s.packed_count ?? 0}</div></div>
        <div class="kpi-card"><div class="kpi-label">Siap Diambil</div><div class="kpi-value">${s.ready_count ?? 0}</div></div>
        <div class="kpi-card"><div class="kpi-label">Ditolak</div><div class="kpi-value">${s.rejected_count ?? 0}</div></div>
        <div class="kpi-card"><div class="kpi-label">Pesan Gagal (DLQ)</div><div class="kpi-value">${s.failed_dlq_count ?? 0}</div></div>
    `;
}

function nextActionFor(status) {
    if (status === "allocated") return { next: "dikemas", label: "Proses Kemas" };
    if (status === "dikemas") return { next: "siap_diambil", label: "Tandai Siap Diambil" };
    if (status === "siap_diambil") return { next: "selesai", label: "Selesaikan" };
    return null;
}

function renderQueue() {
    const holder = document.getElementById("fulfillments-list");
    const q = (document.getElementById("queue-search").value || "").toLowerCase();
    const filter = document.getElementById("queue-status-filter").value;

    const filtered = STATE.fulfillments.filter(f => {
        const statusOk = filter === "all" || f.status === filter;
        const textOk = !q ||
            f.transaction_id.toLowerCase().includes(q) ||
            f.correlation_id.toLowerCase().includes(q) ||
            f.product_name.toLowerCase().includes(q);
        return statusOk && textOk;
    });

    if (filtered.length === 0) {
        holder.innerHTML = `<div class="state-box">Belum ada transaksi masuk di antrean gudang.</div>`;
        return;
    }

    holder.innerHTML = filtered.map(f => {
        const action = nextActionFor(f.status);
        const rejectable = canReject(f.status);
        return `
            <article class="queue-card">
                <div>
                    <h3>${escapeHtml(f.product_name)} (${f.quantity}x)</h3>
                    <div class="mono">TX: ${escapeHtml(f.transaction_id)} · Corr: ${escapeHtml(f.correlation_id)} · v${f.aggregate_version}</div>
                    <p class="muted">${escapeHtml(f.reason || "-")}</p>
                </div>
                <div class="queue-actions">
                    <span class="status-pill status-${escapeHtml(f.status)}">${escapeHtml(formatStatus(f.status))}</span>
                    ${action ? `<button class="btn-primary" onclick="advanceStatus('${escapeHtml(f.transaction_id)}', '${action.next}')">${action.label}</button>` : ""}
                    ${rejectable ? `<button class="btn-danger" onclick="openRejectModal('${escapeHtml(f.transaction_id)}')">Tolak Pesanan</button>` : ""}
                    <button class="btn-secondary" onclick="openDetail('${escapeHtml(f.transaction_id)}', true)">Detail</button>
                </div>
            </article>
        `;
    }).join("");
}

let pendingRejectTxId = null;

function openRejectModal(transactionId) {
    if (!STATE.auth || !STATE.auth.access_token) {
        openLoginModal();
        showToast("Silakan login sebagai operator terlebih dahulu.", "error");
        return;
    }
    pendingRejectTxId = transactionId;
    document.getElementById("reject-tx-label").textContent = transactionId;
    document.getElementById("reject-reason").value = "";
    document.getElementById("reject-modal").classList.remove("hidden");
}

function closeRejectModal() {
    pendingRejectTxId = null;
    document.getElementById("reject-modal").classList.add("hidden");
}

async function submitReject(event) {
    event.preventDefault();
    if (!pendingRejectTxId) return;
    const txId = pendingRejectTxId;
    const reason = document.getElementById("reject-reason").value.trim();
    closeRejectModal();
    await advanceStatus(txId, "rejected", reason);
}

async function advanceStatus(transactionId, nextStatus, reason = "") {
    if (!STATE.auth || !STATE.auth.access_token) {
        openLoginModal();
        showToast("Silakan login sebagai operator terlebih dahulu.", "error");
        return;
    }
    try {
        const res = await fetch(`/v1/operator/fulfillments/${encodeURIComponent(transactionId)}/status`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                ...authHeaders(),
            },
            body: JSON.stringify({ status: nextStatus, reason }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Gagal memperbarui status");
        showToast(
            `Transaksi ${transactionId} diperbarui ke ${formatStatus(data.status)} (v${data.aggregate_version}) -> Outbox Kafka`,
            "success"
        );
        await refreshAll();
    } catch (err) {
        showToast(err.message, "error");
    }
}

async function openDetail(transactionId, navigate = true) {
    STATE.selectedTxId = transactionId;
    if (navigate) switchView("actions");
    const holder = document.getElementById("detail-content");
    try {
        const res = await fetch(`/v1/fulfillments/${encodeURIComponent(transactionId)}`);
        if (!res.ok) throw new Error("Detail tidak ditemukan");
        const data = await res.json();
        const f = data.fulfillment;
        const events = data.events || [];
        const action = nextActionFor(f.status);
        const rejectable = canReject(f.status);

        holder.innerHTML = `
            <div class="detail-grid">
                <div class="detail-item"><label>Transaction ID</label><strong>${escapeHtml(f.transaction_id)}</strong></div>
                <div class="detail-item"><label>Correlation ID</label><strong>${escapeHtml(f.correlation_id)}</strong></div>
                <div class="detail-item"><label>Produk</label><strong>${escapeHtml(f.product_name)} (${f.quantity}x)</strong></div>
                <div class="detail-item"><label>Status</label><span class="status-pill status-${escapeHtml(f.status)}">${escapeHtml(formatStatus(f.status))}</span></div>
                <div class="detail-item"><label>Aggregate Version</label><strong>v${f.aggregate_version}</strong></div>
                <div class="detail-item"><label>Pemesan</label><strong>${escapeHtml(f.requested_by || "-")}</strong></div>
            </div>
            ${(action || rejectable) ? `
                <div class="toolbar-inline" style="margin-bottom:16px;">
                    ${action ? `<button class="btn-primary" onclick="advanceStatus('${escapeHtml(f.transaction_id)}', '${action.next}')">${action.label}</button>` : ""}
                    ${rejectable ? `<button class="btn-danger" onclick="openRejectModal('${escapeHtml(f.transaction_id)}')">Tolak Pesanan</button>` : ""}
                </div>
            ` : ""}
            <h3>Outbox Events (Kafka)</h3>
            <div class="queue-stack">
                ${events.map(ev => `
                    <div class="kpi-card">
                        <div class="card-top">
                            <strong>v${ev.aggregate_version} · ${escapeHtml(ev.event_id)}</strong>
                            <span class="status-pill status-${ev.status === "published" ? "selesai" : "dikemas"}">${escapeHtml(ev.status)}</span>
                        </div>
                        <div class="mono" style="margin-top:6px;">Dibuat: ${escapeHtml(ev.created_at)} · Terbit: ${escapeHtml(ev.published_at || "menunggu dispatcher")}</div>
                    </div>
                `).join("")}
            </div>
        `;
    } catch (err) {
        holder.innerHTML = `<div class="state-box error">${escapeHtml(err.message)}</div>`;
    }
}

async function loadFailedMessages() {
    const holder = document.getElementById("dlq-content");
    if (!STATE.auth || !STATE.auth.access_token) {
        holder.innerHTML = `<div class="state-box">Login sebagai <strong>operator_gudang</strong> untuk melihat &amp; memulihkan DLQ.</div>`;
        return;
    }
    try {
        const res = await fetch("/v1/operator/failed-messages", { headers: authHeaders() });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Gagal memuat DLQ");
        if (data.length === 0) {
            holder.innerHTML = `<div class="state-box">Tidak ada pesan gagal di Dead-Letter Queue.</div>`;
            return;
        }
        holder.innerHTML = data.map(item => `
            <div class="dlq-item">
                <div class="card-top">
                    <strong>#${item.id} · ${escapeHtml(item.transaction_id || item.message_id)}</strong>
                    <span class="status-pill status-${escapeHtml(item.status)}">${escapeHtml(item.status)}</span>
                </div>
                <p style="margin:8px 0 4px;"><strong>Alasan:</strong> ${escapeHtml(item.reason)} (attempts: ${item.attempts})</p>
                <div class="mono" style="word-break:break-all;margin-bottom:10px;">${escapeHtml(item.payload)}</div>
                ${item.status === "failed" ? `
                    <div class="toolbar-inline">
                        <button class="btn-primary" onclick="recoverFailed(${item.id}, 'requeue')">Requeue ke RabbitMQ</button>
                        <button class="btn-secondary" onclick="recoverFailed(${item.id}, 'dismiss')">Tandai Selesai (Dismiss)</button>
                    </div>
                ` : `<div class="mono">Dipulihkan pada: ${escapeHtml(item.recovered_at || "-")}</div>`}
            </div>
        `).join("");
    } catch (err) {
        holder.innerHTML = `<div class="state-box error">${escapeHtml(err.message)}</div>`;
    }
}

async function recoverFailed(id, action) {
    try {
        const res = await fetch(`/v1/operator/failed-messages/${id}/recover`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                ...authHeaders(),
            },
            body: JSON.stringify({ action }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Gagal memulihkan pesan");
        showToast(`Pesan DLQ #${id} berhasil diproses (${data.status}).`, "success");
        await loadFailedMessages();
        await loadFulfillments();
    } catch (err) {
        showToast(err.message, "error");
    }
}

async function loadProducts() {
    const holder = document.getElementById("products");
    try {
        const res = await fetch("/v1/products");
        if (!res.ok) throw new Error("Gagal mengambil daftar produk");
        STATE.products = await res.json();
        renderInventory();
    } catch (err) {
        holder.innerHTML = `
            <div class="state-box error">
                <p><strong>Inventori tidak dapat dimuat:</strong> ${escapeHtml(err.message)}</p>
                <button class="btn-secondary" onclick="loadProducts()">Coba Lagi</button>
            </div>
        `;
    }
}

function renderInventory() {
    const holder = document.getElementById("products");
    if (holder.contains(document.activeElement) && document.activeElement.tagName === "INPUT") {
        return;
    }
    const savedQty = {};
    STATE.products.forEach(p => {
        const existing = document.getElementById(`restock-qty-${p.id}`);
        if (existing) savedQty[p.id] = existing.value;
    });
    const q = (document.getElementById("inv-search").value || "").toLowerCase();
    const filtered = STATE.products.filter(p =>
        !q || p.name.toLowerCase().includes(q) || (p.sku || "").toLowerCase().includes(q)
    );
    if (filtered.length === 0) {
        holder.innerHTML = `<div class="state-box">Produk tidak ditemukan.</div>`;
        return;
    }
    holder.innerHTML = filtered.map(p => {
        const stock = Number(p.stock || 0);
        const cls = stock <= 0 ? "out" : stock <= 10 ? "low" : "ok";
        const val = savedQty[p.id] ?? "10";
        return `
            <article class="product-card">
                <div>
                    <div class="card-top">
                        <span class="cat-badge">${escapeHtml(p.category || "Umum")}</span>
                        <span class="mono">${escapeHtml(p.sku || `PRD-${p.id}`)}</span>
                    </div>
                    <h3 style="margin:8px 0 4px;">${escapeHtml(p.name)}</h3>
                </div>
                <div>
                    <div class="price">${rupiah(p.price)}</div>
                    <div class="card-top" style="margin-top:8px;">
                        <span class="muted">Stok Tersedia</span>
                        <span class="stock-badge ${cls}">${stock} unit</span>
                    </div>
                </div>
                <div class="restock-row">
                    <input type="number" id="restock-qty-${p.id}" class="restock-input" min="1" max="500" value="${escapeHtml(val)}" aria-label="Jumlah restock">
                    <button class="btn-secondary" onclick="restockProduct(${p.id})">Restock</button>
                </div>
            </article>
        `;
    }).join("");
}

async function restockProduct(productId) {
    if (!STATE.auth || !STATE.auth.access_token) {
        openLoginModal();
        showToast("Login terlebih dahulu untuk menambah stok.", "error");
        return;
    }
    const qtyEl = document.getElementById(`restock-qty-${productId}`);
    const addStock = Number(qtyEl ? qtyEl.value : 0);
    if (!Number.isInteger(addStock) || addStock < 1 || addStock > 500) {
        showToast("Jumlah restock harus antara 1 sampai 500.", "error");
        return;
    }
    try {
        const res = await fetch(`/v1/operator/products/${productId}/restock`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                ...authHeaders(),
            },
            body: JSON.stringify({ add_stock: addStock }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Restock ditolak");
        showToast(`Stok ${data.name} bertambah menjadi ${data.stock} unit.`, "success");
        await loadProducts();
        await loadFulfillments();
    } catch (err) {
        showToast(err.message, "error");
    }
}

async function refreshAll() {
    await Promise.all([checkHealth(), loadFulfillments(), loadProducts()]);
    if (STATE.auth && STATE.auth.role === "operator_gudang") {
        await loadFailedMessages();
    }
}

renderAuth();
refreshAll();
setInterval(refreshAll, 3000);
