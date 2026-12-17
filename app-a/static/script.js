const STATE = {
    products: [],
    orders: [],
    cart: loadCart(),
    selectedCategory: "Semua",
    selectedTxId: null,
    auth: loadStoredAuth(),
};

function loadStoredAuth() {
    try {
        const raw = localStorage.getItem("toko_kampus_auth");
        return raw ? JSON.parse(raw) : null;
    } catch {
        return null;
    }
}

function saveAuth(auth) {
    STATE.auth = auth;
    if (auth) localStorage.setItem("toko_kampus_auth", JSON.stringify(auth));
    else localStorage.removeItem("toko_kampus_auth");
    renderAuth();
}

function loadCart() {
    try {
        const raw = localStorage.getItem("toko_perbanas_cart");
        return raw ? JSON.parse(raw) : [];
    } catch {
        return [];
    }
}

function saveCart() {
    localStorage.setItem("toko_perbanas_cart", JSON.stringify(STATE.cart));
    renderCart();
}

function rupiah(value) {
    return "Rp " + Number(value || 0).toLocaleString("id-ID");
}

function escapeHtml(text) {
    return String(text ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;");
}

function productIllustration(name, size = 76) {
    const n = (name || "").toLowerCase();
    const crest = `<rect x="21" y="21" width="22" height="18" rx="4" fill="#ffffff" fill-opacity="0.95"/><image href="/static/perbanas-logo.png" x="22" y="22" width="20" height="16" preserveAspectRatio="xMidYMid meet"/>`;
    const crestClean = `<image href="/static/perbanas-logo.png" x="22" y="22" width="20" height="16" preserveAspectRatio="xMidYMid meet"/>`;
    if (n.includes("buku") || n.includes("binder") || n.includes("notes")) {
        return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><rect x="14" y="10" width="34" height="44" rx="4" fill="#143d73"/><rect x="14" y="10" width="6" height="44" rx="2" fill="#0e2c54"/>${crest}</svg>`;
    }
    if (n.includes("pulpen")) {
        return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><g transform="rotate(-35 32 32)"><rect x="27" y="10" width="10" height="38" rx="3" fill="#143d73"/><polygon points="27,48 37,48 32,57" fill="#cbd5e1"/><rect x="29" y="16" width="6" height="14" rx="1" fill="#b5cd29"/></g></svg>`;
    }
    if (n.includes("map")) {
        return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><path d="M12 16a4 4 0 0 1 4-4h12l4 5h16a4 4 0 0 1 4 4v27a4 4 0 0 1-4 4H16a4 4 0 0 1-4-4V16z" fill="#1e5091"/>${crest}</svg>`;
    }
    if (n.includes("tumbler")) {
        return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><rect x="24" y="9" width="16" height="7" rx="2" fill="#143d73"/><rect x="21" y="16" width="22" height="38" rx="5" fill="#f8fafc" stroke="#94a3b8" stroke-width="1.5"/>${crestClean}</svg>`;
    }
    if (n.includes("lanyard")) {
        return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><path d="M22 10l10 26 10-26" stroke="#143d73" stroke-width="6" stroke-linecap="round" stroke-linejoin="round"/><rect x="25" y="37" width="14" height="15" rx="3" fill="#ffffff" stroke="#cbd5e1" stroke-width="1.2"/><image href="/static/perbanas-logo.png" x="26" y="38" width="12" height="13" preserveAspectRatio="xMidYMid meet"/></svg>`;
    }
    if (n.includes("totebag")) {
        return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><path d="M24 20v-4a8 8 0 0 1 16 0v4" stroke="#94a3b8" stroke-width="3" fill="none"/><rect x="16" y="20" width="32" height="34" rx="4" fill="#f3efe4" stroke="#cbd5e1" stroke-width="1.5"/>${crestClean}</svg>`;
    }
    if (n.includes("hoodie") || n.includes("jas")) {
        return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><path d="M22 14l10-4 10 4 10 10-6 8-4-4v24H22V28l-4 4-6-8 10-10z" fill="#143d73"/>${crest}</svg>`;
    }
    if (n.includes("topi")) {
        return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><path d="M16 36c0-10 7-18 16-18s16 8 16 18H16z" fill="#143d73"/><path d="M14 36h38c3 0 4 5-2 6H16c-3 0-4-4-2-6z" fill="#0e2c54"/>${crest}</svg>`;
    }
    if (n.includes("mousepad")) {
        return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><rect x="10" y="16" width="44" height="32" rx="6" fill="#143d73"/>${crest}</svg>`;
    }
    return `<svg width="${size}" height="${size}" viewBox="0 0 64 64" fill="none"><circle cx="32" cy="32" r="22" fill="#ffffff" stroke="#cbd5e1" stroke-width="1.8"/><image href="/static/perbanas-logo.png" x="15" y="15" width="34" height="34" preserveAspectRatio="xMidYMid meet"/></svg>`;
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
    document.querySelectorAll(".nav-pill").forEach(btn => {
        btn.classList.toggle("active", btn.dataset.view === viewName);
    });
    const target = document.getElementById(`view-${viewName}`);
    if (target) target.classList.add("active");
}

function onHeaderSearch() {
    switchView("catalog");
    renderCatalog();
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
        area.innerHTML = `
            <button class="icon-btn" onclick="openLoginModal()" title="Login Pembeli">
                <svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/></svg>
            </button>
        `;
    }
}

function openLoginModal() {
    document.getElementById("login-error").classList.add("hidden");
    document.getElementById("login-modal").classList.remove("hidden");
}

function closeLoginModal() {
    document.getElementById("login-modal").classList.add("hidden");
}

function fillDemoUser() {
    document.getElementById("login-username").value = "mahasiswa";
    document.getElementById("login-password").value = "mahasiswa123";
}

function logout() {
    saveAuth(null);
    showToast("Sesi pembeli telah keluar.", "success");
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
        showToast(`Berhasil masuk sebagai ${data.username} (${data.role})`, "success");
    } catch (err) {
        errBox.textContent = err.message;
        errBox.classList.remove("hidden");
    }
}

async function checkHealth() {
    const pill = document.getElementById("health-pill");
    try {
        const res = await fetch("/health");
        const data = await res.json();
        if (res.ok && data.status === "ok") {
            pill.className = "hero-chip ok";
            pill.textContent = "Backend A & Worker Aktif";
        } else {
            pill.className = "hero-chip err";
            pill.textContent = "Layanan A Terdegradasi";
        }
    } catch {
        pill.className = "hero-chip err";
        pill.textContent = "Backend A Tidak Terjangkau";
    }
}

async function loadProducts(forceErrorDisplay = false) {
    const container = document.getElementById("products");
    try {
        const res = await fetch("/v1/catalog");
        if (!res.ok) {
            const err = await res.json().catch(() => ({}));
            throw new Error(err.detail || `HTTP ${res.status}`);
        }
        const products = await res.json();
        if (!Array.isArray(products)) throw new Error("Format katalog tidak valid");
        STATE.products = products;
        renderCategories();
        renderCatalog();
        renderCart();
    } catch (err) {
        if (STATE.products.length === 0 || forceErrorDisplay) {
            container.innerHTML = `
                <div class="state-box error">
                    <p><strong>Katalog tidak dapat dimuat:</strong> ${escapeHtml(err.message)}</p>
                    <button class="btn-outline" onclick="loadProducts(true)">Coba Lagi</button>
                </div>
            `;
        } else {
            console.warn("Background catalog refresh gagal:", err.message);
        }
    }
}

function catIcon(cat) {
    if (cat === "Alat Tulis") return "&#128211;";
    if (cat === "Merchandise") return "&#128085;";
    if (cat === "Aksesoris") return "&#129380;";
    if (cat === "Semua") return "&#128722;";
    return "&#128092;";
}

function renderCategories() {
    const cats = ["Semua", ...new Set(STATE.products.map(p => p.category || "Lainnya"))];
    document.getElementById("category-list").innerHTML = cats.map(cat => `
        <button class="cat-item ${STATE.selectedCategory === cat ? "active" : ""}" onclick="selectCategory('${escapeHtml(cat)}')">
            <span>${catIcon(cat)}</span>
            <span>${escapeHtml(cat === "Semua" ? "Semua Produk" : cat)}</span>
        </button>
    `).join("");
}

function selectCategory(cat) {
    STATE.selectedCategory = cat;
    renderCategories();
    renderCatalog();
}

function renderCatalog() {
    const container = document.getElementById("products");
    const q = (document.getElementById("catalog-search").value || "").toLowerCase();
    const filtered = STATE.products.filter(p => {
        const catOk = STATE.selectedCategory === "Semua" || (p.category || "Lainnya") === STATE.selectedCategory;
        const textOk = !q || p.name.toLowerCase().includes(q) || (p.sku || "").toLowerCase().includes(q);
        return catOk && textOk;
    });

    if (filtered.length === 0) {
        container.innerHTML = `<div class="state-box">Tidak ada produk yang cocok.</div>`;
        return;
    }

    container.innerHTML = filtered.map(p => {
        const stock = Number(p.stock ?? 0);
        const cls = stock <= 0 ? "out" : stock <= 10 ? "low" : "";
        return `
            <article class="product-card">
                <div class="product-thumb">
                    <span class="stock-pill-mini ${cls}">Stok ${stock}</span>
                    ${productIllustration(p.name, 78)}
                </div>
                <div>
                    <h3 class="product-name">${escapeHtml(p.name)}</h3>
                    <div class="product-price">${rupiah(p.price)}</div>
                </div>
                <button class="btn-order-card" onclick="addToCart(${p.id})">
                    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><circle cx="9" cy="21" r="1"/><circle cx="20" cy="21" r="1"/><path d="M1 1h4l2.68 13.39a2 2 0 0 0 2 1.61h9.72a2 2 0 0 0 2-1.61L23 6H6"/></svg>
                    Pesan
                </button>
            </article>
        `;
    }).join("");
}

function addToCart(productId) {
    const prod = STATE.products.find(p => p.id === productId);
    if (!prod) return;
    const existing = STATE.cart.find(item => item.product_id === productId);
    if (existing) {
        if (existing.quantity >= 20) {
            showToast(`Maksimal 20 unit per pesanan untuk ${prod.name}`, "error");
            return;
        }
        existing.quantity += 1;
    } else {
        STATE.cart.push({
            product_id: prod.id,
            name: prod.name,
            price: prod.price,
            quantity: 1,
        });
    }
    saveCart();
}

function updateCartQty(productId, delta) {
    const item = STATE.cart.find(c => c.product_id === productId);
    if (!item) return;
    const next = item.quantity + delta;
    if (next <= 0) {
        STATE.cart = STATE.cart.filter(c => c.product_id !== productId);
    } else if (next <= 20) {
        item.quantity = next;
    }
    saveCart();
}

function removeCartItem(productId) {
    STATE.cart = STATE.cart.filter(c => c.product_id !== productId);
    saveCart();
}

function renderCart() {
    const holder = document.getElementById("cart-items");
    const totalEl = document.getElementById("cart-total");
    const badge = document.getElementById("cart-badge");
    const btn = document.getElementById("checkout-btn");

    const totalQty = STATE.cart.reduce((s, i) => s + i.quantity, 0);
    const totalPrice = STATE.cart.reduce((s, i) => s + i.price * i.quantity, 0);

    badge.textContent = totalQty;
    totalEl.textContent = rupiah(totalPrice);
    btn.disabled = STATE.cart.length === 0;

    if (STATE.cart.length === 0) {
        holder.innerHTML = `<div class="cart-empty">Keranjang masih kosong. Klik <strong>Pesan</strong> pada produk untuk menambahkan.</div>`;
        return;
    }

    holder.innerHTML = STATE.cart.map(item => `
        <div class="cart-row">
            <div class="cart-thumb">${productIllustration(item.name, 34)}</div>
            <div class="cart-info">
                <strong>${escapeHtml(item.name)}</strong>
                <span>${rupiah(item.price)}</span>
                <div class="cart-stepper">
                    <button type="button" onclick="updateCartQty(${item.product_id}, -1)">-</button>
                    <span>${item.quantity}</span>
                    <button type="button" onclick="updateCartQty(${item.product_id}, 1)">+</button>
                </div>
            </div>
            <button class="btn-trash" onclick="removeCartItem(${item.product_id})" title="Hapus">
                <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="3 6 5 6 21 6"/><path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6"/><path d="M10 11v6M14 11v6"/></svg>
            </button>
        </div>
    `).join("");
}

async function checkoutCart() {
    if (!STATE.auth || !STATE.auth.access_token) {
        openLoginModal();
        showToast("Silakan login pembeli terlebih dahulu sebelum checkout.", "error");
        return;
    }
    if (STATE.cart.length === 0) return;

    const createdIds = [];
    const failedMessages = [];
    const remaining = [];

    for (const item of STATE.cart) {
        try {
            const res = await fetch("/v1/orders", {
                method: "POST",
                headers: {
                    "Content-Type": "application/json",
                    "Authorization": `Bearer ${STATE.auth.access_token}`,
                },
                body: JSON.stringify({ product_id: item.product_id, quantity: item.quantity }),
            });
            const data = await res.json();
            if (res.status === 401) {
                saveAuth(null);
                openLoginModal();
                throw new Error(data.detail || "Sesi login habis");
            }
            if (!res.ok) throw new Error(data.detail || "Pesanan gagal");
            createdIds.push(`${data.transaction_id} (${data.correlation_id})`);
            STATE.selectedTxId = data.transaction_id;
        } catch (err) {
            failedMessages.push(`${item.name}: ${err.message}`);
            remaining.push(item);
        }
    }

    STATE.cart = remaining;
    saveCart();
    await loadOrders();

    if (createdIds.length > 0 && failedMessages.length === 0) {
        showToast(`Pesanan dibuat (202 Accepted): ${createdIds.join(", ")}`, "success");
        if (STATE.selectedTxId) await openTimeline(STATE.selectedTxId, false);
    } else if (failedMessages.length > 0) {
        showToast(failedMessages.join(" | "), "error");
    }
}

async function loadOrders() {
    const container = document.getElementById("orders-list");
    try {
        const res = await fetch("/v1/orders");
        if (!res.ok) throw new Error("Gagal mengambil daftar pesanan");
        STATE.orders = await res.json();
        document.getElementById("orders-badge").textContent = STATE.orders.length;
        renderOrders();
        if (STATE.selectedTxId) await openTimeline(STATE.selectedTxId, false);
    } catch (err) {
        container.innerHTML = `<div class="state-box error">${escapeHtml(err.message)}</div>`;
    }
}

function formatStatus(status) {
    const labels = {
        pending: "Pending",
        queued: "Dalam Antrean",
        allocated: "Dialokasikan",
        dikemas: "Dikemas",
        siap_diambil: "Siap Diambil",
        selesai: "Selesai",
        rejected: "Ditolak",
        failed: "Gagal",
    };
    return labels[status] || String(status || "-").replace(/_/g, " ");
}

function formatDateTime(iso) {
    if (!iso) return "-";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleString("id-ID", {
        day: "2-digit",
        month: "short",
        year: "numeric",
        hour: "2-digit",
        minute: "2-digit",
    });
}

function cleanMessage(text) {
    return String(text || "-")
        .replace(/\(oleh operator\)\s*$/i, "")
        .replace(/siap_diambil/g, "siap diambil")
        .replace(/\brejected\b/g, "ditolak")
        .trim();
}

function renderOrders() {
    const container = document.getElementById("orders-list");
    const q = (document.getElementById("order-search").value || "").toLowerCase();
    const statusFilter = document.getElementById("order-status-filter").value;

    const filtered = STATE.orders.filter(o => {
        const statusOk = statusFilter === "all" || o.status === statusFilter;
        const textOk = !q ||
            o.transaction_id.toLowerCase().includes(q) ||
            o.correlation_id.toLowerCase().includes(q) ||
            o.product_name.toLowerCase().includes(q);
        return statusOk && textOk;
    });

    if (filtered.length === 0) {
        container.innerHTML = `<div class="state-box">Belum ada pesanan yang sesuai filter.</div>`;
        return;
    }

    container.innerHTML = filtered.map(o => `
        <article class="order-card">
            <div>
                <h3>${escapeHtml(o.product_name)} (${o.quantity}x) · ${rupiah(o.total_price)}</h3>
                <div class="mono">TX: ${escapeHtml(o.transaction_id)} · Corr: ${escapeHtml(o.correlation_id)} · ${escapeHtml(formatDateTime(o.updated_at || o.created_at))}</div>
                <p class="muted">${escapeHtml(cleanMessage(o.status_reason))}</p>
            </div>
            <div class="order-right">
                <span class="status-pill status-${escapeHtml(o.status)}">${escapeHtml(formatStatus(o.status))}</span>
                <button class="btn-outline" onclick="openTimeline('${escapeHtml(o.transaction_id)}', true)">Detail &amp; Timeline</button>
            </div>
        </article>
    `).join("");
}

async function openTimeline(transactionId, navigate = true) {
    STATE.selectedTxId = transactionId;
    if (navigate) switchView("timeline");
    const holder = document.getElementById("timeline-content");

    try {
        const res = await fetch(`/v1/orders/${encodeURIComponent(transactionId)}`);
        if (!res.ok) throw new Error("Detail transaksi tidak ditemukan");
        const data = await res.json();
        const o = data.order;
        const timeline = data.timeline || [];

        holder.innerHTML = `
            <div class="detail-grid">
                <div class="detail-item"><label>Transaction ID</label><strong>${escapeHtml(o.transaction_id)}</strong></div>
                <div class="detail-item"><label>Correlation ID</label><strong>${escapeHtml(o.correlation_id)}</strong></div>
                <div class="detail-item"><label>Produk</label><strong>${escapeHtml(o.product_name)} (${o.quantity}x)</strong></div>
                <div class="detail-item"><label>Total Harga</label><strong>${rupiah(o.total_price)}</strong></div>
                <div class="detail-item"><label>Status Terkini</label><span class="status-pill status-${escapeHtml(o.status)}">${escapeHtml(formatStatus(o.status))}</span></div>
                <div class="detail-item"><label>Aggregate Version</label><strong>v${o.last_event_version}</strong></div>
            </div>
            <h3>Riwayat Event &amp; Outbox</h3>
            <div class="timeline-list">
                ${timeline.map(item => `
                    <div class="timeline-node">
                        <div style="display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap;">
                            <span class="status-pill status-${escapeHtml(item.status)}">${escapeHtml(formatStatus(item.status))} (v${item.aggregate_version})</span>
                            <span class="mono">${escapeHtml(formatDateTime(item.occurred_at))} · ${escapeHtml(item.source)}</span>
                        </div>
                        <p style="margin:8px 0 4px;">${escapeHtml(cleanMessage(item.note))}</p>
                        <div class="mono">Event/Msg ID: ${escapeHtml(item.event_id || "-")}</div>
                    </div>
                `).join("")}
            </div>
        `;
    } catch (err) {
        holder.innerHTML = `<div class="state-box error">${escapeHtml(err.message)}</div>`;
    }
}

renderAuth();
renderCart();
checkHealth();
loadProducts(true);
loadOrders();
setInterval(() => {
    loadOrders();
    checkHealth();
}, 3000);
setInterval(() => {
    loadProducts(false);
}, 15000);
