let currentFaults = { wifi_disabled: false, ble_disabled: false, blocked_peers: [] };

function toast(msg) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.classList.remove("hidden");
  clearTimeout(window.__toastTimer);
  window.__toastTimer = setTimeout(() => el.classList.add("hidden"), 3000);
}

async function api(url, opts = {}) {
  const res = await fetch(url, {
    headers: { "Content-Type": "application/json" },
    ...opts,
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: res.statusText }));
    throw new Error(err.detail || "Request failed");
  }
  return res.json();
}

function esc(str) {
  return String(str ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;");
}

// Tabs
document.querySelectorAll(".tab").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
    document.querySelectorAll(".panel").forEach((p) => p.classList.remove("active"));
    btn.classList.add("active");
    document.getElementById(`tab-${btn.dataset.tab}`).classList.add("active");
  });
});

async function refreshAll() {
  try {
    const [status, sos, resources, volunteers, missing, peers, pending, conflicts, events, metrics] =
      await Promise.all([
        api("/api/system/status"),
        api("/api/sos"),
        api("/api/resources"),
        api("/api/volunteers"),
        api("/api/missing-persons"),
        api("/api/system/peers"),
        api("/api/system/pending"),
        api("/api/system/conflicts"),
        api("/api/system/events?limit=60"),
        api("/api/system/metrics"),
      ]);

    renderStatus(status);
    renderSOS(sos);
    renderResources(resources);
    renderVolunteers(volunteers);
    renderMissing(missing);
    renderPeers(peers);
    renderPending(pending);
    renderConflicts(conflicts);
    renderEvents(events);
    document.getElementById("metrics-box").textContent = JSON.stringify(metrics, null, 2);
  } catch (err) {
    console.error("Refresh failed:", err);
  }
}

function renderStatus(s) {
  document.getElementById("node-id-badge").textContent = `${s.node_id} (${s.role})`;
  document.getElementById("node-subtitle").textContent = `${s.node_name} • ${s.base_url}`;
  document.getElementById("kpi-transports").textContent = s.active_transports.join(", ") || "OFFLINE";
  document.getElementById("kpi-peers").textContent = `${s.online_peers} / ${s.peer_count}`;
  document.getElementById("kpi-events").textContent = s.event_count;
  document.getElementById("kpi-clock").textContent = s.logical_clock;
  document.getElementById("kpi-pending").textContent = s.pending_messages;
  document.getElementById("kpi-conflicts").textContent = s.open_conflicts;

  currentFaults = s.faults || currentFaults;
  const wifiBtn = document.getElementById("btn-toggle-wifi");
  wifiBtn.textContent = currentFaults.wifi_disabled ? "DISABLED (Fault)" : "Enabled";
  wifiBtn.className = `btn btn-sm ${currentFaults.wifi_disabled ? "btn-danger" : "btn-primary"}`;

  const bleBtn = document.getElementById("btn-toggle-ble");
  bleBtn.textContent = currentFaults.ble_disabled ? "DISABLED (Fault)" : "Enabled";
  bleBtn.className = `btn btn-sm ${currentFaults.ble_disabled ? "btn-danger" : "btn-primary"}`;

  const blocked = currentFaults.blocked_peers || [];
  document.getElementById("blocked-peers-display").textContent =
    blocked.length ? `Blocked peers (partitioned): ${blocked.join(", ")}` : "Blocked peers: none";
}

function renderSOS(list) {
  const el = document.getElementById("sos-list");
  if (!list.length) {
    el.innerHTML = `<p class="muted">No SOS requests recorded yet.</p>`;
    return;
  }
  el.innerHTML = list
    .map(
      (s) => `
    <div class="item priority-${esc(s.priority)}">
      <div class="item-top">
        <strong>${esc(s.description)}</strong>
        <div>
          <span class="badge badge-${esc(s.priority)}">${esc(s.priority)}</span>
          <span class="badge badge-${esc(s.status)}">${esc(s.status)}</span>
        </div>
      </div>
      <div class="item-meta">
        <span>Origin: <b>${esc(s.origin_node)}</b></span>
        <span>People: ${s.people_affected}</span>
        <span>Coords: ${s.latitude.toFixed(4)}, ${s.longitude.toFixed(4)}</span>
        <span>Medical: ${s.medical_required ? "YES" : "No"}</span>
        <span>Event: ${esc(s.event_id)} (LC=${s.logical_clock})</span>
      </div>
      <div class="item-actions">
        ${s.status !== "IN_PROGRESS" ? `<button class="btn btn-sm btn-primary" onclick="updateSOS('${esc(s.sos_id)}','IN_PROGRESS')">Mark In Progress</button>` : ""}
        ${s.status !== "RESOLVED" ? `<button class="btn btn-sm btn-secondary" onclick="updateSOS('${esc(s.sos_id)}','RESOLVED')">Mark Resolved</button>` : ""}
      </div>
    </div>`
    )
    .join("");
}

function renderResources(list) {
  const el = document.getElementById("resource-list");
  if (!list.length) {
    el.innerHTML = `<p class="muted">No resources reported yet.</p>`;
    return;
  }
  el.innerHTML = list
    .map(
      (r) => `
    <div class="item ${r.has_conflict ? "conflict" : ""}">
      <div class="item-top">
        <strong>${esc(r.resource_type)} @ ${esc(r.location)}</strong>
        <div>
          ${r.has_conflict ? `<span class="badge badge-CONFLICT">CONFLICT</span>` : ""}
          <span class="badge badge-ONLINE">${r.available_quantity} / ${r.reported_quantity} ${esc(r.unit)}</span>
        </div>
      </div>
      <div class="item-meta">
        <span>Allocated: ${r.allocated_quantity}</span>
        <span>Consumed: ${r.consumed_quantity}</span>
        <span>Origin: ${esc(r.origin_node)}</span>
        <span>ID: ${esc(r.resource_id)}</span>
      </div>
      <div class="item-actions">
        <button class="btn btn-sm btn-primary" onclick="promptResourceUpdate('${esc(r.resource_id)}', ${r.reported_quantity})">Update Qty</button>
      </div>
    </div>`
    )
    .join("");
}

function renderVolunteers(list) {
  const el = document.getElementById("volunteer-list");
  if (!list.length) {
    el.innerHTML = `<p class="muted">No volunteers registered yet.</p>`;
    return;
  }
  el.innerHTML = list
    .map(
      (v) => `
    <div class="item">
      <div class="item-top">
        <strong>${esc(v.name)}</strong>
        <span class="badge badge-${esc(v.status)}">${esc(v.status)}</span>
      </div>
      <div class="item-meta">
        <span>Skills: ${esc(v.skills)}</span>
        <span>Location: ${esc(v.location)}</span>
        <span>Origin: ${esc(v.origin_node)}</span>
      </div>
      <div class="item-actions">
        <button class="btn btn-sm btn-primary" onclick="updateVolunteer('${esc(v.volunteer_id)}','AVAILABLE')">Available</button>
        <button class="btn btn-sm btn-warn" onclick="updateVolunteer('${esc(v.volunteer_id)}','BUSY')">Busy</button>
        <button class="btn btn-sm btn-secondary" onclick="updateVolunteer('${esc(v.volunteer_id)}','OFFLINE')">Offline</button>
      </div>
    </div>`
    )
    .join("");
}

function renderMissing(list) {
  const el = document.getElementById("missing-list");
  if (!list.length) {
    el.innerHTML = `<p class="muted">No missing-person reports yet.</p>`;
    return;
  }
  el.innerHTML = list
    .map(
      (m) => `
    <div class="item ${m.has_conflict ? "conflict" : ""}">
      <div class="item-top">
        <strong>${esc(m.person_name || "Unidentified Person")}</strong>
        <div>
          ${m.has_conflict ? `<span class="badge badge-CONFLICT">CONFLICT</span>` : ""}
          <span class="badge badge-${esc(m.status)}">${esc(m.status)}</span>
        </div>
      </div>
      <p style="font-size:0.86rem;">${esc(m.description)}</p>
      <div class="item-meta">
        <span>Last seen: ${esc(m.last_seen_location)} (${esc(m.last_seen_time)})</span>
        <span>Origin: ${esc(m.origin_node)}</span>
      </div>
      <div class="item-actions">
        <button class="btn btn-sm btn-primary" onclick="updateMissing('${esc(m.person_report_id)}','SIGHTED')">Mark Sighted</button>
        <button class="btn btn-sm btn-secondary" onclick="updateMissing('${esc(m.person_report_id)}','FOUND')">Mark Found</button>
      </div>
    </div>`
    )
    .join("");
}

function renderPeers(list) {
  const el = document.getElementById("peer-list");
  if (!list.length) {
    el.innerHTML = `<p class="muted">No peers discovered yet. Operating independently offline.</p>`;
    return;
  }
  el.innerHTML = list
    .map(
      (p) => `
    <div class="item">
      <div class="item-top">
        <strong>${esc(p.node_id)} (${esc(p.name)})</strong>
        <div>
          <span class="badge badge-node">${esc((p.transports || []).join("+"))}</span>
          <span class="badge badge-${esc(p.status)}">${esc(p.status)}</span>
        </div>
      </div>
      <div class="item-meta">
        <span>Role: ${esc(p.role)}</span>
        ${p.wifi_url ? `<span>Wi-Fi: ${esc(p.wifi_url)}</span>` : ""}
        ${p.ble_address ? `<span>BLE: ${esc(p.ble_address)}</span>` : ""}
        <span>Last seen: ${esc(p.last_seen)}</span>
      </div>
    </div>`
    )
    .join("");
}

function renderPending(list) {
  const el = document.getElementById("pending-list");
  if (!list.length) {
    el.innerHTML = `<p class="muted">Outgoing store-and-forward queue is clear.</p>`;
    return;
  }
  el.innerHTML = list
    .map(
      (m) => `
    <div class="item">
      <div class="item-top">
        <strong>${esc(m.event_id)} &rarr; ${esc(m.destination)}</strong>
        <span class="badge badge-OPEN">${esc(m.status)} (retries: ${m.retry_count})</span>
      </div>
      <div class="item-meta"><span>Next retry: ${esc(m.next_retry)}</span></div>
    </div>`
    )
    .join("");
}

function renderConflicts(list) {
  const el = document.getElementById("conflict-list");
  if (!list.length) {
    el.innerHTML = `<p class="muted">No concurrent conflicts detected.</p>`;
    return;
  }
  el.innerHTML = list
    .map(
      (c) => `
    <div class="item ${c.status === "OPEN" ? "conflict" : ""}">
      <div class="item-top">
        <strong>${esc(c.entity_type)} • ${esc(c.entity_id)}</strong>
        <span class="badge badge-${c.status === "OPEN" ? "CONFLICT" : "RESOLVED"}">${esc(c.status)}</span>
      </div>
      <div class="item-meta">
        <span>Policy: ${esc(c.policy_applied)}</span>
        <span>Events: ${esc(c.event_id_existing)} vs ${esc(c.event_id_incoming)}</span>
      </div>
      <pre class="code-box" style="margin-top:6px;">Existing: ${esc(JSON.stringify(c.existing_snapshot))}\nIncoming: ${esc(JSON.stringify(c.incoming_snapshot))}</pre>
      ${c.status === "OPEN" ? `<div class="item-actions"><button class="btn btn-sm btn-primary" onclick="resolveConflict('${esc(c.conflict_id)}')">Mark Reconciled</button></div>` : ""}
    </div>`
    )
    .join("");
}

function renderEvents(list) {
  const el = document.getElementById("event-list");
  if (!list.length) {
    el.innerHTML = `<p class="muted">Event log is empty.</p>`;
    return;
  }
  el.innerHTML = list
    .map(
      (e) => `
    <div class="item priority-${esc(e.priority)}">
      <div class="item-top">
        <strong>${esc(e.event_id)} • ${esc(e.event_type)}</strong>
        <span class="badge badge-node">LC=${e.logical_clock} • TTL=${e.ttl}</span>
      </div>
      <div class="item-meta">
        <span>Origin: ${esc(e.origin_node)}</span>
        <span>VC: ${esc(JSON.stringify(e.vector_clock))}</span>
        <span>Time: ${esc(e.timestamp)}</span>
      </div>
    </div>`
    )
    .join("");
}

// Form handlers
document.getElementById("sos-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const fd = new FormData(e.target);
  try {
    await api("/api/sos", {
      method: "POST",
      body: JSON.stringify({
        description: fd.get("description"),
        latitude: parseFloat(fd.get("latitude")),
        longitude: parseFloat(fd.get("longitude")),
        people_affected: parseInt(fd.get("people_affected"), 10),
        priority: fd.get("priority"),
        assistance_type: fd.get("assistance_type"),
        medical_required: fd.get("medical_required") === "on",
      }),
    });
    e.target.reset();
    toast("SOS event created & queued for dissemination");
    refreshAll();
  } catch (err) {
    toast(`Error: ${err.message}`);
  }
});

document.getElementById("resource-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const fd = new FormData(e.target);
  try {
    await api("/api/resources", {
      method: "POST",
      body: JSON.stringify({
        location: fd.get("location"),
        resource_type: fd.get("resource_type"),
        reported_quantity: parseInt(fd.get("reported_quantity"), 10),
        allocated_quantity: parseInt(fd.get("allocated_quantity") || "0", 10),
        unit: fd.get("unit"),
      }),
    });
    e.target.reset();
    toast("Resource report published");
    refreshAll();
  } catch (err) {
    toast(`Error: ${err.message}`);
  }
});

document.getElementById("volunteer-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const fd = new FormData(e.target);
  try {
    await api("/api/volunteers", {
      method: "POST",
      body: JSON.stringify({
        name: fd.get("name"),
        location: fd.get("location"),
        skills: fd.get("skills"),
        status: fd.get("status"),
        contact: fd.get("contact") || null,
      }),
    });
    e.target.reset();
    toast("Volunteer registered");
    refreshAll();
  } catch (err) {
    toast(`Error: ${err.message}`);
  }
});

document.getElementById("missing-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const fd = new FormData(e.target);
  try {
    await api("/api/missing-persons", {
      method: "POST",
      body: JSON.stringify({
        person_name: fd.get("person_name") || null,
        description: fd.get("description"),
        last_seen_location: fd.get("last_seen_location"),
        last_seen_time: fd.get("last_seen_time"),
      }),
    });
    e.target.reset();
    toast("Missing-person report published");
    refreshAll();
  } catch (err) {
    toast(`Error: ${err.message}`);
  }
});

window.updateSOS = async (id, status) => {
  try {
    await api(`/api/sos/${id}/status`, { method: "POST", body: JSON.stringify({ status }) });
    toast(`SOS marked ${status}`);
    refreshAll();
  } catch (err) {
    toast(`Error: ${err.message}`);
  }
};

window.promptResourceUpdate = async (id, currentQty) => {
  const val = prompt("Enter updated reported quantity:", String(currentQty));
  if (val === null) return;
  const qty = parseInt(val, 10);
  if (Number.isNaN(qty) || qty < 0) return toast("Invalid quantity");
  try {
    await api(`/api/resources/${id}`, {
      method: "PUT",
      body: JSON.stringify({ reported_quantity: qty }),
    });
    toast("Resource updated");
    refreshAll();
  } catch (err) {
    toast(`Error: ${err.message}`);
  }
};

window.updateVolunteer = async (id, status) => {
  try {
    await api(`/api/volunteers/${id}`, { method: "PUT", body: JSON.stringify({ status }) });
    toast(`Volunteer status: ${status}`);
    refreshAll();
  } catch (err) {
    toast(`Error: ${err.message}`);
  }
};

window.updateMissing = async (id, status) => {
  try {
    await api(`/api/missing-persons/${id}`, { method: "PUT", body: JSON.stringify({ status }) });
    toast(`Report marked ${status}`);
    refreshAll();
  } catch (err) {
    toast(`Error: ${err.message}`);
  }
};

window.resolveConflict = async (id) => {
  try {
    await api(`/api/system/conflicts/${id}/resolve`, { method: "POST" });
    toast("Conflict marked reconciled");
    refreshAll();
  } catch (err) {
    toast(`Error: ${err.message}`);
  }
};

// Fault controls & manual sync
document.getElementById("btn-toggle-wifi").addEventListener("click", async () => {
  await api("/api/system/faults", {
    method: "POST",
    body: JSON.stringify({ wifi_disabled: !currentFaults.wifi_disabled }),
  });
  toast("Toggled Wi-Fi transport");
  refreshAll();
});

document.getElementById("btn-toggle-ble").addEventListener("click", async () => {
  await api("/api/system/faults", {
    method: "POST",
    body: JSON.stringify({ ble_disabled: !currentFaults.ble_disabled }),
  });
  toast("Toggled BLE transport");
  refreshAll();
});

document.getElementById("btn-block-peer").addEventListener("click", async () => {
  const peer = document.getElementById("input-block-peer").value.trim();
  if (!peer) return;
  await api("/api/system/faults", {
    method: "POST",
    body: JSON.stringify({ block_peer: peer }),
  });
  document.getElementById("input-block-peer").value = "";
  toast(`Partitioned peer ${peer}`);
  refreshAll();
});

document.getElementById("btn-clear-blocks").addEventListener("click", async () => {
  await api("/api/system/faults", {
    method: "POST",
    body: JSON.stringify({ clear_blocked_peers: true }),
  });
  toast("Healed all peer partitions");
  refreshAll();
});

document.getElementById("btn-trigger-sync").addEventListener("click", async () => {
  const res = await api("/api/system/sync/trigger", { method: "POST" });
  toast(`Anti-entropy sync triggered (${res.synced_peers ?? 0} peers)`);
  refreshAll();
});

// Live WebSocket updates
function connectWS() {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${proto}//${location.host}/ws`);
  const dot = document.getElementById("ws-dot");
  ws.onopen = () => {
    dot.className = "pulse-dot online";
  };
  ws.onmessage = () => {
    refreshAll();
  };
  ws.onclose = () => {
    dot.className = "pulse-dot offline";
    setTimeout(connectWS, 2500);
  };
}

refreshAll();
connectWS();
setInterval(refreshAll, 4000);
