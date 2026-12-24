(function () {
  function fmtBytes(b) {
    if (b == null) return "—";
    if (b === 0) return "0 B";
    const sign = b < 0 ? "-" : "";
    const abs = Math.abs(b);
    const units = ["B", "KB", "MB", "GB", "TB"];
    const i = Math.min(Math.floor(Math.log(abs) / Math.log(1024)), units.length - 1);
    return `${sign}${(abs / Math.pow(1024, i)).toFixed(i === 0 ? 0 : 2)} ${units[i]}`;
  }

  function fmtElapsed(seconds) {
    const total = Math.max(0, Math.floor(Number(seconds) || 0));
    const hours = Math.floor(total / 3600);
    const minutes = Math.floor((total % 3600) / 60);
    const secs = total % 60;
    if (hours > 0) {
      return `${hours}:${String(minutes).padStart(2, "0")}:${String(secs).padStart(2, "0")}`;
    }
    return `${minutes}:${String(secs).padStart(2, "0")}`;
  }

  function elapsedText(startedAt) {
    const started = Number(startedAt);
    if (!Number.isFinite(started) || started <= 0) return "0:00";
    return fmtElapsed(Date.now() / 1000 - started);
  }

  function updateTimers() {
    document.querySelectorAll("[data-started-at]").forEach((node) => {
      const started = Number(node.getAttribute("data-started-at"));
      if (!Number.isFinite(started) || started <= 0) return;
      node.textContent = fmtElapsed(Date.now() / 1000 - started);
    });
  }

  function startTimers() {
    updateTimers();
    setInterval(updateTimers, 1000);
  }

  function makeElapsed(startedAt) {
    const span = document.createElement("span");
    span.className = "elapsed";
    span.setAttribute("data-started-at", startedAt == null ? "" : String(startedAt));
    span.textContent = elapsedText(startedAt);
    return span;
  }

  function makeProgressBar(percent) {
    const bar = document.createElement("div");
    bar.className = "progress-bar";
    const fill = document.createElement("div");
    fill.className = "progress-fill";
    fill.style.width = `${Math.min(100, Math.max(0, Number(percent) || 0))}%`;
    bar.appendChild(fill);
    return bar;
  }

  function buildCancelForm(mediaFileId, label, kind, page) {
    const form = document.createElement("form");
    form.method = "post";
    form.action = `/ui/queues/${encodeURIComponent(mediaFileId)}/cancel?kind=${encodeURIComponent(kind)}&page=${encodeURIComponent(page)}`;
    form.style.display = "inline";
    form.onsubmit = () => confirm(`Cancel this ${label} and move it to Failed?`);
    const btn = document.createElement("button");
    btn.type = "submit";
    btn.className = "btn btn-danger";
    btn.style.cssText = "padding:0.2rem 0.55rem;font-size:0.75rem;";
    btn.textContent = "Cancel";
    form.appendChild(btn);
    return form;
  }

  function buildEncodeCard(j, opts) {
    const card = document.createElement("div");
    card.className = "card";
    card.style.cssText = "margin-bottom:0.75rem;background:var(--surface-2);padding:0.75rem 1rem;";

    const top = document.createElement("div");
    top.className = "row-between";
    top.style.marginBottom = "0.25rem";
    const title = document.createElement("strong");
    title.textContent = j.file_name || "";
    const actions = document.createElement("div");
    actions.style.cssText = "display:flex;align-items:center;gap:0.5rem;";
    const badge = document.createElement("span");
    badge.className = "badge mono";
    badge.textContent = `${j.profile || "—"}${j.encoder ? ` · ${j.encoder}` : ""}`;
    actions.append(badge, buildCancelForm(j.media_file_id, "encode", opts.kind, opts.page));
    top.append(title, actions);

    const bottom = document.createElement("div");
    bottom.className = "row-between card-sub";
    bottom.style.marginBottom = "0";
    const left = document.createElement("span");
    let sizeText = `${Number(j.percent || 0).toFixed(1)}%`;
    if (j.original_size_bytes) {
      sizeText += ` · Orig: ${fmtBytes(j.original_size_bytes)}`;
      if (j.projected_size_bytes) {
        sizeText += ` → Proj: ${fmtBytes(j.projected_size_bytes)} (${j.projected_savings_pct}% saved)`;
      }
    }
    left.textContent = sizeText;

    const right = document.createElement("span");
    right.className = "mono";
    right.textContent = `${j.fps || "0"} fps · ${j.speed || "0x"} · ${j.bitrate || "—"} · `;
    right.appendChild(makeElapsed(j.started_at));
    bottom.append(left, right);

    card.append(top, makeProgressBar(j.percent), bottom);
    return card;
  }

  function buildHealthCard(h, opts) {
    const card = document.createElement("div");
    card.className = "card";
    card.style.cssText = "margin-bottom:0.5rem;background:var(--surface-2);padding:0.65rem 1rem;";

    const top = document.createElement("div");
    top.className = "row-between";
    top.style.marginBottom = "0.25rem";
    const title = document.createElement("strong");
    title.textContent = h.file_name || "";
    const actions = document.createElement("div");
    actions.style.cssText = "display:flex;align-items:center;gap:0.5rem;";
    const badge = document.createElement("span");
    badge.className = "badge mono";
    badge.textContent = h.library_name || "";
    actions.append(badge, buildCancelForm(h.media_file_id, "health check", opts.kind, opts.page));
    top.append(title, actions);

    const bottom = document.createElement("div");
    bottom.className = "row-between card-sub";
    bottom.style.marginBottom = "0";
    const left = document.createElement("span");
    const stage = document.createElement("span");
    stage.className = "badge mono";
    stage.textContent = h.stage_label || "Starting";
    left.appendChild(stage);
    if (h.steps) {
      const step = document.createElement("span");
      step.className = "mono";
      step.style.marginLeft = "0.35rem";
      step.textContent = `step ${h.step || 0}/${h.steps}`;
      left.appendChild(step);
    }
    const right = document.createElement("span");
    right.className = "mono";
    right.appendChild(makeElapsed(h.started_at));
    bottom.append(left, right);

    card.append(top, makeProgressBar(h.percent), bottom);
    return card;
  }

  function renderActiveEncodes(active, opts) {
    const container = document.getElementById("active-list");
    if (!container) return;
    const list = Object.values(active);
    const counter = document.getElementById("active-count");
    if (counter) counter.textContent = list.length;
    container.replaceChildren();
    if (list.length === 0) {
      const p = document.createElement("p");
      p.className = "card-sub";
      p.style.margin = "0";
      p.textContent = "No active encode jobs running right now.";
      container.appendChild(p);
      return;
    }
    for (const job of list) container.appendChild(buildEncodeCard(job, opts));
    updateTimers();
  }

  function renderActiveHealth(active, opts) {
    const container = document.getElementById("health-active-list");
    if (!container) return;
    const list = Object.values(active);
    const counter = document.getElementById("health-active-count");
    if (counter) counter.textContent = list.length;
    container.replaceChildren();
    if (list.length === 0) {
      const p = document.createElement("p");
      p.className = "card-sub";
      p.style.margin = "0";
      p.textContent = "No active health check jobs running right now.";
      container.appendChild(p);
      return;
    }
    for (const health of list) container.appendChild(buildHealthCard(health, opts));
    updateTimers();
  }

  function updateWorkerCards(activeEncodes, activeHealth) {
    const healthEl = document.getElementById("health-workers-count");
    if (healthEl) {
      const healthCount = Object.keys(activeHealth || {}).length;
      healthEl.textContent = `${healthCount}/${healthEl.dataset.max || "0"}`;
    }

    const encodes = Object.values(activeEncodes || {});
    const encodeEl = document.getElementById("encode-workers-count");
    if (encodeEl) {
      encodeEl.textContent = `${encodes.length}/${encodeEl.dataset.max || "0"}`;
    }
    const cpuEl = document.getElementById("encode-cpu-workers");
    if (cpuEl) {
      const active = encodes.filter((job) => job.use_gpu === false).length;
      cpuEl.textContent = `${active}/${cpuEl.dataset.max || "0"}`;
    }
    const gpuEl = document.getElementById("encode-gpu-workers");
    if (gpuEl) {
      const active = encodes.filter((job) => job.use_gpu === true).length;
      gpuEl.textContent = `${active}/${gpuEl.dataset.max || "0"}`;
    }
  }

  window.CompactarrActive = {
    fmtBytes,
    fmtElapsed,
    updateTimers,
    startTimers,
    renderActiveEncodes,
    renderActiveHealth,
    updateWorkerCards,
  };
})();
