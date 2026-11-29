/* DrainLab 前端：轮询快照 + 动作按钮，所有裁决与落盘均在后端完成。 */

const $ = (sel) => document.querySelector(sel);

let busy = false;
let pollTimer = null;
let lastGateMode = "RUNNING";

async function callApi(path, options = {}) {
  const res = await fetch(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  let body;
  try {
    body = await res.json();
  } catch (e) {
    throw new Error(`服务异常（HTTP ${res.status}）`);
  }
  if (!res.ok || !body.ok) {
    const err = new Error(body.error || `请求失败（HTTP ${res.status}）`);
    err.state = body.state;   // 失败响应也带回上一次落盘的状态
    err.status = res.status;
    throw err;
  }
  return body;
}

function toast(message, isError = false) {
  const el = $("#toast");
  el.textContent = message;
  el.className = isError ? "toast err" : "toast";
  el.hidden = false;
  clearTimeout(toast._t);
  toast._t = setTimeout(() => { el.hidden = true; }, 3200);
}

async function act(path, label) {
  if (busy) return;
  busy = true;
  try {
    const body = await callApi(path);
    render(body.state);
  } catch (err) {
    if (err.state) render(err.state);  // 写失败已回滚：立即显示操作前状态
    if (err.status === 500) {
      toast(`${label}未生效：${err.message}（所有影响已撤销，可重试）`, true);
    } else {
      toast(`${label}失败：${err.message}`, true);
    }
  } finally {
    busy = false;
  }
}

async function gateAct(path, label) {
  try {
    const body = await callApi(path);
    if (body.state) render(body.state);
    if (body.gate) renderGate(body.gate, body.state?.meta);
  } catch (err) {
    toast(`${label}失败：${err.message}`, true);
  }
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

/* ---------------- 写盘闸门 ---------------- */
function renderGate(gate, meta) {
  const dot = $("#gate-dot");
  const text = $("#gate-status-text");
  const desc = $("#gate-desc");
  const metaEl = $("#gate-meta");
  const panel = $("#gate-panel");

  dot.className = `gate-dot ${gate.mode.toLowerCase()}`;
  panel.classList.toggle("paused", gate.paused);
  panel.classList.toggle("fail-next", gate.mode === "FAIL_NEXT");

  if (gate.mode === "RUNNING") {
    text.textContent = "运行中：每个动作都等待结果落盘后才返回成功";
  } else if (gate.mode === "PAUSED") {
    text.textContent = gate.pending_writes > 0
      ? `已暂停：${gate.pending_writes} 次写盘正在闸门处等待（其他标签页仍可读旧状态）`
      : "已暂停：下一次动作的写盘将在此挂起";
  } else if (gate.mode === "FAIL_NEXT") {
    text.textContent = "已设定：下一次写盘将模拟失败并整次回滚";
  }

  if (meta) {
    metaEl.textContent =
      `演练纪元 #${meta.epoch} · 已分配 Pod 编号 ${meta.pod_seq} · ` +
      `上次成功落盘：${meta.saved_at || "—"}`;
  }

  // 按钮可用性：运行中只能暂停；暂停后可继续或制造失败
  $("#btn-gate-pause").disabled = gate.mode !== "RUNNING" || busy;
  $("#btn-gate-resume").disabled = gate.mode === "RUNNING";
  $("#btn-gate-fail").disabled = gate.mode !== "PAUSED";

  if (gate.mode !== lastGateMode) {
    if (gate.mode === "PAUSED" && gate.pending_writes > 0) {
      toast("写盘已挂起：可选择「继续写入」或「模拟写入失败」");
    }
    lastGateMode = gate.mode;
  }
}

/* ---------------- 应用面板 ---------------- */
function renderApps(apps) {
  $("#apps-panel").innerHTML = apps.map((a) => {
    const zero = a.shared_budget <= 0;
    const queue = a.waiting_queue.length
      ? `<div class="queue-chips">等待队列（FIFO）：${
          a.waiting_queue.map((p) => `<span class="chip">${escapeHtml(p)}</span>`).join("")
        }</div>`
      : "";
    return `
    <article class="app-card">
      <h3><span class="app-swatch" style="background:${a.color}"></span>${escapeHtml(a.name)}</h3>
      <div class="app-metrics">
        <div class="metric"><b>${a.effective_ready}</b><span>有效就绪 / 最低 ${a.min_ready}</span></div>
        <div class="metric budget ${zero ? "zero" : ""}"><b>${a.shared_budget}</b><span>共享驱逐额度</span></div>
        <div class="metric waiting"><b>${a.waiting}</b><span>等待驱逐</span></div>
        <div class="metric"><b>${a.evicting + a.replacing}</b><span>迁移中（终止${a.evicting}/替代${a.replacing}）</span></div>
      </div>
      <div class="app-formula">
        额度 = max(0, ${a.effective_ready} − ${a.min_ready})；
        逻辑副本 ${a.total} 个，已退出 ${a.exited}。
        获准驱逐即扣就绪；EVICTING、REPLACING 不计入，替代副本 READY 后按配对归还额度。
      </div>
      ${queue}
    </article>`;
  }).join("");
}

/* ---------------- Pod / 节点面板 ---------------- */
function podRow(pod, appColor) {
  const st = pod.state;
  let action = "";
  if (!pod.is_replacement && st === "EVICTING") {
    action = `<button class="btn btn-exit" type="button"
        data-act="exit" data-pod="${escapeHtml(pod.id)}">模拟旧 Pod 退出</button>`;
  }
  if (pod.is_replacement && st === "REPLACING") {
    action = `<button class="btn btn-ready" type="button"
        data-act="ready" data-pod="${escapeHtml(pod.id)}">模拟替代 Pod 就绪</button>`;
  }
  const extra = pod.is_replacement
    ? `<span class="meta">接替 ${escapeHtml(pod.replaces)}</span>`
    : (st === WAITING ? `<span class="meta">仍在节点上、仍就绪</span>` : "");
  return `
  <div class="pod">
    <div class="pod-main">
      <span class="app-dot" style="background:${appColor}"></span>
      <span class="name">${escapeHtml(pod.id)}</span>
      ${extra}
    </div>
    <div class="pod-actions">
      <span class="st ${st}">${st}</span>
      ${action}
    </div>
  </div>`;
}

function renderNodes(nodes, apps) {
  const colorOf = Object.fromEntries(apps.map((a) => [a.id, a.color]));
  const nameOf = Object.fromEntries(apps.map((a) => [a.id, a.name]));

  $("#nodes-panel").innerHTML = nodes.map((n) => {
    const blocked = n.blocked_apps.length
      ? `<div class="blocked-box">受阻应用：${
          n.blocked_apps
            .map((id) => `<b>${escapeHtml(nameOf[id] || id)}</b>`)
            .join("、")
        }（共享额度用完，Pod 留在本节点等待）</div>`
      : "";

    const owned = n.owned_pods.map((p) => podRow(p, colorOf[p.app_id])).join("");
    const hosted = n.hosted_replacements.length
      ? `<div class="hosted">
           <div class="pod-group-label">本节点承接的替代 Pod</div>
           <div class="pod-list">${
             n.hosted_replacements.map((p) => podRow(p, colorOf[p.app_id])).join("")
           }</div>
         </div>`
      : "";

    let footer;
    if (n.maintainable) {
      footer = `<div class="maintain-flag">✅ 本节点 Pod 已全部退出，可以维护</div>`;
    } else if (n.state === "DRAINING") {
      footer = `<div class="wait-flag">排空中：尚存 ${n.alive_count} 个 Pod，全部退出后才可维护</div>`;
    } else {
      footer = `<button class="btn btn-primary block" type="button"
                  data-act="drain" data-node="${escapeHtml(n.id)}">并发发起排空</button>`;
    }

    return `
    <article class="node-card ${n.state.toLowerCase()}">
      <div class="node-head">
        <div>
          <h3>${escapeHtml(n.name)} <span class="node-zone">${escapeHtml(n.zone)}</span></h3>
        </div>
        <span class="badge ${n.state}">${n.state}</span>
      </div>
      ${blocked}
      <div>
        <div class="pod-group-label">归属本节点的 Pod（退出 ${n.exited_count} / 存活 ${n.alive_count}）</div>
        <div class="pod-list">${owned}</div>
      </div>
      ${hosted}
      ${footer}
    </article>`;
  }).join("");
}

/* ---------------- 日志 ---------------- */
function renderLogs(logs) {
  $("#event-log").innerHTML = logs.map((l) => `
    <li>
      <span class="ts">${escapeHtml(l.ts)}</span>
      <span class="lvl ${escapeHtml(l.level)}">${escapeHtml(l.level)}</span>
      <span class="msg">${escapeHtml(l.message)}</span>
    </li>`).join("");
}

function render(state) {
  renderApps(state.apps);
  renderNodes(state.nodes, state.apps);
  renderLogs(state.logs);
  renderGate(state.gate, state.meta);
  $("#conn-dot").classList.remove("off");
}

/* ---------------- 事件委托 ---------------- */
document.addEventListener("click", async (ev) => {
  const btn = ev.target.closest("button[data-act]");
  if (!btn || busy) return;
  const { act: kind, pod, node } = btn.dataset;
  if (kind === "drain") return act(`/api/nodes/${encodeURIComponent(node)}/drain`, "排空");
  if (kind === "exit") return act(`/api/pods/${encodeURIComponent(pod)}/exit`, "退出");
  if (kind === "ready") return act(`/api/pods/${encodeURIComponent(pod)}/ready`, "就绪");
});

$("#btn-reset").addEventListener("click", () => act("/api/reset", "复位"));
$("#btn-gate-pause").addEventListener("click", () => gateAct("/api/gate/pause", "暂停写盘"));
$("#btn-gate-resume").addEventListener("click", () => gateAct("/api/gate/resume", "继续写入"));
$("#btn-gate-fail").addEventListener("click", () => gateAct("/api/gate/fail-next", "模拟失败"));

/* 轮询：即使某个标签页的写盘在闸门处挂起，本请求也不受影响，仍能读到旧状态。 */
async function poll() {
  try {
    const res = await fetch("/api/state");
    const body = await res.json();
    if (body.ok) render(body.state);
  } catch (e) {
    $("#conn-dot").classList.add("off");
  }
}

poll();
pollTimer = setInterval(poll, 1000);
