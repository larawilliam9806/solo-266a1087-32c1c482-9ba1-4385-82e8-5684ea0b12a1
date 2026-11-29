/* DrainLab 前端：轮询快照 + 动作按钮，所有裁决均在后端引擎完成。 */

const $ = (sel) => document.querySelector(sel);

const APP_META = {}; // 由快照补充颜色，渲染时直接使用 state.apps

let busy = false;
let pollTimer = null;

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
    throw new Error(body.error || `请求失败（HTTP ${res.status}）`);
  }
  return body.state;
}

function toast(message, isError = false) {
  const el = $("#toast");
  el.textContent = message;
  el.className = isError ? "toast err" : "toast";
  el.hidden = false;
  clearTimeout(toast._t);
  toast._t = setTimeout(() => { el.hidden = true; }, 2600);
}

async function act(path, label) {
  if (busy) return;
  busy = true;
  try {
    const state = await callApi(path);
    render(state);
  } catch (err) {
    toast(`${label}失败：${err.message}`, true);
  } finally {
    busy = false;
  }
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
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

/* 并发演示：两个按钮可几乎同时点击，后端加锁串行裁决，额度仍全局共享。 */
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
