// Keep each Hub's totals separate. Two Hubs can cover the same machines.
function renderAccountReport(report, escapeHTML, metricBarClass) {
  const names = new Map([["codex", "Codex"], ["claude", "Claude Code"], ["agy", "Antigravity"]]);
  const messages = new Map([
    ["collecting", "正在采集"], ["disabled", "采集未开启"], ["unsupported_peer", "节点版本不支持"],
    ["node_unreachable", "节点不可达"], ["ambiguous_login", "账号不一致"], ["usage_unavailable", "暂无额度数据"],
    ["usage_stale", "额度待刷新"], ["expiry_conflict", "订阅到期日不一致"], ["invalid_config", "配置无效"],
  ]);
  const format = timestamp => {
    const d = new Date(timestamp);
    if (!timestamp || !Number.isFinite(d.getTime())) return "未知";
    return d.toLocaleString("zh-CN", {year:"numeric", month:"2-digit", day:"2-digit", hour:"2-digit", minute:"2-digit"});
  };
  function accountHTML(a, unidentified) {
    const heading = unidentified ? "未识别账号" :
      [a.label, "#" + a.account_id.slice(0, 6), a.plan].filter(Boolean).join(" · ");
    const quota = a.weekly_limits.map(w => {
      const pct = w.remaining_percent;
      const known = w.status === "fresh" && Number.isFinite(pct) && pct >= 0 && pct <= 100;
      const value = known ? `${Number(pct.toFixed(1))}%` : (w.status === "unavailable" ? "未知" : "待刷新");
      return `<div class="metric-row">
        <div class="metric-row-top"><span>${escapeHTML(w.group_name || "7 天")}</span><strong>周额度剩余 ${value}</strong></div>
        ${known ? `<div class="metric-bar-track"><div class="metric-bar-fill ${metricBarClass(100 - pct)}" style="width:${pct}%"></div></div>` : ""}
        <span>周额度重置 · ${format(w.resets_at)}</span>
        <span>${escapeHTML(w.source_node)} · 更新于 ${format(w.observed_at)}</span>
      </div>`;
    }).join("");
    const expiry = a.subscription_expires_on ? escapeHTML(a.subscription_expires_on) + (a.expiry_source === "manual" ? "（手动）" : "") : "未知";
    return `<section class="ai-usage">
      <strong>${escapeHTML(heading)}</strong>
      <div>节点 · ${escapeHTML(unidentified ? a.node : a.nodes.join("、"))}</div>
      ${quota || "周额度及重置时间未知"}
      <div>订阅到期 · ${expiry}</div>
    </section>`;
  }
  if (!report.providers.length && report.issues.every(i => i.code === "disabled")) return "";
  const cards = report.providers.map(p => {
    const unknown = p.unidentified.length ? ` · ${p.unidentified.length} 个待识别` : "";
    return `<section class="ai-provider">
      <header><strong>${escapeHTML(names.get(p.provider) || p.provider)}</strong><span>${Number(p.account_count)} 个账号${unknown}</span></header>
      ${p.accounts.map(a => accountHTML(a, false)).join("")}
      ${p.unidentified.map(a => accountHTML(a, true)).join("")}
    </section>`;
  });
  const issues = report.issues.map(i => escapeHTML([i.node, names.get(i.provider) || i.provider, messages.get(i.code) || i.code].filter(Boolean).join(" · ")));
  return `<div class="nodes-view-sub">${Number(report.account_count)} 个 AI 账号${report.partial ? " · 数据不完整" : ""}</div>
    <div class="ai-groups">${cards.join("")}</div>${issues.length ? `<div class="node-stale-note">${issues.join("；")}</div>` : ""}`;
}

if (typeof module === "object" && module.exports) module.exports = renderAccountReport;
