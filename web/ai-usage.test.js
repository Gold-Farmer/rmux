const test = require("node:test");
const assert = require("node:assert/strict");
const render = require("./ai-usage.js");

const html = report => render(report, s => String(s).replaceAll("<", "&lt;"), () => "warn");
const base = {account_count: 1, partial: false, issues: []};

test("one card per shared account, multiple limits, no invented dates or percentages", () => {
  const account = {
    account_id: "123456abcdef", label: "<unsafe>", nodes: ["alpha", "beta"],
    weekly_limits: [
      {group_name: "Gemini", status: "fresh", remaining_percent: 0, source_node: "alpha"},
      {group_name: "Other", status: "stale", remaining_percent: null, source_node: "beta"},
    ],
  };
  const result = html({...base, providers: [{provider: "agy", account_count: 1, accounts: [account], unidentified: []}]});
  assert.equal(result.match(/class="ai-usage"/g).length, 1);
  assert.match(result, /alpha、beta/);
  assert.match(result, /周额度剩余 0%/);
  assert.match(result, /待刷新/);
  assert.match(result, /订阅到期 · 未知/);
  assert.doesNotMatch(result, /<unsafe>|1970|NaN|undefined/);
});

test("unidentified profiles and partial results stay visible without inflating totals", () => {
  const report = {account_count: 0, partial: true, issues: [{node: "mac", code: "unsupported_peer"}],
    providers: [{provider:"agy", account_count:0, accounts:[], unidentified:[{node:"desktop",weekly_limits:[]}]}]};
  const result = html(report);
  assert.match(result, /0 个 AI 账号/);
  assert.match(result, /节点版本不支持/);
  assert.match(result, /未识别账号/);
  assert.equal(html({...report, providers:[],issues:[{code:"disabled"}]}), "");
});
