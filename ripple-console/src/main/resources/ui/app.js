"use strict";
const el = id => document.getElementById(id);
let search = {};
let token = "", writable = false, topics = [], pages = ["0"], nextOffset, revision = 0;
let activeDeadGroup = "", selectedDead = new Set();
const date = value => new Date(value).toLocaleString("zh-CN", {hour12:false});
function logout() {
    el("transactions").replaceChildren();
    revision++;
    token = "";
    writable = false;
    topics = [];
    search = {};
    activeDeadGroup = "";
    selectedDead.clear();
    el("filter").reset();
    pages = ["0"];
    el("detail").close();
    for (const id of ["groups","messages","clients","trace","identity","dead","topic","uuid"]) {
        el(id).replaceChildren();
    }
    el("uuid").value = "";
    el("deadSummary").hidden = true;
    el("redriveSelected").hidden = true;
    el("dashboard").hidden = el("exit").hidden = el("notice").hidden = true;
    el("login").hidden = false;
    el("mode").textContent = "本机连接";
    el("token").focus();
}
function run(action) {
    return async event => {
        event.preventDefault();
        el("notice").hidden = true;
        try {
            await action();
        } catch (error) {
            el("notice").textContent = error.message;
            el("notice").hidden = false;
        }
    };
}
async function api(path, params = {}, confirmId, confirmHeader = "X-Confirm-Id") {
    const headers = {Authorization:"Bearer " + token};
    if (confirmId) headers[confirmHeader] = confirmId;
    const response = await fetch("/api/" + path + "?" + new URLSearchParams(params),
        {headers, method:confirmId ? "POST" : "GET", cache:"no-store"});
    if (response.status === 401) logout();
    const data = await response.json();
    if (!response.ok) throw new Error(data);
    return data;
}
function button(label, action, danger = false) {
    const node = document.createElement("button");
    node.textContent = label;
    node.onclick = run(action);
    if (danger) node.className = "danger";
    return node;
}
function table(id, columns, rows) {
    const target = el(id);
    target.replaceChildren();
    if (!rows.length) {
        const empty = document.createElement("p");
        empty.textContent = "暂无记录";
        target.append(empty);
        return;
    }
    const grid = document.createElement("table");
    const head = grid.createTHead().insertRow();
    for (const label of columns) {
        const th = document.createElement("th");
        th.append(label);
        head.append(th);
    }
    const body = grid.createTBody();
    for (const values of rows) {
        const row = body.insertRow();
        for (const value of values) row.insertCell().append(value ?? "—");
    }
    target.append(grid);
}
async function details(id) {
    const current = revision;
    const {entry, trace} = await api("message", {id});
    if (current !== revision) return;
    el("identity").textContent = [entry.topic + " · " + entry.id, "Trace ID  " + entry.traceId].join("\n");
    table("trace", ["时间","消费组","动作","线程"], trace.map(t => [date(t.time),t.group,t.action,t.thread]));
    el("detail").showModal();
}
const link = id => button(id, () => details(id));
function updateBatchButton() {
    const btn = el("redriveSelected");
    btn.hidden = !writable || selectedDead.size === 0;
    btn.textContent = "批量重投所选 (" + selectedDead.size + ")";
}
async function deadLetters(group, keepSummary = false) {
    const topic = el("topic").value;
    const current = ++revision;
    const ids = await api("dead", {topic,group});
    if (current !== revision) return;
    activeDeadGroup = group;
    selectedDead.clear();
    if (!keepSummary) el("deadSummary").hidden = true;
    el("deadTitle").textContent = group + " · 死信（最多 100 条）";
    const selectAll = document.createElement("input");
    selectAll.type = "checkbox";
    selectAll.setAttribute("aria-label", "全选");
    selectAll.disabled = !writable || !ids.length;
    const boxes = [];
    selectAll.onchange = () => {
        selectedDead.clear();
        for (const box of boxes) {
            box.checked = selectAll.checked;
            if (selectAll.checked) selectedDead.add(box.dataset.id);
        }
        updateBatchButton();
    };
    const rows = ids.map(id => {
        const box = document.createElement("input");
        box.type = "checkbox";
        box.dataset.id = id;
        box.disabled = !writable;
        box.onchange = () => {
            if (box.checked) selectedDead.add(id);
            else selectedDead.delete(id);
            selectAll.checked = boxes.length > 0 && selectedDead.size === boxes.length;
            updateBatchButton();
        };
        boxes.push(box);
        return [box, link(id), writable ? button("重投", async () => {
            if (!confirm("确认将 " + id + " 重新投递至 " + group + "？")) return;
            await api("redrive", {id,group}, id);
            await loadTopic();
            await deadLetters(group);
        }, true) : "只读"];
    });
    table("dead", [writable ? selectAll : "", "消息 ID", "操作"], rows);
    updateBatchButton();
    el("deadPanel").hidden = false;
}
function batchConfirmation(topic, group, count) {
    const bytes = new TextEncoder().encode(topic + "\0" + group + "\0" + count);
    let binary = "";
    for (const byte of bytes) binary += String.fromCharCode(byte);
    return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
el("redriveSelected").onclick = run(async () => {
    const topic = el("topic").value;
    const group = activeDeadGroup;
    const ids = Array.from(selectedDead);
    if (!ids.length) return;
    if (!confirm("确认批量重投 " + ids.length + " 条死信至 " + topic + " / " + group + "？")) return;
    const confirmValue = batchConfirmation(topic, group, ids.length);
    const summary = await api("redrive-batch", {topic, group, ids: ids.join(",")},
        confirmValue, "X-Confirm-Batch");
    const msg = "已重投 " + summary.redriven + " 条，跳过 " + summary.skipped + " 条"
        + (summary.failed && summary.failed.length ? "，失败 " + summary.failed.length + " 条" : "");
    el("deadSummary").textContent = msg;
    el("deadSummary").hidden = false;
    el("deadPanel").hidden = false;
    try {
        await loadTopic();
        await deadLetters(group, true);
    } catch (error) {
        el("notice").textContent = msg + "（列表刷新失败：" + error.message + "）";
        el("notice").hidden = false;
    }
});
async function loadTopic() {
    const current = ++revision;
    const topic = el("topic").value;
    el("deadPanel").hidden = true;
    selectedDead.clear();
    updateBatchButton();
    el("policy").textContent = topics.find(t => t.name === topic)?.rule ?? "";
    el("next").disabled = el("prev").disabled = true;
    el("groups").replaceChildren();
    el("messages").replaceChildren();
    const [groups, messages] = topic ? await Promise.all([
        api("groups",{topic}), api("messages",{topic,from:pages.at(-1),...search})
    ]) : [[],[]];
    if (current !== revision) return;
    table("groups", ["消费组","未确认","死信","下一位点"], groups.map(g =>
        [g.name, g.backlog - g.dead, g.dead ? button(g.dead, () => deadLetters(g.name), true) : 0, g.nextOffset || "—"]));
    table("messages", ["位点","消息 ID","写入时间"], messages.map(m => [m.offset,link(m.id),date(m.created)]));
    el("prev").disabled = pages.length < 2;
    el("next").disabled = messages.length < 25 || BigInt(messages.at(-1).offset) >= BigInt(topics.find(t => t.name === topic).max);
    if (messages.length) nextOffset = (BigInt(messages.at(-1).offset) + 1n).toString();
}
async function transactions() {
    const current = ++revision;
    const {items, decisions} = await api("transactions");
    if (current !== revision) { return; }
    const actions = item => {
        if (!decisions) { return "只读"; }
        const controls = document.createElement("div");
        for (const [action,label] of [["commit","提交"],["rollback","回滚"],["resume","恢复回查"]]) {
            if (action === "resume" && !item.checks) { continue; }
            controls.append(button(label, async () => {
                if (!confirm("已核实业务结果，确认" + label + "事务 " + item.id + "？")) { return; }
                await api("decision", {action,id:item.id,generation:item.generation}, item.id);
                await refresh();
                await transactions();
            }, true));
        }
        return controls;
    };
    table("transactions", ["主题","事务 ID","预备时间","本轮次数","回查到期","操作"],
        items.map(item => [item.topic,item.id,date(item.preparedAt),item.checks,date(item.nextCheck),actions(item)]));
}
el("inspect").onclick = run(transactions);
async function refresh() {
    el("transactions").replaceChildren();
    const current = ++revision;
    const data = await api("overview");
    if (current !== revision) return;
    topics = data.topics;
    writable = data.writable;
    el("mode").textContent = [writable && "允许重投",data.decisions && "允许事务决议"].filter(Boolean).join(" · ") || "只读模式";
    el("time").textContent = "更新于 " + date(Date.now());
    el("total").textContent = topics.length;
    el("history").textContent = topics.reduce((sum,t) => sum + t.count, 0).toLocaleString();
    el("online").textContent = new Set(data.clients.map(c => c.instance)).size;
    table("clients", ["主题","消费组","实例","最近心跳"], data.clients.map(c => [c.topic,c.group,c.instance,date(c.heartbeat)]));
    const selected = el("topic").value;
    el("topic").replaceChildren(...topics.map(t => new Option(t.name,t.name)));
    if (topics.some(t => t.name === selected)) el("topic").value = selected;
    else pages = ["0"];
    el("login").hidden = true;
    el("dashboard").hidden = el("exit").hidden = false;
    await loadTopic();
}
el("login").onsubmit = run(() => {
    token = el("token").value;
    el("token").value = "";
    return refresh();
});
el("refresh").onclick = run(refresh);
el("exit").onclick = logout;
el("topic").onchange = run(() => {pages = ["0"]; return loadTopic();});
el("lookup").onsubmit = run(() => details(el("uuid").value.trim()));
el("close").onclick = () => el("detail").close();
el("hideDead").onclick = () => {
    el("deadPanel").hidden = true;
    selectedDead.clear();
    updateBatchButton();
};
el("next").onclick = run(() => {pages.push(nextOffset); return loadTopic();});
el("prev").onclick = run(() => {pages.pop(); return loadTopic();});

el("filter").onsubmit = run(() => {
    const value = el("value").value;
    search = value ? {field:el("field").value,value} : {};
    pages = ["0"];
    return loadTopic();
});
el("clear").onclick = run(() => {
    el("filter").reset();
    search = {};
    pages = ["0"];
    return loadTopic();
});
