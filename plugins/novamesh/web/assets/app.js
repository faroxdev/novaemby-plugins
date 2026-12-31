const appBase = document.documentElement.dataset.base || "";
if (appBase) {
  let csrfName = "";
  const rememberCookie = name => {
    if (/^nova_csrf(?:_[a-f0-9]{8})?$/.test(name)) csrfName = name;
  };
  try { rememberCookie(localStorage.getItem("nova.csrf_cookie")); } catch {}
  document.addEventListener("htmx:afterRequest", ({detail}) => {
    rememberCookie(detail.xhr?.getResponseHeader("X-Nova-CSRF-Cookie"));
  });
  document.addEventListener("htmx:configRequest", ({detail}) => {
    if (detail.verb.toLowerCase() === "get") return;
    const cookies = new Map(document.cookie.split(/; */).map(pair => pair.split(/=(.*)/s)));
    const candidates = [...cookies.keys()].filter(name => /^nova_csrf_[a-f0-9]{8}$/.test(name));
    const value = cookies.get(csrfName) || (candidates.length === 1 ? cookies.get(candidates[0]) : cookies.get("nova_csrf"));
    if (value) detail.headers["X-Nova-CSRF"] = decodeURIComponent(value);
  });

  // HTMX leaves the target unchanged on HTTP and network failures.
  // Never inject a proxy error body or replace a form with unsaved fields.
  const progress = new Map([
    ["scope-result", "正在保存共享范围…"],
    ["setup-result", "正在保存主机信息…"],
    ["suggest", "正在核对一个样本，最多等待 5 秒。"]
  ]);
  // Detached controls can still receive responses, including HX-Replace-Url
  // from a slow search. Listen on the control itself after it leaves the DOM.
  function ignoreStaleResponse(event) {
    if (!event.target.isConnected) event.preventDefault();
  }
  document.addEventListener("htmx:beforeRequest", ({detail}) => {
    if (detail.target.id === "workspace") cancelRestore();
    detail.elt.addEventListener("htmx:beforeOnLoad", ignoreStaleResponse, {once:true});
    if (detail.requestConfig.verb !== "post") return;
    const message = progress.get(detail.target.id);
    if (message) detail.target.textContent = message;
    if (detail.elt.tagName === "FORM") detail.elt.querySelector(":scope > .request-error")?.remove();
    else if (detail.elt.nextElementSibling?.classList.contains("request-error")) detail.elt.nextElementSibling.remove();
  });
  document.addEventListener("htmx:afterRequest", ({detail}) => {
    if (detail.target.id === "workspace" && detail.xhr.status >= 400) {
      navigationError(detail.xhr.status);
      return;
    }
    if (detail.target.matches(".file-list") && detail.xhr.status !== 200) {
      detail.target.textContent = "未能读取文件记录，请刷新任务页。";
    }
    if (detail.requestConfig.verb !== "post" && detail.target.id !== "board") return;
    const code = detail.xhr.status;
    if (code >= 200 && code < 300) return;
    const error = document.createElement("div");
    error.className = "notice request-error";
    error.setAttribute("role", "alert");
    error.textContent = !code && detail.target.id === "suggest" ? "查找超时或网络中断，请稍后再试。" :
      !code ? "未收到响应，请检查网络并刷新页面核对结果。" :
      code === 401 ? "管理员会话或验证信息已过期（401），请刷新 NovaEmby 后重试。" :
      code === 403 ? "请求被拒绝（403），请确认已使用管理员账号登录。" :
      `请求失败（HTTP ${code}），请检查插件运行状态。`;
    if (detail.target.id === "board" || detail.target.id === "queue-result") {
      detail.target.querySelector(".request-error")?.remove();
      detail.target.prepend(error);
    } else if (progress.has(detail.target.id)) detail.target.replaceChildren(error);
    else if (detail.elt.tagName === "FORM") detail.elt.append(error);
    else detail.elt.after(error);
  });
}

// Back/forward restores use a separate XHR outside the rail's hx-sync group.
let restoreRequest;
function cancelRestore() {
  restoreRequest?.abort();
  restoreRequest = null;
}
window.addEventListener("popstate", () => {
  cancelRestore();
  if (byID("rail")) htmx.trigger("#rail", "htmx:abort");
}, {capture:true});
document.addEventListener("htmx:historyCacheMiss", ({detail}) => {
  restoreRequest = detail.xhr;
  detail.xhr.addEventListener("loadend", () => {
    if (restoreRequest === detail.xhr) restoreRequest = null;
  }, {once:true});
});

function navigationError(code) {
  const workspace = byID("workspace");
  workspace.querySelector(":scope > .request-error")?.remove();
  const notice = document.createElement("div");
  notice.className = "notice request-error";
  notice.setAttribute("role", "alert");
  notice.textContent = code === 401 || code === 403
    ? "无法访问该页面，请刷新 NovaEmby 并确认管理员登录状态。"
    : "页面加载失败，请稍后重新点击导航。";
  workspace.prepend(notice);
  setMenu(false);
}
document.addEventListener("htmx:sendError", ({detail}) => {
  if (detail.target.id === "workspace") navigationError();
});
document.addEventListener("htmx:beforeSwap", event => {
  const {target, shouldSwap, serverResponse} = event.detail;
  // A login page or proxy response has no workspace. Keep the current view.
  if (target.id === "workspace" && shouldSwap && !serverResponse.includes('id="workspace"')) {
    event.preventDefault();
    navigationError();
  }
});

document.addEventListener("click", async (event) => {
  const guide = event.target.closest("[data-copy-guide]");
  if (guide) {
    const prompt = guide.previousElementSibling;
    try {
      await navigator.clipboard.writeText(prompt.textContent);
      guide.textContent = "已复制";
    } catch {
      window.getSelection().selectAllChildren(prompt);
      guide.textContent = "请复制选中的文字";
    }
    return;
  }
  const button = event.target.closest("#copy-invite");
  if (!button) return;
  const field = document.getElementById("invite-link");
  try {
    await navigator.clipboard.writeText(field.value);
    button.textContent = "链接已复制";
  } catch {
    field.focus();
    field.select();
    button.textContent = "请复制选中的链接";
  }
});

const menu = document.getElementById("toggle-nav");
function setMenu(open) {
  menu?.setAttribute("aria-expanded", String(open));
  document.getElementById("rail")?.classList.toggle("open",open);
}
menu?.addEventListener("click", () => setMenu(menu.getAttribute("aria-expanded") !== "true"));
document.addEventListener("keydown", event => {
  if (event.key === "Escape" && menu?.getAttribute("aria-expanded") === "true") {
    setMenu(false);
    menu.focus();
  }
});
document.addEventListener("click", event => {
  if (!event.target.closest("#rail")) setMenu(false);
  const dismiss = event.target.closest("[data-dismiss]");
  if (dismiss) {
    const notice = dismiss.closest(".notice");
    if (notice) notice.remove();
    else document.getElementById("action")?.replaceChildren();
  }
});
window.addEventListener("pageshow", event => {
  if (event.persisted) window.location.reload();
});

const folder = document.getElementById("folder");
const byID = id => document.getElementById(id);
let pickTarget, role, locationPath, options = [], request;
function drawFolders(){
 const filter=byID("folder-filter").value.toLowerCase();
 const matches=options.filter(x=>x.toLowerCase().includes(filter));
 const list=byID("folder-list");
 list.replaceChildren();
 for (const name of matches.slice(0,300)){
  const btn=document.createElement("button");
  btn.type="button";btn.textContent=name;
  btn.onclick=()=>browse((locationPath==="/"?"":locationPath)+"/"+name);
  list.append(btn);
 }
 if(!matches.length)list.textContent=filter?"没有匹配的子目录":"没有子目录，可以直接选择当前目录。";
 if(matches.length>300)list.append("只显示前 300 项，请继续筛选");
}
async function browse(dir){
 request?.abort();
 const current = request = new AbortController();
 locationPath=dir;
 byID("location").textContent=dir;byID("up").disabled=dir==="/";
 byID("choose").disabled=true;
 byID("folder-filter").value="";
 const list=byID("folder-list");options=[];list.textContent="正在读取目录…";
 try{
  const res=await fetch(appBase+"/directories?"+new URLSearchParams({dir,role}),{signal:current.signal});
  if(current!==request)return;
  if(res.redirected){window.location.assign(appBase+"/");return}
  if(!res.ok){const message=await res.text();if(current===request)list.textContent=message;return}
  const entries=await res.json();
  if(current!==request)return;
  options=entries;drawFolders();byID("choose").disabled=false;
 }catch(e){if(current===request&&e.name!=="AbortError")list.textContent="目录读取失败"}
}
if(folder){
 byID("folder-filter").oninput=drawFolders;
 byID("up").onclick=()=>browse(locationPath.slice(0,locationPath.lastIndexOf("/"))||"/");
 byID("choose").onclick=()=>{pickTarget.value=locationPath;folder.close();pickTarget.focus()};
}
function addRow(id){
 const row=byID("tpl-"+id).content.firstElementChild.cloneNode(true);
 byID(id).append(row);return row;
}
function updateDefaults(){
 const names=[...document.querySelectorAll("#dirs [name=label]")].map(el=>el.value.trim()).filter(Boolean);
 document.querySelectorAll("#storage select").forEach(el=>{
  const value=el.value;
  el.replaceChildren(new Option("接收时再选",""),...names.map(x=>new Option(x,x,false,x===value)));
 });
}
document.addEventListener("change",e=>{if(e.target.matches("#dirs [name=label]"))updateDefaults()});
document.addEventListener("click",e=>{
 const b=e.target.closest("button");if(!b)return;
 if(b.dataset.pick){
  role=b.dataset.pick;pickTarget=b.closest(".picker").querySelector("input");
  folder.showModal();browse(pickTarget.value.trim()||"/");
 }
 if(b.dataset.add)addRow(b.dataset.add).querySelector("input").focus();
 if(b.hasAttribute("data-delete")){b.closest(".dirrow").remove();updateDefaults()}
 if(b.dataset.from){
  const rules=[...document.querySelectorAll("#rules .dirrow")];
  const existing=rules.find(x=>x.querySelector("[name=from]").value.trim()===b.dataset.from);
  if(existing){
   const to=existing.querySelector("[name=to]");
   if(to.value.trim()&&to.value.trim()!==b.dataset.to&&!window.confirm("这个 NovaEmby 路径已有对应目录，替换为本次建议吗？"))return;
  }
  const row=existing||rules.find(x=>!x.querySelector("[name=from]").value&&!x.querySelector("[name=to]").value)||addRow("rules");
  row.querySelector("[name=from]").value=b.dataset.from;
  row.querySelector("[name=to]").value=b.dataset.to;
  b.disabled=true;b.textContent="已填入，请保存";
 }
});
// Keep manual selections and in-progress searches intact during automatic sync.
document.addEventListener("catalogChanged",()=>{
 const state=document.getElementById("sync-state");
 const reload=document.getElementById("sync-reload");
 if(!state||!reload)return;
 if(document.querySelector("#action form,#work-detail[open],#selected[open],#batch-form.htmx-request")||document.activeElement?.closest("#filters")){
   const btn=document.createElement("button");
   btn.type="button"; btn.className="compact";btn.textContent="片单已更新，重新比对";
   btn.onclick=()=>htmx.trigger(reload,"refreshBoard");
   state.replaceChildren(btn);
   return;
 }
 setTimeout(()=>htmx.trigger(reload,"refreshBoard"),40);
});

// NovaEmby uses options.dynamic for built-in views and managedDynamic for
// plugin-managed ones. Both can have an ordinary movies/tvshows type.
function libraryChoices(list) {
  const libraries = new Map(), virtual = new Set();
  for (const row of list) {
    const id = String(row?.id ?? row?.libraryId ?? row?.Id ?? row?.ID ?? "");
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(id) || id === "0") continue;
    if (row.options?.dynamic || row.options?.managedDynamic || row.dynamic || row.isDynamic ||
        row.isVirtual || row.virtual || row.type === "dynamic" || row.type === "virtual") {
      virtual.add(id);
      libraries.delete(id);
    } else if (!virtual.has(id)) {
      libraries.set(id, row.name || row.Name || "媒体库");
    }
  }
  return {libraries, virtual};
}

// Only the administrator's same-origin browser reads the library list. Send
// selected IDs to the plugin, never the host response or the session cookie.
async function libraryList() {
    const res = await fetch("/api/v1/admin/libraries", {
      credentials: "same-origin", redirect: "error", cache: "no-store",
      headers: {Accept: "application/json"}, signal: AbortSignal.timeout(10000)
    });
    if (!res.ok) throw new Error();
    const data = await res.json();
    const list = Array.isArray(data) ? data : data?.items ?? data?.libraries ?? data?.data?.items ?? data?.data;
    if (!Array.isArray(list)) throw new Error();
    return libraryChoices(list);
}
async function loadLibraries() {
  const options = byID("library-options");
  if (!appBase || !options) return;
  const status = byID("library-status");
  const save = byID("library-scope").querySelector("button");
  let choices;
  try {
    choices = await libraryList();
  } catch {
    if (!options.isConnected) return;
    status.textContent = "未取得宿主库列表，无法识别虚拟库。请检查管理员会话，或手动填写实体库 ID。";
    const manual = byID("library-manual");
    manual.hidden = false;
    options.hidden = false;
    save.disabled = false;
    manual.querySelector("input").disabled = false;
    manual.open = true;
    return;
  }

  if (!options.isConnected) return;
  const {libraries, virtual} = choices;
  const saved = new Set([...options.querySelectorAll("input")].map(el => el.value));
  // Rebuild even for an empty list so a previously saved virtual ID cannot
  // survive as a checked fallback input.
  options.replaceChildren();
  const inputs = [];
  for (const [id, name] of libraries) {
    const input = document.createElement("input");
    input.type = "checkbox";
    input.name = "library";
    input.value = id;
    input.checked = saved.has(id);
    const label = document.createElement("label");
    label.className = "clear";
    label.append(input, name + " · " + id);
    options.append(label);
    inputs.push(input);
  }
  const ignored = virtual.size ? `已忽略 ${virtual.size} 个虚拟库。` : "";
  if (!inputs.length) {
    status.textContent = ignored + "当前没有可选的实体库。";
    return;
  }
  status.textContent = ignored + ([...saved].some(id => !libraries.has(id))
    ? "部分已保存的库为虚拟库或已不可用，重新保存后将移除这些库。"
    : "新建的媒体库不会自动加入共享。");
  const all = byID("library-all");
  function updateSelection() {
    const count = inputs.filter(input => input.checked).length;
    all.checked = count === inputs.length;
    all.indeterminate = count > 0 && !all.checked;
    byID("library-count").textContent = `已选 ${count} / ${inputs.length} 个库`;
    save.disabled = !count;
  }
  all.addEventListener("change", () => {
    for (const input of inputs) input.checked = all.checked;
    updateSelection();
  });
  options.addEventListener("change", updateSelection);
  updateSelection();
  byID("library-toolbar").hidden = false;
  options.hidden = false;
}
let grantLabels;
function alignGrants(form) {
  if (!form.elements.visibility) return;
  const limited = form.elements.visibility.value === "selected";
  const visible = new Set([...form.querySelectorAll('[name=catalogLibrary]:checked')].map(el => el.value));
  for (const input of form.querySelectorAll('[name=fileLibrary]')) {
    input.disabled = limited && !visible.has(input.value);
    if (input.disabled) input.checked = false;
  }
}
document.addEventListener("change", ({target}) => {
  if (target.matches("form.policy [name=visibility],form.policy [name=catalogLibrary]")) alignGrants(target.form);
});
async function labelGrants() {
  document.querySelectorAll("form.policy").forEach(alignGrants);
  const labels = document.querySelectorAll("[data-library-id]");
  if (!labels.length) return;
  try {
    grantLabels ??= libraryList();
    const {libraries} = await grantLabels;
    for (const label of labels) {
      const id = label.dataset.libraryId;
      if (libraries.has(id)) label.textContent = libraries.get(id) + " · " + id;
    }
  } catch { grantLabels = null; } // IDs are already visible.
}
function showPermissions() {
  const panel = byID(location.hash.slice(1));
  if (panel?.matches(".peer-controls details")) panel.open = true;
}
window.addEventListener("hashchange", showPermissions);
document.addEventListener("htmx:afterSwap", ({target}) => {
  if (target.id === "friends") { labelGrants(); showPermissions(); }
});
document.addEventListener("htmx:confirm", event => {
  const form = event.detail.elt;
  if (!form.matches("form.policy")) return;
  const scope = form.elements.visibility;
  const added = field => [...form.querySelectorAll("[name=" + field + "]:checked")].filter(input => !input.defaultChecked)
    .map(input => input.parentElement.textContent.trim()).join("、");
  const changes = [];
  if (scope?.options[1].defaultSelected) {
    if (scope.value === "all") changes.push("开放全部已选库及以后加入的库，并恢复旧版单部文件授权。");
    else if (added("catalogLibrary")) changes.push("新增可见片单 · " + added("catalogLibrary"));
  }
  const subtitles = form.elements.shareSubtitles;
  if (subtitles?.checked && !subtitles.defaultChecked) changes.push("允许这位好友读取视频授权范围内的完整外挂字幕文件。");
  const extended = form.elements.extendedVerification;
  if (extended?.checked && !extended.defaultChecked) changes.push("将此好友现有及今后的大文件校验额度从每个文件 1 MiB 提高到 4 MiB。对方可以保存这些真实文件片段。");
  const files = added("fileLibrary");
  if (files) changes.push("开放以下库现有及今后同步的视频文件名、大小、SHA1 和秒传校验片段（每个文件累计最多 " + (extended?.checked ? 4 : 1) + " MiB）\n" + files);
  if (!changes.length) return;
  event.preventDefault();
  if (window.confirm("确认向 " + form.elements.peer.value + " 扩大分享范围？\n" + changes.join("\n"))) {
    event.detail.issueRequest(true);
  }
});

function updateSyncHelp() {
  const mode = document.querySelector("#identity [name=minutes]");
  if (!mode) return;
  byID("sync-mode-help").textContent = mode.value === "0"
    ? "「补库 → 刷新清单」更新本机和所有好友。只更新一位好友时，点「好友 → 同步好友」。"
    : "入库后自动核对差异。定时同步需在 NovaEmby 计划任务中启用“同步互补片库”。";
}
document.addEventListener("change", event => {
  if (event.target.matches("#identity [name=minutes]")) updateSyncHelp();
});
// Suggest only the current HTTPS origin. The administrator must confirm
// both fields before the server enables the rest of the plugin UI.
const setup = byID("setup");
if (setup && location.protocol === "https:" && !setup.elements.public.value) {
  setup.elements.public.value = location.origin;
}

function showPanel() {
  const tabs = byID("settings-tabs");
  if (!tabs) return;
  const links = [...tabs.querySelectorAll("a")];
  const tab = links.find(link => link.hash === location.hash) || links[0];
  for (const link of links) {
    if (link === tab) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  for (const panel of document.querySelectorAll("[data-settings-panel]")) {
    panel.hidden = panel.dataset.settingsPanel !== tab.hash.slice(1);
  }
}
document.addEventListener("click", event => {
  const tab = event.target.closest("#settings-tabs a");
  if (!tab || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
  event.preventDefault();
  if (tab.hash !== location.hash) history.pushState(null, "", tab.hash);
  showPanel();
  window.scrollTo(0, 0);
});
window.addEventListener("hashchange", showPanel);
document.addEventListener("htmx:load", ({detail}) => {
  if (detail.elt.id === "library-picker") loadLibraries();
  if (detail.elt.id === "identity") {
    updateSyncHelp();
    document.querySelector("#rail .identity strong").textContent = detail.elt.elements.alias.value;
  }
});

// With no cover permissions the compact view is usually more useful.
// A manual choice is local to this browser and survives filtering.
function applyLayout(list) {
  byID("works")?.classList.toggle("list", list);
  const button = byID("switch-layout");
  if (button) button.textContent = list ? "显示海报" : "显示列表";
}
function restoreLayout() {
  try {
    const view = localStorage.getItem("novamesh.layout");
    if (view) applyLayout(view === "list");
  } catch {}
}

// The host shares a small request pool between admin pages and peer routes.
// Fetch only nearby plugin thumbnails, leaving room for navigation and jobs.
let coverSession = new AbortController();
let coverActive = 0;
const waitingCovers = new Set();
const coverObserver = new IntersectionObserver(entries => {
  for (const {target, isIntersecting} of entries) {
    if (isIntersecting && target.isConnected && target.dataset.art === "waiting") waitingCovers.add(target);
    else waitingCovers.delete(target);
  }
  drainCovers();
}, {rootMargin:"160px"});

function resetCovers() {
  coverSession.abort();
  coverSession = new AbortController();
  waitingCovers.clear();
  coverObserver.disconnect();
  document.querySelectorAll(".cover img").forEach(img => {
    if (["waiting", "loading"].includes(img.dataset.art)) delete img.dataset.art;
    showCover(img);
  });
}

function showCover(img) {
  if (!img.matches(".cover img") || !img.complete || !img.isConnected) return;
  if (img.naturalWidth) {
    img.classList.add("loaded");
    img.dataset.art = "loaded";
  } else if (img.dataset.fallback && !img.dataset.art) {
    img.dataset.art = "waiting";
    coverObserver.observe(img);
  } else if (!img.dataset.fallback && !img.dataset.art) {
    img.dataset.art = "missing";
    img.dispatchEvent(new Event("coverfailed"));
  }
}

function drainCovers() {
  while (coverActive < 3 && waitingCovers.size) {
    const img = waitingCovers.values().next().value;
    waitingCovers.delete(img);
    coverObserver.unobserve(img);
    if (!img.isConnected) continue;
    coverActive++;
    img.dataset.art = "loading";
    loadCover(img, coverSession.signal).finally(() => {
      coverActive--;
      drainCovers();
    });
  }
}

async function loadCover(img, signal) {
  for (const delay of [0, 400, 1200]) {
    if (delay) await new Promise(resolve => setTimeout(resolve, delay));
    if (signal.aborted || !img.isConnected) return;
    try {
      const response = await fetch(img.dataset.fallback, {signal, mode:"same-origin", redirect:"error"});
      if (response.status === 429 || response.status >= 500) continue;
      if (!response.ok || !response.headers.get("Content-Type")?.startsWith("image/jpeg")) {
        img.dataset.art = response.headers.get("NovaMesh-Poster") === "no-image" ? "no-image" : "missing";
        break;
      }
      const blob = await response.blob();
      if (signal.aborted || !img.isConnected) return;
      if (!blob.size || blob.size > 256 * 1024) break;
      const url = URL.createObjectURL(blob);
      try {
        img.loading = "eager";
        img.src = url;
        await img.decode();
        showCover(img);
        return;
      } finally {
        URL.revokeObjectURL(url);
      }
    } catch {
      if (signal.aborted) return;
    }
  }
  if (img.dataset.art === "loading") img.dataset.art = "busy";
  img.dispatchEvent(new Event("coverfailed"));
}
for (const type of ["load", "error"]) {
  document.addEventListener(type, event => {
    if (event.target instanceof HTMLImageElement) showCover(event.target);
  }, true);
}

// The rail, theme controls and folder dialog live outside the swapped area.
// Initialize each new view synchronously, including back/forward restores.
const selected = new Map();
function defaultVersion() {
  return byID("filters")?.dataset.best === "true" ? "按偏好优选" : "全部匹配版本";
}
document.addEventListener("workHidden", ({detail}) => {
  if (selected.delete(detail.id)) selectionChanged();
});
let selectionVersion = 0;
function initWorkspace() {
  selected.clear();
  selectionVersion++;
  for (const link of document.querySelectorAll("#rail nav a")) {
    if (link.pathname === location.pathname || link.pathname === location.pathname + "/") {
      link.setAttribute("aria-current", "page");
    } else {
      link.removeAttribute("aria-current");
    }
  }
  grantLabels = null;
  showPanel();
  updateSyncHelp();
  loadLibraries();
  labelGrants();
  showPermissions();
  restoreLayout();
  updateBatch();
  resetCovers();
}
initWorkspace();
document.addEventListener("htmx:afterSwap", event => {
  if (event.target.id !== "workspace") return;
  setMenu(false);
  request?.abort();
  request = pickTarget = null;
  folder?.close();
  initWorkspace();
  window.scrollTo(0, 0);
  event.target.focus({preventScroll:true});
});

document.addEventListener("click", event => {
  if (event.target.closest("#jobs-refresh")) {
    byID("jobs-refresh").href = location.pathname + location.search;
  }
  const stats = event.target.closest("#toggle-stats");
  if (stats) {
    const panel = byID("pair-stats");
    panel.hidden = !panel.hidden;
    stats.setAttribute("aria-expanded", String(!panel.hidden));
    return;
  }
  const filters = event.target.closest("#filter-toggle");
  if (filters) {
    const open = filters.getAttribute("aria-expanded") === "true";
    filters.setAttribute("aria-expanded", String(!open));
    if (open) {
      // Discard unapplied mobile filters without discarding the search text.
      for (const field of filters.form.querySelectorAll("select")) {
        field.selectedIndex = Math.max(0, [...field.options].findIndex(option => option.defaultSelected));
      }
    }
    return;
  }
  if (event.target.closest("#switch-layout")) {
    const list = !byID("works").classList.contains("list");
    applyLayout(list);
    try { localStorage.setItem("novamesh.layout", list ? "list" : "grid"); } catch {}
    return;
  }
  const target = event.target.closest(".cover, .caption button");
  if (!target) return;
  const record = target.closest(".record");
  const cover = record.querySelector(".cover");
  const dialog = byID("work-detail");
  byID("work-title").textContent = cover.dataset.title;
  byID("work-info").textContent = cover.dataset.info;
  const body = byID("work-body");
  body.replaceChildren();
  const sources = document.createElement("div");
  sources.className = "sources";
  for (const row of record.querySelectorAll(".source-item")) {
    const item = document.createElement("div");
    item.className = "source-item";
    const title = document.createElement("strong");
    title.textContent = row.dataset.name;
    const gap = row.querySelector(".gap").cloneNode(true);
    const parts = gap.querySelector("details");
    if (parts) parts.open = true;
    item.append(title, gap);
    sources.append(item);
  }
  body.append(sources);
  dialog.showModal();
  const image = cover.querySelector("img");
  const info = byID("poster-info");
  const retry = byID("retry-cover");
  function showFailure() {
    const reason = image?.dataset.art;
    info.querySelector("small").textContent = reason === "busy" ? "封面请求暂时失败" :
      reason === "no-image" ? "好友端未读到可共享的本地海报。仅保存在 NovaEmby 缓存中的图片无法共享。" :
      cover.dataset.noCover || "未获取到可用的海报缩略图";
    retry.hidden = !image?.dataset.fallback;
    info.hidden = false;
  }
  info.hidden = true;
  if (!image || ["busy","missing","no-image"].includes(image.dataset.art)) showFailure();
  if (image) {
    image.addEventListener("coverfailed", showFailure);
    retry.onclick = () => {
      info.hidden = true;
      image.dataset.art = "waiting";
      waitingCovers.add(image);
      drainCovers();
    };
    // Reuse the card's request, even when the thumbnail arrives after opening.
    const attach = () => {
      if (dialog.open && sources.parentElement === body) {info.hidden = true; body.prepend(image);}
    };
    if (image.classList.contains("loaded")) attach();
    else image.addEventListener("load", attach, {once:true});
    dialog.addEventListener("close", () => {
      image.removeEventListener("load", attach);
      image.removeEventListener("coverfailed", showFailure);
      retry.onclick = null;
      if (image.parentElement === body) cover.append(image);
    }, {once:true});
  }
});

// Keep the cart local to this view. No private titles in browser storage or URLs.
function triState(box, count, total) {
  box.checked = count > 0 && count === total;
  box.indeterminate = count > 0 && count < total;
  box.disabled = total === 0;
}
function chooseSource(input) {
  const {work, title, previous, quality} = input.dataset;
  if (selected.size >= Number(byID("batch").dataset.limit) && !selected.has(work)) return false;
  selected.set(work, {choice:input.value, title, previous, quality});
  return true;
}
function updateBatch(note = "") {
  const bar = byID("batch");
  if (!bar) return;
  const page = new Set();
  const checked = new Set();
  for (const input of document.querySelectorAll(".batch")) {
    const {work, previous} = input.dataset;
    const item = selected.get(work);
    page.add(work);
    input.checked = item?.choice === input.value && item.previous === previous;
    if (input.checked) checked.add(work);
  }
  bar.hidden = !page.size && !selected.size;
  byID("batch-tools").hidden = !selected.size;
  triState(byID("select-page"), checked.size, page.size);
  const menu = byID("selected");
  if (!selected.size) menu.open = false;
  menu.querySelector("summary").textContent = "已选 " + selected.size + " / " + bar.dataset.limit;
  byID("batch-note").textContent = note;
  const directory = byID("queue-target");
  const batchTarget = byID("batch-target");
  if (directory && batchTarget) {
    if (!batchTarget.options.length && !directory.hidden) {
      batchTarget.replaceChildren(...[...directory.options].map(option => option.cloneNode(true)));
      batchTarget.hidden = false;
    }
    batchTarget.value = directory.value;
    const qualities = new Set([...selected.values()].map(item => item.quality || defaultVersion()));
    byID("batch-quality").textContent = qualities.size === 1 ? [...qualities][0] : "按各自所选画质";
  }
  const pick = byID("select-results");
  if (pick) pick.disabled = selected.size >= Number(bar.dataset.limit);
  if (menu.open) renderSelection(menu);
  else menu.querySelector("ul").replaceChildren();
}

// Avoid building hundreds of controls on every click or page change.
function renderSelection(menu) {
  const list = document.createDocumentFragment();
  for (const [work, {choice, title, quality, previous}] of selected) {
    const row = document.createElement("li");
    const name = document.createElement("span");
    name.textContent = [title, choice.split(":")[0], quality || (previous ? "" : defaultVersion())].filter(Boolean).join(" · ");
    const remove = document.createElement("button");
    remove.className = "quiet compact";
    remove.type = "button";
    remove.dataset.removeWork = work;
    remove.textContent = "移除";
    remove.setAttribute("aria-label", "移除 " + title);
    row.append(name, remove);
    list.append(row);
  }
  menu.querySelector("ul").replaceChildren(list);
}
document.addEventListener("toggle", ({target}) => {
  if (target.id === "selected" && target.open) renderSelection(target);
}, true);
document.addEventListener("htmx:configRequest", ({detail}) => {
  if (detail.elt.id !== "batch-form") return;
  for (const {choice, quality, previous} of selected.values()) {
    detail.formData.append("choice", choice);
    if (quality !== undefined) detail.formData.append("quality", quality);
    if (previous) detail.formData.append("previous", previous);
  }
});
async function selectResults(button) {
  const version = selectionVersion;
  const label = button.textContent;
  const limit = Number(byID("batch").dataset.limit);
  button.disabled = true;
  button.textContent = "选取中…";
  try {
    const response = await fetch(button.dataset.url, {signal:AbortSignal.timeout(15000)});
    if (!response.ok) throw new Error();
    const picks = await response.json();
    if (!button.isConnected || version !== selectionVersion) return;
    for (const {ID, Name, Peer} of picks) {
      if (selected.size === limit) break;
      if (!selected.has(ID)) selected.set(ID, {choice:Peer + ":" + ID, title:Name, quality:button.dataset.quality});
    }
    selectionChanged();
    if (!picks.length) button.textContent = "暂无可转存作品";
  } catch {
    if (button.isConnected) button.textContent = "选取失败，重试";
  } finally {
    if (button.textContent === "选取中…") button.textContent = label;
    button.disabled = selected.size >= limit;
  }
}
function selectionChanged(limited = false) {
  selectionVersion++;
  if (!byID("receive")?.classList.contains("htmx-request")) byID("review")?.remove();
  updateBatch(limited ? "已达上限，请分批处理" : "");
}
document.addEventListener("change", ({target}) => {
  if (target.id === "batch-target") byID("queue-target").value = target.value;
  if (target.id === "queue-target") byID("batch-target").value = target.value;
  if (target.matches(".batch")) {
    if (!target.checked) selected.delete(target.dataset.work);
    selectionChanged(target.checked && !chooseSource(target));
  } else if (target.id === "select-page") {
    let limited = false;
    for (const input of document.querySelectorAll(".batch")) {
      if (!target.checked) {
        if (input.checked) selected.delete(input.dataset.work);
      } else if (!selected.has(input.dataset.work) && !chooseSource(input)) limited = true;
    }
    selectionChanged(limited);
  }
});
document.addEventListener("click", ({target}) => {
  const menu = byID("selected");
  if (menu?.open && !menu.contains(target)) menu.open = false;
  if (target.id === "select-results") return selectResults(target);
  if (target.id === "clear-batch") selected.clear();
  else if (target.dataset.removeWork) selected.delete(target.dataset.removeWork);
  else return;
  selectionChanged();
});
document.addEventListener("keydown", event => {
  if (event.key === "Escape" && byID("selected")?.open) {
    byID("selected").open = false;
    byID("selected").querySelector("summary").focus();
  }
});
document.addEventListener("htmx:beforeRequest", ({detail}) => {
  if (!detail.elt.matches('[hx-post$="/preview"]')) return;
  const version = selectionVersion;
  detail.elt.addEventListener("htmx:beforeOnLoad", event => {
    if (version !== selectionVersion) event.preventDefault();
  }, {once:true});
});
let expandedJobs = [];
document.addEventListener("htmx:beforeSwap", ({detail}) => {
  if (detail.target.id === "jobs") expandedJobs = [...document.querySelectorAll("#jobs details[open]")].map(d => d.id);
});
document.addEventListener("htmx:afterSettle", ({target}) => {
  if (target.id === "board") restoreLayout();
  if (target.id === "board" || target.id === "workspace") target.querySelectorAll(".cover img").forEach(showCover);
  if (target.id === "jobs") {
    for (const id of expandedJobs) {
      const panel = byID(id);
      if (panel) panel.open = true;
    }
    expandedJobs = [];
  }
});
document.addEventListener("htmx:afterSwap", ({target}) => {
  if (target.id === "board") { restoreLayout(); resetCovers(); }
  if (target.id === "board" || target.id === "jobs") updateBatch();
  if (target.id === "queue-result") {
    const notice = target.querySelector("[data-queued]");
    if (!notice) return;
    selectionVersion++;
    const queued = new Set(notice.dataset.queued.trim().split(" "));
    const pick = byID("select-results");
    if (pick) pick.textContent = "跨页选择";
    for (const id of queued) selected.delete(id);
    for (const input of document.querySelectorAll("#works .batch")) {
      if (!queued.has(input.dataset.work)) continue;
      const sources = input.closest(".sources");
      if (sources && !sources.querySelector("[data-task-link]")) {
        const link = notice.querySelector("a").cloneNode(true);
        link.dataset.taskLink = "";
        input.form.replaceWith(link);
      } else input.form.remove();
    }
    updateBatch();
    setTimeout(() => notice.remove(), 5000);
  }
  if (target.id === "action") updateReview();
});
window.addEventListener("pageshow", () => updateBatch());

function updateReview() {
  const form = byID("receive");
  if (!form) return;
  let works = 0, count = 0, size = 0, available = 0, picked = 0;
  for (const row of form.querySelectorAll(".review-work")) {
    const files = row.querySelectorAll("[data-size]");
    let checked = 0, eligible = 0, chosen = 0;
    const qualities = new Set();
    for (const file of files) {
      if (!file.hasAttribute("data-existing") || file.checked) {
        eligible++;
        if (file.checked) chosen++;
      }
      if (file.checked) {
        checked++;
        qualities.add(file.dataset.quality);
        size += Number(file.dataset.size);
      }
    }
    if (checked) works++;
    count += checked;
    available += eligible;
    picked += chosen;
    row.querySelector(".file-count").textContent = checked + " / " + files.length + " 个文件" + (qualities.size === 1 ? " · " + [...qualities][0] : "");
    row.querySelector("[name^=omit_]").disabled = checked > 0;
    row.querySelector("[name=target]").required = checked > 0;
    const toggle = row.querySelector(".work-files");
    if (toggle) triState(toggle, chosen, eligible);
  }
  triState(byID("all-files"), picked, available);
  byID("file-total").textContent = works + " 部 · " + count + " 个文件 · " + (size / 2**30).toFixed(2) + " GiB";
  if (!form.classList.contains("htmx-request")) form.querySelector("[type=submit]").disabled = count === 0;
}
document.addEventListener("change", ({target}) => {
  const form = target.closest("#receive");
  if (!form) return;
  if (target.matches("#all-files,.work-files,#file-quality")) {
    const scope = target.closest(".review-work") || form;
    for (const file of scope.querySelectorAll("[data-size]")) {
      if (target.value === "reset") file.checked = file.defaultChecked;
      else if (target.id === "file-quality") file.checked = !file.hasAttribute("data-existing") && file.dataset.quality === target.value;
      else file.checked = target.checked && !file.hasAttribute("data-existing");
    }
    if (target.id === "file-quality") target.value = "";
  } else if (target.id === "all-targets" && target.value) {
    for (const select of form.querySelectorAll("[name=target]")) select.value = target.value;
  } else if (target.name === "target" && byID("all-targets")) byID("all-targets").value = "";
  updateReview();
});
document.addEventListener("click", ({target}) => {
  if (target.id !== "toggle-files") return;
  const rows = document.querySelectorAll(".review-work details");
  const open = [...rows].some(row => !row.open);
  for (const row of rows) row.open = open;
});
document.addEventListener("toggle", ({target}) => {
  if (target.matches(".review-work details") && byID("toggle-files")) {
    byID("toggle-files").textContent = document.querySelector(".review-work details:not([open])") ? "全部展开" : "全部收起";
  }
}, true);
// An episode filter and a movie-only filter are mutually exclusive.
document.addEventListener("change", ({target}) => {
  if (!target.matches("#filters select.filter")) return;
  const {type, filter} = target.form.elements;
  if (type.value === "movie" && filter.value === "episodes") {
    if (target === type) filter.value = "";
    else type.value = "tv";
  }
  if (!byID("filter-toggle").offsetWidth) target.form.requestSubmit();
}, true);

setInterval(() => {
  for (const label of document.querySelectorAll("[data-retry-at]")) {
    const left = Math.ceil(Number(label.dataset.retryAt) - Date.now()/1000);
    label.textContent = left > 0 ? left + " 秒后再查" : "等待调度";
  }
}, 1000);
document.addEventListener("change", ({target}) => {
  if (target.matches(".quality-strict input") && !byID("filter-toggle")?.offsetWidth) target.form.requestSubmit();
});
