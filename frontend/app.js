const demoKeys = [
  {name:"analytics:daily:2026-12-21",type:"String",ttl:"23h 59m",size:"2.4 KB",value:'{"visitors":12480,"page_views":38291,"bounce_rate":0.34}'},
  {name:"cache:products:featured",type:"List",ttl:"18m 42s",size:"8.1 KB",value:'["product:101","product:205","product:318","product:402"]'},
  {name:"config:feature_flags",type:"Hash",ttl:"Без срока",size:"1.2 KB",value:'{\n  "new_checkout": "true",\n  "dark_mode": "true",\n  "beta_search": "false"\n}'},
  {name:"session:8f21a9c2",type:"String",ttl:"12m 08s",size:"640 B",value:'{"user_id":1001,"role":"admin","last_seen":"2026-12-21T23:40:00Z"}'},
  {name:"session:expired:8f21",type:"String",ttl:"Истёк",size:"—",value:'(ключ просрочен)'},
  {name:"user:1001:profile",type:"Hash",ttl:"Без срока",size:"856 B",value:'{\n  "id": 1001,\n  "name": "Alex Morgan",\n  "email": "alex@example.com",\n  "plan": "pro",\n  "created_at": "2026-01-14"\n}'},
  {name:"user:1002:profile",type:"Hash",ttl:"Без срока",size:"792 B",value:'{"id":1002,"name":"Sam Taylor","plan":"free"}'},
  {name:"users:online",type:"Set",ttl:"4m 12s",size:"1.8 KB",value:'["1001","1002","1008","1024","1033"]'}
];

const typeLabels = {String:"Строка", Hash:"Хеш", List:"Список", Set:"Множество"};
let selectedKey = null;
const $ = selector => document.querySelector(selector);
const $$ = selector => document.querySelectorAll(selector);

function toast(message) {
  const element = $("#toast");
  element.textContent = message;
  element.classList.add("show");
  clearTimeout(window.toastTimer);
  window.toastTimer = setTimeout(() => element.classList.remove("show"), 2500);
}

function showPage(name) {
  $$(".page").forEach(page => page.classList.toggle("active", page.id === `page-${name}`));
  $$(".nav-item").forEach(button => button.classList.toggle("selected", button.dataset.page === name));
  const labels = {overview:"Обзор", keys:"Ключи", docker:"Docker", cli:"Консоль команд", settings:"Подключение"};
  $("#crumb").textContent = labels[name] || name;
  if (name === "keys") renderKeys();
}

$$("[data-page]").forEach(button => button.addEventListener("click", () => showPage(button.dataset.page)));

function renderKeys() {
  const query = $("#key-search").value.toLowerCase();
  const type = $("#type-filter").value;
  const ttl = $("#ttl-filter").value;
  const rows = demoKeys.filter(key =>
    (key.name.toLowerCase().includes(query) || query === "") &&
    (type === "all" || key.type === type) &&
    (ttl === "all" ||
      (ttl === "expiring" && key.ttl !== "Без срока" && key.ttl !== "Истёк") ||
      (ttl === "persistent" && key.ttl === "Без срока"))
  );

  $("#key-rows").innerHTML = rows.map(key => `
    <div class="table-row key-row ${selectedKey === key.name ? "active" : ""}" data-key="${escapeHtml(key.name)}">
      <span class="key-name">${escapeHtml(key.name)}</span>
      <span><i class="type-pill">${typeLabels[key.type] || key.type}</i></span>
      <span class="ttl">${escapeHtml(key.ttl)}</span>
      <span class="size">${escapeHtml(key.size)}</span>
    </div>`).join("") || '<div class="empty-detail"><p>По заданным условиям ключи не найдены.</p></div>';

  $("#key-count").textContent = `${rows.length} из ${demoKeys.length} примеров`;
  $("#showing").textContent = rows.length;
  $$(".key-row").forEach(element => element.addEventListener("click", () => selectKey(element.dataset.key)));
}

function selectKey(name) {
  selectedKey = name;
  const key = demoKeys.find(item => item.name === name);
  if (!key) return;
  renderKeys();
  $("#key-detail").innerHTML = `
    <div class="detail-title">
      <h3>${escapeHtml(key.name)}</h3>
      <div class="detail-actions">
        <button class="mini-btn" id="copy-value">Копировать значение</button>
        <button class="mini-btn" id="edit-key">Изменить</button>
        <button class="mini-btn" id="delete-key">Удалить</button>
      </div>
    </div>
    <div class="detail-meta">
      <div><small>ТИП ДАННЫХ</small><b>${typeLabels[key.type] || key.type}</b></div>
      <div><small>TTL</small><b>${escapeHtml(key.ttl)}</b></div>
      <div><small>РАЗМЕР В ПАМЯТИ</small><b>${escapeHtml(key.size)}</b></div>
      <div><small>КОДИРОВКА</small><b>UTF-8</b></div>
    </div>
    <div class="value-label">ЗНАЧЕНИЕ · ДЕМО</div>
    <div class="value-box">${escapeHtml(key.value)}</div>`;

  $("#copy-value").onclick = () => copyText(key.value);
  $("#edit-key").onclick = () => {
    openModal();
    $("#modal-title").textContent = "Изменить ключ · демо";
    $("#new-key").value = key.name;
    $("#new-type").value = key.type;
    $("#new-value").value = key.value;
    $("#new-ttl").value = "";
    $("#modal-form").dataset.originalKey = key.name;
  };
  $("#delete-key").onclick = () => {
    const index = demoKeys.findIndex(item => item.name === key.name);
    if (index >= 0) demoKeys.splice(index, 1);
    selectedKey = null;
    renderKeys();
    $("#key-detail").innerHTML = '<div class="empty-detail"><h3>Ключ удалён из демо-набора</h3><p>Это изменение существует только в текущей вкладке.</p></div>';
    toast("Ключ удалён из локального демо-набора");
  };
}

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, character => ({
    "&":"&amp;", "<":"&lt;", ">":"&gt;", '"':"&quot;", "'":"&#39;"
  })[character]);
}

$("#key-search").addEventListener("input", renderKeys);
$("#type-filter").addEventListener("change", renderKeys);
$("#ttl-filter").addEventListener("change", renderKeys);
$("#refresh-keys").onclick = () => {
  renderKeys();
  toast("Список примеров обновлён");
};

function openModal() {
  $("#modal").classList.add("open");
  $("#modal-title").textContent = "Добавить ключ";
  delete $("#modal-form").dataset.originalKey;
}
function closeModal() {
  $("#modal").classList.remove("open");
  $("#modal-form").reset();
  delete $("#modal-form").dataset.originalKey;
}

$$("[data-modal='add']").forEach(button => button.addEventListener("click", openModal));
$("#close-modal").onclick = closeModal;
$("#cancel-modal").onclick = closeModal;
$("#modal").addEventListener("click", event => {
  if (event.target.id === "modal") closeModal();
});

$("#modal-form").addEventListener("submit", event => {
  event.preventDefault();
  const name = $("#new-key").value.trim();
  const originalName = event.currentTarget.dataset.originalKey;
  const old = demoKeys.find(key => key.name === (originalName || name));
  const value = $("#new-value").value;
  const item = {
    name,
    type: $("#new-type").value,
    ttl: $("#new-ttl").value ? `${$("#new-ttl").value} сек.` : "Без срока",
    size: `${new TextEncoder().encode(value).length} Б`,
    value
  };
  if (old) Object.assign(old, item);
  else demoKeys.unshift(item);
  selectedKey = name;
  showPage("keys");
  selectKey(name);
  toast("Изменение сохранено только в текущей вкладке");
  closeModal();
});

function copyText(value) {
  if (navigator.clipboard?.writeText) {
    navigator.clipboard.writeText(value)
      .then(() => toast("Скопировано в буфер обмена"))
      .catch(() => toast("Не удалось скопировать текст"));
  } else {
    toast("Браузер не предоставляет доступ к буферу обмена");
  }
}

$$("[data-copy]").forEach(button => button.onclick = () => copyText(button.dataset.copy));

$("#terminal-form").addEventListener("submit", event => {
  event.preventDefault();
  const input = $("#terminal-input");
  const command = input.value.trim();
  if (!command) return;
  const output = $("#terminal-output");
  const commandLine = document.createElement("p");
  commandLine.innerHTML = `<span style="color:#a99cff">kvdb&gt;</span> ${escapeHtml(command)}`;
  output.appendChild(commandLine);

  const result = document.createElement("p");
  result.className = "terminal-result";
  const parts = command.split(/\s+/);
  const verb = parts[0].toUpperCase();
  const keyName = parts[1];
  if (verb === "HELP") result.textContent = "Демо-команды: GET <key>, SET <key> <value>, DEL <key>, KEYS, PING";
  else if (verb === "PING") result.textContent = "PONG · ответ симуляции";
  else if (verb === "KEYS") result.textContent = demoKeys.map(key => key.name).join("  ·  ") || "(нет ключей)";
  else if (verb === "GET") {
    const key = demoKeys.find(item => item.name === keyName);
    result.textContent = key ? key.value : "(nil)";
  } else if (verb === "SET") result.textContent = "OK · запись не отправлена на сервер";
  else if (verb === "DEL") result.textContent = "(integer) 1 · удаление не отправлено на сервер";
  else result.textContent = "ERR: неизвестная команда · введите HELP";
  output.appendChild(result);
  input.value = "";
  output.scrollTop = output.scrollHeight;
});

$("#clear-terminal").onclick = () => {
  $("#terminal-output").innerHTML = '<p class="terminal-muted">Вывод консоли очищен.</p>';
};

document.addEventListener("keydown", event => {
  if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
    event.preventDefault();
    showPage("keys");
    $("#key-search").focus();
  }
  if (event.key === "Escape") closeModal();
});

renderKeys();
