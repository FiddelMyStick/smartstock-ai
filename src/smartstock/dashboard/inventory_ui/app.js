"use strict";

const element = (id) => document.getElementById(id);
const snapshot = JSON.parse(element("inventory-data").textContent);
const keyOf = (row) => JSON.stringify([row.store_id, row.item_id]);
const products = new Map(snapshot.products.map((row) => [keyOf(row), row]));
const edited = new Map();
const selected = new Set();
const alternatives = new Map();
const draftQuantities = new Map();
const integer = new Intl.NumberFormat("fr-FR", {maximumFractionDigits: 0});
const decimal = new Intl.NumberFormat("fr-FR", {maximumFractionDigits: 2});
const dateFormat = new Intl.DateTimeFormat("fr-FR", {day: "numeric", month: "short", year: "numeric", timeZone: "UTC"});
const formatDate = (value) => dateFormat.format(new Date(value + "T12:00:00Z"));
const riskNames = {high: "Élevé", medium: "Moyen", low: "Faible", no_demand: "Sans demande"};
const severity = {high: 3, medium: 2, low: 1, no_demand: 0};
const form = element("scenario-form");
const alternativeForm = element("alternative-form");
const table = element("product-rows");
const scenarioFields = ["onHand", "onOrder", "lead", "target"];
let activeKey;
let visible = [];

function defaults(row) {
  return {onHand: row.scenario_on_hand, onOrder: row.scenario_on_order, lead: row.lead_days,
    target: row.target_coverage_days_after_arrival};
}

function readScenario(form) {
  return Object.fromEntries(scenarioFields.map((name) => [name, form.elements[name].valueAsNumber]));
}

function fillScenario(form, state) {
  for (const name of scenarioFields) form.elements[name].value = state[name];
}

function simulate(row, state = edited.get(keyOf(row)) ?? defaults(row)) {
  const demand = row.forecast_qty;
  const coverage = demand > 0 ? state.onHand / demand : null;
  const leadDemand = Math.ceil(demand * state.lead);
  const targetInventory = Math.ceil(demand * (state.lead + state.target));
  return {...state, coverage, leadDemand, targetInventory,
    shortage: Math.max(0, leadDemand - state.onHand),
    order: Math.max(0, targetInventory - state.onHand - state.onOrder),
    risk: coverage === null ? "no_demand" : coverage < 3 ? "high" : coverage < 7 ? "medium" : "low"};
}

function badge(node, risk) {
  node.className = "badge " + risk;
  node.textContent = riskNames[risk];
}

function summary() {
  const counts = [...products.values()].reduce((acc, row) => {
    const result = simulate(row);
    acc.high += Number(result.risk === "high");
    acc.shortages += Number(result.shortage > 0);
    acc.orders += result.order;
    return acc;
  }, {high: 0, shortages: 0, orders: 0});
  element("reference-count").textContent = integer.format(products.size);
  element("risk-count").textContent = integer.format(counts.high);
  element("shortage-count").textContent = integer.format(counts.shortages);
  element("order-count").textContent = integer.format(counts.orders);
}

function filteredRows() {
  const query = element("search").value.trim().toLowerCase();
  const store = element("store").value;
  const risk = element("risk").value;
  return [...products].map(([key, product]) => ({key, product, result: simulate(product)}))
    .filter(({product, result}) => (!query || product.item_id.toLowerCase().includes(query))
      && (!store || product.store_id === store) && (!risk || result.risk === risk))
    .sort((a, b) => Number(b.result.shortage > 0) - Number(a.result.shortage > 0)
      || (a.result.coverage ?? Infinity) - (b.result.coverage ?? Infinity)
      || b.result.shortage - a.result.shortage
      || severity[b.result.risk] - severity[a.result.risk]
      || b.result.order - a.result.order || a.key.localeCompare(b.key));
}

function selectionSummary() {
  const selectAll = element("select-visible");
  const checked = visible.filter(({key}) => selected.has(key)).length;
  selectAll.checked = visible.length > 0 && checked === visible.length;
  selectAll.indeterminate = checked > 0 && checked < visible.length;
  selectAll.disabled = visible.length === 0;
  element("row-count").textContent = integer.format(visible.length) + " référence(s) affichée(s)"
    + (selected.size ? " · " + integer.format(selected.size) + " sélectionnée(s)" : "");
  element("export").disabled = visible.length === 0 && selected.size === 0;
  element("export").textContent = selected.size ? "Exporter la sélection" : "Exporter CSV";
}

function renderRows(updateActive) {
  visible = filteredRows();
  if (updateActive && !visible.some(({key}) => key === activeKey)) {
    activeKey = visible[0]?.key;
  }
  const fragment = document.createDocumentFragment();
  for (const {key, product, result} of visible) {
    const tr = document.createElement("tr");
    const checkbox = document.createElement("input");
    checkbox.type = "checkbox";
    checkbox.checked = selected.has(key);
    checkbox.dataset.key = key;
    checkbox.setAttribute("aria-label", "Sélectionner " + product.item_id + " " + product.store_id);
    tr.insertCell().append(checkbox);
    const button = document.createElement("button");
    button.type = "button";
    button.className = "product-button";
    button.dataset.key = key;
    if (key === activeKey) button.setAttribute("aria-current", "true");
    button.append(document.createTextNode(product.item_id));
    const store = document.createElement("small");
    store.textContent = product.store_id;
    button.append(store);
    tr.insertCell().append(button);
    const chip = document.createElement("span");
    badge(chip, result.risk);
    const priority = document.createElement("small");
    priority.className = "priority-reason";
    priority.textContent = result.coverage === null ? "Demande prévue nulle"
      : result.shortage > 0 ? "Rupture avant livraison · " + decimal.format(result.coverage) + " j"
      : "Couverture · " + decimal.format(result.coverage) + " j";
    tr.insertCell().append(chip, priority);
    for (const [value, danger] of [[result.shortage, result.shortage > 0], [result.order, false]]) {
      const cell = tr.insertCell();
      cell.className = danger ? "number danger-text" : "number";
      cell.textContent = integer.format(value);
    }
    fragment.append(tr);
  }
  if (!visible.length) {
    const row = document.createElement("tr");
    const cell = row.insertCell();
    cell.colSpan = 5;
    cell.textContent = "Aucune référence pour ces filtres.";
    fragment.append(row);
  }
  table.replaceChildren(fragment);
  selectionSummary();
}

function chart(product) {
  const canvas = element("history-chart");
  const context = canvas.getContext("2d");
  const width = canvas.clientWidth;
  const height = canvas.clientHeight;
  const density = window.devicePixelRatio || 1;
  canvas.width = Math.ceil(width * density);
  canvas.height = Math.ceil(height * density);
  context.scale(density, density);
  const rows = product.history;
  if (!rows.length || width < 80) {
    canvas.hidden = !rows.length;
    element("history-caption").textContent = "Aucune vente historique publiée pour cette référence.";
    return;
  }
  canvas.hidden = false;
  const peak = Math.max(1, ...rows.map(([, units]) => units));
  const left = 33, right = width - 9, top = 10, bottom = height - 18;
  context.font = "11px Segoe UI, system-ui, sans-serif";
  context.fillStyle = "#516274";
  context.strokeStyle = "#dbe3e8";
  for (const [y, units] of [[top, peak], [bottom, 0]]) {
    context.beginPath();
    context.moveTo(left - 2, y);
    context.lineTo(right, y);
    context.stroke();
    context.fillText(integer.format(units), 0, y + 4);
  }
  const slot = (right - left) / rows.length;
  context.fillStyle = "#258e7a";
  rows.forEach(([, units], i) => {
    const bar = (bottom - top) * units / peak;
    context.fillRect(left + i * slot, bottom - bar, Math.max(1, slot - 1.8), bar);
  });
  const label = "Du " + formatDate(rows[0][0]) + " au " + formatDate(rows.at(-1)[0]);
  element("history-caption").textContent = label;
  canvas.setAttribute("aria-label", "Ventes quotidiennes de " + product.item_id + ". " + label
    + ". Maximum : " + integer.format(peak) + " unité(s) par jour.");
}

function renderScenario(product) {
  const scenario = simulate(product);
  badge(element("product-risk"), scenario.risk);
  element("coverage").textContent = scenario.coverage === null ? "—" : decimal.format(scenario.coverage) + " j";
  element("shortage").textContent = integer.format(scenario.shortage) + " u";
  element("shortage").classList.toggle("danger-text", scenario.shortage > 0);
  element("order").textContent = integer.format(scenario.order) + " u";
  element("scenario-reason").textContent = product.forecast_qty === 0
    ? "Aucune demande prévue à J+1 pour cette référence."
    : "Le stock cible est de " + integer.format(scenario.targetInventory) + " u. sur "
      + integer.format(scenario.lead + scenario.target) + " jours. Le manque avant livraison se calcule sur le stock en main.";
  renderComparison(product, scenario);
}

function renderComparison(product, current = simulate(product)) {
  const alternative = simulate(product, alternatives.get(activeKey) ?? current);
  const formatUnits = (value) => integer.format(value) + " u";
  for (const [id, result] of [["scenario-a", current], ["scenario-b", alternative]]) {
    const list = element(id);
    list.replaceChildren();
    const parameters = id === "scenario-a" ? [
      ["Stock en main", formatUnits(result.onHand)],
      ["Déjà en commande", formatUnits(result.onOrder)],
      ["Délai", integer.format(result.lead) + " j"],
      ["Couverture cible", integer.format(result.target) + " j"],
    ] : [];
    for (const [label, value] of [...parameters,
      ["Manque avant livraison", formatUnits(result.shortage)],
      ["Commande suggérée", formatUnits(result.order)]]) {
      const term = document.createElement("dt");
      const description = document.createElement("dd");
      term.textContent = label;
      description.textContent = value;
      list.append(term, description);
    }
  }
  const signed = (value) => (value > 0 ? "+" : "") + integer.format(value);
  element("comparison-delta").textContent = "Écart B par rapport à A · "
    + signed(alternative.shortage - current.shortage) + " u de manque · "
    + signed(alternative.order - current.order) + " u à commander";
  if (!alternatives.has(activeKey) && element("alternative-error").hidden) fillScenario(alternativeForm, current);
}

function renderDetail() {
  const product = products.get(activeKey);
  element("product-detail").hidden = !product;
  element("detail-empty").hidden = Boolean(product);
  if (!product) return;
  element("product-name").textContent = product.item_id;
  element("product-meta").textContent = product.store_id + (product.cat_id ? " · " + product.cat_id : "");
  element("forecast").textContent = decimal.format(product.forecast_qty) + " u";
  element("forecast-date").textContent = formatDate(product.forecast_date);
  const scenario = simulate(product);
  fillScenario(form, scenario);
  fillScenario(alternativeForm, alternatives.get(activeKey) ?? scenario);
  element("input-error").hidden = true;
  element("alternative-error").hidden = true;
  renderScenario(product);
  element("history-chart").hidden = !product.history.length;
  chart(product);
}

function exportRows() {
  const keys = selected.size ? [...selected] : visible.map(({key}) => key);
  const columns = ["Magasin", "Produit", "Date de prévision", "Risque", "Demande prévue J+1",
    "Stock en main", "Déjà en commande", "Délai (jours)", "Cible (jours)", "Couverture (jours)",
    "Manque avant livraison", "Commande suggérée", "Type"];
  const records = keys.map((key) => {
    const product = products.get(key);
    const scenario = simulate(product);
    return [product.store_id, product.item_id, product.forecast_date, riskNames[scenario.risk],
      String(product.forecast_qty.toFixed(3)).replace(".", ","), scenario.onHand, scenario.onOrder,
      scenario.lead, scenario.target, scenario.coverage === null ? "" : scenario.coverage.toFixed(2).replace(".", ","),
      scenario.shortage, scenario.order, "Stock simulé"];
  });
  downloadCsv(columns, records, "smartstock-commandes-simulees.csv");
}

function downloadCsv(columns, records, filename) {
  const quote = (value) => {
    const text = String(value);
    const safe = /^[\s]*[=+\-@]/.test(text) ? "'" + text : text;
    return '"' + safe.replaceAll('"', '""') + '"';
  };
  const contents = [columns, ...records].map((record) => record.map(quote).join(";")).join("\r\n");
  const url = URL.createObjectURL(new Blob(["\ufeff", contents, "\r\n"], {type: "text/csv;charset=utf-8"}));
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function draftLines() {
  const store = element("draft-store").value;
  return [...selected].map((key) => {
    const product = products.get(key);
    const suggestion = simulate(product).order;
    return {key, product, suggestion, quantity: draftQuantities.get(key) ?? suggestion};
  }).filter(({product}) => product.store_id === store)
    .sort((a, b) => a.product.item_id.localeCompare(b.product.item_id));
}

function updateDraftSummary() {
  const lines = draftLines();
  const quantity = lines.reduce((total, line) => total + line.quantity, 0);
  const valid = element("draft-rows").querySelector(":invalid") === null;
  element("draft-summary").textContent = valid
    ? integer.format(lines.length) + " référence(s) · " + integer.format(quantity) + " u dans le brouillon"
    : "Saisissez une quantité entière comprise entre 0 et 100 000 000 pour chaque ligne.";
  element("draft-export").disabled = !lines.length || !valid;
}

function renderDraft() {
  const select = element("draft-store");
  const current = select.value;
  const stores = [...new Set([...selected].map((key) => products.get(key).store_id))].sort();
  select.replaceChildren(...stores.map((store) => new Option(store, store)));
  if (stores.includes(current)) select.value = current;
  element("draft-controls").hidden = element("draft-table").hidden = element("draft-summary").hidden = !stores.length;
  element("draft-empty").hidden = Boolean(stores.length);
  const rows = element("draft-rows");
  rows.replaceChildren();
  for (const {key, product, suggestion, quantity} of draftLines()) {
    const row = rows.insertRow();
    row.insertCell().textContent = product.item_id;
    const recommendation = row.insertCell();
    recommendation.className = "number";
    recommendation.textContent = integer.format(suggestion);
    const input = document.createElement("input");
    input.type = "number";
    input.min = "0";
    input.max = String(Math.max(100000000, quantity, suggestion));
    input.step = "1";
    input.required = true;
    input.value = quantity;
    input.dataset.key = key;
    input.setAttribute("aria-label", "Quantité pour " + product.item_id + " " + product.store_id);
    const quantityCell = row.insertCell();
    quantityCell.className = "number";
    quantityCell.append(input);
  }
  updateDraftSummary();
}

function exportDraft() {
  if (element("draft-export").disabled) return;
  const lines = draftLines();
  const columns = ["Magasin", "Produit", "Date de prévision", "Quantité suggérée", "Quantité du brouillon", "Type"];
  const records = lines.map(({product, suggestion, quantity}) =>
    [product.store_id, product.item_id, product.forecast_date, suggestion, quantity, "Brouillon simulé"]);
  const store = element("draft-store").value.replace(/[^a-zA-Z0-9_-]/g, "_");
  downloadCsv(columns, records, "smartstock-brouillon-" + store + ".csv");
}

function activate() {
  if (location.protocol === "file:") {
    document.querySelector(".brand").href = "#";
    document.querySelector('nav a[href="/"]').hidden = true;
    document.querySelector('nav a[aria-current="page"]').href = "#workspace";
  }
  if (!products.size) {
    element("workspace").hidden = true;
    element("empty-data").hidden = false;
    return;
  }
  const all = [...products.values()];
  element("snapshot-date").textContent = "Prévisions du " + formatDate(all.map((p) => p.forecast_date).sort().at(-1));
  for (const name of [...new Set(all.map((product) => product.store_id))].sort()) {
    element("store").add(new Option(name, name));
  }
  const example = all.find((product) => product.item_id === "HOBBIES_1_019");
  if (example) activeKey = keyOf(example);
  for (const filter of ["search", "store", "risk"]) {
    element(filter).addEventListener("input", () => {renderRows(true); renderDetail();});
  }
  table.addEventListener("click", (event) => {
    const target = event.target.closest("button[data-key]");
    if (!target) return;
    activeKey = target.dataset.key;
    for (const button of table.querySelectorAll("button[aria-current]")) button.removeAttribute("aria-current");
    target.setAttribute("aria-current", "true");
    renderDetail();
  });
  table.addEventListener("change", (event) => {
    const {key} = event.target.dataset;
    if (!key || event.target.type !== "checkbox") return;
    if (event.target.checked) selected.add(key);
    else selected.delete(key);
    selectionSummary();
    renderDraft();
  });
  element("select-visible").addEventListener("change", (event) => {
    for (const {key} of visible) {
      if (event.target.checked) selected.add(key);
      else selected.delete(key);
    }
    renderRows(false);
    renderDraft();
  });
  form.addEventListener("submit", (event) => event.preventDefault());
  form.addEventListener("input", () => {
    const valid = form.checkValidity();
    element("input-error").hidden = valid;
    if (!valid) return;
    edited.set(activeKey, readScenario(form));
    renderScenario(products.get(activeKey));
    renderRows(false);
    summary();
    renderDraft();
  });
  element("reset").addEventListener("click", () => {
    edited.delete(activeKey);
    renderDetail();
    renderRows(false);
    summary();
    renderDraft();
  });
  alternativeForm.addEventListener("submit", (event) => event.preventDefault());
  alternativeForm.addEventListener("input", () => {
    const valid = alternativeForm.checkValidity();
    element("alternative-error").hidden = valid;
    if (!valid) return;
    alternatives.set(activeKey, readScenario(alternativeForm));
    renderComparison(products.get(activeKey));
  });
  element("copy-scenario").addEventListener("click", () => {
    alternatives.delete(activeKey);
    element("alternative-error").hidden = true;
    renderComparison(products.get(activeKey));
  });
  element("draft-store").addEventListener("change", renderDraft);
  element("draft-rows").addEventListener("input", (event) => {
    const input = event.target;
    if (input.validity.valid) draftQuantities.set(input.dataset.key, input.valueAsNumber);
    updateDraftSummary();
  });
  element("draft-export").addEventListener("click", exportDraft);
  element("export").addEventListener("click", exportRows);
  const observer = new ResizeObserver(() => {
    if (products.has(activeKey) && products.get(activeKey).history.length) chart(products.get(activeKey));
  });
  observer.observe(element("product-detail"));
  renderRows(true);
  renderDetail();
  summary();
}

activate();
