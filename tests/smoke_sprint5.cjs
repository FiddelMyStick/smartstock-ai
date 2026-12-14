const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");
const {pathToFileURL} = require("node:url");
const {chromium} = require("playwright");

async function downloadDraft(page, store) {
  const downloadPromise = page.waitForEvent("download");
  await page.getByRole("button", {name: "Exporter le brouillon"}).click();
  const download = await downloadPromise;
  assert.equal(download.suggestedFilename(), "smartstock-brouillon-" + store + ".csv");
  return (await fs.readFile(await download.path(), "utf8")).trim().split(/\r?\n/).slice(1);
}

async function main() {
  const [location] = process.argv.slice(2);
  if (!location) throw new Error("Pass the inventory URL or an HTML snapshot");
  const url = /^https?:/.test(location) ? location : pathToFileURL(path.resolve(location)).href;
  const executablePath = process.env.SMARTSTOCK_BROWSER_EXECUTABLE;
  const browser = await chromium.launch(executablePath ? {executablePath} : {});
  try {
    const page = await browser.newPage({acceptDownloads: true});
    const errors = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const response = await page.goto(url);
    const snapshot = JSON.parse(await page.locator("#inventory-data").textContent());
    assert.equal(snapshot.products.length, 100);

    const ranked = await page.locator("#product-rows input").evaluateAll((inputs) =>
      inputs.map((input) => JSON.parse(input.dataset.key)));
    const products = new Map(snapshot.products.map((row) => [JSON.stringify([row.store_id, row.item_id]), row]));
    const priorities = ranked.map((key) => {
      const row = products.get(JSON.stringify(key));
      return {
        shortage: Math.max(0, Math.ceil(row.forecast_qty * row.lead_days) - row.scenario_on_hand),
        coverage: row.forecast_qty > 0 ? row.scenario_on_hand / row.forecast_qty : Infinity,
      };
    });
    assert.equal(priorities.length, 100);
    assert(priorities.some((entry) => entry.shortage > 0));
    for (let i = 1; i < priorities.length; i++) {
      const previous = priorities[i - 1];
      const current = priorities[i];
      assert(Number(previous.shortage > 0) >= Number(current.shortage > 0));
      if (Boolean(previous.shortage) === Boolean(current.shortage)) {
        assert(previous.coverage <= current.coverage);
        if (previous.coverage === current.coverage) assert(previous.shortage >= current.shortage);
      }
    }
    assert.match(await page.locator(".priority-reason").first().textContent(), /Rupture avant livraison/);

    const item = "HOBBIES_1_019";
    const second = snapshot.products.find((row) => row.item_id !== item);
    await page.getByRole("button", {name: new RegExp(item)}).click();
    await page.locator("#on-hand").fill("20");
    await page.locator("#on-order").fill("0");
    await page.locator("#target").fill("7");
    await page.locator("#lead").fill("2");
    await page.getByText("Comparer deux scénarios", {exact: true}).click();
    const alternativeLead = page.locator('#alternative-form [name="lead"]');
    assert.equal(await alternativeLead.inputValue(), "2");
    await alternativeLead.fill("5");
    assert.match(await page.locator("#scenario-a").textContent(), /Commande suggérée67 u/);
    assert.match(await page.locator("#scenario-b").textContent(), /Commande suggérée95 u/);
    assert.match(await page.locator("#comparison-delta").textContent(), /\+28 u de manque · \+28 u à commander/);
    await alternativeLead.fill("-1");
    assert(await page.locator("#alternative-error").isVisible());
    assert.match(await page.locator("#scenario-b").textContent(), /Commande suggérée95 u/);
    await page.getByRole("button", {name: "Copier A"}).click();
    assert.equal(await alternativeLead.inputValue(), "2");
    await alternativeLead.fill("5");

    await page.getByRole("checkbox", {name: "Sélectionner " + item + " CA_1", exact: true}).check();
    await page.getByRole("checkbox", {name: "Sélectionner " + second.item_id + " CA_1", exact: true}).check();
    await page.getByLabel("Produit", {exact: true}).fill(item);
    assert.equal(await page.locator("#draft-rows tr").count(), 2);
    assert.equal(await alternativeLead.inputValue(), "5");
    assert.match(await page.locator("#draft-rows tr").filter({hasText: item}).textContent(), /67/);
    const quantity = page.getByRole("spinbutton", {name: "Quantité pour " + item + " CA_1", exact: true});
    await quantity.fill("-1");
    assert(await page.getByRole("button", {name: "Exporter le brouillon"}).isDisabled());
    await quantity.fill("71");
    const draft = await downloadDraft(page, "CA_1");
    assert.equal(draft.length, 2);
    assert(draft.some((line) => line.includes('"' + item + '"') && line.endsWith(';"67";"71";"Brouillon simulé"')));
    await page.setViewportSize({width: 390, height: 844});
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));

    // The demo snapshot has one store. Replay two copies in the browser to verify isolation by store.
    const html = /^https?:/.test(location) ? await response.text() : await fs.readFile(location, "utf8");
    const fixture = {...snapshot, products: [
      {...snapshot.products[0], item_id: item, store_id: "CA_1"},
      {...snapshot.products[0], item_id: item, store_id: "TX_1"},
    ]};
    await page.route("http://sprint5.test/inventory", (route) => route.fulfill({
      contentType: "text/html; charset=utf-8",
      body: html.replace(/(<script type="application\/json" id="inventory-data">)[\s\S]*?(<\/script>)/,
        (_, open, close) => open + JSON.stringify(fixture).replaceAll("<", "\\u003c") + close),
    }));
    await page.goto("http://sprint5.test/inventory");
    await page.locator("#select-visible").check();
    await page.getByRole("spinbutton", {name: "Quantité pour " + item + " CA_1", exact: true}).fill("0");
    assert.match((await downloadDraft(page, "CA_1"))[0], /^"CA_1";.*;"0";"Brouillon simulé"$/);
    await page.getByLabel("Magasin du brouillon").selectOption("TX_1");
    await page.getByRole("spinbutton", {name: "Quantité pour " + item + " TX_1", exact: true}).fill("18");
    const texasDraft = await downloadDraft(page, "TX_1");
    assert.equal(texasDraft.length, 1);
    assert.match(texasDraft[0], /^"TX_1";.*;"18";"Brouillon simulé"$/);
    await page.getByLabel("Magasin du brouillon").selectOption("CA_1");
    assert.equal(await page.getByRole("spinbutton", {name: "Quantité pour " + item + " CA_1", exact: true}).inputValue(), "0");
    assert.deepEqual(errors, []);
    console.log(JSON.stringify({products: ranked.length, priority_order: "passed", scenario_a_order: 67,
      scenario_b_order: 95, scenario_b_shortage: 28, draft_suggested: 67, draft_exported: 71,
      draft_lines: draft.length, store_isolation_fixture: ["CA_1", "TX_1"], mobile_width: 390, browser_errors: errors.length}));
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
