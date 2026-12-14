const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");
const {pathToFileURL} = require("node:url");
const {chromium} = require("playwright");

async function main() {
  const [location, screenshot] = process.argv.slice(2);
  if (!location) throw new Error("Pass the inventory URL or an HTML snapshot");
  const url = /^https?:/.test(location) ? location : pathToFileURL(path.resolve(location)).href;
  const executablePath = process.env.SMARTSTOCK_BROWSER_EXECUTABLE;
  const browser = await chromium.launch(executablePath ? {executablePath} : {});
  try {
    const page = await browser.newPage({viewport: {width: 1440, height: 1080}, acceptDownloads: true});
    const browserErrors = [];
    page.on("pageerror", (error) => browserErrors.push(error.message));
    await page.goto(url);
    await page.getByRole("heading", {name: "Réapprovisionnement", exact: true}).waitFor();
    const example = "HOBBIES_1_019";
    await page.getByLabel("Produit", {exact: true}).fill(example);
    await page.getByRole("button", {name: /HOBBIES_1_019/}).click();
    assert.equal(await page.locator("#product-name").textContent(), example);
    assert.match(await page.locator("#history-caption").textContent(), /Du /);
    const raw = await page.locator("#inventory-data").textContent();
    const snapshot = JSON.parse(raw);
    const row = snapshot.products.find((product) => product.item_id === example);
    assert.equal(snapshot.products.length, 100);
    assert.equal(row.history.length, 56);

    await page.locator("#on-hand").fill("20");
    await page.locator("#on-order").fill("0");
    await page.locator("#target").fill("7");
    await page.locator("#lead").fill("2");
    assert.equal(await page.locator("#shortage").textContent(), "0 u");
    const firstRecommendation = Math.max(0, Math.ceil(row.forecast_qty * 9) - 20);
    assert.equal(await page.locator("#order").textContent(), firstRecommendation + " u");
    await page.locator("#lead").fill("5");
    const shortage = Math.max(0, Math.ceil(row.forecast_qty * 5) - 20);
    const recommendation = Math.max(0, Math.ceil(row.forecast_qty * 12) - 20);
    assert.equal(await page.locator("#shortage").textContent(), shortage + " u");
    assert.equal(await page.locator("#order").textContent(), recommendation + " u");
    assert(recommendation > firstRecommendation);

    await page.locator("#lead").fill("-1");
    assert.equal(await page.locator("#input-error").isVisible(), true);
    assert.equal(await page.locator("#order").textContent(), recommendation + " u");
    await page.locator("#lead").fill("5");
    assert.equal(await page.locator("#input-error").isVisible(), false);
    await page.getByRole("checkbox", {name: /Sélectionner HOBBIES_1_019/}).check();
    const exported = page.waitForEvent("download");
    await page.getByRole("button", {name: "Exporter la sélection"}).click();
    const download = await exported;
    assert.equal(download.suggestedFilename(), "smartstock-commandes-simulees.csv");
    const csv = (await fs.readFile(await download.path(), "utf8")).trim().split(/\r?\n/);
    assert.equal(csv.length, 2);
    assert.match(csv[1], new RegExp('"' + example + '".*;"5";"7";.*;"' + shortage + '";"' + recommendation + '";'));

    await page.getByRole("button", {name: "Réinitialiser"}).click();
    assert.equal(await page.locator("#lead").inputValue(), String(row.lead_days));
    await page.getByLabel("Produit", {exact: true}).fill("ABSENT_M5");
    assert.equal(await page.locator("#detail-empty").isVisible(), true);
    await page.getByLabel("Produit", {exact: true}).fill("");
    await page.getByLabel("Risque", {exact: true}).selectOption("high");
    assert((await page.locator("#product-rows .badge").count()) > 0);
    assert.equal(await page.locator("#product-rows .badge:not(.high)").count(), 0);
    await page.getByLabel("Magasin", {exact: true}).selectOption("CA_1");
    await page.getByLabel("Risque", {exact: true}).selectOption("");
    await page.locator("#select-visible").check();
    assert.equal(await page.locator("#product-rows input:checked").count(), 100);
    await page.locator("#select-visible").uncheck();
    assert.equal(await page.locator("#product-rows input:checked").count(), 0);

    await page.setViewportSize({width: 390, height: 844});
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    assert.deepEqual(browserErrors, []);
    if (screenshot) {
      await page.setViewportSize({width: 1440, height: 1030});
      await page.reload();
      await page.locator("#lead").fill("5");
      await page.screenshot({path: screenshot, fullPage: true});
    }
    console.log(JSON.stringify({products: snapshot.products.length, history_days: row.history.length,
      sample_product: example, recommendation_at_2_days: firstRecommendation,
      recommendation_at_5_days: recommendation, shortage_at_5_days: shortage,
      filters: "passed", csv_export: "passed", mobile_width_390: "passed", browser_errors: browserErrors.length}));
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
