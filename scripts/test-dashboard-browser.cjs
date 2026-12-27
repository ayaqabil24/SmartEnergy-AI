const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const path = require('node:path');
const { chromium } = require('playwright');

const pages = [
  ['Vue d’ensemble', '01-vue-ensemble.png', 0, 'Source et couverture'],
  ['Analyse énergétique', '02-analyse-energetique.png', 2, 'Variation par rapport à la période précédente'],
  ['Ressources hydriques', '03-ressources-hydriques.png', 2, 'Classement par période'],
  ['Intelligence artificielle', '04-intelligence-artificielle.png', 2, 'Stabilité et comparaison'],
  ['Qualité des données', '05-qualite-donnees.png', 1, 'Motifs de rejet'],
  ['Monitoring Big Data', '06-monitoring.png', 1, 'Du classeur au dashboard'],
  ['À propos du projet', '07-a-propos.png', 0, 'Équipe'],
];
const base = process.env.DASHBOARD_URL || 'http://dashboard:8501';
const screenshots = process.env.SCREENSHOT_DIR || '/output';

async function navigation(page, heading) {
  await page.locator('[data-testid="stSidebar"]').getByText(heading, { exact: true }).click();
  await page.getByRole('heading', { name: heading, exact: true }).waitFor();
  await page.getByText('Aya Qabil et Loubna Rhoufal — EMSI — IA & Data', { exact: true }).waitFor();
  assert.equal(await page.locator('[data-testid="stException"]').count(), 0);
}

async function main() {
  await fs.mkdir(screenshots, { recursive: true });
  const browser = await chromium.launch({ headless: true });
  try {
    const desktop = await browser.newPage({ viewport: { width: 1440, height: 1000 }, acceptDownloads: true });
    const errors = [];
    let simulatedFill;
    desktop.on('pageerror', error => errors.push(error.message));
    await desktop.goto(base);
    await desktop.getByRole('heading', { name: pages[0][0], exact: true }).waitFor();
    await desktop.getByText('Backend disponible', { exact: true }).waitFor();
    const results = [];
    for (const [heading, file, plots, endHeading] of pages) {
      await desktop.setViewportSize({ width: 1440, height: 1000 });
      await navigation(desktop, heading);
      await desktop.getByRole('heading', { name: endHeading, exact: true }).waitFor();
      const chart = desktop.locator('[data-testid="stPlotlyChart"] .js-plotly-plot');
      if (plots) await chart.nth(plots - 1).waitFor();
      await desktop.waitForFunction(expected =>
        document.querySelectorAll('[data-testid="stPlotlyChart"] .js-plotly-plot').length === expected, plots);
      assert.equal(await chart.count(), plots, heading);
      if (heading === 'Analyse énergétique') {
        const download = desktop.waitForEvent('download');
        await desktop.getByRole('button', { name: 'Exporter la sélection en CSV' }).click();
        const item = await download;
        assert.equal(item.suggestedFilename(), 'smartenergy-consommation.csv');
        const csv = await fs.readFile(await item.path(), 'utf8');
        assert.equal(csv.trim().split(/\r?\n/).length, 6);
        assert.match(csv, /2019\/20;30382\.605/);
      }
      if (heading === 'Intelligence artificielle') {
        const slider = desktop.getByRole('slider');
        await slider.scrollIntoViewIfNeeded();
        for (let step = 0; step < 50; step++) await slider.press('PageUp');
        simulatedFill = Number(await slider.getAttribute('aria-valuenow'));
        assert(simulatedFill > 82.5, `Taux après déplacement du curseur : ${simulatedFill}`);
        // Streamlit synchronizes the keyboard slider value after a debounce.
        await desktop.waitForTimeout(700);
        await desktop.getByRole('button', { name: 'Analyser' }).click();
        await desktop.getByText(/Taux analysé/).waitFor();
        await desktop.getByText(/Taux hors de la plage historique/).waitFor();
      }
      const height = await desktop.locator('[data-testid="stMain"]').evaluate(node => node.scrollHeight);
      await desktop.setViewportSize({ width: 1440, height: Math.max(1000, height + 48) });
      await desktop.evaluate(() => document.fonts.ready);
      await desktop.screenshot({ path: path.join(screenshots, file), fullPage: true, animations: 'disabled' });
      results.push({ page: heading, plots, screenshot: file });
    }
    assert.deepEqual(errors, []);

    const mobile = await browser.newPage({ viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true });
    await mobile.goto(base);
    await mobile.getByRole('heading', { name: pages[0][0], exact: true }).waitFor();
    await mobile.getByText('Observations', { exact: true }).waitFor();
    function noOverflow(node) { return node.scrollWidth <= node.clientWidth + 2; }
    assert(await mobile.locator('[data-testid="stMain"]').evaluate(noOverflow));
    await mobile.screenshot({ path: path.join(screenshots, '08-mobile-390px.png'), animations: 'disabled' });
    const openSidebar = mobile.locator('[data-testid="stSidebarCollapsedControl"], [data-testid="stExpandSidebarButton"]').first();
    const sidebar = mobile.locator('[data-testid="stSidebar"]');
    for (const [heading, , plots, endHeading] of pages.slice(1)) {
      if (await sidebar.getAttribute('aria-expanded') !== 'true') await openSidebar.click();
      await sidebar.getByText(heading, { exact: true }).click();
      await mobile.getByRole('heading', { name: heading, exact: true }).waitFor();
      await mobile.getByRole('heading', { name: endHeading, exact: true }).waitFor();
      if (plots) await mobile.locator('[data-testid="stPlotlyChart"] .js-plotly-plot').first().waitFor();
      assert(await mobile.locator('[data-testid="stMain"]').evaluate(noOverflow), heading);
    }
    console.log(JSON.stringify({ test: 'playwright', pages: results, desktop_width: 1440, mobile_width: 390,
      mobile_pages: pages.map(([title]) => title), csv_download_rows: 5,
      interactive_fill_pct: simulatedFill, outside_observed_range: true }));
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
