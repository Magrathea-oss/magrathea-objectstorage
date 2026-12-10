import { chromium } from 'playwright-core'
const b = await chromium.launch()
for (const width of [360, 768, 1440]) {
  const ctx = await b.newContext({ viewport: { width, height: 800 } })
  const page = await ctx.newPage()
  await page.goto('http://127.0.0.1:4173/admin', { waitUntil: 'networkidle' })
  await page.waitForTimeout(200)
  // Hypothesis: make nav-sections full-width (stacked) so links flow horizontally across the full nav width
  await page.addStyleTag({ content: `
    .product-shell__nav-section { flex: 1 1 100% !important; }
    .product-shell__navigation ul { flex: 1 1 100% !important; }
    .product-shell__navigation li { flex: 0 1 auto !important; }
  ` })
  await page.waitForTimeout(200)
  const d = await page.evaluate(() => {
    const nav = document.querySelector('#primary-navigation')
    const header = document.querySelector('.product-shell__header')
    const sections = Array.from(document.querySelectorAll('.product-shell__nav-section'))
    const linkTops = Array.from(nav?.querySelectorAll('a') ?? []).map(a => Math.round(a.getBoundingClientRect().top))
    return {
      headerH: Math.round(header.getBoundingClientRect().height),
      linkCount: nav?.querySelectorAll('a').length,
      linkTops, distinctTops: new Set(linkTops).size,
      sections: sections.map(s => Math.round(s.getBoundingClientRect().x)),
      section0Distinct: (() => { const s0 = sections[0]; const l = Array.from(s0.querySelectorAll('a')); return { count: l.length, distinct: new Set(l.map(a => Math.round(a.getBoundingClientRect().top))).size } })(),
    }
  })
  console.log(width, JSON.stringify(d))
  await ctx.close()
}
await b.close()
