import { chromium } from 'playwright-core'
const b = await chromium.launch()
const ctx = await b.newContext({ viewport: { width: 1440, height: 900 } })
const page = await ctx.newPage()
await page.goto('http://127.0.0.1:4173/admin', { waitUntil: 'networkidle' })
await page.waitForTimeout(300)
// Compute per-link geometry across ALL sections to see the full arrangement
const d = await page.evaluate(() => {
  const sections = Array.from(document.querySelectorAll('.product-shell__nav-section'))
  return sections.map((s, i) => {
    const links = Array.from(s.querySelectorAll('a'))
    return {
      section: i,
      heading: s.querySelector('h2')?.textContent,
      x: Math.round(s.getBoundingClientRect().x),
      w: Math.round(s.getBoundingClientRect().width),
      links: links.map(a => ({ label: a.textContent.trim().slice(0,20), x: Math.round(a.getBoundingClientRect().x), y: Math.round(a.getBoundingClientRect().top), w: Math.round(a.getBoundingClientRect().width) })),
    }
  })
})
console.log(JSON.stringify(d, null, 1))
await b.close()
