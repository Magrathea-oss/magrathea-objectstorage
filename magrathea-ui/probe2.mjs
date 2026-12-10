import { chromium } from 'playwright-core'
const b = await chromium.launch()
for (const width of [360, 768, 1440]) {
  const ctx = await b.newContext({ viewport: { width, height: 800 } })
  const page = await ctx.newPage()
  await page.goto('http://127.0.0.1:4173/admin', { waitUntil: 'networkidle' })
  await page.waitForTimeout(300)
  const d = await page.evaluate(() => {
    const nav = document.querySelector('#primary-navigation')
    const ul = nav?.querySelector('ul')
    const section = nav?.querySelector('.product-shell__nav-section')
    const g = (el) => el ? getComputedStyle(el) : null
    const ulStyle = g(ul)
    const li0 = ul?.querySelector('li')
    const liStyle = g(li0)
    return {
      navW: nav?.getBoundingClientRect().width,
      ulW: ul?.getBoundingClientRect().width,
      ulDisplay: ulStyle?.display, ulFlexDirection: ulStyle?.flexDirection, ulWrap: ulStyle?.flexWrap,
      liDisplay: liStyle?.display, liFlex: liStyle?.flex, liWidth: li0?.getBoundingClientRect().width,
      sectionW: section?.getBoundingClientRect().width,
      sectionDisplay: g(section)?.display,
      navFlexDirection: g(nav)?.flexDirection,
      liCount: ul?.querySelectorAll('li').length,
    }
  })
  console.log(width, JSON.stringify(d))
  await page.screenshot({ path: `/tmp/shot-${width}.png`, fullPage: true })
  await ctx.close()
}
await b.close()
