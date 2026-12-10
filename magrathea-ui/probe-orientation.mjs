import { chromium } from 'playwright-core'
const b = await chromium.launch()
for (const width of [360, 768, 1440]) {
  const ctx = await b.newContext({ viewport: { width, height: 800 } })
  const page = await ctx.newPage()
  await page.goto('http://127.0.0.1:4173/admin/storage-policies', { waitUntil: 'networkidle' })
  await page.waitForTimeout(200)
  // Mirror the e2e REQ-ADMIN-013/021 computed-orientation probe exactly.
  const orientation = await page.evaluate(() => {
    const nav = document.querySelector('#primary-navigation')
    const sections = Array.from(nav?.querySelectorAll('.product-shell__nav-section') ?? [])
    const sectionRows = sections.map((section) => {
      const links = Array.from(section.querySelectorAll('a'))
      const tops = links.map((a) => Math.round(a.getBoundingClientRect().top))
      return { count: links.length, distinct: new Set(tops).size }
    })
    const header = document.querySelector('.product-shell__header')
    const headerInner = document.querySelector('.product-shell__header-inner')
    const style = (el) => (el ? getComputedStyle(el) : null)
    return {
      navDisplay: style(nav)?.display,
      sectionDisplay: style(sections[0] ?? null)?.display,
      listDisplay: style(sections[0]?.querySelector('ul') ?? null)?.display,
      headerInnerDisplay: style(headerInner)?.display,
      headerInnerMinHeight: style(headerInner)?.minHeight,
      headerHeight: header ? Math.round(header.getBoundingClientRect().height) : null,
      sectionRows,
      overflow: { viewport: window.innerWidth, document: document.documentElement.scrollWidth, body: document.body.scrollWidth },
    }
  })
  const section0 = orientation.sectionRows[0]
  const pass =
    orientation.navDisplay === 'flex' &&
    orientation.sectionDisplay === 'flex' &&
    orientation.listDisplay === 'flex' &&
    orientation.headerInnerDisplay === 'flex' &&
    Number.parseFloat(orientation.headerInnerMinHeight ?? '0') < 100 &&
    orientation.headerHeight < 500 &&
    orientation.sectionRows.some((row) => row.distinct < row.count) &&
    orientation.overflow.document <= orientation.overflow.viewport &&
    orientation.overflow.body <= orientation.overflow.viewport
  console.log(width, JSON.stringify({ ...orientation, section0, pass }))
  await ctx.close()
}
await b.close()
