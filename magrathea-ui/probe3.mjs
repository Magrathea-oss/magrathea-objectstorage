import { chromium } from 'playwright-core'
const b = await chromium.launch()
const ctx = await b.newContext({ viewport: { width: 1440, height: 900 } })
const page = await ctx.newPage()
await page.goto('http://127.0.0.1:4173/admin', { waitUntil: 'networkidle' })
await page.waitForTimeout(300)
const d = await page.evaluate(() => {
  const nav = document.querySelector('#primary-navigation')
  const section = nav?.querySelector('.product-shell__nav-section')
  const ul = section?.querySelector('ul')
  const lis = Array.from(ul?.querySelectorAll('li') ?? [])
  const links = Array.from(section?.querySelectorAll('a') ?? [])
  return {
    nav: nav ? { w: nav.getBoundingClientRect().width, h: nav.getBoundingClientRect().height, y: nav.getBoundingClientRect().top } : null,
    section: section ? { w: section.getBoundingClientRect().width, h: section.getBoundingClientRect().height, y: section.getBoundingClientRect().top } : null,
    ul: ul ? { w: ul.getBoundingClientRect().width, h: ul.getBoundingClientRect().height, y: ul.getBoundingClientRect().top } : null,
    lis: lis.map(li => ({ w: li.getBoundingClientRect().width, y: Math.round(li.getBoundingClientRect().top), x: Math.round(li.getBoundingClientRect().x) })),
    links: links.map(a => ({ w: a.getBoundingClientRect().width, y: Math.round(a.getBoundingClientRect().top), x: Math.round(a.getBoundingClientRect().x) })),
    ulDisplay: ul ? getComputedStyle(ul).display : null,
    ulFlexDir: ul ? getComputedStyle(ul).flexDirection : null,
  }
})
console.log(JSON.stringify(d, null, 1))
await b.close()
