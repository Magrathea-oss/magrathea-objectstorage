import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { describe, expect, it } from 'vitest'
import { brandTokenSlots, defaultBrandTokens } from '../src'

const theme = readFileSync(resolve(process.cwd(), 'packages/product-shell/src/theme.css'), 'utf8')
const productShell = readFileSync(resolve(process.cwd(), 'packages/product-shell/src/components/ProductShell.vue'), 'utf8')

function relativeLuminance(hex: string): number {
  const channels = [1, 3, 5]
    .map((offset) => Number.parseInt(hex.slice(offset, offset + 2), 16) / 255)
    .map((channel) => channel <= 0.04045
      ? channel / 12.92
      : ((channel + 0.055) / 1.055) ** 2.4)
  return 0.2126 * channels[0] + 0.7152 * channels[1] + 0.0722 * channels[2]
}

function contrastRatio(foreground: string, background: string): number {
  const [lighter, darker] = [relativeLuminance(foreground), relativeLuminance(background)]
    .sort((left, right) => right - left)
  return (lighter + 0.05) / (darker + 0.05)
}

describe('default shell visual contract', () => {
  it('defines each semantic token family required by the shell specification', () => {
    for (const token of [
      '--shell-brand',
      '--shell-surface',
      '--shell-text',
      '--shell-font-sans',
      '--shell-space-4',
      '--shell-shadow',
      '--shell-motion-normal',
      '--shell-focus-ring',
      '--shell-breakpoint-compact',
    ]) expect(theme).toContain(token)
  })

  it('documents only the four supported branding override slots and keeps CSS defaults aligned', () => {
    expect(brandTokenSlots).toEqual([
      '--shell-brand-strong', '--shell-brand', '--shell-brand-accent', '--shell-brand-soft',
    ])
    for (const slot of brandTokenSlots) expect(theme).toContain(`${slot}: ${defaultBrandTokens[slot]};`)
  })

  it('retains visible focus and removes non-essential motion for user preferences', () => {
    expect(theme).toContain(':focus-visible')
    expect(theme).toContain('@media (forced-colors: active)')
    expect(theme).toContain('@media (prefers-reduced-motion: reduce)')
    expect(productShell).toContain('@media (forced-colors: active)')
    expect(productShell).toContain('@media (prefers-reduced-motion: reduce)')
  })

  it('supports controlled light, dark, and system appearance without fonts or network assets', () => {
    expect(theme).toContain("[data-appearance='dark']")
    expect(theme).toContain("[data-appearance='system']")
    expect(theme).toContain('@media (prefers-color-scheme: dark)')
    expect(theme).not.toMatch(/@import|url\(/)
    expect(productShell).toContain(':data-appearance="appearance"')
  })

  it('uses restrained Magrathea night depth and semantic accents rather than low-contrast glass', () => {
    expect(theme).toContain('--shell-inverse-surface: #08282d')
    expect(theme).toContain('--shell-accent-violet')
    expect(theme).toContain('--shell-accent-teal')
    expect(theme).toContain('--shell-accent-orange')
    expect(productShell).toContain('var(--shell-night)')
    expect(productShell).not.toContain('backdrop-filter')
  })

  it('maps dark appearance and global chrome to pale chromatic copy rather than gray on near-black', () => {
    for (const token of [
      '--shell-surface-canvas: #041a1f',
      '--shell-surface: #08282d',
      '--shell-surface-raised: #123a3e',
      '--shell-surface-subtle: #173f43',
      '--shell-text: #f2faf7',
      '--shell-text-muted: #d5e7e3',
      '--shell-border: #3d6163',
      '--shell-border-strong: #68898a',
      '--shell-night-muted: #d5e7e3',
    ]) expect(theme).toContain(token)
    expect(theme).not.toContain('#0d1320')
    expect(theme).not.toContain('#b3bdcb')
    for (const background of ['#041a1f', '#08282d', '#123a3e', '#173f43']) {
      expect(contrastRatio('#f2faf7', background)).toBeGreaterThanOrEqual(7)
      expect(contrastRatio('#d5e7e3', background)).toBeGreaterThanOrEqual(7)
    }
    expect(productShell).toMatch(/\.product-shell__header \{[^}]*color: var\(--shell-night-ink\)/)
    expect(productShell).toMatch(/\.product-shell__navigation a \{[^}]*color: var\(--shell-night-ink\)/)
    expect(productShell).toMatch(/\.product-shell__nav-icon \{[^}]*color: var\(--shell-night-ink\)/)
    expect(productShell).toMatch(/\.product-shell__control \{[^}]*color: var\(--shell-night-ink\)/)
    expect(productShell).not.toMatch(/product-shell__(?:navigation a|nav-icon|control)[^}]*shell-inverse-muted/)
  })

  it('wires the night chrome and active-navigation accents to adopted tokens with no legacy purple', () => {
    expect(productShell).toContain('var(--shell-night)')
    expect(productShell).toContain('var(--shell-accent-violet)')
    expect(productShell).not.toContain('background: #101725')
    expect(productShell).not.toContain('rgb(128 103 220')
    expect(productShell).not.toContain('#8b72e6')
    expect(productShell).not.toContain('#2b2750')
    expect(productShell).not.toContain('#5d4dac')
    expect(productShell).not.toContain('#553bb2')
    expect(productShell).not.toContain('#7357d9')
  })

  it('defines a compact two-level global-bar layout with an unframed logo and no sidebar', () => {
    expect(productShell).toContain('overflow-x: clip')
    expect(productShell).toContain('.product-shell__header')
    expect(productShell).toContain('.product-shell__navigation')
    expect(productShell).toContain('.product-shell__section-navigation')
    expect(productShell).toMatch(/\.product-shell__header \{[^}]*\bposition: relative\b/)
    expect(productShell).toMatch(/\.product-shell__header-inner \{[^}]*\bmin-height: 3rem\b/)
    expect(productShell).toMatch(/\.product-shell__navigation a \{[^}]*\bwhite-space: nowrap\b/)
    expect(productShell).toMatch(/\.product-shell__section-navigation a \{[^}]*\bwhite-space: nowrap\b/)
    const logoRule = productShell.match(/\.product-shell__logo \{([^}]*)\}/)
    expect(logoRule).toBeTruthy()
    expect(logoRule![1]).not.toMatch(/background|border|border-radius|box-shadow/)
    expect(productShell).not.toContain('position: sticky')
    expect(productShell).not.toContain('width: min(20rem, 88vw)')
    expect(productShell).not.toContain('visibility: hidden')
    expect(productShell).not.toContain('visibility: visible')
  })
})
