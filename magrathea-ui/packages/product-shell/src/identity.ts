import type {
  BrandTokenOverrides,
  BrandTokenSlot,
  ProductIdentity,
  ProductShellConfiguration,
} from './contracts'

export const defaultProductIdentity: Readonly<ProductIdentity> = Object.freeze({
  name: 'Magrathea',
  accessibleName: 'Magrathea',
  mark: 'M',
})

export const brandTokenSlots: readonly BrandTokenSlot[] = Object.freeze([
  '--shell-brand-strong',
  '--shell-brand',
  '--shell-brand-accent',
  '--shell-brand-soft',
])

export const defaultBrandTokens: Readonly<Record<BrandTokenSlot, string>> = Object.freeze({
  '--shell-brand-strong': '#075f59',
  '--shell-brand': '#0c776e',
  '--shell-brand-accent': '#b66c15',
  '--shell-brand-soft': '#d9f0eb',
})

export function resolveProductIdentity(
  configuration: Pick<ProductShellConfiguration, 'identity' | 'brand'> = {},
): Readonly<ProductIdentity> {
  const override = configuration.identity ?? configuration.brand
  const name = override?.name?.trim() || defaultProductIdentity.name
  const logoUrl = override?.logoUrl?.trim()
  return Object.freeze({
    name,
    accessibleName: override?.accessibleName?.trim() || name,
    mark: override?.mark?.trim() || defaultProductIdentity.mark,
    ...(logoUrl ? { logoUrl } : {}),
  })
}

/** Emits only explicit overrides so CSS light/dark defaults remain appearance-adaptive. */
export function resolveBrandTokens(overrides: BrandTokenOverrides = {}): BrandTokenOverrides {
  return Object.freeze(Object.fromEntries(
    brandTokenSlots.flatMap((slot) => {
      const value = overrides[slot]?.trim()
      return value ? [[slot, value]] : []
    }),
  ) as Partial<Record<BrandTokenSlot, string>>)
}
