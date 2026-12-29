/**
 * Pure zero-dependency ISO/IEC 18004 QR Code (Byte mode, ECC Level L, Versions 1..14)
 * SVG generator for offline LAN Share Links. Makes zero external network calls.
 */

interface QrVersionSpec {
  readonly version: number
  readonly totalCodewords: number
  readonly ecCodewordsPerBlock: number
  readonly blocksGroup1: number
  readonly dataPerBlockGroup1: number
  readonly blocksGroup2: number
  readonly dataPerBlockGroup2: number
  readonly alignmentCenters: readonly number[]
}

// ISO/IEC 18004 Table 9 (Error Correction Level L, Versions 1..14, up to 458 UTF-8 bytes)
const VERSION_SPECS: readonly QrVersionSpec[] = [
  { version: 1, totalCodewords: 26, ecCodewordsPerBlock: 7, blocksGroup1: 1, dataPerBlockGroup1: 19, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [] },
  { version: 2, totalCodewords: 44, ecCodewordsPerBlock: 10, blocksGroup1: 1, dataPerBlockGroup1: 34, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 18] },
  { version: 3, totalCodewords: 70, ecCodewordsPerBlock: 15, blocksGroup1: 1, dataPerBlockGroup1: 55, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 22] },
  { version: 4, totalCodewords: 100, ecCodewordsPerBlock: 20, blocksGroup1: 1, dataPerBlockGroup1: 80, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 26] },
  { version: 5, totalCodewords: 134, ecCodewordsPerBlock: 26, blocksGroup1: 1, dataPerBlockGroup1: 108, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 30] },
  { version: 6, totalCodewords: 172, ecCodewordsPerBlock: 18, blocksGroup1: 2, dataPerBlockGroup1: 68, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 34] },
  { version: 7, totalCodewords: 196, ecCodewordsPerBlock: 20, blocksGroup1: 2, dataPerBlockGroup1: 78, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 22, 38] },
  { version: 8, totalCodewords: 242, ecCodewordsPerBlock: 24, blocksGroup1: 2, dataPerBlockGroup1: 97, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 24, 42] },
  { version: 9, totalCodewords: 292, ecCodewordsPerBlock: 30, blocksGroup1: 2, dataPerBlockGroup1: 116, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 26, 46] },
  { version: 10, totalCodewords: 346, ecCodewordsPerBlock: 18, blocksGroup1: 2, dataPerBlockGroup1: 68, blocksGroup2: 2, dataPerBlockGroup2: 69, alignmentCenters: [6, 28, 50] },
  { version: 11, totalCodewords: 404, ecCodewordsPerBlock: 20, blocksGroup1: 4, dataPerBlockGroup1: 81, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 30, 54] },
  { version: 12, totalCodewords: 466, ecCodewordsPerBlock: 24, blocksGroup1: 2, dataPerBlockGroup1: 92, blocksGroup2: 2, dataPerBlockGroup2: 93, alignmentCenters: [6, 32, 58] },
  { version: 13, totalCodewords: 532, ecCodewordsPerBlock: 26, blocksGroup1: 4, dataPerBlockGroup1: 107, blocksGroup2: 0, dataPerBlockGroup2: 0, alignmentCenters: [6, 34, 62] },
  { version: 14, totalCodewords: 581, ecCodewordsPerBlock: 30, blocksGroup1: 3, dataPerBlockGroup1: 115, blocksGroup2: 1, dataPerBlockGroup2: 116, alignmentCenters: [6, 26, 46, 66] },
]

// GF(256) with primitive polynomial x^8 + x^4 + x^3 + x^2 + 1 (0x11d)
const GF_EXP = new Uint8Array(512)
const GF_LOG = new Uint8Array(256)
;(() => {
  let x = 1
  for (let i = 0; i < 255; i += 1) {
    GF_EXP[i] = x
    GF_LOG[x] = i
    x <<= 1
    if (x & 0x100) x ^= 0x11d
  }
  for (let i = 255; i < 512; i += 1) {
    GF_EXP[i] = GF_EXP[i - 255]!
  }
})()

function gfMul(a: number, b: number): number {
  if (a === 0 || b === 0) return 0
  return GF_EXP[GF_LOG[a]! + GF_LOG[b]!]!
}

function rsGeneratorPoly(degree: number): Uint8Array {
  let poly = new Uint8Array([1])
  for (let i = 0; i < degree; i += 1) {
    const next = new Uint8Array(poly.length + 1)
    const root = GF_EXP[i]!
    for (let j = 0; j < poly.length; j += 1) {
      next[j] ^= poly[j]!
      next[j + 1] ^= gfMul(poly[j]!, root)
    }
    poly = next
  }
  return poly
}

function rsRemainder(data: Uint8Array, ecLen: number): Uint8Array {
  const gen = rsGeneratorPoly(ecLen)
  const rem = new Uint8Array(ecLen)
  for (const byte of data) {
    const factor = byte ^ rem[0]!
    rem.copyWithin(0, 1)
    rem[ecLen - 1] = 0
    for (let j = 0; j < ecLen; j += 1) {
      rem[j] ^= gfMul(gen[j + 1]!, factor)
    }
  }
  return rem
}

function selectSpec(byteLength: number): QrVersionSpec {
  for (const spec of VERSION_SPECS) {
    const dataCapacity =
      spec.blocksGroup1 * spec.dataPerBlockGroup1 + spec.blocksGroup2 * spec.dataPerBlockGroup2
    const headerBytes = spec.version <= 9 ? 2 : 3
    if (byteLength + headerBytes <= dataCapacity) return spec
  }
  throw new RangeError(`Payload too long for inline QR Code (${byteLength} bytes)`)
}

function encodeCodewords(payload: Uint8Array, spec: QrVersionSpec): Uint8Array {
  const dataCapacity =
    spec.blocksGroup1 * spec.dataPerBlockGroup1 + spec.blocksGroup2 * spec.dataPerBlockGroup2
  const bits: number[] = []
  const pushBits = (val: number, len: number) => {
    for (let i = len - 1; i >= 0; i -= 1) bits.push((val >>> i) & 1)
  }

  // Byte mode indicator (0100) + character count (8 bits for v1..9, 16 bits for v10+)
  pushBits(0b0100, 4)
  pushBits(payload.length, spec.version <= 9 ? 8 : 16)
  for (const b of payload) pushBits(b, 8)

  const maxBits = dataCapacity * 8
  const terminator = Math.min(4, maxBits - bits.length)
  pushBits(0, terminator)
  while (bits.length % 8 !== 0) bits.push(0)

  const dataBytes = new Uint8Array(dataCapacity)
  const byteCount = bits.length / 8
  for (let i = 0; i < byteCount; i += 1) {
    let val = 0
    for (let b = 0; b < 8; b += 1) val = (val << 1) | bits[i * 8 + b]!
    dataBytes[i] = val
  }
  const pads = [0xec, 0x11]
  for (let i = byteCount; i < dataCapacity; i += 1) {
    dataBytes[i] = pads[(i - byteCount) % 2]!
  }

  // Split into blocks and compute Reed-Solomon EC blocks
  const dataBlocks: Uint8Array[] = []
  const ecBlocks: Uint8Array[] = []
  let offset = 0
  for (let i = 0; i < spec.blocksGroup1; i += 1) {
    const block = dataBytes.subarray(offset, offset + spec.dataPerBlockGroup1)
    offset += spec.dataPerBlockGroup1
    dataBlocks.push(block)
    ecBlocks.push(rsRemainder(block, spec.ecCodewordsPerBlock))
  }
  for (let i = 0; i < spec.blocksGroup2; i += 1) {
    const block = dataBytes.subarray(offset, offset + spec.dataPerBlockGroup2)
    offset += spec.dataPerBlockGroup2
    dataBlocks.push(block)
    ecBlocks.push(rsRemainder(block, spec.ecCodewordsPerBlock))
  }

  // Interleave data codewords, then EC codewords
  const result = new Uint8Array(spec.totalCodewords)
  let outIdx = 0
  const maxDataLen = Math.max(spec.dataPerBlockGroup1, spec.dataPerBlockGroup2)
  for (let col = 0; col < maxDataLen; col += 1) {
    for (const block of dataBlocks) {
      if (col < block.length) result[outIdx++] = block[col]!
    }
  }
  for (let col = 0; col < spec.ecCodewordsPerBlock; col += 1) {
    for (const block of ecBlocks) {
      result[outIdx++] = block[col]!
    }
  }
  return result
}

function bchFormatBits(eclBits: number, mask: number): number {
  const data = (eclBits << 3) | mask
  let rem = data << 10
  for (let i = 14; i >= 10; i -= 1) {
    if ((rem >>> i) & 1) rem ^= 0x537 << (i - 10)
  }
  return ((data << 10) | rem) ^ 0x5412
}

function bchVersionBits(version: number): number {
  let rem = version << 12
  for (let i = 17; i >= 12; i -= 1) {
    if ((rem >>> i) & 1) rem ^= 0x1f25 << (i - 12)
  }
  return (version << 12) | rem
}

export function buildQrMatrix(text: string): readonly (readonly boolean[])[] {
  const payload = new TextEncoder().encode(text)
  const spec = selectSpec(payload.length)
  const codewords = encodeCodewords(payload, spec)
  const size = spec.version * 4 + 17

  const modules: boolean[][] = Array.from({ length: size }, () => Array<boolean>(size).fill(false))
  const isFunc: boolean[][] = Array.from({ length: size }, () => Array<boolean>(size).fill(false))

  const setFunc = (r: number, c: number, dark: boolean) => {
    if (r < 0 || c < 0 || r >= size || c >= size) return
    modules[r]![c] = dark
    isFunc[r]![c] = true
  }

  // Finder patterns + separators
  const drawFinder = (top: number, left: number) => {
    for (let dr = -1; dr <= 7; dr += 1) {
      for (let dc = -1; dc <= 7; dc += 1) {
        const inOuter = dr >= 0 && dr <= 6 && dc >= 0 && dc <= 6
        const onBorder = dr === 0 || dr === 6 || dc === 0 || dc === 6
        const inCenter = dr >= 2 && dr <= 4 && dc >= 2 && dc <= 4
        setFunc(top + dr, left + dc, inOuter && (onBorder || inCenter))
      }
    }
  }
  drawFinder(0, 0)
  drawFinder(0, size - 7)
  drawFinder(size - 7, 0)

  // Timing patterns
  for (let i = 8; i < size - 8; i += 1) {
    setFunc(6, i, i % 2 === 0)
    setFunc(i, 6, i % 2 === 0)
  }

  // Alignment patterns
  const centers = spec.alignmentCenters
  for (let i = 0; i < centers.length; i += 1) {
    for (let j = 0; j < centers.length; j += 1) {
      if ((i === 0 && j === 0) || (i === 0 && j === centers.length - 1) || (i === centers.length - 1 && j === 0)) {
        continue
      }
      const cr = centers[i]!
      const cc = centers[j]!
      for (let dr = -2; dr <= 2; dr += 1) {
        for (let dc = -2; dc <= 2; dc += 1) {
          setFunc(cr + dr, cc + dc, Math.max(Math.abs(dr), Math.abs(dc)) !== 1)
        }
      }
    }
  }

  // Dark module & reserve format/version areas
  setFunc(size - 8, 8, true)
  for (let i = 0; i <= 8; i += 1) {
    if (!isFunc[8]![i]) setFunc(8, i, false)
    if (!isFunc[i]![8]) setFunc(i, 8, false)
  }
  for (let i = 0; i < 8; i += 1) {
    if (!isFunc[8]![size - 1 - i]) setFunc(8, size - 1 - i, false)
    if (!isFunc[size - 1 - i]![8]) setFunc(size - 1 - i, 8, false)
  }
  if (spec.version >= 7) {
    const vBits = bchVersionBits(spec.version)
    for (let i = 0; i < 18; i += 1) {
      const bit = ((vBits >>> i) & 1) === 1
      const a = size - 11 + (i % 3)
      const b = Math.floor(i / 3)
      setFunc(b, a, bit)
      setFunc(a, b, bit)
    }
  }

  // Zig-zag codeword placement
  let bitIdx = 0
  const totalBits = codewords.length * 8
  for (let right = size - 1; right >= 1; right -= 2) {
    if (right === 6) right = 5
    const upward = ((size - 1 - right) & 2) === 0
    for (let vert = 0; vert < size; vert += 1) {
      const r = upward ? size - 1 - vert : vert
      for (let j = 0; j < 2; j += 1) {
        const c = right - j
        if (!isFunc[r]![c]) {
          let dark = false
          if (bitIdx < totalBits) {
            dark = ((codewords[bitIdx >>> 3]! >>> (7 - (bitIdx & 7))) & 1) === 1
            bitIdx += 1
          }
          modules[r]![c] = dark
        }
      }
    }
  }

  // Apply mask 0 ((r + c) % 2 === 0) and write format bits (Level L = 0b01)
  const mask = 0
  for (let r = 0; r < size; r += 1) {
    for (let c = 0; c < size; c += 1) {
      if (!isFunc[r]![c] && (r + c) % 2 === 0) {
        modules[r]![c] = !modules[r]![c]
      }
    }
  }

  const fmt = bchFormatBits(0b01, mask)
  const fmtBit = (i: number) => ((fmt >>> i) & 1) === 1
  for (let i = 0; i <= 5; i += 1) modules[8]![i] = fmtBit(i)
  modules[8]![7] = fmtBit(6)
  modules[8]![8] = fmtBit(7)
  modules[7]![8] = fmtBit(8)
  for (let i = 9; i < 15; i += 1) modules[14 - i]![8] = fmtBit(i)
  for (let i = 0; i < 8; i += 1) modules[8]![size - 1 - i] = fmtBit(i)
  for (let i = 8; i < 15; i += 1) modules[size - 15 + i]![8] = fmtBit(i)

  return modules
}

export function encodeQrSvg(text: string, margin = 3): string {
  const matrix = buildQrMatrix(text)
  const n = matrix.length
  const total = n + margin * 2
  let path = ''
  for (let r = 0; r < n; r += 1) {
    for (let c = 0; c < n; c += 1) {
      if (matrix[r]![c]) {
        path += `M${c + margin},${r + margin}h1v1h-1z`
      }
    }
  }
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${total} ${total}" shape-rendering="crispEdges" role="img" aria-label="QR Code for Share Link"><rect width="${total}" height="${total}" fill="#ffffff" rx="2"/><path d="${path}" fill="#041a1f"/></svg>`
}
