export type CloudTerm = { term_sk: string; term: string; comment_count: number; video_count: number; weight?: number }
export type PlacedTerm = CloudTerm & { x: number; y: number; width: number; height: number; fontSize: number; lines: string[] }
type Measure = (text: string, fontSize: number) => number

function wrap(text: string, size: number, maxWidth: number, measure: Measure) {
  const lines: string[] = []
  let line = ''
  for (const word of text.split(/\s+/)) {
    const next = line ? `${line} ${word}` : word
    if (line && measure(next, size) > maxWidth) { lines.push(line); line = word }
    else line = next
  }
  if (line) lines.push(line)
  return lines
}

export function layoutWordCloud(items: CloudTerm[], width: number, height: number, measure: Measure,
  options: { maximum?: number; fixedScale?: number } = {}) {
  const weight = (item: CloudTerm) => item.weight ?? item.comment_count
  const sorted = [...items].filter(item => Number.isFinite(weight(item)) && weight(item) > 0)
    .sort((a, b) => weight(b) - weight(a) || a.term.localeCompare(b.term, 'vi'))
  const max = options.maximum && options.maximum > 0 ? options.maximum : Math.max(1, ...sorted.map(weight))
  const candidates: { x: number; y: number; distance: number }[] = [{ x: width / 2, y: height / 2, distance: 0 }]
  for (let y = 12; y < height - 12; y += 6) {
    for (let x = 12; x < width - 12; x += 6) {
      const dx = Math.abs(x - width / 2) / width
      const dy = Math.abs(y - height / 2) / height
      candidates.push({ x, y, distance: Math.max(dx, dy) + (dx + dy) * 0.04 })
    }
  }
  candidates.sort((a, b) => a.distance - b.distance || a.y - b.y || a.x - b.x)
  let best: PlacedTerm[] = []
  // Every word uses the same scale, preserving frequency-to-font-size ordering.
  for (const scale of options.fixedScale ? [options.fixedScale] : [1, 0.88, 0.76, 0.64]) {
    const placed: PlacedTerm[] = []
    for (const item of sorted) {
      const fontSize = (16 + 42 * Math.sqrt(Math.min(1, weight(item) / max))) * scale
      const lines = wrap(item.term, fontSize, Math.max(1, Math.min(width - 32, width * 0.65)), measure)
      const boxWidth = Math.max(...lines.map(line => measure(line, fontSize)), 0) + 16
      const boxHeight = lines.length * fontSize * 1.28 + 12
      for (const candidate of candidates) {
        const x = candidate.x - boxWidth / 2
        const y = candidate.y - boxHeight / 2
        if (x < 8 || y < 8 || x + boxWidth > width - 8 || y + boxHeight > height - 8) continue
        if (placed.some(word => x < word.x + word.width && x + boxWidth > word.x && y < word.y + word.height && y + boxHeight > word.y)) continue
        placed.push({ ...item, x, y, width: boxWidth, height: boxHeight, fontSize, lines })
        break
      }
    }
    if (placed.length > best.length) best = placed
    if (placed.length === sorted.length) return placed
  }
  return best
}
