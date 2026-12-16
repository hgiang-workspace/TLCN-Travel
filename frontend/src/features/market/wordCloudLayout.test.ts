import { expect, it } from 'vitest'
import { layoutWordCloud } from './wordCloudLayout'

const items = [
  { term_sk: '1', term: 'đẹp', comment_count: 100, video_count: 20 },
  { term_sk: '2', term: 'giá chụp', comment_count: 40, video_count: 5 },
  { term_sk: '3', term: 'đường', comment_count: 10, video_count: 3 },
  { term_sk: '4', term: 'chùa', comment_count: 5, video_count: 2 },
]
const measure = (text: string, fontSize: number) => text.length * fontSize * 0.58

it('keeps larger frequencies in larger type with every label inside the rectangle', () => {
  const placed = layoutWordCloud(items, 640, 360, measure)
  expect(placed).toHaveLength(items.length)
  expect(placed[0].term).toBe('đẹp')
  for (let index = 0; index < placed.length; index++) {
    const word = placed[index]
    expect(word.x).toBeGreaterThanOrEqual(8)
    expect(word.y).toBeGreaterThanOrEqual(8)
    expect(word.x + word.width).toBeLessThanOrEqual(632)
    expect(word.y + word.height).toBeLessThanOrEqual(352)
    if (index > 0) expect(placed[index - 1].fontSize).toBeGreaterThan(word.fontSize)
    for (const other of placed.slice(index + 1)) {
      expect(word.x < other.x + other.width && word.x + word.width > other.x
        && word.y < other.y + other.height && word.y + word.height > other.y).toBe(false)
    }
  }
  expect(layoutWordCloud(items, 640, 360, measure)).toEqual(placed)
})

it('wraps a long phrase without changing its label, count or relative size mapping', () => {
  const phrase = { term_sk: 'phrase', term: 'nam mô a di đà phật', comment_count: 200, video_count: 89 }
  const placed = layoutWordCloud([phrase, ...items], 320, 360, measure)
  const result = placed.find(word => word.term_sk === 'phrase')!
  expect(result).toBeDefined()
  expect(result.lines.length).toBeGreaterThan(1)
  expect(result.lines.join(' ')).toBe(phrase.term)
  expect(result.comment_count).toBe(200)
  expect(result.fontSize).toBeGreaterThan(placed.find(word => word.term_sk === '1')!.fontSize)
})

it('uses an identical font scale for equal selected weights in unequal groups', () => {
  const a = { term_sk: 'a', term: 'giá vé', comment_count: 100, video_count: 20, weight: 0.1 }
  const b = { ...a, term_sk: 'b', comment_count: 10, video_count: 3 }
  const options = { maximum: 0.2, fixedScale: 0.85 }
  const left = layoutWordCloud([a], 360, 340, measure, options)
  const right = layoutWordCloud([b], 360, 340, measure, options)
  expect(left[0].fontSize).toBe(right[0].fontSize)
  expect(left[0].comment_count).toBe(100)
  expect(right[0].comment_count).toBe(10)
  expect(layoutWordCloud([{ ...a, weight: 0 }], 360, 340, measure, options)).toEqual([])
})
