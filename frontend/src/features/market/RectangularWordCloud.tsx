import { useEffect, useRef, useState } from 'react'
import { layoutWordCloud } from './wordCloudLayout'
import type { CloudTerm, PlacedTerm } from './wordCloudLayout'
import { formatCount } from '../../shared/format'

const colors = ['#287b73', '#5666a4', '#a16d25', '#9b5477', '#467946']

export function RectangularWordCloud({ items, selectedId, onSelect, maximum, fixedScale, valueLabel, formatWeight, height: requestedHeight, colorForTerm }: {
  items: CloudTerm[]; selectedId?: string; onSelect: (id: string) => void
  maximum?: number; fixedScale?: number; valueLabel?: string; formatWeight?: (value: number) => string
  height?: number; colorForTerm?: (term: CloudTerm) => string
}) {
  const container = useRef<HTMLDivElement>(null)
  const [frame, setFrame] = useState({ width: 600, height: 340, words: [] as PlacedTerm[], ready: false })
  const [hovered, setHovered] = useState<string | null>(null)
  const focused = items.find(item => item.term_sk === hovered)
  useEffect(() => {
    const element = container.current
    if (!element) return
    let disposed = false
    let scheduled = 0
    const draw = () => {
      if (disposed) return
      const width = element.getBoundingClientRect().width
      if (width <= 0) return
      const height = requestedHeight ?? Math.max(300, Math.min(440, width * 0.6))
      const context = document.createElement('canvas').getContext('2d')
      if (!context) { setFrame({ width, height, words: [], ready: true }); return }
      const family = window.getComputedStyle(element).fontFamily || 'sans-serif'
      const words = layoutWordCloud(items, width, height, (text, size) => {
        context.font = `600 ${size}px ${family}`
        return context.measureText(text).width
      }, { maximum, fixedScale })
      setFrame({ width, height, words, ready: true })
    }
    const schedule = () => {
      if (disposed) return
      window.cancelAnimationFrame(scheduled)
      scheduled = window.requestAnimationFrame(draw)
    }
    draw()
    const observer = new ResizeObserver(schedule)
    observer.observe(element)
    void document.fonts?.ready.then(schedule)
    return () => { disposed = true; window.cancelAnimationFrame(scheduled); observer.disconnect() }
  }, [items, maximum, fixedScale, requestedHeight])

  return <div className="mt-4">
    <div ref={container} className="wc-cloud-frame relative min-w-0 overflow-hidden rounded-2xl border border-line" style={{ height: frame.height }}>
      {focused && <div className="wc-cloud-tooltip" role="tooltip"><strong>{focused.term}</strong><span>{formatCount(focused.comment_count)} bình luận · {formatCount(focused.video_count)} video</span>{formatWeight && <span>{valueLabel}: {formatWeight(focused.weight ?? focused.comment_count)}</span>}<small>Bấm để ghim và đọc ngữ cảnh</small></div>}
      <svg className="block h-full w-full" viewBox={`0 0 ${frame.width} ${frame.height}`} role="group" aria-label={`Word cloud theo ${valueLabel ?? 'số bình luận chứa từ'}`}>
        {frame.words.map(word => <g key={word.term_sk} role="button" tabIndex={0} aria-pressed={selectedId === word.term_sk}
          aria-label={`${word.term}: ${formatCount(word.comment_count)} bình luận, ${formatCount(word.video_count)} video`}
          className="group cursor-pointer outline-none" onClick={() => onSelect(word.term_sk)}
          onPointerEnter={() => setHovered(word.term_sk)} onPointerLeave={() => setHovered(null)}
          onFocus={() => setHovered(word.term_sk)} onBlur={() => setHovered(null)}
          onKeyDown={event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); onSelect(word.term_sk) } }}>
          <title>{word.term}: {formatCount(word.comment_count)} bình luận · {formatCount(word.video_count)} video</title>
          <rect x={word.x} y={word.y} width={word.width} height={word.height} rx={7}
            fill={selectedId === word.term_sk ? '#e1eee9' : 'transparent'} stroke={selectedId === word.term_sk ? '#33857c' : 'transparent'}
            className="group-hover:stroke-brand group-focus:stroke-brand" />
          <text x={word.x + word.width / 2} textAnchor="middle" dominantBaseline="middle" fill={colorForTerm?.(word) ?? colors[Array.from(word.term).reduce((sum, ch) => sum + ch.codePointAt(0)!, 0) % colors.length]} fontSize={word.fontSize} fontWeight={600} pointerEvents="none">
            {word.lines.map((line, lineIndex) => <tspan key={lineIndex} x={word.x + word.width / 2}
              y={word.y + word.height / 2 + (lineIndex - (word.lines.length - 1) / 2) * word.fontSize * 1.28}>{line}</tspan>)}
          </text>
        </g>)}
      </svg>
    </div>
    {!frame.ready && <p role="status" className="mt-2 text-xs text-muted">Đang sắp xếp từ…</p>}
    {frame.ready && frame.words.length < items.length && <p className="mt-2 text-xs text-muted">Khung hiện {frame.words.length}/{items.length} từ vừa kích thước. Xem toàn bộ từ trong bảng số liệu bên dưới.</p>}
  </div>
}
