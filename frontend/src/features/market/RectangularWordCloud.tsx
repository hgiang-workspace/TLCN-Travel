import { useEffect, useRef, useState } from 'react'
import { layoutWordCloud } from './wordCloudLayout'
import type { CloudTerm, PlacedTerm } from './wordCloudLayout'
import { formatCount } from '../../shared/format'

const colors = ['#287b73', '#5666a4', '#a16d25', '#9b5477', '#467946']

export function RectangularWordCloud({ items, selectedId, onSelect }: {
  items: CloudTerm[]; selectedId?: string; onSelect: (id: string) => void
}) {
  const container = useRef<HTMLDivElement>(null)
  const [frame, setFrame] = useState({ width: 600, height: 340, words: [] as PlacedTerm[], ready: false })
  useEffect(() => {
    const element = container.current
    if (!element) return
    let disposed = false
    let scheduled = 0
    const draw = () => {
      if (disposed) return
      const width = element.getBoundingClientRect().width
      if (width <= 0) return
      const height = Math.max(300, Math.min(440, width * 0.6))
      const context = document.createElement('canvas').getContext('2d')
      if (!context) { setFrame({ width, height, words: [], ready: true }); return }
      const family = window.getComputedStyle(element).fontFamily || 'sans-serif'
      const words = layoutWordCloud(items, width, height, (text, size) => {
        context.font = `600 ${size}px ${family}`
        return context.measureText(text).width
      })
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
  }, [items])

  return <div className="mt-4">
    <div ref={container} className="min-w-0 overflow-hidden rounded-2xl border border-line bg-slate-50" style={{ height: frame.height }}>
      <svg className="block h-full w-full" viewBox={`0 0 ${frame.width} ${frame.height}`} role="group" aria-label="Word cloud hình chữ nhật theo số bình luận chứa từ">
        {frame.words.map((word, index) => <g key={word.term_sk} role="button" tabIndex={0} aria-pressed={selectedId === word.term_sk}
          aria-label={`${word.term}: ${formatCount(word.comment_count)} bình luận, ${formatCount(word.video_count)} video`}
          className="group cursor-pointer outline-none" onClick={() => onSelect(word.term_sk)}
          onKeyDown={event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); onSelect(word.term_sk) } }}>
          <title>{word.term}: {formatCount(word.comment_count)} bình luận · {formatCount(word.video_count)} video</title>
          <rect x={word.x} y={word.y} width={word.width} height={word.height} rx={7}
            fill={selectedId === word.term_sk ? '#e1eee9' : 'transparent'} stroke={selectedId === word.term_sk ? '#33857c' : 'transparent'}
            className="group-hover:stroke-brand group-focus:stroke-brand" />
          <text x={word.x + word.width / 2} textAnchor="middle" dominantBaseline="middle" fill={colors[index % colors.length]} fontSize={word.fontSize} fontWeight={600} pointerEvents="none">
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
