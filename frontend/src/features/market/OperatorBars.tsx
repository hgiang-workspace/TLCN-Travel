import { Bar, BarChart, CartesianGrid, Cell, LabelList, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'

type Group = { name: string; mode: string; count: number; low: number; high: number; fast: number; slow: number }
const palette = ['#33857c', '#6b7dc4', '#c58b39', '#b96c83', '#658b42', '#427ca9', '#9c6eac', '#bc7247']

function OperatorTick({ x = 0, y = 0, payload }: { x?: number | string; y?: number | string; payload?: { value: string } }) {
  const words = (payload?.value ?? '').split(' ')
  const lines: string[] = []
  for (const word of words) {
    const last = lines.length - 1
    if (last >= 0 && `${lines[last]} ${word}`.length <= 15) lines[last] += ` ${word}`
    else lines.push(word)
  }
  return <text x={x} y={Number(y) + 12} textAnchor="middle" fill="#64748b" fontSize={11}>
    {lines.slice(0, 3).map((line, i) => <tspan key={i} x={x} dy={i ? 13 : 0}>{i === 2 && lines.length > 3 ? `${line}…` : line}</tspan>)}
  </text>
}

export function OperatorBars({ groups, colorGroups = groups, metric }: { groups: Group[]; colorGroups?: Group[]; metric: 'price' | 'time' }) {
  const price = metric === 'price'
  // Both panels keep the same alphabetical operator order, never winner ranking.
  const data = [...groups].sort((a,b) => a.name.localeCompare(b.name, 'vi') || a.mode.localeCompare(b.mode)).map(g => ({
    ...g,
    label: `${g.name}${groups.some(other => other.name === g.name && other.mode !== g.mode) ? ` (${g.mode})` : ''}`,
    minimum: price ? g.low : g.fast / 60,
    maximum: price ? g.high : g.slow / 60,
  }))
  const format = (value: number) => price ? `${Math.round(value).toLocaleString('vi-VN')} đ` : `${Number(value.toFixed(2))} giờ`
  const colors = [...colorGroups].sort((a,b) => a.name.localeCompare(b.name, 'vi') || a.mode.localeCompare(b.mode))
  const color = (row: Group) => palette[Math.max(0, colors.findIndex(g => g.name === row.name && g.mode === row.mode)) % palette.length]
  const maximum = Math.max(1, ...colorGroups.map(g => price ? g.low : g.fast / 60)) * 1.22
  const compact = (value: number) => price
    ? value >= 1000000 ? `${Number((value / 1000000).toFixed(2)).toLocaleString('vi-VN')}tr` : `${Math.round(value / 1000)}k`
    : `${Math.floor(Math.round(value * 60) / 60)}g${Math.round(value * 60) % 60 ? `${Math.round(value * 60) % 60}p` : ''}`
  return <article className="min-w-0 rounded-3xl border border-line bg-white p-4 sm:p-5">
    <h4 className="text-xl font-semibold">{price ? 'Giá vé của từng hãng' : 'Thời gian di chuyển của từng hãng'}</h4>
    <p className="mb-2 mt-2 text-sm text-muted">{price ? 'Giá thấp nhất của từng hãng.' : 'Thời lượng ngắn nhất của từng hãng.'} Hiển thị tất cả hãng trong bộ lọc.</p>
    <div className="w-full min-w-0">
      <div className="h-[320px] w-full min-w-0" role="img" aria-label={price ? 'So sánh giá vé giữa các hãng, mỗi hãng một cột' : 'So sánh thời lượng giữa các hãng, mỗi hãng một cột'}>
        <ResponsiveContainer width="100%" height="100%">
          <BarChart data={data} margin={{ top: 28, right: 8, bottom: 4, left: 0 }} barGap={4}>
            <CartesianGrid vertical={false} strokeDasharray="3 3" stroke="#e2e8eb" />
            <XAxis dataKey="label" interval={0} height={64} tick={<OperatorTick />} tickLine={false} />
            <YAxis domain={[0, maximum]} tickFormatter={value => price ? compact(Number(value)) : `${Number(Number(value).toFixed(1))}g`} tick={{ fontSize: 11 }} width={52} tickLine={false} axisLine={false} />
            <Tooltip content={({ active, payload }) => {
              const row = payload?.[0]?.payload as typeof data[number] | undefined
              return active && row ? <div className="rounded-xl border border-line bg-white p-4 text-sm shadow-lg"><strong>{row.name}</strong><p>Thấp nhất: {format(row.minimum)}</p><p>Cao nhất: {format(row.maximum)}</p></div> : null
            }} />
            <Bar dataKey="minimum" name={price ? 'Giá vé thấp nhất' : 'Thời lượng ngắn nhất'} maxBarSize={64} radius={[5,5,0,0]} fill="#33857c">
              {data.map(row => <Cell key={`${row.mode}-${row.name}`} fill={color(row)} />)}
              <LabelList dataKey="minimum" position="top" formatter={value => compact(Number(value))} style={{ fontSize: 11, fill: '#334155' }} />
            </Bar>
          </BarChart>
        </ResponsiveContainer>
      </div>
    </div>
    <div className="mt-1 flex flex-wrap gap-x-3 gap-y-1 text-xs text-muted">{data.map(row => <span key={`${row.mode}-${row.name}`} className="flex items-center gap-2"><span className="h-2.5 w-2.5 shrink-0 rounded-full" style={{ background: color(row) }} />{row.label}</span>)}</div>
  </article>
}
