import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { CartesianGrid, LineChart, Line, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { getWeatherSeries } from '../../api/weather'
import { monthlyTrendOptions } from './marketQueries'
import { useWeatherSelection } from './useWeatherSelection'
import { seasonal, timeline, weatherGrid } from './trendIndicators'
import { monthLabel } from './weatherComparisons'

const fmt = new Intl.NumberFormat('vi-VN', { maximumFractionDigits: 1 })
const percent = (x: number | null) => x === null ? '—' : fmt.format(x) + '%'
const green = '#13846e'
function change(value: number | null) {
  if (value === null) return 'Chưa tính được'
  if (!value) return 'Không đổi'
  return (value > 0 ? 'Tăng ' : 'Giảm ') + percent(Math.abs(value))
}

const panel = 'panel min-w-0 p-5 sm:p-6'
const title = 'text-lg font-semibold'
const select = 'block w-full rounded-xl border border-line bg-white p-2 text-sm'

export function TourismDashboard() {
  const s = useWeatherSelection()
  const [year, setYear] = useState('')
  const group = s.current?.normalization_group ?? ''
  const monthly = useQuery(monthlyTrendOptions(group))
  const id = s.weatherPoint?.source_point_sk ?? ''
  const weather = useQuery({
    queryKey: ['trend-weather-series', id], enabled: Boolean(id),
    queryFn: ({ signal }) => getWeatherSeries(id, signal), staleTime: 300_000,
  })
  const all = timeline(monthly.data?.items ?? [])
  const years = [...new Set(all.map(p => String(p.year)))].reverse()
  const active = years.includes(year) ? year : ''
  const data = all.filter(p => !active || String(p.year) === active)
  const season = seasonal(data)
  const latest = data.filter(p => p.interest !== null).at(-1)
  const recent = active ? data : data.slice(-12)
  const [rain, setRain] = useState(true)
  const grid = weatherGrid(weather.data?.items ?? [], active ? [active] : years, rain ? 'rain_sum_mm' : 'temperature_mean_c')
  const unit = rain ? 'mm' : '°C'
  const thresholds = rain ? [50, 100, 200, 300] : [16, 20, 24, 28]
  const colors = rain ? ['#e3f4fc', '#addcf3', '#62b8de', '#166f9b', '#103f68']
    : ['#fff4ce', '#ffdb92', '#f9ad62', '#c45023', '#8c291e']
  const cards = [
    ['So với cùng kỳ', change(latest?.yoy ?? null), latest ? monthLabel(latest.month) : ''],
    ['Tháng được tìm nhiều nhất', season.high],
    ['Tháng được tìm ít nhất', season.low],
    ['Biến động tìm kiếm theo tháng', percent(season.cv)],
  ]
  if (s.series.isError) return <button className="chip" onClick={s.retry}>Thử tải lại danh sách địa phương</button>
  if (s.series.isPending) return <p role="status">Đang tải địa phương…</p>
  if (!group) return <p>Chưa có chuỗi Google Trends.</p>
  return <section className="mt-5 space-y-5" aria-label="Xu hướng tìm kiếm">
    <div className="grid grid-cols-1 sm:grid-cols-[1fr_12rem] items-end gap-4">
      <label className="min-w-0 flex-1 text-sm font-medium">Địa phương · Từ khóa
        <select className={select} value={group} onChange={e => s.setGroup(e.target.value)}>
          {s.available.map(r => <option key={r.normalization_group} value={r.normalization_group}>{r.geo_name} · {r.keyword}</option>)}
        </select>
      </label>
      <label className="text-sm font-medium">Thời gian
        <select className={select} value={active} onChange={e => setYear(e.target.value)}>
          <option value="">Tất cả năm</option>{years.map(y => <option key={y}>{y}</option>)}
        </select>
      </label>
    </div>
    {monthly.isError ? <button className="chip" onClick={() => void monthly.refetch()}>Thử tải lại dữ liệu tháng</button>
      : monthly.isPending ? <p role="status">Đang tải xu hướng…</p>
      : !latest ? <p>Chưa có tháng hợp lệ trong kỳ này.</p> : <>
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        {cards.map(([label, value, detail]) => <div key={label} className="rounded-2xl border border-line bg-white p-4">
          <p className="text-sm">{label}</p><strong className="my-1 block text-xl text-brand">{value}</strong>
          {detail && <span className="text-xs text-muted">{detail}</span>}
        </div>)}
      </div>
      {!season.years.length && <p className="text-sm text-muted">Cần đủ 12 tháng có điểm trung bình dương để tính mùa vụ.</p>}
      <article className={panel}>
        <h2 className={title}>Google Trends · {s.current?.geo_name} (0–100)</h2>
        <div className="my-3 flex flex-wrap gap-4 text-sm font-medium">
          <span className="text-[#136855]">━━ {active || recent.length + ' tháng gần nhất'}</span>
          <span className="text-[#765535]">┄┄ Cùng tháng năm trước</span>
        </div>
        <div className="h-56" role="img" aria-label="So sánh điểm Google Trends với cùng tháng năm trước">
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={recent} margin={{ top: 8, right: 18 }}>
              <CartesianGrid vertical={false} strokeDasharray="3 4" />
              <XAxis dataKey="month" tickFormatter={monthLabel} minTickGap={16} fontSize={11} />
              <YAxis domain={[0, 100]} width={32} fontSize={11} />
              <Tooltip labelFormatter={m => monthLabel(String(m))} />
              <Line dataKey="prior" name="Cùng tháng năm trước" stroke="#95693c" strokeDasharray="6 5" strokeWidth={2} dot={{ r: 2 }} />
              <Line dataKey="interest" name="Tháng đang xem" stroke={green} strokeWidth={3} dot={{ r: 3 }} />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </article>
      <article className={panel}>
        <div className="flex flex-wrap items-center justify-between gap-3">
          <h2 className={title}>Thời tiết theo tháng tại {s.current?.geo_name}</h2>
          <div className="flex gap-2">
            {['Lượng mưa', 'Nhiệt độ'].map((label, i) => <button key={label} type="button"
              className={'chip ' + (rain === (i === 0) ? 'chip-active' : '')}
              aria-pressed={rain === (i === 0)} onClick={() => setRain(i === 0)}>{label}</button>)}
          </div>
        </div>
          {s.points.isError || weather.isError ? <button className="chip" onClick={() => void (s.points.isError ? s.points.refetch() : weather.refetch())}>Thử tải lại thời tiết</button>
            : s.points.isPending ? <p>Đang tải điểm đo…</p> : !id ? <p>Chưa có điểm đo phù hợp.</p>
            : weather.isPending ? <p>Đang tải thời tiết…</p> : <>
          <div className="overflow-x-auto">
            <table className="my-3 w-full min-w-[660px] border-separate border-spacing-1 text-center text-sm tabular-nums">
              <caption className="text-left text-sm text-[#50665e]">{rain ? 'Tổng lượng mưa' : 'Nhiệt độ trung bình'} ({unit})</caption>
              <thead><tr><th>Năm</th>{Array.from({ length: 12 }, (_, m) => <th key={m}>T{m + 1}</th>)}</tr></thead>
              <tbody>{grid.map(row => <tr key={row.year}><th scope="row">{row.year}</th>
                {row.values.map((value, m) => {
                  const level = value === null ? -1 : thresholds.filter(bound => value >= bound).length
                  return <td key={m} className="rounded-md py-3" style={{
                    background: colors[level] ?? '#eef0ed', color: level >= 3 ? 'white' : '#173744',
                  }}>{value === null ? '—' : fmt.format(value)}</td>
                })}
              </tr>)}</tbody>
            </table>
          </div>
          <div className="mb-4 flex flex-wrap items-center gap-3 text-xs">
            {colors.map((color, i) => <span key={color} className="flex items-center gap-1">
              <span className="h-3 w-4 rounded-sm" style={{ background: color }} />
              {i === 0 ? '< ' + thresholds[0] : i === 4 ? '≥ ' + thresholds[3] : thresholds[i - 1] + ' – <' + thresholds[i]}
            </span>)}
            <span>— Thiếu dữ liệu</span>
          </div>
            </>}
        </article>
    </>}
  </section>
}
