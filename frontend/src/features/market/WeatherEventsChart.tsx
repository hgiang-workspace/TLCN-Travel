import { DataNotes } from '../../shared/components/UI'
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Area, CartesianGrid, ComposedChart, Line, ReferenceArea, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { getJson } from '../../api/client'
import { getWeatherSeries } from '../../api/weather'
import { WeatherComparisonControls } from './WeatherComparisonControls'
import { useWeatherSelection } from './useWeatherSelection'
import { eventColor, eventsInMonth, eventWeatherWindow, metricLabels, monthIndex, monthKey, monthLabel } from './weatherComparisons'
import type { WeatherEvent, WeatherMetric } from './weatherComparisons'

const number = new Intl.NumberFormat('vi-VN', { maximumFractionDigits: 1 })

export function WeatherEventsChart() {
  const events = useQuery({
    queryKey: ['tourism-events', 'all'],
    queryFn: ({ signal }) => getJson<{ items: WeatherEvent[] }>('/api/v1/events', undefined, signal),
  })
  const geographies = new Set((events.data?.items ?? []).map(event => event.geo_id))
  const selection = useWeatherSelection(geographies)
  const [metric, setMetric] = useState<WeatherMetric>('rain_sum_mm')
  const [hidden, setHidden] = useState<Set<string>>(() => new Set())
  const [padding, setPadding] = useState(3)
  const id = selection.weatherPoint?.source_point_sk ?? ''
  const weather = useQuery({
    queryKey: ['weather-all-months', id], enabled: Boolean(id),
    queryFn: ({ signal }) => getWeatherSeries(id, signal), staleTime: 300_000,
  })
  const localEvents = (events.data?.items ?? []).filter(event => event.geo_id === selection.current?.geo_id)
    .sort((a, b) => a.start_date.localeCompare(b.start_date) || a.event_sk.localeCompare(b.event_sk))
  const visible = localEvents.filter(event => !hidden.has(event.event_sk))
  // Legend changes do not move the time window; overlaps retain separate event IDs/colors.
  const data = eventWeatherWindow(localEvents, weather.data?.items ?? [], padding)
  const measure = metricLabels[metric]
  const ticks = data.filter((_, index) => index % (data.length > 24 ? 3 : 2) === 0 || index === data.length - 1).map(row => row.month_index)
  const hasWeather = data.some(row => row[metric] !== null)
  const toggle = (id: string) => setHidden(previous => {
    const next = new Set(previous)
    if (next.has(id)) next.delete(id); else next.add(id)
    return next
  })

  return <article className="panel min-w-0 p-5 sm:p-7" aria-label="Thời tiết trong thời gian sự kiện">
    <p className="text-xs font-semibold uppercase tracking-widest text-brand">THỜI TIẾT × SỰ KIỆN</p>
    <h2 className="mt-2 text-xl font-semibold sm:text-2xl">Thời tiết quanh thời gian sự kiện</h2>
    <p className="mt-2 text-sm text-muted">Xem toàn bộ sự kiện của địa danh trên cùng trục thời gian, kèm {padding} tháng trước và sau.</p>
    {events.isPending || selection.pending ? <p role="status" className="py-10">Đang tải sự kiện và các điểm thời tiết…</p>
      : events.isError || selection.error ? <div role="alert" className="py-8">Không tải được nguồn dữ liệu. <button className="chip" onClick={() => { selection.retry(); void events.refetch() }}>Thử lại nguồn sự kiện</button></div>
        : !selection.current ? <p className="py-10 text-muted">Chưa có địa danh sự kiện khớp danh sách đang phục vụ.</p>
          : <>
            <WeatherComparisonControls selection={selection} scope="sự kiện" />
            {!id ? <p className="mt-4 text-sm text-muted">Chọn điểm thời tiết để đối chiếu với địa danh sự kiện đã chọn.</p>
              : weather.isError ? <div role="alert" className="py-8">Không tải được thời tiết. <button className="chip" onClick={() => void weather.refetch()}>Thử lại thời tiết sự kiện</button></div>
                : weather.isPending ? <p role="status" className="py-10">Đang tải thời tiết quanh sự kiện…</p>
                  : <>
                    <div className="mt-4 flex flex-wrap items-center gap-3">
                      {(['rain_sum_mm', 'temperature_mean_c'] as const).map(value => <button key={value} className={`chip ${metric === value ? 'chip-active' : ''}`}
                        aria-pressed={metric === value} onClick={() => setMetric(value)}>{metricLabels[value].label} ({metricLabels[value].unit})</button>)}
                      <label className="text-sm">Mở rộng thời gian <select className="ml-2 rounded-lg border border-line bg-white p-2" value={padding} onChange={event => setPadding(Number(event.target.value))}>
                        <option value={2}>2 tháng trước/sau</option><option value={3}>3 tháng trước/sau</option>
                      </select></label>
                      <span className="text-sm text-muted">{visible.length}/{localEvents.length} sự kiện đang bật</span>
                    </div>
                    {!data.length ? <p className="py-10">Chưa có mốc sự kiện.</p> : <>
                      <div className="mt-4 h-[350px] w-full min-w-0" role="img" aria-label={`${measure.label} và các tháng có sự kiện tại ${selection.current.geo_name}`}>
                        <ResponsiveContainer width="100%" height="100%">
                          <ComposedChart data={data} margin={{ top: 18, right: 12, bottom: 10, left: 5 }} accessibilityLayer>
                            <CartesianGrid vertical={false} stroke="#e2e8eb" strokeDasharray="3 3" />
                            <XAxis type="number" dataKey="month_index" domain={['dataMin', 'dataMax']} ticks={ticks}
                              tick={{ fontSize: 11 }} tickFormatter={value => monthLabel(monthKey(Number(value)))} />
                            <YAxis width={48} domain={metric === 'rain_sum_mm' ? [0, 'auto'] : ['auto', 'auto']}
                              tick={{ fontSize: 11 }} label={{ value: measure.unit, position: 'insideTopLeft', offset: -12 }} />
                            {localEvents.map((event, index) => !hidden.has(event.event_sk) && <ReferenceArea key={event.event_sk}
                              x1={monthIndex(event.start_date) - 0.45} x2={monthIndex(event.end_date) + 0.45}
                              fill={eventColor(index)} fillOpacity={0.16}
                              stroke={eventColor(index)} strokeOpacity={0.6} />)}
                            {metric === 'rain_sum_mm'
                              ? <Area type="linear" dataKey={metric} name={measure.label} stroke={measure.color} fill={measure.color} fillOpacity={0.22} connectNulls={false} isAnimationActive={false} />
                              : <Line type="linear" dataKey={metric} name={measure.label} stroke={measure.color} strokeWidth={2.5} dot={{ r: 2 }} connectNulls={false} isAnimationActive={false} />}
                            <Tooltip content={({ active, label }) => {
                              if (!active || label === undefined) return null
                              const index = Math.round(Number(label))
                              const row = data.find(item => item.month_index === index)
                              if (!row) return null
                              return <div className="max-w-xs rounded-xl border border-line bg-white p-3 text-sm shadow-lg">
                                <strong>{monthLabel(row.month)}</strong>
                                <p>{measure.label}: {row[metric] === null ? 'Chưa có dữ liệu' : `${number.format(row[metric])} ${measure.unit}`}</p>
                                {eventsInMonth(visible, index).map(event => <p className="mt-1" key={event.event_sk}>• {event.event_name}</p>)}
                              </div>
                            }} />
                          </ComposedChart>
                        </ResponsiveContainer>
                      </div>
                      {!hasWeather && <p className="mt-2 text-sm text-muted">Khoảng sự kiện nằm ngoài dữ liệu thời tiết hiện có; không gán giá trị 0.</p>}
                      {data.some(row => row[metric] === null) && <p className="mt-2 text-xs text-muted">Một số tháng chưa có thời tiết: đường để trống, mốc sự kiện vẫn được giữ.</p>}
                    </>}
                    <div className="mt-4 flex flex-wrap gap-2" aria-label="Bật tắt sự kiện thời tiết">
                      {localEvents.map((event, index) => <button key={event.event_sk} className={`rounded-xl border px-3 py-2 text-left text-xs ${hidden.has(event.event_sk) ? 'opacity-45' : ''}`}
                        style={{ borderColor: eventColor(index) }} aria-pressed={!hidden.has(event.event_sk)} onClick={() => toggle(event.event_sk)}>
                        <span className="mr-2 inline-block h-2.5 w-2.5 rounded-sm" style={{ background: eventColor(index) }} />
                        {event.event_name} · {monthLabel(event.start_date)}–{monthLabel(event.end_date)}
                      </button>)}
                    </div>
                    <details className="mt-4 text-sm"><summary className="cursor-pointer text-brand">Ngày và nguồn sự kiện</summary>
                      <ul className="mt-2 space-y-2">{localEvents.map(event => <li key={event.event_sk}>
                        {event.event_name}: {event.start_date} → {event.end_date}
                        {' '}<a className="text-brand underline" href={event.source_url} target="_blank" rel="noreferrer">Nguồn</a>
                      </li>)}</ul>
                    </details>
                  </>}
          </>}
    <DataNotes><p>Vùng màu là tháng có sự kiện theo ngày nguồn; các sự kiện trùng thời gian được chồng lên nhau. Độ chính xác ngày sự kiện chưa được xác minh. Thời tiết là số liệu tháng tại điểm nguồn, không suy ra mưa đúng ngày tổ chức hoặc nguyên nhân thay đổi lượng khách.</p></DataNotes>
  </article>
}
