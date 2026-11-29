import { DataNotes } from '../../shared/components/UI'
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { CartesianGrid, ResponsiveContainer, Scatter, ScatterChart, Tooltip, XAxis, YAxis } from 'recharts'
import { getJson } from '../../api/client'
import { getWeatherSeries } from '../../api/weather'
import { WeatherComparisonControls } from './WeatherComparisonControls'
import { useWeatherSelection } from './useWeatherSelection'
import { metricLabels, monthLabel, pairWeatherTrends } from './weatherComparisons'
import type { TrendMonth, WeatherMetric } from './weatherComparisons'

const number = new Intl.NumberFormat('vi-VN', { maximumFractionDigits: 1 })

export function WeatherTrendsChart() {
  const selection = useWeatherSelection()
  const [year, setYear] = useState('all')
  const [metric, setMetric] = useState<WeatherMetric>('rain_sum_mm')
  const id = selection.weatherPoint?.source_point_sk ?? ''
  const group = selection.current?.normalization_group ?? ''
  const weather = useQuery({
    queryKey: ['weather-all-months', id], enabled: Boolean(id),
    queryFn: ({ signal }) => getWeatherSeries(id, signal), staleTime: 300_000,
  })
  const trends = useQuery({
    queryKey: ['google-trends-monthly', group], enabled: Boolean(group),
    queryFn: ({ signal }) => getJson<{ items: TrendMonth[] }>('/api/v1/trends/monthly',
      new URLSearchParams({ normalization_group: group }), signal),
  })
  const pairs = pairWeatherTrends(weather.data?.items ?? [], trends.data?.items ?? [])
  const years = [...new Set(pairs.map(row => row.month.slice(0, 4)))].sort().reverse()
  const activeYear = year === 'all' || years.includes(year) ? year : 'all'
  const data = pairs.filter(row => activeYear === 'all' || row.month.startsWith(activeYear))
  const measure = metricLabels[metric]

  return <article className="panel min-w-0 p-5 sm:p-7" aria-label="Thời tiết và Google Trends">
    <p className="text-xs font-semibold uppercase tracking-widest text-brand">THỜI TIẾT × GOOGLE TRENDS</p>
    <h2 className="mt-2 text-xl font-semibold sm:text-2xl">Thời tiết và mức quan tâm tìm kiếm</h2>
    <p className="mt-2 text-sm text-muted">Mỗi chấm là một tháng có đủ cả hai nguồn. Sang phải: {measure.label.toLowerCase()} cao hơn; lên trên: mức quan tâm tìm kiếm cao hơn.</p>
    {selection.pending ? <p role="status" className="py-10">Đang tải các nguồn dữ liệu…</p>
      : selection.error ? <div role="alert" className="py-8">Không tải được danh sách địa danh. <button className="chip" onClick={selection.retry}>Thử lại nguồn đối chiếu</button></div>
        : !selection.current ? <p className="py-10">Chưa có chuỗi Google Trends.</p> : <>
          <WeatherComparisonControls selection={selection} scope="tìm kiếm" />
          {!id ? <p className="mt-4 text-sm text-muted">Chọn điểm thời tiết để đối chiếu với địa danh tìm kiếm đã chọn.</p>
            : weather.isError || trends.isError ? <div role="alert" className="py-8">Không tải được số liệu đối chiếu. <button className="chip" onClick={() => { void weather.refetch(); void trends.refetch() }}>Thử lại đối chiếu</button></div>
              : weather.isPending || trends.isPending ? <p role="status" className="py-10">Đang ghép các tháng có dữ liệu…</p>
                : <>
                  <div className="mt-4 flex flex-wrap items-center gap-3">
                    <label className="text-sm">Năm đối chiếu <select className="ml-2 rounded-lg border border-line bg-white p-2" value={activeYear} onChange={event => setYear(event.target.value)}>
                      <option value="all">Tất cả năm</option>{years.map(value => <option key={value}>{value}</option>)}
                    </select></label>
                    {(['rain_sum_mm', 'temperature_mean_c'] as const).map(value => <button key={value}
                      className={`chip ${metric === value ? 'chip-active' : ''}`} aria-pressed={metric === value} onClick={() => setMetric(value)}>
                      {metricLabels[value].label} ({metricLabels[value].unit})
                    </button>)}
                    <span className="text-sm text-muted">{data.length} tháng có cả hai nguồn</span>
                  </div>
                  {!data.length ? <p className="py-12 text-muted">Không có tháng giao nhau trong hai nguồn đã chọn.</p>
                    : <div className="mt-4 h-[360px] w-full min-w-0" role="img" aria-label={`Đối chiếu ${measure.label.toLowerCase()} và tìm kiếm theo tháng`}>
                      <ResponsiveContainer width="100%" height="100%">
                        <ScatterChart margin={{ top: 15, right: 15, bottom: 30, left: 5 }} accessibilityLayer>
                          <CartesianGrid strokeDasharray="3 3" stroke="#e2e8eb" />
                          <XAxis type="number" dataKey={metric} name={measure.label} domain={metric === 'rain_sum_mm' ? [0, 'auto'] : ['auto', 'auto']}
                            tick={{ fontSize: 12 }} label={{ value: `${measure.label} (${measure.unit})`, position: 'bottom', offset: 10 }} />
                          <YAxis type="number" dataKey="interest_score" domain={[0, 100]} name="Mức quan tâm" width={48} tick={{ fontSize: 12 }} />
                          <Tooltip content={({ active, payload }) => {
                            const row = payload?.[0]?.payload as typeof data[number] | undefined
                            return active && row ? <div className="rounded-xl border border-line bg-white p-3 text-sm shadow-lg">
                              <strong>{monthLabel(row.month)}</strong><p>{measure.label}: {number.format(row[metric])} {measure.unit}</p>
                              <p>Mức quan tâm: {row.interest_score}/100</p>
                            </div> : null
                          }} />
                          <Scatter data={data} name="Tháng đối chiếu" fill={measure.color} fillOpacity={0.65} isAnimationActive={false} />
                        </ScatterChart>
                      </ResponsiveContainer>
                    </div>}
                </>}
        </>}
    <DataNotes><p>Trends giữ nguyên thang 0–100 của một từ khóa trong cửa sổ thu thập; không chuẩn hóa lại khi đổi năm. Điểm thời tiết do bạn chọn, không phải trung bình toàn tỉnh. Đối chiếu theo tháng chưa chứng minh quan hệ nhân quả.</p></DataNotes>
  </article>
}
