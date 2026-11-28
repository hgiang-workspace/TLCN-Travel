import { DataNotes } from '../../shared/components/UI'
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import {
  Bar, CartesianGrid, ComposedChart, Line, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'
import { getWeatherMonthly, getWeatherPoints, weatherCalendar } from '../../api/weather'

const RAIN_COLOR = '#5d91b4'
const TEMPERATURE_COLOR = '#c77943'
const number = new Intl.NumberFormat('vi-VN', { maximumFractionDigits: 1 })

export function WeatherChart() {
  const [pointId, setPointId] = useState('')
  const [selectedYear, setSelectedYear] = useState('')
  const [showRain, setShowRain] = useState(true)
  const [showTemperature, setShowTemperature] = useState(true)
  const points = useQuery({
    queryKey: ['weather-source-points'],
    queryFn: ({ signal }) => getWeatherPoints(signal),
    staleTime: 300_000,
  })
  const available = points.data?.items ?? []
  const current = available.find(point => point.source_point_sk === pointId)
    ?? available.find(point => /hồ chí minh|tp\.?\s*hcm/i.test(point.location_label_raw))
    ?? available[0]
  const years = [...(current?.years ?? [])].sort((a, b) => b - a)
  const year = years.includes(Number(selectedYear)) ? Number(selectedYear) : years[0]
  const id = current?.source_point_sk ?? ''
  const monthly = useQuery({
    queryKey: ['weather-monthly', id, year],
    queryFn: ({ signal }) => getWeatherMonthly(id, year, signal),
    enabled: Boolean(id && year),
    staleTime: 300_000,
  })
  const items = monthly.data?.items ?? []
  const calendar = weatherCalendar(items, year)
  const missing = calendar.filter(item => item.temperature_mean_c === null)

  return <article className="panel min-w-0 p-5 sm:p-7" aria-label="Thời tiết theo tháng">
    <p className="text-xs font-semibold uppercase tracking-[0.16em] text-brand">
      THỜI TIẾT · OPEN-METEO
    </p>
    <h2 className="mt-2 text-xl font-semibold sm:text-2xl">Nhiệt độ và lượng mưa theo tháng</h2>
    <p className="mt-2 text-sm text-muted">
      Theo dõi những tháng nóng hơn hoặc mưa nhiều hơn tại từng địa điểm.
    </p>

    {points.isPending ? <p role="status" className="py-10">Đang tải địa điểm thời tiết…</p>
      : points.isError ? <div role="alert" className="py-8">
        <p>Chưa tải được dữ liệu thời tiết.</p>
        <button className="chip mt-3" onClick={() => void points.refetch()}>Thử lại thời tiết</button>
      </div>
        : !current ? <p className="py-10 text-muted">Chưa có địa điểm thời tiết.</p>
          : <>
            <div className="mt-5 flex flex-wrap items-end gap-4">
              <label className="flex min-w-0 flex-col gap-2 text-sm">
                Địa điểm thời tiết
                <select value={id} className="max-w-full rounded-xl border border-line bg-white px-3 py-2.5"
                  onChange={event => { setPointId(event.target.value); setSelectedYear('') }}>
                  {available.map(point => <option key={point.source_point_sk} value={point.source_point_sk}>
                    {point.location_label_raw}
                  </option>)}
                </select>
              </label>
              <label className="flex flex-col gap-2 text-sm">
                Năm thời tiết
                <select value={year} className="rounded-xl border border-line bg-white px-3 py-2.5"
                  onChange={event => setSelectedYear(event.target.value)}>
                  {years.map(value => <option key={value} value={value}>{value}</option>)}
                </select>
              </label>
              <div className="flex flex-wrap gap-2 sm:ml-auto" aria-label="Chỉ số thời tiết">
                <button className={`chip ${showRain ? 'chip-active' : ''}`} aria-pressed={showRain}
                  onClick={() => setShowRain(value => !value)}>
                  <span className="mr-2 inline-block h-2.5 w-2.5 rounded-sm" style={{ background: RAIN_COLOR }} />
                  Lượng mưa (mm)
                </button>
                <button className={`chip ${showTemperature ? 'chip-active' : ''}`} aria-pressed={showTemperature}
                  onClick={() => setShowTemperature(value => !value)}>
                  <span className="mr-2 inline-block h-0.5 w-3 align-middle" style={{ background: TEMPERATURE_COLOR }} />
                  Nhiệt độ (°C)
                </button>
              </div>
            </div>

            {monthly.isPending ? <p role="status" className="py-12">Đang tải các tháng…</p>
              : monthly.isError ? <div role="alert" className="py-10">
                <p>Không tải được số liệu cho địa điểm và năm này.</p>
                <button className="chip mt-3" onClick={() => void monthly.refetch()}>Thử lại các tháng</button>
              </div>
                : !items.length ? <p className="py-12 text-muted">Chưa có tháng đầy đủ trong năm đã chọn.</p>
                  : <>
                    <p className="mt-5 text-sm text-muted">{current.location_label_raw} · {year} · {items.length}/12 tháng có dữ liệu</p>
                    {!showRain && !showTemperature
                      ? <p className="py-16 text-center text-muted">Bật lượng mưa hoặc nhiệt độ để xem biểu đồ.</p>
                      : <div className="mt-3 h-[340px] w-full min-w-0 sm:h-[380px]" role="img"
                        aria-label={`Nhiệt độ và lượng mưa tại ${current.location_label_raw}, năm ${year}`}>
                        <ResponsiveContainer width="100%" height="100%">
                          <ComposedChart data={calendar} margin={{ top: 24, right: 5, bottom: 5, left: 0 }} accessibilityLayer>
                            <CartesianGrid vertical={false} stroke="#e2e8eb" strokeDasharray="3 3" />
                            <XAxis dataKey="month" tickFormatter={value => `T${value}`} tick={{ fontSize: 12 }} tickLine={false} />
                            <YAxis yAxisId="rain" hide={!showRain} domain={[0, 'auto']} width={52}
                              tick={{ fontSize: 11, fill: RAIN_COLOR }} tickLine={false} axisLine={false}
                              label={{ value: 'mm', position: 'insideTopLeft', offset: -17, fill: RAIN_COLOR }} />
                            <YAxis yAxisId="temperature" orientation="right" hide={!showTemperature} domain={['auto', 'auto']} width={42}
                              tick={{ fontSize: 11, fill: TEMPERATURE_COLOR }} tickLine={false} axisLine={false}
                              label={{ value: '°C', position: 'insideTopRight', offset: -17, fill: TEMPERATURE_COLOR }} />
                            <Tooltip labelFormatter={value => `Tháng ${value}/${year}`}
                              formatter={(value, name) => [
                                typeof value === 'number' ? `${number.format(value)} ${name === 'Lượng mưa' ? 'mm' : '°C'}` : 'Chưa có dữ liệu',
                                String(name ?? ''),
                              ]} />
                            {showRain && <Bar yAxisId="rain" dataKey="rain_sum_mm" name="Lượng mưa"
                              fill={RAIN_COLOR} radius={[5, 5, 0, 0]} maxBarSize={42} isAnimationActive={false} />}
                            {showTemperature && <Line yAxisId="temperature" dataKey="temperature_mean_c" name="Nhiệt độ"
                              stroke={TEMPERATURE_COLOR} strokeWidth={2.5} dot={{ r: 3 }} connectNulls={false} isAnimationActive={false} />}
                          </ComposedChart>
                        </ResponsiveContainer>
                      </div>}
                    {missing.length > 0 && <p className="mt-2 text-xs text-muted">
                      Chưa có dữ liệu: {missing.map(item => `T${item.month}`).join(', ')}. Tháng thiếu để trống.
                    </p>}
                    <details className="mt-4 text-sm">
                      <summary className="cursor-pointer text-brand">Xem số liệu theo tháng</summary>
                      <table className="mt-3 w-full text-left text-xs sm:text-sm" aria-label="Số liệu thời tiết theo tháng">
                        <thead><tr className="border-b border-line"><th className="py-2">Tháng</th><th>Nhiệt độ (°C)</th><th>Mưa (mm)</th><th>Số ngày</th></tr></thead>
                        <tbody>{items.map(item => <tr key={item.period_start} className="border-b border-line">
                          <td className="py-2">{Number(item.period_start.slice(5, 7))}/{year}</td>
                          <td>{number.format(item.temperature_mean_c)}</td><td>{number.format(item.rain_sum_mm)}</td>
                          <td>{item.available_days}/{item.expected_days}</td>
                        </tr>)}</tbody>
                      </table>
                    </details>
                  </>}
          </>}
    <DataNotes><p>
      Cột xanh: tổng mưa ngày trong tháng · Đường cam: trung bình nhiệt độ ngày. Hai trục có đơn vị riêng.
      {' '}Nguồn: Open-Meteo, yêu cầu ERA5. Mỗi địa điểm đại diện cho một tọa độ nguồn;
      số liệu tái phân tích, không phải trung bình toàn tỉnh.
    </p></DataNotes>
  </article>
}
