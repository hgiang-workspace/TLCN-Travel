import { useId, useState } from 'react'
import { useQueries, useQuery, useQueryClient } from '@tanstack/react-query'
import { ChevronDown, CloudSun } from 'lucide-react'
import {
  Bar, CartesianGrid, ComposedChart, Line, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'
import { getJson } from '../../api/client'
import { PanelTitle } from '../../shared/components/UI'

type City = { city_id: string; city_name: string | null }
type Hourly = {
  forecast_time: string
  temperature_2m: number | null
  rain: number | null
  fetched_at: string | null
}
type Daily = {
  forecast_date: string
  temperature_2m_max: number | null
  temperature_2m_min: number | null
  rain_sum: number | null
  wind_speed_10m_max: number | null
  fetched_at: string | null
}
type Forecast<T> = { items: T[]; expected_count: number }

const CITIES_PATH = '/api/v1/weather/cities'
const WEATHER_KEY = ['weather-widget'] as const
const queryOptions = { retry: false, refetchOnWindowFocus: false, refetchOnReconnect: false } as const
const hourFormat = new Intl.DateTimeFormat('vi-VN', {
  timeZone: 'Asia/Ho_Chi_Minh',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
})
const updateFormat = new Intl.DateTimeFormat('vi-VN', {
  timeZone: 'Asia/Ho_Chi_Minh',
  dateStyle: 'short',
  timeStyle: 'short',
})
const metricFormat = new Intl.NumberFormat('vi-VN', { maximumFractionDigits: 1 })
const tickStyle = { fontSize: 10, fill: 'var(--color-muted)' }

function metric(value: number | null) {
  return value === null ? '—' : metricFormat.format(value)
}

export function WeatherWidget() {
  const [open, setOpen] = useState(false)
  const [cityId, setCityId] = useState('')
  const [tab, setTab] = useState<'hourly' | 'daily'>('hourly')
  const panelId = useId()
  const queryClient = useQueryClient()
  const cities = useQuery({
    ...queryOptions,
    queryKey: [...WEATHER_KEY, 'cities'],
    queryFn: ({ signal }) => getJson<{ items: City[] }>(CITIES_PATH, undefined, signal),
    enabled: open,
    staleTime: Infinity,
  })
  const cityPath = `${CITIES_PATH}/${encodeURIComponent(cityId)}`
  const enabled = open && cityId !== ''
  const forecastOptions = {
    ...queryOptions,
    enabled,
    staleTime: 0,
    refetchInterval: enabled ? 60_000 : false,
    refetchIntervalInBackground: false,
  } as const
  const [hourly, daily, ingestion] = useQueries({
    queries: [
      {
        ...forecastOptions,
        queryKey: [...WEATHER_KEY, cityId, 'hourly'],
        queryFn: ({ signal }) => getJson<Forecast<Hourly>>(`${cityPath}/hourly`, undefined, signal),
      },
      {
        ...forecastOptions,
        queryKey: [...WEATHER_KEY, cityId, 'daily'],
        queryFn: ({ signal }) => getJson<Forecast<Daily>>(`${cityPath}/daily`, undefined, signal),
      },
      {
        ...forecastOptions,
        queryKey: [...WEATHER_KEY, cityId, 'ingestion-status'],
        queryFn: ({ signal }) => getJson<{ status: string | null }>(`${cityPath}/ingestion-status`, undefined, signal),
      },
    ],
  })

  const forecast = tab === 'hourly' ? hourly : daily
  const items = forecast.data?.items ?? []
  const updatedAt = Math.max(...items.map(row => row.fetched_at ? Date.parse(row.fetched_at) : -Infinity))
  const hours = new Map(hourly.data?.items.map(row => [hourFormat.format(new Date(row.forecast_time)), row]))
  const hourlySeries = Array.from({ length: 24 }, (_, index) => {
    const hour = `${String(index).padStart(2, '0')}:00`
    const row = hours.get(hour)
    return { hour, temperature: row?.temperature_2m ?? null, rain: row?.rain ?? null }
  })

  return (
    <aside aria-label="Thời tiết" className="fixed right-3 bottom-[calc(4.25rem_+_env(safe-area-inset-bottom))] z-40 flex max-w-[calc(100vw_-_1.5rem)] flex-col items-end gap-2 md:right-6 md:bottom-6">
      <button
        type="button"
        aria-expanded={open}
        aria-controls={open ? panelId : undefined}
        className="order-last flex min-h-10 items-center gap-2 rounded-full bg-brand px-4 text-sm font-medium text-white shadow-md"
        onClick={() => {
          setOpen(!open)
          if (open) void queryClient.cancelQueries({ queryKey: WEATHER_KEY })
        }}
      >
        <CloudSun size={17} aria-hidden="true" />
        {open ? 'Thu gọn thời tiết' : 'Thời tiết'}
        {open && <ChevronDown size={15} aria-hidden="true" />}
      </button>

      {open && (
        <section id={panelId} className="panel max-h-[65dvh] w-96 max-w-full overflow-y-auto border border-line p-3 shadow-lg">
          <PanelTitle title="Thời tiết" />
          <label className="mt-2 block text-xs text-muted">
            Tỉnh/thành phố
            <select
              className="mt-1 block w-full rounded-lg border border-line bg-white px-2 py-1.5 text-sm text-ink"
              value={cityId}
              disabled={!cities.data?.items.length}
              onChange={event => setCityId(event.target.value)}
            >
              <option value="" disabled>Chọn tỉnh/thành phố</option>
              {cities.data?.items.map(city => (
                <option key={city.city_id} value={city.city_id}>{city.city_name ?? city.city_id}</option>
              ))}
            </select>
          </label>
          {cities.isPending && <p role="status" className="mt-2 text-xs text-muted">Đang tải danh sách địa điểm…</p>}
          {cities.isError && (
            <div role="alert" className="mt-2 flex items-center justify-between gap-2 text-xs text-muted">
              <p>Không tải được danh sách địa điểm.</p>
              <button type="button" className="chip" disabled={cities.isFetching} onClick={() => void cities.refetch({ cancelRefetch: false })}>Thử lại</button>
            </div>
          )}
          {cities.data?.items.length === 0 && <p className="mt-2 text-xs text-muted">Chưa có địa điểm.</p>}

          {cityId && (
            <>
              <div role="group" aria-label="Khoảng dự báo" className="mt-3 flex gap-2">
                <button type="button" aria-pressed={tab === 'hourly'} className={`chip ${tab === 'hourly' ? 'chip-active' : ''}`} onClick={() => setTab('hourly')}>Hôm nay</button>
                <button type="button" aria-pressed={tab === 'daily'} className={`chip ${tab === 'daily' ? 'chip-active' : ''}`} onClick={() => setTab('daily')}>7 ngày tới</button>
              </div>
              {forecast.isPending && <p role="status" className="mt-2 text-xs text-muted">Đang tải dự báo…</p>}
              {forecast.isError && (
                <div role="alert" className="mt-2 flex items-center justify-between gap-2 text-xs text-muted">
                  <p>{forecast.data ? 'Chưa cập nhật được dự báo.' : 'Không tải được dự báo.'}</p>
                  <button type="button" className="chip" disabled={forecast.isFetching} onClick={() => void forecast.refetch({ cancelRefetch: false })}>Thử lại</button>
                </div>
              )}
              {forecast.data && items.length === 0 && <p className="mt-2 text-xs text-muted">Chưa có dự báo.</p>}
              {forecast.data && items.length > 0 && items.length < forecast.data.expected_count && (
                <p className="mt-2 text-xs text-muted">Có dữ liệu {items.length}/{forecast.data.expected_count} {tab === 'hourly' ? 'giờ' : 'ngày'}.</p>
              )}

              {tab === 'hourly' && items.length > 0 && (
                <div className="mt-3 min-w-0">
                  <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted">
                    <span className="inline-flex items-center gap-1.5">
                      <span aria-hidden="true" className="h-0.5 w-4 rounded-full bg-brand" />
                      Nhiệt độ (°C)
                    </span>
                    <span className="inline-flex items-center gap-1.5">
                      <span aria-hidden="true" className="h-3 w-2 rounded-sm bg-sky-400" />
                      Lượng mưa (mm)
                    </span>
                  </div>
                  <ResponsiveContainer width="100%" height={176}>
                    <ComposedChart data={hourlySeries} margin={{ top: 6, right: 4, left: 0, bottom: 0 }}>
                      <CartesianGrid yAxisId="temperature" vertical={false} stroke="var(--color-line)" />
                      <XAxis dataKey="hour" interval={3} tick={tickStyle} tickLine={false} />
                      <YAxis yAxisId="temperature" domain={['auto', 'auto']} width={36} tick={tickStyle} tickLine={false} />
                      <YAxis
                        yAxisId="rain" orientation="right" domain={[0, (max: number) => Math.max(1, max)]}
                        width={36} tick={tickStyle} tickLine={false}
                      />
                      <Tooltip
                        filterNull={false}
                        formatter={value => typeof value === 'number' ? metric(value) : '—'}
                        contentStyle={{ fontSize: 12 }}
                      />
                      <Bar
                        yAxisId="rain" dataKey="rain" name="Lượng mưa" unit=" mm"
                        fill="#38bdf8" fillOpacity={0.65} maxBarSize={10} isAnimationActive={false}
                      />
                      <Line
                        yAxisId="temperature" dataKey="temperature" name="Nhiệt độ" unit=" °C" type="linear"
                        stroke="var(--color-brand)" strokeWidth={3} dot={{ r: 1.5 }}
                        connectNulls={false} isAnimationActive={false}
                      />
                    </ComposedChart>
                  </ResponsiveContainer>
                  {hourlySeries.every(({ rain }) => rain === 0) && (
                    <p className="text-xs text-muted">Lượng mưa dự báo cả ngày 0 mm.</p>
                  )}
                </div>
              )}

              {tab === 'daily' && Boolean(daily.data?.items.length) && (
                <table className="mt-3 w-full text-right text-xs">
                  <thead className="text-muted">
                    <tr>
                      <th scope="col" className="py-1.5 text-left">Ngày</th>
                      <th scope="col">Cao / thấp (°C)</th>
                      <th scope="col">Mưa (mm)</th>
                      <th scope="col">Gió (km/h)</th>
                    </tr>
                  </thead>
                  <tbody>
                    {daily.data?.items.map(row => (
                      <tr key={row.forecast_date} className="border-t border-line tabular-nums">
                        <th scope="row" className="py-1.5 text-left font-normal">{row.forecast_date.slice(8, 10)}/{row.forecast_date.slice(5, 7)}</th>
                        <td>{metric(row.temperature_2m_max)} / {metric(row.temperature_2m_min)}</td>
                        <td>{metric(row.rain_sum)}</td>
                        <td>{metric(row.wind_speed_10m_max)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}

              {Number.isFinite(updatedAt) && <p className="mt-2 text-xs text-muted">Cập nhật dự báo {updateFormat.format(updatedAt)} (giờ Việt Nam)</p>}
              {ingestion.data?.status === 'error' && <p role="status" className="mt-1 text-xs text-amber-700">Nguồn thời tiết tạm lỗi.</p>}
            </>
          )}
        </section>
      )}
    </aside>
  )
}
