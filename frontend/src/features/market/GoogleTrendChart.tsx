import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import {
  CartesianGrid,
  Line,
  LineChart,
  ReferenceArea,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts'
import { getJson } from '../../api/client'

type Series = {
  normalization_group: string
  geo_id: string
  geo_name: string
  keyword: string
  request_start: string
  request_end: string
}

type Point = {
  period_start: string
  interest_score: number
}

type TourismEvent = {
  geo_id: string
  event_sk: string
  event_name: string
  start_date: string
  end_date: string
  source_url: string
}

function shiftMonth(month: string, offset: number) {
  const [year, number] = month.split('-').map(Number)
  return new Date(Date.UTC(year, number - 1 + offset, 1)).toISOString().slice(0, 7)
}

export function GoogleTrendsChart({ withEvents = false }: { withEvents?: boolean }) {
  const [selectedId, setSelectedId] = useState('')
  const [hiddenEventIds, setHiddenEventIds] = useState<Set<string>>(() => new Set())

  const series = useQuery({
    queryKey: ['google-trends-series'],
    queryFn: ({ signal }) =>
      getJson<{ items: Series[] }>(
        '/api/v1/trends/series',
        undefined,
        signal,
      ),
  })

  const events = useQuery({
    queryKey: ['tourism-events', 'all'],
    enabled: withEvents,
    queryFn: ({ signal }) => getJson<{ items: TourismEvent[] }>(
      '/api/v1/events', undefined, signal,
    ),
  })
  const availableSeries = (series.data?.items ?? []).filter(item =>
    !withEvents || events.data?.items.some(event => event.geo_id === item.geo_id),
  )
  const current =
    availableSeries.find(
      item => item.normalization_group === selectedId,
    ) ?? availableSeries[0]

  const group = current?.normalization_group ?? ''

  const monthly = useQuery({
    queryKey: ['google-trends-monthly', group],
    enabled: Boolean(group),
    queryFn: ({ signal }) =>
      getJson<{ items: Point[] }>(
        '/api/v1/trends/monthly',
        new URLSearchParams({ normalization_group: group }),
        signal,
      ),
  })

  if (series.isPending) {
    return (
      <article className="rounded-3xl border border-line bg-white p-6">
        <p role="status">Đang tải Google Trends…</p>
      </article>
    )
  }

  if (series.isError) {
    return (
      <article className="rounded-3xl border border-line bg-white p-6">
        <p role="alert">Không tải được danh sách địa danh.</p>
        <button className="chip mt-3" onClick={() => void series.refetch()}>
          Thử lại
        </button>
      </article>
    )
  }

  const eventItems = (events.data?.items ?? []).filter(event => event.geo_id === current?.geo_id)
    .sort((a, b) => a.start_date.localeCompare(b.start_date) || a.event_sk.localeCompare(b.event_sk))
  const firstEventMonth = eventItems[0]?.start_date.slice(0, 7)
  const lastEventMonth = eventItems.map(event => event.end_date.slice(0, 7)).sort().at(-1)
  const windowStart = firstEventMonth ? shiftMonth(firstEventMonth, -3) : undefined
  const windowEnd = lastEventMonth ? shiftMonth(lastEventMonth, 3) : undefined
  const monthlyItems = [...(monthly.data?.items ?? [])].sort((a, b) => a.period_start.localeCompare(b.period_start))
  const months = withEvents && windowStart && windowEnd ? (() => {
    const result: string[] = []
    for (let month = windowStart; month <= windowEnd; month = shiftMonth(month, 1)) result.push(month)
    return result
  })() : monthlyItems.map(item => item.period_start.slice(0, 7))
  const scores = new Map(monthlyItems.map(item => [item.period_start.slice(0, 7), item.interest_score]))
  const points = months.map((month, index) => ({
    index,
    month,
    interest: scores.get(month) ?? null,
  }))
  const visibleEvents = withEvents ? eventItems.filter(event => !hiddenEventIds.has(event.event_sk)) : []
  const toggleEvent = (eventId: string) => setHiddenEventIds(previous => {
    const next = new Set(previous)
    if (next.has(eventId)) next.delete(eventId)
    else next.add(eventId)
    return next
  })
  const eventColor = (event: TourismEvent) => {
    const index = eventItems.findIndex(item => item.event_sk === event.event_sk)
    return `hsl(${(Math.max(index, 0) * 137.508 + 32) % 360} 62% 44%)`
  }
  const eventsForMonth = (month: string) => visibleEvents.filter(event =>
    month >= event.start_date.slice(0, 7) && month <= event.end_date.slice(0, 7),
  )
  const title = withEvents ? 'Xu hướng tìm kiếm và sự kiện' : 'Mức quan tâm tìm kiếm theo thời gian'

  return (
    <article
      aria-label={title}
      className="min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-7"
    >
      <p className="text-xs font-semibold uppercase tracking-widest text-muted">
        {withEvents ? '2.1 · Google Trends + Events · Đánh dấu tháng có sự kiện' : '1.1 · Google Trends · Biểu đồ đường'}
      </p>
      <h3 className="mt-2 text-2xl font-semibold">
        {title}
      </h3>
      <p className="mt-2 text-sm text-muted">
        Theo dõi mức quan tâm của người tìm kiếm tại Việt Nam
        đối với từng từ khóa du lịch.
      </p>

      {withEvents && events.isPending ? <p role="status" className="py-10 text-sm">Đang tải danh sách sự kiện…</p>
      : withEvents && events.isError ? <div role="alert" className="py-10 text-sm">Không tải được sự kiện. <button className="chip" onClick={() => void events.refetch()}>Thử lại</button></div>
      : !current ? (
        <p className="py-10 text-sm text-muted">Chưa có dữ liệu.</p>
      ) : (
        <>
          <label className="mt-5 flex flex-wrap items-center gap-3 text-sm">
            Địa danh
            <select
              className="max-w-full rounded-xl border border-line bg-slate-50 px-3 py-2"
              value={group}
              onChange={event => { setSelectedId(event.target.value); setHiddenEventIds(new Set()) }}
            >
              {availableSeries.map(item => (
                <option
                  key={item.normalization_group}
                  value={item.normalization_group}
                >
                  {item.geo_name} — {item.keyword}
                </option>
              ))}
            </select>
          </label>

          {withEvents && <div className="mt-4 rounded-2xl border border-amber-200 bg-amber-50 p-4">
            <h4 className="text-lg font-semibold">{eventItems.length} sự kiện tại {current.geo_name}</h4>
            <p className="mt-2 text-xs text-muted">Mỗi sự kiện có một màu riêng. Bấm chú giải để tắt/mở; sự kiện cùng tháng được xếp thành các dải màu để nhìn thấy tất cả.</p>
          </div>}

          <p className="mt-3 text-sm font-medium">
            Từ khóa: {current.keyword}
          </p>

          {withEvents && windowStart && windowEnd && <p className="mt-2 text-sm text-muted">
            Khoảng xem: {windowStart} → {windowEnd} · Mở rộng 3 tháng trước sự kiện sớm nhất và 3 tháng sau sự kiện muộn nhất. Đường chỉ hiển thị tháng có dữ liệu; điểm 0–100 giữ nguyên chuẩn hóa gốc.
          </p>}

          {monthly.isPending || (withEvents && events.isPending) ? (
            <p role="status" className="py-16 text-sm text-muted">
              Đang tải chuỗi tìm kiếm…
            </p>
          ) : monthly.isError ? (
            <div role="alert" className="py-10 text-sm">
              Không tải được dữ liệu tháng.
              <button
                className="chip ml-3"
                onClick={() => void monthly.refetch()}
              >
                Thử lại
              </button>
            </div>
          ) : withEvents && events.isError ? (
            <p role="alert" className="py-10 text-sm text-muted">Chưa xác định được khoảng thời gian sự kiện. Vui lòng thử tải lại sự kiện bên dưới.</p>
          ) : points.length === 0 ? (
            <p className="py-16 text-sm text-muted">
              {withEvents
                ? eventItems.length === 0
                  ? 'Địa phương này chưa có sự kiện trong dữ liệu đang phục vụ. Chọn địa phương khác.'
                  : 'Thời gian sự kiện không giao với những tháng Google Trends hiện có.'
                : 'Chưa có điểm dữ liệu cho từ khóa này.'}
            </p>
          ) : (
            <>
              <div
                className="mt-5 h-[340px] w-full min-w-0"
                role="img"
                aria-label={`Mức quan tâm theo tháng của ${current.keyword}`}
              >
                <ResponsiveContainer width="100%" height="100%">
                  <LineChart
                    data={points}
                    margin={{ top: 15, right: 20, bottom: 10, left: 0 }}
                    accessibilityLayer
                  >
                    <CartesianGrid
                      vertical={false}
                      stroke="#e2e8eb"
                      strokeDasharray="3 3"
                    />
                    <XAxis
                      dataKey="index"
                      type="number"
                      domain={[-0.5, points.length - 0.5]}
                      allowDecimals={false}
                      tickFormatter={value => points[Math.round(Number(value))]?.month ?? ''}
                      minTickGap={45}
                      tick={{ fontSize: 11 }}
                      tickLine={false}
                    />
                    <YAxis
                      domain={[0, 100]}
                      ticks={[0, 25, 50, 75, 100]}
                      width={38}
                      tick={{ fontSize: 11 }}
                      axisLine={false}
                      tickLine={false}
                    />
                    {withEvents && points.flatMap(point => {
                      const matching = eventsForMonth(point.month)
                      return matching.map((event, index) => (
                        <ReferenceArea key={`${point.month}-${event.event_sk}`}
                          x1={point.index - 0.5} x2={point.index + 0.5}
                          y1={index * 100 / matching.length} y2={(index + 1) * 100 / matching.length}
                          fill={eventColor(event)} fillOpacity={0.2}
                          stroke={eventColor(event)} strokeOpacity={0.5} />
                      ))
                    })}
                    <Tooltip filterNull={false} content={({ active, payload }) => {
                      const point = payload?.[0]?.payload as (typeof points)[number] | undefined
                      if (!active || !point) return null
                      const matching = eventsForMonth(point.month)
                      return <div className="max-w-xs rounded-xl border border-line bg-white p-3 text-xs shadow-lg">
                        <p className="font-semibold">Tháng {point.month}</p>
                        <p className="mt-1">{point.interest === null ? 'Chưa có dữ liệu Trends' : `Mức quan tâm: ${point.interest}/100`}</p>
                        {withEvents && events.isSuccess && <p className="mt-2">{matching.length} sự kiện theo ngày nguồn</p>}
                        {matching.slice(0, 4).map(event => <p key={event.event_sk} className="mt-1 flex items-start gap-2"><span className="mt-1 h-2 w-2 shrink-0 rounded-full" style={{ backgroundColor: eventColor(event) }} />{event.event_name}</p>)}
                        {matching.length > 4 && <p>Và {matching.length - 4} sự kiện khác; xem danh sách bên dưới.</p>}
                      </div>
                    }} />
                    <Line
                      type="linear"
                      dataKey="interest"
                      name="Mức quan tâm"
                      stroke="#33857c"
                      strokeWidth={2.5}
                      dot={withEvents || points.length === 1 ? { r: 4, fill: '#33857c', stroke: '#fff', strokeWidth: 2 } : false}
                      activeDot={{ r: 5 }}
                      connectNulls={false}
                      isAnimationActive={false}
                    />
                  </LineChart>
                </ResponsiveContainer>
              </div>

              {withEvents && points.some(point => point.interest === null) && <p className="mt-3 text-xs text-muted">Một số tháng chưa có dữ liệu Trends: đường để trống, vùng đánh dấu sự kiện vẫn được giữ.</p>}

              <p className="mt-2 text-xs text-muted">
                {points.length} tháng · {points[0].month}
                {' → '}
                {points[points.length - 1].month}
              </p>
            </>
          )}

          {withEvents && <section className="mt-5 rounded-xl border border-line p-4" aria-label="Sự kiện trong khoảng biểu đồ">
            <p className="text-sm font-semibold">Bấm tên để tắt/mở sự kiện · Đường xanh: mức quan tâm tìm kiếm</p>
            <div className="mt-3 flex flex-wrap gap-2">
              <button type="button" className="chip text-xs" onClick={() => setHiddenEventIds(new Set())}>Hiện tất cả</button>
              <button type="button" className="chip text-xs" onClick={() => setHiddenEventIds(new Set(eventItems.map(event => event.event_sk)))}>Ẩn tất cả</button>
            </div>
            <ul className="mt-3 grid gap-2 sm:grid-cols-2" aria-label="Chú giải màu sự kiện">
              {eventItems.map(event => <li key={event.event_sk}>
                <button type="button" aria-pressed={!hiddenEventIds.has(event.event_sk)} onClick={() => toggleEvent(event.event_sk)}
                  className={`flex w-full items-start gap-2 rounded-lg border border-line p-2 text-left text-xs focus-visible:outline focus-visible:outline-2 focus-visible:outline-brand ${hiddenEventIds.has(event.event_sk) ? 'opacity-50' : 'bg-slate-50'}`}>
                <span className="mt-0.5 h-3 w-3 shrink-0 rounded" style={{ backgroundColor: eventColor(event) }} />
                <span><span className={hiddenEventIds.has(event.event_sk) ? 'line-through' : ''}>{event.event_name}</span><span className="mt-1 block text-muted">{event.start_date} → {event.end_date} · {hiddenEventIds.has(event.event_sk) ? 'Đang ẩn' : 'Đang hiện'}</span></span>
                </button>
              </li>)}
            </ul>
            {events.isPending ? <p role="status" className="mt-2 text-sm">Đang tải sự kiện…</p>
              : events.isError ? <div role="alert" className="mt-2 text-sm">Không tải được sự kiện. <button className="chip" onClick={() => void events.refetch()}>Thử lại</button></div>
                : monthly.isSuccess && points.length > 0 && <>
                  <p className="mt-2 text-sm">{visibleEvents.length} sự kiện giao với khoảng biểu đồ tại {current.geo_name}.</p>
                  {visibleEvents.length > 0 && <details className="mt-3">
                    <summary className="cursor-pointer text-sm font-medium">Xem tên và thời gian sự kiện</summary>
                    <ul className="mt-3 space-y-3 text-sm">
                      {visibleEvents.map(event => <li key={event.event_sk}>
                        <p className="font-medium">{event.event_name}</p>
                        <p className="text-xs text-muted">{event.start_date} → {event.end_date} · Ngày theo nguồn, chưa xác minh độ chính xác</p>
                        {/^https?:\/\//i.test(event.source_url) && <a className="text-brand underline" href={event.source_url} target="_blank" rel="noopener noreferrer">Xem nguồn sự kiện</a>}
                      </li>)}
                    </ul>
                  </details>}
                </>}
            <p className="mt-3 text-xs text-muted">Các dải màu xếp chồng chỉ giúp phân biệt sự kiện cùng tháng; chiều cao và vị trí dải không phải điểm Trends hoặc mức tác động. Tắt/mở sự kiện không thay đổi đường Trends hay khung thời gian. Trùng thời gian không chứng minh quan hệ nhân quả.</p>
          </section>}

          <p className="mt-5 text-xs leading-relaxed text-muted">
            Chỉ số tương đối 0–100, không phải số lượt tìm kiếm.
            Mỗi từ khóa được chuẩn hóa riêng trên toàn cửa sổ truy vấn
            {' '}{current.request_start} đến {current.request_end}.
            Không dùng điểm để xếp hạng độ phổ biến giữa các địa danh.
          </p>
          <p className="mt-2 text-xs text-muted">
            Nguồn Google Trends · Đã loại tháng đang mở tại thời điểm thu thập.
          </p>
        </>
      )}
    </article>
  )
}
