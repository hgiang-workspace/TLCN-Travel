import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getGeographies, getTripAdvisorAspects } from '../../api/tripadvisor'
import { DataNotes } from '../../shared/components/UI'
import { formatCount } from '../../shared/format'

const aspects = [
  ['ambiance', 'Không gian'], ['service', 'Dịch vụ'], ['location', 'Vị trí'],
  ['speed', 'Tốc độ'], ['food', 'Ẩm thực'], ['price', 'Giá'], ['cleanliness', 'Vệ sinh'],
] as const
const columns = 'grid grid-cols-[5rem_minmax(0,1fr)_4rem] items-center gap-2 sm:grid-cols-[7rem_minmax(0,1fr)_5rem] sm:gap-4'

export function TripAdvisorAspectBars() {
  const [geography, setGeography] = useState('')
  const geographies = useQuery({ queryKey: ['b2b-geographies'], queryFn: () => getGeographies() })
  const options = [...(geographies.data?.items ?? [])].sort((a, b) => a.geo_name.localeCompare(b.geo_name, 'vi'))
  const selected = options.find(option => option.geo_id === geography)
  const geoId = selected?.geo_id ?? ''
  const scope = selected?.geo_name ?? 'Tất cả'
  const counts = useQuery({
    queryKey: ['tripadvisor-aspect-counts', geoId || 'all'],
    queryFn: () => getTripAdvisorAspects(geoId ? { geo_id: [geoId] } : {}),
  })
  const rows = aspects.map(([code, label], order) => {
    const matches = (counts.data ?? []).filter(row => row.aspect_code === code)
    const value = matches.length === 1 ? matches[0].aspect_review_count : null
    const invalid = matches.length > 1 || (value !== null && (!Number.isSafeInteger(value) || value < 0))
    return { code, label, order, count: invalid ? null : value, invalid }
  }).sort((a, b) => (b.count ?? -1) - (a.count ?? -1) || a.order - b.order)
  const maximum = Math.max(1, ...rows.map(row => row.count ?? 0))
  const unit = 10 ** Math.floor(Math.log10(maximum))
  const axisMaximum = Math.ceil(maximum / unit) * unit
  const ticks = Array.from({ length: 5 }, (_, index) => axisMaximum * index / 4).filter(Number.isInteger)

  return <article className="col-span-full min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-7" aria-label="Số review theo khía cạnh">
    <p className="text-xs font-semibold uppercase tracking-widest text-muted">TripAdvisor · Khía cạnh đánh giá</p>
    <h3 className="mt-2 text-xl font-semibold">Review thường nhắc đến điều gì?</h3>
    <p className="mt-2 text-sm text-muted">Mỗi thanh là số review đề cập một khía cạnh.</p>

    <label className="mt-5 flex flex-wrap items-center gap-3 text-sm">Địa phương
      <select className="max-w-full rounded-xl border border-line bg-white px-3 py-2.5" value={geoId}
        disabled={geographies.isPending} onChange={event => setGeography(event.target.value)}>
        <option value="">Tất cả</option>
        {options.map(option => <option key={option.geo_id} value={option.geo_id}>{option.geo_name}</option>)}
      </select>
    </label>
    {geographies.isError && <div role="alert" className="mt-3 text-sm text-muted">
      Chưa tải được danh sách địa phương. <button className="underline" onClick={() => void geographies.refetch()}>Thử lại địa phương</button>
    </div>}

    {counts.isPending ? <p role="status" className="py-16 text-sm text-muted">Đang tải số review…</p>
      : counts.isError ? <div role="alert" className="py-12 text-sm">
        Không tải được số review. <button className="chip ml-2" onClick={() => void counts.refetch()}>Thử lại số review</button>
      </div>
        : !counts.data.length ? <p role="status" className="py-12 text-sm text-muted">Chưa có dữ liệu khía cạnh cho lựa chọn này.</p>
          : <figure className="mt-6 min-w-0" aria-label={`Số review theo khía cạnh tại ${scope}`}>
            <figcaption className="mb-4 text-sm font-medium">{scope} · Số review đề cập</figcaption>
            <div className={`${columns} mb-2 text-[10px] text-muted sm:text-xs`} aria-hidden="true">
              <span>Khía cạnh</span>
              <div className="relative h-5">{ticks.map((tick, index) => <span key={tick} className={`absolute ${index === 0 ? '' : index === ticks.length - 1 ? '-translate-x-full' : '-translate-x-1/2'}`}
                style={{ left: `${tick / axisMaximum * 100}%` }}>{formatCount(tick)}</span>)}</div>
              <span className="text-right">Review</span>
            </div>
            <div role="list" aria-label="Các khía cạnh được đề cập" className="space-y-1">
              {rows.map(row => <div key={row.code} role="listitem"
                aria-label={`${row.label}: ${row.invalid ? 'Cần kiểm tra số liệu' : row.count === null ? 'Chưa có dữ liệu' : `${formatCount(row.count)} review`}`}
                className={`${columns} min-h-11 py-1`}>
                <span className="break-words text-xs sm:text-sm">{row.label}</span>
                <div className="relative h-7" aria-hidden="true">
                  {ticks.map(tick => <span key={tick} className="absolute inset-y-0 border-l border-dashed border-slate-200" style={{ left: `${tick / axisMaximum * 100}%` }} />)}
                  {row.count !== null && <span className="absolute inset-y-1 left-0 rounded-r-md bg-brand"
                    style={{ width: `${row.count / axisMaximum * 100}%` }} />}
                </div>
                <span className="text-right text-xs font-semibold tabular-nums sm:text-sm">
                  {row.invalid ? '!' : row.count === null ? '—' : formatCount(row.count)}
                </span>
              </div>)}
            </div>
            {rows.some(row => row.invalid) && <p role="alert" className="mt-3 text-xs text-amber-800">Số liệu đánh dấu “!” cần kiểm tra, chưa vẽ thanh.</p>}
          </figure>}
    <DataNotes><p>Nguồn TripAdvisor · Một review có thể nhắc nhiều khía cạnh; không cộng các thanh thành tổng review. “—” là thiếu dữ liệu, không phải 0. Đây là số lượt đề cập trong tập thu thập, không phải điểm hài lòng.</p></DataNotes>
  </article>
}
