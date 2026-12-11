import { DataNotes } from '../../shared/components/UI'
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getJson } from '../../api/client'

type Series = {
  normalization_group: string; geo_name: string; keyword: string
  request_start: string; request_end: string
}
type Point = { period_start: string; interest_score: number }
const months = Array.from({ length: 12 }, (_, index) => index + 1)

function color(score: number | null) {
  if (score === null) return '#e8edf0'
  return score === 0 ? '#f1f8fc' : score < 25 ? '#d3e8f4' : score < 50 ? '#94c6df'
    : score < 75 ? '#459bbf' : '#155d83'
}

export function TrendsSeasonalityHeatmap({ normalizationGroup, onSeriesChange }: {
  normalizationGroup: string
  onSeriesChange: (group: string) => void
}) {
  const [selectedMonth, setSelectedMonth] = useState<{ group: string; month: string } | null>(null)
  const series = useQuery({
    queryKey: ['google-trends-series'],
    queryFn: ({ signal }) => getJson<{ items: Series[] }>('/api/v1/trends/series', undefined, signal),
  })
  const current = series.data?.items.find(item => item.normalization_group === normalizationGroup) ?? series.data?.items[0]
  const group = current?.normalization_group ?? ''
  const monthly = useQuery({
    queryKey: ['google-trends-monthly', group], enabled: Boolean(group),
    queryFn: ({ signal }) => getJson<{ items: Point[] }>('/api/v1/trends/monthly',
      new URLSearchParams({ normalization_group: group }), signal),
  })
  const points = monthly.data?.items ?? []
  const values = new Map<string, number | null>()
  let invalidCount = 0
  for (const point of points) {
    const month = point.period_start.slice(0, 7)
    if (values.has(month) || !Number.isFinite(point.interest_score) || point.interest_score < 0 || point.interest_score > 100) {
      values.set(month, null)
      invalidCount += 1
    } else values.set(month, point.interest_score)
  }
  const firstYear = current ? Number(current.request_start.slice(0, 4)) : 0
  const lastYear = current ? Number(current.request_end.slice(0, 4)) : 0
  const years = firstYear > 0 && lastYear >= firstYear && lastYear - firstYear < 100
    ? Array.from({ length: lastYear - firstYear + 1 }, (_, index) => firstYear + index) : []
  const activeMonth = selectedMonth?.group === group ? selectedMonth.month : null
  const activeScore = activeMonth ? values.get(activeMonth) : null

  return <article className="min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-7" aria-label="Mùa vụ tìm kiếm theo tháng">
    <p className="text-xs font-semibold uppercase tracking-widest text-muted">Google Trends · Mùa vụ tìm kiếm</p>
    <h3 className="mt-2 text-xl font-semibold">Những tháng nào thường được tìm kiếm nhiều?</h3>
    <p className="mt-3 text-sm text-muted">Mỗi hàng là một năm. Ô đậm hơn: mức quan tâm cao hơn trong cùng từ khóa.</p>
    {series.isPending ? <p role="status" className="py-10 text-sm">Đang tải từ khóa…</p>
      : series.isError ? <div role="alert" className="py-10 text-sm">Không tải được từ khóa. <button className="chip" onClick={() => void series.refetch()}>Thử lại</button></div>
        : !current ? <p role="status" className="py-10 text-sm">Chưa có chuỗi tìm kiếm.</p>
          : <>
            <label className="mt-4 grid gap-2 text-sm">Từ khóa đang xem (đồng bộ với biểu đồ đường)
              <select className="min-w-0 w-full rounded-xl border border-line bg-slate-50 px-3 py-2" value={group} onChange={event => onSeriesChange(event.target.value)}>
                {series.data.items.map(item => <option key={item.normalization_group} value={item.normalization_group}>{item.geo_name} - {item.keyword}</option>)}
              </select>
            </label>
            {monthly.isPending ? <p role="status" className="py-12 text-sm">Đang tải điểm theo tháng…</p>
              : monthly.isError ? <div role="alert" className="py-10 text-sm">Không tải được dữ liệu tháng. <button className="chip" onClick={() => void monthly.refetch()}>Thử lại</button></div>
                : !points.length || !years.length ? <p role="status" className="py-12 text-sm">Chưa có dữ liệu tháng để vẽ.</p>
                  : <>
                    {invalidCount > 0 && <p role="alert" className="mt-3 text-xs text-amber-800">Có tháng trùng hoặc điểm không hợp lệ. Ô tương ứng được để xám, không tự lấy trung bình.</p>}
                    <table className="mt-5 w-full table-fixed border-separate border-spacing-0.5 text-center text-[9px] sm:border-spacing-1 sm:text-xs">
                      <caption className="sr-only">Điểm Google Trends gốc 0–100 theo năm và tháng cho {current.keyword}</caption>
                      <thead><tr><th scope="col" className="w-[12%] text-left">Năm</th>{months.map(month => <th scope="col" key={month} className="py-2 font-medium">T{month}</th>)}</tr></thead>
                      <tbody>{years.map(year => <tr key={year}><th scope="row" className="text-left font-medium">{year}</th>
                        {months.map(month => {
                          const key = `${year}-${String(month).padStart(2, '0')}`
                          const score = values.get(key) ?? null
                          const description = score === null ? 'Chưa có dữ liệu' : `${score}/100`
                          return <td key={key} className="p-0"><button type="button"
                            className={`min-h-10 w-full rounded py-2 focus-visible:outline focus-visible:outline-2 focus-visible:outline-brand ${activeMonth === key ? 'ring-2 ring-brand' : ''}`}
                            style={{ backgroundColor: color(score), color: score !== null && score >= 75 ? '#fff' : '#163e56' }}
                            aria-label={`Tháng ${month}/${year}: ${description}`} aria-pressed={activeMonth === key}
                            title={`${current.keyword} · ${key}: ${description}`}
                            onClick={() => setSelectedMonth({ group, month: key })}>{score ?? '—'}</button></td>
                        })}
                      </tr>)}</tbody>
                    </table>
                    <div className="mt-3 flex flex-wrap gap-3 text-xs text-muted" aria-label="Chú giải điểm Trends">
                      {[[0, '0'], [12, '1–24'], [35, '25–49'], [60, '50–74'], [90, '75–100']].map(([score, label]) => <span key={String(label)} className="inline-flex items-center gap-1"><span className="h-3 w-3 rounded" style={{ backgroundColor: color(Number(score)) }} />{label}</span>)}
                      <span className="inline-flex items-center gap-1"><span className="h-3 w-3 rounded" style={{ backgroundColor: color(null) }} />Chưa có dữ liệu</span>
                    </div>
                    {activeMonth && <div className="mt-4 rounded-xl bg-slate-50 p-4 text-sm" aria-live="polite"><p className="font-semibold">{current.keyword} · {activeMonth}</p><p className="mt-1">{activeScore === null || activeScore === undefined ? 'Tháng này chưa có dữ liệu hợp lệ trong bản đang phục vụ.' : `Mức quan tâm: ${activeScore}/100.`}</p></div>}
                    <p className="mt-3 text-xs text-muted">{values.size} tháng có bản ghi · Ô xám không phải điểm 0. Tháng chưa thu thập hoặc bị loại vì đang mở tại thời điểm thu thập để trống.</p>
                  </>}
            <DataNotes><p>Nguồn Google Trends · Giữ nguyên chuẩn hóa trên cửa sổ {current.request_start} → {current.request_end}, không chuẩn hóa lại từng năm. Chỉ so sánh trong cùng từ khóa/nhóm chuẩn hóa; không xếp hạng địa phương. Điểm không phải số lượt tìm kiếm hoặc lượng khách. Mẫu lặp theo tháng chỉ gợi ý mùa vụ, không phải dự báo.</p></DataNotes>
          </>}
  </article>
}
