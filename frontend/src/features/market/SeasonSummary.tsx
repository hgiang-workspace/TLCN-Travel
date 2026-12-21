import type { AnalyticsMonth } from '../../api/businessAnalytics'

export function SeasonSummary({ months, showRain }: { months: AnalyticsMonth[]; showRain: boolean }) {
  const ranked = months.filter(m => m.interest_score != null)
    .sort((a, b) => Number(b.interest_score) - Number(a.interest_score))
  const rain = months.filter(m => m.rain_sum_mm != null)
    .sort((a, b) => Number(a.rain_sum_mm) - Number(b.rain_sum_mm))
  const peak = ranked[0]
  const dry = rain[0]
  const wettest = rain.at(-1)?.rain_sum_mm ?? 0
  const gap = ranked.find(m => !m.events.length)
  const cards = [
    ['Quan tâm cao nhất', peak ? peak.month + ' · ' + peak.interest_score + '/100' : 'Thiếu dữ liệu',
      peak ? peak.events.length + ' sự kiện được ghi nhận' : ''],
    ['Ít mưa nhất', showRain && dry ? dry.month + ' · ' + dry.rain_sum_mm + ' mm' : 'Thiếu dữ liệu',
      showRain ? rain.length + '/' + months.length + ' tháng có số liệu mưa' : 'Chưa có điểm đo phù hợp'],
    ['Tháng chưa ghi nhận sự kiện', gap ? gap.month + ' · ' + gap.interest_score + '/100' : 'Không có tháng phù hợp',
      gap ? 'Mức quan tâm cao nhất trong nhóm này' : ''],
  ]
  return <>
    {showRain && <div className="mt-1 pl-[38px] pr-5">
      <div className="flex h-5 gap-px overflow-hidden rounded">
        {months.map(m => {
          const mm = m.rain_sum_mm
          const label = m.month + (mm == null ? ' · Thiếu dữ liệu mưa' : ' · ' + mm + ' mm')
          return <span key={m.month} title={label} role="img" aria-label={label}
            className="min-w-0 flex-1" style={{ background: mm == null ? '#e2e8f0' : 'rgba(3, 105, 161, ' + (0.15 + 0.85 * mm / (wettest || 1)) + ')' }} />
        })}
      </div>
      <p className="mt-2 text-xs text-muted">{rain.length ? 'Mưa 0–' + wettest + ' mm · Xám: thiếu dữ liệu' : 'Chưa có số liệu mưa trong kỳ.'}</p>
    </div>}
    <dl className="mt-5 grid gap-3 md:grid-cols-3">
      {cards.map(([title, value, detail]) => <div key={title} className="rounded-2xl bg-slate-50 p-4">
        <dt className="text-sm text-muted">{title}</dt>
        <dd className="my-1 text-lg font-semibold">{value}</dd>
        <dd className="text-xs text-muted">{detail}</dd>
      </div>)}
    </dl>
  </>
}
