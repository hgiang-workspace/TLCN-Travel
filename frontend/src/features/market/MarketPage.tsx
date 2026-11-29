import { FoodyProvinceMap } from './FoodyProvinceMap'
import { TransportComparison } from './TransportComparison'
import { useState } from 'react'
import { GoogleTrendsChart } from './GoogleTrendChart'
import {
  PageIntro,
  DataNotes,
} from '../../shared/components/UI'
import { TikTokVideoCharts } from './TikTokVideoCharts'
import { CommentWordCloud } from './CommentWordCloud'
import { TripAdvisorAspectBars } from './TripAdvisorAspectBars'
import { TrendsSeasonalityHeatmap } from './TrendsSeasonalityHeatmap'
import { WeatherChart } from './WeatherChart'
import { WeatherTrendsChart } from './WeatherTrendsChart'
import { WeatherEventsChart } from './WeatherEventsChart'

const tabs = [
  'Xu hướng du lịch',
  'Sự kiện & mạng xã hội',
  'Dịch vụ & di chuyển',
] as const

function TourismDashboard() {
  const [trendGroup, setTrendGroup] = useState('')
  return <div className="mt-5 space-y-5">
    <GoogleTrendsChart normalizationGroup={trendGroup} onSeriesChange={setTrendGroup} />
    <TrendsSeasonalityHeatmap normalizationGroup={trendGroup} onSeriesChange={setTrendGroup} />
    <WeatherChart />
    <WeatherTrendsChart />
  </div>
}

function MarketingDashboard() {
  const [collectionKeyword, setCollectionKeyword] = useState('')
  return <div className="mt-5 space-y-5">
    <GoogleTrendsChart withEvents />
    <WeatherEventsChart />
    <TikTokVideoCharts keyword={collectionKeyword} onKeywordChange={setCollectionKeyword} />
    <CommentWordCloud />
  </div>
}
function QualityDashboard() {
  return (
    <div>
      <section className="mt-5 grid gap-5 xl:grid-cols-2" aria-label="Phát triển du lịch và giao thông">
        <FoodyProvinceMap />
        <TripAdvisorAspectBars />
      </section>
      <div className="mt-5"><TransportComparison /></div>

    </div>
  )
}

export function MarketPage() {
  const [tab, setTab] = useState(0)

  return (
    <div>
      <PageIntro
        title="Phân tích du lịch"
      />

      <div
        role="tablist"
        aria-label="Nhóm phân tích du lịch"
        className="mt-6 flex flex-wrap gap-3"
      >
        {tabs.map((title, index) => (
          <button
            key={title}
            id={`analysis-tab-${index}`}
            role="tab"
            aria-selected={tab === index}
            aria-controls={`analysis-panel-${index}`}
            className={`chip ${tab === index ? 'chip-active' : ''}`}
            onClick={() => setTab(index)}
          >
            {title}
          </button>
        ))}
      </div>

      <section
        role="tabpanel"
        id={`analysis-panel-${tab}`}
        aria-labelledby={`analysis-tab-${tab}`}
      >
        {tab === 0 ? <TourismDashboard /> : tab === 1 ? <MarketingDashboard /> : <QualityDashboard />}
      </section>

      <DataNotes>
        <p>Số liệu trong tập thu thập, không đại diện toàn bộ thị trường hoặc lượng khách.</p>
        <p>Biểu đồ TripAdvisor chỉ dùng số lượt đề cập khía cạnh. Tỷ lệ cảm xúc chưa được mở lại do lỗi nhãn đã audit.</p>
      </DataNotes>
    </div>
  )
}
