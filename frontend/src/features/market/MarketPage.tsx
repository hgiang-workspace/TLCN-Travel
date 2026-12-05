import { FoodyProvinceMap } from './FoodyProvinceMap'
import { TransportComparison } from './TransportComparison'
import { useState } from 'react'
import { ArrowUpRight, BarChart3, ChartNoAxesCombined, Globe2, Layers3 } from 'lucide-react'
import { GoogleTrendsChart } from './GoogleTrendChart'
import {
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
    <div className="market-studio">
      <header className="market-hero">
        <div className="market-hero-copy"><span className="studio-kicker"><span /> MARKET INTELLIGENCE</span>
          <h1>Phân tích du lịch</h1><div className="hero-subheading">Góc nhìn từ dữ liệu.</div>
          <p>Đọc xu hướng. Hiểu trải nghiệm. Khám phá những chuyển động của du lịch Việt Nam.</p>
          <div className="hero-topics"><span><ChartNoAxesCombined size={14} /> Xu hướng</span><span><Globe2 size={14} /> Đa nguồn</span><span><Layers3 size={14} /> Bằng chứng</span></div>
        </div>
        <div className="market-hero-art" aria-hidden="true"><div className="hero-orbit orbit-one" /><div className="hero-orbit orbit-two" /><div className="hero-orbit orbit-three" /><div className="hero-compass"><Globe2 size={65} strokeWidth={.7} /></div><span className="hero-art-label">VIETNAM<br /><strong>EXPLORE THE PERSPECTIVE</strong></span><ArrowUpRight className="hero-art-arrow" size={25} /></div>
      </header>
      <div className="studio-section-heading"><div><BarChart3 size={17} /><h2>Không gian phân tích</h2></div><span>CHỌN MỘT GÓC NHÌN BÊN DƯỚI</span></div>

      <div
        role="tablist"
        aria-label="Nhóm phân tích du lịch"
        className="studio-tabs mt-6 flex flex-wrap gap-3"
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
            <span className="studio-tab-number" aria-hidden="true">0{index + 1}</span>{title}<ArrowUpRight size={15} aria-hidden="true" />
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
