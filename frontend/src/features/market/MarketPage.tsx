import { FoodyProvinceMap } from './FoodyProvinceMap'
import { TransportComparison } from './TransportComparison'
import { useState } from 'react'
import { ArrowUpRight, ChartNoAxesCombined } from 'lucide-react'
import { GoogleTrendsChart } from './GoogleTrendChart'
import { TikTokDashboard } from './TikTokDashboard'
import { TripAdvisorAspectBars } from './TripAdvisorAspectBars'
import { TrendsSeasonalityHeatmap } from './TrendsSeasonalityHeatmap'
import { WeatherChart } from './WeatherChart'
import { WeatherTrendsChart } from './WeatherTrendsChart'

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
  return <div className="mt-5 space-y-5">
    <GoogleTrendsChart withEvents />
    <TikTokDashboard />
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
      <header className="mb-4 flex items-center gap-3 rounded-2xl bg-[#164b3e] px-5 py-4 sm:px-6">
        <ChartNoAxesCombined aria-hidden="true" size={22} className="text-[#e6cb83]" />
        <h1 className="m-0 text-xl font-semibold tracking-tight text-white sm:text-2xl">Phân tích du lịch</h1>
      </header>

      <div
        role="tablist"
        aria-label="Nhóm phân tích du lịch"
        className="studio-tabs mt-4 flex flex-wrap gap-3"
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

    </div>
  )
}
