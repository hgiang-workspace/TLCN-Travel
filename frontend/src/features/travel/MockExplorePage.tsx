import { Link } from 'react-router'
import { useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ArrowLeft, ArrowUpRight, CalendarDays, Cloud, CloudRain, Search, Sun } from 'lucide-react'
import { normalizeTravelText, travelService } from '../../services/travelService'
import type { PlaceCategory, TravelPlace } from '../../types/travel'
import { ProvinceMap } from './ProvinceMap'
import { MockBadge, PlaceDetailDrawer, TravelEmpty, TravelImage, TravelLoading, TravelPlaceCard } from './TravelUI'

const categories = [['attraction', 'Tham quan'], ['food', 'Ăn uống'], ['stay', 'Lưu trú'], ['events', 'Sự kiện']] as const
const weatherLabels = { sunny: 'Nắng', cloudy: 'Nhiều mây', rainy: 'Mưa' }
export function MockExplorePage() {
  const [provinceName, setProvinceName] = useState('')
  const [query, setQuery] = useState('')
  const [category, setCategory] = useState<PlaceCategory | 'events'>('attraction')
  const [active, setActive] = useState<TravelPlace | null>(null)
  const sidebar = useRef<HTMLElement>(null)
  const provinces = useQuery({ queryKey: ['travel', 'mock', 'provinces'], queryFn: travelService.getProvinces })
  const places = useQuery({ queryKey: ['travel', 'mock', 'places'], queryFn: () => travelService.getPlaces() })
  const province = provinces.data?.find(p => p.mapName === provinceName)
  const weather = useQuery({ queryKey: ['travel', 'mock', 'weather', province?.id], queryFn: () => travelService.getWeather(province!.id), enabled: Boolean(province) })
  const events = useQuery({ queryKey: ['travel', 'mock', 'events', province?.id], queryFn: () => travelService.getEvents(province!.id), enabled: Boolean(province) })
  const needle = normalizeTravelText(query.trim())
  const shown = (places.data ?? []).filter(p => (!provinceName || p.provinceId === province?.id)
    && (!provinceName || p.category === category) && normalizeTravelText(`${p.name} ${p.provinceName} ${p.tags.join(' ')}`).includes(needle))
  const chooseProvince = (name: string) => {
    setProvinceName(name); setQuery(''); setCategory('attraction')
    if (sidebar.current) sidebar.current.scrollTop = 0
  }
  const today = weather.data?.[0]
  return <div className="travel-page travel-explore-page">
    <div className="travel-explore-top"><div><p className="travel-eyebrow">MỘT CHUYẾN ĐI, NHIỀU KHÁM PHÁ</p><h1>Tìm một nơi để yêu.</h1></div><MockBadge /></div>
    <div className="travel-explore-workspace">
      <aside ref={sidebar} className="travel-discovery-sidebar" aria-label="Khám phá điểm đến">
        <label className="travel-search"><Search size={18} /><input aria-label="Tìm địa điểm minh họa" placeholder={provinceName ? 'Tìm trong điểm đến này…' : 'Bạn muốn đi đâu?'} value={query} onChange={e => setQuery(e.target.value)} /></label>
        <Link className="explore-advanced-link" to="/explore">← Tìm theo sở thích</Link>
        {provinces.isPending || places.isPending ? <TravelLoading /> : provinces.isError || places.isError ? <TravelEmpty title="Chưa tải được điểm đến"><button className="travel-secondary" onClick={() => { void provinces.refetch(); void places.refetch() }}>Thử lại</button></TravelEmpty> : provinceName ? <>
          <button className="travel-back" onClick={() => chooseProvince('')}><ArrowLeft size={15} />Tất cả điểm đến</button>
          {province ? <>
            <div className="travel-province-cover"><TravelImage src={province.cover} alt={province.name} /><h2>{province.name}</h2></div>
            <div className="travel-province-intro"><p>{province.description}</p>{today && <span className="travel-weather-now"><Sun size={17} />{today.low}–{today.high}°C</span>}</div>
            <div className="travel-category-tabs" role="tablist" aria-label="Loại trải nghiệm">{categories.map(([key, label]) => <button key={key} role="tab" aria-selected={category === key} onClick={() => setCategory(key)}>{label}</button>)}</div>
            {category === 'events' ? events.isPending ? <TravelLoading label="Đang tải sự kiện…" /> : events.isError ? <TravelEmpty title="Chưa tải được sự kiện"><button onClick={() => void events.refetch()}>Thử lại</button></TravelEmpty> : !events.data?.length ? <TravelEmpty title="Chưa có sự kiện" /> : <div className="travel-event-list">{events.data.map(event => <button key={event.id} onClick={() => setActive(places.data!.find(p => p.id === event.placeId) ?? null)}><CalendarDays size={23} /><span><small>{new Date(`${event.date}T12:00:00`).toLocaleDateString('vi-VN')}</small><strong>{event.title}</strong><p>{event.description}</p></span><ArrowUpRight size={16} /></button>)}</div>
              : shown.length ? <div className="travel-discovery-list">{shown.map(place => <TravelPlaceCard key={place.id} place={place} onOpen={() => setActive(place)} />)}</div> : <TravelEmpty title="Chưa có địa điểm phù hợp" />}
            <details className="travel-weather-week"><summary>Thời tiết 7 ngày</summary>{weather.isPending ? <p>Đang tải thời tiết…</p> : weather.isError ? <p>Chưa tải được thời tiết.</p> : weather.data?.map(day => {
              const Icon = day.condition === 'rainy' ? CloudRain : day.condition === 'cloudy' ? Cloud : Sun
              return <div key={day.id}><time dateTime={day.date}>{new Date(`${day.date}T12:00:00`).toLocaleDateString('vi-VN', { day: 'numeric', month: 'numeric' })}</time><Icon size={16} /><span>{weatherLabels[day.condition]}</span><strong>{day.low}–{day.high}°C</strong></div>
            })}</details>
          </> : <TravelEmpty title={`Chưa có dữ liệu cho ${provinceName}`}><p>Hãy khám phá một điểm đến khác.</p><button className="travel-secondary" onClick={() => chooseProvince('')}>Về bản đồ Việt Nam</button></TravelEmpty>}
        </> : query.trim() ? <><h2 className="travel-section-title">Kết quả khám phá</h2>{shown.length ? <div className="travel-discovery-list">{shown.map(place => <TravelPlaceCard key={place.id} place={place} onOpen={() => setActive(place)} />)}</div> : <TravelEmpty title="Chưa tìm thấy địa điểm" />}</> : <>
          <h2 className="travel-section-title">Điểm đến nổi bật</h2><div className="travel-featured-list">{(places.data ?? []).filter(p => p.category === 'attraction').filter((_, i) => i % 5 === 0).map(place => <button key={place.id} onClick={() => setActive(place)}><TravelImage src={place.images[0]} alt={place.name} /><span><strong>{place.name}</strong><small>{place.provinceName}</small></span><ArrowUpRight size={16} /></button>)}</div>
          <h2 className="travel-section-title">Bạn sẽ đi đâu tiếp?</h2><div className="travel-province-cards">{provinces.data?.map(p => <button key={p.id} onClick={() => chooseProvince(p.mapName)}><TravelImage src={p.cover} alt={p.name} /><span><strong>{p.name}</strong><small>Khám phá điểm đến<ArrowUpRight size={13} /></small></span></button>)}</div>
        </>}
      </aside>
      <ProvinceMap selectedName={provinceName} onSelect={chooseProvince} />
    </div>
    {active && <PlaceDetailDrawer place={active} onClose={() => setActive(null)} />}
  </div>
}
