import { useState } from 'react'
import { Link } from 'react-router'
import { CalendarPlus, Check, Search, X } from 'lucide-react'
import { normalizeTravelText } from '../../services/travelService'
import { useTravelState } from '../../state/travelStore'
import { categoryLabels } from '../../types/travel'
import type { TravelPlace } from '../../types/travel'
import { CreateTripDialog, MockBadge, PlaceDetailDrawer, TravelEmpty, TravelPlaceCard } from './TravelUI'

export function SavedPlacesPage() {
  const { saved, storageWarning } = useTravelState()
  const [query, setQuery] = useState('')
  const [province, setProvince] = useState('')
  const [category, setCategory] = useState('')
  const [selectedIds, setSelectedIds] = useState<string[]>([])
  const [active, setActive] = useState<TravelPlace | null>(null)
  const [creating, setCreating] = useState(false)
  const selected = saved.filter(place => selectedIds.includes(place.id))
  const provinces = [...new Set(saved.map(place => place.provinceName).filter((p): p is string => Boolean(p)))].sort((a, b) => a.localeCompare(b, 'vi'))
  const shown = saved.filter(place => (!province || (province === 'unknown' ? !place.provinceName : place.provinceName === province))
    && (!category || (place.category ?? 'unknown') === category)
    && normalizeTravelText(place.name).includes(normalizeTravelText(query.trim())))
  return <div className="travel-page travel-saved-page">
    <header className="travel-page-header"><div><p className="travel-eyebrow">GIỮ LẠI NHỮNG NƠI BẠN THÍCH</p><h1>Địa điểm đã lưu</h1><p>{saved.length} địa điểm cho những chuyến đi sắp tới.</p></div><MockBadge /></header>
    {storageWarning && <p role="status" className="travel-storage-warning">Chưa lưu được thay đổi trên thiết bị.</p>}
    <div className="travel-saved-toolbar"><label className="travel-search"><Search size={17} /><input aria-label="Tìm địa điểm đã lưu" placeholder="Tìm theo tên…" value={query} onChange={e => setQuery(e.target.value)} /></label>
      <label><span className="sr-only">Tỉnh thành đã lưu</span><select aria-label="Tỉnh thành đã lưu" value={province} onChange={e => setProvince(e.target.value)}><option value="">Tất cả tỉnh thành</option>{provinces.map(p => <option key={p}>{p}</option>)}{saved.some(p => !p.provinceName) && <option value="unknown">Chưa có địa phương</option>}</select></label>
      <label><span className="sr-only">Loại địa điểm đã lưu</span><select aria-label="Loại địa điểm đã lưu" value={category} onChange={e => setCategory(e.target.value)}><option value="">Tất cả loại hình</option>{Object.entries(categoryLabels).map(([id, label]) => <option key={id} value={id}>{label}</option>)}{saved.some(p => !p.category) && <option value="unknown">Chưa phân loại</option>}</select></label>
      <button className="travel-secondary" disabled={!shown.length} onClick={() => setSelectedIds(shown.every(p => selectedIds.includes(p.id)) ? selectedIds.filter(id => !shown.some(p => p.id === id)) : [...new Set([...selectedIds, ...shown.map(p => p.id)])])}><Check size={15} />{shown.length && shown.every(p => selectedIds.includes(p.id)) ? 'Bỏ chọn tất cả' : 'Chọn tất cả'}</button>
    </div>
    {!shown.length ? <TravelEmpty title={!saved.length ? 'Chưa có địa điểm đã lưu' : 'Chưa có địa điểm phù hợp'}><Link className="travel-secondary" to="/explore">Khám phá điểm đến</Link></TravelEmpty> : <div className="travel-saved-grid">{shown.map(place => <TravelPlaceCard key={place.id} place={place} onOpen={() => setActive(place)} selection={selectedIds.includes(place.id)} onSelect={() => setSelectedIds(previous => previous.includes(place.id) ? previous.filter(id => id !== place.id) : [...previous, place.id])} />)}</div>}
    {selected.length > 0 && <div className="travel-selection-bar" role="region" aria-label="Địa điểm đã chọn"><span><strong>{selected.length}</strong> địa điểm đã chọn</span><button className="travel-icon" aria-label="Bỏ chọn địa điểm" onClick={() => setSelectedIds([])}><X size={18} /></button><button className="travel-primary" onClick={() => setCreating(true)}><CalendarPlus size={17} />Tạo lịch trình</button></div>}
    {active && <PlaceDetailDrawer place={active} onClose={() => setActive(null)} />}
    {creating && <CreateTripDialog places={selected} onClose={() => setCreating(false)} />}
  </div>
}
