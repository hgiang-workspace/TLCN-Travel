import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ArrowLeft, Info, MapPin, Minus, Plus, RotateCcw, Search } from 'lucide-react'
import { normalizeTravelText } from '../../services/travelService'

export type ProvinceMapAsset = { viewBox: string; features: {
  province_id: string; province_name: string; path: string; bounds: number[]
}[] }
export function ProvinceMap({ selectedName, onSelect, readOnly = false }: { selectedName: string; onSelect: (name: string) => void; readOnly?: boolean }) {
  const [query, setQuery] = useState('')
  const [zoom, setZoom] = useState(1)
  const map = useQuery({ queryKey: ['travel-province-boundaries'], queryFn: async ({ signal }) => {
    const response = await fetch('/maps/vietnam-63-hdx-2020.json', { signal })
    if (!response.ok) throw new Error('Map unavailable')
    return response.json() as Promise<ProvinceMapAsset>
  } })
  const asset = map.data
  const province = asset?.features.find(p => p.province_name === selectedName)
  const full = asset?.viewBox.split(/\s+/).map(Number) ?? [0, 0, 600, 642]
  const bounds = province?.bounds
  const cx = bounds ? (bounds[0] + bounds[2]) / 2 : full[0] + full[2] / 2
  const cy = bounds ? (bounds[1] + bounds[3]) / 2 : full[1] + full[3] / 2
  const focusedWidth = bounds ? Math.max(130, bounds[2] - bounds[0] + 75, (bounds[3] - bounds[1] + 75) * full[2] / full[3]) : full[2]
  const width = focusedWidth / zoom
  const height = width * full[3] / full[2]
  const box = !selectedName && zoom === 1 ? asset?.viewBox : `${cx - width / 2} ${cy - height / 2} ${width} ${height}`
  const matches = asset?.features.filter(p => normalizeTravelText(p.province_name).includes(normalizeTravelText(query.trim()))) ?? []
  const select = (name: string) => { onSelect(name); setQuery(''); setZoom(1) }
  return <section className="travel-map" aria-label="Bản đồ khám phá Việt Nam">
    <div className="travel-map-top"><div><span>KHÁM PHÁ TRÊN BẢN ĐỒ</span><h2>{selectedName || 'Việt Nam'}</h2></div>
      {selectedName && !readOnly && <button className="travel-secondary" onClick={() => select('')}><ArrowLeft size={15} />Bản đồ Việt Nam</button>}</div>
    {!readOnly && <div className="travel-map-search"><Search size={16} /><input aria-label="Tìm tỉnh trên bản đồ" placeholder="Tìm tỉnh thành…" value={query} onChange={e => setQuery(e.target.value)} />
      {query.trim() && <div className="travel-map-matches">{matches.length ? matches.slice(0, 12).map(p => <button key={p.province_id} onClick={() => select(p.province_name)}><MapPin size={14} />{p.province_name}</button>) : <p>Không tìm thấy tỉnh thành.</p>}</div>}
    </div>}
    {map.isPending ? <p className="travel-map-state" role="status">Đang mở bản đồ…</p> : map.isError ? <div className="travel-map-state" role="alert">Chưa tải được bản đồ.<button onClick={() => void map.refetch()}>Thử lại</button></div> : <svg viewBox={box} className="travel-boundaries" aria-label="Ranh giới tỉnh thành năm 2020">
      {asset?.features.map((feature, i) => <path key={feature.province_id} d={feature.path}
        fill={selectedName === feature.province_name ? '#33857c' : ['#cedfd4', '#bad4c8', '#dce7dc', '#b2cbbb'][i % 4]}
        stroke="#f8faf7" strokeWidth={0.8} vectorEffect="non-scaling-stroke" role={readOnly ? 'img' : 'button'} tabIndex={readOnly ? -1 : 0}
        aria-label={readOnly ? feature.province_name : `Khám phá ${feature.province_name}`} aria-pressed={readOnly ? undefined : selectedName === feature.province_name}
        onClick={() => { if (!readOnly) select(feature.province_name) }} onKeyDown={e => { if (!readOnly && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); select(feature.province_name) } }}><title>{feature.province_name}</title></path>)}
    </svg>}
    <div className="travel-map-zoom"><button className="travel-icon" aria-label="Phóng to bản đồ" disabled={!asset || zoom >= 4} onClick={() => setZoom(Math.min(4, zoom + .5))}><Plus size={18} /></button>
      <button className="travel-icon" aria-label="Thu nhỏ bản đồ" disabled={!asset || zoom <= 1} onClick={() => setZoom(Math.max(1, zoom - .5))}><Minus size={18} /></button>
      <button className="travel-icon" aria-label={readOnly ? 'Đặt lại độ phóng' : 'Toàn cảnh Việt Nam'} onClick={() => readOnly ? setZoom(1) : select('')}><RotateCcw size={17} /></button></div>
    <details className="travel-map-credit"><summary aria-label="Thông tin bản đồ"><Info size={15} /></summary><p>Ranh giới 2020 · 63 tỉnh/thành; không đại diện địa giới hiện hành. <a href="https://www.geoboundaries.org/api/current/gbHumanitarian/VNM/ADM1/" target="_blank" rel="noreferrer">Government of Viet Nam / HDX · geoBoundaries · CC BY 3.0 IGO</a></p></details>
  </section>
}
