import { lazy, Suspense, useEffect, useState } from 'react'
import { MapPin, RotateCcw, Search } from 'lucide-react'
import { useQuery } from '@tanstack/react-query'
import { Link, useNavigate, useSearchParams } from 'react-router'
import { getSemanticStatus, semanticSearch } from '../../api/semantic'
import { getFoodyMap, type FoodyPlace } from '../../api/foody'
import type { SemanticHit, SemanticQuery } from '../../types/semantic'
import { TransportRoutes } from './TransportRoutes'
import { ExploreIcon } from './ExploreSidebar'
import { legacyExplorePlaces } from '../../mocks/legacyExplore'
import { isMockMode, normalizeTravelText, travelService } from '../../services/travelService'
import { MockBadge } from '../travel/TravelUI'
import { fromLegacyPlace, toggleSaved as toggleTravelSaved, useTravelState } from '../../state/travelStore'
import './explorer.css'
import './explorer-refinement.css'
import './explore-search.css'
import './street-map.css'

const StreetMap = lazy(() => import('./StreetMap'))

type Place = {
  id: string; name: string; subtitle: string; province: string | null
  category: string | null; aspects: string[]; description: string
  image?: string; images?: string[]; sourceUrl?: string; demo: boolean; positive: boolean; score: number
  source?: 'tripadvisor' | 'foody'
  food?: { price: string | null; rating: number | null; reviewCount: number | null }
}
type ProvinceShape = { province_id: string; province_name: string; path: string; bounds: number[] }
type MapAsset = { viewBox: string; features: ProvinceShape[] }
const imageRoot = '/figma/explore/'
const defaultQuery = 'chỗ đi dạo yên tĩnh, gần thiên nhiên'
const categories = ['Tất cả', 'Tham quan', 'Lưu trú', 'Ẩm thực', 'Di chuyển']
const preferences = ['Cảnh đẹp', 'Yên tĩnh', 'Gần thiên nhiên', 'Dễ di chuyển']
const defaultPreferences = ['Yên tĩnh', 'Gần thiên nhiên']

function photoUrls(values: unknown[]): string[] {
  return [...new Set(values.filter((url): url is string => typeof url === 'string' && /^https?:\/\//.test(url)))].slice(0, 3)
}

function searchText(value: string): string {
  return value.toLocaleLowerCase('vi').normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd')
}

function foodyPlace(row: FoodyPlace): Place {
  const rating = row.rating_valid && row.rating_source !== null && Number.isFinite(row.rating_source) ? row.rating_source : null
  const price = row.price_valid && row.price_min_source !== null && row.price_max_source !== null && Number.isFinite(row.price_min_source) && Number.isFinite(row.price_max_source)
    ? `${row.price_min_source.toLocaleString('vi-VN')} đ – ${row.price_max_source.toLocaleString('vi-VN')} đ` : null
  return {
    id: `foody:${row.observation_sk}`, name: row.name?.trim() || 'Quán chưa có tên',
    subtitle: `Foody · ${row.province_name} · Ẩm thực`, province: row.province_name,
    category: 'Ẩm thực', source: 'foody', aspects: [],
    description: row.address?.trim() || 'Chưa có địa chỉ', sourceUrl: row.source_url ?? undefined,
    demo: false, positive: false, score: rating ?? -1,
    food: { price, rating, reviewCount: row.review_count !== null && Number.isInteger(row.review_count) && row.review_count >= 0 ? row.review_count : null },
  }
}

function realPlaces(hits: SemanticHit[]): Place[] {
  const groups = new Map<string, Place>()
  const labels: Record<string, string> = { ambiance: 'Không gian', cleanliness: 'Vệ sinh', food: 'Ẩm thực', location: 'Vị trí', price: 'Giá', service: 'Dịch vụ', speed: 'Tốc độ' }
  const sentiments: Record<string, string> = { positive: 'Tích cực', neutral: 'Trung lập', negative: 'Tiêu cực' }
  for (const hit of hits) {
    const images = photoUrls([...(hit.image_urls ?? []), hit.image_url])
    const tag = `${hit.aspect_code ? labels[hit.aspect_code] ?? hit.aspect_code : 'Cảm xúc'}: ${sentiments[hit.sentiment] ?? hit.sentiment}`
    const current = groups.get(hit.place_id)
    if (current) {
      if (!current.aspects.includes(tag)) current.aspects.push(tag)
      current.positive ||= hit.sentiment === 'positive'
      current.score = Math.max(current.score, hit.score)
      current.images = photoUrls([...(current.images ?? []), ...images])
      current.image = current.images[0]
    } else groups.set(hit.place_id, {
      id: hit.place_id, name: hit.place_name ?? 'Địa điểm chưa có tên',
      subtitle: 'TripAdvisor · Kết quả từ đánh giá', province: null, category: null,
      aspects: [tag], description: hit.review_text ?? hit.chunk_text,
      sourceUrl: hit.source_url ?? undefined, images, image: images[0], source: 'tripadvisor', demo: false,
      positive: hit.sentiment === 'positive', score: hit.score,
    })
  }
  return [...groups.values()]
}

function PlaceCard({ place, selected, saved, onSave }: { place: Place; selected: string[]; saved: boolean; onSave: () => void }) {
  const [failedImages, setFailedImages] = useState<string[]>([])
  const images = place.demo ? place.image ? [place.image.startsWith('/') ? place.image : imageRoot + place.image] : [] : photoUrls([...(Array.isArray(place.images) ? place.images : []), place.image])
  const aspects = place.demo ? place.aspects.filter(a => selected.includes(a)) : place.aspects
  return <article className={`explore-result-row ${images.length || !place.demo ? 'has-image' : ''} ${place.source === 'foody' ? 'is-foody' : ''}`}>
    {images.length > 0 ? <div className="explore-place-gallery" data-count={images.length} aria-label={`Ảnh ${place.name}`}>
      {images.map((image, index) => failedImages.includes(image) ? <div key={image} className="explore-place-image explore-image-missing" role="img" aria-label={`Không tải được ảnh ${index + 1} của ${place.name}`}>Không tải được ảnh</div> : <img key={image} className="explore-place-image" src={image} alt={`${place.name} · Ảnh ${index + 1}`} loading="lazy" decoding="async" onError={() => setFailedImages(previous => [...previous, image])} />)}
    </div> : !place.demo && <div className="explore-place-image explore-image-missing" role="img" aria-label={`Chưa có ảnh ${place.name}`}>Chưa có ảnh</div>}
    <div className="explore-result-card">
      <div className="explore-place-heading"><h3>{place.name}</h3><p>{place.subtitle}</p></div>
      <div className="explore-place-aspects">
        <button type="button" className="explore-save" aria-label={`${saved ? 'Bỏ lưu' : 'Lưu'} ${place.name}`} aria-pressed={saved} onClick={onSave} title={saved ? 'Bỏ lưu địa điểm' : 'Lưu địa điểm trên thiết bị này'}><ExploreIcon name="favorite" /></button>
        {aspects.length > 0 && <span>{aspects.map(a => `${place.demo ? '✓ ' : ''}${a}`).join('    ·    ')}</span>}
      </div>
      <p className={`explore-place-description ${place.demo || place.source === 'foody' ? '' : 'is-review'}`}>{place.description}</p>
      {place.food && <dl className="explore-foody-meta">
        <div><dt>Khoảng giá tham khảo</dt><dd>{place.food.price ?? 'Chưa có dữ liệu'}</dd></div>
        <div><dt>Điểm Foody</dt><dd>{place.food.rating != null ? `${place.food.rating.toLocaleString('vi-VN', { maximumFractionDigits: 1 })}/10` : 'Chưa có dữ liệu'}</dd></div>
        <div><dt>Số đánh giá</dt><dd>{place.food.reviewCount != null ? place.food.reviewCount.toLocaleString('vi-VN') : 'Chưa có dữ liệu'}</dd></div>
      </dl>}
      {!place.demo && place.sourceUrl && /^https?:\/\//.test(place.sourceUrl) && <a className="explore-source-link" href={place.sourceUrl} target="_blank" rel="noopener noreferrer">{place.source === 'foody' ? 'Xem trên Foody ↗' : 'Xem đánh giá trên TripAdvisor ↗'}</a>}
    </div>
  </article>
}

export function ExplorerPage() {
  const [params] = useSearchParams()
  const navigate = useNavigate()
  const savedOnly = params.get('saved') === '1'
  const [query, setQuery] = useState(defaultQuery)
  const [scope, setScope] = useState('')
  const [category, setCategory] = useState(params.get('category') === 'transport' && !savedOnly ? 'Di chuyển' : 'Tham quan')
  const [aspects, setAspects] = useState(defaultPreferences)
  const [positive, setPositive] = useState(true)
  const [sort, setSort] = useState('relevance')
  const travelState = useTravelState()
  const saved: Place[] = travelState.saved.map(place => ({ id: place.id, name: place.name,
    subtitle: [place.provinceName, place.source === 'foody' ? 'Foody' : 'Địa điểm đã lưu'].filter(Boolean).join(' · '),
    province: place.provinceName, category: place.category === 'food' ? 'Ẩm thực' : place.category === 'stay' ? 'Lưu trú' : place.category === 'attraction' ? 'Tham quan' : null,
    aspects: place.tags, description: place.description, image: place.images[0], images: place.images,
    sourceUrl: place.sourceUrl, source: place.source === 'foody' ? 'foody' : undefined,
    demo: place.mode === 'mock', positive: false, score: 0,
  }))
  const [submitted, setSubmitted] = useState<SemanticQuery | null>(null)
  const [foodyQuery, setFoodyQuery] = useState('')
  const [submittedFoodyQuery, setSubmittedFoodyQuery] = useState('')
  const [foodyLimit, setFoodyLimit] = useState(20)
  const [mapAsset, setMapAsset] = useState<MapAsset | null>(null)
  const [mapError, setMapError] = useState(false)
  const [mapAttempt, setMapAttempt] = useState(0)
  const [mapSelection, setMapSelection] = useState('')
  const [provinceQuery, setProvinceQuery] = useState('')
  const [zoom, setZoom] = useState(1)
  const [showMap, setShowMap] = useState(true)
  const [street, setStreet] = useState(() => typeof WebGL2RenderingContext !== 'undefined')
  const mock = isMockMode()
  const transport = category === 'Di chuyển' && !savedOnly
  const [routeQuery, setRouteQuery] = useState('')
  const [routeSearch, setRouteSearch] = useState('')
  const foodyMode = !mock && category === 'Ẩm thực' && !savedOnly
  const live = !mock && submitted !== null && !savedOnly && !foodyMode
  const catalog = useQuery({
    queryKey: ['travel', 'mock', 'places'],
    queryFn: () => travelService.getPlaces(),
    enabled: mock && !savedOnly,
  })
  const foody = useQuery({ queryKey: ['foody-map-price-places'], queryFn: ({ signal }) => getFoodyMap(signal), enabled: foodyMode, retry: false })
  const status = useQuery({ queryKey: ['semantic-status'], queryFn: ({ signal }) => getSemanticStatus(signal), enabled: live, retry: false })
  const available = status.data?.ready === true && status.data.model_compatible
  const search = useQuery({
    queryKey: ['explore-semantic-results', submitted, status.data?.active_generation],
    queryFn: ({ signal }) => semanticSearch(submitted!, signal),
    enabled: live && available, retry: false,
  })
  useEffect(() => {
    const controller = new AbortController()
    fetch('/maps/vietnam-63-hdx-2020.json', { signal: controller.signal }).then(r => {
      if (!r.ok) throw new Error('map')
      return r.json() as Promise<MapAsset>
    }).then(setMapAsset).catch(() => { if (!controller.signal.aborted) setMapError(true) })
    return () => controller.abort()
  }, [mapAttempt])
  function toggleSave(place: Place) {
    const legacy = fromLegacyPlace(place)
    const converted = mock ? catalog.data?.find(item => item.id === legacy?.id) ?? legacy : legacy
    if (converted) toggleTravelSaved(converted)
  }
  function reset() {
    setRouteQuery(''); setRouteSearch('')
    setQuery(defaultQuery); setScope(''); setCategory('Tham quan'); setAspects(defaultPreferences)
    setPositive(true); setSort('relevance'); setZoom(1); setSubmitted(null)
    setMapSelection(''); setProvinceQuery('')
    setFoodyQuery(''); setSubmittedFoodyQuery(''); setFoodyLimit(20)
  }
  function chooseCategory(label: string) {
    if (label === 'Di chuyển') setScope(mapSelection)
    setCategory(label); setSubmitted(null); setSort('relevance'); setFoodyLimit(20)
    if (label === 'Ẩm thực') { setAspects([]); setPositive(false) }
    else if (foodyMode) { setAspects(defaultPreferences); setPositive(true) }
  }
  function chooseProvince(name: string) {
    const next = mapSelection === name ? '' : name
    setMapSelection(next); setProvinceQuery(''); setZoom(1)
    if (!live && !savedOnly) setScope(next)
    setFoodyLimit(20)
  }
  const provinceNames = (mapAsset?.features ?? (foodyMode ? foody.data?.items : undefined))?.map(p => p.province_name).sort((a, b) => a.localeCompare(b, 'vi')) ?? []
  const provinceMatches = mapAsset?.features.filter(p => p.province_name.toLocaleLowerCase('vi').includes(provinceQuery.trim().toLocaleLowerCase('vi'))) ?? []
  const selectedProvince = mapAsset?.features.find(p => p.province_name === mapSelection)
  const box = mapAsset?.viewBox.split(/\s+/).map(Number) ?? [0, 0, 600, 642]
  const bounds = selectedProvince?.bounds
  const cx = bounds ? (bounds[0] + bounds[2]) / 2 : box[0] + box[2] / 2
  const cy = bounds ? (bounds[1] + bounds[3]) / 2 : box[1] + box[3] / 2
  const viewBox = zoom === 1 ? box.join(' ') : `${cx - box[2] / zoom / 2} ${cy - box[3] / zoom / 2} ${box[2] / zoom} ${box[3] / zoom}`
  const scopeProvinceId = mapAsset?.features.find(p => p.province_name === scope)?.province_id ?? foody.data?.items.find(p => p.province_name === scope)?.province_id
  const foodNeedle = searchText(submittedFoodyQuery)
  const foodResults = foodyMode ? (foody.data?.places ?? [])
    .filter(p => (!scope || p.province_id === scopeProvinceId) && searchText(`${p.name ?? ''} ${p.address ?? ''}`).includes(foodNeedle))
    .map(foodyPlace) : []
  const needle = normalizeTravelText(submitted?.q ?? '')
  const mockResults: Place[] = !mock ? [] : !submitted && category === 'Tham quan' && aspects.length
    ? legacyExplorePlaces
    : (catalog.data ?? []).filter(p => normalizeTravelText([p.name, p.provinceName, p.address, ...p.tags].join(' ')).includes(needle))
      .map(p => ({ id: p.id, name: p.name, province: p.provinceName, subtitle: p.address ?? p.name,
        category: p.category === 'food' ? 'Ẩm thực' : p.category === 'stay' ? 'Lưu trú' : 'Tham quan',
        aspects: p.tags, description: p.description, image: p.images[0], demo: true, positive: false, score: 0 }))
  const candidates = savedOnly ? saved : foodyMode ? foodResults : live ? realPlaces([...(search.data?.reviews ?? []), ...(search.data?.aspects ?? [])]) : mockResults
  const places = candidates.filter(p => foodyMode || live || savedOnly || ((!scope || p.province === scope) && (category === 'Tất cả' || p.category === category) && aspects.every(a => p.aspects.includes(a))))
    .sort((a, b) => sort === 'name' ? a.name.localeCompare(b.name, 'vi') : (positive ? Number(b.positive) - Number(a.positive) : 0) || b.score - a.score)
  const visiblePlaces = foodyMode ? places.slice(0, foodyLimit) : places
  const loading = mock && !savedOnly ? catalog.isPending && !mockResults.length : foodyMode ? foody.isPending || foody.isFetching : live && (status.isFetching || search.isFetching)
  const failed = mock && !savedOnly ? catalog.isError : foodyMode ? !loading && foody.isError : live && !loading && (status.isError || (status.data && !available) || search.isError)
  const changed = scope || category !== 'Tham quan' || aspects.join() !== defaultPreferences.join() || !positive || sort !== 'relevance' || submitted
  return <div className="national-explorer">
    <header className="explore-hero"><p>VIETNAM - TRAVEL EXPLORER</p><h1>Khám phá Du Lịch Việt Nam.</h1></header>
    <section className="explore-filters" aria-label="Tìm theo sở thích">
      <div className="explore-filter-heading"><ExploreIcon name="spark" /><h2>{transport ? 'Tìm tuyến di chuyển' : foodyMode ? 'Tìm quán ăn' : 'Tìm theo sở thích'}</h2>
        {mock && !transport && <div className="explore-catalog"><MockBadge /><Link className="explore-advanced-link" to="/explore?places=1">Xem tất cả địa điểm ↗</Link></div>}
        {changed && <button type="button" className="explore-reset" onClick={reset}>Đặt lại</button>}</div>
      <form className="explore-search-row" onSubmit={event => {
        event.preventDefault()
        if (transport) { setRouteSearch(routeQuery); return }
        if (foodyMode) { setSubmittedFoodyQuery(foodyQuery.trim()); setFoodyLimit(20); return }
        if (!query.trim()) return
        if (savedOnly) navigate('/explore')
        if (mock && query.trim() === defaultQuery) {
          setSubmitted(null)
          return
        }
        if (!mock) setScope('')
        setCategory('Tất cả')
        setAspects([])
        setSubmitted({ q: query.trim(), mode: 'both', top_k: 20 })
      }}>
        <label className="explore-query"><ExploreIcon name="search" /><input aria-label="Câu tìm kiếm" value={transport ? routeQuery : foodyMode ? foodyQuery : query} onChange={e => transport ? setRouteQuery(e.target.value) : foodyMode ? setFoodyQuery(e.target.value) : setQuery(e.target.value)} required={!foodyMode && !transport} placeholder={transport ? 'Điểm đến, nhà xe, phương tiện…' : foodyMode ? 'Tên quán hoặc địa chỉ…' : 'Bạn muốn trải nghiệm điều gì?'} /></label>
        <select className="explore-scope" aria-label="Phạm vi tìm kiếm" disabled={live || savedOnly} value={scope} onChange={e => { setScope(e.target.value); setMapSelection(e.target.value); setZoom(1); setFoodyLimit(20) }}><option value="">Toàn quốc</option>{provinceNames.map(name => <option key={name}>{name}</option>)}</select>
        <button className="explore-search-button" disabled={!transport && (loading || (!foodyMode && !query.trim()))}>Tìm kiếm</button>
      </form>
      <div className="explore-service-tabs" role="tablist" aria-label="Nhóm trải nghiệm">{categories.map(label => <button key={label} type="button" role="tab" aria-selected={category === label} disabled={savedOnly || (live && label !== 'Ẩm thực' && label !== 'Di chuyển')} onClick={() => chooseCategory(label)}>{label}</button>)}</div>
      {!transport && <>
      <p className="explore-preference-label">Lọc theo sở thích</p>
      <div className="explore-preferences" aria-label="Sở thích">{preferences.map(label => <button key={label} type="button" className={aspects.includes(label) ? 'is-selected' : ''} aria-pressed={aspects.includes(label)} disabled={foodyMode || live || savedOnly} onClick={() => setAspects(aspects.includes(label) ? aspects.filter(a => a !== label) : [...aspects, label])}><ExploreIcon name={aspects.includes(label) ? 'check' : 'add'} />{label}</button>)}</div>
      <div className="explore-sort-row"><label className="explore-positive"><input type="checkbox" checked={positive} disabled={foodyMode} onChange={e => setPositive(e.target.checked)} /><span className={positive ? 'is-checked' : ''}>{positive && <ExploreIcon name="checkbox" />}</span>Ưu tiên cảm xúc tích cực</label><select aria-label="Sắp xếp kết quả" value={sort} onChange={e => { setSort(e.target.value); setFoodyLimit(20) }}><option value="relevance">{foodyMode ? 'Điểm Foody cao nhất' : 'Phù hợp nhất'}</option><option value="name">Tên A → Z</option></select></div>
      </>}
    </section>
    <div className={`explore-workspace ${showMap ? '' : 'is-map-hidden'}`}>
      {showMap && <section id="explore-vietnam-map" className="explore-map" aria-label="Bản đồ khám phá Việt Nam">
        <div className="map-switch">
          <button type="button" aria-pressed={street} onClick={() => setStreet(true)}>Đường phố</button>
          <button type="button" aria-pressed={!street} onClick={() => setStreet(false)}>Tỉnh thành</button>
        </div>
        {street ? <Suspense fallback={<p>Đang mở bản đồ…</p>}><StreetMap province={mapSelection} /></Suspense> : <>
        <h2>Bản đồ Việt Nam</h2><p>Chạm vào một tỉnh/thành để khám phá.</p>
        <div className="explore-map-search"><Search size={18} aria-hidden="true" /><input aria-label="Tìm tỉnh thành" placeholder="Bạn muốn khám phá nơi nào?" value={provinceQuery} onChange={e => setProvinceQuery(e.target.value)} />{provinceQuery.trim() && <div className="explore-province-results">{provinceMatches.length ? provinceMatches.map(p => <button type="button" key={p.province_id} onClick={() => chooseProvince(p.province_name)}><MapPin size={15} aria-hidden="true" />{p.province_name}</button>) : <p>Không tìm thấy tỉnh/thành theo tên này.</p>}</div>}</div>
        {mapError ? <div className="explore-map-message" role="alert">Không tải được bản đồ.<button type="button" onClick={() => { setMapError(false); setMapAttempt(mapAttempt + 1) }}>Thử lại</button></div> : !mapAsset ? <p className="explore-map-message" role="status">Đang mở bản đồ…</p> : <svg className="explore-province-map" viewBox={viewBox} aria-label="Ranh giới tỉnh thành năm 2020">
          {mapAsset.features.map((p, i) => <path key={p.province_id} d={p.path} fill={p.province_name === mapSelection ? '#087e72' : ['#c5d9ba', '#b4d1af', '#d5dfbd', '#aecbad'][i % 4]} stroke="#f7fbef" strokeWidth={0.65} vectorEffect="non-scaling-stroke" role="button" tabIndex={0} aria-label={`Khám phá ${p.province_name}`} aria-pressed={p.province_name === mapSelection} onClick={() => chooseProvince(p.province_name)} onKeyDown={e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); chooseProvince(p.province_name) } }}><title>{p.province_name}</title></path>)}
          {bounds && <g pointerEvents="none"><circle className="location-pulse" cx={cx} cy={cy} r="10" /><circle cx={cx} cy={cy} r="4" fill="#ffca79" stroke="white" strokeWidth="2" /></g>}
        </svg>}
        <span className="explore-map-sea">BIỂN ĐÔNG</span>
        <div className="explore-map-controls"><button type="button" aria-label="Phóng to" disabled={!mapAsset || zoom >= 4} onClick={() => setZoom(Math.min(4, zoom + .75))}><ExploreIcon name="plus" /></button><span /><button type="button" aria-label="Thu nhỏ" disabled={!mapAsset || zoom <= 1} onClick={() => setZoom(Math.max(1, zoom - .75))}><ExploreIcon name="minus" /></button><span /><button type="button" aria-label="Toàn cảnh Việt Nam" onClick={() => setZoom(1)}><RotateCcw size={18} aria-hidden="true" /></button></div>
        <div className="explore-map-selected"><MapPin size={20} aria-hidden="true" /><div><small>VÙNG ĐẤT ĐANG CHỌN</small><strong>{selectedProvince?.province_name ?? 'Toàn quốc'}</strong></div></div>
        <p className="explore-map-attribution">Ranh giới 2020 · 63 tỉnh/thành · Không đại diện địa giới hiện hành<br /><a href="https://www.geoboundaries.org/api/current/gbHumanitarian/VNM/ADM1/" target="_blank" rel="noreferrer">Government of Viet Nam / HDX · geoBoundaries · CC BY 3.0 IGO</a></p>
        </>}
      </section>}
      {transport ? <TransportRoutes scope={scope} search={routeSearch} showMap={showMap} toggleMap={() => setShowMap(current => !current)} /> :
      <section className="explore-results" aria-label={savedOnly ? 'Địa điểm đã lưu' : 'Kết quả phù hợp'} aria-live="polite">
        <div className="explore-results-heading"><h2>{savedOnly ? 'Địa điểm đã lưu' : foodyMode ? 'Ẩm thực · Foody' : 'Kết quả phù hợp'}</h2><span>{savedOnly ? 'LƯU TRÊN THIẾT BỊ' : `${live ? 'TOÀN QUỐC' : scope.toLocaleUpperCase('vi') || 'TOÀN QUỐC'} · ${foodyMode ? 'FOODY' : live ? 'ĐÁNH GIÁ' : isMockMode() ? 'MINH HỌA' : 'KHÁM PHÁ'}`}</span><button type="button" className="explore-map-toggle" aria-expanded={showMap} aria-controls="explore-vietnam-map" onClick={() => setShowMap(current => !current)}><MapPin size={15} aria-hidden="true" />{showMap ? 'Ẩn bản đồ' : 'Hiện bản đồ'}</button></div>
        {foodyMode && <p className="explore-results-note">{loading ? 'Đang tải dữ liệu Foody…' : `${places.length.toLocaleString('vi-VN')} kết quả từ Foody.`} Tìm theo tên quán hoặc địa chỉ. Chưa có ảnh; bộ lọc sở thích và cảm xúc chưa hỗ trợ.</p>}
        {live && <p className="explore-results-note">Tìm kiếm review toàn quốc. Kết quả dựa trên nội dung đánh giá. <button type="button" onClick={reset}>Đặt lại tìm kiếm</button></p>}
        {loading ? <p className="explore-state" role="status">{foodyMode ? 'Đang tải quán ăn…' : 'Đang tìm những trải nghiệm phù hợp…'}</p> : failed ? <div className="explore-state" role="alert"><h3>{foodyMode ? 'Không tải được dữ liệu Foody' : 'Tìm kiếm tạm thời chưa sẵn sàng'}</h3><p>Vui lòng thử lại sau.</p><button type="button" onClick={() => { if (mock) void catalog.refetch(); else if (foodyMode) void foody.refetch(); else if (!available) void status.refetch(); else void search.refetch() }}>Thử lại</button></div> : !places.length ? <div className="explore-state"><h3>{savedOnly ? 'Chưa có địa điểm đã lưu' : foodyMode ? 'Chưa tìm thấy quán phù hợp' : 'Chưa tìm thấy kết quả phù hợp'}</h3><p>{savedOnly ? 'Nhấn biểu tượng trái tim ở một địa điểm để lưu lại.' : foodyMode ? 'Thử đổi tên quán, địa chỉ hoặc tỉnh/thành.' : live ? 'Thử diễn đạt khác hoặc tìm một trải nghiệm cụ thể hơn.' : 'Thử thay đổi bộ lọc để xem các kết quả minh họa khác.'}</p></div> : <div className="explore-results-list">{visiblePlaces.map(place => <PlaceCard key={place.id} place={place} selected={aspects} saved={saved.some(p => p.id === (place.demo ? fromLegacyPlace(place)?.id : place.id))} onSave={() => toggleSave(place)} />)}</div>}
        {foodyMode && !loading && !failed && <div className="explore-foody-more"><span>Đang hiển thị {visiblePlaces.length.toLocaleString('vi-VN')}/{places.length.toLocaleString('vi-VN')} kết quả</span>{visiblePlaces.length < places.length && <button type="button" onClick={() => setFoodyLimit(foodyLimit + 20)}>Xem thêm</button>}</div>}
        <Link className="explore-advanced-link" to="/semantic-search">Tìm kiếm đánh giá nâng cao ↗</Link>
      </section>}
    </div>
  </div>
}
