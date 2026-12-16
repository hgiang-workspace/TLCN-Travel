import { lazy, Suspense, useEffect, useState, type ReactNode } from 'react'
import { MapPin, RotateCcw, Search } from 'lucide-react'
import { useQuery } from '@tanstack/react-query'
import { Link, useNavigate, useSearchParams } from 'react-router'
import { getSemanticStatus, semanticSearch } from '../../api/semantic'
import { getFoodyMap, type FoodyPlace } from '../../api/foody'
import { explore, sourceLabels, type ExplorePlace, type ExplorePhoto } from '../../api/explore'
import { categoryLabels, type Category } from '../../api/osm'
import type { SemanticHit, SemanticQuery } from '../../types/semantic'
import { ExploreIcon } from './ExploreSidebar'
import { OsmPreview } from './OsmPreview'
import './osm-preview.css'
import './explorer.css'
import './explorer-refinement.css'
import './explore-search.css'
import './street-map.css'

const StreetMap = lazy(() => import('./StreetMap'))

type Place = {
  id: string; name: string; subtitle: string; province: string | null
  category: string | null; aspects: string[]; description: string
  image?: string; images?: string[]; sourceUrl?: string; demo: boolean; positive: boolean; score: number
  source?: 'tripadvisor' | 'foody' | 'catalog'
  photos?: ExplorePhoto[]
  food?: { price: string | null; rating: number | null; reviewCount: number | null }
}
type ProvinceShape = { province_id: string; province_name: string; path: string; bounds: number[] }
type MapAsset = { viewBox: string; features: ProvinceShape[] }
const imageRoot = '/figma/explore/'
const defaultQuery = 'chỗ đi dạo yên tĩnh, gần thiên nhiên'
const categories = ['Tất cả', 'Tham quan', 'Lưu trú', 'Ẩm thực', 'Di chuyển']
const preferences = ['Cảnh đẹp', 'Yên tĩnh', 'Gần thiên nhiên', 'Dễ di chuyển']
const defaultPreferences = ['Yên tĩnh', 'Gần thiên nhiên']
const demoPlaces: Place[] = [
  { id: 'demo-xuan-huong', name: 'Hồ Xuân Hương', subtitle: 'Đà Lạt, Lâm Đồng · Tham quan', province: 'Lâm Đồng', category: 'Tham quan', aspects: ['Gần thiên nhiên', 'Yên tĩnh', 'Cảnh đẹp'], description: 'Gợi ý: đi dạo ven hồ và ngắm cảnh.', image: '2a2c05ce358edd1d.png', demo: true, positive: true, score: 3 },
  { id: 'demo-lang-biang', name: 'Khu Du Lịch Lang Biang', subtitle: 'Lạc Dương, Lâm Đồng · Tham quan', province: 'Lâm Đồng', category: 'Tham quan', aspects: ['Gần thiên nhiên', 'Yên tĩnh', 'Cảnh đẹp'], description: 'Gợi ý: ngắm cảnh cao nguyên và gần thiên nhiên.', image: '3b998fcca1f47d0d.png', demo: true, positive: true, score: 2 },
  { id: 'demo-da-nang', name: 'Điểm dạo ven biển', subtitle: 'Đà Nẵng · Ví dụ minh họa', province: 'Đà Nẵng', category: 'Tham quan', aspects: ['Gần thiên nhiên', 'Yên tĩnh', 'Cảnh đẹp', 'Dễ di chuyển'], description: 'Chỉ xuất hiện khi tìm trên phạm vi toàn quốc.', demo: true, positive: true, score: 1 },
]
const savedKey = 'travel-explorer-saved-places'

function readSaved(): Place[] {
  try {
    const value: unknown = JSON.parse(localStorage.getItem(savedKey) ?? '[]')
    return Array.isArray(value) ? value.filter((p): p is Place => p && typeof p.id === 'string' && typeof p.name === 'string' && typeof p.description === 'string' && typeof p.subtitle === 'string' && Array.isArray(p.aspects) && p.aspects.every((a: unknown) => typeof a === 'string') && typeof p.demo === 'boolean' && typeof p.positive === 'boolean' && typeof p.score === 'number') : []
  } catch { return [] }
}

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

function catalogPlace(row: ExplorePlace): Place {
  const category = row.category ? categoryLabels[row.category] : 'Chưa phân loại'
  return {
    id: row.place_id, name: row.name?.trim() || 'Chưa có tên', province: row.province_name,
    category, source: 'catalog', aspects: row.subcategory ? [row.subcategory] : [],
    subtitle: [category, row.province_name ?? 'Chưa xác định tỉnh', ...row.sources.map(s => sourceLabels[s] ?? s)].join(' · '),
    description: row.address?.trim() || 'Chưa có địa chỉ',
    photos: row.photos, images: photoUrls((row.photos ?? []).map(p => p.url)),
    demo: false, positive: false, score: 0,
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

function PlaceCard({ place, selected, saved, onSave, onInspect, children, compactWithoutPhotos = false }: { place: Place; selected: string[]; saved: boolean; onSave: () => void; onInspect?: () => void; children?: ReactNode; compactWithoutPhotos?: boolean }) {
  const [failedImages, setFailedImages] = useState<string[]>([])
  const images = place.demo ? place.image ? [imageRoot + place.image] : [] : photoUrls([...(Array.isArray(place.images) ? place.images : []), place.image])
  const aspects = place.demo ? place.aspects.filter(a => selected.includes(a)) : place.aspects
  if (compactWithoutPhotos && images.every(image => failedImages.includes(image))) return <article className="explore-result-row is-compact">
    <h3 aria-label={place.name}><button type="button" className="explore-compact-name" aria-label={`Xem chi tiết ${place.name}`} aria-expanded={!!children} onClick={onInspect}>{place.name}</button></h3>
    {children}
  </article>
  return <article className={`explore-result-row ${images.length || !place.demo ? 'has-image' : ''} ${place.source === 'foody' ? 'is-foody' : ''}`}>
    {images.length > 0 ? <div className="explore-place-gallery" data-count={images.length} aria-label={`Ảnh ${place.name}`}>
      {images.map((image, index) => {
        const photo = place.photos?.find(p => p.url === image)
        const content = failedImages.includes(image) ? <div className="explore-place-image explore-image-missing" role="img" aria-label={`Không tải được ảnh ${index + 1} của ${place.name}`}>Không tải được ảnh</div> : <img className="explore-place-image" src={image} alt={`${place.name} · Ảnh ${index + 1}`} loading="lazy" decoding="async" onError={() => setFailedImages(previous => [...previous, image])} />
        return photo ? <figure key={image}>{content}<figcaption>{photo.source_url && /^https?:\/\//.test(photo.source_url) ? <a href={photo.source_url} target="_blank" rel="noreferrer">Ảnh: {sourceLabels[photo.source]}</a> : `Ảnh: ${sourceLabels[photo.source]}`}{photo.author && ` · ${photo.author}`}</figcaption></figure> : <div key={image}>{content}</div>
      })}
    </div> : !place.demo && <div className="explore-place-image explore-image-missing" role="img" aria-label={`Chưa có ảnh ${place.name}`}>Chưa có ảnh</div>}
    <div className="explore-result-card">
      <div className="explore-place-heading"><h3>{place.name}</h3><p>{place.subtitle}</p></div>
      <div className="explore-place-aspects">
        <button type="button" className="explore-save" aria-label={`${saved ? 'Bỏ lưu' : 'Lưu'} ${place.name}`} aria-pressed={saved} onClick={onSave} title={saved ? 'Bỏ lưu địa điểm' : 'Lưu địa điểm trên thiết bị này'}><ExploreIcon name="favorite" /></button>
        {aspects.length > 0 && <span>{aspects.map(a => `${place.demo ? '✓ ' : ''}${a}`).join('    ·    ')}</span>}
      </div>
      <p className={`explore-place-description ${place.demo || place.source === 'foody' || place.source === 'catalog' ? '' : 'is-review'}`}>{place.description}</p>
      {place.food && <dl className="explore-foody-meta">
        <div><dt>Khoảng giá tham khảo</dt><dd>{place.food.price ?? 'Chưa có dữ liệu'}</dd></div>
        <div><dt>Điểm Foody</dt><dd>{place.food.rating != null ? `${place.food.rating.toLocaleString('vi-VN', { maximumFractionDigits: 1 })}/10` : 'Chưa có dữ liệu'}</dd></div>
        <div><dt>Số đánh giá</dt><dd>{place.food.reviewCount != null ? place.food.reviewCount.toLocaleString('vi-VN') : 'Chưa có dữ liệu'}</dd></div>
      </dl>}
      {!place.demo && place.sourceUrl && /^https?:\/\//.test(place.sourceUrl) && <a className="explore-source-link" href={place.sourceUrl} target="_blank" rel="noopener noreferrer">{place.source === 'foody' ? 'Xem trên Foody ↗' : 'Xem đánh giá trên TripAdvisor ↗'}</a>}
      {onInspect && <button type="button" className="explore-detail-button" onClick={onInspect}>Xem chi tiết</button>}
      {children}
    </div>
  </article>
}

export function ExplorerPage() {
  const [params] = useSearchParams()
  if (params.get('source') === 'osm') return <OsmPreview />
  return <ExploreResults key={params.get('saved') === '1' || params.get('source') === 'reviews' ? 'reviews' : 'catalog'} />
}

function ExploreResults() {
  const [params] = useSearchParams()
  const navigate = useNavigate()
  const savedOnly = params.get('saved') === '1'
  const catalogMode = !savedOnly && params.get('source') !== 'reviews'
  const [query, setQuery] = useState(catalogMode ? '' : defaultQuery)
  const [scope, setScope] = useState('')
  const [category, setCategory] = useState(catalogMode ? 'Tất cả' : 'Tham quan')
  const [aspects, setAspects] = useState(catalogMode ? [] : defaultPreferences)
  const [positive, setPositive] = useState(!catalogMode)
  const [sort, setSort] = useState(catalogMode ? 'name' : 'relevance')
  const [term, setTerm] = useState('')
  const [subcategory, setSubcategory] = useState('')
  const [offset, setOffset] = useState(0)
  const [detailId, setDetailId] = useState('')
  const [saved, setSaved] = useState(readSaved)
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
  const [street, setStreet] = useState(false)
  const foodyMode = !catalogMode && category === 'Ẩm thực' && !savedOnly
  const live = !catalogMode && submitted !== null && !savedOnly && !foodyMode
  const provinces = useQuery({ queryKey: ['explore', 'provinces'], queryFn: ({ signal }) => explore.provinces(signal), enabled: catalogMode, retry: false })
  const scopeProvinceId = catalogMode
    ? provinces.data?.items.find(p => p.province_name === scope)?.province_id ?? mapAsset?.features.find(p => p.province_name === scope)?.province_id.replace(/^vn63:/, '')
    : mapAsset?.features.find(p => p.province_name === scope)?.province_id
  const catalogCategory = (Object.keys(categoryLabels) as Category[]).find(key => categoryLabels[key] === category)
  const catalogScope = { ...(scope && scopeProvinceId ? { province_id: scopeProvinceId } : {}), ...(term ? { search: term } : {}) }
  const filters = { ...catalogScope, category: catalogCategory, subcategory: subcategory || undefined, limit: 30, offset }
  const catalog = useQuery({ queryKey: ['explore', 'places', filters], queryFn: ({ signal }) => explore.places(filters, signal), enabled: catalogMode && (!scope || !!scopeProvinceId), retry: false })
  const summary = useQuery({ queryKey: ['explore', 'summary', catalogScope], queryFn: ({ signal }) => explore.summary(catalogScope, signal), enabled: catalogMode && (!scope || !!scopeProvinceId), retry: false })
  const detail = useQuery({ queryKey: ['explore', 'detail', detailId], queryFn: ({ signal }) => explore.detail(detailId, signal), enabled: catalogMode && !!detailId, retry: false })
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
    const next = saved.some(p => p.id === place.id) ? saved.filter(p => p.id !== place.id) : [...saved, place]
    setSaved(next)
    try { localStorage.setItem(savedKey, JSON.stringify(next)) } catch { /* Saving still works for the current page when storage is unavailable. */ }
  }
  function reset() {
    setScope(''); setCategory(catalogMode ? 'Tất cả' : 'Tham quan'); setAspects(catalogMode ? [] : defaultPreferences)
    setPositive(!catalogMode); setSort(catalogMode ? 'name' : 'relevance'); setZoom(1); setSubmitted(null)
    setMapSelection(''); setProvinceQuery('')
    setFoodyQuery(''); setSubmittedFoodyQuery(''); setFoodyLimit(20)
    setQuery(catalogMode ? '' : defaultQuery); setTerm(''); setSubcategory(''); setOffset(0); setDetailId('')
  }
  function chooseCategory(label: string) {
    if (catalogMode) { setCategory(label); setSubcategory(''); setOffset(0); setDetailId(''); return }
    setCategory(label); setSubmitted(null); setSort('relevance'); setFoodyLimit(20)
    if (label === 'Ẩm thực') { setAspects([]); setPositive(false) }
    else if (foodyMode) { setAspects(defaultPreferences); setPositive(true) }
  }
  function chooseProvince(name: string) {
    const next = mapSelection === name ? '' : name
    setMapSelection(next); setProvinceQuery(''); setZoom(1)
    if (!live && !savedOnly) setScope(next)
    setFoodyLimit(20)
    setOffset(0); setDetailId('')
  }
  const provinceNames = (catalogMode ? provinces.data?.items : mapAsset?.features ?? (foodyMode ? foody.data?.items : undefined))?.map(p => p.province_name).sort((a, b) => a.localeCompare(b, 'vi')) ?? []
  const provinceMatches = mapAsset?.features.filter(p => p.province_name.toLocaleLowerCase('vi').includes(provinceQuery.trim().toLocaleLowerCase('vi'))) ?? []
  const selectedProvince = mapAsset?.features.find(p => p.province_name === mapSelection)
  const box = mapAsset?.viewBox.split(/\s+/).map(Number) ?? [0, 0, 600, 642]
  const bounds = selectedProvince?.bounds
  const cx = bounds ? (bounds[0] + bounds[2]) / 2 : box[0] + box[2] / 2
  const cy = bounds ? (bounds[1] + bounds[3]) / 2 : box[1] + box[3] / 2
  const viewBox = zoom === 1 ? box.join(' ') : `${cx - box[2] / zoom / 2} ${cy - box[3] / zoom / 2} ${box[2] / zoom} ${box[3] / zoom}`
  const foodNeedle = searchText(submittedFoodyQuery)
  const foodResults = foodyMode ? (foody.data?.places ?? [])
    .filter(p => (!scope || p.province_id === (scopeProvinceId ?? foody.data?.items.find(p => p.province_name === scope)?.province_id)) && searchText(`${p.name ?? ''} ${p.address ?? ''}`).includes(foodNeedle))
    .map(foodyPlace) : []
  const candidates = catalogMode ? (catalog.data?.items ?? []).map(catalogPlace) : savedOnly ? saved : foodyMode ? foodResults : live ? realPlaces([...(search.data?.reviews ?? []), ...(search.data?.aspects ?? [])]) : demoPlaces
  const places = catalogMode ? candidates : candidates.filter(p => foodyMode || live || savedOnly || ((!scope || p.province === scope) && (category === 'Tất cả' || p.category === category) && aspects.every(a => p.aspects.includes(a))))
    .sort((a, b) => sort === 'name' ? a.name.localeCompare(b.name, 'vi') : (positive ? Number(b.positive) - Number(a.positive) : 0) || b.score - a.score)
  const visiblePlaces = foodyMode ? places.slice(0, foodyLimit) : places
  const loading = catalogMode ? catalog.isPending || catalog.isFetching : foodyMode ? foody.isPending || foody.isFetching : live && (status.isFetching || search.isFetching)
  const failed = catalogMode ? !loading && catalog.isError : foodyMode ? !loading && foody.isError : live && !loading && (status.isError || (status.data && !available) || search.isError)
  const changed = catalogMode ? scope || category !== 'Tất cả' || subcategory || term || query : scope || category !== 'Tham quan' || aspects.join() !== defaultPreferences.join() || !positive || sort !== 'relevance' || submitted
  const choices = catalogMode ? ['Tất cả', ...Object.values(categoryLabels)] : categories
  const subcategories = summary.data?.subcategories.filter(s => s.subcategory && (!catalogCategory || s.category === catalogCategory)) ?? []
  return <div className="national-explorer">
    <header className="explore-hero"><p>VIETNAM - TRAVEL EXPLORER</p><h1>Khám phá Du Lịch Việt Nam.</h1></header>
    {!savedOnly && <Link className="osm-entry" to="/explore?source=osm"><MapPin size={16} /> Khám phá trên OpenStreetMap</Link>}
    {!savedOnly && <Link className="explore-advanced-link" to={catalogMode ? '/explore?source=reviews' : '/explore'}>{catalogMode ? 'Tìm theo đánh giá và sở thích ↗' : 'Xem danh sách địa điểm ↗'}</Link>}
    <section className="explore-filters" aria-label={catalogMode ? 'Tìm địa điểm' : 'Tìm theo sở thích'}>
      <div className="explore-filter-heading"><ExploreIcon name="spark" /><h2>{catalogMode ? 'Tìm địa điểm' : foodyMode ? 'Tìm quán ăn' : 'Tìm theo sở thích'}</h2>{changed && <button type="button" className="explore-reset" onClick={reset}>Đặt lại</button>}</div>
      <form className="explore-search-row" onSubmit={event => {
        event.preventDefault()
        if (catalogMode) { setTerm(query.trim()); setOffset(0); setDetailId(''); return }
        if (foodyMode) { setSubmittedFoodyQuery(foodyQuery.trim()); setFoodyLimit(20); return }
        if (!query.trim()) return
        if (savedOnly) navigate('/explore?source=reviews')
        setScope(''); setCategory('Tất cả'); setAspects([]); setSubmitted({ q: query.trim(), mode: 'both', top_k: 20 })
      }}>
        <label className="explore-query"><ExploreIcon name="search" /><input aria-label="Câu tìm kiếm" value={foodyMode ? foodyQuery : query} onChange={e => {
          if (foodyMode) setFoodyQuery(e.target.value)
          else { setQuery(e.target.value); if (catalogMode && !e.target.value) { setTerm(''); setOffset(0); setDetailId('') } }
        }} required={!catalogMode && !foodyMode} maxLength={catalogMode ? 120 : undefined} placeholder={catalogMode ? 'Tìm theo tên địa điểm…' : foodyMode ? 'Tên quán hoặc địa chỉ…' : 'Bạn muốn trải nghiệm điều gì?'} /></label>
        <select className="explore-scope" aria-label="Phạm vi tìm kiếm" disabled={live || savedOnly || (catalogMode && !provinces.data)} value={scope} onChange={e => { setScope(e.target.value); setMapSelection(e.target.value); setZoom(1); setFoodyLimit(20); setOffset(0); setDetailId('') }}><option value="">Toàn quốc</option>{provinceNames.map(name => <option key={name}>{name}</option>)}</select>
        {catalogMode && <select className="explore-scope" aria-label="Loại chi tiết" value={subcategory} onChange={e => { setSubcategory(e.target.value); setOffset(0); setDetailId('') }}><option value="">Mọi loại chi tiết</option>{[...new Set([...subcategories.map(s => s.subcategory!), ...(subcategory ? [subcategory] : [])])].sort().map(s => <option key={s}>{s}</option>)}</select>}
        <button className="explore-search-button" disabled={loading || (!catalogMode && !foodyMode && !query.trim())}>Tìm kiếm</button>
      </form>
      <div className="explore-service-tabs" role="tablist" aria-label="Nhóm trải nghiệm">{choices.map(label => {
        const key = (Object.keys(categoryLabels) as Category[]).find(c => categoryLabels[c] === label)
        const count = summary.data && (key ? summary.data.categories[key] : summary.data.total)
        return <button key={label} type="button" role="tab" aria-selected={category === label} disabled={savedOnly || (live && label !== 'Ẩm thực')} onClick={() => chooseCategory(label)}>{label}{catalogMode && count !== undefined && <span className="explore-category-count">{count.toLocaleString('vi-VN')}</span>}</button>
      })}</div>
      {catalogMode ? <>
        {summary.isPending && <p role="status">Đang tải thống kê địa điểm…</p>}
        {summary.isError && <p role="alert">Không tải được thống kê. <button type="button" onClick={() => void summary.refetch()}>Thử lại thống kê</button></p>}
        {provinces.isError && <p role="alert">Không tải được danh mục tỉnh. <button type="button" onClick={() => void provinces.refetch()}>Thử lại danh mục tỉnh</button></p>}
        {!!summary.data?.unclassified && <p className="explore-results-note">{summary.data.unclassified.toLocaleString('vi-VN')} địa điểm chưa phân loại, được hiển thị trong Tất cả.</p>}
      </> : <>
      <p className="explore-preference-label">Lọc theo sở thích</p>
      <div className="explore-preferences" aria-label="Sở thích">{preferences.map(label => <button key={label} type="button" className={aspects.includes(label) ? 'is-selected' : ''} aria-pressed={aspects.includes(label)} disabled={foodyMode || live || savedOnly} onClick={() => setAspects(aspects.includes(label) ? aspects.filter(a => a !== label) : [...aspects, label])}><ExploreIcon name={aspects.includes(label) ? 'check' : 'add'} />{label}</button>)}</div>
      <div className="explore-sort-row"><label className="explore-positive"><input type="checkbox" checked={positive} disabled={foodyMode} onChange={e => setPositive(e.target.checked)} /><span className={positive ? 'is-checked' : ''}>{positive && <ExploreIcon name="checkbox" />}</span>Ưu tiên cảm xúc tích cực</label><select aria-label="Sắp xếp kết quả" value={sort} onChange={e => { setSort(e.target.value); setFoodyLimit(20) }}><option value="relevance">{foodyMode ? 'Điểm Foody cao nhất' : 'Phù hợp nhất'}</option><option value="name">Tên A → Z</option></select></div>
      </>}
    </section>
    <div className={`explore-workspace ${showMap ? '' : 'is-map-hidden'}`}>
      {showMap && <section id="explore-vietnam-map" className="explore-map" aria-label="Bản đồ khám phá Việt Nam">
        <div className="map-switch" aria-label="Chế độ bản đồ">
          <button type="button" aria-pressed={street} onClick={() => setStreet(true)}>Đường phố</button>
          <button type="button" aria-pressed={!street} onClick={() => setStreet(false)}>Tỉnh thành</button>
        </div>
        {street ? <Suspense fallback={<p role="status">Đang mở bản đồ đường phố…</p>}><StreetMap province={mapSelection} /></Suspense> : <>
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
      <section className="explore-results" aria-label={savedOnly ? 'Địa điểm đã lưu' : 'Kết quả phù hợp'} aria-live="polite">
        <div className="explore-results-heading"><h2>{savedOnly ? 'Địa điểm đã lưu' : foodyMode ? 'Ẩm thực · Foody' : 'Kết quả phù hợp'}</h2><span>{savedOnly ? 'LƯU TRÊN THIẾT BỊ' : `${live ? 'TOÀN QUỐC' : scope.toLocaleUpperCase('vi') || 'TOÀN QUỐC'} · ${catalogMode ? 'ĐỊA ĐIỂM' : foodyMode ? 'FOODY' : live ? 'ĐÁNH GIÁ' : 'MINH HỌA'}`}</span><button type="button" className="explore-map-toggle" aria-expanded={showMap} aria-controls="explore-vietnam-map" onClick={() => setShowMap(current => !current)}><MapPin size={15} aria-hidden="true" />{showMap ? 'Ẩn bản đồ' : 'Hiện bản đồ'}</button></div>
        {catalogMode && <p className="explore-results-note">{!loading && !failed && `${(catalog.data?.total ?? 0).toLocaleString('vi-VN')} kết quả. `}Ưu tiên có ảnh, tiếp đến có bình luận, sau đó theo tên. Chọn phạm vi ở bản đồ Tỉnh thành.</p>}
        {foodyMode && <p className="explore-results-note">{loading ? 'Đang tải dữ liệu Foody…' : `${places.length.toLocaleString('vi-VN')} kết quả từ Foody.`} Tìm theo tên quán hoặc địa chỉ. Chưa có ảnh; bộ lọc sở thích và cảm xúc chưa hỗ trợ.</p>}
        {live && <p className="explore-results-note">Tìm kiếm review toàn quốc. Bộ lọc tỉnh, loại và sở thích chỉ áp dụng cho bản minh họa. <button type="button" onClick={reset}>Xem bản minh họa</button></p>}
        {loading ? <p className="explore-state" role="status">{catalogMode ? 'Đang tải địa điểm…' : foodyMode ? 'Đang tải quán ăn…' : 'Đang tìm những trải nghiệm phù hợp…'}</p> : failed ? <div className="explore-state" role="alert"><h3>{foodyMode ? 'Không tải được dữ liệu Foody' : 'Tìm kiếm tạm thời chưa sẵn sàng'}</h3><p>Vui lòng thử lại sau.</p><button type="button" onClick={() => { if (catalogMode) void catalog.refetch(); else if (foodyMode) void foody.refetch(); else if (!available) void status.refetch(); else void search.refetch() }}>Thử lại</button></div> : !places.length ? <div className="explore-state"><h3>{savedOnly ? 'Chưa có địa điểm đã lưu' : foodyMode ? 'Chưa tìm thấy quán phù hợp' : 'Chưa tìm thấy kết quả phù hợp'}</h3><p>{savedOnly ? 'Nhấn biểu tượng trái tim ở một địa điểm để lưu lại.' : catalogMode ? 'Thử đổi tên địa điểm, loại hoặc tỉnh/thành.' : foodyMode ? 'Thử đổi tên quán, địa chỉ hoặc tỉnh/thành.' : live ? 'Thử diễn đạt khác hoặc tìm một trải nghiệm cụ thể hơn.' : 'Thử thay đổi bộ lọc để xem các kết quả minh họa khác.'}</p></div> : <div className="explore-results-list">{visiblePlaces.map(place => <PlaceCard key={place.id} place={place} compactWithoutPhotos={catalogMode} selected={aspects} saved={saved.some(p => p.id === place.id)} onSave={() => toggleSave(place)} onInspect={catalogMode ? () => setDetailId(detailId === place.id ? '' : place.id) : undefined}>
          {catalogMode && detailId === place.id && <div className="explore-place-detail" aria-label={`Chi tiết ${place.name}`}>
            {detail.isPending ? <p role="status">Đang tải chi tiết…</p> : detail.isError ? <p role="alert">Không tải được chi tiết. <button type="button" onClick={() => void detail.refetch()}>Thử lại chi tiết</button></p> : detail.data && <dl>
              <div><dt>Loại</dt><dd>{detail.data.category ? categoryLabels[detail.data.category] : 'Chưa phân loại'}{detail.data.subcategory && ` · ${detail.data.subcategory}`}</dd></div>
              <div><dt>Tỉnh/thành</dt><dd>{detail.data.province_name ?? 'Chưa xác định'}</dd></div>
              <div><dt>Tọa độ</dt><dd>{detail.data.latitude != null && detail.data.longitude != null ? `${detail.data.latitude}, ${detail.data.longitude}` : 'Chưa có tọa độ'}</dd></div>
              <div><dt>Nguồn</dt><dd>{detail.data.sources.map(s => sourceLabels[s] ?? s).join(' · ')}</dd></div>
              {!place.photos?.length && <div><dt>Đã lưu</dt><dd><button type="button" className="explore-detail-button" aria-label={`${saved.some(p => p.id === place.id) ? 'Bỏ lưu' : 'Lưu'} ${place.name}`} onClick={() => toggleSave(place)}>{saved.some(p => p.id === place.id) ? 'Bỏ lưu địa điểm' : 'Lưu địa điểm'}</button></dd></div>}
            </dl>}
          </div>}
        </PlaceCard>)}</div>}
        {catalogMode && !loading && !failed && <nav className="explore-pagination" aria-label="Phân trang địa điểm">
          <span>Đang hiển thị {visiblePlaces.length ? offset + 1 : 0}–{visiblePlaces.length ? offset + visiblePlaces.length : 0}/{(catalog.data?.total ?? 0).toLocaleString('vi-VN')} kết quả</span>
          <div><button type="button" disabled={offset === 0} onClick={() => { setOffset(Math.max(0, offset - 30)); setDetailId('') }}>Trang trước</button><button type="button" disabled={offset + 30 >= (catalog.data?.total ?? 0)} onClick={() => { setOffset(offset + 30); setDetailId('') }}>Trang sau</button></div>
        </nav>}
        {catalogMode && <p className="explore-results-note">Dữ liệu có nguồn OpenStreetMap: © <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noreferrer">OpenStreetMap contributors · ODbL</a>.</p>}
        {foodyMode && !loading && !failed && <div className="explore-foody-more"><span>Đang hiển thị {visiblePlaces.length.toLocaleString('vi-VN')}/{places.length.toLocaleString('vi-VN')} kết quả</span>{visiblePlaces.length < places.length && <button type="button" onClick={() => setFoodyLimit(foodyLimit + 20)}>Xem thêm</button>}</div>}
        {live && <Link className="explore-advanced-link" to="/semantic-search">Tìm kiếm đánh giá nâng cao ↗</Link>}
      </section>
    </div>
  </div>
}
