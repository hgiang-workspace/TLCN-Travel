import { useEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getJson } from '../../api/client'

type Province = {
  province_id: string; province_name: string; region_id: string; region_name: string
  place_count: number; rated_place_count: number; priced_place_count: number
  rating_sum: number | null; rating_mean: number | null
  price_min_mean: number | null; price_max_mean: number | null; price_midpoint_mean: number | null
  price_min_sum: number | null; price_max_sum: number | null; mapped_place_count: number
}
type Shape = { province_id: string; province_name: string; path: string; bounds: number[] }
type Place = { observation_sk: string; province_id: string; name: string | null; address: string | null; source_url: string | null; price_valid: boolean; price_min_source: number | null; price_max_source: number | null; latitude: number | null; longitude: number | null; location_status: string; rating_valid: boolean; rating_source: number | null }
type MapAsset = { viewBox: string; features: Shape[]; boundary_sha256: string; projection: { x0: number; y1: number; scale: number } }
const money = (n: number | null) => n === null ? 'Chưa có dữ liệu' : `${Math.round(n).toLocaleString('vi-VN')} đ`
const priceRange = (low: number | null, high: number | null) => low === null || high === null ? 'Chưa có dữ liệu' : `${money(low)} – ${money(high)}`
type Metric = 'price' | 'rating' | 'places'
const count = (n: number) => n.toLocaleString('vi-VN')
const rating = (n: number | null) => n === null ? 'Chưa có dữ liệu' : `${n.toLocaleString('vi-VN', { maximumFractionDigits: 2 })}/10`
const control = 'rounded-xl border border-line bg-white px-3 py-2 text-sm'
type Box = [number, number, number, number]
const readBox = (value: string): Box => value.split(/\s+/).map(Number) as Box
function scaleBox(box: Box, factor: number, x = box[0] + box[2] / 2, y = box[1] + box[3] / 2): Box {
  const width = Math.max(0.02, Math.min(2000, box[2] * factor))
  const ratio = width / box[2]
  return [x - (x - box[0]) * ratio, y - (y - box[1]) * ratio, width, box[3] * ratio]
}

export function FoodyProvinceMap() {
  const [region, setRegion] = useState('all')
  const [selected, setSelected] = useState('vn63:ho-chi-minh')
  const [metric, setMetric] = useState<Metric>('price')
  const [zoom, setZoom] = useState(false)
  const [business, setBusiness] = useState('')
  const [manualBox, setManualBox] = useState<Box | null>(null)
  const svgRef = useRef<SVGSVGElement>(null)
  const drag = useRef<{ x: number; y: number; box: Box; moved: boolean } | null>(null)
  const suppressClick = useRef(false)
  const choose = (id: string) => { setSelected(id); setZoom(true); setBusiness(''); setManualBox(null) }
  const data = useQuery({ queryKey: ['foody-map-price-places'], queryFn: ({ signal }) => getJson<{ items: Province[]; places: Place[]; boundary_sha256: string }>('/api/v1/foody/map', undefined, signal) })
  const shapes = useQuery({ queryKey: ['foody-map-hdx-2020'], queryFn: async ({ signal }) => {
    const response = await fetch('/maps/vietnam-63-hdx-2020.json', { signal })
    if (!response.ok) throw new Error('Không tải được ranh giới')
    return await response.json() as MapAsset
  } })
  useEffect(() => {
    const svg = svgRef.current
    if (!svg) return
    const wheel = (event: WheelEvent) => {
      event.preventDefault()
      const box = readBox(svg.getAttribute('viewBox')!)
      const matrix = svg.getScreenCTM()
      if (!matrix) return
      const point = svg.createSVGPoint()
      point.x = event.clientX; point.y = event.clientY
      const anchor = point.matrixTransform(matrix.inverse())
      setManualBox(scaleBox(box, Math.exp(Math.max(-0.3, Math.min(0.3, event.deltaY * 0.002))), anchor.x, anchor.y))
    }
    svg.addEventListener('wheel', wheel, { passive: false })
    return () => svg.removeEventListener('wheel', wheel)
  }, [data.isSuccess, shapes.isSuccess])
  if (data.isPending || shapes.isPending) return <article className="col-span-full rounded-3xl bg-white p-7" role="status">Đang tải bản đồ Foody…</article>
  if (data.isError || shapes.isError) return <article className="col-span-full rounded-3xl bg-white p-7" role="alert">Không tải được bản đồ Foody. <button className={control} onClick={() => { void data.refetch(); void shapes.refetch() }}>Thử lại</button></article>
  if (data.data.boundary_sha256 !== shapes.data.boundary_sha256) return <article role="alert" className="col-span-full p-7">Phiên bản ranh giới không khớp dữ liệu. Cần kiểm tra release trước khi hiển thị điểm.</article>
  const byId = new Map(data.data.items.map(p => [p.province_id, p]))
  const filtered = data.data.items.filter(p => region === 'all' || p.region_id === region)
  if (!filtered.length) return <article className="col-span-full p-7" role="status">Chưa có dữ liệu Foody.</article>
  const current = filtered.find(p => p.province_id === selected) ?? filtered[0]
  const places = filtered.reduce((s, p) => s + p.place_count, 0)
  const rated = filtered.reduce((s, p) => s + p.rated_place_count, 0)
  const sum = filtered.reduce((s, p) => s + (p.rating_sum ?? 0), 0)
  const priced = filtered.reduce((s, p) => s + p.priced_place_count, 0)
  const lowSum = filtered.reduce((s, p) => s + (p.price_min_sum ?? 0), 0)
  const highSum = filtered.reduce((s, p) => s + (p.price_max_sum ?? 0), 0)
  const businesses = data.data.places.filter(p => p.province_id === current.province_id)
  const markerPlaces = businesses.filter(p => p.location_status === 'inside_source_province_boundary' && p.latitude !== null && p.longitude !== null)
  const chosenBusiness = businesses.find(p => p.observation_sk === business)
  const bounds = shapes.data.features.find(s => s.province_id === current.province_id)?.bounds
  const zoomBox = bounds ? `${bounds[0] - 8} ${bounds[1] - 8} ${bounds[2] - bounds[0] + 16} ${bounds[3] - bounds[1] + 16}` : shapes.data.viewBox
  const viewBox = manualBox ?? readBox(zoom ? zoomBox : shapes.data.viewBox)
  const radius = Math.max(viewBox[2], viewBox[3]) / 180
  const resetView = () => { setManualBox(null); setZoom(false) }
  const project = (p: Place) => {
    const { x0, y1, scale } = shapes.data.projection
    const y = Math.log(Math.tan(Math.PI / 4 + (p.latitude ?? 0) * Math.PI / 360)) * 180 / Math.PI
    return { x: ((p.longitude ?? 0) - x0) * scale + 20, y: (y1 - y) * scale + 20 }
  }
  // Fixed bins across regions keep colors comparable after filtering.
  const colors = metric === 'price'
    ? ['#ffedd5', '#fdba74', '#fb923c', '#ea580c', '#9a3412']
    : metric === 'rating'
      ? ['#dcfce7', '#86efac', '#4ade80', '#16a34a', '#166534']
      : ['#dbeafe', '#93c5fd', '#60a5fa', '#2563eb', '#1e3a8a']
  const legendTitle = metric === 'price' ? 'Giá trung bình · Cam · VND'
    : metric === 'rating' ? 'Rating trung bình · Xanh lá · Điểm /10'
      : 'Số cơ sở thu thập · Xanh dương · Cơ sở'
  const thresholds = metric === 'price' ? [50000, 100000, 200000, 500000] : metric === 'rating' ? [6, 7, 8, 9] : [20, 35, 45, 55]
  const labels = metric === 'price' ? ['<50 nghìn', '50–<100 nghìn', '100–<200 nghìn', '200–<500 nghìn', '≥500 nghìn đ'] : metric === 'rating' ? ['Dưới 6', '6–<7', '7–<8', '8–<9', '9–10'] : ['Dưới 20', '20–34', '35–44', '45–54', '55 trở lên']
  const color = (p: Province | undefined) => {
    if (!p) return '#e5e7eb'
    const value = metric === 'price' ? p.price_midpoint_mean : metric === 'rating' ? p.rating_mean : p.place_count
    if (value === null) return '#e5e7eb'
    return colors[thresholds.filter(t => value >= t).length]
  }
  return <article className="col-span-full min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-7" aria-label="Bản đồ Foody theo tỉnh">
    <p className="text-xs font-semibold uppercase tracking-widest text-muted">3.3 · Foody · Bản đồ 63 tỉnh/thành cũ</p>
    <h3 className="mt-2 text-2xl font-semibold">Khoảng giá trung bình và cơ sở theo tỉnh</h3>
    <p className="mt-2 text-sm text-muted">Bấm tỉnh để phóng to và xem các điểm cơ sở. Màu đậm biểu thị giá trị cao hơn.</p>
    <div className="my-5 flex flex-wrap items-center gap-3">
      <label>Vùng <select className={control} value={region} onChange={e => { setRegion(e.target.value); resetView(); setBusiness('') }}><option value="all">Cả nước</option><option value="north">Bắc</option><option value="central">Trung</option><option value="south">Nam</option></select></label>
      <label>Chỉ số <select className={control} value={metric} onChange={e => setMetric(e.target.value as Metric)}><option value="price">Trung điểm khoảng giá trung bình</option><option value="rating">Rating trung bình /10</option><option value="places">Số cơ sở thu thập</option></select></label>
      <label>Tỉnh <select className={control} value={current.province_id} onChange={e => choose(e.target.value)}>{[...filtered].sort((a, b) => a.province_name.localeCompare(b.province_name, 'vi')).map(p => <option value={p.province_id} key={p.province_id}>{p.province_name}</option>)}</select></label>
      <button className={control} onClick={resetView}>Xem toàn quốc</button>
    </div>
    <div className="grid gap-6 lg:grid-cols-[minmax(0,1fr)_minmax(260px,0.7fr)]">
      <div className="rounded-2xl bg-slate-50 p-3">
        <div className="mb-2 flex flex-wrap items-center gap-2"><button className={control} aria-label="Phóng to bản đồ" onClick={() => setManualBox(scaleBox(viewBox, 0.65))}>＋</button><button className={control} aria-label="Thu nhỏ bản đồ" onClick={() => setManualBox(scaleBox(viewBox, 1 / 0.65))}>−</button><button className={control} onClick={() => setManualBox(null)}>Vừa khung</button><span className="text-xs text-muted">Cuộn để zoom · Giữ và kéo để di chuyển</span></div>
        <svg ref={svgRef} viewBox={viewBox.join(' ')} className="mx-auto h-[580px] max-h-[75vh] w-full touch-none cursor-grab active:cursor-grabbing" aria-label="Bản đồ tỉnh: chọn bằng chuột hoặc bộ lọc tỉnh"
          onClickCapture={e => { if (suppressClick.current) { e.stopPropagation(); e.preventDefault(); suppressClick.current = false } }}
          onPointerDown={e => { if (e.button !== 0) return; suppressClick.current = false; drag.current = { x: e.clientX, y: e.clientY, box: viewBox, moved: false } }}
          onPointerMove={e => {
            const start = drag.current
            if (!start) return
            const svg = e.currentTarget
            const matrix = svg.getScreenCTM()
            if (!matrix) return
            const distance = Math.hypot(e.clientX - start.x, e.clientY - start.y)
            if (!start.moved && distance < 4) return
            start.moved = true; suppressClick.current = true
            if (!svg.hasPointerCapture(e.pointerId)) svg.setPointerCapture(e.pointerId)
            const inverse = matrix.inverse()
            const dx = (e.clientX - start.x) * inverse.a + (e.clientY - start.y) * inverse.c
            const dy = (e.clientX - start.x) * inverse.b + (e.clientY - start.y) * inverse.d
            setManualBox([start.box[0] - dx, start.box[1] - dy, start.box[2], start.box[3]])
          }}
          onPointerUp={e => { drag.current = null; if (e.currentTarget.hasPointerCapture(e.pointerId)) e.currentTarget.releasePointerCapture(e.pointerId) }}
          onPointerCancel={() => { drag.current = null; suppressClick.current = false }}>
          {shapes.data.features.map(shape => {
            const p = byId.get(shape.province_id)
            const active = region === 'all' || p?.region_id === region
            const chosen = current.province_id === shape.province_id
            return <path key={shape.province_id} d={shape.path} fill={active ? color(p) : '#f1f5f9'} fillRule="evenodd" stroke={chosen ? '#183d38' : '#fff'} strokeWidth={chosen ? 2 : 0.7} vectorEffect="non-scaling-stroke" className={active ? 'cursor-pointer hover:brightness-90 focus:outline-none focus:stroke-amber-600' : ''} role="button" aria-label={`${shape.province_name}: ${p ? metric === 'price' ? money(p.price_midpoint_mean) : metric === 'rating' ? rating(p.rating_mean) : `${count(p.place_count)} cơ sở` : 'Chưa có dữ liệu'}`} aria-pressed={chosen} aria-disabled={!active} tabIndex={active ? 0 : -1} onClick={() => { if (active) choose(shape.province_id) }} onKeyDown={e => { if (active && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); choose(shape.province_id) } }}>
              <title>{shape.province_name}: {p ? `${count(p.place_count)} cơ sở · Rating ${rating(p.rating_mean)} · ${count(p.rated_place_count)} có rating` : 'Chưa có dữ liệu'}</title>
            </path>
          })}
          {zoom && markerPlaces.map(p => {
            const point = project(p)
            return <circle key={p.observation_sk} cx={point.x} cy={point.y} r={business === p.observation_sk ? radius * 1.5 : radius} fill={business === p.observation_sk ? '#b45309' : '#1d4ed8'} stroke="white" strokeWidth={0.8} vectorEffect="non-scaling-stroke" tabIndex={0} role="button" aria-label={p.name ?? 'Cơ sở Foody'} onClick={() => setBusiness(p.observation_sk)} onKeyDown={e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); setBusiness(p.observation_sk) } }}><title>{p.name}: {p.price_valid ? priceRange(p.price_min_source, p.price_max_source) : 'Chưa có giá hợp lệ'}</title></circle>
          })}
        </svg>
        <p className="mt-3 text-sm font-semibold">{legendTitle}</p>
        <div className="mt-2 flex flex-wrap gap-3 text-xs">{labels.map((label, i) => <span className="flex items-center gap-1" key={label}><span className="inline-block h-3 w-3 rounded-sm" style={{ background: colors[i] }} />{label}</span>)}<span>■ Xám: chưa có dữ liệu</span></div>
      </div>
      <div aria-live="polite">
        {chosenBusiness && <div className="mb-4 rounded-2xl border border-blue-200 bg-blue-50 p-4"><h4 className="font-semibold">{chosenBusiness.name ?? 'Chưa có tên'}</h4><p className="mt-2 text-sm">{chosenBusiness.address ?? 'Chưa có địa chỉ'}</p><p className="mt-2 text-sm">{chosenBusiness.price_valid ? priceRange(chosenBusiness.price_min_source, chosenBusiness.price_max_source) : 'Chưa có giá hợp lệ'}</p><p className="mt-2 text-sm">Rating: {rating(chosenBusiness.rating_valid ? chosenBusiness.rating_source : null)}</p>{chosenBusiness.source_url && /^https?:\/\//.test(chosenBusiness.source_url) && <a className="text-sm underline" target="_blank" rel="noreferrer" href={chosenBusiness.source_url}>Xem nguồn Foody</a>}</div>}
        <div className="rounded-2xl border border-line p-5">
          <p className="text-sm text-muted">Tỉnh đang chọn · Miền {current.region_name}</p><h4 className="mt-1 text-2xl font-semibold">{current.province_name}</h4>
          <p className="mt-5 text-sm text-muted">Khoảng giá trung bình · {count(current.priced_place_count)} cơ sở có giá hợp lệ</p><p className="mt-1 text-2xl font-semibold text-[#337f74]">{priceRange(current.price_min_mean, current.price_max_mean)}</p><p className="mt-2 text-sm">Trung điểm trung bình: <strong>{money(current.price_midpoint_mean)}</strong></p><p className="mt-2 text-sm text-muted">Rating nguồn trung bình: {rating(current.rating_mean)}</p>
          <dl className="mt-5 space-y-3 text-sm">{[['Cơ sở thu thập', current.place_count], ['Cơ sở có rating', current.rated_place_count], ['Cơ sở thiếu rating', current.place_count - current.rated_place_count], ['Cơ sở có khoảng giá hợp lệ', current.priced_place_count]].map(([label, value]) => <div className="flex justify-between gap-3 border-b border-line pb-2" key={label}><dt>{label}</dt><dd className="font-semibold">{count(Number(value))}</dd></div>)}</dl>
        </div>
        <div className="mt-4 rounded-2xl bg-[#eaf4f1] p-5 text-sm"><h4 className="font-semibold">{region === 'all' ? 'Tổng 63 tỉnh/thành' : `Tổng miền ${current.region_name}`}</h4><p className="mt-2">{count(places)} cơ sở · {count(rated)} có rating</p><p className="mt-2">Rating trung bình: <strong>{rating(rated ? sum / rated : null)}</strong></p><p className="mt-2 text-xs text-muted">Tổng rating chia số cơ sở có rating; không lấy trung bình các tỉnh.</p></div>
        <div className="mt-4 rounded-2xl bg-amber-50 p-5 text-sm"><p>Khoảng giá trung bình trong vùng đang lọc</p><p className="mt-2 text-lg font-semibold">{priceRange(priced ? lowSum / priced : null, priced ? highSum / priced : null)}</p><p className="mt-2 text-xs text-muted">{count(priced)} cơ sở có giá hợp lệ · Tính từ tổng giá và số cơ sở, không lấy trung bình các tỉnh.</p></div>
      </div>
    </div>
    {zoom && <section className="mt-5 rounded-2xl border border-line p-4"><h4 className="font-semibold">Cơ sở tại {current.province_name}</h4><p className="mt-2 text-xs text-muted">Hiện {markerPlaces.length}/{businesses.length} điểm trong ranh giới năm 2020. Tọa độ thiếu hoặc lệch tỉnh được giữ trong danh sách, không đặt chấm giả.</p><div className="mt-3 max-h-72 overflow-y-auto"><ul className="divide-y divide-slate-100">{businesses.map(p => <li key={p.observation_sk}><button className="w-full rounded-lg p-3 text-left text-sm hover:bg-slate-50" onClick={() => setBusiness(p.observation_sk)}><span className="font-semibold">{p.name ?? 'Chưa có tên'}</span><span className="ml-2 text-muted">{p.price_valid ? priceRange(p.price_min_source, p.price_max_source) : 'Chưa có giá hợp lệ'}</span><span className="block text-xs text-muted">{p.location_status === 'inside_source_province_boundary' ? 'Có điểm trên bản đồ' : 'Tọa độ thiếu hoặc cần kiểm tra'}</span></button></li>)}</ul></div></section>}
    <p className="mt-4 text-xs text-muted">Khoảng giá trung bình = trung bình giá thấp nhất – trung bình giá cao nhất. Màu theo trung bình trung điểm khoảng giá; không phải chi tiêu thực tế hay giá hiện tại.</p>
    <p className="mt-5 text-xs text-muted">Nguồn số liệu: Foody · Nhóm theo nhãn địa lý nguồn, chưa xác minh vị trí từng cơ sở. Số cơ sở thu thập không phải thị phần. Rating là điểm nguồn của cơ sở, không phải sentiment.</p>
    <p className="mt-2 text-xs text-muted">Hình ranh giới năm 2020: Government of Viet Nam / HDX qua geoBoundaries gbHumanitarian, CC BY 3.0 IGO; đã chuyển thành đường SVG. Hiển thị theo danh mục 63 tỉnh cũ, không phải địa giới hiện hành. <a className="underline" href="https://www.geoboundaries.org/api/current/gbHumanitarian/VNM/ADM1/" target="_blank" rel="noreferrer">Nguồn bản đồ</a></p>
  </article>
}
