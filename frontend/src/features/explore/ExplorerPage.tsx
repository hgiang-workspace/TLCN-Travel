import { useEffect, useState } from 'react'
import { ArrowRight, Compass, MapPin, Mountain, Trees, Waves, Wind, Search, Hotel, Utensils, Bus, Pause, Play, RotateCcw, Plus, Minus } from 'lucide-react'
import { Link } from 'react-router'
import './explorer.css'
import './explorer-refinement.css'

type Shape = { province_id: string; province_name: string; path: string; bounds: number[] }
type MapAsset = { viewBox: string; features: Shape[] }
const domains = [
  { label: 'Tham quan', icon: Mountain, description: 'Thiên nhiên, văn hóa & những điểm dừng chân.' },
  { label: 'Lưu trú', icon: Hotel, description: 'Khách sạn, homestay & không gian nghỉ ngơi.' },
  { label: 'Ẩm thực', icon: Utensils, description: 'Hương vị địa phương, nhà hàng & cà phê.' },
  { label: 'Di chuyển', icon: Bus, description: 'Khám phá thông tin nhà xe & tuyến di chuyển.' },
]

export function NatureScene({ theme = 'forest' }: { theme?: string }) {
  return <div className={`nature-scene nature-${theme}`} aria-hidden="true">
    <div className="nature-sun" /><div className="nature-cloud cloud-one" /><div className="nature-cloud cloud-two" />
    <svg viewBox="0 0 600 300" preserveAspectRatio="xMidYMax slice">
      <path fill="#a4c9bb" d="M0 200 90 75 185 185 300 65 440 195 520 110 600 190V300H0Z" />
      <path fill="#639c88" d="M0 240 140 155 260 240 410 130 600 250V300H0Z" />
      <path fill="#276854" d="M0 270Q140 210 280 260T600 235V300H0Z" />
      {[35, 85, 480, 540].map((x, i) => <g className="nature-tree" key={x} style={{ animationDelay: `${i}s`, transformOrigin: `${x}px 300px` }}><path fill="#174f43" d={`M${x} 165l-28 65h15l-24 40h29v30h16v-30h29l-24-40h15Z`} /></g>)}
      <path className="nature-water" fill="#7ac6c7" d="M230 245Q330 230 600 245V300H160Q330 275 230 245Z" />
      <g className="nature-ripples" fill="none" stroke="#dbf3e8" strokeWidth="2"><path d="M310 260h70m45 14h90m-260 12h70m170 5h60" /></g>
    </svg>
    {[0, 1, 2, 3, 4].map(i => <i className="nature-leaf" key={i} style={{ left: `${12 + i * 19}%`, animationDelay: `${i * -2.4}s` }} />)}
  </div>
}

export function ExplorerPage() {
  const [asset, setAsset] = useState<MapAsset | null>(null)
  const [error, setError] = useState(false)
  const [attempt, setAttempt] = useState(0)
  const [selected, setSelected] = useState('vn63:lam-dong')
  const [query, setQuery] = useState('')
  const [tab, setTab] = useState('Tổng quan')
  const [motion, setMotion] = useState(true)
  const [zoom, setZoom] = useState(1)
  useEffect(() => {
    const controller = new AbortController()
    fetch('/maps/vietnam-63-hdx-2020.json', { signal: controller.signal }).then(r => {
      if (!r.ok) throw new Error('map')
      return r.json() as Promise<MapAsset>
    }).then(setAsset).catch(() => { if (!controller.signal.aborted) setError(true) })
    return () => controller.abort()
  }, [attempt])
  const province = asset?.features.find(p => p.province_id === selected)
  const name = province?.province_name ?? 'Lâm Đồng'
  const theme = /khanh-hoa|da-nang|ba-ria|binh-thuan|kien-giang|quang-ninh/.test(selected) ? 'coast' : 'forest'
  const results = asset?.features.filter(p => p.province_name.toLocaleLowerCase('vi').includes(query.trim().toLocaleLowerCase('vi'))) ?? []
  const choose = (id: string) => { setSelected(id); setQuery(''); setZoom(1) }
  const box = asset?.viewBox.split(/\s+/).map(Number) ?? [0, 0, 600, 642]
  const bounds = province?.bounds
  const cx = bounds ? (bounds[0] + bounds[2]) / 2 : box[2] / 2
  const cy = bounds ? (bounds[1] + bounds[3]) / 2 : box[3] / 2
  const width = box[2] / zoom, height = box[3] / zoom
  const viewBox = zoom === 1 ? box.join(' ') : `${cx - width / 2} ${cy - height / 2} ${width} ${height}`
  return <div className={`travel-explorer ${motion ? '' : 'motion-paused'}`} data-nature={theme}>
    <header className="explorer-header"><div className="explorer-heading-copy"><span className="eyebrow">VIETNAM · TRAVEL EXPLORER</span><h1>Khám phá Việt Nam<span>.</span></h1><p>Mỗi vùng đất, một câu chuyện. Chạm vào bản đồ để bắt đầu.</p></div><button className="motion-toggle" aria-pressed={motion} onClick={() => setMotion(!motion)}>{motion ? <Pause size={15} /> : <Play size={15} />}{motion ? 'Tắt chuyển động' : 'Bật chuyển động'}</button></header>
    <div className="explorer-workspace">
      <section className={`living-map map-${theme}`} aria-label="Bản đồ khám phá Việt Nam">
        <div className="map-search"><Search size={19} /><input aria-label="Tìm tỉnh thành" placeholder="Bạn muốn khám phá nơi nào?" value={query} onChange={e => setQuery(e.target.value)} />{query && <div className="province-results">{results.length ? results.map(p => <button key={p.province_id} onClick={() => choose(p.province_id)}><MapPin size={15} />{p.province_name}</button>) : <p>Không tìm thấy tỉnh/thành theo tên này.</p>}</div>}</div>
        <div className="map-caption"><div><span className="eyebrow">BẢN ĐỒ KHÁM PHÁ</span><h2>Bạn muốn đi đâu?</h2></div><p>Chọn một tỉnh/thành<br />trên bản đồ bên dưới.</p></div>
        <div className="ocean-lines" aria-hidden="true"><i /><i /><i /></div>
        {error ? <div className="map-message" role="alert">Không tải được bản đồ.<button onClick={() => { setError(false); setAttempt(attempt + 1) }}>Thử lại</button></div> : !asset ? <p className="map-message" role="status">Đang mở bản đồ…</p> : <svg className="vietnam-map" viewBox={viewBox} aria-label="Ranh giới tỉnh thành năm 2020">
          {asset.features.map((p, i) => <path key={p.province_id} d={p.path} fill={p.province_id === selected ? '#087e72' : ['#c5d9ba', '#b4d1af', '#d5dfbd', '#aecbad'][i % 4]} stroke="#f7fbef" strokeWidth={0.65} vectorEffect="non-scaling-stroke" role="button" tabIndex={0} aria-label={`Khám phá ${p.province_name}`} aria-pressed={p.province_id === selected} onClick={() => choose(p.province_id)} onKeyDown={e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); choose(p.province_id) } }}><title>{p.province_name} · Chưa kết nối độ phủ</title></path>)}
          {bounds && <g pointerEvents="none"><circle className="location-pulse" cx={cx} cy={cy} r="10" /><circle cx={cx} cy={cy} r="4" fill="#ffca79" stroke="white" strokeWidth="2" /></g>}
        </svg>}
        <span className="sea-label">BIỂN ĐÔNG</span>
        <div className="map-controls"><button aria-label="Phóng to" disabled={zoom >= 4} onClick={() => setZoom(Math.min(4, zoom + 0.75))}><Plus size={18} /></button><button aria-label="Thu nhỏ" disabled={zoom <= 1} onClick={() => setZoom(Math.max(1, zoom - 0.75))}><Minus size={18} /></button><button aria-label="Toàn cảnh Việt Nam" onClick={() => setZoom(1)}><RotateCcw size={16} /></button></div>
        <div className="selected-map-label"><span className="location-dot" /><div><small>VÙNG ĐẤT ĐANG CHỌN</small><strong>{name}</strong></div><Compass size={22} /></div>
        <p className="map-attribution">Ranh giới 2020 · 63 tỉnh/thành · Không đại diện địa giới hiện hành<br /><a href="https://www.geoboundaries.org/api/current/gbHumanitarian/VNM/ADM1/" target="_blank" rel="noreferrer">Government of Viet Nam / HDX · geoBoundaries · CC BY 3.0 IGO</a></p>
      </section>
      <aside className="discovery-panel" aria-label="Khám phá địa phương">
        <div className="discovery-title"><span className="eyebrow"><MapPin size={13} /> GÓC KHÁM PHÁ CỦA BẠN</span><h2>{name}</h2><p>Một điểm bắt đầu cho hành trình khám phá.</p></div>
        <div className="discovery-tabs" role="tablist" aria-label="Nhóm trải nghiệm">{['Tổng quan', ...domains.map(d => d.label)].map(t => <button key={t} id={`tab-${t}`} role="tab" aria-selected={tab === t} aria-controls="discovery-content" onClick={() => setTab(t)}>{t}</button>)}</div>
        <div id="discovery-content" role="tabpanel" aria-labelledby={`tab-${tab}`} key={`${selected}-${tab}`} className="discovery-content">
          <div className="landscape-card"><NatureScene theme={theme} /><div className="landscape-copy"><span>{theme === 'coast' ? 'LẮNG NGHE BIỂN THỞ' : 'MỘT CHÚT BÌNH YÊN'}</span><h3>{theme === 'coast' ? 'Theo những con sóng' : 'Chạm vào thiên nhiên'}</h3><p>Phong cảnh minh họa · {name}</p></div><span className="landscape-icon">{theme === 'coast' ? <Waves size={20} /> : <Trees size={20} />}</span></div>
          <div className="section-heading"><h3>{tab === 'Tổng quan' ? 'Bạn muốn trải nghiệm điều gì?' : `Khám phá ${tab.toLocaleLowerCase('vi')}`}</h3><span>04 LĨNH VỰC</span></div>
          {tab === 'Tổng quan' ? <div className="domain-grid">{domains.map(({ label, icon: Icon, description }, i) => <button className={`domain-card domain-${i}`} key={label} onClick={() => setTab(label)}><span className="domain-icon"><Icon size={21} /></span><ArrowRight className="domain-arrow" size={16} /><strong>{label}</strong><p>{description}</p></button>)}</div> : <div className="domain-empty"><Compass size={28} /><h3>Khám phá bắt đầu từ dữ liệu</h3><p>{domains.find(d => d.label === tab)?.description}</p><p>Danh sách {tab.toLocaleLowerCase('vi')} tại {name} chưa được kết nối trong giao diện này.</p><Link to="/semantic-search">Tìm qua nội dung đánh giá <ArrowRight size={15} /></Link></div>}
          <div className="evidence-teaser"><Wind size={22} /><div><strong>Hiểu trải nghiệm, qua từng đánh giá</strong><p>Khám phá các khía cạnh và bằng chứng nguồn qua tìm kiếm ngữ nghĩa.</p><Link to="/semantic-search">Khám phá đánh giá <ArrowRight size={14} /></Link></div></div>
          <div className="coverage-note"><span /><div><strong>Bản xem trước giao diện</strong><p>Chưa kết nối địa điểm, ABSA, độ phủ và thời điểm cập nhật. Màu bản đồ mang tính trang trí.</p></div></div>
        </div>
      </aside>
    </div>
    <footer className="explorer-footer"><span>ĐI CHẬM MỘT CHÚT. KHÁM PHÁ NHIỀU HƠN.</span><span><Trees size={14} /> Cảm hứng từ thiên nhiên Việt Nam</span></footer>
  </div>
}
