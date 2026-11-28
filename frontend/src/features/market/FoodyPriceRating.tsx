import { FoodyComparisonChart as Comparison } from './FoodyComparisonChart'
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getJson } from '../../api/client'

type Place = {
  observation_sk: string
  name: string
  address: string | null
  province_raw: string | null
  city_raw: string | null
  district_raw: string | null
  rating_source: number
  rating_scale: number
  review_count: number | null
  price_min_source: number
  price_max_source: number
  price_midpoint_vnd: number
  currency: string
  source_url: string
}
type Sort = 'name' | 'rating' | 'reviews' | 'price'
const money = (value: number) => `${value.toLocaleString('vi-VN')} đ`
const location = (row: Place) => row.province_raw || row.city_raw || 'Chưa rõ'
const control = 'rounded-xl border border-line bg-slate-50 px-3 py-2 text-sm'

export function FoodyPriceRating() {
  const [geography, setGeography] = useState('')
  const [search, setSearch] = useState('')
  const [sort, setSort] = useState<Sort>('name')
  const [page, setPage] = useState(1)
  const query = useQuery({ queryKey: ['foody-price-rating'], queryFn: ({ signal }) => getJson<{items: Place[]}>('/api/v1/foody/price-rating', undefined, signal) })
  if (query.isPending) return <article className="rounded-2xl border border-line bg-white p-6" role="status">Đang tải Foody…</article>
  if (query.isError) return <article className="rounded-2xl border border-line bg-white p-6" role="alert">Không tải được Foody. <button onClick={() => { void query.refetch() }}>Thử lại</button></article>
  if (!query.data.items.length) return <article className="rounded-2xl border border-line bg-white p-6">Chưa có dữ liệu Foody.</article>
  const all = query.data.items.map(row => ({ ...row, rating_source: Number(row.rating_source), price_min_source: Number(row.price_min_source), price_max_source: Number(row.price_max_source), review_count: row.review_count === null ? null : Number(row.review_count) }))
  const labels = [...new Set(all.map(location))].sort((a,b) => a.localeCompare(b,'vi'))
  const current = geography || (labels.includes('TP. HCM') ? 'TP. HCM' : labels[0])
  const filtered = all.filter(row => current === '__all__' || location(row) === current).filter(row => row.name.toLocaleLowerCase('vi-VN').includes(search.trim().toLocaleLowerCase('vi-VN'))).sort((a,b) => {
    const difference = sort === 'rating' ? b.rating_source-a.rating_source : sort === 'reviews' ? (b.review_count ?? -1)-(a.review_count ?? -1) : sort === 'price' ? a.price_min_source-b.price_min_source : a.name.localeCompare(b.name,'vi')
    return difference || a.observation_sk.localeCompare(b.observation_sk)
  })
  const pageSize = 10
  const pages = Math.max(1, Math.ceil(filtered.length/pageSize))
  const currentPage = Math.min(page,pages)
  const points = filtered.slice((currentPage-1)*pageSize,currentPage*pageSize)
  const priceMax = Math.max(1,...filtered.map(row => row.price_max_source))
  const pagination = <div className="flex flex-wrap items-center gap-3 text-sm"><span>{filtered.length.toLocaleString('vi-VN')} cơ sở · Trang {currentPage}/{pages}</span><button className={`${control} disabled:opacity-40`} disabled={currentPage === 1} onClick={() => setPage(currentPage-1)}>Trước</button><button className={`${control} disabled:opacity-40`} disabled={currentPage === pages} onClick={() => setPage(currentPage+1)}>Sau</button></div>
  return <article aria-label="Foody · Giá và rating nguồn" className="col-span-full min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-7">
    <p className="text-xs font-semibold uppercase tracking-widest text-muted">3.3 · Foody</p><h3 className="mt-2 text-2xl font-semibold">So sánh khoảng giá và rating theo cơ sở</h3><p className="mt-2 text-sm text-muted">Hai biểu đồ dùng cùng danh sách và thứ tự cơ sở để đối chiếu giá với rating.</p>
    <div className="my-5 flex flex-wrap gap-3"><label className="text-sm">Địa lý nguồn<select className={`ml-2 ${control}`} value={current} onChange={e => { setGeography(e.target.value); setPage(1) }}><option value="__all__">Tất cả địa lý</option>{labels.map(v => <option key={v}>{v}</option>)}</select></label><input className={control} aria-label="Tìm tên cơ sở" placeholder="Tìm tên cơ sở…" value={search} onChange={e => { setSearch(e.target.value); setPage(1) }} /><select className={control} aria-label="Sắp xếp cơ sở" value={sort} onChange={e => { setSort(e.target.value as Sort); setPage(1) }}><option value="name">Theo tên</option><option value="rating">Rating cao trước</option><option value="reviews">Nhiều đánh giá trước</option><option value="price">Giá thấp trước</option></select></div>
    {pagination}
    {!points.length ? <p className="my-8 text-muted" role="status">Không tìm thấy cơ sở phù hợp. Thử thay đổi từ khóa hoặc địa lý.</p> : <><div className="my-5 grid gap-5 xl:grid-cols-2"><Comparison points={points} priceMax={priceMax} metric="price" /><Comparison points={points} priceMax={priceMax} metric="rating" /></div>{pagination}
      <details className="mt-5 border-t border-line pt-4"><summary className="cursor-pointer text-sm font-semibold">Chi tiết {points.length} cơ sở đang xem và nguồn</summary><div className="mt-3 overflow-x-auto"><table className="w-full text-left text-xs"><thead><tr>{['Cơ sở','Địa chỉ','Khoảng giá','Rating','Số đánh giá'].map(v => <th className="p-3" key={v}>{v}</th>)}</tr></thead><tbody>{points.map(row => <tr className="border-t border-line" key={row.observation_sk}><td className="p-3">{/^https?:\/\//.test(row.source_url) ? <a href={row.source_url} target="_blank" rel="noreferrer" className="text-[#33857c] underline">{row.name}</a> : row.name}</td><td className="p-3">{row.address ?? 'Chưa rõ'}</td><td className="p-3">{money(row.price_min_source)}–{money(row.price_max_source)}</td><td className="p-3">{row.rating_source}/10</td><td className="p-3">{row.review_count?.toLocaleString('vi-VN') ?? 'Chưa rõ'}</td></tr>)}</tbody></table></div></details>
    </>}
    <p className="mt-5 text-xs text-muted">Nguồn Foody · Khoảng giá và rating tại thời điểm thu thập, không phải giá hiện tại hoặc chi tiêu thực tế. Nhãn địa lý theo nguồn. Số đánh giá khác nhau giữa các cơ sở; không diễn giải rating thành xếp hạng chất lượng toàn thị trường.</p>
  </article>
}
