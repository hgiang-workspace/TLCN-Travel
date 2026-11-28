import { useQuery } from '@tanstack/react-query'
import { CartesianGrid, ResponsiveContainer, Scatter, ScatterChart, Tooltip, XAxis, YAxis } from 'recharts'
import { getJson } from '../../api/client'

type Offer = {
  offer_sk: string; requested_destination: string; operator_name: string
  transport_type: string; departure_date: string; price_vnd: number | string
  duration_min: number; source_url: string | null
}
type Dashboard = { items: Offer[]; gold_snapshot_id: number; record_count: number }
const colors = ['#437f76', '#b58136', '#6579ab', '#a36585', '#658b42', '#a15b48']

export function TransportCharts() {
  const query = useQuery({
    queryKey: ['transport-dashboard'],
    queryFn: ({ signal }) => getJson<Dashboard>('/api/v1/transport/dashboard', undefined, signal),
  })
  if (query.isPending) return <p role="status">Đang tải dữ liệu giao thông…</p>
  if (query.isError) return <div role="alert">Không tải được dữ liệu giao thông. <button onClick={() => { void query.refetch() }}>Thử lại</button></div>
  const items = query.data.items
  if (!items.length) return <p>Chưa có dữ liệu giao thông.</p>
  const destinations = [...new Set(items.map(row => row.requested_destination))].sort((a, b) => a.localeCompare(b, 'vi'))
  const height = Math.max(350, destinations.length * 32)
  return <>
    <article aria-label="Kết nối giao thông từ TP.HCM" className="rounded-3xl border border-line bg-white p-6">
      <h3 className="text-xl font-semibold">Kết nối giao thông từ TP.HCM</h3>
      <p className="my-3 text-sm text-muted">Mỗi đường là một điểm đến trong mẫu xe khách. Số bên phải là bản ghi vé quan sát, không phải số chuyến riêng biệt.</p>
      <svg viewBox={`0 0 560 ${height}`} className="w-full" role="img" aria-label={`TP.HCM kết nối ${destinations.length} điểm đến trong mẫu`}>
        {destinations.map((name, index) => {
          const y = 20 + index * 32
          const count = items.filter(row => row.requested_destination === name).length
          return <g key={name}>
            <path d={`M 115 ${height / 2} C 230 ${height / 2}, 220 ${y}, 320 ${y}`} fill="none" stroke="#80aaa2" strokeWidth={1 + count} />
            <circle cx="320" cy={y} r="4" fill="#437f76" />
            <text x="335" y={y + 5} fontSize="14">{name} · {count} quan sát</text>
          </g>
        })}
        <rect x="5" y={height / 2 - 23} width="115" height="46" rx="15" fill="#e9f3ef" />
        <text x="62" y={height / 2 + 5} textAnchor="middle" fontSize="15">TP.HCM</text>
      </svg>
      <p className="text-xs text-muted">Nguồn Vexere · Sàng lọc văn bản tự động, chưa xác minh địa lý thủ công.</p>
    </article>
    <article aria-label="Chi phí và thời gian từ TP.HCM" className="rounded-3xl border border-line bg-white p-6">
      <h3 className="text-xl font-semibold">Chi phí và thời gian từ TP.HCM</h3>
      <p className="my-3 text-sm text-muted">Mỗi điểm là một bản ghi vé. Sang phải: lâu hơn; lên cao: giá cao hơn. Rê chuột để xem nhà vận hành và ngày khởi hành.</p>
      <div style={{ height: 400 }}>
        <ResponsiveContainer width="100%" height="100%">
          <ScatterChart margin={{ top: 15, right: 25, bottom: 35, left: 20 }}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis type="number" dataKey="hours" name="Thời lượng" unit=" giờ" label={{ value: 'Thời lượng (giờ)', position: 'bottom', offset: 15 }} />
            <YAxis type="number" dataKey="price" name="Giá vé" unit=" đ" tickFormatter={value => `${Number(value) / 1000}k`} />
            <Tooltip content={({ active, payload }) => {
              const point = payload?.[0]?.payload as (Offer & { price: number }) | undefined
              return active && point ? <div className="rounded-xl border border-line bg-white p-3 text-sm shadow">
                <strong>{point.requested_destination}</strong><p>{point.operator_name}</p>
                <p>{point.price.toLocaleString('vi-VN')} VND · {point.duration_min} phút</p>
                <p>Khởi hành: {point.departure_date}</p>
              </div> : null
            }} />
            {destinations.map((name, index) => <Scatter key={name} name={name} fill={colors[index % colors.length]} data={items.filter(row => row.requested_destination === name).map(row => ({ ...row, hours: row.duration_min / 60, price: Number(row.price_vnd) }))} />)}
          </ScatterChart>
        </ResponsiveContainer>
      </div>
      <p className="text-xs text-muted">{items.length} quan sát · Ngày khởi hành: {[...new Set(items.map(row => row.departure_date))].join(', ')} · Giá quan sát, không phải giá hiện tại. Các điểm trùng giá/thời lượng có thể chồng nhau.</p>
    </article>
  </>
}
