import { Bar, BarChart, CartesianGrid, Cell, LabelList, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'

type Place = { observation_sk: string; name: string; rating_source: number; review_count: number | null; price_min_source: number; price_max_source: number }
const colors = ['#33857c', '#6077b8', '#b9803c', '#a56385', '#6b9147', '#4583a5', '#8872ac', '#bd7255', '#518a73', '#7b7e47']
const money = (n: number) => `${n.toLocaleString('vi-VN')} đ`
const axisPrice = (n: number) => n >= 1_000_000 ? `${Number((n / 1_000_000).toFixed(2))}tr` : `${Number((n / 1000).toFixed(1))}k`

export function FoodyComparisonChart({ points, priceMax, metric }: { points: Place[]; priceMax: number; metric: 'price' | 'rating' }) {
  const price = metric === 'price'
  const data = points.map(row => ({ ...row, priceRange: [row.price_min_source, row.price_max_source] }))
  return <section className="min-w-0 rounded-2xl border border-line bg-white p-4" aria-label={price ? 'Khoảng giá theo cơ sở' : 'Rating theo cơ sở'}>
    <h4 className="text-lg font-semibold">{price ? 'Khoảng giá theo từng cơ sở' : 'Rating theo từng cơ sở'}</h4>
    <p className="mb-4 mt-2 min-h-10 text-xs text-muted">{price ? 'Mỗi đoạn màu bắt đầu ở giá thấp nhất và kết thúc ở giá cao nhất.' : 'Mỗi thanh là rating của một cơ sở. Cùng màu và thứ tự với biểu đồ giá.'}</p>
    <div className="overflow-x-auto"><div style={{ minWidth: 580, height: Math.max(300, points.length * 62 + 80) }} role="img" aria-label={price ? 'Biểu đồ khoảng giá VND theo cơ sở' : 'Biểu đồ thanh rating theo cơ sở, thang 0 đến 10'}>
      <ResponsiveContainer width="100%" height="100%"><BarChart layout="vertical" data={data} margin={{ top: 15, bottom: 35, left: 5, right: price ? 125 : 100 }} barSize={20}>
        <CartesianGrid horizontal={false} strokeDasharray="3 3" stroke="#dce6e3" />
        <XAxis type="number" domain={price ? [0, priceMax] : [0,10]} tickFormatter={value => price ? axisPrice(Number(value)) : String(value)} ticks={price ? undefined : [0,2,4,6,8,10]} label={{ value: price ? 'Giá VND' : 'Rating /10', position: 'bottom', offset: 15 }} />
        <YAxis type="category" dataKey="observation_sk" width={195} interval={0} tickFormatter={key => { const name = points.find(row => row.observation_sk === key)?.name ?? ''; return name.length > 29 ? `${name.slice(0,28)}…` : name }} tick={{ fontSize: 11 }} />
        <Tooltip content={({active,payload}) => {
          const row = payload?.[0]?.payload as typeof data[number] | undefined
          return active && row ? <div className="max-w-xs rounded-xl border border-line bg-white p-4 text-sm shadow-lg"><strong>{row.name}</strong><p>Khoảng giá: {money(row.price_min_source)}–{money(row.price_max_source)}</p><p>Rating: {row.rating_source}/10</p><p>{row.review_count === null ? 'Chưa rõ số đánh giá' : `${row.review_count.toLocaleString('vi-VN')} đánh giá`}</p></div> : null
        }} />
        <Bar dataKey={price ? 'priceRange' : 'rating_source'} isAnimationActive={false} radius={price ? [5,5,5,5] : [0,5,5,0]} minPointSize={3}>
          {data.map((row,index) => <Cell key={row.observation_sk} fill={colors[index % colors.length]} />)}
          {price ? <LabelList dataKey="priceRange" position="right" formatter={value => Array.isArray(value) ? `${axisPrice(Number(value[0]))}–${axisPrice(Number(value[1]))}` : ''} style={{ fontSize: 10, fill: '#334155' }} /> : <LabelList dataKey="rating_source" position="right" formatter={value => `${Number(value).toLocaleString('vi-VN')}/10`} style={{ fontSize: 11, fill: '#334155' }} />}
        </Bar>
      </BarChart></ResponsiveContainer>
    </div></div>
    <p className="mt-3 text-xs text-muted">{price ? 'Thang giá cố định giữa các trang trong cùng bộ lọc. Rê chuột xem tên đầy đủ và giá chính xác.' : 'Số đánh giá được hiển thị trong tooltip và bảng chi tiết, không dùng để tự suy ra chất lượng.'}</p>
  </section>
}
