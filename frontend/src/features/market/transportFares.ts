import points from './transportPoints.json'

export type FareRow = {
  requested_destination: string
  operator_name: string
  transport_type: string
  price_vnd: string | number | null
  source_url?: string | null
  departure_date?: string
  duration_min?: number
  checkedAt?: string
  province?: string
}

type Listing = { destination: string; operator: string; mode: string; url: string; origin: string; province: string }
export async function loadTransportDirectory(signal: AbortSignal) {
  async function read<T>(name: string): Promise<T> {
    const response = await fetch('/vexere_' + name + '.json', { signal })
    if (!response.ok) throw new Error('Missing Vexere file')
    return response.json()
  }
  const [bus, rail, media] = await Promise.all([
    read<{ items: Listing[] }>('bus'), read<{ items: Listing[] }>('rail_air'),
    read<{ provinces: Record<string, string> }>('media'),
  ])
  return { listings: [...bus.items, ...rail.items]
    .filter(r => r.origin === 'Hồ Chí Minh' && r.url.startsWith('https://vexere.com/'))
    .map(r => ({ requested_destination: r.destination, operator_name: r.operator,
      transport_type: r.mode, province: r.province, price_vnd: null, source_url: r.url })), labels: media.provinces }
}

export function meanFare(rows: FareRow[]) {
  const prices = rows.map(r => Number(r.price_vnd)).filter(n => Number.isFinite(n) && n > 0)
  return { count: prices.length, value: prices.length ? Math.round(prices.reduce((a,b) => a+b, 0) / prices.length) : null }
}

// [latitude, longitude] from the project province_long_lat.csv or [lat, lon, GeoNames ID].
// GeoNames VN extract, CC BY 4.0. Distance between representative points, not road length.
export function directKm(destination: string) {
  const locations: Record<string, number[]> = points
  if (!Object.hasOwn(locations, destination)) return null
  const [lat, lon] = locations['Hồ Chí Minh']
  const [toLat, toLon] = locations[destination]
  const rad = Math.PI / 180
  const a = Math.sin((toLat - lat) * rad / 2) ** 2 +
    Math.cos(lat * rad) * Math.cos(toLat * rad) * Math.sin((toLon - lon) * rad / 2) ** 2
  return Math.round(12742 * Math.asin(Math.sqrt(Math.min(a, 1))))
}
