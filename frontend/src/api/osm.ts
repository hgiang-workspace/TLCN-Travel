import { getJson } from './client'

export type Category = 'attraction' | 'accommodation' | 'food_and_drink'
export const categoryLabels: Record<Category, string> = {
  attraction: 'Tham quan', accommodation: 'Lưu trú', food_and_drink: 'Ăn uống',
}
export type Destination = {
  destination_id: number; name: string; destination_type: string
  province_id: string; province_name: string; region_id: string; region_name: string
  boundary_status: string | null
}
export type OsmPlace = {
  osm_type: 'node' | 'way' | 'relation'; osm_id: number
  name: string | null; name_vi: string | null; name_en: string | null
  category: Category; subcategory: string | null
  latitude: number | null; longitude: number | null; address: string | null
}
export type Position = [number, number]
export type Geometry =
  | { type: 'Point'; coordinates: Position }
  | { type: 'LineString'; coordinates: Position[] }
  | { type: 'Polygon'; coordinates: Position[][] }
  | { type: 'MultiPolygon'; coordinates: Position[][][] }
export type Boundary = {
  type: 'Feature'; geometry: Geometry
  properties: { name: string; boundary_source: string; boundary_source_id: string; boundary_version: string }
}
type Summary = {
  total: number; with_coordinates: number; categories: Record<Category, number>
  subcategories: { category: Category; subcategory: string | null; count: number }[]
}
type Detail = OsmPlace & {
  tags: Record<string, string> | null; geometry?: Geometry | null
  osm_updated_at: string | null; collected_at: string
}

export const placeKey = (p: OsmPlace) => `${p.osm_type}/${p.osm_id}`
export const displayName = (p: OsmPlace) =>
  p.name_vi?.trim() || p.name?.trim() || p.name_en?.trim() || 'Chưa có tên'

export const osm = {
  destinations: (signal: AbortSignal) =>
    getJson<{ items: Destination[] }>('/api/osm/destinations', undefined, signal),
  summary: (id: number, signal: AbortSignal) =>
    getJson<Summary>(`/api/osm/destinations/${id}/summary`, undefined, signal),
  boundary: (id: number, signal: AbortSignal) =>
    getJson<Boundary>(`/api/osm/destinations/${id}/boundary`, undefined, signal),
  destinationPlaces: (id: number, filters: Record<string, string>, signal: AbortSignal) =>
    getJson<OsmPlace[]>(`/api/osm/destinations/${id}/places`, new URLSearchParams(filters), signal),
  detail: (p: OsmPlace, signal: AbortSignal) =>
    getJson<Detail>(`/api/osm/places/${placeKey(p)}`, new URLSearchParams({ include_geometry: 'true' }), signal),
}

export function hasCoordinates(p: OsmPlace): p is OsmPlace & { latitude: number; longitude: number } {
  return p.latitude !== null && p.longitude !== null &&
    Math.abs(p.latitude) <= 90 && Math.abs(p.longitude) <= 180
}
