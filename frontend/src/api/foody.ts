import { getJson } from './client'

export interface FoodyPlace {
  observation_sk: string
  province_id: string
  province_name: string
  name: string | null
  address: string | null
  source_url: string | null
  review_count: number | null
  rating_source: number | null
  rating_valid: boolean
  price_min_source: number | null
  price_max_source: number | null
  price_valid: boolean
}

export interface FoodyMapResponse {
  source: 'foody'
  places: FoodyPlace[]
  items: { province_id: string; province_name: string }[]
  gold_build_id: string
  gold_snapshot_id: string
  boundary_sha256: string
}

export function getFoodyMap(signal?: AbortSignal): Promise<FoodyMapResponse> {
  return getJson('/api/v1/foody/map', undefined, signal)
}
