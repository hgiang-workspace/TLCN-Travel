export type SearchMode = 'reviews' | 'aspects' | 'both'

export interface SemanticQuery { q: string; mode: SearchMode; top_k: number }
export interface SemanticHit {
  image_urls?: string[]
  image_url?: string | null
  place_name?: string | null
  source_url?: string | null
  review_text?: string | null
  point_id: string
  score: number
  review_id: string
  place_id: string
  review_sentiment_id: string
  aspect_sentiment_id: string | null
  aspect_code: string | null
  source_id: string
  source_record_sk: string
  sentiment: string
  confidence: number
  chunk_text: string
  chunk_text_hash: string
  chunk_index: number
  chunk_count: number
  text_basis: 'review'
}
export interface SemanticStatus {
  ready: boolean
  reason: string | null
  model_compatible: boolean
  active_generation: string | null
  model_id: string | null
  model_fingerprint: string | null
  verified_point_counts: Record<string, number> | null
}
export interface SemanticResponse {
  active_generation: string
  silver_build_id: string
  silver_snapshots: Record<string, number>
  model_id: string
  model_revision: string
  model_fingerprint: string
  config_fingerprint: string
  declared_revision_verified: false
  text_basis: 'review'
  mode: SearchMode
  top_k: number
  reviews: SemanticHit[]
  aspects: SemanticHit[]
  latency_ms: Record<string, number>
}
