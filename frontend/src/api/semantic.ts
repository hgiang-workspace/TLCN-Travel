import { getJson } from './client'
import type { SemanticQuery, SemanticResponse, SemanticStatus } from '../types/semantic'

export function getSemanticStatus(signal?: AbortSignal): Promise<SemanticStatus> {
  return getJson('/api/v1/search/status', undefined, signal)
}

export function semanticSearch(query: SemanticQuery, signal?: AbortSignal): Promise<SemanticResponse> {
  return getJson('/api/v1/search/semantic', new URLSearchParams({
    q: query.q, mode: query.mode, top_k: String(query.top_k),
  }), signal)
}
