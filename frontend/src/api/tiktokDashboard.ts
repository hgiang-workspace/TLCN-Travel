import { getJson } from './client'
import type { CollectedVideo } from '../features/market/collectedTikTok'

export type KeywordBubble = {
  keyword: string; valid_video_count: number; total_video_count: number
  like_count: number; comment_count_reported: number; share_count: number; total_interactions: number
  median_likes: number; median_shares: number; median_comments: number
}
export type TikTokSummary = {
  video_count: number; like_count: number | null
  comment_count_reported: number | null; share_count: number | null
  like_count_known_videos: number; comment_count_reported_known_videos: number
  share_count_known_videos: number
}
export type TikTokDashboardResult = {
  summary: TikTokSummary; groups: KeywordBubble[]; provinces: string[]; keywords: string[]
  details: Pick<CollectedVideo, 'source_video_id' | 'description' | 'source_url' | 'like_count' | 'comment_count_reported' | 'share_count'>[]
  detail_total: number; offset: number; limit: number
  province: string; keyword: string
}
export type DashboardTerm = {
  term: string; topic_codes: string[]; comment_count: number; video_count: number
  comment_share: number | null
  evidence_sample: { comment_sk: string; comment_text: string; content_url: string | null }[]
}
export type TikTokTermsResult = {
  items: DashboardTerm[]; total_comment_count: number | null; province: string; keyword: string
}
export const getTikTokDashboard = (params: URLSearchParams, signal?: AbortSignal) =>
  getJson<TikTokDashboardResult>('/api/v1/social/dashboard', params, signal)
export const getTikTokDashboardTerms = (params: URLSearchParams, signal?: AbortSignal) =>
  getJson<TikTokTermsResult>('/api/v1/social/dashboard/terms', params, signal)

export function compactCount(value: number | null) {
  if (value === null) return '—'
  const unit = value >= 1e9 ? [1e9, 'B'] as const : value >= 1e6 ? [1e6, 'M'] as const
    : value >= 1e3 ? [1e3, 'K'] as const : [1, ''] as const
  return (value / unit[0]).toLocaleString('vi-VN', { maximumFractionDigits: 1 }) + unit[1]
}
export function middle(values: number[]) {
  const sorted = [...values].sort((a, b) => a - b)
  const i = Math.floor(sorted.length / 2)
  return sorted.length % 2 ? sorted[i] : (sorted[i - 1] + sorted[i]) / 2
}
