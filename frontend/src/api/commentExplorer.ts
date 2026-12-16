import { getJson } from './client'

export type ExplorerMetric = 'comments' | 'share' | 'videos'
export type CommentGroup = {
  group_id: string; scope_type: 'province' | 'keyword'; target_province_raw: string
  keyword_id: string | null; keyword_raw: string | null
  total_comment_count: number; total_video_count: number; eligible_term_count: number
}
export type TermSide = {
  term_sk: string; term: string; comment_count: number; video_count: number
  comment_share: number
  evidence_sample: { comment_sk: string; comment_text: string; content_url: string | null }[]
}
export type ExplorerTerm = {
  term: string; topic_codes: string[]; sides: TermSide[]; values: number[]
  rank_value: number; delta_percentage_points: number | null
}
export type ExplorerResult = {
  items: ExplorerTerm[]; groups: CommentGroup[]; matching_term_count: number
  scope_term_count: number; scale_max: number; gold_build_id: string
  metric: ExplorerMetric; topic: string; limit: number; min_comments: number
  topics: { code: string; label: string; term_count: number }[]
}
export type VideoDistribution = {
  items: { video_sk: string; content_url: string | null; comment_count: number; comment_share: number }[]
  term: string; group_id: string; total_comment_count: number; total_video_count: number
  top_video_share: number; top_five_share: number
  remaining_comment_count: number; remaining_video_count: number
}
export const metricLabels: Record<ExplorerMetric, string> = {
  share: 'Tỷ lệ bình luận', comments: 'Số bình luận', videos: 'Số video',
}
export function metricValue(value: number, metric: ExplorerMetric) {
  return metric === 'share'
    ? `${(value * 100).toLocaleString('vi-VN', { maximumFractionDigits: 1 })}%`
    : value.toLocaleString('vi-VN')
}
export function explorerParams(a: string, b: string | undefined, metric: ExplorerMetric,
  topic: string, limit: number, minimum: number, q: string) {
  const params = new URLSearchParams({ group_a: a, metric, topic, limit: String(limit), min_comments: String(minimum), q })
  if (b) params.set('group_b', b)
  return params
}
export const getCommentGroups = (signal?: AbortSignal) =>
  getJson<{ items: CommentGroup[] }>('/api/v1/social/comment-term-groups', undefined, signal)
export const getCommentExplorer = (params: URLSearchParams, signal?: AbortSignal) =>
  getJson<ExplorerResult>('/api/v1/social/comment-explorer', params, signal)
export const getTermVideos = (group: string, term: string, signal?: AbortSignal) =>
  getJson<VideoDistribution>('/api/v1/social/comment-explorer/videos',
    new URLSearchParams({ group_id: group, term_sk: term, limit: '10' }), signal)
