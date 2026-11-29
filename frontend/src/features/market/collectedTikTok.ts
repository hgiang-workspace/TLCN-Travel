import { useQuery } from '@tanstack/react-query'
import { getJson } from '../../api/client'

export type CollectedVideo = {
  source_video_id: string
  description: string | null
  source_url: string | null
  observed_at_raw: string | null
  observed_at_utc: string | null
  like_count: number | null
  comment_count_reported: number | null
  share_count: number | null
}

export function videoUrl(value: string | null) {
  try {
    const url = new URL(value ?? '')
    return url.protocol === 'https:' && (url.hostname === 'tiktok.com' || url.hostname.endsWith('.tiktok.com')) ? url.href : null
  } catch { return null }
}

export function useCollectedTikTok(keyword: string) {
  const keywords = useQuery({
    queryKey: ['collected-tiktok-keywords', 'all'],
    queryFn: ({ signal }) => getJson<{ items: { keyword: string; video_count: number }[] }>(
      '/api/v1/social/keywords', new URLSearchParams({ relevance: 'all' }), signal),
  })
  const selected = keywords.data?.items.find(item => item.keyword === keyword)?.keyword ?? keywords.data?.items[0]?.keyword ?? ''
  const videos = useQuery({
    queryKey: ['collected-tiktok-videos', selected, 'all'], enabled: Boolean(selected),
    queryFn: ({ signal }) => getJson<{
      items: CollectedVideo[]; summary: { total_videos: number }
    }>('/api/v1/social/videos', new URLSearchParams({ keyword: selected, relevance: 'all', limit: '100' }), signal),
  })
  return { keywords, videos, selected }
}
