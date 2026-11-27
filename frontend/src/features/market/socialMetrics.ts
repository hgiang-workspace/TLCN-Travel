export interface Province {
  social_province_sk: string
  target_province_raw: string
  collected_video_count: number
  relevant_video_count: number
  uncertain_video_count: number
  irrelevant_video_count: number
  unreviewed_video_count: number
  complete_relevant_video_count: number
  relevant_engagement_sum: number | null
}
export function socialMetrics(row: Province) {
  return {
    ...row,
    relevant_pct: row.collected_video_count > 0 ? row.relevant_video_count / row.collected_video_count * 100 : null,
    uncertain_pct: row.collected_video_count > 0 ? row.uncertain_video_count / row.collected_video_count * 100 : null,
    irrelevant_pct: row.collected_video_count > 0 ? row.irrelevant_video_count / row.collected_video_count * 100 : null,
    unreviewed_pct: row.collected_video_count > 0 ? row.unreviewed_video_count / row.collected_video_count * 100 : null,
    average: row.relevant_engagement_sum !== null && row.complete_relevant_video_count > 0 ? row.relevant_engagement_sum / row.complete_relevant_video_count : null,
  }
}
