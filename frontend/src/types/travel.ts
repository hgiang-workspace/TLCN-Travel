export type DataMode = 'mock' | 'production'
export type PlaceCategory = 'attraction' | 'food' | 'stay'
export type TravelSentiment = 'positive' | 'neutral' | 'negative' | 'unknown'
export type TripPace = 'relaxed' | 'balanced' | 'discovery'
export type TripStatus = 'draft' | 'planned' | 'completed'
export type Coordinates = { latitude: number; longitude: number }
export type TravelReview = {
  id: string; placeId: string; author: string; text: string
  rating: number | null; sentiment: TravelSentiment; date: string | null
}
export type TravelPlace = {
  id: string; mode: DataMode; name: string; provinceId: string | null
  provinceName: string | null; category: PlaceCategory | null; address: string | null
  description: string; images: string[]; rating: number | null
  reviewCount: number | null; tags: string[]; sourceUrl?: string
  source: 'mock' | 'tripadvisor' | 'foody' | 'legacy'; reviews?: TravelReview[]
  coordinates?: Coordinates | null; indoor?: boolean; durationMinutes?: number
}
export type TravelProvince = {
  id: string; name: string; mapName: string; cover: string; description: string
}
export type TravelEvent = {
  id: string; provinceId: string; placeId: string; title: string
  date: string; description: string
  startTime?: string; durationMinutes?: number
}
export type TravelWeather = {
  id: string; provinceId: string; date: string; low: number; high: number
  condition: 'sunny' | 'cloudy' | 'rainy'
}
export type TripStop = { id: string; place: TravelPlace; note: string; startTime?: string; durationMinutes?: number; event?: TravelEvent }
export type TripDay = { id: string; stops: TripStop[] }
export type TravelTrip = {
  id: string; mode: DataMode; name: string; startDate: string | null
  days: TripDay[]; createdAt: string
  endDate?: string | null; provinceId?: string | null; provinceName?: string | null
  pace?: TripPace; status?: TripStatus; unassigned?: UnassignedStop[]
  plannerWarnings?: string[]
}
export type UnassignedStop = { id: string; place: TravelPlace; event?: TravelEvent; reason: string; note?: string }
export const paceLabels: Record<TripPace, string> = { relaxed: 'Thư giãn', balanced: 'Cân bằng', discovery: 'Khám phá' }
export const statusLabels: Record<TripStatus, string> = { draft: 'Bản nháp', planned: 'Đã lên kế hoạch', completed: 'Đã hoàn thành' }
export const categoryLabels: Record<PlaceCategory, string> = {
  attraction: 'Tham quan', food: 'Ăn uống', stay: 'Lưu trú',
}
