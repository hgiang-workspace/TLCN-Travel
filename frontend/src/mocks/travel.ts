import type { PlaceCategory, TravelEvent, TravelPlace, TravelProvince, TravelReview, TravelTrip, TravelWeather } from '../types/travel'

const fallback = '/travel-fallback.svg'
const lake = '/figma/explore/2a2c05ce358edd1d.png'
const mountain = '/figma/explore/3b998fcca1f47d0d.png'
// Illustrative coordinates for planner fixtures; not verified navigation data.
const plannerCoordinates: Record<string, [number, number][]> = {
  'da-nang': [[16.055,108.247],[16.12,108.28],[15.999,108.264],[16.061,108.227],[16.06,108.223],[16.058,108.22],[16.069,108.249],[16.067,108.224],[16.053,108.246],[16.08,108.25]],
  'lam-dong': [[11.94,108.445],[12.046,108.438],[11.899,108.432],[11.93,108.429],[11.865,108.567],[11.948,108.439],[11.941,108.449],[11.947,108.5],[11.966,108.447],[11.902,108.435]],
  'an-giang': [[10.584,105.062],[10.505,105.0],[10.683,105.08],[10.92,105.13],[10.708,105.126],[10.705,105.119],[10.38,105.44],[10.711,105.122],[10.71,105.119],[10.595,105.065]],
}
export const mockProvinces: TravelProvince[] = [
  { id: 'mock:province:da-nang', name: 'Đà Nẵng', mapName: 'Đà Nẵng', cover: '/travel-danang.svg', description: 'Một nhịp nghỉ bên biển, một vòng khám phá bên sông.' },
  { id: 'mock:province:lam-dong', name: 'Lâm Đồng', mapName: 'Lâm Đồng', cover: lake, description: 'Thong thả giữa đồi thông và những buổi sáng cao nguyên.' },
  { id: 'mock:province:an-giang', name: 'An Giang', mapName: 'An Giang', cover: '/travel-angiang.svg', description: 'Chạm vào miền sông nước, núi xanh và văn hóa bản địa.' },
]
type Seed = [slug: string, name: string, category: PlaceCategory, address: string, tags: string[], image?: string]
const seeds: Record<string, Seed[]> = {
  'da-nang': [
    ['my-khe', 'Biển Mỹ Khê', 'attraction', 'Đường Võ Nguyên Giáp, Đà Nẵng', ['Biển', 'Ngoài trời']],
    ['son-tra', 'Bán đảo Sơn Trà', 'attraction', 'Sơn Trà, Đà Nẵng', ['Thiên nhiên', 'Ngắm cảnh']],
    ['ngu-hanh-son', 'Ngũ Hành Sơn', 'attraction', 'Ngũ Hành Sơn, Đà Nẵng', ['Văn hóa', 'Khám phá']],
    ['cau-rong', 'Cầu Rồng', 'attraction', 'Sông Hàn, Đà Nẵng', ['Đi dạo', 'Buổi tối']],
    ['bao-tang-cham', 'Bảo tàng Điêu khắc Chăm', 'attraction', 'Đường 2 Tháng 9, Đà Nẵng', ['Văn hóa', 'Trong nhà']],
    ['mi-quang', 'Mì Quảng Bên Hiên', 'food', 'Khu vực Hải Châu, Đà Nẵng', ['Món địa phương', 'Bữa trưa']],
    ['hai-san', 'Bếp Biển Nhỏ', 'food', 'Khu vực Sơn Trà, Đà Nẵng', ['Hải sản', 'Bữa tối']],
    ['cafe-song-han', 'Cà phê Bên Sông', 'food', 'Khu vực sông Hàn, Đà Nẵng', ['Cà phê', 'Thư giãn']],
    ['stay-bien', 'Nhà nghỉ Gió Biển', 'stay', 'Khu vực Mỹ Khê, Đà Nẵng', ['Gần biển', 'Nhẹ nhàng']],
    ['stay-vuon', 'Homestay Vườn Nhỏ', 'stay', 'Khu vực Sơn Trà, Đà Nẵng', ['Không gian xanh', 'Yên tĩnh']],
  ],
  'lam-dong': [
    ['xuan-huong', 'Hồ Xuân Hương', 'attraction', 'Trung tâm Đà Lạt, Lâm Đồng', ['Đi dạo', 'Yên tĩnh'], lake],
    ['lang-biang', 'Khu Du Lịch Lang Biang', 'attraction', 'Lạc Dương, Lâm Đồng', ['Thiên nhiên', 'Ngắm cảnh'], mountain],
    ['tuyen-lam', 'Hồ Tuyền Lâm', 'attraction', 'Khu vực Tuyền Lâm, Lâm Đồng', ['Hồ', 'Không gian xanh']],
    ['dinh-bao-dai', 'Dinh Bảo Đại', 'attraction', 'Đường Triệu Việt Vương, Đà Lạt', ['Lịch sử', 'Kiến trúc']],
    ['cau-dat', 'Đồi chè Cầu Đất', 'attraction', 'Cầu Đất, Lâm Đồng', ['Cao nguyên', 'Buổi sáng']],
    ['banh-can', 'Bánh Căn Góc Phố', 'food', 'Khu vực trung tâm Đà Lạt', ['Món địa phương', 'Bữa sáng']],
    ['bep-cao-nguyen', 'Bếp Cao Nguyên', 'food', 'Khu vực Đà Lạt, Lâm Đồng', ['Bữa tối', 'Ấm cúng']],
    ['cafe-thong', 'Cà phê Dưới Tán Thông', 'food', 'Khu vực Trại Mát, Lâm Đồng', ['Cà phê', 'Yên tĩnh']],
    ['nha-thong', 'Nhà Bên Đồi Thông', 'stay', 'Khu vực Đà Lạt, Lâm Đồng', ['Nghỉ dưỡng', 'Không gian xanh']],
    ['stay-ho', 'Homestay Bên Hồ', 'stay', 'Khu vực Tuyền Lâm, Lâm Đồng', ['Gần thiên nhiên', 'Yên tĩnh']],
  ],
  'an-giang': [
    ['tra-su', 'Rừng tràm Trà Sư', 'attraction', 'Tịnh Biên, An Giang', ['Sông nước', 'Thiên nhiên']],
    ['nui-cam', 'Núi Cấm', 'attraction', 'Khu vực Núi Cấm, An Giang', ['Núi', 'Ngắm cảnh']],
    ['nui-sam', 'Núi Sam', 'attraction', 'Châu Đốc, An Giang', ['Văn hóa', 'Đi dạo']],
    ['bung-binh-thien', 'Búng Bình Thiên', 'attraction', 'An Phú, An Giang', ['Hồ', 'Thư giãn']],
    ['lang-cham', 'Làng Chăm Châu Giang', 'attraction', 'Phú Tân, An Giang', ['Văn hóa', 'Làng nghề']],
    ['bun-ca', 'Bún Cá Góc Chợ', 'food', 'Khu vực Châu Đốc, An Giang', ['Món địa phương', 'Bữa sáng']],
    ['bep-mien-tay', 'Bếp Nhà Miền Tây', 'food', 'Khu vực Long Xuyên, An Giang', ['Bữa trưa', 'Gia đình']],
    ['cafe-song', 'Cà phê Ven Sông', 'food', 'Khu vực Châu Đốc, An Giang', ['Cà phê', 'Sông nước']],
    ['nha-ben-song', 'Nhà Bên Dòng Sông', 'stay', 'Khu vực Châu Đốc, An Giang', ['Gần sông', 'Yên tĩnh']],
    ['stay-vuon', 'Homestay Vườn Miền Tây', 'stay', 'Khu vực Tịnh Biên, An Giang', ['Vườn', 'Gần thiên nhiên']],
  ],
}
export const mockPlaces: TravelPlace[] = mockProvinces.flatMap(province => {
  const slug = province.id.split(':').at(-1)!
  return seeds[slug].map(([id, name, category, address, tags, image], index) => ({
    id: `mock:place:${slug}:${id}`, mode: 'mock', name, provinceId: province.id,
    provinceName: province.name, category, address, tags, images: [image ?? fallback],
    description: category === 'food' ? 'Dừng chân thưởng thức hương vị địa phương trong một không gian thân thuộc.'
      : category === 'stay' ? 'Một điểm nghỉ nhẹ nhàng cho những ngày khám phá.' : 'Dành một khoảng thời gian để đi chậm, ngắm cảnh và tận hưởng nơi này.',
    rating: 4.2, reviewCount: 5, source: 'mock',
    coordinates: { latitude: plannerCoordinates[slug][index][0], longitude: plannerCoordinates[slug][index][1] },
    indoor: category !== 'attraction' || ['bao-tang-cham', 'dinh-bao-dai'].includes(id),
    durationMinutes: category === 'food' ? 60 : category === 'stay' ? 60 : 90,
  }))
})
const reviewSeeds = [
  ['Minh Anh', 'Không gian dễ chịu, mình muốn dành thêm thời gian ở đây.', 'positive', 5],
  ['Hoài Nam', 'Một điểm dừng thú vị trong chuyến đi cùng bạn bè.', 'positive', 5],
  ['Thu Hà', 'Trải nghiệm khá nhẹ nhàng, phù hợp để ghé một lần.', 'neutral', 4],
  ['Quốc Bảo', 'Mình thích không khí và cảm giác thong thả ở đây.', 'positive', 4],
  ['Lan Chi', 'Hơi đông vào lúc mình ghé, cần chờ lâu hơn dự kiến.', 'negative', 3],
] as const
export const mockReviews: TravelReview[] = mockPlaces.flatMap(place => reviewSeeds.map(([author, text, sentiment, rating], index) => ({
  id: `${place.id}:review:${index + 1}`, placeId: place.id, author, text, sentiment, rating, date: `2026-12-${String(index + 1).padStart(2, '0')}`,
})))
export const mockEvents: TravelEvent[] = mockProvinces.flatMap(province => [0, 1].map(index => ({
  id: `${province.id}:event:${index + 1}`, provinceId: province.id,
  placeId: mockPlaces.filter(place => place.provinceId === province.id)[index === 0 ? 3 : 0].id,
  title: index === 0 ? `Đêm nhạc ${province.name}` : `Ngày hội khám phá ${province.name}`,
  date: index === 0 ? '2026-12-18' : '2026-12-20', description: 'Một hoạt động gợi ý để bạn thử sắp xếp vào chuyến đi.',
  startTime: index === 0 ? '18:00' : '09:00', durationMinutes: index === 0 ? 90 : 120,
})))
export const mockWeather: TravelWeather[] = mockProvinces.flatMap((province, provinceIndex) => Array.from({ length: 7 }, (_, day) => ({
  id: `${province.id}:weather:2026-12-${14 + day}`, provinceId: province.id, date: `2026-12-${14 + day}`,
  low: [22, 14, 24][provinceIndex] + day % 2, high: [28, 22, 31][provinceIndex] + day % 3,
  condition: (['sunny', 'cloudy', 'sunny', 'rainy', 'cloudy', 'sunny', 'sunny'] as const)[day],
})))
export const mockTrips: TravelTrip[] = mockProvinces.map(province => {
  const id = `${province.id}:trip:3-days`
  const places = mockPlaces.filter(place => place.provinceId === province.id)
  return { id, mode: 'mock', name: `Ba ngày ở ${province.name}`, startDate: '2026-12-18', createdAt: '2026-12-01T00:00:00Z',
    endDate: '2026-12-20', provinceId: province.id, provinceName: province.name, pace: 'balanced', status: 'planned',
    days: Array.from({ length: 3 }, (_, day) => ({ id: `${id}:day:${day + 1}`,
      stops: places.slice(day * 3, day * 3 + 3).map((place, stop) => ({ id: `${id}:stop:${place.id}`, place, note: '', startTime: ['08:00','11:30','15:00'][stop], durationMinutes: place.durationMinutes ?? 90 })),
    })),
  }
})
