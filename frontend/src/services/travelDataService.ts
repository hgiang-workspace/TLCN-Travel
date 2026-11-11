import {
  comparePlaces,
  getPlace,
  getPlaceAspects,
  getPlaces,
} from '../api/tripadvisor'
import type {DomainId,Place} from '../types/domain'
import type {PlaceAspect,PlaceOverview} from '../types/tripadvisor'

const aspectLabels:Record<string,string>={ambiance:'Không gian',cleanliness:'Vệ sinh',food:'Ẩm thực',location:'Vị trí',price:'Giá',service:'Dịch vụ',speed:'Tốc độ'}

export class UnsupportedDomainFilterError extends Error {}

function locationOf(place:PlaceOverview):string{
  const values=[place.address_raw,place.geo_name].filter((value):value is string=>Boolean(value))
  return [...new Set(values)].join(' · ')||'Chưa có địa chỉ/khu vực'
}

function mapPlace(place:PlaceOverview,aspects:PlaceAspect[]=[]):Place{
  return {
    id:place.place_id,
    name:place.place_name??'Địa điểm chưa có tên',
    domain:null,
    placeType:place.place_type_raw,
    rating:place.source_rating,
    ratingScale:place.source_rating_scale,
    reviewCount:place.eligible_review_count,
    positiveCount:place.positive_review_count,
    neutralCount:place.neutral_review_count,
    negativeCount:place.negative_review_count,
    positiveShare:place.positive_review_share,
    match:place.positive_review_share===null?'Chưa đủ sentiment':`Tích cực ${(place.positive_review_share*100).toLocaleString('vi-VN',{maximumFractionDigits:1})}%`,
    location:locationOf(place),
    aspects:aspects.flatMap((aspect)=>aspect.positive_review_share===null?[]:[{label:aspectLabels[aspect.aspect_code]??aspect.aspect_code,score:Math.round(aspect.positive_review_share*100)}]),
  }
}

export interface TravelDataService{
  searchPlaces(query:string,domain:DomainId,geoIds?:string[]):Promise<Place[]>
  getPlace(id:string):Promise<Place>
  getInitialPlace():Promise<Place|undefined>
  compare(ids:string[]):Promise<Place[]>
}

class ApiTravelDataService implements TravelDataService{
  async searchPlaces(query:string,domain:DomainId,geoIds:string[]=[]){
    if(domain!=='all')throw new UnsupportedDomainFilterError('Gold chưa có domain chuẩn hóa cho bộ lọc này.')
    const response=await getPlaces({q:query.trim()||undefined,geo_id:geoIds,limit:50,sort_by:'eligible_review_count',direction:'desc'})
    return response.items.map((place)=>mapPlace(place))
  }
  async getPlace(id:string){
    const [place,aspects]=await Promise.all([getPlace(id),getPlaceAspects(id)])
    return mapPlace(place,aspects)
  }
  async getInitialPlace(){
    const response=await getPlaces({limit:1,sort_by:'eligible_review_count',direction:'desc'})
    return response.items[0]?this.getPlace(response.items[0].place_id):undefined
  }
  async compare(ids:string[]){
    const response=await comparePlaces(ids)
    return response.flatMap((item)=>item.known&&item.overview?[mapPlace(item.overview,item.aspects)]:[])
  }
}

export const travelDataService:TravelDataService=new ApiTravelDataService()
