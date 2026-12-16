import type { StyleSpecification, ExpressionSpecification } from 'maplibre-gl'

const name: ExpressionSpecification = ['coalesce', ['get', 'name:vi'], ['get', 'name:latin'], ['get', 'name'], ['get', 'ref'], '']
const label = { 'text-field': name, 'text-font': ['noto'], 'text-size': 12 }
const text = { 'text-color': '#344c51', 'text-halo-color': '#ffffff', 'text-halo-width': 1.5 }
const major: ExpressionSpecification = ['in', ['get', 'class'], ['literal', ['motorway','trunk','primary','secondary']]]
const width: ExpressionSpecification = ['interpolate', ['linear'], ['zoom'], 6, 0.6, 12, ['case', major, 3, 1], 17, ['case', major, 13, 6]]

export function streetStyle(origin: string): StyleSpecification {
  return {
    version: 8,
    glyphs: origin + '/maps/{fontstack}/{range}.pbf',
    sources: {
      vn: { type: 'vector', url: 'pmtiles://' + origin + '/maps/vietnam.pmtiles' },
      sea: { type: 'geojson', data: origin + '/maps/ocean.json' },
    },
    layers: [
      { id: 'land', type: 'background', paint: { 'background-color': '#f5f3e9' } },
      { id: 'ocean', type: 'fill', source: 'sea', paint: { 'fill-color': '#a4d8e8' } },
      { id: 'landuse', type: 'fill', source: 'vn', 'source-layer': 'landuse', paint: {
        'fill-color': ['match', ['get','class'], ['residential','commercial','industrial'], '#ebe8e3', ['farmland','orchard'], '#e7edcd', '#eaece0'] } },
      ...['landcover', 'park'].map(id => ({ id, type: 'fill' as const, source: 'vn', 'source-layer': id,
        paint: { 'fill-color': id === 'park' ? '#addeb0' : '#cce6bf' } })),
      { id: 'water', type: 'fill', source: 'vn', 'source-layer': 'water', paint: { 'fill-color': '#a4d8e8' } },
      { id: 'streams', type: 'line', source: 'vn', 'source-layer': 'waterway', paint: { 'line-color': '#85c7de', 'line-width': 1.6 } },
      { id: 'buildings', type: 'fill', source: 'vn', 'source-layer': 'building', minzoom: 14, paint: { 'fill-color': '#dbd6ce', 'fill-outline-color': '#d1cbc3' } },
      { id: 'roads', type: 'line', source: 'vn', 'source-layer': 'transportation',
        layout: { 'line-join': 'round', 'line-cap': 'round' },
        paint: { 'line-width': width, 'line-color': ['case', major, '#f6bd68', '#ffffff'] } },
      { id: 'streets', type: 'symbol', source: 'vn', 'source-layer': 'transportation_name', minzoom: 12,
        layout: { ...label, 'symbol-placement': 'line', 'text-size': 11 }, paint: text },
      { id: 'sights', type: 'symbol', source: 'vn', 'source-layer': 'poi', minzoom: 13,
        filter: ['all', ['!=', name, ''], ['any',
          ['in', ['get','class'], ['literal',['attraction','museum','viewpoint','park','monument','zoo','theatre','art_gallery','tourism']]],
          ['all', ['>=',['zoom'],16], ['in', ['get','class'], ['literal',['lodging','restaurant','cafe','hotel']]]]]],
        layout: { ...label, 'text-field': ['step',['zoom'],'•',16,['concat','• ',name]], 'text-size': ['step',['zoom'],26,16,12], 'text-padding': 6 },
        paint: { ...text, 'text-color': '#007461' } },
      { id: 'towns', type: 'symbol', source: 'vn', 'source-layer': 'place',
        layout: { ...label, 'text-size': 14 }, paint: text },
    ],
  }
}
