import { Navigate, Route, Routes } from 'react-router'
import { AppShell } from './shared/layout/AppShell'
import { MarketPage } from './features/market/MarketPage'
import { SemanticSearchPage } from './features/search/SemanticSearchPage'
import { PlaceDetailPage } from './features/explore/PlaceDetailPage'
import { ExplorerPage } from './features/explore/ExplorerPage'

export default function App() {
  return <Routes>
    <Route element={<AppShell />}>
      <Route index element={<Navigate to="/explore" replace />} />
      <Route path="explore" element={<ExplorerPage />} />
      <Route path="explore/place/:placeId" element={<PlaceDetailPage />} />
      <Route path="market" element={<MarketPage />} />
      <Route path="semantic-search" element={<SemanticSearchPage />} />
      <Route path="*" element={<Navigate to="/market" replace />} />
    </Route>
  </Routes>
}
