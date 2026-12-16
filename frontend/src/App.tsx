import { Navigate, Route, Routes, useSearchParams } from 'react-router'
import { AppShell } from './shared/layout/AppShell'
import { MarketPage } from './features/market/MarketPage'
import { SemanticSearchPage } from './features/search/SemanticSearchPage'
import { ExplorerPage } from './features/explore/ExplorerPage'
import { MockExplorePage } from './features/travel/MockExplorePage'
import { SavedPlacesPage } from './features/travel/SavedPlacesPage'
import { TripsPage, TripDetailPage } from './features/travel/TripsPage'
import { isMockMode } from './services/travelService'

function ExploreRoute() {
  const [params] = useSearchParams()
  if (params.get('saved') === '1') return <Navigate to="/saved" replace />
  return isMockMode() && params.get('places') === '1' ? <MockExplorePage /> : <ExplorerPage />
}

export default function App() {
  return <Routes>
    <Route element={<AppShell />}>
      <Route index element={<Navigate to="/explore" replace />} />
      <Route path="explore" element={<ExploreRoute />} />
      <Route path="saved" element={<SavedPlacesPage />} />
      <Route path="trips" element={<TripsPage />} />
      <Route path="trips/:id" element={<TripDetailPage />} />
      <Route path="market" element={<MarketPage />} />
      <Route path="semantic-search" element={<SemanticSearchPage />} />
      <Route path="*" element={<Navigate to="/market" replace />} />
    </Route>
  </Routes>
}
