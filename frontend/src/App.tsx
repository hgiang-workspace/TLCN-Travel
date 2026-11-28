import { Navigate, Route, Routes } from 'react-router'
import { AppShell } from './shared/layout/AppShell'
import { MarketPage } from './features/market/MarketPage'
import { SemanticSearchPage } from './features/search/SemanticSearchPage'

export default function App() {
  return <Routes>
    <Route element={<AppShell />}>
      <Route index element={<Navigate to="/market" replace />} />
      <Route path="market" element={<MarketPage />} />
      <Route path="semantic-search" element={<SemanticSearchPage />} />
      <Route path="*" element={<Navigate to="/market" replace />} />
    </Route>
  </Routes>
}
