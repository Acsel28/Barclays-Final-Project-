import { AuthProvider } from './components/Auth'
import { BrowserRouter, Navigate, Route, Routes } from 'react-router-dom'
import { AppLayout } from './components/layout/AppLayout'
import { DashboardPage } from './pages/Dashboard'
import { AllTradesPage } from './pages/trades/AllTrades'
import { TradeDetailPage } from './pages/trades/TradeDetail'
import { ProcessingStatusPage } from './pages/trades/ProcessingStatus'
import { ConfirmationsPage } from './pages/confirmations/Confirmations'
import { ConfirmationDetailPage } from './pages/confirmations/ConfirmationDetail'
import { AllExceptionsPage } from './pages/exceptions/AllExceptions'
import { ExceptionDetailPage } from './pages/exceptions/ExceptionDetail'
import { ExceptionAnalyticsPage } from './pages/exceptions/ExceptionAnalytics'
import { WorkItemsPage } from './pages/workitems/WorkItems'

import { WorkItemDetailPage } from './pages/workitems/WorkItemDetail'
import { OperationsPage } from './pages/Operations'

function App() {
  return (
    <AuthProvider><BrowserRouter>
      <AppLayout>
        <Routes>
          <Route path="/" element={<Navigate to="/dashboard" replace />} />
          <Route path="/dashboard" element={<DashboardPage />} />
          <Route path="/trades" element={<AllTradesPage />} />
          <Route path="/trades/processing" element={<ProcessingStatusPage />} />
          <Route path="/trades/:tradeId" element={<TradeDetailPage />} />
          <Route path="/confirmations" element={<ConfirmationsPage />} />
          <Route path="/confirmations/:confirmationId" element={<ConfirmationDetailPage />} />
          <Route path="/exceptions" element={<AllExceptionsPage />} />
          <Route path="/exceptions/review" element={<AllExceptionsPage manualReviewMode />} />
          <Route path="/exceptions/analytics" element={<ExceptionAnalyticsPage />} />
          <Route path="/exceptions/:exceptionId" element={<ExceptionDetailPage />} />
          <Route path="/work-items/:workItemId" element={<WorkItemDetailPage />} />
          <Route path="/audit" element={<OperationsPage kind="audit" />} />
          <Route path="/dlq" element={<OperationsPage kind="dlq" />} />
          <Route path="/monitoring" element={<OperationsPage kind="monitoring" />} />
          <Route path="/work-items" element={<WorkItemsPage />} />
          <Route path="*" element={<Navigate to="/dashboard" replace />} />
        </Routes>
      </AppLayout>
    </BrowserRouter></AuthProvider>
  )
}

export default App
