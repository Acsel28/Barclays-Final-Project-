import { SubmitTrade } from '../../components/shared/SubmitTrade';
import React, { useEffect, useState, useCallback, useRef } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { tradeApi, IS_MOCK_MODE } from '../../services/api';
import type { Trade, TradeFilters, PagedResult } from '../../types';
import { LoadingState, EmptyState, ErrorState } from '../../components/shared/States';
import { Pagination } from '../../components/shared/Pagination';
import {
  formatDate, formatCurrency, formatRelativeTime,
  processingStatusBadgeClass, processingStatusLabel,
  confirmationStatusBadgeClass, confirmationStatusLabel,
  productTypeLabel,
} from '../../utils/format';

const PROCESSING_STATUSES = IS_MOCK_MODE ? [
  'RECEIVED', 'SCHEMA_VALIDATED', 'ENRICHED', 'STP_PASSED',
  'STP_FAILED', 'CONFIRMED', 'EXCEPTION_CREATED', 'MANUAL_REVIEW', 'REPLAYED', 'PROCESSING_ERROR',
] : ['RECEIVED','ENRICHED','STP_PASSED','CONFIRMED','EXCEPTION_CREATED'];
const CONFIRMATION_STATUSES = [
  'PENDING', 'GENERATED', 'FAILED', 'SENT', 'ACKNOWLEDGED', 'DISPUTED',
];
const PRODUCT_TYPES = [
  'EQUITY_OPTION', 'EQUITY_SWAP', 'INTEREST_RATE_SWAP',
  'CREDIT_DEFAULT_SWAP', 'TOTAL_RETURN_SWAP', 'FX_OPTION', 'COMMODITY_SWAP',
];

export const AllTradesPage: React.FC = () => {
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();

  const [data, setData] = useState<PagedResult<Trade> | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [page, setPage] = useState(0);

  const [filters, setFilters] = useState<TradeFilters>({
    search: searchParams.get('search') ?? '',
    productType: searchParams.get('productType') ?? '',
    processingStatus: searchParams.get('processingStatus') ?? '',
    confirmationStatus: searchParams.get('confirmationStatus') ?? '',
  });

  const requestVersion = useRef(0);
  const fetchTrades = useCallback(async () => {
    const requestId = ++requestVersion.current;
    setLoading(true);
    setError(null);
    try {
      const result = await tradeApi.getTrades(filters, page, 10);
      if (requestId !== requestVersion.current) return;
      setData(result);
    } catch (err) {
      if (requestId !== requestVersion.current) return;
      setError(err instanceof Error ? err.message : 'Failed to load trades.');
    } finally {
      if (requestId === requestVersion.current) setLoading(false);
    }
  }, [filters, page]);

  useEffect(() => {
    void Promise.resolve().then(fetchTrades);
    return () => { requestVersion.current += 1; };
  }, [fetchTrades]);

  const handleFilterChange = (key: keyof TradeFilters, value: string) => {
    setFilters(f => ({ ...f, [key]: value }));
    setPage(0);
    const params: Record<string, string> = {};
    if (key !== 'search' && filters.search) params.search = filters.search;
    if (key !== 'productType' && filters.productType) params.productType = filters.productType ?? '';
    if (key !== 'processingStatus' && filters.processingStatus) params.processingStatus = filters.processingStatus ?? '';
    if (key !== 'confirmationStatus' && filters.confirmationStatus) params.confirmationStatus = filters.confirmationStatus ?? '';
    if (value) params[key] = value;
    setSearchParams(params);
  };

  const clearFilters = () => {
    setFilters({ search: '', productType: '', processingStatus: '', confirmationStatus: '' });
    setPage(0);
    setSearchParams({});
  };

  const hasActiveFilters = !!(filters.search || filters.productType || filters.processingStatus || filters.confirmationStatus);

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">All Trades</h1>
        <p className="page-description">View and monitor synthetic trades received and processed by the platform.</p>
      </div>

      {/* Filters */}
      <SubmitTrade onSubmitted={() => { void fetchTrades(); }} />
      <div className="filter-bar">
        <div className="search-input-wrapper" style={{ flex: '1 1 220px', minWidth: 180 }}>
          <svg className="search-icon" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
            <circle cx="11" cy="11" r="8" /><path d="m21 21-4.35-4.35" />
          </svg>
          <input
            id="trades-search"
            className="form-control"
            placeholder="Search by Trade ID or Source ID…"
            value={filters.search ?? ''}
            onChange={e => handleFilterChange('search', e.target.value)}
          />
        </div>
        <select
          id="trades-product-filter"
          className="form-control"
          style={{ width: 180 }}
          value={filters.productType ?? ''}
          onChange={e => handleFilterChange('productType', e.target.value)}
        >
          <option value="">All Products</option>
          {PRODUCT_TYPES.map(p => <option key={p} value={p}>{productTypeLabel(p as never)}</option>)}
        </select>
        <select
          id="trades-processing-filter"
          className="form-control"
          style={{ width: 180 }}
          value={filters.processingStatus ?? ''}
          onChange={e => handleFilterChange('processingStatus', e.target.value)}
        >
          <option value="">All Processing Status</option>
          {PROCESSING_STATUSES.map(s => <option key={s} value={s}>{processingStatusLabel(s as never)}</option>)}
        </select>
        <select
          id="trades-confirmation-filter"
          className="form-control"
          style={{ width: 180 }}
          value={filters.confirmationStatus ?? ''}
          onChange={e => handleFilterChange('confirmationStatus', e.target.value)}
        >
          <option value="">All Confirmation Status</option>
          {CONFIRMATION_STATUSES.map(s => <option key={s} value={s}>{confirmationStatusLabel(s as never)}</option>)}
        </select>
        {hasActiveFilters && (
          <button id="trades-clear-filters" className="btn btn-ghost btn-sm" onClick={clearFilters}>
            Clear filters
          </button>
        )}
      </div>

      {/* Table */}
      <div className="card">
        {loading ? (
          <LoadingState />
        ) : error ? (
          <ErrorState message={error} onRetry={fetchTrades} />
        ) : !data || data.content.length === 0 ? (
          <EmptyState
            title="No trades found"
            description="Try adjusting your search or filter criteria."
            icon={<svg width="40" height="40" fill="none" stroke="currentColor" strokeWidth="1.2" viewBox="0 0 24 24"><path d="M9 5H7a2 2 0 00-2 2v12a2 2 0 002 2h10a2 2 0 002-2V7a2 2 0 00-2-2h-2M9 5a2 2 0 002 2h2a2 2 0 002-2M9 5a2 2 0 012-2h2a2 2 0 012 2" strokeLinecap="round" strokeLinejoin="round"/></svg>}
            action={<button className="btn btn-secondary" onClick={clearFilters}>Clear filters</button>}
          />
        ) : (
          <>
            <div style={{ padding: '8px 20px', borderBottom: '1px solid var(--color-border-light)', background: 'var(--color-bg)', fontSize: 12, color: 'var(--color-text-secondary)' }}>
              {data.totalElements.toLocaleString()} trade{data.totalElements !== 1 ? 's' : ''} found
            </div>
            <div className="table-container" style={{ borderRadius: 0, border: 'none' }}>
              <table>
                <thead>
                  <tr>
                    <th>Trade ID</th>
                    <th>Source Trade ID</th>
                    <th>Product Type</th>
                    <th>Counterparty</th>
                    <th>Trade Date</th>
                    <th className="numeric">Notional</th>
                    <th>CCY</th>
                    <th>Processing Status</th>
                    <th>Confirmation</th>
                    <th>Last Updated</th>
                    <th></th>
                  </tr>
                </thead>
                <tbody>
                  {data.content.map(trade => {
                    const cpty = trade.parties.find(p => p.partyRole === 'COUNTERPARTY');
                    return (
                      <tr
                        key={trade.tradeId}
                        className="clickable"
                        onClick={() => navigate(`/trades/${trade.tradeId}`)}
                      >
                        <td><span className="text-mono text-primary-color">{trade.tradeId}</span></td>
                        <td><span className="text-mono">{trade.sourceTradeId}</span></td>
                        <td style={{ fontSize: 12 }}>{productTypeLabel(trade.productType)}</td>
                        <td className="text-truncate" style={{ maxWidth: 130 }}>{cpty?.partyName ?? '—'}</td>
                        <td>{formatDate(trade.tradeDate)}</td>
                        <td className="numeric">
                          {formatCurrency(trade.economicTerms.notionalAmount)}
                        </td>
                        <td>{trade.economicTerms.notionalCurrency ?? '—'}</td>
                        <td>
                          <span className={`badge ${processingStatusBadgeClass(trade.processingStatus)}`}>
                            {processingStatusLabel(trade.processingStatus)}
                          </span>
                        </td>
                        <td>
                          <span className={`badge ${confirmationStatusBadgeClass(trade.confirmationStatus)}`}>
                            {confirmationStatusLabel(trade.confirmationStatus)}
                          </span>
                        </td>
                        <td className="text-xs text-secondary">{formatRelativeTime(trade.updatedAt)}</td>
                        <td>
                          <button
                            className="btn btn-ghost btn-sm"
                            onClick={e => { e.stopPropagation(); navigate(`/trades/${trade.tradeId}`); }}
                          >
                            View
                          </button>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
            <Pagination
              currentPage={data.currentPage}
              totalPages={data.totalPages}
              totalElements={data.totalElements}
              pageSize={data.pageSize}
              onPageChange={setPage}
            />
          </>
        )}
      </div>
    </div>
  );
};
