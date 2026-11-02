import React, { useEffect, useState, useCallback, useRef } from 'react';
import { useNavigate } from 'react-router-dom';
import { confirmationApi } from '../../services/api';
import type { Confirmation, ConfirmationFilters, PagedResult } from '../../types';
import { LoadingState, EmptyState, ErrorState } from '../../components/shared/States';
import { Pagination } from '../../components/shared/Pagination';
import {
  formatDateTime, confirmationStatusBadgeClass, confirmationStatusLabel, productTypeLabel,
} from '../../utils/format';

const CONFIRMATION_STATUSES = ['PENDING', 'GENERATED', 'FAILED', 'SENT', 'ACKNOWLEDGED', 'DISPUTED'];
const PRODUCT_TYPES = ['EQUITY_OPTION', 'EQUITY_SWAP', 'INTEREST_RATE_SWAP', 'CREDIT_DEFAULT_SWAP', 'TOTAL_RETURN_SWAP', 'FX_OPTION', 'COMMODITY_SWAP'];

export const ConfirmationsPage: React.FC = () => {
  const navigate = useNavigate();
  const [data, setData] = useState<PagedResult<Confirmation> | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [page, setPage] = useState(0);
  const [filters, setFilters] = useState<ConfirmationFilters>({ search: '', productType: '', status: '' });

  const requestVersion = useRef(0);
  const fetch = useCallback(async () => {
    const requestId = ++requestVersion.current;
    setLoading(true);
    setError(null);
    try {
      const result = await confirmationApi.getConfirmations(filters, page, 10);
      if (requestId !== requestVersion.current) return;
      setData(result);
    } catch (err) {
      if (requestId !== requestVersion.current) return;
      setError(err instanceof Error ? err.message : 'Failed to load confirmations.');
    } finally {
      if (requestId === requestVersion.current) setLoading(false);
    }
  }, [filters, page]);

  useEffect(() => {
    void Promise.resolve().then(fetch);
    return () => { requestVersion.current += 1; };
  }, [fetch]);

  const hasFilters = !!(filters.search || filters.productType || filters.status);

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">Confirmations</h1>
        <p className="page-description">Monitor and preview generated trade confirmations.</p>
      </div>

      <div className="filter-bar">
        <div className="search-input-wrapper" style={{ flex: '1 1 200px', minWidth: 160 }}>
          <svg className="search-icon" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
            <circle cx="11" cy="11" r="8"/><path d="m21 21-4.35-4.35"/>
          </svg>
          <input
            id="conf-search"
            className="form-control"
            placeholder="Search by Confirmation ID or Trade ID…"
            value={filters.search ?? ''}
            onChange={e => { setFilters(f => ({ ...f, search: e.target.value })); setPage(0); }}
          />
        </div>
        <select
          id="conf-product-filter"
          className="form-control"
          style={{ width: 180 }}
          value={filters.productType ?? ''}
          onChange={e => { setFilters(f => ({ ...f, productType: e.target.value })); setPage(0); }}
        >
          <option value="">All Products</option>
          {PRODUCT_TYPES.map(p => <option key={p} value={p}>{productTypeLabel(p as never)}</option>)}
        </select>
        <select
          id="conf-status-filter"
          className="form-control"
          style={{ width: 160 }}
          value={filters.status ?? ''}
          onChange={e => { setFilters(f => ({ ...f, status: e.target.value })); setPage(0); }}
        >
          <option value="">All Statuses</option>
          {CONFIRMATION_STATUSES.map(s => <option key={s} value={s}>{confirmationStatusLabel(s as never)}</option>)}
        </select>
        {hasFilters && (
          <button className="btn btn-ghost btn-sm" onClick={() => { setFilters({ search: '', productType: '', status: '' }); setPage(0); }}>
            Clear
          </button>
        )}
      </div>

      <div className="card">
        {loading ? <LoadingState /> : error ? <ErrorState message={error} onRetry={fetch} /> : !data || data.content.length === 0 ? (
          <EmptyState title="No confirmations found" description="No confirmations match your filter criteria." />
        ) : (
          <>
            <div style={{ padding: '8px 20px', borderBottom: '1px solid var(--color-border-light)', background: 'var(--color-bg)', fontSize: 12, color: 'var(--color-text-secondary)' }}>
              {data.totalElements.toLocaleString()} confirmation{data.totalElements !== 1 ? 's' : ''}
            </div>
            <div className="table-container" style={{ borderRadius: 0, border: 'none' }}>
              <table>
                <thead>
                  <tr>
                    <th>Confirmation ID</th>
                    <th>Trade ID</th>
                    <th>Product Type</th>
                    <th>Counterparty</th>
                    <th>Template Used</th>
                    <th>Generated At</th>
                    <th>Status</th>
                    <th></th>
                  </tr>
                </thead>
                <tbody>
                  {data.content.map(c => (
                    <tr key={c.confirmationId} className="clickable" onClick={() => navigate(`/confirmations/${c.confirmationId}`)}>
                      <td><span className="text-mono text-primary-color">{c.confirmationId}</span></td>
                      <td><span className="text-mono">{c.tradeId}</span></td>
                      <td style={{ fontSize: 12 }}>{productTypeLabel(c.productType)}</td>
                      <td className="text-truncate" style={{ maxWidth: 140 }}>{c.counterparty}</td>
                      <td><span className="text-mono" style={{ fontSize: 11 }}>{c.templateUsed}</span></td>
                      <td className="text-xs text-secondary">{formatDateTime(c.generatedAt)}</td>
                      <td>
                        <span className={`badge ${confirmationStatusBadgeClass(c.status)}`}>
                          {confirmationStatusLabel(c.status)}
                        </span>
                      </td>
                      <td>
                        <button className="btn btn-ghost btn-sm" onClick={e => { e.stopPropagation(); navigate(`/confirmations/${c.confirmationId}`); }}>
                          Preview
                        </button>
                      </td>
                    </tr>
                  ))}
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
