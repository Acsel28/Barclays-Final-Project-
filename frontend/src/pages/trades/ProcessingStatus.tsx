import React, { useEffect, useState, useCallback, useRef } from 'react';
import { useNavigate } from 'react-router-dom';
import { tradeApi, IS_MOCK_MODE } from '../../services/api';
import type { Trade, PagedResult } from '../../types';
import { LoadingState, EmptyState, ErrorState } from '../../components/shared/States';
import {
  processingStatusBadgeClass, processingStatusLabel,
  confirmationStatusBadgeClass, confirmationStatusLabel,
  productTypeLabel, formatDate, formatRelativeTime,
} from '../../utils/format';
import { Pagination } from '../../components/shared/Pagination';

export const ProcessingStatusPage: React.FC = () => {
  const navigate = useNavigate();
  const [data, setData] = useState<PagedResult<Trade> | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [page, setPage] = useState(0);
  const [processingFilter, setProcessingFilter] = useState('');

  const requestVersion = useRef(0);
  const fetch = useCallback(async () => {
    const requestId = ++requestVersion.current;
    setLoading(true);
    setError(null);
    try {
      const result = await tradeApi.getTrades({ processingStatus: processingFilter || undefined }, page, 10);
      if (requestId !== requestVersion.current) return;
      setData(result);
    } catch (err) {
      if (requestId !== requestVersion.current) return;
      setError(err instanceof Error ? err.message : 'Failed to load trade processing status.');
    } finally {
      if (requestId === requestVersion.current) setLoading(false);
    }
  }, [processingFilter, page]);

  useEffect(() => {
    void Promise.resolve().then(fetch);
    return () => { requestVersion.current += 1; };
  }, [fetch]);

  const STATUSES = IS_MOCK_MODE ? [
    'RECEIVED', 'SCHEMA_VALIDATED', 'ENRICHED', 'STP_PASSED',
    'STP_FAILED', 'CONFIRMED', 'EXCEPTION_CREATED', 'MANUAL_REVIEW',
    'REPLAYED', 'PROCESSING_ERROR',
  ] : ['RECEIVED','ENRICHED','STP_PASSED','CONFIRMED','EXCEPTION_CREATED'];

  // Status counts
  const statusBreakdown = STATUSES.map(s => ({
    status: s,
    label: processingStatusLabel(s as never),
    badgeClass: processingStatusBadgeClass(s as never),
  }));

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">Trade Processing Status</h1>
        <p className="page-description">Monitor the processing lifecycle status of all trades.</p>
      </div>

      {/* Status summary chips */}
      <div className="flex wrap gap-2 mb-5">
        <button
          className={`btn ${!processingFilter ? 'btn-primary' : 'btn-secondary'}`}
          onClick={() => { setProcessingFilter(''); setPage(0); }}
        >
          All
        </button>
        {statusBreakdown.map(s => (
          <button
            key={s.status}
            className={`btn ${processingFilter === s.status ? 'btn-primary' : 'btn-secondary'} btn-sm`}
            onClick={() => { setProcessingFilter(s.status); setPage(0); }}
          >
            {s.label}
          </button>
        ))}
      </div>

      <div className="card">
        {loading ? <LoadingState /> : error ? <ErrorState message={error} onRetry={fetch} /> : !data || data.content.length === 0 ? (
          <EmptyState title="No trades" description="No trades match the selected status." />
        ) : (
          <>
            <div style={{ padding: '8px 20px', borderBottom: '1px solid var(--color-border-light)', background: 'var(--color-bg)', fontSize: 12, color: 'var(--color-text-secondary)' }}>
              {data.totalElements.toLocaleString()} trades
            </div>
            <div className="table-container" style={{ borderRadius: 0, border: 'none' }}>
              <table>
                <thead>
                  <tr>
                    <th>Trade ID</th>
                    <th>Product Type</th>
                    <th>Counterparty</th>
                    <th>Trade Date</th>
                    <th>Processing Status</th>
                    <th>Confirmation Status</th>
                    <th>Last Updated</th>
                    <th></th>
                  </tr>
                </thead>
                <tbody>
                  {data.content.map(trade => {
                    const cpty = trade.parties.find(p => p.partyRole === 'COUNTERPARTY');
                    return (
                      <tr key={trade.tradeId} className="clickable" onClick={() => navigate(`/trades/${trade.tradeId}`)}>
                        <td><span className="text-mono text-primary-color">{trade.tradeId}</span></td>
                        <td style={{ fontSize: 12 }}>{productTypeLabel(trade.productType)}</td>
                        <td className="text-truncate" style={{ maxWidth: 130 }}>{cpty?.partyName ?? '—'}</td>
                        <td>{formatDate(trade.tradeDate)}</td>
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
                          <button className="btn btn-ghost btn-sm" onClick={e => { e.stopPropagation(); navigate(`/trades/${trade.tradeId}`); }}>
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
