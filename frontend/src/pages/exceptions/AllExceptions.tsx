import React, { useEffect, useState, useCallback, useRef } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { exceptionApi, IS_MOCK_MODE } from '../../services/api';
import type { Exception, ExceptionFilters, PagedResult } from '../../types';
import { LoadingState, EmptyState, ErrorState } from '../../components/shared/States';
import { Pagination } from '../../components/shared/Pagination';
import {
  exceptionStatusBadgeClass, exceptionStatusLabel,
  priorityBadgeClass, priorityLabel,
  categoryLabel, formatDateTime, ageingLabel,
} from '../../utils/format';

interface AllExceptionsPageProps {
  /** If true, pre-filters to PENDING_REVIEW for Manual Review Queue */
  manualReviewMode?: boolean;
}

const CATEGORIES = [
  'INVALID_TRADE_DATA',
  'PROCESSING_DELAY',
  'CURRENCY_AMOUNT_DISCREPANCY',
  'DOCUMENTATION_ISSUE',
  'COMPLIANCE_REVIEW',
  'WORKFLOW_INCONSISTENCY',
  'MISSING_ECONOMIC_DATA', 'MISSING_STATIC_DATA', 'TEMPLATE_ISSUE',
  'BUSINESS_RULE_FAILURE', 'TECHNICAL_PROCESSING_FAILURE', 'COUNTERPARTY_MATCHING_DISPUTE',
];
const PRIORITIES = ['CRITICAL', 'HIGH', 'MEDIUM', 'LOW'];
const STATUSES = IS_MOCK_MODE ? ['OPEN', 'IN_PROGRESS', 'PENDING_REVIEW', 'RESOLVED', 'CLOSED', 'ESCALATED'] : ['OPEN', 'IN_PROGRESS', 'RESOLVED', 'CLOSED'];
const QUEUES = ['Reference Data', 'Data Remediation', 'Template Maintenance', 'Operations Review', 'Technology Support'];

export const AllExceptionsPage: React.FC<AllExceptionsPageProps> = ({ manualReviewMode }) => {
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();

  const [data, setData] = useState<PagedResult<Exception> | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [page, setPage] = useState(0);
  const [filters, setFilters] = useState<ExceptionFilters>({
    search: searchParams.get('search') ?? '',
    category: searchParams.get('category') ?? '',
    priority: '',
    status: manualReviewMode && IS_MOCK_MODE ? 'PENDING_REVIEW' : '',
    assignedQueue: '',
    replayEligible: '',
  });

  const requestVersion = useRef(0);
  const fetch = useCallback(async () => {
    const requestId = ++requestVersion.current;
    setLoading(true);
    setError(null);
    try {
      const result = manualReviewMode
        ? await exceptionApi.getManualReviewQueue(filters, page, 10)
        : await exceptionApi.getExceptions(filters, page, 10);
      if (requestId !== requestVersion.current) return;
      setData(result);
    } catch (err) {
      if (requestId !== requestVersion.current) return;
      setError(err instanceof Error ? err.message : 'Failed to load exceptions.');
    } finally {
      if (requestId === requestVersion.current) setLoading(false);
    }
  }, [filters, page, manualReviewMode]);

  useEffect(() => {
    void Promise.resolve().then(fetch);
    return () => { requestVersion.current += 1; };
  }, [fetch]);

  const setFilter = (key: keyof ExceptionFilters, value: string) => {
    setFilters(f => ({ ...f, [key]: value }));
    setPage(0);
  };

  const clearFilters = () => {
    setFilters({
      search: '', category: '', priority: '',
      status: manualReviewMode && IS_MOCK_MODE ? 'PENDING_REVIEW' : '',
      assignedQueue: '', replayEligible: '',
    });
    setPage(0);
  };

  const hasFilters = !!(filters.search || filters.category || filters.priority || (!manualReviewMode && filters.status) || filters.assignedQueue || filters.replayEligible);

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">{manualReviewMode ? 'Manual Review Queue' : 'Exception Management'}</h1>
        <p className="page-description">
          {manualReviewMode
            ? 'Exceptions currently pending analyst review and manual processing decisions.'
            : 'Investigate processing failures, understand root causes, and track remediation.'}
        </p>
      </div>

      {/* Filters */}
      <div className="filter-bar">
        <div className="search-input-wrapper" style={{ flex: '1 1 200px', minWidth: 160 }}>
          <svg className="search-icon" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
            <circle cx="11" cy="11" r="8"/><path d="m21 21-4.35-4.35"/>
          </svg>
          <input
            id="exc-search"
            className="form-control"
            placeholder="Search by Exception ID or Trade ID…"
            value={filters.search ?? ''}
            onChange={e => setFilter('search', e.target.value)}
          />
        </div>
        <select id="exc-category-filter" className="form-control" style={{ width: 200 }} value={filters.category ?? ''} onChange={e => setFilter('category', e.target.value)}>
          <option value="">All Categories</option>
          {CATEGORIES.map(c => <option key={c} value={c}>{categoryLabel(c as never)}</option>)}
        </select>
        <select id="exc-priority-filter" className="form-control" style={{ width: 140 }} value={filters.priority ?? ''} onChange={e => setFilter('priority', e.target.value)}>
          <option value="">All Priorities</option>
          {PRIORITIES.map(p => <option key={p} value={p}>{priorityLabel(p as never)}</option>)}
        </select>
        {!manualReviewMode && (
          <select id="exc-status-filter" className="form-control" style={{ width: 160 }} value={filters.status ?? ''} onChange={e => setFilter('status', e.target.value)}>
            <option value="">All Statuses</option>
            {STATUSES.map(s => <option key={s} value={s}>{exceptionStatusLabel(s as never)}</option>)}
          </select>
        )}
        <select id="exc-queue-filter" className="form-control" style={{ width: 180 }} value={filters.assignedQueue ?? ''} onChange={e => setFilter('assignedQueue', e.target.value)}>
          <option value="">All Queues</option>
          {QUEUES.map(q => <option key={q} value={q}>{q}</option>)}
        </select>
        <select id="exc-replay-filter" className="form-control" style={{ width: 150 }} value={filters.replayEligible ?? ''} onChange={e => setFilter('replayEligible', e.target.value)}>
          <option value="">Replay Eligibility</option>
          <option value="true">Replay Eligible</option>
          <option value="false">Not Eligible</option>
        </select>
        {hasFilters && (
          <button id="exc-clear-filters" className="btn btn-ghost btn-sm" onClick={clearFilters}>Clear</button>
        )}
      </div>

      <div className="card">
        {loading ? <LoadingState /> : error ? <ErrorState message={error} onRetry={fetch} /> : !data || data.content.length === 0 ? (
          <EmptyState
            title="No exceptions found"
            description={manualReviewMode ? 'No exceptions are currently in the manual review queue.' : 'No exceptions match your filter criteria.'}
            icon={<svg width="40" height="40" fill="none" stroke="currentColor" strokeWidth="1.2" viewBox="0 0 24 24"><path d="M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-3L13.732 4c-.77-1.333-2.694-1.333-3.464 0L3.34 16c-.77 1.333.192 3 1.732 3z" strokeLinecap="round" strokeLinejoin="round"/></svg>}
          />
        ) : (
          <>
            <div style={{ padding: '8px 20px', borderBottom: '1px solid var(--color-border-light)', background: 'var(--color-bg)', fontSize: 12, color: 'var(--color-text-secondary)' }}>
              {data.totalElements.toLocaleString()} exception{data.totalElements !== 1 ? 's' : ''}
            </div>
            <div className="table-container" style={{ borderRadius: 0, border: 'none' }}>
              <table>
                <thead>
                  <tr>
                    <th>Exception ID</th>
                    <th>Trade ID</th>
                    <th>Category</th>
                    <th>Root Cause</th>
                    <th>Priority</th>
                    <th>Queue</th>
                    <th>Created</th>
                    <th>Ageing</th>
                    <th>Status</th>
                    <th>Work Item</th>
                    <th></th>
                  </tr>
                </thead>
                <tbody>
                  {data.content.map(ex => {
                    const age = ageingLabel(ex.createdAt);
                    return (
                      <tr key={ex.exceptionId} className="clickable" onClick={() => navigate(`/exceptions/${ex.exceptionId}`)}>
                        <td><span className="text-mono text-primary-color" style={{ fontSize: 11 }}>{ex.exceptionId}</span></td>
                        <td><span className="text-mono" style={{ fontSize: 11 }}>{ex.tradeId}</span></td>
                        <td style={{ maxWidth: 130 }}>
                          <span style={{ fontSize: 11 }}>{categoryLabel(ex.category)}</span>
                        </td>
                        <td style={{ maxWidth: 180 }}>
                          <span className="text-truncate" style={{ display: 'block', fontSize: 11, maxWidth: 180 }} title={ex.rootCause}>{ex.rootCause}</span>
                        </td>
                        <td><span className={`badge ${priorityBadgeClass(ex.priority)}`}>{priorityLabel(ex.priority)}</span></td>
                        <td style={{ fontSize: 11 }}>{ex.assignedOwnerQueue}</td>
                        <td className="text-xs text-secondary">{formatDateTime(ex.createdAt)}</td>
                        <td><span className={`ageing-chip ${age.cls}`}>{age.label}</span></td>
                        <td><span className={`badge ${exceptionStatusBadgeClass(ex.status)}`}>{exceptionStatusLabel(ex.status)}</span></td>
                        <td>
                          {ex.workItemId ? (
                            <button
                              className="btn btn-ghost btn-sm"
                              style={{ color: 'var(--color-secondary)', fontSize: 11 }}
                              onClick={e => { e.stopPropagation(); navigate(`/work-items/${ex.workItemId}`); }}
                            >
                              {ex.workItemId}
                            </button>
                          ) : <span className="text-muted text-xs">—</span>}
                        </td>
                        <td>
                          <button className="btn btn-ghost btn-sm" onClick={e => { e.stopPropagation(); navigate(`/exceptions/${ex.exceptionId}`); }}>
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
