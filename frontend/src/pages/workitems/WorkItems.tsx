import React, { useEffect, useState, useCallback, useRef } from 'react';
import { useNavigate } from 'react-router-dom';
import { workItemApi } from '../../services/api';
import type { WorkItem, WorkItemFilters, PagedResult } from '../../types';
import { LoadingState, EmptyState, ErrorState } from '../../components/shared/States';
import { Pagination } from '../../components/shared/Pagination';
import {
  workItemStatusBadgeClass, workItemStatusLabel, priorityBadgeClass, priorityLabel,
  categoryLabel, formatDate, formatRelativeTime,
} from '../../utils/format';

const STATUSES = ['OPEN', 'IN_PROGRESS', 'PENDING_APPROVAL', 'RESOLVED', 'CLOSED'];
const PRIORITIES = ['CRITICAL', 'HIGH', 'MEDIUM', 'LOW'];
const QUEUES = ['Reference Data', 'Data Remediation', 'Template Maintenance', 'Operations Review', 'Technology Support'];

export const WorkItemsPage: React.FC = () => {
  const navigate = useNavigate();
  const [data, setData] = useState<PagedResult<WorkItem> | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [now, setNow] = useState(() => Date.now());
  const [page, setPage] = useState(0);
  const [filters, setFilters] = useState<WorkItemFilters>({ search: '', status: '', priority: '', assignedQueue: '' });

  const requestVersion = useRef(0);
  const fetch = useCallback(async () => {
    const requestId = ++requestVersion.current;
    setLoading(true);
    setError(null);
    try {
      const result = await workItemApi.getWorkItems(filters, page, 10);
      if (requestId !== requestVersion.current) return;
      setData(result);
      setNow(Date.now());
    } catch (err) {
      if (requestId !== requestVersion.current) return;
      setError(err instanceof Error ? err.message : 'Failed to load work items.');
    } finally {
      if (requestId === requestVersion.current) setLoading(false);
    }
  }, [filters, page]);

  useEffect(() => {
    void Promise.resolve().then(fetch);
    return () => { requestVersion.current += 1; };
  }, [fetch]);

  const setFilter = (key: keyof WorkItemFilters, value: string) => {
    setFilters(f => ({ ...f, [key]: value }));
    setPage(0);
  };
  const hasFilters = !!(filters.search || filters.status || filters.priority || filters.assignedQueue);

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">Work Item Management</h1>
        <p className="page-description">Track remediation work items linked to processing exceptions.</p>
      </div>

      <div className="filter-bar">
        <div className="search-input-wrapper" style={{ flex: '1 1 200px', minWidth: 160 }}>
          <svg className="search-icon" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
            <circle cx="11" cy="11" r="8"/><path d="m21 21-4.35-4.35"/>
          </svg>
          <input id="wi-search" className="form-control" placeholder="Search by Work Item ID or title…" value={filters.search ?? ''} onChange={e => setFilter('search', e.target.value)} />
        </div>
        <select id="wi-status-filter" className="form-control" style={{ width: 160 }} value={filters.status ?? ''} onChange={e => setFilter('status', e.target.value)}>
          <option value="">All Statuses</option>
          {STATUSES.map(s => <option key={s} value={s}>{workItemStatusLabel(s as never)}</option>)}
        </select>
        <select id="wi-priority-filter" className="form-control" style={{ width: 140 }} value={filters.priority ?? ''} onChange={e => setFilter('priority', e.target.value)}>
          <option value="">All Priorities</option>
          {PRIORITIES.map(p => <option key={p} value={p}>{priorityLabel(p as never)}</option>)}
        </select>
        <select id="wi-queue-filter" className="form-control" style={{ width: 180 }} value={filters.assignedQueue ?? ''} onChange={e => setFilter('assignedQueue', e.target.value)}>
          <option value="">All Queues</option>
          {QUEUES.map(q => <option key={q} value={q}>{q}</option>)}
        </select>
        {hasFilters && <button className="btn btn-ghost btn-sm" onClick={() => { setFilters({ search: '', status: '', priority: '', assignedQueue: '' }); setPage(0); }}>Clear</button>}
      </div>

      <div className="card">
        {loading ? <LoadingState /> : error ? <ErrorState message={error} onRetry={fetch} /> : !data || data.content.length === 0 ? (
          <EmptyState title="No work items found" description="No work items match your filter criteria." />
        ) : (
          <>
            <div style={{ padding: '8px 20px', borderBottom: '1px solid var(--color-border-light)', background: 'var(--color-bg)', fontSize: 12, color: 'var(--color-text-secondary)' }}>
              {data.totalElements.toLocaleString()} work item{data.totalElements !== 1 ? 's' : ''}
            </div>
            <div className="table-container" style={{ borderRadius: 0, border: 'none' }}>
              <table>
                <thead>
                  <tr>
                    <th>Work Item ID</th>
                    <th>Title</th>
                    <th>Category</th>
                    <th>Priority</th>
                    <th>Status</th>
                    <th>Assigned To</th>
                    <th>Queue</th>
                    <th>Due Date</th>
                    <th>Updated</th>
                    <th></th>
                  </tr>
                </thead>
                <tbody>
                  {data.content.map(wi => {
                    const isOverdue = wi.dueDate && Date.parse(wi.dueDate) < now && wi.status !== 'RESOLVED' && wi.status !== 'CLOSED';
                    return (
                      <tr key={wi.workItemId} className="clickable" onClick={() => navigate(`/work-items/${wi.workItemId}`)}>
                        <td><span className="text-mono text-primary-color" style={{ fontSize: 11 }}>{wi.workItemId}</span></td>
                        <td style={{ maxWidth: 200 }}>
                          <span className="text-truncate" style={{ display: 'block', maxWidth: 200 }} title={wi.title}>{wi.title}</span>
                        </td>
                        <td style={{ fontSize: 11 }}>{categoryLabel(wi.category)}</td>
                        <td><span className={`badge ${priorityBadgeClass(wi.priority)}`}>{priorityLabel(wi.priority)}</span></td>
                        <td><span className={`badge ${workItemStatusBadgeClass(wi.status)}`}>{workItemStatusLabel(wi.status)}</span></td>
                        <td style={{ fontSize: 12 }}>{wi.assignedTo}</td>
                        <td style={{ fontSize: 11 }}>{wi.assignedQueue}</td>
                        <td>
                          {wi.dueDate ? (
                            <span style={{ color: isOverdue ? 'var(--color-error)' : 'inherit', fontSize: 12, fontWeight: isOverdue ? 600 : 400 }}>
                              {formatDate(wi.dueDate)}{isOverdue ? ' ⚠' : ''}
                            </span>
                          ) : <span className="text-muted text-xs">—</span>}
                        </td>
                        <td className="text-xs text-secondary">{formatRelativeTime(wi.updatedAt)}</td>
                        <td>
                          <button className="btn btn-ghost btn-sm" onClick={e => { e.stopPropagation(); navigate(`/work-items/${wi.workItemId}`); }}>View</button>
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
