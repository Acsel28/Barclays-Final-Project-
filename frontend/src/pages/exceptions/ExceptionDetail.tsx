import React, { useEffect, useState, useCallback, useRef } from 'react';
import { useParams, useNavigate } from 'react-router-dom';
import { exceptionApi, IS_MOCK_MODE } from '../../services/api';
import type { Exception, TimelineEvent } from '../../types';
import { LoadingState, ErrorState } from '../../components/shared/States';
import {
  formatDateTime, exceptionStatusBadgeClass, exceptionStatusLabel,
  priorityBadgeClass, priorityLabel, categoryLabel, ageingLabel,
} from '../../utils/format';

const Timeline: React.FC<{ events: TimelineEvent[] }> = ({ events }) => (
  <div className="timeline">
    {events.map((ev, i) => (
      <div key={ev.eventId} className="timeline-item">
        <div className="timeline-marker-col">
          <div className={`timeline-dot ${ev.status.toLowerCase()}`} />
          {i < events.length - 1 && <div className="timeline-connector" />}
        </div>
        <div className="timeline-content">
          <div className="timeline-event-name">{ev.eventName}</div>
          <div className="timeline-event-time">{formatDateTime(ev.timestamp)}</div>
          {ev.description && <div className="timeline-event-desc">{ev.description}</div>}
        </div>
      </div>
    ))}
  </div>
);

const STATUSES = IS_MOCK_MODE ? ['OPEN', 'IN_PROGRESS', 'PENDING_REVIEW', 'RESOLVED', 'CLOSED', 'ESCALATED'] : ['OPEN', 'IN_PROGRESS', 'RESOLVED', 'CLOSED'];

export const ExceptionDetailPage: React.FC = () => {
  const { exceptionId } = useParams<{ exceptionId: string }>();
  const navigate = useNavigate();
  const [exception, setException] = useState<Exception | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [updatingStatus, setUpdatingStatus] = useState(false);
  const [showStatusModal, setShowStatusModal] = useState(false);
  const [newStatus, setNewStatus] = useState('');
  const [statusNotes, setStatusNotes] = useState('');
  const [actionError, setActionError] = useState('');

  const requestVersion = useRef(0);
  const fetch = useCallback(async () => {
    const requestId = ++requestVersion.current;
    if (!exceptionId) return;
    setLoading(true);
    setError(null);
    try {
      const e = await exceptionApi.getExceptionById(exceptionId);
      if (requestId !== requestVersion.current) return;
      if (!e) { setError('Exception not found.'); return; }
      setException(e);
    } catch (err) {
      if (requestId !== requestVersion.current) return;
      setError(err instanceof Error ? err.message : 'Failed to load exception details.');
    } finally {
      if (requestId === requestVersion.current) setLoading(false);
    }
  }, [exceptionId]);

  useEffect(() => {
    void Promise.resolve().then(fetch);
    return () => { requestVersion.current += 1; };
  }, [fetch]);

  const handleUpdateStatus = async () => {
    if (!exception || !newStatus) return;
    setUpdatingStatus(true);
    setActionError('');
    try {
      await exceptionApi.updateExceptionStatus(exception.exceptionId, newStatus, statusNotes);
      setShowStatusModal(false);
      setNewStatus('');
      setStatusNotes('');
      await fetch();
    } catch (err) {
      setActionError(err instanceof Error ? err.message : 'Update failed.');
    } finally {
      setUpdatingStatus(false);
    }
  };

  if (loading) return <LoadingState />;
  if (error || !exception) return <ErrorState message={error ?? 'Exception not found'} onRetry={fetch} />;

  const age = ageingLabel(exception.createdAt);

  return (
    <div>
      {/* Header */}
      <div className="flex items-center gap-3 mb-5" style={{ flexWrap: 'wrap' }}>
        <button className="btn btn-ghost btn-sm" onClick={() => navigate('/exceptions')}>
          <svg width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
            <path d="M15 18l-6-6 6-6" strokeLinecap="round" strokeLinejoin="round"/>
          </svg>
          All Exceptions
        </button>
        <div style={{ flex: 1 }}>
          <div className="flex items-center gap-2 flex-wrap">
            <h1 className="page-title" style={{ fontSize: 18 }}>{exception.exceptionId}</h1>
            <span className={`badge ${priorityBadgeClass(exception.priority)}`}>{priorityLabel(exception.priority)}</span>
            <span className={`badge ${exceptionStatusBadgeClass(exception.status)}`}>{exceptionStatusLabel(exception.status)}</span>
            <span className={`ageing-chip ${age.cls}`}>{age.label}</span>
          </div>
          <div className="text-sm text-secondary mt-1">
            Trade: <button className="btn btn-ghost btn-sm" style={{ padding: '0 4px' }} onClick={() => navigate(`/trades/${exception.tradeId}`)}>
              <span className="text-mono" style={{ color: 'var(--color-secondary)' }}>{exception.tradeId}</span>
            </button>
            · {categoryLabel(exception.category)}
          </div>
        </div>
        <div className="flex gap-2">
          <button className="btn btn-secondary btn-sm" onClick={() => navigate(`/trades/${exception.tradeId}`)}>
            View Trade
          </button>
          {exception.workItemId && (
            <button className="btn btn-secondary btn-sm" onClick={() => navigate(`/work-items/${exception.workItemId}`)}>
              View Work Item
            </button>
          )}
          <button id="exc-update-status-btn" className="btn btn-primary btn-sm" onClick={() => { setNewStatus(exception.status); setShowStatusModal(true); }}>
            Update Status
          </button>
        </div>
      </div>

      <div className="section-grid section-grid-2" style={{ marginBottom: 20 }}>
        {/* Exception Details */}
        <div className="card">
          <div className="card-header"><div className="card-title">Exception Details</div></div>
          <div className="card-body">
            <div className="detail-grid">
              <div className="detail-field">
                <span className="detail-field-label">Exception ID</span>
                <span className="detail-field-value mono">{exception.exceptionId}</span>
              </div>
              <div className="detail-field">
                <span className="detail-field-label">Trade ID</span>
                <span className="detail-field-value mono">{exception.tradeId}</span>
              </div>
              <div className="detail-field">
                <span className="detail-field-label">Category</span>
                <span className="detail-field-value">{categoryLabel(exception.category)}</span>
              </div>
              {exception.subcategory && (
                <div className="detail-field">
                  <span className="detail-field-label">Subcategory</span>
                  <span className="detail-field-value">{exception.subcategory.replace(/_/g, ' ')}</span>
                </div>
              )}
              <div className="detail-field">
                <span className="detail-field-label">Priority</span>
                <span className={`badge ${priorityBadgeClass(exception.priority)}`}>{priorityLabel(exception.priority)}</span>
              </div>
              <div className="detail-field">
                <span className="detail-field-label">Status</span>
                <span className={`badge ${exceptionStatusBadgeClass(exception.status)}`}>{exceptionStatusLabel(exception.status)}</span>
              </div>
              <div className="detail-field">
                <span className="detail-field-label">Assigned Queue</span>
                <span className="detail-field-value">{exception.assignedOwnerQueue}</span>
              </div>
              <div className="detail-field">
                <span className="detail-field-label">Replay Eligible</span>
                <span className={`badge ${exception.replayEligible ? 'badge-success' : 'badge-neutral'}`}>
                  {exception.replayEligible ? 'Yes' : 'No'}
                </span>
              </div>
              <div className="detail-field">
                <span className="detail-field-label">Created At</span>
                <span className="detail-field-value">{formatDateTime(exception.createdAt)}</span>
              </div>
              {exception.resolvedAt && (
                <div className="detail-field">
                  <span className="detail-field-label">Resolved At</span>
                  <span className="detail-field-value">{formatDateTime(exception.resolvedAt)}</span>
                </div>
              )}
              {exception.workItemId && (
                <div className="detail-field">
                  <span className="detail-field-label">Work Item</span>
                  <button className="btn btn-ghost btn-sm" style={{ padding: '0 4px' }} onClick={() => navigate(`/work-items/${exception.workItemId}`)}>
                    <span className="text-mono" style={{ color: 'var(--color-secondary)' }}>{exception.workItemId}</span>
                  </button>
                </div>
              )}
            </div>
          </div>
        </div>

        {/* Root Cause & Recommendation */}
        <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
          <div className="card">
            <div className="card-header"><div className="card-title">Root Cause</div></div>
            <div className="card-body">
              <p style={{ fontSize: 14, lineHeight: 1.6 }}>{exception.rootCause}</p>
            </div>
          </div>
          {exception.recommendation && (
            <div className="card">
              <div className="card-header"><div className="card-title">Recommended Action</div></div>
              <div className="card-body">
                <div className="alert alert-info">
                  <svg width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
                    <circle cx="12" cy="12" r="10"/><path d="M12 16v-4M12 8h.01" strokeLinecap="round"/>
                  </svg>
                  <div>{exception.recommendation}</div>
                </div>
              </div>
            </div>
          )}
          {exception.notes && (
            <div className="card">
              <div className="card-header"><div className="card-title">{exception.resolvedAt ? 'Resolution Notes' : 'Notes'}</div></div>
              <div className="card-body">
                <p style={{ fontSize: 14, lineHeight: 1.6 }}>{exception.notes}</p>
              </div>
            </div>
          )}
        </div>
      </div>

      {/* Audit Trail */}
      {exception.auditTrail && exception.auditTrail.length > 0 && (
        <div className="card">
          <div className="card-header"><div className="card-title">Exception Activity Trail</div></div>
          <div className="card-body">
            <Timeline events={exception.auditTrail} />
          </div>
        </div>
      )}

      {/* Status Update Modal */}
      {showStatusModal && (
        <div className="modal-overlay" onClick={() => setShowStatusModal(false)}>
          <div className="modal" onClick={e => e.stopPropagation()}>
            <div className="modal-header">
              <div className="modal-title">Update Exception Status</div>
              <button className="btn btn-ghost btn-icon" onClick={() => setShowStatusModal(false)}>
                <svg width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24"><path d="M18 6L6 18M6 6l12 12"/></svg>
              </button>
            </div>
            <div className="modal-body">
              {actionError && <div role="alert" className="alert alert-error">{actionError}</div>}
              <div className="form-group mb-4">
                <label className="form-label">New Status</label>
                <select
                  id="exc-new-status-select"
                  className="form-control"
                  value={newStatus}
                  onChange={e => setNewStatus(e.target.value)}
                >
                  {STATUSES.filter(s => IS_MOCK_MODE || s === exception.status || (({OPEN: ['IN_PROGRESS'], IN_PROGRESS: ['OPEN', 'RESOLVED'], RESOLVED: ['IN_PROGRESS', 'CLOSED'], CLOSED: []} as Record<string, string[]>)[exception.status] || []).includes(s)).map(s => <option key={s} value={s}>{exceptionStatusLabel(s as never)}</option>)}
                </select>
              </div>
              <div className="form-group">
                <label className="form-label">Notes (optional)</label>
                <textarea
                  id="exc-status-notes"
                  className="form-control"
                  style={{ height: 80, resize: 'vertical' }}
                  placeholder="Add a note explaining the status change…"
                  value={statusNotes}
                  onChange={e => setStatusNotes(e.target.value)}
                />
              </div>
            </div>
            <div className="modal-footer">
              <button className="btn btn-secondary" onClick={() => setShowStatusModal(false)}>Cancel</button>
              <button
                id="exc-status-confirm-btn"
                className="btn btn-primary"
                onClick={handleUpdateStatus}
                disabled={updatingStatus}
              >
                {updatingStatus ? 'Updating…' : 'Update Status'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
