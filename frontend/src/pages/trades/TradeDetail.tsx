import {SmartRecommendations} from '../../components/analytics/TradeIntelligence';
import React, { useEffect, useState, useCallback, useRef } from 'react';
import { useParams, useNavigate } from 'react-router-dom';
import { tradeApi } from '../../services/api';
import type { Trade, TimelineEvent } from '../../types';
import { LoadingState, ErrorState } from '../../components/shared/States';
import { JsonViewer } from '../../components/shared/JsonViewer';
import {
  formatDate, formatDateTime, formatCurrency, formatRelativeTime,
  processingStatusBadgeClass, processingStatusLabel,
  confirmationStatusBadgeClass, confirmationStatusLabel,
  productTypeLabel,
} from '../../utils/format';

// ── Timeline Component ────────────────────────────────────────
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
          {ev.correlationId && (
            <div className="text-xs text-muted mt-1">Correlation: <span className="text-mono">{ev.correlationId}</span></div>
          )}
        </div>
      </div>
    ))}
  </div>
);

// ── Section Header ────────────────────────────────────────────
const SectionHeader: React.FC<{ title: string }> = ({ title }) => (
  <div className="detail-section-title">{title}</div>
);

export const TradeDetailPage: React.FC = () => {
  const { tradeId } = useParams<{ tradeId: string }>();
  const navigate = useNavigate();
  const [trade, setTrade] = useState<Trade | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [activeTab, setActiveTab] = useState('overview');

  const requestVersion = useRef(0);
  const fetchTrade = useCallback(async () => {
    const requestId = ++requestVersion.current;
    if (!tradeId) return;
    setLoading(true);
    setError(null);
    try {
      const t = await tradeApi.getTradeById(tradeId);
      if (requestId !== requestVersion.current) return;
      if (!t) { setError('Trade not found.'); return; }
      setTrade(t);
    } catch (err) {
      if (requestId !== requestVersion.current) return;
      setError(err instanceof Error ? err.message : 'Failed to load trade details.');
    } finally {
      if (requestId === requestVersion.current) setLoading(false);
    }
  }, [tradeId]);

  useEffect(() => {
    void Promise.resolve().then(fetchTrade);
    return () => { requestVersion.current += 1; };
  }, [fetchTrade]);

  if (loading) return <LoadingState />;
  if (error || !trade) return <ErrorState message={error ?? 'Trade not found'} onRetry={fetchTrade} />;

  const cpty = trade.parties.find(p => p.partyRole === 'COUNTERPARTY');

  const tabs = [
    { id: 'overview', label: 'Overview' },
    { id: 'parties', label: 'Parties' },
    { id: 'economics', label: 'Economic Terms' },
    { id: 'enrichment', label: 'Enrichment' },
    { id: 'timeline', label: 'Processing Timeline' },
    { id: 'exceptions', label: `Exceptions (${trade.relatedExceptionIds.length})` },
    { id: 'confirmation', label: 'Confirmation' },
    { id: 'raw', label: 'Raw Messages' },
  ];

  return (
    <div>
      {/* Header */}
      <div className="flex items-center gap-3 mb-5" style={{ flexWrap: 'wrap' }}>
        <button className="btn btn-ghost btn-sm" onClick={() => navigate('/trades')}>
          <svg width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
            <path d="M15 18l-6-6 6-6" strokeLinecap="round" strokeLinejoin="round"/>
          </svg>
          All Trades
        </button>
        <div style={{ flex: 1 }}>
          <div className="flex items-center gap-3">
            <h1 className="page-title" style={{ fontSize: 18 }}>{trade.tradeId}</h1>
            <span className={`badge ${processingStatusBadgeClass(trade.processingStatus)}`}>
              {processingStatusLabel(trade.processingStatus)}
            </span>
            <span className={`badge ${confirmationStatusBadgeClass(trade.confirmationStatus)}`}>
              {confirmationStatusLabel(trade.confirmationStatus)}
            </span>
          </div>
          <div className="text-sm text-secondary mt-1">
            {productTypeLabel(trade.productType)} · {cpty?.partyName ?? '—'} · {formatDate(trade.tradeDate)}
          </div>
        </div>
      </div>

      {/* Tab navigation */}
      <div className="tab-nav">
        {tabs.map(t => (
          <button
            key={t.id}
            id={`trade-tab-${t.id}`}
            className={`tab-item${activeTab === t.id ? ' active' : ''}`}
            onClick={() => setActiveTab(t.id)}
          >
            {t.label}
          </button>
        ))}
      </div>

      {/* Overview Tab */}
      {activeTab === 'overview' && (
        <div className="card">
          <div className="card-body">
            <div className="detail-section">
              <SectionHeader title="Trade Overview" />
              <div className="detail-grid">
                <div className="detail-field">
                  <span className="detail-field-label">Trade ID</span>
                  <span className="detail-field-value mono">{trade.tradeId}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Source Trade ID</span>
                  <span className="detail-field-value mono">{trade.sourceTradeId}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Message ID</span>
                  <span className="detail-field-value mono">{trade.messageId}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Correlation ID</span>
                  <span className="detail-field-value mono">{trade.correlationId}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Product Type</span>
                  <span className="detail-field-value">{productTypeLabel(trade.productType)}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Lifecycle Event</span>
                  <span className="detail-field-value">{trade.lifecycleEventType}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Schema Version</span>
                  <span className="detail-field-value">{trade.schemaVersion}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Trade Date</span>
                  <span className="detail-field-value">{formatDate(trade.tradeDate)}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Effective Date</span>
                  <span className="detail-field-value">{formatDate(trade.effectiveDate)}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Maturity Date</span>
                  <span className="detail-field-value">{formatDate(trade.maturityDate)}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Created At</span>
                  <span className="detail-field-value">{formatDateTime(trade.createdAt)}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Last Updated</span>
                  <span className="detail-field-value">{formatRelativeTime(trade.updatedAt)}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Processing Status</span>
                  <span className={`badge ${processingStatusBadgeClass(trade.processingStatus)}`}>{processingStatusLabel(trade.processingStatus)}</span>
                </div>
                <div className="detail-field">
                  <span className="detail-field-label">Confirmation Status</span>
                  <span className={`badge ${confirmationStatusBadgeClass(trade.confirmationStatus)}`}>{confirmationStatusLabel(trade.confirmationStatus)}</span>
                </div>
              </div>
            </div>
          </div>
        </div>
      )}

      {/* Parties Tab */}
      {activeTab === 'parties' && (
        <div className="card">
          <div className="card-body">
            <SectionHeader title="Party Information" />
            <div className="table-container">
              <table>
                <thead>
                  <tr>
                    <th>Party Role</th>
                    <th>Party ID</th>
                    <th>Party Name</th>
                    <th>Reference Status</th>
                  </tr>
                </thead>
                <tbody>
                  {trade.parties.map((p, i) => (
                    <tr key={i}>
                      <td><span className="badge badge-primary">{p.partyRole}</span></td>
                      <td><span className="text-mono">{p.partyId}</span></td>
                      <td>{p.partyName ?? '—'}</td>
                      <td>
                        <span className={`badge ${p.referenceStatus === 'RESOLVED' ? 'badge-success' : p.referenceStatus === 'UNRESOLVED' ? 'badge-error' : 'badge-warning'}`}>
                          {p.referenceStatus}
                        </span>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      )}

      {/* Economics Tab */}
      {activeTab === 'economics' && (
        <div className="section-grid" style={{ gap: 16 }}>
          <div className="card">
            <div className="card-header"><div className="card-title">Economic Terms</div></div>
            <div className="card-body">
              <div className="detail-grid">
                {trade.economicTerms.notionalAmount != null && (
                  <div className="detail-field">
                    <span className="detail-field-label">Notional Amount</span>
                    <span className="detail-field-value">{formatCurrency(trade.economicTerms.notionalAmount, trade.economicTerms.notionalCurrency)}</span>
                  </div>
                )}
                {trade.economicTerms.notionalCurrency && (
                  <div className="detail-field">
                    <span className="detail-field-label">Notional Currency</span>
                    <span className="detail-field-value">{trade.economicTerms.notionalCurrency}</span>
                  </div>
                )}
                {trade.economicTerms.buySell && (
                  <div className="detail-field">
                    <span className="detail-field-label">Buy / Sell</span>
                    <span className={`badge ${trade.economicTerms.buySell === 'BUY' ? 'badge-success' : 'badge-error'}`}>{trade.economicTerms.buySell}</span>
                  </div>
                )}
                {trade.economicTerms.optionType && (
                  <div className="detail-field">
                    <span className="detail-field-label">Option Type</span>
                    <span className="detail-field-value">{trade.economicTerms.optionType}</span>
                  </div>
                )}
                {trade.economicTerms.strike != null && (
                  <div className="detail-field">
                    <span className="detail-field-label">Strike</span>
                    <span className="detail-field-value">{trade.economicTerms.strike.toFixed(4)}</span>
                  </div>
                )}
                {trade.economicTerms.underlier && (
                  <div className="detail-field">
                    <span className="detail-field-label">Underlier</span>
                    <span className="detail-field-value">{trade.economicTerms.underlier}</span>
                  </div>
                )}
                {trade.economicTerms.premiumAmount != null && (
                  <div className="detail-field">
                    <span className="detail-field-label">Premium Amount</span>
                    <span className="detail-field-value">{formatCurrency(trade.economicTerms.premiumAmount, trade.economicTerms.premiumCurrency)}</span>
                  </div>
                )}
                {trade.economicTerms.fixedRate != null && (
                  <div className="detail-field">
                    <span className="detail-field-label">Fixed Rate</span>
                    <span className="detail-field-value">{trade.economicTerms.fixedRate}%</span>
                  </div>
                )}
                {trade.economicTerms.floatingRateIndex && (
                  <div className="detail-field">
                    <span className="detail-field-label">Floating Rate Index</span>
                    <span className="detail-field-value">{trade.economicTerms.floatingRateIndex}</span>
                  </div>
                )}
                {trade.economicTerms.paymentFrequency && (
                  <div className="detail-field">
                    <span className="detail-field-label">Payment Frequency</span>
                    <span className="detail-field-value">{trade.economicTerms.paymentFrequency}</span>
                  </div>
                )}
              </div>
            </div>
          </div>
          <div className="card">
            <div className="card-header"><div className="card-title">Non-Economic Terms</div></div>
            <div className="card-body">
              <div className="detail-grid">
                {trade.nonEconomicTerms.jurisdiction && (
                  <div className="detail-field">
                    <span className="detail-field-label">Jurisdiction</span>
                    <span className="detail-field-value">{trade.nonEconomicTerms.jurisdiction}</span>
                  </div>
                )}
                {trade.nonEconomicTerms.confirmationMethod && (
                  <div className="detail-field">
                    <span className="detail-field-label">Confirmation Method</span>
                    <span className="detail-field-value">{trade.nonEconomicTerms.confirmationMethod}</span>
                  </div>
                )}
                {trade.nonEconomicTerms.templateHint && (
                  <div className="detail-field">
                    <span className="detail-field-label">Template Hint</span>
                    <span className="detail-field-value mono">{trade.nonEconomicTerms.templateHint}</span>
                  </div>
                )}
                {trade.nonEconomicTerms.governingLaw && (
                  <div className="detail-field">
                    <span className="detail-field-label">Governing Law</span>
                    <span className="detail-field-value">{trade.nonEconomicTerms.governingLaw}</span>
                  </div>
                )}
                {trade.nonEconomicTerms.settlementType && (
                  <div className="detail-field">
                    <span className="detail-field-label">Settlement Type</span>
                    <span className="detail-field-value">{trade.nonEconomicTerms.settlementType}</span>
                  </div>
                )}
              </div>
            </div>
          </div>
        </div>
      )}

      {/* Enrichment Tab */}
      {activeTab === 'enrichment' && (
        <div className="card">
          <div className="card-body">
            <SectionHeader title="Enrichment Details" />
            {trade.enrichmentNotes?.map((note,i) => <p key={i} className="text-sm text-secondary">{note}</p>)}
            {trade.enrichmentDetails.length === 0 ? (
              <div className="text-sm text-secondary" style={{ padding: '16px 0' }}>No enrichment data available for this trade.</div>
            ) : (
              <div className="table-container">
                <table>
                  <thead>
                    <tr>
                      <th>Field</th>
                      <th>Value</th>
                      <th>Source Type</th>
                      <th>Source System</th>
                      <th>Enriched At</th>
                    </tr>
                  </thead>
                  <tbody>
                    {trade.enrichmentDetails.map((f, i) => (
                      <tr key={i}>
                        <td><span className="text-mono">{f.fieldName}</span></td>
                        <td><span className="text-mono">{f.value}</span></td>
                        <td>
                          <span className={`badge ${f.source === 'SUPPLIED' ? 'badge-success' : f.source === 'DERIVED' ? 'badge-info' : 'badge-neutral'}`}>
                            {f.source}
                          </span>
                        </td>
                        <td>{f.sourceSystem ?? '—'}</td>
                        <td className="text-xs text-secondary">{formatDateTime(f.enrichedAt)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        </div>
      )}

      {/* Timeline Tab */}
      {activeTab === 'timeline' && (
        <div className="card">
          <div className="card-body">
            <SectionHeader title="Processing Timeline" />
            {trade.processingTimeline.length ? <Timeline events={trade.processingTimeline} /> : <p className="text-secondary">No processing audit events recorded.</p>}
          </div>
        </div>
      )}

      {/* Exceptions Tab */}
      {activeTab === 'exceptions' && (
        <div className="card">
          <div className="card-body">
            <SectionHeader title="Related Exceptions" />
            {trade.relatedExceptionIds.length === 0 ? (
              <div className="alert alert-success">
                <svg width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
                  <path d="M9 12l2 2 4-4m6 2a9 9 0 11-18 0 9 9 0 0118 0z" strokeLinecap="round" strokeLinejoin="round"/>
                </svg>
                <div>
                  <div className="alert-title">No exceptions</div>
                  <div>This trade processed successfully with no exceptions.</div>
                </div>
              </div>
            ) : (
              <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
                {trade.relatedExceptionIds.map(id => (
                  <div key={id} className="flex items-center justify-between" style={{ padding: '12px 16px', border: '1px solid var(--color-error-border)', borderRadius: 6, background: 'var(--color-error-bg)' }}>
                    <div>
                      <span className="text-mono font-semibold" style={{ color: 'var(--color-error)' }}>{id}</span>
                    </div>
                    <button className="btn btn-secondary btn-sm" onClick={() => navigate(`/exceptions/${id}`)}>
                      View Exception
                    </button>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      )}

      {/* Confirmation Tab */}
      {activeTab === 'confirmation' && (
        <div className="card">
          <div className="card-body">
            <SectionHeader title="Confirmation Information" />
            {!trade.confirmationId ? (
              <div className="alert alert-warning">
                <svg width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
                  <path d="M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-3L13.732 4c-.77-1.333-2.694-1.333-3.464 0L3.34 16c-.77 1.333.192 3 1.732 3z" strokeLinecap="round" strokeLinejoin="round"/>
                </svg>
                <div>
                  <div className="alert-title">No confirmation available</div>
                  <div>This trade has not had a confirmation generated. Processing status: {processingStatusLabel(trade.processingStatus)}</div>
                </div>
              </div>
            ) : (
              <div>
                <div className="detail-grid mb-4">
                  <div className="detail-field">
                    <span className="detail-field-label">Confirmation ID</span>
                    <span className="detail-field-value mono">{trade.confirmationId}</span>
                  </div>
                  <div className="detail-field">
                    <span className="detail-field-label">Confirmation Status</span>
                    <span className={`badge ${confirmationStatusBadgeClass(trade.confirmationStatus)}`}>{confirmationStatusLabel(trade.confirmationStatus)}</span>
                  </div>
                </div>
                <button className="btn btn-primary" onClick={() => navigate(`/confirmations/${trade.confirmationId}`)}>
                  <svg width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
                    <path d="M15 12a3 3 0 11-6 0 3 3 0 016 0z M2.458 12C3.732 7.943 7.523 5 12 5c4.478 0 8.268 2.943 9.542 7-1.274 4.057-5.064 7-9.542 7-4.477 0-8.268-2.943-9.542-7z" strokeLinecap="round" strokeLinejoin="round"/>
                  </svg>
                  Preview Confirmation
                </button>
              </div>
            )}
          </div>
        </div>
      )}

      {/* Raw Messages Tab */}
      {activeTab === 'raw' && (
        <div className="card">
          <div className="card-body" style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
            <SectionHeader title="Message Inspection" />
            <p className="text-sm text-secondary">Original and normalized envelopes are shown only when supplied by the data source.</p>
            <JsonViewer label="Raw Message"  data={trade.rawMessage ?? {}} defaultExpanded />
            <JsonViewer label="Normalized Message" data={trade.normalizedMessage ?? {}} defaultExpanded />
          </div>
        </div>
      )}
      <div className="mt-4"><SmartRecommendations key={trade.tradeId} tradeId={trade.tradeId} /></div>
    </div>
  );
};
