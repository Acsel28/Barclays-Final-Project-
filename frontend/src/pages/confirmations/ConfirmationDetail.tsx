import React, { useEffect, useState, useCallback } from 'react';
import { useParams, useNavigate } from 'react-router-dom';
import { confirmationApi } from '../../services/api';
import type { Confirmation } from '../../types';
import { LoadingState, ErrorState } from '../../components/shared/States';
import {
  formatDate, formatDateTime, formatCurrency,
  confirmationStatusBadgeClass, confirmationStatusLabel, productTypeLabel,
} from '../../utils/format';

export const ConfirmationDetailPage: React.FC = () => {
  const { confirmationId } = useParams<{ confirmationId: string }>();
  const navigate = useNavigate();
  const [conf, setConf] = useState<Confirmation | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const fetch = useCallback(async () => {
    if (!confirmationId) return;
    setLoading(true);
    setError(null);
    try {
      const c = await confirmationApi.getConfirmationById(confirmationId);
      if (!c) { setError('Confirmation not found.'); return; }
      setConf(c);
    } catch {
      setError('Failed to load confirmation.');
    } finally {
      setLoading(false);
    }
  }, [confirmationId]);

  useEffect(() => { fetch(); }, [fetch]);

  if (loading) return <LoadingState />;
  if (error || !conf) return <ErrorState message={error ?? 'Not found'} onRetry={fetch} />;

  return (
    <div>
      {/* Header */}
      <div className="flex items-center gap-3 mb-5" style={{ flexWrap: 'wrap' }}>
        <button className="btn btn-ghost btn-sm" onClick={() => navigate('/confirmations')}>
          <svg width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
            <path d="M15 18l-6-6 6-6" strokeLinecap="round" strokeLinejoin="round"/>
          </svg>
          All Confirmations
        </button>
        <div style={{ flex: 1 }}>
          <div className="flex items-center gap-3">
            <h1 className="page-title" style={{ fontSize: 18 }}>{conf.confirmationId}</h1>
            <span className={`badge ${confirmationStatusBadgeClass(conf.status)}`}>
              {confirmationStatusLabel(conf.status)}
            </span>
          </div>
          <div className="text-sm text-secondary mt-1">
            Trade: <span className="text-mono">{conf.tradeId}</span> · {productTypeLabel(conf.productType)} · Generated: {formatDateTime(conf.generatedAt)}
          </div>
        </div>
        <button className="btn btn-secondary btn-sm" onClick={() => navigate(`/trades/${conf.tradeId}`)}>
          View Trade
        </button>
      </div>

      {/* Confirmation Document Preview */}
      <div className="confirmation-doc">
        <div className="confirmation-doc-header">
          <div className="confirmation-doc-title">TRADE CONFIRMATION</div>
          <div style={{ fontSize: 13, color: 'var(--color-text-secondary)', marginTop: 4 }}>
            Reference: {conf.confirmationRef} · Date: {formatDate(conf.tradeDate)}
          </div>
        </div>

        <div className="confirmation-doc-section">
          <div className="confirmation-doc-section-title">Parties</div>
          {conf.parties.map((p, i) => (
            <div key={i} className="confirmation-doc-row">
              <span className="confirmation-doc-label">{p.partyRole === 'BANK' ? 'Party A (Bank)' : 'Party B (Counterparty)'}</span>
              <span className="confirmation-doc-value">{p.partyName ?? p.partyId}</span>
            </div>
          ))}
        </div>

        <div className="confirmation-doc-section">
          <div className="confirmation-doc-section-title">Transaction Details</div>
          <div className="confirmation-doc-row">
            <span className="confirmation-doc-label">Trade Reference</span>
            <span className="confirmation-doc-value">{conf.tradeId}</span>
          </div>
          <div className="confirmation-doc-row">
            <span className="confirmation-doc-label">Product Type</span>
            <span className="confirmation-doc-value">{productTypeLabel(conf.productType)}</span>
          </div>
          <div className="confirmation-doc-row">
            <span className="confirmation-doc-label">Trade Date</span>
            <span className="confirmation-doc-value">{formatDate(conf.tradeDate)}</span>
          </div>
          <div className="confirmation-doc-row">
            <span className="confirmation-doc-label">Template</span>
            <span className="confirmation-doc-value" style={{ fontFamily: 'monospace', fontSize: 12 }}>{conf.templateUsed}</span>
          </div>
        </div>

        <div className="confirmation-doc-section">
          <div className="confirmation-doc-section-title">Economic Terms</div>
          {conf.economicTerms.notionalAmount != null && (
            <div className="confirmation-doc-row">
              <span className="confirmation-doc-label">Notional Amount</span>
              <span className="confirmation-doc-value">{formatCurrency(conf.economicTerms.notionalAmount, conf.economicTerms.notionalCurrency)}</span>
            </div>
          )}
          {conf.economicTerms.buySell && (
            <div className="confirmation-doc-row">
              <span className="confirmation-doc-label">Direction</span>
              <span className="confirmation-doc-value">{conf.economicTerms.buySell}</span>
            </div>
          )}
          {conf.economicTerms.optionType && (
            <div className="confirmation-doc-row">
              <span className="confirmation-doc-label">Option Type</span>
              <span className="confirmation-doc-value">{conf.economicTerms.optionType}</span>
            </div>
          )}
          {conf.economicTerms.strike != null && (
            <div className="confirmation-doc-row">
              <span className="confirmation-doc-label">Strike</span>
              <span className="confirmation-doc-value">{conf.economicTerms.strike.toFixed(4)}</span>
            </div>
          )}
          {conf.economicTerms.underlier && (
            <div className="confirmation-doc-row">
              <span className="confirmation-doc-label">Underlier / Reference</span>
              <span className="confirmation-doc-value">{conf.economicTerms.underlier}</span>
            </div>
          )}
          {conf.economicTerms.premiumAmount != null && (
            <div className="confirmation-doc-row">
              <span className="confirmation-doc-label">Premium Amount</span>
              <span className="confirmation-doc-value">{formatCurrency(conf.economicTerms.premiumAmount, conf.economicTerms.premiumCurrency)}</span>
            </div>
          )}
          {conf.economicTerms.fixedRate != null && (
            <div className="confirmation-doc-row">
              <span className="confirmation-doc-label">Fixed Rate</span>
              <span className="confirmation-doc-value">{conf.economicTerms.fixedRate}%</span>
            </div>
          )}
          {conf.economicTerms.floatingRateIndex && (
            <div className="confirmation-doc-row">
              <span className="confirmation-doc-label">Floating Rate Index</span>
              <span className="confirmation-doc-value">{conf.economicTerms.floatingRateIndex}</span>
            </div>
          )}
          {conf.economicTerms.paymentFrequency && (
            <div className="confirmation-doc-row">
              <span className="confirmation-doc-label">Payment Frequency</span>
              <span className="confirmation-doc-value">{conf.economicTerms.paymentFrequency}</span>
            </div>
          )}
        </div>

        {Object.values(conf.nonEconomicTerms).some(Boolean) && (
          <div className="confirmation-doc-section">
            <div className="confirmation-doc-section-title">Non-Economic Terms</div>
            {conf.nonEconomicTerms.jurisdiction && (
              <div className="confirmation-doc-row">
                <span className="confirmation-doc-label">Jurisdiction / Agreement</span>
                <span className="confirmation-doc-value">{conf.nonEconomicTerms.jurisdiction}</span>
              </div>
            )}
            {conf.nonEconomicTerms.governingLaw && (
              <div className="confirmation-doc-row">
                <span className="confirmation-doc-label">Governing Law</span>
                <span className="confirmation-doc-value">{conf.nonEconomicTerms.governingLaw}</span>
              </div>
            )}
            {conf.nonEconomicTerms.confirmationMethod && (
              <div className="confirmation-doc-row">
                <span className="confirmation-doc-label">Confirmation Method</span>
                <span className="confirmation-doc-value">{conf.nonEconomicTerms.confirmationMethod}</span>
              </div>
            )}
          </div>
        )}

        <div className="confirmation-doc-section">
          <div className="confirmation-doc-section-title">Generation Details</div>
          <div className="confirmation-doc-row">
            <span className="confirmation-doc-label">Generated At</span>
            <span className="confirmation-doc-value">{formatDateTime(conf.generatedAt)}</span>
          </div>
          <div className="confirmation-doc-row">
            <span className="confirmation-doc-label">Status</span>
            <span className="confirmation-doc-value">
              <span className={`badge ${confirmationStatusBadgeClass(conf.status)}`}>{confirmationStatusLabel(conf.status)}</span>
            </span>
          </div>
        </div>

        <div style={{ marginTop: 32, paddingTop: 16, borderTop: '1px solid var(--color-border)', fontSize: 11, color: 'var(--color-text-muted)' }}>
          This is a system-generated confirmation preview. This document is generated for internal operations monitoring purposes only. Template: {conf.templateUsed}
        </div>
      </div>
    </div>
  );
};
