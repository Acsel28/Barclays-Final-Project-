import type {
  Confirmation, ProcessingStatus, ConfirmationStatus, ExceptionStatus,
  Priority, ExceptionCategory, WorkItemStatus, ReplayStatus, ProductType,
} from '../types';

// ── Date Formatting ──────────────────────────────────────────
export function formatDate(iso: string | undefined | null): string {
  if (!iso) return '—';
  try {
    return new Intl.DateTimeFormat('en-GB', {
      day: '2-digit', month: 'short', year: 'numeric',
    }).format(new Date(iso));
  } catch { return iso; }
}

export function formatDateTime(iso: string | undefined | null): string {
  if (!iso) return '—';
  try {
    return new Intl.DateTimeFormat('en-GB', {
      day: '2-digit', month: 'short', year: 'numeric',
      hour: '2-digit', minute: '2-digit', hour12: false,
    }).format(new Date(iso));
  } catch { return iso; }
}

export function formatRelativeTime(iso: string | undefined | null): string {
  if (!iso) return '—';
  const now = Date.now();
  const then = new Date(iso).getTime();
  const diffMs = now - then;
  const diffSec = Math.floor(diffMs / 1000);
  const diffMin = Math.floor(diffSec / 60);
  const diffHrs = Math.floor(diffMin / 60);
  const diffDays = Math.floor(diffHrs / 24);
  if (diffDays > 0) return `${diffDays}d ago`;
  if (diffHrs > 0) return `${diffHrs}h ago`;
  if (diffMin > 0) return `${diffMin}m ago`;
  return 'just now';
}

export function ageingHours(iso: string | undefined | null): number {
  if (!iso) return 0;
  return (Date.now() - new Date(iso).getTime()) / 3_600_000;
}

export function ageingLabel(iso: string | undefined | null): { label: string; cls: string } {
  const hrs = ageingHours(iso);
  if (hrs < 24)  return { label: '< 24h',    cls: 'ageing-fresh'  };
  if (hrs < 48)  return { label: '1–2 days', cls: 'ageing-recent' };
  if (hrs < 120) return { label: '3–5 days', cls: 'ageing-old'    };
  return             { label: '> 5 days',   cls: 'ageing-stale'  };
}

// ── Number Formatting ─────────────────────────────────────────
export function formatCurrency(amount: number | undefined | null, currency?: string): string {
  if (amount == null) return '—';
  const formatted = new Intl.NumberFormat('en-US', {
    minimumFractionDigits: 0, maximumFractionDigits: 2,
  }).format(amount);
  return currency ? `${formatted} ${currency}` : formatted;
}

export function formatNumber(n: number | undefined | null): string {
  if (n == null) return '—';
  return new Intl.NumberFormat('en-US').format(n);
}

export function formatPercent(n: number | undefined | null, decimals = 1): string {
  if (n == null) return '—';
  return `${n.toFixed(decimals)}%`;
}

// ── Status Labels & CSS Classes ───────────────────────────────
export function processingStatusLabel(s: ProcessingStatus): string {
  const map: Record<ProcessingStatus, string> = {
    RECEIVED:          'Received',
    SCHEMA_VALIDATED:  'Schema Validated',
    ENRICHED:          'Enriched',
    STP_PASSED:        'STP Passed',
    STP_FAILED:        'STP Failed',
    CONFIRMED:         'Confirmed',
    EXCEPTION_CREATED: 'Exception Created',
    MANUAL_REVIEW:     'Manual Review',
    REPLAYED:          'Replayed',
    PROCESSING_ERROR:  'Processing Error',
  };
  return map[s] ?? s;
}

export function processingStatusBadgeClass(s: ProcessingStatus): string {
  const map: Record<ProcessingStatus, string> = {
    RECEIVED:          'badge-neutral',
    SCHEMA_VALIDATED:  'badge-info',
    ENRICHED:          'badge-info',
    STP_PASSED:        'badge-success',
    STP_FAILED:        'badge-error',
    CONFIRMED:         'badge-success',
    EXCEPTION_CREATED: 'badge-error',
    MANUAL_REVIEW:     'badge-warning',
    REPLAYED:          'badge-info',
    PROCESSING_ERROR:  'badge-error',
  };
  return map[s] ?? 'badge-neutral';
}

export function confirmationStatusLabel(s: ConfirmationStatus): string {
  const map: Record<ConfirmationStatus, string> = {
    PENDING:      'Pending',
    GENERATED:    'Generated',
    FAILED:       'Failed',
    SENT:         'Sent',
    ACKNOWLEDGED: 'Acknowledged',
    DISPUTED:     'Disputed',
  };
  return map[s] ?? s;
}

export function confirmationStatusBadgeClass(s: ConfirmationStatus): string {
  const map: Record<ConfirmationStatus, string> = {
    PENDING:      'badge-neutral',
    GENERATED:    'badge-success',
    FAILED:       'badge-error',
    SENT:         'badge-info',
    ACKNOWLEDGED: 'badge-success',
    DISPUTED:     'badge-warning',
  };
  return map[s] ?? 'badge-neutral';
}

export function exceptionStatusLabel(s: ExceptionStatus): string {
  const map: Record<ExceptionStatus, string> = {
    OPEN:           'Open',
    IN_PROGRESS:    'In Progress',
    PENDING_REVIEW: 'Pending Review',
    RESOLVED:       'Resolved',
    CLOSED:         'Closed',
    ESCALATED:      'Escalated',
  };
  return map[s] ?? s;
}

export function exceptionStatusBadgeClass(s: ExceptionStatus): string {
  const map: Record<ExceptionStatus, string> = {
    OPEN:           'badge-error',
    IN_PROGRESS:    'badge-info',
    PENDING_REVIEW: 'badge-warning',
    RESOLVED:       'badge-success',
    CLOSED:         'badge-neutral',
    ESCALATED:      'badge-critical',
  };
  return map[s] ?? 'badge-neutral';
}

export function priorityLabel(p: Priority): string {
  const map: Record<Priority, string> = {
    CRITICAL: 'Critical',
    HIGH:     'High',
    MEDIUM:   'Medium',
    LOW:      'Low',
  };
  return map[p] ?? p;
}

export function priorityBadgeClass(p: Priority): string {
  const map: Record<Priority, string> = {
    CRITICAL: 'badge-critical',
    HIGH:     'badge-high',
    MEDIUM:   'badge-medium',
    LOW:      'badge-low',
  };
  return map[p] ?? 'badge-neutral';
}

export function categoryLabel(c: ExceptionCategory): string {
  const map: Record<ExceptionCategory, string> = {
    INVALID_TRADE_DATA: 'Invalid Trade Data',
    PROCESSING_DELAY: 'Processing Delay',
    CURRENCY_AMOUNT_DISCREPANCY: 'Currency Amount Discrepancy',
    DOCUMENTATION_ISSUE: 'Documentation Issue',
    COMPLIANCE_REVIEW: 'Compliance Review',
    WORKFLOW_INCONSISTENCY: 'Workflow Inconsistency',
    MISSING_ECONOMIC_DATA:         'Missing Economic Data',
    MISSING_STATIC_DATA:           'Missing Static / Ref Data',
    TEMPLATE_ISSUE:                'Template Issue',
    BUSINESS_RULE_FAILURE:         'Business Rule Failure',
    TECHNICAL_PROCESSING_FAILURE:  'Technical Processing Failure',
    COUNTERPARTY_MATCHING_DISPUTE: 'Counterparty / Matching Dispute',
  };
  return map[c] ?? c;
}

export function workItemStatusLabel(s: WorkItemStatus): string {
  const map: Record<WorkItemStatus, string> = {
    OPEN:             'Open',
    IN_PROGRESS:      'In Progress',
    PENDING_APPROVAL: 'Pending Approval',
    RESOLVED:         'Resolved',
    CLOSED:           'Closed',
  };
  return map[s] ?? s;
}

export function workItemStatusBadgeClass(s: WorkItemStatus): string {
  const map: Record<WorkItemStatus, string> = {
    OPEN:             'badge-error',
    IN_PROGRESS:      'badge-info',
    PENDING_APPROVAL: 'badge-warning',
    RESOLVED:         'badge-success',
    CLOSED:           'badge-neutral',
  };
  return map[s] ?? 'badge-neutral';
}

export function replayStatusLabel(s: ReplayStatus): string {
  const map: Record<ReplayStatus, string> = {
    PENDING:     'Pending',
    IN_PROGRESS: 'In Progress',
    SUCCESS:     'Success',
    FAILED:      'Failed',
    DEAD_LETTER: 'Dead Letter',
  };
  return map[s] ?? s;
}

export function replayStatusBadgeClass(s: ReplayStatus): string {
  const map: Record<ReplayStatus, string> = {
    PENDING:     'badge-neutral',
    IN_PROGRESS: 'badge-info',
    SUCCESS:     'badge-success',
    FAILED:      'badge-error',
    DEAD_LETTER: 'badge-error',
  };
  return map[s] ?? 'badge-neutral';
}

export function productTypeLabel(p: ProductType): string {
  const map: Record<ProductType, string> = {
    EQUITY_OPTION:       'Equity Option',
    EQUITY_SWAP:         'Equity Swap',
    INTEREST_RATE_SWAP:  'Interest Rate Swap',
    CREDIT_DEFAULT_SWAP: 'Credit Default Swap',
    TOTAL_RETURN_SWAP:   'Total Return Swap',
    FX_OPTION:           'FX Option',
    COMMODITY_SWAP:      'Commodity Swap',
  };
  return map[p] ?? p;
}

// ── JSON Formatting ───────────────────────────────────────────
export function formatJSON(obj: unknown): string {
  return JSON.stringify(obj, null, 2);
}

// ── Copy to Clipboard ─────────────────────────────────────────
export async function copyToClipboard(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}

// Academic display only: tags are MT 305-inspired, party IDs are not asserted to be BICs.
export function formatSwiftConfirmation(
  conf: Confirmation & { effectiveDate?: string; maturityDate?: string; tradeVersion?: number },
  exact: Record<string, string> = {},
): string {
  if (conf.nonEconomicTerms.confirmationMethod?.trim().toUpperCase() !== 'ELECTRONIC') return '';
  const value = (v: unknown) => v == null || v === '' ? 'NOT PROVIDED' : String(v).replace(/[\r\n]+/g, ' ');
  const date = (v?: string) => v && /^\d{4}-\d{2}-\d{2}$/.test(v) ? v.replace(/-/g, '') : 'NOT PROVIDED';
  const number = (key: string, fallback?: number) => value(exact['economics.' + key] ?? fallback);
  const economics = conf.economicTerms;
  const party = (role: string) => value(conf.parties.find(p => p.partyRole?.toUpperCase() === role)?.partyId);
  return [
    conf.productType === 'FX_OPTION' ? 'SWIFT MT 305 - FOREIGN CURRENCY OPTION' : 'SWIFT MT 305-STYLE - ACADEMIC CONFIRMATION',
    'SIMULATED ELECTRONIC CONFIRMATION',
    '',
    ':20: ' + value(conf.confirmationRef || conf.confirmationId),
    ':21: ' + value(conf.tradeId),
    ':22: ' + (conf.tradeVersion === 1 ? 'NEW' : conf.tradeVersion && conf.tradeVersion > 1 ? 'AMEND' : 'NOT PROVIDED'),
    ':82A: ' + party('BANK'),
    ':87A: ' + party('COUNTERPARTY'),
    ':30: ' + date(conf.tradeDate),
    '',
    ':77D:',
    'PRODUCT TYPE: ' + value(conf.productType),
    'OPTION TYPE: ' + value(economics.optionType),
    'DIRECTION: ' + value(economics.buySell),
    'UNDERLIER / CURRENCY PAIR: ' + value(economics.underlier),
    'NOTIONAL AMOUNT: ' + value(economics.notionalCurrency) + ' ' + number('notionalAmount', economics.notionalAmount),
    'STRIKE RATE: ' + number('strike', economics.strike),
    'PREMIUM: ' + value(economics.premiumCurrency) + ' ' + number('premiumAmount', economics.premiumAmount),
    'EFFECTIVE DATE: ' + date(conf.effectiveDate),
    'MATURITY DATE: ' + date(conf.maturityDate),
    'JURISDICTION: ' + value(conf.nonEconomicTerms.jurisdiction),
    'CONFIRMATION METHOD: ELECTRONIC',
    'TEMPLATE: ' + value(conf.templateUsed),
    'GENERATED AT: ' + value(conf.generatedAt),
    '',
    'STATUS: ' + value(conf.status),
    'SIMULATION ONLY - NOT TRANSMITTED VIA SWIFT',
  ].join('\n');
}
