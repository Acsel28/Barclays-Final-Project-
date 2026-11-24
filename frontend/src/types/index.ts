// ============================================================
// SHARED TYPES & INTERFACES
// Trade Confirmation Exception Management Platform
// ============================================================

// ---------- Common ----------
export type ProcessingStatus =
  | 'RECEIVED'
  | 'SCHEMA_VALIDATED'
  | 'ENRICHED'
  | 'STP_PASSED'
  | 'STP_FAILED'
  | 'CONFIRMED'
  | 'EXCEPTION_CREATED'
  | 'MANUAL_REVIEW'
  | 'REPLAYED'
  | 'PROCESSING_ERROR';

export type ConfirmationStatus =
  | 'PENDING'
  | 'GENERATED'
  | 'FAILED'
  | 'SENT'
  | 'ACKNOWLEDGED'
  | 'DISPUTED';

export type ExceptionStatus =
  | 'OPEN'
  | 'IN_PROGRESS'
  | 'PENDING_REVIEW'
  | 'RESOLVED'
  | 'CLOSED'
  | 'ESCALATED';

export type Priority = 'CRITICAL' | 'HIGH' | 'MEDIUM' | 'LOW';

export type ExceptionCategory =
  | 'MISSING_ECONOMIC_DATA'
  | 'MISSING_STATIC_DATA'
  | 'TEMPLATE_ISSUE'
  | 'BUSINESS_RULE_FAILURE'
  | 'TECHNICAL_PROCESSING_FAILURE'
  | 'INVALID_TRADE_DATA'
  | 'PROCESSING_DELAY'
  | 'CURRENCY_AMOUNT_DISCREPANCY'
  | 'DOCUMENTATION_ISSUE'
  | 'COMPLIANCE_REVIEW'
  | 'WORKFLOW_INCONSISTENCY'
  | 'COUNTERPARTY_MATCHING_DISPUTE';

export type WorkItemStatus =
  | 'OPEN'
  | 'IN_PROGRESS'
  | 'PENDING_APPROVAL'
  | 'RESOLVED'
  | 'CLOSED';

export type ReplayStatus =
  | 'PENDING'
  | 'IN_PROGRESS'
  | 'SUCCESS'
  | 'FAILED'
  | 'DEAD_LETTER';

export type ProductType =
  | 'EQUITY_OPTION'
  | 'EQUITY_SWAP'
  | 'INTEREST_RATE_SWAP'
  | 'CREDIT_DEFAULT_SWAP'
  | 'TOTAL_RETURN_SWAP'
  | 'FX_OPTION'
  | 'COMMODITY_SWAP';

// ---------- Trade ----------
export interface Party {
  partyRole: string;
  partyId: string;
  partyName?: string;
  referenceStatus: 'RESOLVED' | 'UNRESOLVED' | 'PARTIAL';
}

export interface EnrichmentField {
  fieldName: string;
  value: string;
  source: 'SUPPLIED' | 'DERIVED' | 'DEFAULTED';
  sourceSystem?: string;
  enrichedAt: string;
}

export interface EconomicTerms {
  notionalAmount?: number;
  notionalCurrency?: string;
  buySell?: 'BUY' | 'SELL';
  optionType?: 'CALL' | 'PUT';
  strike?: number;
  underlier?: string;
  premiumAmount?: number;
  premiumCurrency?: string;
  fixedRate?: number;
  floatingRateIndex?: string;
  paymentFrequency?: string;
}

export interface NonEconomicTerms {
  jurisdiction?: string;
  confirmationMethod?: string;
  templateHint?: string;
  governingLaw?: string;
  settlementType?: string;
  businessDayConvention?: string;
}

export interface TimelineEvent {
  eventId: string;
  eventName: string;
  timestamp: string;
  status: 'SUCCESS' | 'ERROR' | 'WARNING' | 'INFO' | 'PENDING';
  description: string;
  correlationId?: string;
}

export interface Trade {
  tradeId: string;
  sourceTradeId: string;
  messageId: string;
  correlationId: string;
  productType: ProductType;
  lifecycleEventType: string;
  schemaVersion: string;
  tradeDate: string;
  effectiveDate: string;
  maturityDate: string;
  createdAt: string;
  updatedAt: string;
  processingStatus: ProcessingStatus;
  confirmationStatus: ConfirmationStatus;
  parties: Party[];
  economicTerms: EconomicTerms;
  nonEconomicTerms: NonEconomicTerms;
  enrichmentDetails: EnrichmentField[];
  enrichmentNotes?: string[];
  processingTimeline: TimelineEvent[];
  relatedExceptionIds: string[];
  confirmationId?: string;
  rawMessage?: Record<string, unknown>;
  normalizedMessage?: Record<string, unknown>;
}

// ---------- Exception ----------
export interface Exception {
  exceptionId: string;
  tradeId: string;
  category: ExceptionCategory;
  rootCause: string;
  subcategory?: string;
  priority: Priority;
  status: ExceptionStatus;
  assignedOwnerQueue: string;
  recommendation?: string;
  createdAt: string;
  updatedAt: string;
  resolvedAt?: string;
  workItemId?: string;
  replayEligible: boolean;
  notes?: string;
  auditTrail?: TimelineEvent[];
}

// ---------- Confirmation ----------
export interface Confirmation {
  swiftMessage?: string;
  content?: string;
  confirmationId: string;
  tradeId: string;
  productType: ProductType;
  counterparty: string;
  templateUsed: string;
  generatedAt: string;
  status: ConfirmationStatus;
  confirmationRef: string;
  tradeDate: string;
  economicTerms: EconomicTerms;
  nonEconomicTerms: NonEconomicTerms;
  parties: Party[];
}

// ---------- Work Item ----------
export interface WorkItem {
  workItemId: string;
  exceptionId: string;
  tradeId: string;
  title: string;
  description: string;
  category: ExceptionCategory;
  priority: Priority;
  status: WorkItemStatus;
  assignedTo: string;
  assignedQueue: string;
  createdAt: string;
  updatedAt: string;
  dueDate?: string;
  resolvedAt?: string;
  resolution?: string;
  comments?: WorkItemComment[];
}

export interface WorkItemComment {
  commentId: string;
  author: string;
  content: string;
  timestamp: string;
}

// ---------- Replay / DLQ ----------
export interface DLQMessage {
  messageId: string;
  originalTradeId: string;
  topic: string;
  partition: number;
  offset: number;
  failureReason: string;
  failedAt: string;
  retryCount: number;
  status: ReplayStatus;
  lastReplayAttempt?: string;
  deadLetterAt?: string;
}

// ---------- Audit ----------
export interface AuditEntry {
  auditId: string;
  entityType: 'TRADE' | 'EXCEPTION' | 'WORK_ITEM' | 'CONFIRMATION' | 'DLQ_MESSAGE';
  entityId: string;
  action: string;
  performedBy: string;
  timestamp: string;
  before?: Record<string, unknown>;
  after?: Record<string, unknown>;
  description: string;
}

// ---------- Dashboard ----------
export interface DashboardKPIs {
  totalTradesProcessed: number;
  successfullyConfirmed: number;
  openExceptions: number;
  pendingManualReviews: number;
  dlqMessageCount: number;
  stpRate: number;
  stpSuccessCount: number;
  stpFailureCount: number;
}

export interface ProcessingStageCount {
  stage: string;
  label: string;
  count: number;
  status: 'normal' | 'success' | 'error' | 'warning';
}

export interface ExceptionCategoryCount {
  category: ExceptionCategory;
  label: string;
  count: number;
}

export interface ExceptionAgeingBucket {
  bucket: string;
  label: string;
  count: number;
  maxHours: number;
}

export interface SystemMetric {
  name: string;
  value: string | number;
  unit?: string;
  status: 'healthy' | 'degraded' | 'down';
}

// ---------- Pagination ----------
export interface PagedResult<T> {
  content: T[];
  totalElements: number;
  totalPages: number;
  currentPage: number;
  pageSize: number;
}

// ---------- Filter State ----------
export interface TradeFilters {
  search?: string;
  productType?: string;
  processingStatus?: string;
  confirmationStatus?: string;
  tradeDateFrom?: string;
  tradeDateTo?: string;
}

export interface ExceptionFilters {
  search?: string;
  category?: string;
  priority?: string;
  status?: string;
  assignedQueue?: string;
  replayEligible?: string;
  ageing?: string;
}

export interface ConfirmationFilters {
  search?: string;
  productType?: string;
  status?: string;
  dateFrom?: string;
  dateTo?: string;
}

export interface WorkItemFilters {
  search?: string;
  status?: string;
  priority?: string;
  assignedQueue?: string;
}

export interface DLQFilters {
  search?: string;
  status?: string;
  topic?: string;
}

export interface AuditFilters {
  search?: string;
  entityType?: string;
  action?: string;
  dateFrom?: string;
  dateTo?: string;
}
