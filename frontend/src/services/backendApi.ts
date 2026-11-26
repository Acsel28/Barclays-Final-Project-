import { formatSwiftConfirmation } from '../utils/format';
import type { Trade, Exception, Confirmation, WorkItem, AuditEntry, TimelineEvent, Party,
  EconomicTerms, NonEconomicTerms, DashboardKPIs, ProcessingStageCount, TradeFilters, PagedResult,
  ExceptionCategoryCount, ExceptionAgeingBucket, SystemMetric } from '../types';
import { get,client } from './apiClient';
interface TradeDocument {
  tradeId: string; sourceSystemTradeId?: string; messageId?: string; correlationId?: string;
  schemaVersion?: string; productType: Trade['productType'];
  status: 'RECEIVED' | 'ENRICHED' | 'STP_APPROVED' | 'CONFIRMED' | 'EXCEPTION';
  receivedAt: string; updatedAt: string; enrichmentNotes?: string[];
  tradeDetails?: { tradeDate?: string; effectiveDate?: string; maturityDate?: string;
    parties?: Pick<Party, 'partyRole' | 'partyId'>[]; economics?: EconomicTerms; nonEconomicTerms?: NonEconomicTerms };
}
interface ExceptionDocument {
  exceptionId: string; tradeId: string; category: Exception['category'] | 'MISSING_STATIC_REFERENCE_DATA';
  subCategory?: string; description?: string; ownerQueue?: string; recommendedAction?: string;
  priority: Exception['priority']; status: Exception['status']; createdAt: string;
  updatedAt?: string; resolvedAt?: string; notes?: string;
}
interface WorkDocument {
  workItemId: string; exceptionId: string; tradeId: string; title: string; ownerQueue?: string;
  priority: WorkItem['priority']; status: WorkItem['status']; createdAt: string;
  updatedAt?: string; assignedTo?: string; dueDate?: string; resolvedAt?: string; resolution?: string;
  comments?: WorkItem['comments'];
}
interface ConfirmationDocument {
  confirmationId: string; tradeId: string; templateId: string;
  status: Confirmation['status']; generatedAt: string; content?: string;
  tradeVersion?: number; contractFinancialDecimals?: Record<string,string>;
  contractTermsSnapshot?: NonNullable<TradeDocument['tradeDetails']> & { productType: Trade['productType']; version?: number };
}
interface AuditDocument {
  auditId: string; tradeId: string; action: string; details: string; performedBy: string; timestamp: string;
  entityId?: string; entityType?: AuditEntry['entityType']; before?: Record<string, unknown>; after?: Record<string, unknown>;
}
const queue = (s?: string) => (s || 'Unassigned').toLowerCase().replace(/_/g, ' ').replace(/\b\w/g, c => c.toUpperCase());
const timeline = (events: AuditDocument[]): TimelineEvent[] => events.slice().sort((a,b) => a.timestamp.localeCompare(b.timestamp)).map(a => ({
  eventId: a.auditId, eventName: a.action.replace(/_/g,' '), timestamp: a.timestamp,
  description: a.details, status: a.action === 'EXCEPTION_CREATED' ? 'WARNING' : 'INFO',
}));
function mapTrade(t: TradeDocument, es: ExceptionDocument[], cs: ConfirmationDocument[], audits: AuditDocument[]): Trade {
  const d = t.tradeDetails; const c = cs.find(c => c.tradeId === t.tradeId);
  const statuses: Record<TradeDocument['status'], Trade['processingStatus']> = {
    RECEIVED: 'RECEIVED', ENRICHED: 'ENRICHED', STP_APPROVED: 'STP_PASSED', CONFIRMED: 'CONFIRMED', EXCEPTION: 'EXCEPTION_CREATED',
  };
  return {
    tradeId: t.tradeId, sourceTradeId: t.sourceSystemTradeId || '', messageId: t.messageId || '',
    correlationId: t.correlationId || '', productType: t.productType, lifecycleEventType: '',
    schemaVersion: t.schemaVersion || '', tradeDate: d?.tradeDate || '', effectiveDate: d?.effectiveDate || '',
    maturityDate: d?.maturityDate || '', createdAt: t.receivedAt, updatedAt: t.updatedAt,
    processingStatus: statuses[t.status], confirmationStatus: c?.status || 'PENDING',
    parties: (d?.parties || []).map(p => ({...p, referenceStatus: 'UNRESOLVED'})),
    economicTerms: d?.economics || {}, nonEconomicTerms: d?.nonEconomicTerms || {},
    enrichmentDetails: [], enrichmentNotes: t.enrichmentNotes || [], processingTimeline: timeline(audits.filter(a => a.tradeId === t.tradeId)),
    relatedExceptionIds: es.filter(e => e.tradeId === t.tradeId).map(e => e.exceptionId), confirmationId: c?.confirmationId,
  };
}
export const backend = {
  async tradePage(filters:TradeFilters,page:number,size:number):Promise<PagedResult<Trade>> {
    const params=new URLSearchParams({page:String(page),size:String(size)});
    Object.entries(filters).forEach(([key,value])=>{if(value)params.set(key,value);});
    const [result,es,cs,as]=await Promise.all([
      get<PagedResult<TradeDocument>>('/trades?'+params),get<ExceptionDocument[]>('/exceptions'),
      get<ConfirmationDocument[]>('/confirmations'),get<AuditDocument[]>('/audit'),
    ]);
    return {...result,content:result.content.map(t=>mapTrade(t,es,cs,as))};
  },
  async trades(): Promise<Trade[]> {
    const [ts,es,cs,as] = await Promise.all([get<TradeDocument[]>('/trades'),get<ExceptionDocument[]>('/exceptions'),get<ConfirmationDocument[]>('/confirmations'),get<AuditDocument[]>('/audit')]);
    return ts.map(t => mapTrade(t,es,cs,as)).sort((a,b) => b.updatedAt.localeCompare(a.updatedAt));
  },
  async trade(id: string): Promise<Trade> {
    const [t,es,cs,as] = await Promise.all([get<TradeDocument>('/trades/'+encodeURIComponent(id)),get<ExceptionDocument[]>('/exceptions'),get<ConfirmationDocument[]>('/confirmations'),get<AuditDocument[]>('/audit/'+encodeURIComponent(id))]);
    return mapTrade(t,es,cs,as);
  },
  async exceptions(id?: string): Promise<Exception[]> {
    const [es,ws,as] = await Promise.all([id ? get<ExceptionDocument>('/exceptions/'+encodeURIComponent(id)).then(e=>[e]) : get<ExceptionDocument[]>('/exceptions'),get<WorkDocument[]>('/work-items'),get<AuditDocument[]>('/audit')]);
    return es.map(e => ({
      exceptionId: e.exceptionId, tradeId: e.tradeId,
      category: e.category === 'MISSING_STATIC_REFERENCE_DATA' ? 'MISSING_STATIC_DATA' as const : e.category,
      subcategory: e.subCategory, rootCause: e.description || '', priority: e.priority, status: e.status,
      assignedOwnerQueue: queue(e.ownerQueue), recommendation: e.recommendedAction, createdAt: e.createdAt,
      updatedAt: e.updatedAt || e.createdAt, resolvedAt: e.resolvedAt, notes: e.notes, replayEligible: false,
      workItemId: ws.find(w => w.exceptionId === e.exceptionId)?.workItemId,
      auditTrail: timeline(as.filter(a => a.entityId === e.exceptionId || (a.tradeId === e.tradeId && a.action === 'EXCEPTION_CREATED'))),
    })).sort((a,b) => b.createdAt.localeCompare(a.createdAt));
  },
  async confirmations(id?: string): Promise<Confirmation[]> {
    const [cs,ts] = await Promise.all([id ? get<ConfirmationDocument>('/confirmations/'+encodeURIComponent(id)).then(c=>[c]) : get<ConfirmationDocument[]>('/confirmations'),get<TradeDocument[]>('/trades')]);
    return cs.map(c => {
      const t = ts.find(t => t.tradeId === c.tradeId);
      const preview: Confirmation = {confirmationId: c.confirmationId, tradeId: c.tradeId, productType: t?.productType || 'FX_OPTION',
        counterparty: t?.tradeDetails?.parties?.find(p => p.partyRole === 'COUNTERPARTY')?.partyId || 'Unavailable',
        templateUsed: c.templateId, generatedAt: c.generatedAt, status: c.status, confirmationRef: c.confirmationId,
        tradeDate: t?.tradeDetails?.tradeDate || '', economicTerms: t?.tradeDetails?.economics || {},
        nonEconomicTerms: t?.tradeDetails?.nonEconomicTerms || {},
        parties: (t?.tradeDetails?.parties || []).map(p => ({...p, referenceStatus: 'UNRESOLVED' as const})), content: c.content};
      // Preserve the existing preview; the added message uses this confirmation's immutable snapshot.
      const terms = c.contractTermsSnapshot ?? t?.tradeDetails;
      return {...preview, swiftMessage: id ? formatSwiftConfirmation({...preview,
        productType: c.contractTermsSnapshot?.productType ?? preview.productType,
        tradeVersion: c.tradeVersion ?? c.contractTermsSnapshot?.version,
        tradeDate: terms?.tradeDate ?? '', effectiveDate: terms?.effectiveDate, maturityDate: terms?.maturityDate,
        parties: (terms?.parties ?? []).map(p => ({...p, referenceStatus: 'UNRESOLVED' as const})),
        economicTerms: terms?.economics ?? {}, nonEconomicTerms: terms?.nonEconomicTerms ?? {},
      }, c.contractFinancialDecimals) : undefined};
    });
  },
  async workItems(id?: string): Promise<WorkItem[]> {
    const [ws,es] = await Promise.all([id ? get<WorkDocument>('/work-items/'+encodeURIComponent(id)).then(w=>[w]) : get<WorkDocument[]>('/work-items'),get<ExceptionDocument[]>('/exceptions')]);
    return ws.map(w => {
      const e = es.find(e => e.exceptionId === w.exceptionId);
      return {...w, description: e?.description || '', category: e?.category === 'MISSING_STATIC_REFERENCE_DATA' ? 'MISSING_STATIC_DATA' as const : e?.category || 'BUSINESS_RULE_FAILURE',
        assignedTo: w.assignedTo || 'Unassigned', assignedQueue: queue(w.ownerQueue), updatedAt: w.updatedAt || w.createdAt, comments: w.comments || []};
    });
  },
  async audit(): Promise<AuditEntry[]> {
    return (await get<AuditDocument[]>('/audit')).map(a => ({
      auditId: a.auditId, entityType: a.entityType || 'TRADE', entityId: a.entityId || a.tradeId,
      action: a.action, performedBy: a.performedBy, timestamp: a.timestamp, description: a.details, before: a.before, after: a.after,
    })).sort((a,b) => b.timestamp.localeCompare(a.timestamp));
  },
  async kpis(): Promise<DashboardKPIs> {
    const [s,es] = await Promise.all([get<{totalTrades: number; confirmedTrades: number; exceptionTrades: number; stpRate: number}>('/dashboard/summary'),backend.exceptions()]);
    return {totalTradesProcessed: s.totalTrades, successfullyConfirmed: s.confirmedTrades,
      openExceptions: es.filter(e => !['RESOLVED','CLOSED'].includes(e.status)).length,
      pendingManualReviews: es.filter(e => ['OPEN','IN_PROGRESS'].includes(e.status)).length,
      dlqMessageCount: 0, stpRate: s.stpRate, stpSuccessCount: s.confirmedTrades, stpFailureCount: s.exceptionTrades};
  },
  async stages(): Promise<ProcessingStageCount[]> {
    const ts = await backend.trades();
    return ['RECEIVED','ENRICHED','STP_PASSED','CONFIRMED','EXCEPTION_CREATED'].map(stage => ({
      stage, label: stage.replace(/_/g,' '), count: ts.filter(t => t.processingStatus === stage).length,
      status: stage === 'EXCEPTION_CREATED' ? 'error' : stage === 'CONFIRMED' ? 'success' : 'normal',
    }));
  },
  async categories(): Promise<ExceptionCategoryCount[]> {
    const es = await backend.exceptions();
    const categories: Exception['category'][] = ['MISSING_ECONOMIC_DATA','MISSING_STATIC_DATA','TEMPLATE_ISSUE','BUSINESS_RULE_FAILURE','TECHNICAL_PROCESSING_FAILURE','COUNTERPARTY_MATCHING_DISPUTE','INVALID_TRADE_DATA','PROCESSING_DELAY','CURRENCY_AMOUNT_DISCREPANCY','DOCUMENTATION_ISSUE','COMPLIANCE_REVIEW','WORKFLOW_INCONSISTENCY'];
    return categories.map(category => ({category, label: category.replace(/_/g,' '), count: es.filter(e => e.category === category).length}));
  },
  async ageing(): Promise<ExceptionAgeingBucket[]> {
    const es = (await backend.exceptions()).filter(e => !['RESOLVED','CLOSED'].includes(e.status));
    return [24,48,120,Infinity].map((maxHours,i,limits) => ({
      bucket: String(i), label: ['< 24h','1-2 days','3-5 days','> 5 days'][i], maxHours,
      count: es.filter(e => {const h = Math.max(0,(Date.now()-Date.parse(e.createdAt))/3600000); return h >= (limits[i-1] || 0) && h < maxHours;}).length,
    }));
  },
  async metrics(): Promise<SystemMetric[]> {
    try {
      // This existing application endpoint returns only flags used here; never render its raw response.
      const {data} = await client.get<{application?:string;database?:string}>('/health/couchdb',{timeout:5000});
      return [
        {name:'Backend API',value:data.application==='UP'?'Reachable':'Unavailable',status:data.application==='UP'?'healthy':'degraded'},
        {name:'CouchDB',value:data.database==='UP'?'UP':'Unavailable',status:data.database==='UP'?'healthy':'degraded'},
      ];
    } catch {
      return ['Backend API','CouchDB'].map(name=>({name,value:'Unavailable',status:'degraded' as const}));
    }
  },
};
