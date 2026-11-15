// ============================================================
// API SERVICE LAYER
// Centralised backend/demo API adapter. Backend failures never mutate demo data.
// ============================================================
import type {
  Trade, Exception, Confirmation, WorkItem, DLQMessage,
  AuditEntry, DashboardKPIs, ProcessingStageCount,
  ExceptionCategoryCount, ExceptionAgeingBucket, SystemMetric,
  PagedResult, TradeFilters, ExceptionFilters,
  ConfirmationFilters, WorkItemFilters, DLQFilters, AuditFilters,
} from '../types';
import {
  mockTrades, mockExceptions, mockConfirmations,
  mockWorkItems, mockDLQMessages, mockAuditEntries,
  mockKPIs, mockProcessingStages, mockExceptionCategories,
  mockAgeingBuckets, mockSystemMetrics,
} from '../mock/mockData';

// ── Config ──────────────────────────────────────────────────
import { IS_MOCK_MODE, mutate, client, apiError } from './apiClient';
import { backend } from './backendApi';
import {replayApi,tradeId} from './replayApi';
export { IS_MOCK_MODE } from './apiClient';


const MOCK_DELAY_MS = 350;

async function delay(ms = MOCK_DELAY_MS): Promise<void> {
  return new Promise(res => setTimeout(res, ms));
}

// ── Pagination helper ────────────────────────────────────────
function paginate<T>(items: T[], page: number, size: number): PagedResult<T> {
  const start = page * size;
  const content = items.slice(start, start + size);
  return {
    content,
    totalElements: items.length,
    totalPages: Math.ceil(items.length / size),
    currentPage: page,
    pageSize: size,
  };
}

// ── Dashboard ────────────────────────────────────────────────
export const dashboardApi = {
  async getKPIs(): Promise<DashboardKPIs> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return backend.kpis();
    return { ...mockKPIs };
  },

  async getProcessingStages(): Promise<ProcessingStageCount[]> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return backend.stages();
    return [...mockProcessingStages];
  },

  async getExceptionCategories(): Promise<ExceptionCategoryCount[]> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return backend.categories();
    return [...mockExceptionCategories];
  },

  async getExceptionAgeing(): Promise<ExceptionAgeingBucket[]> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return backend.ageing();
    return [...mockAgeingBuckets];
  },

  async getSystemMetrics(): Promise<SystemMetric[]> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return backend.metrics();
    return [...mockSystemMetrics];
  },
};

// ── Trades ───────────────────────────────────────────────────
export const tradeApi = {
  async submitTrade(request: unknown): Promise<void> {
    if (IS_MOCK_MODE) throw new Error('Trade submission requires backend mode.');
    await mutate('/trades', 'post', request);
  },
  async getTrades(
    filters: TradeFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<Trade>> {
    if (IS_MOCK_MODE) await delay();

    if (!IS_MOCK_MODE && size <= 200) return backend.tradePage(filters,page,size);
    let data = IS_MOCK_MODE ? [...mockTrades] : await backend.trades();
    if (filters.search) {
      const q = filters.search.toLowerCase();
      data = data.filter(t =>
        t.tradeId.toLowerCase().includes(q) ||
        t.sourceTradeId.toLowerCase().includes(q)
      );
    }
    if (filters.tradeDateFrom) data = data.filter(t => t.tradeDate >= filters.tradeDateFrom!);
    if (filters.tradeDateTo) data = data.filter(t => t.tradeDate <= filters.tradeDateTo!);
    if (filters.productType) data = data.filter(t => t.productType === filters.productType);
    if (filters.processingStatus) data = data.filter(t => t.processingStatus === filters.processingStatus);
    if (filters.confirmationStatus) data = data.filter(t => t.confirmationStatus === filters.confirmationStatus);
    return paginate(data, page, size);
  },

  async getTradeById(tradeId: string): Promise<Trade | null> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return backend.trade(tradeId);
    return mockTrades.find(t => t.tradeId === tradeId) ?? null;
  },

  async getTradeProcessingStatus(tradeId: string): Promise<Trade[]> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return (await backend.trades()).filter(t => tradeId === 'ALL' || t.tradeId === tradeId);
    return mockTrades.filter(t => t.tradeId === tradeId || tradeId === 'ALL');
  },
};

// ── Exceptions ───────────────────────────────────────────────
export const exceptionApi = {
  async getExceptions(
    filters: ExceptionFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<Exception>> {
    if (IS_MOCK_MODE) await delay();

    let data = IS_MOCK_MODE ? [...mockExceptions] : await backend.exceptions();
    if (filters.search) {
      const q = filters.search.toLowerCase();
      data = data.filter(e =>
        e.exceptionId.toLowerCase().includes(q) ||
        e.tradeId.toLowerCase().includes(q) ||
        e.rootCause.toLowerCase().includes(q)
      );
    }
    if (filters.category) data = data.filter(e => e.category === filters.category);
    if (filters.priority) data = data.filter(e => e.priority === filters.priority);
    if (filters.status) data = data.filter(e => e.status === filters.status);
    if (filters.assignedQueue) data = data.filter(e => e.assignedOwnerQueue === filters.assignedQueue);
    if (filters.replayEligible === 'true') data = data.filter(e => e.replayEligible);
    if (filters.replayEligible === 'false') data = data.filter(e => !e.replayEligible);
    return paginate(data, page, size);
  },

  async getExceptionById(exceptionId: string): Promise<Exception | null> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return (await backend.exceptions(exceptionId)).find(e => e.exceptionId === exceptionId) ?? null;
    return mockExceptions.find(e => e.exceptionId === exceptionId) ?? null;
  },

  async getManualReviewQueue(
    filters: ExceptionFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<Exception>> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) {
      const all = await exceptionApi.getExceptions({...filters, status: ''}, 0, Number.MAX_SAFE_INTEGER);
      return paginate(all.content.filter(e => ['OPEN','IN_PROGRESS'].includes(e.status)), page, size);
    }
    const combined: ExceptionFilters = { ...filters, status: 'PENDING_REVIEW' };
    return exceptionApi.getExceptions(combined, page, size);
  },

  async updateExceptionStatus(exceptionId: string, status: string, notes?: string): Promise<void> {
    await delay(500);
    if (!IS_MOCK_MODE) return mutate('/exceptions/' + encodeURIComponent(exceptionId) + '/status', 'put', {status, notes});
    // In mock mode: update in place
    const ex = mockExceptions.find(e => e.exceptionId === exceptionId);
    if (ex) {
      (ex as unknown as Record<string, unknown>)['status'] = status;
      if (notes) (ex as unknown as Record<string, unknown>)['notes'] = notes;
    }
  },
};

// ── Confirmations ─────────────────────────────────────────────
export const confirmationApi = {
  async downloadDocument(confirmationId: string): Promise<{ blob: Blob; filename: string }> {
    if (IS_MOCK_MODE) throw new Error('PDF download requires backend mode and a saved confirmation.');
    try {
      const response = await client.get<Blob>('/confirmations/' + encodeURIComponent(confirmationId) + '/document', {
        responseType: 'blob',
      });
      if (!(response.data instanceof Blob) || !response.data.type.toLowerCase().startsWith('application/pdf')
          || await response.data.slice(0, 5).text() !== '%PDF-') {
        throw new Error('The backend did not return a valid PDF document.');
      }
      return { blob: response.data, filename: 'confirmation-' + confirmationId.replace(/[^A-Za-z0-9._-]/g, '_') + '.pdf' };
    } catch (error) {
      // Axios receives JSON error responses as blobs when downloading binary data.
      const failure = error as { response?: { data?: unknown } };
      if (failure.response?.data instanceof Blob) {
        const message = await failure.response.data.text();
        try {
          const body = JSON.parse(message) as { message?: string };
          if (body.message) throw new Error(body.message);
        } catch (parsed) {
          if (parsed instanceof Error && !(parsed instanceof SyntaxError)) throw parsed;
        }
      }
      throw new Error(apiError(error));
    }
  },

  async getConfirmations(
    filters: ConfirmationFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<Confirmation>> {
    if (IS_MOCK_MODE) await delay();

    let data = IS_MOCK_MODE ? [...mockConfirmations] : await backend.confirmations();
    if (filters.search) {
      const q = filters.search.toLowerCase();
      data = data.filter(c =>
        c.confirmationId.toLowerCase().includes(q) ||
        c.tradeId.toLowerCase().includes(q) ||
        c.counterparty.toLowerCase().includes(q)
      );
    }
    if (filters.dateFrom) data = data.filter(c => c.generatedAt.slice(0,10) >= filters.dateFrom!);
    if (filters.dateTo) data = data.filter(c => c.generatedAt.slice(0,10) <= filters.dateTo!);
    if (filters.productType) data = data.filter(c => c.productType === filters.productType);
    if (filters.status) data = data.filter(c => c.status === filters.status);
    return paginate(data, page, size);
  },

  async getConfirmationById(confirmationId: string): Promise<Confirmation | null> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return (await backend.confirmations(confirmationId)).find(e => e.confirmationId === confirmationId) ?? null;
    return mockConfirmations.find(c => c.confirmationId === confirmationId) ?? null;
  },
};

// ── Work Items ────────────────────────────────────────────────
export const workItemApi = {
  async getWorkItems(
    filters: WorkItemFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<WorkItem>> {
    if (IS_MOCK_MODE) await delay();

    let data = IS_MOCK_MODE ? [...mockWorkItems] : await backend.workItems();
    if (filters.search) {
      const q = filters.search.toLowerCase();
      data = data.filter(w =>
        w.workItemId.toLowerCase().includes(q) ||
        w.title.toLowerCase().includes(q) ||
        w.tradeId.toLowerCase().includes(q)
      );
    }
    if (filters.status) data = data.filter(w => w.status === filters.status);
    if (filters.priority) data = data.filter(w => w.priority === filters.priority);
    if (filters.assignedQueue) data = data.filter(w => w.assignedQueue === filters.assignedQueue);
    return paginate(data, page, size);
  },

  async getWorkItemById(workItemId: string): Promise<WorkItem | null> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) return (await backend.workItems(workItemId)).find(e => e.workItemId === workItemId) ?? null;
    return mockWorkItems.find(w => w.workItemId === workItemId) ?? null;
  },

  async addComment(workItemId: string, content: string, author: string): Promise<void> {
    await delay(400);
    if (!IS_MOCK_MODE) return mutate('/work-items/' + encodeURIComponent(workItemId) + '/comments', 'post', {content, author});
    const wi = mockWorkItems.find(w => w.workItemId === workItemId);
    if (wi) {
      wi.comments = wi.comments ?? [];
      wi.comments.push({
        commentId: `CMT-${Date.now()}`,
        author,
        content,
        timestamp: new Date().toISOString(),
      });
    }
  },

  async updateStatus(workItemId: string, status: string, notes?: string): Promise<void> {
    await delay(400);
    if (!IS_MOCK_MODE) return mutate('/work-items/' + encodeURIComponent(workItemId) + '/status', 'put', {status, notes});
    const wi = mockWorkItems.find(w => w.workItemId === workItemId);
    if (wi) {
      wi.status = status as WorkItem['status'];
      wi.updatedAt = new Date().toISOString();
      if (notes !== undefined) wi.resolution = notes;
    }
  },
};

// ── DLQ / Replay ─────────────────────────────────────────────
export const dlqApi = {
  async getDLQMessages(
    filters: DLQFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<DLQMessage>> {
    if (IS_MOCK_MODE) await delay();
    if (!IS_MOCK_MODE) {
      const statuses:Record<string,string> = {PENDING:'REPLAYABLE',IN_PROGRESS:'IN_FLIGHT',
        SUCCESS:'ALREADY_SUCCEEDED',FAILED:'MAX_REPLAYS',DEAD_LETTER:'NOT_REPLAYABLE'};
      const result=await replayApi.overview({page,size,search:filters.search,topic:filters.topic,
        status:filters.status?statuses[filters.status]:undefined});
      const content:DLQMessage[]=result.content.map(row=>({
        messageId:row.entry.messageId,originalTradeId:tradeId(row.entry),topic:row.entry.originalTopic,
        partition:row.entry.originalPartition,offset:row.entry.originalOffset,
        failureReason:row.entry.errorMessage,failedAt:row.entry.firstFailureTs||row.entry.observedAt,
        retryCount:row.entry.retryCount,status:({REPLAYABLE:'PENDING',IN_FLIGHT:'IN_PROGRESS',
          ALREADY_SUCCEEDED:'SUCCESS',MAX_REPLAYS:'FAILED',NOT_REPLAYABLE:'DEAD_LETTER',
          NOT_FOUND:'FAILED'} as const)[row.decision],lastReplayAttempt:row.last?.replayedAt,
      }));
      return {content,totalElements:result.totalElements,totalPages:Math.ceil(result.totalElements/size),
        currentPage:page,pageSize:size};
    }
    let data = [...mockDLQMessages];
    if (filters.search) {
      const q = filters.search.toLowerCase();
      data = data.filter(m =>
        m.messageId.toLowerCase().includes(q) ||
        m.originalTradeId.toLowerCase().includes(q) ||
        m.topic.toLowerCase().includes(q)
      );
    }
    if (filters.status) data = data.filter(m => m.status === filters.status);
    if (filters.topic) data = data.filter(m => m.topic === filters.topic);
    return paginate(data, page, size);
  },

  async replayMessage(messageId: string): Promise<{ success: boolean; message: string }> {
    if (!IS_MOCK_MODE) {
      await replayApi.replay(messageId);
      return {success:true,message:'Replay published to Kafka for processing.'};
    }
    await delay(800);
    const msg = mockDLQMessages.find(m => m.messageId === messageId);
    if (msg) {
      msg.status = 'IN_PROGRESS';
      msg.lastReplayAttempt = new Date().toISOString();
      // Simulate async resolution
      setTimeout(() => { if (msg) msg.status = 'SUCCESS'; }, 3000);
    }
    return { success: true, message: `Replay initiated for message ${messageId}.` };
  },

  async replayAll(): Promise<{ success: boolean; count: number }> {
    if (!IS_MOCK_MODE) throw new Error('Select specific messages and use batch replay.');
    await delay(1000);
    let count = 0;
    mockDLQMessages.forEach(m => {
      if (m.status === 'PENDING' || m.status === 'DEAD_LETTER') {
        m.status = 'IN_PROGRESS';
        count++;
      }
    });
    return { success: true, count };
  },
};

// ── Audit ─────────────────────────────────────────────────────
export const auditApi = {
  async getAuditTrail(
    filters: AuditFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<AuditEntry>> {
    if (IS_MOCK_MODE) await delay();

    let data = IS_MOCK_MODE ? [...mockAuditEntries] : await backend.audit();
    if (filters.search) {
      const q = filters.search.toLowerCase();
      data = data.filter(a =>
        a.entityId.toLowerCase().includes(q) ||
        a.description.toLowerCase().includes(q) ||
        a.performedBy.toLowerCase().includes(q)
      );
    }
    if (filters.dateFrom) data = data.filter(a => a.timestamp.slice(0,10) >= filters.dateFrom!);
    if (filters.dateTo) data = data.filter(a => a.timestamp.slice(0,10) <= filters.dateTo!);
    if (filters.entityType) data = data.filter(a => a.entityType === filters.entityType);
    if (filters.action) data = data.filter(a => a.action === filters.action);
    return paginate(data, page, size);
  },
};
