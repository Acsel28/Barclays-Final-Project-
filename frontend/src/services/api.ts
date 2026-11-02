// ============================================================
// API SERVICE LAYER
// Centralised mock API adapter.
// To switch to real backend: replace the mock implementations
// with axios calls to the actual Spring Boot endpoints.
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
export const IS_MOCK_MODE = true;
const API_BASE_URL = '/api/v1'; // used when IS_MOCK_MODE = false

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
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/dashboard/kpis`);
      return res.json();
    }
    return { ...mockKPIs };
  },

  async getProcessingStages(): Promise<ProcessingStageCount[]> {
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/dashboard/processing-stages`);
      return res.json();
    }
    return [...mockProcessingStages];
  },

  async getExceptionCategories(): Promise<ExceptionCategoryCount[]> {
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/dashboard/exception-categories`);
      return res.json();
    }
    return [...mockExceptionCategories];
  },

  async getExceptionAgeing(): Promise<ExceptionAgeingBucket[]> {
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/dashboard/exception-ageing`);
      return res.json();
    }
    return [...mockAgeingBuckets];
  },

  async getSystemMetrics(): Promise<SystemMetric[]> {
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/dashboard/system-metrics`);
      return res.json();
    }
    return [...mockSystemMetrics];
  },
};

// ── Trades ───────────────────────────────────────────────────
export const tradeApi = {
  async getTrades(
    filters: TradeFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<Trade>> {
    await delay();
    if (!IS_MOCK_MODE) {
      const params = new URLSearchParams({ page: String(page), size: String(size), ...filters as Record<string, string> });
      const res = await fetch(`${API_BASE_URL}/trades?${params}`);
      return res.json();
    }
    let data = [...mockTrades];
    if (filters.search) {
      const q = filters.search.toLowerCase();
      data = data.filter(t =>
        t.tradeId.toLowerCase().includes(q) ||
        t.sourceTradeId.toLowerCase().includes(q)
      );
    }
    if (filters.productType) data = data.filter(t => t.productType === filters.productType);
    if (filters.processingStatus) data = data.filter(t => t.processingStatus === filters.processingStatus);
    if (filters.confirmationStatus) data = data.filter(t => t.confirmationStatus === filters.confirmationStatus);
    return paginate(data, page, size);
  },

  async getTradeById(tradeId: string): Promise<Trade | null> {
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/trades/${tradeId}`);
      if (!res.ok) return null;
      return res.json();
    }
    return mockTrades.find(t => t.tradeId === tradeId) ?? null;
  },

  async getTradeProcessingStatus(tradeId: string): Promise<Trade[]> {
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/trades/processing-status`);
      return res.json();
    }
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
    await delay();
    if (!IS_MOCK_MODE) {
      const params = new URLSearchParams({ page: String(page), size: String(size), ...filters as Record<string, string> });
      const res = await fetch(`${API_BASE_URL}/exceptions?${params}`);
      return res.json();
    }
    let data = [...mockExceptions];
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
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/exceptions/${exceptionId}`);
      if (!res.ok) return null;
      return res.json();
    }
    return mockExceptions.find(e => e.exceptionId === exceptionId) ?? null;
  },

  async getManualReviewQueue(
    filters: ExceptionFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<Exception>> {
    await delay();
    const combined: ExceptionFilters = { ...filters, status: 'PENDING_REVIEW' };
    return exceptionApi.getExceptions(combined, page, size);
  },

  async updateExceptionStatus(exceptionId: string, status: string, notes?: string): Promise<void> {
    await delay(500);
    if (!IS_MOCK_MODE) {
      await fetch(`${API_BASE_URL}/exceptions/${exceptionId}/status`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ status, notes }),
      });
    }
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
  async getConfirmations(
    filters: ConfirmationFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<Confirmation>> {
    await delay();
    if (!IS_MOCK_MODE) {
      const params = new URLSearchParams({ page: String(page), size: String(size), ...filters as Record<string, string> });
      const res = await fetch(`${API_BASE_URL}/confirmations?${params}`);
      return res.json();
    }
    let data = [...mockConfirmations];
    if (filters.search) {
      const q = filters.search.toLowerCase();
      data = data.filter(c =>
        c.confirmationId.toLowerCase().includes(q) ||
        c.tradeId.toLowerCase().includes(q) ||
        c.counterparty.toLowerCase().includes(q)
      );
    }
    if (filters.productType) data = data.filter(c => c.productType === filters.productType);
    if (filters.status) data = data.filter(c => c.status === filters.status);
    return paginate(data, page, size);
  },

  async getConfirmationById(confirmationId: string): Promise<Confirmation | null> {
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/confirmations/${confirmationId}`);
      if (!res.ok) return null;
      return res.json();
    }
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
    await delay();
    if (!IS_MOCK_MODE) {
      const params = new URLSearchParams({ page: String(page), size: String(size), ...filters as Record<string, string> });
      const res = await fetch(`${API_BASE_URL}/work-items?${params}`);
      return res.json();
    }
    let data = [...mockWorkItems];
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
    await delay();
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/work-items/${workItemId}`);
      if (!res.ok) return null;
      return res.json();
    }
    return mockWorkItems.find(w => w.workItemId === workItemId) ?? null;
  },

  async addComment(workItemId: string, content: string, author: string): Promise<void> {
    await delay(400);
    if (!IS_MOCK_MODE) {
      await fetch(`${API_BASE_URL}/work-items/${workItemId}/comments`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ content, author }),
      });
    }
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

  async updateStatus(workItemId: string, status: string): Promise<void> {
    await delay(400);
    if (!IS_MOCK_MODE) {
      await fetch(`${API_BASE_URL}/work-items/${workItemId}/status`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ status }),
      });
    }
    const wi = mockWorkItems.find(w => w.workItemId === workItemId);
    if (wi) (wi as unknown as Record<string, unknown>)['status'] = status;
  },
};

// ── DLQ / Replay ─────────────────────────────────────────────
export const dlqApi = {
  async getDLQMessages(
    filters: DLQFilters = {},
    page = 0,
    size = 20
  ): Promise<PagedResult<DLQMessage>> {
    await delay();
    if (!IS_MOCK_MODE) {
      const params = new URLSearchParams({ page: String(page), size: String(size), ...filters as Record<string, string> });
      const res = await fetch(`${API_BASE_URL}/dlq?${params}`);
      return res.json();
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
    await delay(800);
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/dlq/${messageId}/replay`, { method: 'POST' });
      return res.json();
    }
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
    await delay(1000);
    if (!IS_MOCK_MODE) {
      const res = await fetch(`${API_BASE_URL}/dlq/replay-all`, { method: 'POST' });
      return res.json();
    }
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
    await delay();
    if (!IS_MOCK_MODE) {
      const params = new URLSearchParams({ page: String(page), size: String(size), ...filters as Record<string, string> });
      const res = await fetch(`${API_BASE_URL}/audit?${params}`);
      return res.json();
    }
    let data = [...mockAuditEntries];
    if (filters.search) {
      const q = filters.search.toLowerCase();
      data = data.filter(a =>
        a.entityId.toLowerCase().includes(q) ||
        a.description.toLowerCase().includes(q) ||
        a.performedBy.toLowerCase().includes(q)
      );
    }
    if (filters.entityType) data = data.filter(a => a.entityType === filters.entityType);
    if (filters.action) data = data.filter(a => a.action === filters.action);
    return paginate(data, page, size);
  },
};
