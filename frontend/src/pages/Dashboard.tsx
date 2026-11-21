import {replayApi} from '../services/replayApi';
import {SmartRecommendations} from '../components/analytics/TradeIntelligence';
import React, { useEffect, useState, useCallback, useRef } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer,
  PieChart, Pie, Cell, Legend,
} from 'recharts';
import {
  dashboardApi, tradeApi, exceptionApi, IS_MOCK_MODE,
} from '../services/api';
import type {
  DashboardKPIs, ProcessingStageCount, ExceptionCategoryCount,
  ExceptionAgeingBucket, SystemMetric, Trade, Exception,
} from '../types';
import { LoadingState, ErrorState } from '../components/shared/States';
import {
  formatNumber, formatPercent, formatDateTime,
  processingStatusBadgeClass, processingStatusLabel,
  confirmationStatusBadgeClass, confirmationStatusLabel,
  exceptionStatusBadgeClass, exceptionStatusLabel,
  priorityBadgeClass, priorityLabel,
  categoryLabel, formatRelativeTime, ageingLabel,
} from '../utils/format';

// ── Colours ──────────────────────────────────────────────────
const CATEGORY_COLORS = [
  '#1E4D78', '#245B83', '#2D7DB3', '#5BA4D4',
  '#8EC5E6', '#B6D9F0',
];

const AGEING_COLORS = ['#2E7D52', '#1D4ED8', '#B45309', '#B91C1C'];

// ── KPI Card ─────────────────────────────────────────────────
interface KPICardProps {
  label: string;
  value: string | number;
  description: string;
  variant?: 'default' | 'success' | 'warning' | 'error' | 'info';
  icon: React.ReactNode;
  onClick?: () => void;
}

const KPICard: React.FC<KPICardProps> = ({ label, value, description, variant = 'default', icon, onClick }) => (
  <div
    className={`kpi-card${variant !== 'default' ? ' ' + variant : ''}`}
    onClick={onClick}
    role={onClick ? 'button' : undefined}
    tabIndex={onClick ? 0 : undefined}
    onKeyDown={onClick ? e => e.key === 'Enter' && onClick() : undefined}
    style={{ cursor: onClick ? 'pointer' : 'default' }}
    id={`kpi-${label.replace(/\s+/g, '-').toLowerCase()}`}
  >
    <div className="kpi-icon">{icon}</div>
    <div className="kpi-label">{label}</div>
    <div className="kpi-value">{typeof value === 'number' ? formatNumber(value) : value}</div>
    <div className="kpi-description">{description}</div>
  </div>
);

// ── Process Flow ──────────────────────────────────────────────
const ProcessFlow: React.FC<{ stages: ProcessingStageCount[] }> = ({ stages }) => (
  <div className="process-flow">
    {stages.map((stage, i) => (
      <React.Fragment key={stage.stage}>
        <div className="process-stage">
          <div className={`process-stage-box ${stage.status}`}>
            {stage.label}
          </div>
          <div className="process-stage-count">{formatNumber(stage.count)}</div>
        </div>
        {i < stages.length - 1 && <div className="process-connector" />}
      </React.Fragment>
    ))}
  </div>
);

// ── Custom Tooltip ────────────────────────────────────────────
interface TooltipProps {
  active?: boolean;
  payload?: { value: number; name: string }[];
  label?: string;
}

const ChartTooltip: React.FC<TooltipProps> = ({ active, payload, label }) => {
  if (!active || !payload?.length) return null;
  return (
    <div style={{
      background: 'white', border: '1px solid var(--color-border)', borderRadius: 5,
      padding: '8px 12px', fontSize: 12, boxShadow: 'var(--shadow-md)',
    }}>
      {label && <div style={{ fontWeight: 600, marginBottom: 4, color: 'var(--color-text-primary)' }}>{label}</div>}
      {payload.map(p => (
        <div key={p.name} style={{ color: 'var(--color-text-secondary)' }}>
          {p.name}: <strong style={{ color: 'var(--color-text-primary)' }}>{formatNumber(p.value)}</strong>
        </div>
      ))}
    </div>
  );
};

// ── Recent Exceptions Table ───────────────────────────────────
const RecentExceptions: React.FC<{ items: Exception[]; onOpen: (id: string) => void }> = ({ items, onOpen }) => (
  <div className="table-container">
    <table>
      <thead>
        <tr>
          <th>Exception ID</th>
          <th>Trade ID</th>
          <th>Category</th>
          <th>Priority</th>
          <th>Status</th>
          <th>Created</th>
          <th></th>
        </tr>
      </thead>
      <tbody>
        {items.slice(0, 5).map(ex => {
          const age = ageingLabel(ex.createdAt);
          return (
            <tr key={ex.exceptionId} className="clickable" onClick={() => onOpen(ex.exceptionId)}>
              <td><span className="text-mono text-primary-color">{ex.exceptionId}</span></td>
              <td><span className="text-mono">{ex.tradeId}</span></td>
              <td style={{ maxWidth: 160 }}><span style={{ fontSize: 11 }}>{categoryLabel(ex.category)}</span></td>
              <td><span className={`badge ${priorityBadgeClass(ex.priority)}`}>{priorityLabel(ex.priority)}</span></td>
              <td><span className={`badge ${exceptionStatusBadgeClass(ex.status)}`}>{exceptionStatusLabel(ex.status)}</span></td>
              <td>
                <span className={`ageing-chip ${age.cls}`}>{age.label}</span>
              </td>
              <td>
                <button className="btn btn-ghost btn-sm" onClick={e => { e.stopPropagation(); onOpen(ex.exceptionId); }}>
                  View
                </button>
              </td>
            </tr>
          );
        })}
      </tbody>
    </table>
  </div>
);

// ── Recent Trades ─────────────────────────────────────────────
const RecentTrades: React.FC<{ items: Trade[]; onOpen: (id: string) => void }> = ({ items, onOpen }) => (
  <div className="table-container">
    <table>
      <thead>
        <tr>
          <th>Trade ID</th>
          <th>Product</th>
          <th>Counterparty</th>
          <th>Processing Status</th>
          <th>Confirmation</th>
          <th>Last Updated</th>
        </tr>
      </thead>
      <tbody>
        {items.slice(0, 5).map(t => (
          <tr key={t.tradeId} className="clickable" onClick={() => onOpen(t.tradeId)}>
            <td><span className="text-mono text-primary-color">{t.tradeId}</span></td>
            <td style={{ fontSize: 12 }}>{t.productType.replace(/_/g, ' ')}</td>
            <td style={{ maxWidth: 150 }} className="text-truncate">{t.parties.find(p => p.partyRole === 'COUNTERPARTY')?.partyName ?? '—'}</td>
            <td><span className={`badge ${processingStatusBadgeClass(t.processingStatus)}`}>{processingStatusLabel(t.processingStatus)}</span></td>
            <td><span className={`badge ${confirmationStatusBadgeClass(t.confirmationStatus)}`}>{confirmationStatusLabel(t.confirmationStatus)}</span></td>
            <td className="text-xs text-secondary">{formatRelativeTime(t.updatedAt)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  </div>
);

// ── Main Dashboard ────────────────────────────────────────────
export const DashboardPage: React.FC = () => {
  const navigate = useNavigate();
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [lastRefresh, setLastRefresh] = useState(() => new Date().toISOString());

  const [dlqCount,setDlqCount] = useState<number|null>(null);
  useEffect(()=>{
    if(IS_MOCK_MODE)return;
    let active=true;
    void replayApi.overview({page:0,size:1,status:'REPLAYABLE'})
      .then(result=>{if(active)setDlqCount(result.totalElements);})
      .catch(()=>{if(active)setDlqCount(null);});
    return()=>{active=false;};
  },[lastRefresh]);

  const [kpis, setKpis] = useState<DashboardKPIs | null>(null);
  const [stages, setStages] = useState<ProcessingStageCount[]>([]);
  const [categories, setCategories] = useState<ExceptionCategoryCount[]>([]);
  const [ageing, setAgeing] = useState<ExceptionAgeingBucket[]>([]);
  const [systemMetrics, setSystemMetrics] = useState<SystemMetric[]>([]);
  const [recentExceptions, setRecentExceptions] = useState<Exception[]>([]);
  const [recentTrades, setRecentTrades] = useState<Trade[]>([]);

  const requestVersion = useRef(0);
  const fetchAll = useCallback(async () => {
    const requestId = ++requestVersion.current;
    setLoading(true);
    setError(null);
    try {
      const [
        kpisData, stagesData, catData, ageingData, metricsData,
        excPage, tradePage,
      ] = await Promise.all([
        dashboardApi.getKPIs(),
        dashboardApi.getProcessingStages(),
        dashboardApi.getExceptionCategories(),
        dashboardApi.getExceptionAgeing(),
        dashboardApi.getSystemMetrics(),
        exceptionApi.getExceptions({}, 0, 5),
        tradeApi.getTrades({}, 0, 5),
      ]);
      if (requestId !== requestVersion.current) return;
      setKpis(kpisData);
      setStages(stagesData);
      setCategories(catData);
      setAgeing(ageingData);
      setSystemMetrics(metricsData);
      setRecentExceptions(excPage.content);
      setRecentTrades(tradePage.content);
      setLastRefresh(new Date().toISOString());
    } catch (err) {
      if (requestId !== requestVersion.current) return;
      setError(err instanceof Error ? err.message : 'Failed to load dashboard data. Please try again.');
    } finally {
      if (requestId === requestVersion.current) setLoading(false);
    }
  }, []);

  useEffect(() => {
    void Promise.resolve().then(fetchAll);
    return () => { requestVersion.current += 1; };
  }, [fetchAll]);

  if (loading) return <LoadingState message="Loading dashboard…" />;
  if (error || !kpis) return <ErrorState message={error ?? 'Unknown error'} onRetry={fetchAll} />;

  // Chart data
  const stpChartData = [
    { name: 'STP Success', value: kpis.stpSuccessCount },
    { name: 'Exception', value: kpis.stpFailureCount },
  ];

  const categoryChartData = categories.map(c => ({
    name: c.label,
    count: c.count,
  }));

  const ageingChartData = ageing.map(a => ({ name: a.label, count: a.count }));
  const agedExceptions = ageing.filter(a=>a.maxHours>24).reduce((sum,a)=>sum+a.count,0);
  const unresolvedInAgeing = ageing.reduce((sum,a)=>sum+a.count,0);

  return (
    <div>
      {/* Header */}
      <div className="page-header flex justify-between items-center" style={{ flexWrap: 'wrap', gap: 12 }}>
        <div>
          <h1 className="page-title">Overview Dashboard</h1>
          <p className="page-description">
            Monitor trade processing, confirmation generation, exceptions, and operational remediation.
          </p>
        </div>
        <div className="flex items-center gap-3">
          <span className="text-xs text-secondary">
            Last updated: {formatDateTime(lastRefresh)}
          </span>
          <button id="dashboard-refresh-btn" className="btn btn-secondary" onClick={fetchAll}>
            <svg width="13" height="13" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
              <path d="M4 4v5h.582m15.356 2A8.001 8.001 0 004.582 9m0 0H9m11 11v-5h-.581m0 0a8.003 8.003 0 01-15.357-2m15.357 2H15" strokeLinecap="round" strokeLinejoin="round"/>
            </svg>
            Refresh
          </button>
        </div>
      </div>

      {/* KPI Cards */}
      <div className="kpi-grid">
        <KPICard
          label="Total Trades Processed"
          value={kpis.totalTradesProcessed}
          description="All stored trades"
          icon={<svg width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.5" viewBox="0 0 24 24"><path d="M9 5H7a2 2 0 00-2 2v12a2 2 0 002 2h10a2 2 0 002-2V7a2 2 0 00-2-2h-2M9 5a2 2 0 002 2h2a2 2 0 002-2M9 5a2 2 0 012-2h2a2 2 0 012 2" strokeLinecap="round" strokeLinejoin="round"/></svg>}
          onClick={() => navigate('/trades')}
        />
        <KPICard
          label="Successfully Confirmed"
          value={kpis.successfullyConfirmed}
          description="Trades with generated confirmations"
          variant="success"
          icon={<svg width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.5" viewBox="0 0 24 24"><path d="M9 12l2 2 4-4m6 2a9 9 0 11-18 0 9 9 0 0118 0z" strokeLinecap="round" strokeLinejoin="round"/></svg>}
          onClick={() => navigate('/confirmations')}
        />
        <KPICard
          label="Open Exceptions"
          value={kpis.openExceptions}
          description="Unresolved processing exceptions"
          variant="error"
          icon={<svg width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.5" viewBox="0 0 24 24"><path d="M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-3L13.732 4c-.77-1.333-2.694-1.333-3.464 0L3.34 16c-.77 1.333.192 3 1.732 3z" strokeLinecap="round" strokeLinejoin="round"/></svg>}
          onClick={() => navigate('/exceptions')}
        />
        <KPICard
          label="Pending Manual Reviews"
          value={kpis.pendingManualReviews}
          description="Exceptions awaiting analyst review"
          variant="warning"
          icon={<svg width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.5" viewBox="0 0 24 24"><path d="M11 5H6a2 2 0 00-2 2v11a2 2 0 002 2h11a2 2 0 002-2v-5m-1.414-9.414a2 2 0 112.828 2.828L11.828 15H9v-2.828l8.586-8.586z" strokeLinecap="round" strokeLinejoin="round"/></svg>}
          onClick={() => navigate('/exceptions/review')}
        />
        <KPICard
          label="Dead Letter Queue"
          value={IS_MOCK_MODE ? kpis.dlqMessageCount : dlqCount??'Unavailable'}
          description="Messages eligible for replay"
          variant="warning"
          icon={<svg width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.5" viewBox="0 0 24 24"><path d="M4 4v5h.582m15.356 2A8.001 8.001 0 004.582 9m0 0H9m11 11v-5h-.581m0 0a8.003 8.003 0 01-15.357-2m15.357 2H15" strokeLinecap="round" strokeLinejoin="round"/></svg>}
          onClick={() => navigate('/dlq')}
        />
        <KPICard
          label="STP Rate"
          value={formatPercent(kpis.stpRate)}
          description={`${formatNumber(kpis.stpSuccessCount)} of ${formatNumber(kpis.totalTradesProcessed)} straight-through`}
          variant="info"
          icon={<svg width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.5" viewBox="0 0 24 24"><path d="M9 19v-6a2 2 0 00-2-2H5a2 2 0 00-2 2v6a2 2 0 002 2h2a2 2 0 002-2zm0 0V9a2 2 0 012-2h2a2 2 0 012 2v10m-6 0a2 2 0 002 2h2a2 2 0 002-2m0 0V5a2 2 0 012-2h2a2 2 0 012 2v14a2 2 0 01-2 2h-2a2 2 0 01-2-2z" strokeLinecap="round" strokeLinejoin="round"/></svg>}
        />
      </div>

      {/* Processing Pipeline */}
      <div className="card mb-5">
        <div className="card-header">
          <div>
            <div className="card-title">Trade Processing Pipeline</div>
            <div className="card-subtitle">Current stored trade states</div>
          </div>
        </div>
        <div className="card-body" style={{ overflowX: 'auto' }}>
          <ProcessFlow stages={stages} />
        </div>
      </div>

      {/* Charts row */}
      <div className="section-grid section-grid-3 mb-5">
        {/* STP Performance */}
        <div className="card">
          <div className="card-header">
            <div className="card-title">STP Performance</div>
          </div>
          <div className="card-body">
            <div style={{ display: 'flex', flexDirection: 'column', gap: 8, marginBottom: 16 }}>
              <div className="flex justify-between items-center">
                <span className="text-sm text-secondary">STP Rate</span>
                <span className="font-semibold" style={{ color: 'var(--color-success)' }}>{formatPercent(kpis.stpRate)}</span>
              </div>
              <div style={{ height: 6, background: 'var(--color-border)', borderRadius: 3, overflow: 'hidden' }}>
                <div style={{ height: '100%', width: `${kpis.stpRate}%`, background: 'var(--color-success)', borderRadius: 3 }} />
              </div>
              <div className="flex justify-between text-xs text-secondary">
                <span>STP: {formatNumber(kpis.stpSuccessCount)}</span>
                <span>Exceptions: {formatNumber(kpis.stpFailureCount)}</span>
              </div>
            </div>
            <ResponsiveContainer width="100%" height={140}>
              <PieChart>
                <Pie data={stpChartData} cx="50%" cy="50%" innerRadius={40} outerRadius={60} dataKey="value">
                  <Cell fill="var(--color-success)" />
                  <Cell fill="var(--color-error)" />
                </Pie>
                <Legend wrapperStyle={{ fontSize: 11 }} />
                <Tooltip content={<ChartTooltip />} />
              </PieChart>
            </ResponsiveContainer>
          </div>
        </div>

        {/* Exception by Category */}
        <div className="card dashboard-category-card">
          <div className="card-header">
            <div className="card-title">Exceptions by Category</div>
            <button className="btn btn-ghost btn-sm" onClick={() => navigate('/exceptions/analytics')}>View Analytics</button>
          </div>
          <div className="card-body">
            <ResponsiveContainer width="100%" height={180}>
              <BarChart data={categoryChartData} layout="vertical" margin={{top:8,bottom:8,left:0,right:20}}>
                <CartesianGrid strokeDasharray="3 3" horizontal={false} stroke="var(--color-border)" />
                <XAxis type="number" allowDecimals={false} tick={{ fontSize: 11, fill: 'var(--color-text-secondary)' }} />
                <YAxis type="category" dataKey="name" tick={{ fontSize: 10, fill: 'var(--color-text-secondary)' }} width={160} />
                <Tooltip content={<ChartTooltip />} />
                <Bar dataKey="count" name="Exceptions" fill="var(--color-primary)" radius={[0, 2, 2, 0]}>
                  {categoryChartData.map((_, i) => (
                    <Cell key={i} fill={CATEGORY_COLORS[i % CATEGORY_COLORS.length]} />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      {/* Ageing + System Metrics row */}
      <div className="section-grid section-grid-2 mb-5">
        {/* Exception Ageing */}
        <div className="card">
          <div className="card-header">
            <div className="card-title">Exception Ageing</div>
            <button className="btn btn-ghost btn-sm" onClick={() => navigate('/exceptions')}>All Exceptions</button>
          </div>
          <div className="card-body">
            <ResponsiveContainer width="100%" height={160}>
              <BarChart data={ageingChartData} margin={{top:12,right:12,left:0,bottom:8}}>
                <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="var(--color-border)" />
                <XAxis dataKey="name" tick={{ fontSize: 11, fill: 'var(--color-text-secondary)' }} />
                <YAxis allowDecimals={false} width={36} tick={{ fontSize: 11, fill: 'var(--color-text-secondary)' }} />
                <Tooltip content={<ChartTooltip />} />
                <Bar dataKey="count" name="Exceptions" radius={[2, 2, 0, 0]}>
                  {ageingChartData.map((_, i) => (
                    <Cell key={i} fill={AGEING_COLORS[i % AGEING_COLORS.length]} />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        {/* System Health */}
        <div className="card">
          <div className="card-header">
            <div className="card-title">System Health</div>
            <button className="btn btn-ghost btn-sm" onClick={() => navigate('/monitoring')}>View Monitoring</button>
          </div>
          <div className="card-body" style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
            {systemMetrics.map(m => (
              <div key={m.name} className="flex items-center justify-between" style={{ borderBottom: '1px solid var(--color-border-light)', paddingBottom: 8 }}>
                <div className="flex items-center gap-2">
                  <div style={{
                    width: 8, height: 8, borderRadius: '50%',
                    background: m.status === 'healthy' ? 'var(--color-success)' : m.status === 'degraded' ? 'var(--color-warning)' : 'var(--color-error)',
                    flexShrink: 0,
                  }} />
                  <span className="text-sm">{m.name}</span>
                </div>
                <span className="text-sm font-medium">
                  {typeof m.value === 'number' ? formatNumber(m.value) : m.value}
                  {m.unit ? ` ${m.unit}` : ''}
                </span>
              </div>
            ))}
          </div>
        </div>
      </div>

      <section className="card mb-5" aria-label="Aged exception indicator">
        <div className="card-body flex items-center justify-between gap-4 wrap">
          <div><h2 className="card-title">Aged Unresolved Exceptions</h2><p className="card-subtitle">Open for at least 24 hours; prioritise analyst review</p></div>
          <div><strong className="kpi-value">{formatNumber(agedExceptions)}</strong>
            <p className="text-xs text-secondary">{unresolvedInAgeing>0?formatPercent(100*agedExceptions/unresolvedInAgeing)+' of unresolved exceptions':'No unresolved exceptions'}</p></div>
          <button className="btn btn-secondary btn-sm" onClick={()=>navigate('/exceptions')}>Review Exceptions</button>
        </div>
      </section>
      <SmartRecommendations />
      {/* Recent Exceptions */}
      <div className="card mb-5">
        <div className="card-header">
          <div>
            <div className="card-title">Recent Exceptions</div>
            <div className="card-subtitle">Latest processing failures requiring attention</div>
          </div>
          <button className="btn btn-ghost btn-sm" onClick={() => navigate('/exceptions')}>View All</button>
        </div>
        <RecentExceptions
          items={recentExceptions}
          onOpen={id => navigate(`/exceptions/${id}`)}
        />
      </div>

      {/* Recent Trades */}
      <div className="card">
        <div className="card-header">
          <div>
            <div className="card-title">Recent Trade Activity</div>
            <div className="card-subtitle">Latest trades processed by the platform</div>
          </div>
          <button className="btn btn-ghost btn-sm" onClick={() => navigate('/trades')}>View All</button>
        </div>
        <RecentTrades
          items={recentTrades}
          onOpen={id => navigate(`/trades/${id}`)}
        />
      </div>
    </div>
  );
};
