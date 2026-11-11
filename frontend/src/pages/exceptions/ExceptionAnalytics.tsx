import {TradeClusters} from '../../components/analytics/TradeIntelligence';
import React, { useEffect, useState, useCallback, useRef } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer,
  PieChart, Pie, Cell,
} from 'recharts';
import { dashboardApi, exceptionApi } from '../../services/api';
import type { ExceptionCategoryCount, ExceptionAgeingBucket, Exception } from '../../types';
import { LoadingState, ErrorState } from '../../components/shared/States';
import { categoryLabel, exceptionStatusLabel, priorityLabel, formatNumber, ageingLabel, priorityBadgeClass, exceptionStatusBadgeClass } from '../../utils/format';

const CATEGORY_COLORS = ['#1E4D78', '#245B83', '#2D7DB3', '#5BA4D4', '#8EC5E6', '#B6D9F0'];
const STATUS_COLORS = { OPEN: '#B91C1C', IN_PROGRESS: '#1D4ED8', PENDING_REVIEW: '#B45309', RESOLVED: '#2E7D52', CLOSED: '#374151', ESCALATED: '#7C2D12' };

export const ExceptionAnalyticsPage: React.FC = () => {
  const navigate = useNavigate();
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [categories, setCategories] = useState<ExceptionCategoryCount[]>([]);
  const [ageing, setAgeing] = useState<ExceptionAgeingBucket[]>([]);
  const [exceptions, setExceptions] = useState<Exception[]>([]);

  const requestVersion = useRef(0);
  const fetch = useCallback(async () => {
    const requestId = ++requestVersion.current;
    setLoading(true);
    setError(null);
    try {
      const [catData, ageData, excPage] = await Promise.all([
        dashboardApi.getExceptionCategories(),
        dashboardApi.getExceptionAgeing(),
        exceptionApi.getExceptions({}, 0, Number.MAX_SAFE_INTEGER),
      ]);
      if (requestId !== requestVersion.current) return;
      setCategories(catData);
      setAgeing(ageData);
      setExceptions(excPage.content);
    } catch (err) {
      if (requestId !== requestVersion.current) return;
      setError(err instanceof Error ? err.message : 'Failed to load analytics data.');
    } finally {
      if (requestId === requestVersion.current) setLoading(false);
    }
  }, []);

  useEffect(() => {
    void Promise.resolve().then(fetch);
    return () => { requestVersion.current += 1; };
  }, [fetch]);

  if (loading) return <LoadingState message="Loading exception analytics…" />;
  if (error) return <ErrorState message={error} onRetry={fetch} />;

  // Status breakdown
  const statusBreakdown: Record<string, number> = {};
  exceptions.forEach(e => {
    statusBreakdown[e.status] = (statusBreakdown[e.status] ?? 0) + 1;
  });
  const statusData = Object.entries(statusBreakdown).map(([k, v]) => ({ name: exceptionStatusLabel(k as never), value: v, status: k }));

  // Priority breakdown
  const priorityBreakdown: Record<string, number> = {};
  exceptions.forEach(e => {
    priorityBreakdown[e.priority] = (priorityBreakdown[e.priority] ?? 0) + 1;
  });
  const priorityData = Object.entries(priorityBreakdown).map(([k, v]) => ({ name: priorityLabel(k as never), value: v, priority: k }));

  // Queue breakdown
  const queueBreakdown: Record<string, number> = {};
  exceptions.forEach(e => {
    queueBreakdown[e.assignedOwnerQueue] = (queueBreakdown[e.assignedOwnerQueue] ?? 0) + 1;
  });
  const queueData = Object.entries(queueBreakdown).map(([k, v]) => ({ name: k, count: v }));

  const catChartData = categories.map(c => ({ name: c.label, count: c.count }));
  const ageingChartData = ageing.map(a => ({ name: a.label, count: a.count }));

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">Exception Analytics</h1>
        <p className="page-description">Analytical breakdown of exceptions by category, priority, status, ageing, and assigned queue.</p>
      </div>

      <TradeClusters />
      {/* Summary Row */}
      <div className="kpi-grid mb-5">
        {categories.map((c, i) => (
          <div
            key={c.category}
            className="kpi-card"
            style={{ cursor: 'pointer' }}
            onClick={() => navigate(`/exceptions?category=${c.category}`)}
          >
            <div className="kpi-label" style={{ fontSize: 10 }}>{c.label}</div>
            <div className="kpi-value" style={{ fontSize: 28, color: CATEGORY_COLORS[i % CATEGORY_COLORS.length] }}>{formatNumber(c.count)}</div>
          </div>
        ))}
      </div>

      <div className="section-grid section-grid-2 mb-5">
        {/* Category Chart */}
        <div className="card">
          <div className="card-header"><div className="card-title">Exceptions by Category</div></div>
          <div className="card-body">
            <ResponsiveContainer width="100%" height={200}>
              <BarChart data={catChartData} layout="vertical" margin={{ left: 10 }}>
                <CartesianGrid strokeDasharray="3 3" horizontal={false} stroke="var(--color-border)" />
                <XAxis type="number" tick={{ fontSize: 11, fill: 'var(--color-text-secondary)' }} />
                <YAxis type="category" dataKey="name" tick={{ fontSize: 10, fill: 'var(--color-text-secondary)' }} width={160} />
                <Tooltip formatter={(v) => formatNumber(Number(v ?? 0))} />
                <Bar dataKey="count" name="Exceptions" radius={[0, 2, 2, 0]}>
                  {catChartData.map((_, i) => <Cell key={i} fill={CATEGORY_COLORS[i % CATEGORY_COLORS.length]} />)}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        {/* Ageing Chart */}
        <div className="card">
          <div className="card-header"><div className="card-title">Exception Ageing Buckets</div></div>
          <div className="card-body">
            <ResponsiveContainer width="100%" height={200}>
              <BarChart data={ageingChartData}>
                <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="var(--color-border)" />
                <XAxis dataKey="name" tick={{ fontSize: 11, fill: 'var(--color-text-secondary)' }} />
                <YAxis tick={{ fontSize: 11, fill: 'var(--color-text-secondary)' }} />
                <Tooltip formatter={(v) => formatNumber(Number(v ?? 0))} />
                <Bar dataKey="count" name="Exceptions" radius={[2, 2, 0, 0]}>
                  <Cell fill="#2E7D52" />
                  <Cell fill="#1D4ED8" />
                  <Cell fill="#B45309" />
                  <Cell fill="#B91C1C" />
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      <div className="section-grid section-grid-3 mb-5">
        {/* Status Pie */}
        <div className="card">
          <div className="card-header"><div className="card-title">By Status</div></div>
          <div className="card-body">
            <ResponsiveContainer width="100%" height={200}>
              <PieChart>
                <Pie data={statusData} cx="50%" cy="50%" outerRadius={65} dataKey="value" label={({ name, percent }) => `${name} ${((percent ?? 0) * 100).toFixed(0)}%`} labelLine={false}>
                  {statusData.map((s, i) => (
                    <Cell key={i} fill={(STATUS_COLORS as Record<string, string>)[s.status] ?? '#64748B'} />
                  ))}
                </Pie>
                <Tooltip />
              </PieChart>
            </ResponsiveContainer>
          </div>
        </div>

        {/* Priority breakdown */}
        <div className="card">
          <div className="card-header"><div className="card-title">By Priority</div></div>
          <div className="card-body" style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
            {priorityData.map(p => {
              const total = priorityData.reduce((acc, x) => acc + x.value, 0);
              const pct = total > 0 ? (p.value / total * 100) : 0;
              const PRIORITY_COLORS: Record<string, string> = { Critical: '#B91C1C', High: '#B45309', Medium: '#1D4ED8', Low: '#374151' };
              const color = PRIORITY_COLORS[p.name] ?? '#64748B';
              return (
                <div key={p.priority}>
                  <div className="flex justify-between mb-1">
                    <span className={`badge ${priorityBadgeClass(p.priority as never)}`}>{p.name}</span>
                    <span className="text-sm font-semibold">{formatNumber(p.value)}</span>
                  </div>
                  <div style={{ height: 5, background: 'var(--color-border)', borderRadius: 3, overflow: 'hidden' }}>
                    <div style={{ height: '100%', width: `${pct}%`, background: color, borderRadius: 3, transition: '0.4s' }} />
                  </div>
                </div>
              );
            })}
          </div>
        </div>

        {/* Queue breakdown */}
        <div className="card">
          <div className="card-header"><div className="card-title">By Owner Queue</div></div>
          <div className="card-body" style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
            {queueData.map(q => (
              <div key={q.name} className="flex justify-between items-center" style={{ borderBottom: '1px solid var(--color-border-light)', paddingBottom: 8 }}>
                <span className="text-sm">{q.name}</span>
                <span className="badge badge-primary">{formatNumber(q.count)}</span>
              </div>
            ))}
          </div>
        </div>
      </div>

      {/* Ageing detail table */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">Ageing Detail — Open Exceptions</div>
        </div>
        <div className="table-container" style={{ border: 'none', borderRadius: 0 }}>
          <table>
            <thead>
              <tr>
                <th>Exception ID</th>
                <th>Trade ID</th>
                <th>Category</th>
                <th>Priority</th>
                <th>Status</th>
                <th>Age</th>
              </tr>
            </thead>
            <tbody>
              {exceptions
                .filter(e => e.status !== 'RESOLVED' && e.status !== 'CLOSED')
                .sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime())
                .map(ex => {
                  const age = ageingLabel(ex.createdAt);
                  return (
                    <tr key={ex.exceptionId} className="clickable" onClick={() => navigate(`/exceptions/${ex.exceptionId}`)}>
                      <td><span className="text-mono text-primary-color" style={{ fontSize: 11 }}>{ex.exceptionId}</span></td>
                      <td><span className="text-mono" style={{ fontSize: 11 }}>{ex.tradeId}</span></td>
                      <td style={{ fontSize: 11 }}>{categoryLabel(ex.category)}</td>
                      <td><span className={`badge ${priorityBadgeClass(ex.priority)}`}>{priorityLabel(ex.priority)}</span></td>
                      <td><span className={`badge ${exceptionStatusBadgeClass(ex.status)}`}>{exceptionStatusLabel(ex.status)}</span></td>
                      <td><span className={`ageing-chip ${age.cls}`}>{age.label}</span></td>
                    </tr>
                  );
                })}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
};
