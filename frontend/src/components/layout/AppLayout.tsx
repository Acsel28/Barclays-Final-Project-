import React, { useState } from 'react';
import { useLocation } from 'react-router-dom';
import { Sidebar } from './Sidebar';
import { IS_MOCK_MODE } from '../../services/api';
import { formatDateTime } from '../../utils/format';

const BREADCRUMB_MAP: Record<string, string[]> = {
  '/':                     ['Overview'],
  '/dashboard':            ['Overview', 'Operations Dashboard'],
  '/trades':               ['Trade Management', 'All Trades'],
  '/trades/processing':    ['Trade Management', 'Processing Status'],
  '/confirmations':        ['Trade Management', 'Confirmations'],
  '/exceptions':           ['Exception Management', 'All Exceptions'],
  '/exceptions/review':    ['Exception Management', 'Manual Review Queue'],
  '/exceptions/analytics': ['Exception Management', 'Exception Analytics'],
  '/work-items':           ['Work Item Management'],
  '/dlq':                  ['Replay & Dead Letter Queue'],
  '/audit':                ['Audit Trail'],
  '/monitoring':           ['System Monitoring'],
};

function getBreadcrumb(pathname: string): string[] {
  // Try exact match first
  if (BREADCRUMB_MAP[pathname]) return BREADCRUMB_MAP[pathname];
  // Try prefix match (e.g. /trades/TRD-001)
  for (const prefix of Object.keys(BREADCRUMB_MAP)) {
    if (prefix !== '/' && pathname.startsWith(prefix + '/')) {
      return [...BREADCRUMB_MAP[prefix], 'Detail'];
    }
  }
  return ['Page'];
}

interface TopBarProps {
  breadcrumb: string[];
}

const TopBar: React.FC<TopBarProps> = ({ breadcrumb }) => {
  const [now] = useState(() => new Date().toISOString());

  return (
    <header className="topbar">
      <nav className="topbar-breadcrumb" aria-label="Breadcrumb">
        <span>Platform</span>
        {breadcrumb.map((seg, i) => (
          <React.Fragment key={i}>
            <span className="breadcrumb-sep">/</span>
            {i === breadcrumb.length - 1
              ? <span className="breadcrumb-current">{seg}</span>
              : <span>{seg}</span>
            }
          </React.Fragment>
        ))}
      </nav>
      <div className="topbar-actions">
        {(
          <span className="mock-badge">
            <svg width="8" height="8" viewBox="0 0 8 8"><circle cx="4" cy="4" r="4" fill="#F59E0B"/></svg>
            {IS_MOCK_MODE ? 'Mock Data' : 'Backend Data'}
          </span>
        )}
        <span className="text-xs text-secondary" style={{ whiteSpace: 'nowrap' }}>
          {formatDateTime(now)}
        </span>
        <div style={{ width: 28, height: 28, borderRadius: '50%', background: 'var(--color-primary)', display: 'flex', alignItems: 'center', justifyContent: 'center' }}>
          <svg width="14" height="14" fill="none" stroke="white" strokeWidth="2" viewBox="0 0 24 24">
            <path d="M20 21v-2a4 4 0 00-4-4H8a4 4 0 00-4 4v2M12 11a4 4 0 100-8 4 4 0 000 8z" strokeLinecap="round" strokeLinejoin="round"/>
          </svg>
        </div>
      </div>
    </header>
  );
};

interface Props {
  children: React.ReactNode;
}

export const AppLayout: React.FC<Props> = ({ children }) => {
  const [collapsed, setCollapsed] = useState(false);
  const location = useLocation();
  const breadcrumb = getBreadcrumb(location.pathname);

  return (
    <div className="app-layout">
      <Sidebar collapsed={collapsed} onToggle={() => setCollapsed(c => !c)} />
      <div className="main-content">
        <TopBar breadcrumb={breadcrumb} />
        <main className="page-content" id="main-content">
          {!IS_MOCK_MODE && <div className="alert alert-info mb-4">Backend mode. System metrics labelled demo are illustrative. Review approval/rejection is unavailable. Kafka DLQ and monitoring use the replay service on port 8085. Manual review lists open/in-progress exceptions.</div>}
          {children}
        </main>
      </div>
    </div>
  );
};
