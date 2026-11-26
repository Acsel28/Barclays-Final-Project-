import React, { useState } from 'react';
import { useAuth } from '../Auth';
import { NavLink, useLocation } from 'react-router-dom';

interface NavItem {
  label: string;
  path: string;
  icon: React.ReactNode;
}

interface NavGroup {
  label: string;
  icon: React.ReactNode;
  items: NavItem[];
}

type NavEntry = NavItem | NavGroup;

function isGroup(entry: NavEntry): entry is NavGroup {
  return 'items' in entry;
}

const Icon = ({ d }: { d: string }) => (
  <svg width="15" height="15" fill="none" stroke="currentColor" strokeWidth="1.7" viewBox="0 0 24 24">
    <path d={d} strokeLinecap="round" strokeLinejoin="round" />
  </svg>
);

const navigation: NavEntry[] = [
  {
    label: 'Overview',
    path: '/dashboard',
    icon: <Icon d="M3 9l9-7 9 7v11a2 2 0 01-2 2H5a2 2 0 01-2-2z M9 22V12h6v10" />,
  },
  {
    label: 'Trade Management',
    icon: <Icon d="M9 5H7a2 2 0 00-2 2v12a2 2 0 002 2h10a2 2 0 002-2V7a2 2 0 00-2-2h-2M9 5a2 2 0 002 2h2a2 2 0 002-2M9 5a2 2 0 012-2h2a2 2 0 012 2" />,
    items: [
      {
        label: 'All Trades',
        path: '/trades',
        icon: <Icon d="M9 5H7a2 2 0 00-2 2v12a2 2 0 002 2h10a2 2 0 002-2V7a2 2 0 00-2-2h-2M9 5a2 2 0 002 2h2a2 2 0 002-2M9 5a2 2 0 012-2h2a2 2 0 012 2" />,
      },
      {
        label: 'Processing Status',
        path: '/trades/processing',
        icon: <Icon d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z" />,
      },
      {
        label: 'Confirmations',
        path: '/confirmations',
        icon: <Icon d="M9 12l2 2 4-4m6 2a9 9 0 11-18 0 9 9 0 0118 0z" />,
      },
    ],
  },
  {
    label: 'Exception Management',
    icon: <Icon d="M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-3L13.732 4c-.77-1.333-2.694-1.333-3.464 0L3.34 16c-.77 1.333.192 3 1.732 3z" />,
    items: [
      {
        label: 'All Exceptions',
        path: '/exceptions',
        icon: <Icon d="M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-3L13.732 4c-.77-1.333-2.694-1.333-3.464 0L3.34 16c-.77 1.333.192 3 1.732 3z" />,
      },
      {
        label: 'Manual Review Queue',
        path: '/exceptions/review',
        icon: <Icon d="M11 5H6a2 2 0 00-2 2v11a2 2 0 002 2h11a2 2 0 002-2v-5m-1.414-9.414a2 2 0 112.828 2.828L11.828 15H9v-2.828l8.586-8.586z" />,
      },
      {
        label: 'Exception Analytics',
        path: '/exceptions/analytics',
        icon: <Icon d="M9 19v-6a2 2 0 00-2-2H5a2 2 0 00-2 2v6a2 2 0 002 2h2a2 2 0 002-2zm0 0V9a2 2 0 012-2h2a2 2 0 012 2v10m-6 0a2 2 0 002 2h2a2 2 0 002-2m0 0V5a2 2 0 012-2h2a2 2 0 012 2v14a2 2 0 01-2 2h-2a2 2 0 01-2-2z" />,
      },
    ],
  },
  {
    label: 'Work Items',
    path: '/work-items',
    icon: <Icon d="M9 5H7a2 2 0 00-2 2v12a2 2 0 002 2h10a2 2 0 002-2V7a2 2 0 00-2-2h-2M9 5a2 2 0 002 2h2a2 2 0 002-2M9 5a2 2 0 012-2h2a2 2 0 012 2M12 12h.01M9 16h.01M15 16h.01" />,
  },
  {
    label: 'Replay & DLQ',
    path: '/dlq',
    icon: <Icon d="M4 4v5h.582m15.356 2A8.001 8.001 0 004.582 9m0 0H9m11 11v-5h-.581m0 0a8.003 8.003 0 01-15.357-2m15.357 2H15" />,
  },
  {
    label: 'Audit Trail',
    path: '/audit',
    icon: <Icon d="M9 12h6m-6 4h6m2 5H7a2 2 0 01-2-2V5a2 2 0 012-2h5.586a1 1 0 01.707.293l5.414 5.414a1 1 0 01.293.707V19a2 2 0 01-2 2z" />,
  },
  {
    label: 'System Monitoring',
    path: '/monitoring',
    icon: <Icon d="M9 3H5a2 2 0 00-2 2v4m6-6h10a2 2 0 012 2v4M9 3v18m0 0h10a2 2 0 002-2V9M9 21H5a2 2 0 01-2-2V9m0 0h18" />,
  },
];

interface SidebarProps {
  collapsed: boolean;
  onToggle: () => void;
}

export const Sidebar: React.FC<SidebarProps> = ({ collapsed, onToggle }) => {
  const location = useLocation();
  const { logout } = useAuth();
  const [loggingOut, setLoggingOut] = useState(false);
  const [logoutError, setLogoutError] = useState('');
  const [openGroups, setOpenGroups] = useState<Record<string, boolean>>({
    'Trade Management': true,
    'Exception Management': true,
  });

  const toggleGroup = (label: string) => {
    setOpenGroups(prev => ({ ...prev, [label]: !prev[label] }));
  };

  const isGroupActive = (group: NavGroup) =>
    group.items.some(item => location.pathname === item.path || location.pathname.startsWith(item.path + '/'));

  return (
    <aside className={`sidebar${collapsed ? ' collapsed' : ''}`}>
      {/* Header */}
      <div className="sidebar-header">
        <div className="sidebar-logo" role={collapsed ? 'button' : undefined} tabIndex={collapsed ? 0 : undefined}
          aria-label={collapsed ? 'Expand sidebar' : undefined}
          title={collapsed ? 'Expand sidebar' : undefined}
          onClick={() => { if (collapsed) onToggle(); }}
          onKeyDown={e => { if (collapsed && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); onToggle(); } }}>
          <svg width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
            <path d="M3 9l9-7 9 7v11a2 2 0 01-2 2H5a2 2 0 01-2-2z" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
        </div>
        {!collapsed && (
          <div style={{ overflow: 'hidden' }}>
            <div className="sidebar-title">TCEMP</div>
            <div className="sidebar-subtitle">Barclays Operations</div>
          </div>
        )}
        <button
          className="sidebar-toggle"
          onClick={onToggle}
          aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
        >
          <svg width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24">
            {collapsed
              ? <path d="M13 17l5-5-5-5M6 17l5-5-5-5" strokeLinecap="round" strokeLinejoin="round" />
              : <path d="M11 17l-5-5 5-5M18 17l-5-5 5-5" strokeLinecap="round" strokeLinejoin="round" />
            }
          </svg>
        </button>
      </div>

      {/* Nav */}
      <nav className="sidebar-nav" aria-label="Main navigation">
        {navigation.map((entry) => {
          if (!isGroup(entry)) {
            const isActive = entry.path === '/'
              ? location.pathname === '/'
              : location.pathname === entry.path || location.pathname.startsWith(entry.path + '/');
            return (
              <NavLink
                key={entry.path}
                to={entry.path}
                aria-label={collapsed && entry.path === '/dashboard' ? 'Expand sidebar' : entry.label}
                onClick={event => { if (collapsed && entry.path === '/dashboard') { event.preventDefault(); onToggle(); } }}
                className={`nav-item${isActive ? ' active' : ''}`}
                title={collapsed ? entry.label : undefined}
              >
                <span className="nav-icon">{entry.icon}</span>
                {!collapsed && <span className="nav-label">{entry.label}</span>}
              </NavLink>
            );
          }

          // Group
          const isOpen = openGroups[entry.label] ?? false;
          const groupActive = isGroupActive(entry);

          return (
            <div key={entry.label} className="nav-section">
              <button
                className={`nav-group-header${isOpen ? ' open' : ''}${groupActive && collapsed ? ' active' : ''}`}
                onClick={() => !collapsed && toggleGroup(entry.label)}
                title={collapsed ? entry.label : undefined}
              >
                <span className="nav-group-header-left">
                  <span className="nav-icon">{entry.icon}</span>
                  {!collapsed && <span className="nav-label">{entry.label}</span>}
                </span>
                {!collapsed && (
                  <svg
                    className={`nav-chevron${isOpen ? ' open' : ''}`}
                    width="12" height="12" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24"
                  >
                    <path d="M9 18l6-6-6-6" strokeLinecap="round" strokeLinejoin="round" />
                  </svg>
                )}
              </button>
              {!collapsed && (
                <div className={`nav-group-children${isOpen ? ' open' : ''}`}>
                  {entry.items.map(item => (
                    <NavLink
                      key={item.path}
                      to={item.path}
                      end
                      className={({ isActive }) =>
                        `nav-sub-item${isActive ? ' active' : ''}`
                      }>
                      <span className="nav-label">{item.label}</span>
                    </NavLink>
                  ))}
                </div>
              )}
            </div>
          );
        })}
      </nav>

      {/* Footer */}
      <div className="sidebar-footer">
        <button className="btn btn-ghost btn-sm" disabled={loggingOut}
          aria-label="Log Out" title="Log Out"
          style={{ width: '100%', color: 'var(--sidebar-text)', padding: collapsed ? '6px 0' : undefined }}
          onClick={() => {
            setLoggingOut(true); setLogoutError('');
            void logout().catch(() => setLogoutError('Logout failed. Try again.')).finally(() => setLoggingOut(false));
          }}>
          <Icon d="M9 21H5a2 2 0 01-2-2V5a2 2 0 012-2h4 M16 17l5-5-5-5 M21 12H9" />
          {!collapsed && <span>Log Out</span>}
        </button>
        {logoutError && <p role="alert" className="text-xs" title={logoutError}>{collapsed ? '!' : logoutError}</p>}
      </div>
    </aside>
  );
};
