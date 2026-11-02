import React from 'react';

interface Props {
  className?: string;
  message?: string;
}

export const LoadingState: React.FC<Props> = ({ message = 'Loading data…' }) => (
  <div className="loading-state">
    <div className="spinner" />
    <span className="text-sm text-secondary">{message}</span>
  </div>
);

interface EmptyProps {
  title?: string;
  description?: string;
  icon?: React.ReactNode;
  action?: React.ReactNode;
}

export const EmptyState: React.FC<EmptyProps> = ({
  title = 'No records found',
  description = 'Try adjusting your search or filter criteria.',
  icon,
  action,
}) => (
  <div className="empty-state">
    {icon && <div className="empty-state-icon">{icon}</div>}
    <div className="empty-state-title">{title}</div>
    <div className="empty-state-description">{description}</div>
    {action}
  </div>
);

interface ErrorProps {
  title?: string;
  message?: string;
  onRetry?: () => void;
}

export const ErrorState: React.FC<ErrorProps> = ({
  title = 'Something went wrong',
  message = 'Failed to load data. Please try again.',
  onRetry,
}) => (
  <div className="error-state">
    <div className="error-state-icon">
      <svg width="32" height="32" fill="none" stroke="currentColor" strokeWidth="1.5" viewBox="0 0 24 24">
        <circle cx="12" cy="12" r="10" />
        <path d="M12 8v4m0 4h.01" />
      </svg>
    </div>
    <div className="empty-state-title">{title}</div>
    <div className="empty-state-description">{message}</div>
    {onRetry && (
      <button className="btn btn-secondary mt-4" onClick={onRetry}>
        Try again
      </button>
    )}
  </div>
);
