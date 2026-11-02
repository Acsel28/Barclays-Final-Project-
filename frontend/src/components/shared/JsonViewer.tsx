import React, { useState } from 'react';
import { formatJSON, copyToClipboard } from '../../utils/format';

interface JsonViewerProps {
  label: string;
  data: unknown;
  defaultExpanded?: boolean;
}

export const JsonViewer: React.FC<JsonViewerProps> = ({ label, data, defaultExpanded = false }) => {
  const [expanded, setExpanded] = useState(defaultExpanded);
  const [copied, setCopied] = useState(false);

  const json = formatJSON(data);

  const handleCopy = async () => {
    const ok = await copyToClipboard(json);
    if (ok) {
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    }
  };

  // Simple syntax highlighting
  const highlight = (text: string) => {
    return text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
      .replace(/("(\\u[a-zA-Z0-9]{4}|\\[^u]|[^\\"])*"(\s*:)?)/g, (match) => {
        if (/:$/.test(match)) return `<span class="json-key">${match}</span>`;
        return `<span class="json-string">${match}</span>`;
      })
      .replace(/\b(-?\d+\.?\d*)\b/g, '<span class="json-number">$1</span>')
      .replace(/\b(true|false)\b/g, '<span class="json-boolean">$1</span>')
      .replace(/\bnull\b/g, '<span class="json-null">null</span>');
  };

  return (
    <div className="json-viewer-container">
      <div className="json-viewer-header">
        <button
          className="json-viewer-label"
          onClick={() => setExpanded(e => !e)}
          style={{ background: 'none', border: 'none', cursor: 'pointer', display: 'flex', alignItems: 'center', gap: '6px' }}
        >
          <svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2"
            style={{ transform: expanded ? 'rotate(90deg)' : 'rotate(0deg)', transition: '0.2s ease', color: '#94A3B8' }}>
            <path d="M9 18l6-6-6-6" />
          </svg>
          {label}
        </button>
        {expanded && (
          <button
            onClick={handleCopy}
            style={{ background: 'none', border: 'none', cursor: 'pointer', color: copied ? '#86efac' : '#64748B', fontSize: '11px', display: 'flex', alignItems: 'center', gap: '4px' }}
          >
            {copied ? (
              <><svg width="12" height="12" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24"><path d="M20 6L9 17l-5-5"/></svg> Copied</>
            ) : (
              <><svg width="12" height="12" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 01-2-2V4a2 2 0 012-2h9a2 2 0 012 2v1"/></svg> Copy</>
            )}
          </button>
        )}
      </div>
      {expanded && (
        <div
          className="json-viewer-body"
          dangerouslySetInnerHTML={{ __html: highlight(json) }}
        />
      )}
    </div>
  );
};
