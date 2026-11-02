import {useCallback, useEffect, useState} from 'react';
import {Link, useParams} from 'react-router-dom';
import {workItemApi, IS_MOCK_MODE} from '../../services/api';
import type {WorkItem} from '../../types';
import {LoadingState, ErrorState} from '../../components/shared/States';
import {formatDateTime, workItemStatusLabel} from '../../utils/format';

export function WorkItemDetailPage() {
  const {workItemId} = useParams();
  const [item,setItem] = useState<WorkItem | null>(null);
  const [loading,setLoading] = useState(true);
  const [error,setError] = useState('');
  const [actionError,setActionError] = useState('');
  const [busy,setBusy] = useState(false);
  const [comment,setComment] = useState('');
  const [author,setAuthor] = useState('Demo Analyst');
  const [status,setStatus] = useState('');
  const [resolution,setResolution] = useState('');
  const load = useCallback(async () => {
    setLoading(true); setError('');
    try {
      const result = await workItemApi.getWorkItemById(workItemId || '');
      if (!result) throw new Error('Work item not found.');
      setItem(result); setStatus(result.status); setResolution(result.resolution || '');
    } catch(e) {setError(e instanceof Error ? e.message : 'Unable to load work item.');}
    finally {setLoading(false);}
  },[workItemId]);
  useEffect(() => {void Promise.resolve().then(load);},[load]);
  async function act(kind: 'comment' | 'status') {
    if (!item) return;
    setBusy(true); setActionError('');
    try {
      if (kind === 'comment') {await workItemApi.addComment(item.workItemId,comment,author);setComment('');}
      else await workItemApi.updateStatus(item.workItemId,status,resolution);
      await load();
    } catch(e) {setActionError(e instanceof Error ? e.message : 'Operation failed.');}
    finally {setBusy(false);}
  }
  if (loading) return <LoadingState/>;
  if (error || !item) return <ErrorState message={error || 'Not found'} onRetry={load}/>;
  const transitions: Record<string,string[]> = {OPEN:['IN_PROGRESS'],IN_PROGRESS:['OPEN','PENDING_APPROVAL','RESOLVED'],PENDING_APPROVAL:['IN_PROGRESS','RESOLVED'],RESOLVED:['IN_PROGRESS','CLOSED'],CLOSED:[]};
  const statuses = IS_MOCK_MODE ? ['OPEN','IN_PROGRESS','PENDING_APPROVAL','RESOLVED','CLOSED'] : [item.status,...(transitions[item.status] || [])];
  return <div>
    <div className="page-header"><Link to="/work-items" className="btn btn-ghost btn-sm">All Work Items</Link><h1 className="page-title">{item.title}</h1><p className="page-description">{item.workItemId}</p></div>
    {actionError && <div className="alert alert-error" role="alert">{actionError}</div>}
    <div className="section-grid section-grid-2">
      <div className="card"><div className="card-header"><div className="card-title">Work Item Details</div></div><div className="card-body">
        <p>{item.description}</p><p>Trade: <Link to={'/trades/'+item.tradeId}>{item.tradeId}</Link></p>
        <p>Exception: <Link to={'/exceptions/'+item.exceptionId}>{item.exceptionId}</Link></p>
        <p>Assigned to: {item.assignedTo}</p><p>Queue: {item.assignedQueue}</p><p>Priority: {item.priority}</p>
        <p>Due: {formatDateTime(item.dueDate)}</p><p>Updated: {formatDateTime(item.updatedAt)}</p>
        <p>Resolved: {formatDateTime(item.resolvedAt)}</p><p>Resolution: {item.resolution || 'None recorded'}</p>
        <label className="form-label" htmlFor="wi-status">Status</label>
        <select id="wi-status" className="form-control mb-4" value={status} onChange={e=>setStatus(e.target.value)} disabled={busy}>{statuses.map(s=><option key={s}>{s}</option>)}</select>
        <label className="form-label" htmlFor="wi-resolution">Resolution notes</label>
        <textarea id="wi-resolution" className="form-control mb-4" value={resolution} onChange={e=>setResolution(e.target.value)} maxLength={4000}/>
        <button className="btn btn-primary" disabled={busy} onClick={()=>void act('status')}>{busy?'Saving...':'Update Status'}</button>
        <p className="text-sm text-secondary">{workItemStatusLabel(item.status)}</p>
      </div></div>
      <div className="card"><div className="card-header"><div className="card-title">Comments</div></div><div className="card-body">
        {(item.comments || []).map(c=><div key={c.commentId} className="mb-4"><strong>{c.author}</strong> <span className="text-xs text-secondary">{formatDateTime(c.timestamp)}</span><p style={{whiteSpace:'pre-wrap'}}>{c.content}</p></div>)}
        {!item.comments?.length && <p className="text-secondary">No comments yet.</p>}
        <label className="form-label" htmlFor="wi-author">Author</label><input id="wi-author" className="form-control mb-4" value={author} maxLength={100} onChange={e=>setAuthor(e.target.value)}/>
        <label className="form-label" htmlFor="wi-comment">Comment</label><textarea id="wi-comment" className="form-control mb-4" value={comment} maxLength={4000} onChange={e=>setComment(e.target.value)}/>
        <button className="btn btn-primary" disabled={busy || !comment.trim() || !author.trim()} onClick={()=>void act('comment')}>Add Comment</button>
      </div></div>
    </div>
  </div>;
}
