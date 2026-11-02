import {useCallback,useEffect,useState} from 'react';
import {auditApi,dlqApi,dashboardApi,IS_MOCK_MODE} from '../services/api';
import type {AuditEntry,DLQMessage,SystemMetric} from '../types';
import {LoadingState,ErrorState,EmptyState} from '../components/shared/States';
import {Pagination} from '../components/shared/Pagination';
import {JsonViewer} from '../components/shared/JsonViewer';

export function OperationsPage({kind}: {kind:'audit'|'dlq'|'monitoring'}) {
  const [audit,setAudit] = useState<AuditEntry[]>([]);
  const [dlq,setDlq] = useState<DLQMessage[]>([]);
  const [metrics,setMetrics] = useState<SystemMetric[]>([]);
  const [search,setSearch] = useState('');
  const [entityType,setEntityType] = useState('');
  const [action,setAction] = useState('');
  const [page,setPage] = useState(0);
  const [loading,setLoading] = useState(true);
  const [busy,setBusy] = useState(false);
  const [error,setError] = useState('');
  const [message,setMessage] = useState('');
  const load = useCallback(async()=>{
    setLoading(true);setError('');
    try {
      if(kind==='audit') setAudit((await auditApi.getAuditTrail({},0,Number.MAX_SAFE_INTEGER)).content);
      else if(kind==='dlq') {if(IS_MOCK_MODE) setDlq((await dlqApi.getDLQMessages({},0,Number.MAX_SAFE_INTEGER)).content);}
      else setMetrics(await dashboardApi.getSystemMetrics());
    } catch(e) {setError(e instanceof Error?e.message:'Request failed.');}
    finally {setLoading(false);}
  },[kind]);
  useEffect(()=>{void Promise.resolve().then(load);},[load]);
  async function replay(id?:string) {
    setBusy(true);setMessage('');
    try {if(id) await dlqApi.replayMessage(id);else await dlqApi.replayAll();setMessage('Demo replay simulated; no Kafka messages were sent.');await load();}
    catch(e) {setMessage(e instanceof Error?e.message:'Replay failed.');}
    finally {setBusy(false);}
  }
  const rows = kind==='audit'?audit.filter(a=>(!entityType||a.entityType===entityType)&&(!action||a.action===action)&&[a.entityId,a.description,a.performedBy].join(' ').toLowerCase().includes(search.toLowerCase())):dlq.filter(d=>[d.messageId,d.originalTradeId,d.topic].join(' ').toLowerCase().includes(search.toLowerCase()));
  const content=rows.slice(page*10,page*10+10);
  return <div>
    <div className="page-header"><h1 className="page-title">{kind==='audit'?'Audit Trail':kind==='dlq'?'Replay & Dead Letter Queue':'System Monitoring'}</h1></div>
    <button className="btn btn-secondary mb-4" disabled={loading||busy} onClick={()=>void load()}>Refresh</button>
    {kind==='dlq'&&!IS_MOCK_MODE?<div className="alert alert-info">This backend has no Kafka DLQ or replay endpoints. Use explicit mock mode to explore the demo.</div>:<>
    {kind==='dlq'&&<><div className="alert alert-info">Demo records and simulated replay only.</div><button className="btn btn-secondary mb-4" disabled={busy} onClick={()=>void replay()}>Simulate Replay All</button></>}
    {message&&<div className="alert alert-info">{message}</div>}
    {kind!=='monitoring'&&<div className="filter-bar"><input aria-label="Search" className="form-control" placeholder="Search..." value={search} onChange={e=>{setSearch(e.target.value);setPage(0);}}/>
      {kind==='audit'&&<><select aria-label="Entity type" className="form-control" value={entityType} onChange={e=>{setEntityType(e.target.value);setPage(0);}}><option value="">All entity types</option>{[...new Set(audit.map(a=>a.entityType))].map(t=><option key={t}>{t}</option>)}</select>
      <select aria-label="Action" className="form-control" value={action} onChange={e=>{setAction(e.target.value);setPage(0);}}><option value="">All actions</option>{[...new Set(audit.map(a=>a.action))].map(t=><option key={t}>{t}</option>)}</select></>}
    </div>}
    {loading?<LoadingState/>:error?<ErrorState message={error} onRetry={load}/>:kind==='monitoring'?<div className="section-grid section-grid-3">{metrics.map(m=><div className="card" key={m.name}><div className="card-body"><strong>{m.name}</strong><p>{m.value} {m.unit}</p></div></div>)}</div>:!rows.length?<EmptyState title="No records" description="No records match these filters."/>:<div className="card">
      <div className="table-container"><table><thead><tr><th>Record</th><th>Details</th><th>Data</th></tr></thead><tbody>
      {content.map(r=>'auditId' in r?<tr key={r.auditId}><td>{r.entityType}<p>{r.entityId}</p></td><td>{r.action}<p>{r.description}</p><span>{r.performedBy} ? {r.timestamp}</span></td><td><JsonViewer label="Before" data={r.before||{}}/><JsonViewer label="After" data={r.after||{}}/></td></tr>:<tr key={r.messageId}><td>{r.messageId}<p>{r.originalTradeId}</p></td><td>{r.failureReason}<p>{r.topic} ? Retries: {r.retryCount} ? {r.status}</p></td><td><button className="btn btn-secondary" disabled={busy} onClick={()=>void replay(r.messageId)}>Simulate Replay</button></td></tr>)}
      </tbody></table></div><Pagination currentPage={page} totalPages={Math.ceil(rows.length/10)} totalElements={rows.length} pageSize={10} onPageChange={setPage}/>
    </div>}
    </>}
  </div>;
}
