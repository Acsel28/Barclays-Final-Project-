import {useCallback,useEffect,useState} from 'react';
import {auditApi,dashboardApi} from '../services/api';
import type {AuditEntry,SystemMetric} from '../types';
import {LoadingState,ErrorState,EmptyState} from '../components/shared/States';
import {Pagination} from '../components/shared/Pagination';
import {JsonViewer} from '../components/shared/JsonViewer';

import {ReplayPage,KafkaMonitor} from './KafkaOperations';

export function OperationsPage({kind}: {kind:'audit'|'dlq'|'monitoring'}) {
  return kind==='dlq'?<ReplayPage/>:<OtherOperationsPage kind={kind}/>;
}

function OtherOperationsPage({kind}: {kind:'audit'|'monitoring'}) {
  const [audit,setAudit] = useState<AuditEntry[]>([]);
  const [metrics,setMetrics] = useState<SystemMetric[]>([]);
  const [search,setSearch] = useState('');
  const [entityType,setEntityType] = useState('');
  const [action,setAction] = useState('');
  const [page,setPage] = useState(0);
  const [loading,setLoading] = useState(true);
  const [error,setError] = useState('');
  const load = useCallback(async()=>{
    setLoading(true);setError('');
    try {
      if(kind==='audit') setAudit((await auditApi.getAuditTrail({},0,Number.MAX_SAFE_INTEGER)).content);
      else setMetrics(await dashboardApi.getSystemMetrics());
    } catch(e) {setError(e instanceof Error?e.message:'Request failed.');}
    finally {setLoading(false);}
  },[kind]);
  useEffect(()=>{void Promise.resolve().then(load);},[load]);
  const rows = audit.filter(a=>(!entityType||a.entityType===entityType)&&(!action||a.action===action)&&[a.entityId,a.description,a.performedBy].join(' ').toLowerCase().includes(search.toLowerCase()));
  const content=rows.slice(page*10,page*10+10);
  return <div>
    <div className="page-header"><h1 className="page-title">{kind==='audit'?'Audit Trail':'System Monitoring'}</h1></div>
    <button className="btn btn-secondary mb-4" disabled={loading} onClick={()=>void load()}>Refresh</button>
    {kind==='monitoring'&&<><KafkaMonitor/><p className="alert alert-info">The general system metrics below are illustrative.</p></>}
    {kind!=='monitoring'&&<div className="filter-bar"><input aria-label="Search" className="form-control" placeholder="Search..." value={search} onChange={e=>{setSearch(e.target.value);setPage(0);}}/>
      {kind==='audit'&&<><select aria-label="Entity type" className="form-control" value={entityType} onChange={e=>{setEntityType(e.target.value);setPage(0);}}><option value="">All entity types</option>{[...new Set(audit.map(a=>a.entityType))].map(t=><option key={t}>{t}</option>)}</select>
      <select aria-label="Action" className="form-control" value={action} onChange={e=>{setAction(e.target.value);setPage(0);}}><option value="">All actions</option>{[...new Set(audit.map(a=>a.action))].map(t=><option key={t}>{t}</option>)}</select></>}
    </div>}
    {loading?<LoadingState/>:error?<ErrorState message={error} onRetry={load}/>:kind==='monitoring'?<div className="section-grid section-grid-3">{metrics.map(m=><div className="card" key={m.name}><div className="card-body"><strong>{m.name}</strong><p>{m.value} {m.unit}</p></div></div>)}</div>:!rows.length?<EmptyState title="No records" description="No records match these filters."/>:<div className="card">
      <div className="table-container"><table><thead><tr><th>Record</th><th>Details</th><th>Data</th></tr></thead><tbody>
      {content.map(r=><tr key={r.auditId}><td>{r.entityType}<p>{r.entityId}</p></td><td>{r.action}<p>{r.description}</p><span>{r.performedBy} | {r.timestamp}</span></td><td><JsonViewer label="Before" data={r.before||{}}/><JsonViewer label="After" data={r.after||{}}/></td></tr>)}
      </tbody></table></div><Pagination currentPage={page} totalPages={Math.ceil(rows.length/10)} totalElements={rows.length} pageSize={10} onPageChange={setPage}/>
    </div>}
  </div>;
}
