import {useCallback,useEffect,useRef,useState} from 'react';
import {Link} from 'react-router-dom';
import {BarChart,Bar,XAxis,YAxis,Tooltip,ResponsiveContainer,CartesianGrid} from 'recharts';
import {analyticsApi} from '../../services/analyticsApi';
import {IS_MOCK_MODE} from '../../services/apiClient';
import type {ClusterResult,ClusterProfile,RecommendationsPage,RecommendationSummary,SimilarTrade,ClusterAssignment} from '../../types/analytics';
import type {PagedResult} from '../../types';
import {LoadingState,ErrorState,EmptyState} from '../shared/States';
import {Pagination} from '../shared/Pagination';
import {formatCurrency,formatDateTime,priorityBadgeClass} from '../../utils/format';

function useRead<T>(read:()=>Promise<T>) {
  const [data,setData]=useState<T|null>(null);
  const [loading,setLoading]=useState(!IS_MOCK_MODE);
  const [error,setError]=useState('');
  const version=useRef(0);
  const reload=useCallback(async()=>{
    if(IS_MOCK_MODE)return;
    const id=++version.current;setLoading(true);setError('');
    try {const value=await read();if(id===version.current)setData(value);}
    catch(e){if(id===version.current)setError(e instanceof Error?e.message:'Unable to load analytics.');}
    finally{if(id===version.current)setLoading(false);}
  },[read]);
  const invalidate=useCallback(()=>{version.current++;},[]);
  useEffect(()=>{void Promise.resolve().then(reload);return invalidate;},[reload,invalidate]);
  return {data,setData,loading,error,reload};
}
const friendlyLabel=(value:string)=>value.toLowerCase().replace(/_/g,' ').replace(/^./,c=>c.toUpperCase());
const mockNotice=<div className="alert alert-info">Clustering and smart recommendations require backend mode and actual stored records.</div>;

export function TradeClusters() {
  const read=useCallback(()=>analyticsApi.clusters(),[]);
  const {data,setData,loading,error,reload}=useRead<ClusterResult>(read);
  const [k,setK]=useState(3);const [busy,setBusy]=useState(false);const [actionError,setActionError]=useState('');
  const [selected,setSelected]=useState<number|null>(null);const [page,setPage]=useState(0);
  const membersRead=useCallback(()=>selected===null||!data?Promise.resolve(null):analyticsApi.members(selected,data.modelVersion,page),[selected,data,page]);
  const members=useRead<PagedResult<ClusterProfile>|null>(membersRead);
  async function refresh() {
    setBusy(true);setActionError('');
    try{const result=await analyticsApi.refresh(k);setData(result);setSelected(null);setPage(0);}
    catch(e){setActionError(e instanceof Error?e.message:'Refresh failed.');}
    finally{setBusy(false);}
  }
  return <div className="card mb-5">
    <div className="card-header"><div><div className="card-title">Trade Clustering</div><div className="card-subtitle">K-Means groups learned from stored trade attributes and exception history</div></div>
      <div className="flex items-center gap-2"><label className="text-sm" htmlFor="cluster-count">Clusters</label>
        <select id="cluster-count" className="form-control" style={{width:65}} value={k} disabled={busy||IS_MOCK_MODE} onChange={e=>setK(Number(e.target.value))}>{[2,3,4,5,6,7,8,9,10].map(n=><option key={n}>{n}</option>)}</select>
        <button className="btn btn-secondary btn-sm" disabled={busy||loading||IS_MOCK_MODE} onClick={()=>void refresh()}>{busy?'Refreshing...':'Refresh model'}</button></div>
    </div>
    <div className="card-body">
      {IS_MOCK_MODE?mockNotice:loading?<LoadingState/>:error?<ErrorState message={error} onRetry={reload}/>:!data?null:<>
      {actionError&&<div role="alert" className="alert alert-error">{actionError}</div>}
      <p className="text-sm text-secondary">Snapshot: {formatDateTime(data.computedAt)} | {data.eligibleRecords} eligible / {data.totalRecords} records | {data.effectiveClusters} clusters</p>
      <p className="text-sm text-secondary">{data.message}</p>
      {!data.clusters.length?<EmptyState title="Not enough trade history" description="Seed or process at least three trades, then refresh the model."/>:<>
        <ResponsiveContainer width="100%" height={180}><BarChart data={data.clusters.map(c=>({name:'Cluster '+c.clusterId,count:c.tradeCount}))}>
          <CartesianGrid strokeDasharray="3 3"/><XAxis dataKey="name"/><YAxis allowDecimals={false}/><Tooltip/><Bar dataKey="count" name="Trades" fill="#245B83" radius={[3,3,0,0]}/>
        </BarChart></ResponsiveContainer>
        <div className="section-grid section-grid-2">
          {data.clusters.map(c=><div key={c.clusterId} className="card"><div className="card-body">
            <div className="flex justify-between"><strong>Cluster {c.clusterId} | {c.tradeCount} trades</strong><button className="btn btn-ghost btn-sm" onClick={()=>{setSelected(c.clusterId);setPage(0);}}>View members</button></div>
            {Object.entries(c.amountsByCurrency).map(([currency,s])=><p className="text-sm" key={currency}>Mean notional: {formatCurrency(s.averageAmount,currency)} ({s.count} records)</p>)}
            {c.characteristics.map(line=><p key={line} className="text-xs text-secondary">{line}</p>)}
            <div className="text-sm">Representative trades: {c.representativeTradeIds.map(id=><Link key={id} to={'/trades/'+id} className="btn btn-ghost btn-sm">{id}</Link>)}</div>
          </div></div>)}
        </div>
      </>}
      {selected!==null&&<div className="mt-4"><strong>Cluster {selected} members</strong>
        {members.loading?<LoadingState/>:members.error?<ErrorState message={members.error} onRetry={members.reload}/>:members.data&&<>
          <div className="table-container"><table><thead><tr><th>Trade</th><th>Product</th><th>Value</th><th>State</th><th>Open exceptions</th></tr></thead><tbody>
            {members.data.content.map(t=><tr key={t.tradeId}><td><Link to={'/trades/'+t.tradeId}>{t.tradeId}</Link></td><td>{t.productType}</td><td>{formatCurrency(t.amount??undefined,t.currency)}</td><td>{t.status}</td><td>{t.openExceptions}</td></tr>)}
          </tbody></table></div>
          <Pagination currentPage={members.data.currentPage} totalPages={members.data.totalPages} totalElements={members.data.totalElements} pageSize={members.data.pageSize} onPageChange={setPage}/>
        </>}
      </div>}
      </>}
    </div>
  </div>;
}

export function SmartRecommendations({tradeId}: {tradeId?:string}) {
  const [page,setPage]=useState(0);const [priority,setPriority]=useState('');const [type,setType]=useState('');
  const read=useCallback(()=>analyticsApi.recommendations(page,priority,type,tradeId),[page,priority,type,tradeId]);
  const {data,loading,error,reload}=useRead<RecommendationsPage>(read);
  const summaryRead=useCallback(()=>analyticsApi.summary(),[]);
  const summary=useRead<RecommendationSummary>(summaryRead);
  const clusterRead=useCallback(()=>tradeId?analyticsApi.assignment(tradeId):Promise.resolve(null),[tradeId]);
  const assignment=useRead<ClusterAssignment|null>(clusterRead);
  const similarRead=useCallback(()=>tradeId?analyticsApi.similar(tradeId):Promise.resolve([]),[tradeId]);
  const similar=useRead<SimilarTrade[]>(similarRead);
  return <div className="card mb-5"><div className="card-header"><div><div className="card-title">Smart Recommendations</div><div className="card-subtitle">Suggested next steps for analyst review</div></div>
    <button className="btn btn-secondary btn-sm" disabled={loading||IS_MOCK_MODE} onClick={()=>{void reload();void summary.reload();void similar.reload();void assignment.reload();}}>Refresh</button></div>
    <div className="card-body">
      {IS_MOCK_MODE?mockNotice:<>
        {tradeId&&assignment.data&&<div className="recommendation-context mb-4">
          <strong>Cluster {assignment.data.clusterId}</strong>
          <span className="text-sm text-secondary">Distance from group centre: {assignment.data.distanceToCentroid.toFixed(2)}. Lower means a closer fit, not lower risk.</span>
        </div>}
        {tradeId&&assignment.loading&&<p className="text-sm text-secondary">Loading cluster insights...</p>}
        {tradeId&&assignment.error&&<p className="text-sm text-secondary">Cluster insights are currently unavailable.</p>}
        {summary.error&&<p role="alert" className="text-sm text-secondary">Recommendation summary is currently unavailable.</p>}
        {summary.data&&<p className="text-xs text-secondary mb-4">Updated {formatDateTime(summary.data.computedAt)} | {summary.data.total} suggestions across the portfolio</p>}
        <div className="filter-bar recommendation-filters">
          <select aria-label="Recommendation priority" className="form-control" value={priority} onChange={e=>{setPriority(e.target.value);setPage(0);}}><option value="">All priorities</option>{['CRITICAL','HIGH','MEDIUM','LOW'].map(p=><option key={p}>{p}</option>)}</select>
          <select aria-label="Recommendation type" className="form-control" value={type} onChange={e=>{setType(e.target.value);setPage(0);}}><option value="">All types</option>{['EXCEPTION_REVIEW','RECURRING_EXCEPTION','PENDING_AGE','UNUSUAL_VALUE','MISSING_INFORMATION','SIMILAR_RESOLUTION','CLUSTER_PATTERN'].map(t=><option key={t} value={t}>{friendlyLabel(t)}</option>)}</select>
        </div>
        {loading?<LoadingState/>:error?<ErrorState message={error} onRetry={reload}/>:!data?.content.length?<EmptyState title="No recommendations" description="No suggestions match the available snapshot and selected filters."/>:<>
          {data.content.map(r=><article key={r.recommendationId} className="recommendation-item">
            <div className="flex items-center gap-2 wrap">
              <span className={'badge '+priorityBadgeClass(r.priority)}>{r.priority}</span>
              <span className="text-sm text-secondary">{friendlyLabel(r.type)}</span>
              <span className="text-xs text-secondary recommendation-relevance">Relevance {r.relevanceScore}/100</span>
            </div>
            <h3 className="recommendation-title">{r.action}</h3>
            <p className="text-sm text-secondary">{r.explanation}</p>
            <div className="recommendation-links">
              <Link to={'/trades/'+r.tradeId}>Trade {r.tradeId}</Link>
              {r.relatedTradeIds.length>0&&<span className="text-xs text-secondary">Related trades:</span>}
              {r.relatedTradeIds.map(id=><Link key={id} className="btn btn-ghost btn-sm" to={'/trades/'+id}>{id}</Link>)}
            </div>
          </article>)}
          <Pagination currentPage={data.currentPage} totalPages={data.totalPages} totalElements={data.totalElements} pageSize={data.pageSize} onPageChange={setPage}/>
        </>}
        <p className="text-xs text-secondary mt-4">{summary.data?.scoreMeaning||'Relevance ranks operational attention; it is not a probability.'}</p>
        {tradeId&&<div className="mt-4"><h3 className="card-title">Similar earlier trades</h3>
          <p className="text-xs text-secondary mb-4">Similarity is an index from 0 to 1. Higher means closer historical resemblance, not the likelihood of the same outcome.</p>
          {similar.loading?<LoadingState/>:similar.error?<ErrorState message="Similar trade history is currently unavailable." onRetry={similar.reload}/>:!similar.data?.length?<p className="text-sm text-secondary">Insufficient comparable earlier history.</p>:
            <div className="table-container"><table><thead><tr><th>Trade</th><th>Status</th><th>Similarity index</th></tr></thead><tbody>
              {similar.data.map(t=><tr key={t.tradeId}><td><Link to={'/trades/'+t.tradeId}>{t.tradeId}</Link></td><td>{friendlyLabel(t.status)}</td><td>{t.similarityScore.toFixed(2)} / 1</td></tr>)}
            </tbody></table></div>}
        </div>}

      </>}
    </div></div>;
}
