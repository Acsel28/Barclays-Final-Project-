import {useAuth} from '../components/Auth';
import {useCallback,useEffect,useRef,useState} from 'react';
import {replayApi,replayLabels,tradeId,payloadData} from '../services/replayApi';
import type {ReplayOverview,ReplayStatus,KafkaMonitoring} from '../services/replayApi';
import {LoadingState,ErrorState,EmptyState} from '../components/shared/States';
import {Pagination} from '../components/shared/Pagination';
import {JsonViewer} from '../components/shared/JsonViewer';

const errorText=(e:unknown)=>e instanceof Error?e.message:'Request failed.';

export function ReplayPage() {
  const canReplay=useAuth().user?.roles.includes('SYSTEM_ADMIN')===true;
  const [data,setData]=useState<ReplayOverview>();
  const [page,setPage]=useState(0);
  const [search,setSearch]=useState('');
  const [status,setStatus]=useState('');
  const [topic,setTopic]=useState('');
  const [selected,setSelected]=useState<string[]>([]);
  const [confirm,setConfirm]=useState<string[]|null>(null);
  const [loading,setLoading]=useState(true);
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState('');
  const [notice,setNotice]=useState('');
  const [noticeError,setNoticeError]=useState(false);
  const locked=useRef(false);
  const version=useRef(0);
  const load=useCallback(async(quiet=false)=>{
    const current=++version.current;
    if(!quiet) setLoading(true);
    try {
      const result=await replayApi.overview({page,size:10,search,status,topic});
      if(current!==version.current)return;
      setData(result);setError('');
      setSelected(ids=>ids.filter(id=>result.content.some(row=>row.entry.messageId===id&&row.decision==='REPLAYABLE')));
      if(page>0&&page*10>=result.totalElements)setPage(Math.max(0,Math.ceil(result.totalElements/10)-1));
    } catch(e) {if(current===version.current)setError(errorText(e));}
    finally {if(current===version.current)setLoading(false);}
  },[page,search,status,topic]);
  const reload=useRef(load);
  useEffect(()=>{reload.current=load;},[load]);
  useEffect(()=>{
    const timer=window.setTimeout(()=>void load(),250);
    const poll=window.setInterval(()=>{if(!locked.current)void load(true);},10000);
    return()=>{window.clearTimeout(timer);window.clearInterval(poll);};
  },[load]);
  async function replay() {
    if(!canReplay||locked.current||!confirm?.length)return;
    const ids=[...confirm];locked.current=true;setBusy(true);setNotice('');setConfirm(null);
    try {
      if(ids.length===1) {
        await replayApi.replay(ids[0]);setNotice('Replay published to Kafka for processing.');
        setNoticeError(false);
      } else {
        const result=await replayApi.batch(ids);
        setNotice(result.published+' published, '+result.rejected+' rejected, '+result.failed+' failed. '+
          result.results.filter(r=>r.status!=='PUBLISHED').map(r=>r.messageId+': '+r.status).join('; '));
        setNoticeError(result.rejected>0||result.failed>0);
      }
    } catch(e) {setNotice(errorText(e));setNoticeError(true);}
    finally {
      setSelected([]);await reload.current(true);locked.current=false;setBusy(false);
    }
  }
  const reset=()=>{++version.current;setLoading(true);setPage(0);setSelected([]);};
  return <div>
    <div className="page-header"><h1 className="page-title">Replay &amp; Dead Letter Queue</h1></div>
    <div className="alert alert-info">Live Kafka data. Replay republishes through existing trade validation.
      No new DLQ observed is an inference, not a confirmation of trade completion.
      Replay history and counters are held in memory by the existing service.</div>
    <div className="flex items-center gap-3 wrap mt-4 mb-4">
      <button className="btn btn-secondary" disabled={loading||busy} onClick={()=>void load()}>Refresh</button>
      <button className="btn btn-primary" disabled={!canReplay||busy||loading||!!error||!selected.length}
        onClick={()=>setConfirm(selected)}>Replay selected ({selected.length})</button>
    </div>
    {!canReplay&&<p className="text-sm text-secondary mb-4">SYSTEM_ADMIN access is required to replay messages. You can view all DLQ data.</p>}
    {busy&&<div role="status" className="alert alert-info">Publishing replay requests...</div>}
    {notice&&<div role={noticeError?'alert':'status'} className={noticeError?'alert alert-error':'alert alert-success'}>{notice}</div>}
    <div className="filter-bar">
      <input aria-label="Search DLQ" className="form-control" placeholder="Search trade, message or failure" value={search}
        onChange={e=>{setSearch(e.target.value);reset();}}/>
      <select aria-label="Replay status" className="form-control" value={status} onChange={e=>{setStatus(e.target.value);reset();}}>
        <option value="">All statuses</option>{Object.entries(replayLabels).map(([key,label])=><option key={key} value={key}>{label}</option>)}
      </select>
      <select aria-label="Original topic" className="form-control" value={topic} onChange={e=>{setTopic(e.target.value);reset();}}>
        <option value="">All topics</option>{data?.topics.map(t=><option key={t}>{t}</option>)}
      </select>
    </div>
    {loading?<LoadingState/>:error?<ErrorState message={error} onRetry={()=>void load()}/>:!data?.content.length?
      <EmptyState title="No dead-letter messages" description="No messages match these filters."/>:
      <div className="card"><div className="table-container"><table><thead><tr>
        <th>Select</th><th>Trade / Message</th><th>Failure</th><th>Time / Retries</th><th>Status / Actions</th>
      </tr></thead><tbody>{data.content.map(row=>{
        const e=row.entry;const checked=selected.includes(e.messageId);
        return <tr key={e.messageId}>
          <td><input type="checkbox" aria-label={'Select '+e.messageId} checked={checked}
            disabled={!canReplay||busy||row.decision!=='REPLAYABLE'||(!checked&&selected.length>=data.batchMax)}
            onChange={()=>setSelected(ids=>checked?ids.filter(id=>id!==e.messageId):[...ids,e.messageId])}/></td>
          <td>{tradeId(e)}<p>{e.messageId}</p><JsonViewer label="Message details" data={{...e,payload:payloadData(e),lastReplay:row.last}}/></td>
          <td>{e.errorMessage||e.errorClass||'Unknown failure'}<p>{e.originalTopic} | {e.failedStage} | {e.errorType}</p></td>
          <td>{new Date(e.firstFailureTs||e.observedAt).toLocaleString()}<p>Processing retries: {e.retryCount}</p>
            <p>Replays: {row.last?.replayCount??e.allHeaders?.replayCount??0}</p></td>
          <td>{replayLabels[row.decision as ReplayStatus]}<p><button className="btn btn-secondary"
            disabled={!canReplay||busy||row.decision!=='REPLAYABLE'} onClick={()=>setConfirm([e.messageId])}>Replay</button></p></td>
        </tr>;
      })}</tbody></table></div>
      <Pagination currentPage={page} totalPages={Math.ceil(data.totalElements/10)} totalElements={data.totalElements}
        pageSize={10} onPageChange={p=>{++version.current;setLoading(true);setPage(p);setSelected([]);}}/>
      <p className="card-body">Maximum {data.batchMax} messages per batch. Status refreshes every 10 seconds.</p></div>}
    {confirm&&<div className="modal-overlay"><div className="modal" role="dialog" aria-modal="true" aria-labelledby="replay-title">
      <div className="modal-header"><h2 id="replay-title" className="modal-title">Confirm replay</h2></div>
      <div className="modal-body">Replay {confirm.length} message(s) to their original Kafka topics?
        Existing retry limits and validation apply.
        <ul>{confirm.map(id=><li key={id}>{id}</li>)}</ul></div>
      <div className="modal-footer"><button autoFocus className="btn btn-secondary" onClick={()=>setConfirm(null)}>Cancel</button>
        <button className="btn btn-primary" disabled={busy} onClick={()=>void replay()}>Confirm replay</button></div>
    </div></div>}
  </div>;
}

export function KafkaMonitor() {
  const [data,setData]=useState<KafkaMonitoring>();
  const [error,setError]=useState('');
  const [loading,setLoading]=useState(true);
  const load=useCallback(async()=>{
    setLoading(true);
    try {setData(await replayApi.monitoring());setError('');}
    catch{setError('Kafka monitoring is currently unavailable. Refresh to try again.');}finally{setLoading(false);}
  },[]);
  useEffect(()=>{void Promise.resolve().then(load);},[load]);
  return <section className="card mb-4"><div className="card-body">
    <div className="flex items-center justify-between gap-3 wrap mb-4">
      <div><h2 className="card-title">Kafka Pipeline</h2><p className="card-subtitle">Live broker, topic and replay summary</p></div>
      <button className="btn btn-secondary" disabled={loading} onClick={()=>void load()}>Refresh Kafka</button>
    </div>
    {loading?<LoadingState/>:error?<ErrorState message={error} onRetry={load}/>:data&&<>
      {data.error&&<div role="alert" className="alert alert-error">Some Kafka data is unavailable. Refresh to try again.</div>}
      <div className="section-grid section-grid-3">
        {[['Broker health',(data.health==='UP'?'Healthy':data.health==='DOWN'?'Unavailable':'Degraded')+(data.brokers===undefined?'':' ('+data.brokers+' broker'+(data.brokers===1?'':'s')+')')],
          ['DLQ messages',data.dlqMessages],['Replay publishes',data.replayPublished],
          ['Replay publish failures',data.replayFailed],['Replay rejections',data.replayRejected],
          ['Consumer lag',data.consumerLag]].map(([label,value])=><div key={label}><span className="text-sm text-secondary">{label}</span><p className="font-semibold">{value}</p></div>)}
      </div>
      {data.topics.length>0&&<div className="table-container"><table><thead><tr><th>Key topic</th><th>Log end offset (sum of partitions)</th></tr></thead>
        <tbody>{data.topics.map(t=><tr key={t.name}><td>{t.name}</td><td>{t.logEndOffset}</td></tr>)}</tbody></table></div>}
      <p className="text-xs text-secondary mt-4">Topic offsets show cumulative activity, not throughput. Replay totals reset when the service restarts;
        publication confirms Kafka delivery, not trade completion. The DLQ count includes replayed records.</p>
    </>}
  </div></section>;
}
