import {useState} from 'react';
import {tradeApi,IS_MOCK_MODE} from '../../services/api';
export function SubmitTrade({onSubmitted}: {onSubmitted:()=>void}) {
  const [open,setOpen] = useState(false);
  const [payload,setPayload] = useState('');
  const [busy,setBusy] = useState(false);
  const [error,setError] = useState('');
  function show() {
    const id = 'DEMO-'+Date.now();
    const day = new Date().toISOString().slice(0,10);
    setPayload(JSON.stringify({
      messageHeader:{messageId:'MSG-'+id,correlationId:id,eventType:'NEW_TRADE',schemaVersion:'1.0',createdTimestamp:new Date().toISOString()},
      trade:{tradeId:id,sourceSystemTradeId:'SRC-'+id,productType:'FX_OPTION',tradeDate:day,effectiveDate:day,maturityDate:'2030-12-31',
        parties:[{partyRole:'BANK',partyId:'BARCLAYS'},{partyRole:'COUNTERPARTY',partyId:'PTY-CP-101'}],
        economics:{notionalAmount:1000000,notionalCurrency:'USD',buySell:'BUY',optionType:'CALL',strike:1.1,underlier:'EUR/USD',premiumAmount:10000,premiumCurrency:'USD'},
        nonEconomicTerms:{jurisdiction:'UK',confirmationMethod:'ELECTRONIC',templateHint:'FX_OPTION_STANDARD'}}
    },null,2));setError('');setOpen(true);
  }
  async function submit() {
    setBusy(true);setError('');
    try {await tradeApi.submitTrade(JSON.parse(payload) as unknown);setOpen(false);onSubmitted();}
    catch(e) {setError(e instanceof Error?e.message:'Trade submission failed.');}
    finally {setBusy(false);}
  }
  return <><button className="btn btn-primary mb-4" disabled={IS_MOCK_MODE} onClick={show}>Submit Trade</button>
    {open&&<div className="modal-overlay"><div className="modal" style={{maxWidth:760}}><div className="modal-header"><div className="modal-title">Submit Trade</div></div><div className="modal-body">
      <p className="text-sm text-secondary">The sample follows the backend FX option rules. Change the counterparty ID to an unknown value to demonstrate an exception and work item.</p>
      {error&&<div className="alert alert-error" role="alert">{error}</div>}
      <textarea aria-label="Trade JSON" className="form-control" style={{height:350,fontFamily:'monospace'}} value={payload} onChange={e=>setPayload(e.target.value)} disabled={busy}/>
    </div><div className="modal-footer"><button className="btn btn-secondary" disabled={busy} onClick={()=>setOpen(false)}>Cancel</button><button className="btn btn-primary" disabled={busy} onClick={()=>void submit()}>{busy?'Processing...':'Submit'}</button></div></div></div>}
  </>;
}
