import {formatSwiftConfirmation} from '../src/utils/format';
import type {Confirmation} from '../src/types';
import {backend} from '../src/services/backendApi';
import {analyticsApi} from '../src/services/analyticsApi';
import assert from 'node:assert/strict';
import {AxiosError} from 'axios';
import {client,setCsrfToken,sessionClient} from '../src/services/apiClient';
import axios from 'axios';
import {replayClient,replayApi,tradeId} from '../src/services/replayApi';
import {tradeApi,exceptionApi,workItemApi,dashboardApi,confirmationApi,auditApi,dlqApi,IS_MOCK_MODE} from '../src/services/api';
import {mockExceptions,mockWorkItems} from '../src/mock/mockData';

const stamp = '2026-11-02T08:00:00Z';
const docs: Record<string,unknown> = {
  '/trades': [
    {tradeId:'T1',sourceSystemTradeId:'SOURCE-1',productType:'FX_OPTION',status:'CONFIRMED',receivedAt:stamp,updatedAt:stamp,tradeDetails:{tradeDate:'2026-11-02',parties:[{partyRole:'COUNTERPARTY',partyId:'PTY-CP-101'}],economics:{notionalAmount:1000},nonEconomicTerms:{confirmationMethod:'ELECTRONIC'}}},
    {tradeId:'T2',sourceSystemTradeId:'SOURCE-2',productType:'FX_OPTION',status:'EXCEPTION',receivedAt:stamp,updatedAt:stamp,tradeDetails:{parties:[]}},
  ],
  '/exceptions':[{exceptionId:'E2',tradeId:'T2',category:'MISSING_STATIC_REFERENCE_DATA',description:'Counterparty missing',ownerQueue:'REFERENCE_DATA',priority:'HIGH',status:'OPEN',createdAt:stamp}],
  '/work-items':[{workItemId:'W2',exceptionId:'E2',tradeId:'T2',title:'Remediate',ownerQueue:'REFERENCE_DATA',priority:'HIGH',status:'OPEN',createdAt:stamp,comments:[]}],
  '/confirmations':[{confirmationId:'C1',tradeId:'T1',templateId:'FX_OPTION_STANDARD',status:'GENERATED',generatedAt:stamp,content:'SIMULATED CONFIRMATION'}],
  '/audit':[{auditId:'A1',tradeId:'T1',action:'CONFIRMATION_GENERATED',details:'C1',performedBy:'SYSTEM',timestamp:stamp}],
  '/dashboard/summary':{totalTrades:2,confirmedTrades:1,exceptionTrades:1,stpRate:50},
};
docs['/exceptions/E2'] = (docs['/exceptions'] as unknown[])[0];
docs['/work-items/W2'] = (docs['/work-items'] as unknown[])[0];
docs['/confirmations/C1'] = (docs['/confirmations'] as unknown[])[0];
const calls: string[] = [];
client.defaults.adapter = async config => {
  calls.push(config.method+' '+config.url);
  if(config.method !== 'get') throw new AxiosError('offline','ERR_NETWORK',config);
  const url=new URL(config.url || '', 'http://fixture');
  let value = docs[url.pathname];
  if(url.pathname==='/trades'&&url.searchParams.has('page')) {
    const params=url.searchParams;
    let rows=(docs['/trades'] as {tradeId:string;sourceSystemTradeId:string;productType:string}[]).slice();
    if(params.get('search'))rows=rows.filter(t=>(t.tradeId+' '+t.sourceSystemTradeId).includes(params.get('search')!));
    if(params.get('confirmationStatus')==='GENERATED')rows=rows.filter(t=>t.tradeId==='T1');
    const page=Number(params.get('page')),size=Number(params.get('size'));
    value={content:rows.slice(page*size,page*size+size),totalElements:rows.length,totalPages:Math.ceil(rows.length/size),currentPage:page,pageSize:size};
  }
  if(value === undefined) throw new AxiosError('not found','ERR_BAD_REQUEST',config,undefined,{data:{message:'Record not found.'},status:404,statusText:'Not Found',headers:{},config});
  return {data:{success:true,message:'OK',data:value},status:200,statusText:'OK',headers:{},config};
};
if(IS_MOCK_MODE) {
  assert.ok((await tradeApi.getTrades({},0,10)).content.length);
  const item = mockWorkItems[0];
  await workItemApi.addComment(item.workItemId,'Demo comment','Analyst');
  assert.equal((await workItemApi.getWorkItemById(item.workItemId))?.comments?.at(-1)?.content,'Demo comment');
  assert.equal(calls.length,0);
  console.log('PASS: explicit mock mode reads/mutations make no backend calls.');
} else {
  const ts = await tradeApi.getTrades({search:'SOURCE',productType:'FX_OPTION'},1,1);
  assert.equal(ts.totalElements,2);assert.equal(ts.content[0].processingStatus,'EXCEPTION_CREATED');assert.equal(ts.totalPages,2);
  const confirmed = await tradeApi.getTrades({confirmationStatus:'GENERATED'},0,10);
  assert.equal(confirmed.content[0].confirmationId,'C1');assert.equal(confirmed.content[0].economicTerms.notionalAmount,1000);
  assert.equal(confirmed.content[0].processingTimeline.length,1);
  const ex = await exceptionApi.getExceptionById('E2');
  assert.equal(ex?.category,'MISSING_STATIC_DATA');assert.equal(ex?.assignedOwnerQueue,'Reference Data');assert.equal(ex?.workItemId,'W2');
  assert.equal((await exceptionApi.getManualReviewQueue()).totalElements,1);
  assert.equal((await confirmationApi.getConfirmationById('C1'))?.content,'SIMULATED CONFIRMATION');
  assert.equal((await workItemApi.getWorkItemById('W2'))?.category,'MISSING_STATIC_DATA');
  assert.equal((await dashboardApi.getKPIs()).openExceptions,1);
  assert.equal((await auditApi.getAuditTrail({action:'CONFIRMATION_GENERATED'})).totalElements,1);
  const mockBefore = JSON.stringify([mockExceptions,mockWorkItems]);
  await assert.rejects(exceptionApi.updateExceptionStatus('E2','IN_PROGRESS'),/Backend unavailable/);
  await assert.rejects(workItemApi.addComment('W2','Comment','Analyst'),/Backend unavailable/);
  assert.equal(JSON.stringify([mockExceptions,mockWorkItems]),mockBefore);
  replayClient.defaults.adapter=async config=>{throw new AxiosError('offline','ERR_NETWORK',config);};
  await assert.rejects(dlqApi.replayMessage('D1'),/Replay service unavailable/);
  await assert.rejects(tradeApi.getTradeById('absent'),/Record not found/);
  console.log('PASS: DTO mappings, search, filters, pagination, relationships, KPI/audit data, errors, and failed-mutation isolation.');
}

// Confirmation download only: binary payload, useful errors and explicit mock behavior.
if (IS_MOCK_MODE) {
  await assert.rejects(confirmationApi.downloadDocument('C1'), /requires backend mode/);
} else {
  client.defaults.adapter = async config => {
    const path = config.url || '';
    if (path.includes('/missing/')) {
      throw new AxiosError('not found','ERR_BAD_REQUEST',config,undefined,{
        data:new Blob([JSON.stringify({message:'Confirmation not found.'})],{type:'application/json'}),
        status:404,statusText:'Not Found',headers:{},config,
      });
    }
    if (path.includes('/offline/')) throw new AxiosError('offline','ERR_NETWORK',config);
    const valid = !path.includes('/invalid/');
    const blob = new Blob([valid ? '%PDF-1.7 test payload' : 'invalid file'],{type:'application/pdf'});
    assert.equal(config.responseType,'blob');
    return {data:blob,status:200,statusText:'OK',headers:{'content-type':'application/pdf'},config};
  };
  const download = await confirmationApi.downloadDocument('C1');
  assert.equal(download.filename,'confirmation-C1.pdf');
  assert.ok((await download.blob.text()).startsWith('%PDF-'));
  await assert.rejects(confirmationApi.downloadDocument('missing'),/Confirmation not found/);
  await assert.rejects(confirmationApi.downloadDocument('offline'),/Backend unavailable/);
  await assert.rejects(confirmationApi.downloadDocument('invalid'),/valid PDF/);
}
console.log('PASS: confirmation PDF download and error handling.');

// Analytics always uses backend responses; no mock intelligence is substituted.
if(IS_MOCK_MODE) {
  assert.throws(()=>analyticsApi.clusters(),/requires real backend data/);
  await assert.rejects(analyticsApi.refresh(3),/requires real backend data/);
} else {
  const paths:string[]=[];
  client.defaults.adapter=async config=>{
    paths.push(config.url||'');
    const data=config.url?.includes('/recommendations?')
      ? {content:[],totalElements:0,totalPages:0,currentPage:2,pageSize:5}
      : {modelVersion:'v1',effectiveClusters:3,clusters:[],assignments:[]};
    return {data:{success:true,message:'OK',data},status:200,statusText:'OK',headers:{},config};
  };
  assert.equal((await analyticsApi.clusters()).effectiveClusters,3);
  assert.equal((await analyticsApi.refresh(3)).modelVersion,'v1');
  assert.equal((await analyticsApi.recommendations(2,'HIGH','EXCEPTION_REVIEW','T1')).currentPage,2);
  assert.ok(paths.some(p=>p.includes('priority=HIGH')&&p.includes('tradeId=T1')&&p.includes('page=2')));
}
console.log('PASS: analytics API routing and explicit backend-only behavior.');

// Replay service returns raw bodies, independently of the backend API envelope.
replayClient.defaults.adapter=async config=>{
  if(config.url==='/batch') {
    assert.deepEqual(JSON.parse(config.data),{messageIds:['M1','M2']});
    return {data:{requested:2,published:1,rejected:1,failed:0,results:[
      {messageId:'M1',status:'PUBLISHED'},{messageId:'M2',status:'MAX_REPLAYS'}]},
      status:200,statusText:'OK',headers:{},config};
  }
  assert.equal(config.url,'/overview');
  assert.equal(config.params.status,'REPLAYABLE');
  return {data:{content:[],totalElements:0,batchMax:50,topics:[]},status:200,statusText:'OK',headers:{},config};
};
assert.equal((await replayApi.overview({page:0,size:10,status:'REPLAYABLE'})).batchMax,50);
assert.equal((await replayApi.batch(['M1','M2'])).rejected,1);
replayClient.defaults.adapter=async config=>{
  throw new AxiosError('rejected','ERR_BAD_REQUEST',config,undefined,{
    data:{error:'MAX_REPLAYS'},status:429,statusText:'Too Many Requests',headers:{},config});
};
await assert.rejects(replayApi.replay('M1'),/MAX_REPLAYS/);
assert.equal(tradeId({payload:'{"trade":{"tradeId":"T123"}}',key:'fallback'} as Parameters<typeof tradeId>[0]),'T123');
console.log('PASS: replay raw API responses, batch partial outcomes, validation errors and trade identity.');

// Monitoring uses only whitelisted availability flags; raw payloads and server errors stay private.
client.defaults.adapter=async config=>{
  assert.equal(config.method,'get');
  assert.equal(config.url,'/health/couchdb');
  return {data:{application:'UP',database:'UP',internalConfiguration:'must-not-render'},
    status:200,statusText:'OK',headers:{},config};
};
const liveHealth=await backend.metrics();
assert.deepEqual(liveHealth.map(m=>m.value),['Reachable','UP']);
assert.ok(liveHealth.every(m=>m.status==='healthy'));
assert.equal(JSON.stringify(liveHealth).includes('must-not-render'),false);
client.defaults.adapter=async config=>{
  throw new AxiosError('private infrastructure diagnostic','ERR_NETWORK',config);
};
const unavailableHealth=await backend.metrics();
assert.ok(unavailableHealth.every(m=>m.value==='Unavailable'&&m.status==='degraded'));
assert.equal(JSON.stringify(unavailableHealth).includes('private infrastructure'),false);
console.log('PASS: live monitoring flags, unavailable states and private diagnostic isolation.');

// Added electronic preview must use this confirmation's snapshot, not the latest amended trade.
const snapshotConfirmation = {
  confirmationId:'C-SNAPSHOT', tradeId:'T1', templateId:'FX_OPTION_STANDARD', status:'GENERATED', generatedAt:stamp,
  tradeVersion:2, contractFinancialDecimals:{'economics.notionalAmount':'12345678901234567890.123456789','economics.strike':'1.000000000000000001'},
  contractTermsSnapshot:{version:2,productType:'FX_OPTION',tradeDate:'2026-11-02',effectiveDate:'2026-11-03',maturityDate:'2027-11-03',
    parties:[{partyRole:'BANK',partyId:'STORED-BANK'},{partyRole:'COUNTERPARTY',partyId:'STORED-CP'}],
    economics:{notionalAmount:1,notionalCurrency:'USD',optionType:'CALL',buySell:'BUY',strike:1,underlier:'EUR/USD',premiumAmount:12000,premiumCurrency:'USD'},
    nonEconomicTerms:{confirmationMethod:'ELECTRONIC',jurisdiction:'UK'}},
};
client.defaults.adapter=async config=>{
  const data=config.url?.startsWith('/confirmations/') ? snapshotConfirmation : [{
    tradeId:'T1',productType:'FX_OPTION',tradeDetails:{tradeDate:'2030-01-01',
      parties:[{partyRole:'COUNTERPARTY',partyId:'LIVE-CHANGED-CP'}],economics:{notionalAmount:999},nonEconomicTerms:{confirmationMethod:'PAPER'}}}];
  return {data:{success:true,message:'OK',data},status:200,statusText:'OK',headers:{},config};
};
const storedPreview=(await backend.confirmations('C-SNAPSHOT'))[0];
assert.equal(storedPreview.nonEconomicTerms.confirmationMethod,'PAPER'); // Original preview mapping retained.
assert.ok(storedPreview.swiftMessage?.includes(':22: AMEND'));
for (const expected of ['STORED-BANK','STORED-CP','12345678901234567890.123456789','1.000000000000000001',
  'EFFECTIVE DATE: 20261103','MATURITY DATE: 20271103','SIMULATION ONLY - NOT TRANSMITTED VIA SWIFT']) {
  assert.ok(storedPreview.swiftMessage?.includes(expected),expected);
}
assert.equal(storedPreview.swiftMessage?.includes('LIVE-CHANGED-CP'),false);
const minimal:Confirmation={...storedPreview,swiftMessage:undefined,economicTerms:{},parties:[],nonEconomicTerms:{confirmationMethod:'PAPER'}};
assert.equal(formatSwiftConfirmation(minimal),'');
assert.equal(formatSwiftConfirmation({...minimal,nonEconomicTerms:{}}),'');
const electronic=formatSwiftConfirmation({...minimal,nonEconomicTerms:{confirmationMethod:'ELECTRONIC'}});
assert.ok(electronic.includes(':82A: NOT PROVIDED'));
assert.ok(electronic.includes('STRIKE RATE: NOT PROVIDED'));
assert.ok(electronic.includes(':22: NOT PROVIDED'));
assert.equal(electronic.includes('BARCLAYS'),false); // No fabricated party identifier.
console.log('PASS: separate simulated SWIFT message, exact snapshot terms, historical dates and electronic-only display.');

const secured=sessionClient(axios.create());
secured.defaults.adapter=async config=>{
  assert.equal(config.withCredentials,true);
  assert.equal(config.headers.get('X-CSRF-TOKEN'),'session-token');
  return {data:{},status:200,statusText:'OK',headers:{},config};
};
setCsrfToken('session-token');
await secured.post('/mutation',{});
setCsrfToken('');
console.log('PASS: session clients send credentials and CSRF tokens on mutations.');
