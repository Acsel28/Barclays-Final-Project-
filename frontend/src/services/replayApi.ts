import axios from 'axios';
import {sessionClient} from './apiClient';

export const replayClient = sessionClient(axios.create({
  baseURL: import.meta.env.VITE_REPLAY_API_BASE_URL || 'http://localhost:8085/api/replay',
  timeout: 180000, // Batch requests are rate limited by the replay service.
}));
export type ReplayStatus = 'REPLAYABLE'|'NOT_REPLAYABLE'|'IN_FLIGHT'|'ALREADY_SUCCEEDED'|'MAX_REPLAYS'|'NOT_FOUND';
export interface DlqEntry {
  messageId:string; key:string|null; payload:string; originalTopic:string;
  originalPartition:number; originalOffset:number; failedStage:string;
  failedByService:string; errorType:string; errorClass:string; errorMessage:string;
  retryCount:number; firstFailureTs:string|null; observedAt:string;
  dlqPartition:number; dlqOffset:number; allHeaders:Record<string,string>;
}
export interface ReplayRow {
  decision:ReplayStatus; entry:DlqEntry;
  last:{replayCount:number; replayedAt:string; replayId:string}|null;
}
export interface ReplayOverview {
  content:ReplayRow[]; totalElements:number; batchMax:number; topics:string[];
}
export interface KafkaMonitoring {
  health:string; brokers?:number; error?:string; dlqMessages:number; dlqRecords:number;
  replayPublished:number; replayFailed:number; replayRejected:number;
  consumerLag:string; topics:{name:string; logEndOffset:number}[];
}
async function request<T>(method:'get'|'post',url:string,data?:unknown,params?:object):Promise<T> {
  try { return (await replayClient.request<T>({method,url,data,params,timeout:method==='get'?15000:180000})).data; }
  catch(error) {
    if(axios.isAxiosError(error)) {
      const reason = (error.response?.data as {error?:string})?.error;
      throw new Error(reason || (error.response ? 'Replay service request failed ('+error.response.status+').' :
        'Replay service unavailable. Check the service on port 8085. Refresh before retrying a replay.'));
    }
    throw error;
  }
}
export const replayApi = {
  overview:(params:{page:number;size:number;search?:string;status?:string;topic?:string}) =>
    request<ReplayOverview>('get','/overview',undefined,params),
  replay:(id:string) => request<{replayId:string;messageId:string}>('post','/'+encodeURIComponent(id)),
  batch:(messageIds:string[]) => request<{requested:number;published:number;rejected:number;failed:number;
    results:{messageId:string;status:string}[]}>('post','/batch',{messageIds}),
  monitoring:() => request<KafkaMonitoring>('get','/monitoring'),
};
export function tradeId(entry:DlqEntry):string {
  try {
    const payload = JSON.parse(entry.payload);
    return payload.trade?.tradeId || payload.tradeId || entry.key || 'Unavailable';
  } catch { return entry.key || 'Unavailable'; }
}
export function payloadData(entry:DlqEntry):unknown {
  try { return JSON.parse(entry.payload); } catch { return entry.payload; }
}
export const replayLabels:Record<ReplayStatus,string> = {
  REPLAYABLE:'Ready to replay', NOT_REPLAYABLE:'Permanent failure', IN_FLIGHT:'Replay in progress',
  ALREADY_SUCCEEDED:'No new DLQ observed', MAX_REPLAYS:'Replay limit reached', NOT_FOUND:'Not found',
};
