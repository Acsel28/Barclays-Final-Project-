import {get,client,apiError,IS_MOCK_MODE} from './apiClient';
import type {ClusterResult,ClusterProfile,RecommendationSummary,RecommendationsPage,SimilarTrade,ClusterAssignment} from '../types/analytics';
import type {PagedResult} from '../types';

function requireBackend() {if(IS_MOCK_MODE) throw new Error('Analytics requires real backend data. Disable mock mode to use this feature.');}
export const analyticsApi = {
  clusters() {requireBackend();return get<ClusterResult>('/analytics/clusters');},
  async refresh(k:number):Promise<ClusterResult> {
    requireBackend();
    try {
      const response=await client.post<{success:boolean;message:string;data:ClusterResult}>('/analytics/clusters/refresh',null,{params:{k}});
      if(!response.data.success) throw new Error(response.data.message);
      return response.data.data;
    } catch(error) {throw new Error(apiError(error));}
  },
  members(id:number,version:string,page:number) {
    requireBackend();const params=new URLSearchParams({modelVersion:version,page:String(page),size:'10'});
    return get<PagedResult<ClusterProfile>>('/analytics/clusters/'+id+'/trades?'+params);
  },
  recommendations(page:number,priority='',type='',tradeId='') {
    requireBackend();const params=new URLSearchParams({page:String(page),size:'5'});
    if(priority)params.set('priority',priority);if(type)params.set('type',type);if(tradeId)params.set('tradeId',tradeId);
    return get<RecommendationsPage>('/analytics/recommendations?'+params);
  },
  summary() {requireBackend();return get<RecommendationSummary>('/analytics/recommendations/summary');},
  assignment(id:string) {requireBackend();return get<ClusterAssignment>('/analytics/trades/'+encodeURIComponent(id)+'/cluster');},
  similar(id:string) {requireBackend();return get<SimilarTrade[]>('/analytics/trades/'+encodeURIComponent(id)+'/similar');},
};
