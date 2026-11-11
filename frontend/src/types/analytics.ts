import type {PagedResult} from './index';
export interface ClusterProfile {
  tradeId: string; productType: string; currency: string; jurisdiction: string; status: string;
  amount: number | null; processingHours: number | null; pendingHours: number | null;
  exceptionCount: number; openExceptions: number;
}
export interface Cluster {
  clusterId: number; tradeCount: number;
  amountsByCurrency: Record<string,{count:number;averageAmount:number;minimumAmount:number;maximumAmount:number}>;
  averageCompletedProcessingHours: number | null; averagePendingAgeHours: number | null;
  exceptionAffectedTrades: number; openExceptions: number; products: Record<string,number>;
  characteristics: string[]; representativeTradeIds: string[];
}
export interface ClusterResult {
  modelVersion: string; computedAt: string; requestedClusters: number; effectiveClusters: number;
  totalRecords: number; eligibleRecords: number; excludedRecords: number; iterations: number;
  features: string[]; clusters: Cluster[]; message: string;
}
export interface Recommendation {
  recommendationId: string; tradeId: string; type: string; priority: 'LOW'|'MEDIUM'|'HIGH'|'CRITICAL';
  source: string; relevanceScore: number; action: string; explanation: string; relatedTradeIds: string[];
}
export interface RecommendationSummary {
  modelVersion:string; computedAt:string; total:number; byType:Record<string,number>; byPriority:Record<string,number>; scoreMeaning:string;
}
export interface ClusterAssignment {tradeId:string;clusterId:number;distanceToCentroid:number}
export interface SimilarTrade {tradeId:string;similarityScore:number;status:string;recordedResolutionNotes:string[]}
export type RecommendationsPage = PagedResult<Recommendation>;
