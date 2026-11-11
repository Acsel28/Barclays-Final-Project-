package com.barclays.trade.service;

import com.barclays.trade.controller.AnalyticsController;
import com.barclays.trade.exception.GlobalExceptionHandler;
import com.barclays.trade.repository.*;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.server.ResponseStatusException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class AnalyticsTests {
    private static final Instant NOW=Instant.parse("2026-11-07T12:00:00Z");
    static List<Map<String,Object>> seeds(String table) throws Exception {
        return new tools.jackson.databind.ObjectMapper().readValue(
                Path.of("..","database","seed","analytics-v1",table+".json").toFile(),
                new tools.jackson.core.type.TypeReference<List<Map<String,Object>>>() {});
    }
    static Map<String,Object> trade(String id,double amount,String currency) {
        return new HashMap<>(Map.of("tradeId",id,"productType","FX_OPTION","status","CONFIRMED",
                "receivedAt","2026-11-01T10:00:00Z","updatedAt","2026-11-01T10:02:00Z",
                "tradeDetails",new HashMap<>(Map.of("economics",new HashMap<>(Map.of("notionalAmount",amount,
                        "notionalCurrency",currency)),"nonEconomicTerms",Map.of("jurisdiction","UK")))));
    }
    @Test void seedDocumentsDeserializeIntoExistingDatabaseModels() throws Exception {
        var mapper=new tools.jackson.databind.ObjectMapper();
        for(var row:seeds("trades"))assertNotNull(mapper.convertValue(row,com.barclays.trade.model.Trade.class).getTradeDetails());
        for(var row:seeds("exceptions"))assertNotNull(mapper.convertValue(row,com.barclays.trade.model.TradeException.class).getCategory());
        for(var row:seeds("workitems"))assertNotNull(mapper.convertValue(row,com.barclays.trade.model.WorkItem.class).getExceptionId());
        for(var row:seeds("confirmations"))assertNotNull(mapper.convertValue(row,com.barclays.trade.model.Confirmation.class).getGeneratedAt());
        for(var row:seeds("audit"))assertNotNull(mapper.convertValue(row,com.barclays.trade.model.AuditEvent.class).getTimestamp());
    }
    @Test void emptyAndInsufficientDataDoNotInventGroups() {
        var empty=ClusteringService.fit(List.of(),List.of(),3,NOW);
        assertEquals(0,empty.result().effectiveClusters());assertTrue(empty.result().assignments().isEmpty());
        var small=ClusteringService.fit(List.of(trade("1",100,"USD"),trade("2",200,"USD")),List.of(),3,NOW);
        assertEquals(0,small.result().effectiveClusters());assertEquals(2,small.result().eligibleRecords());
    }
    @Test void identicalObservationsProduceOneNonemptyCluster() {
        var rows=List.of(trade("1",100,"USD"),trade("2",100,"USD"),trade("3",100,"USD"));
        var result=ClusteringService.fit(rows,List.of(),3,NOW).result();
        assertEquals(1,result.effectiveClusters());assertEquals(3,result.clusters().getFirst().tradeCount());
        assertEquals(3,result.assignments().size());
    }
    @Test void realSeedFeaturesAreDeterministicAndStatisticsRetainCurrencyUnits() throws Exception {
        var trades=seeds("trades");var exceptions=seeds("exceptions");
        var first=ClusteringService.fit(trades,exceptions,3,NOW);
        var shuffled=new ArrayList<>(trades);Collections.reverse(shuffled);
        var second=ClusteringService.fit(shuffled,exceptions,3,NOW);
        assertEquals(first.result().assignments(),second.result().assignments());
        assertEquals(72,first.result().assignments().size());
        assertEquals(72,first.result().clusters().stream().mapToInt(ClusteringService.ClusterSummary::tradeCount).sum());
        assertTrue(first.result().iterations()<=100);
        assertEquals(3,first.result().effectiveClusters());
        for(var cluster:first.result().clusters())for(var entry:cluster.amountsByCurrency().entrySet()){
            var members=new ArrayList<ClusteringService.TradeProfile>();
            for(int i=0;i<first.profiles().size();i++)if(first.labels()[i]==cluster.clusterId()&&first.profiles().get(i).currency().equals(entry.getKey()))members.add(first.profiles().get(i));
            assertEquals(members.stream().mapToDouble(ClusteringService.TradeProfile::amount).average().orElseThrow(),entry.getValue().averageAmount(),0.01);
        }
        assertTrue(first.result().clusters().stream().anyMatch(c->c.openExceptions()>0));
    }
    @Test void missingNanExtremeAndFutureFieldsProduceFiniteVectors() {
        var invalid=trade("bad",Double.NaN,"USD");
        invalid.put("receivedAt","2999-01-01T00:00:00Z");invalid.put("updatedAt","invalid");
        var model=ClusteringService.fit(List.of(invalid,trade("huge",1e300,"JPY"),trade("normal",100,"USD"),
                Map.of("tradeId","incomplete")),List.of(),3,NOW);
        assertEquals(1,model.result().excludedRecords());
        for(var row:model.vectors())for(double value:row)assertTrue(Double.isFinite(value));
        assertNull(model.profiles().stream().filter(p->p.tradeId().equals("bad")).findFirst().orElseThrow().amount());
    }
    @Test void summariesUseCacheRefreshValidatesAndMembersUseSnapshotVersion() throws Exception {
        var trades=mock(TradeRepository.class);var exceptions=mock(ExceptionRepository.class);
        when(trades.findAll()).thenReturn(seeds("trades"));when(exceptions.findAll()).thenReturn(seeds("exceptions"));
        var service=new ClusteringService(trades,exceptions,3,600);
        var first=service.summary();assertSame(first,service.summary());
        verify(trades,times(1)).findAll();verify(exceptions,times(1)).findAll();
        assertFalse(service.members(0,first.modelVersion()).isEmpty());
        assertEquals(400,assertThrows(ResponseStatusException.class,()->service.refresh(11)).getStatusCode().value());
        service.refresh(2);
        assertEquals(409,assertThrows(ResponseStatusException.class,()->service.members(0,first.modelVersion())).getStatusCode().value());
        assertEquals(404,assertThrows(ResponseStatusException.class,()->service.tradeCluster("absent")).getStatusCode().value());
    }
    @Test void recommendationsAreEvidenceBasedRankedAndDeterministic() throws Exception {
        var model=ClusteringService.fit(seeds("trades"),seeds("exceptions"),3,NOW);
        var result=RecommendationService.compute(model);
        assertEquals(result,RecommendationService.compute(model));
        assertFalse(result.recommendations().isEmpty());
        assertTrue(result.recommendations().stream().anyMatch(r->r.source().equals("CLUSTER_DERIVED")));
        assertTrue(result.recommendations().stream().anyMatch(r->r.type().equals("SIMILAR_RESOLUTION")));
        assertTrue(result.recommendations().stream().anyMatch(r->r.type().equals("UNUSUAL_VALUE")));
        assertEquals(result.recommendations().size(),result.recommendations().stream().map(RecommendationService.Recommendation::recommendationId).distinct().count());
        int last=101;
        for(var recommendation:result.recommendations()){
            assertTrue(recommendation.relevanceScore()<=last);last=recommendation.relevanceScore();
            assertFalse(recommendation.explanation().isBlank());
            if(recommendation.type().equals("SIMILAR_RESOLUTION"))assertFalse(recommendation.relatedTradeIds().isEmpty());
        }
        assertTrue(result.scoreMeaning().contains("Neither is a calibrated probability"));
    }
    @Test void noHistoricalResolutionIsFabricatedWhenEvidenceMissing() {
        var model=ClusteringService.fit(List.of(trade("1",100,"USD"),trade("2",100,"USD"),trade("3",100,"USD")),List.of(),3,NOW);
        var result=RecommendationService.compute(model);
        assertTrue(result.recommendations().isEmpty());
        assertTrue(RecommendationService.compute(ClusteringService.fit(List.of(),List.of(),3,NOW)).recommendations().isEmpty());
    }
    @Test void analyticsHttpEndpointsValidateAndPaginate() throws Exception {
        var trades=mock(TradeRepository.class);var exceptions=mock(ExceptionRepository.class);
        when(trades.findAll()).thenReturn(seeds("trades"));when(exceptions.findAll()).thenReturn(seeds("exceptions"));
        var clustering=new ClusteringService(trades,exceptions,3,600);
        var recommendations=new RecommendationService(clustering);
        var mvc=MockMvcBuilders.standaloneSetup(new AnalyticsController(clustering,recommendations))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
        mvc.perform(get("/api/v1/analytics/clusters")).andExpect(status().isOk()).andExpect(jsonPath("$.data.eligibleRecords").value(72));
        mvc.perform(post("/api/v1/analytics/clusters/refresh").param("k","1")).andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/analytics/clusters/refresh").param("k","abc")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/analytics/clusters/0/trades").param("size","2")).andExpect(status().isOk()).andExpect(jsonPath("$.data.content.length()").value(2));
        mvc.perform(get("/api/v1/analytics/recommendations").param("priority","HIGH").param("size","3"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.data.pageSize").value(3));
        mvc.perform(get("/api/v1/analytics/recommendations").param("priority","INVALID")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/analytics/recommendations").param("page","-1")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/analytics/trades/absent/similar")).andExpect(status().isNotFound());
        mvc.perform(get("/api/v1/analytics/recommendations/summary")).andExpect(status().isOk()).andExpect(jsonPath("$.data.byType").exists());
    }
}
