package com.barclays.trade.health;

import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Status;
import org.springframework.http.HttpMethod;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;
import java.util.List;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.*;

class CouchDbReadinessTests {
    @Test void runningDaemonWithoutIdempotencyDatabaseIsNotReady() {
        var builder=RestClient.builder().baseUrl("http://couchdb:5984");
        var server=MockRestServiceServer.bindTo(builder).build();
        server.expect(requestTo("http://couchdb:5984/_up")).andRespond(withSuccess());
        for(String db:List.of("trades","exceptions","confirmations","workitems","reference_data","audit"))
            server.expect(requestTo("http://couchdb:5984/"+db)).andExpect(method(HttpMethod.GET)).andRespond(withSuccess());
        server.expect(requestTo("http://couchdb:5984/idempotency")).andRespond(withResourceNotFound());
        assertThat(new CouchDbHealthIndicator(builder.build()).health().getStatus()).isEqualTo(Status.DOWN);
        server.verify();
    }
    @Test void initializedDatabasesAreReadyWithoutAnyWrites() {
        var builder=RestClient.builder().baseUrl("http://couchdb:5984");
        var server=MockRestServiceServer.bindTo(builder).build();
        for(String path:List.of("_up","trades","exceptions","confirmations","workitems","reference_data","audit","idempotency"))
            server.expect(requestTo("http://couchdb:5984/"+path)).andExpect(method(HttpMethod.GET)).andRespond(withSuccess());
        assertThat(new CouchDbHealthIndicator(builder.build()).health().getStatus()).isEqualTo(Status.UP);
        server.verify();
    }
}
