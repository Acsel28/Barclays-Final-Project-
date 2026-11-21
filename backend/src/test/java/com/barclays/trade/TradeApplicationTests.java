package com.barclays.trade;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
        "app.couchdb.username=test-user",
        "app.couchdb.password=test-password",
        "spring.kafka.listener.auto-startup=false",
        "app.outbox.enabled=false"
})
class TradeApplicationTests {

	@Test
	void contextLoads() {
	}

}
