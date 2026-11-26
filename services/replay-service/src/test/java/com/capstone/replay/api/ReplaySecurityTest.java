package com.capstone.replay.api;

import com.capstone.replay.config.SecurityConfig;
import com.capstone.replay.config.WebConfig;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.junit.jupiter.web.SpringJUnitWebConfig;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;
import jakarta.servlet.Filter;
import jakarta.servlet.http.Cookie;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringJUnitWebConfig({SecurityConfig.class,WebConfig.class,ReplaySecurityTest.Web.class})
class ReplaySecurityTest {
    static final HttpServer owner;
    static {
        try {
            owner=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
            owner.createContext("/session",exchange->{
                String cookie=exchange.getRequestHeaders().getFirst("Cookie");
                if(cookie==null||cookie.contains("expired")){exchange.sendResponseHeaders(401,-1);exchange.close();return;}
                String role=cookie.contains("admin")?"SYSTEM_ADMIN":"USER";
                byte[] data=("{\"username\":\"verified-actor\",\"roles\":[\""+role+"\"],\"csrfToken\":\"token\"}").getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type","application/json");
                exchange.sendResponseHeaders(200,data.length);exchange.getResponseBody().write(data);exchange.close();
            });owner.start();
        }catch(Exception e){throw new ExceptionInInitializerError(e);}
    }
    @DynamicPropertySource static void properties(DynamicPropertyRegistry properties) {
        properties.add("BACKEND_SESSION_URL",()->"http://127.0.0.1:"+owner.getAddress().getPort()+"/session");
        properties.add("replay.cors-allowed-origins",()->"http://localhost:5173");
    }
    @AfterAll static void stop(){owner.stop(0);}
    @Configuration @EnableWebMvc static class Web {@Bean Endpoints endpoints(){return new Endpoints();}}
    @RestController static class Endpoints {
        @GetMapping("/api/replay/overview") String overview(){return "global-data";}
        @PostMapping("/api/replay/{id}") String replay(java.security.Principal principal){return principal.getName();}
        @GetMapping("/actuator/prometheus") String metrics(){return "metric 1";}
    }
    @Autowired WebApplicationContext context;
    MockMvc api;
    @BeforeEach void setup(){api=MockMvcBuilders.webAppContextSetup(context)
            .addFilters((Filter)context.getBean("springSecurityFilterChain")).build();}
    @Test void directPortRejectsAnonymousAndExpiredSessions() throws Exception {
        api.perform(get("/api/replay/overview")).andExpect(status().isUnauthorized());
        api.perform(get("/api/replay/overview").cookie(new Cookie("JSESSIONID","expired"))).andExpect(status().isUnauthorized());
        api.perform(get("/actuator/prometheus")).andExpect(status().isOk());
    }
    @Test void bothRolesReadButOnlyAdminReplaysWithValidCsrf() throws Exception {
        for(String role:new String[]{"user","admin"}) api.perform(get("/api/replay/overview").cookie(new Cookie("JSESSIONID",role)))
                .andExpect(status().isOk()).andExpect(content().string("global-data"));
        api.perform(post("/api/replay/M1").cookie(new Cookie("JSESSIONID","user")).header("X-CSRF-TOKEN","token"))
                .andExpect(status().isForbidden());
        api.perform(post("/api/replay/batch").cookie(new Cookie("JSESSIONID","user")).header("X-CSRF-TOKEN","token"))
                .andExpect(status().isForbidden());
        api.perform(post("/api/replay/M1").cookie(new Cookie("JSESSIONID","admin"))).andExpect(status().isForbidden());
        api.perform(post("/api/replay/M1").cookie(new Cookie("JSESSIONID","admin")).header("X-CSRF-TOKEN","token")
                .param("replayedBy","spoofed")).andExpect(status().isOk()).andExpect(content().string("verified-actor"));
    }
}
