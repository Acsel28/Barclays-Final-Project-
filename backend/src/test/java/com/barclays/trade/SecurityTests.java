package com.barclays.trade;

import com.barclays.trade.config.SecurityConfig;
import com.barclays.trade.controller.AuthController;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Bean;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.test.context.junit.jupiter.web.SpringJUnitWebConfig;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringJUnitWebConfig({SecurityConfig.class, AuthController.class, SecurityTests.Web.class})
class SecurityTests {
    @Configuration @EnableWebMvc static class Web {
        @Bean Endpoints endpoints() { return new Endpoints(); }
    }
    @RestController static class Endpoints {
        @GetMapping("/api/v1/trades") public String trades() { return "GLOBAL-TRADE"; }
        @GetMapping("/actuator/prometheus") public String metrics() { return "metric 1"; }
    }
    @Autowired WebApplicationContext context;
    @Autowired UserDetailsService users;
    MockMvc api;
    @BeforeEach void setup() { api=MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build(); }
    @Test void anonymousApisAreProtectedButMetricsAndCsrfRemainAvailable() throws Exception {
        api.perform(get("/api/v1/trades")).andExpect(status().isUnauthorized());
        api.perform(get("/api/v1/auth/csrf")).andExpect(status().isOk()).andExpect(jsonPath("$.token").isNotEmpty());
        api.perform(get("/actuator/prometheus")).andExpect(status().isOk());
    }
    @Test void bothRolesSeeIdenticalGlobalData() throws Exception {
        for(String role : new String[]{"USER","SYSTEM_ADMIN"})
            api.perform(get("/api/v1/trades").with(user(role).roles(role))).andExpect(status().isOk())
                    .andExpect(content().string("GLOBAL-TRADE"));
    }
    @Test void additionalConfiguredAccountsAcceptBCryptWithoutDoubleHashing() {
        String hash=new org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder().encode("another-secret");
        var configured=new SecurityConfig().users(new SecurityConfig.Accounts(java.util.List.of(
                new SecurityConfig.Account("analyst2",hash,"USER"))));
        assertThat(configured.loadUserByUsername("analyst2").getPassword()).isEqualTo("{bcrypt}"+hash);
        assertThat(configured.loadUserByUsername("analyst2").getAuthorities()).extracting("authority").containsExactly("ROLE_USER");
    }
    @Test void adminLoginAlsoCreatesARefreshableSession() throws Exception {
        var result=api.perform(post("/api/v1/auth/login").with(csrf()).param("username","admin").param("password","DemoAdmin123!"))
                .andExpect(status().isNoContent()).andReturn();
        api.perform(get("/api/v1/auth/session").session((org.springframework.mock.web.MockHttpSession)result.getRequest().getSession(false)))
                .andExpect(status().isOk()).andExpect(jsonPath("$.roles[0]").value("SYSTEM_ADMIN"));
    }
    @Test void loginRequiresCorrectPasswordAndCsrfAndLogoutInvalidatesSession() throws Exception {
        assertThat(users.loadUserByUsername("user").getPassword()).startsWith("{bcrypt}$2");
        api.perform(post("/api/v1/auth/login").param("username","user").param("password","DemoUser123!"))
                .andExpect(status().isForbidden());
        api.perform(post("/api/v1/auth/login").with(csrf()).param("username","user").param("password","wrong"))
                .andExpect(status().isUnauthorized());
        var login=api.perform(post("/api/v1/auth/login").with(csrf()).param("username","user").param("password","DemoUser123!"))
                .andExpect(status().isNoContent()).andReturn();
        var session=(org.springframework.mock.web.MockHttpSession)login.getRequest().getSession(false);
        api.perform(get("/api/v1/auth/session").session(session)).andExpect(status().isOk())
                .andExpect(jsonPath("$.username").value("user")).andExpect(jsonPath("$.roles[0]").value("USER"));
        api.perform(post("/api/v1/auth/logout").session(session).with(csrf())).andExpect(status().isNoContent());
        assertThat(session.isInvalid()).isTrue();
    }
}
