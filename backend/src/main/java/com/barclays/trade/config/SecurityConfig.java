package com.barclays.trade.config;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.csrf.CsrfTokenRequestAttributeHandler;
import org.springframework.security.web.csrf.HttpSessionCsrfTokenRepository;
import static org.springframework.security.config.Customizer.withDefaults;

@Configuration
@EnableWebSecurity
@EnableConfigurationProperties(SecurityConfig.Accounts.class)
public class SecurityConfig {
    @ConfigurationProperties("app.auth")
    public record Accounts(List<Account> users) {
        public Accounts {
            if (users == null) users = List.of(new Account("user", "DemoUser123!", "USER"),
                    new Account("admin", "DemoAdmin123!", "SYSTEM_ADMIN"));
        }
    }
    public record Account(String username, String password, String role) {}

    @Bean public UserDetailsService users(Accounts accounts) {
        var encoder = new BCryptPasswordEncoder();
        var manager = new InMemoryUserDetailsManager();
        for (var account : accounts.users()) {
            if (account.username() == null || account.username().isBlank() || account.password() == null
                    || account.password().isBlank() || !List.of("USER", "SYSTEM_ADMIN").contains(account.role()))
                throw new IllegalArgumentException("Each app.auth.users entry needs username, password and USER or SYSTEM_ADMIN role");
            String hash = account.password();
            if (!hash.startsWith("$2a$") && !hash.startsWith("$2b$") && !hash.startsWith("$2y$")) hash = encoder.encode(hash);
            manager.createUser(User.withUsername(account.username()).password("{bcrypt}" + hash).roles(account.role()).build());
        }
        return manager;
    }

    @Bean SecurityFilterChain applicationSecurity(HttpSecurity http) throws Exception {
        return http.cors(withDefaults())
                .csrf(csrf -> csrf.csrfTokenRepository(new HttpSessionCsrfTokenRepository())
                        .csrfTokenRequestHandler(new CsrfTokenRequestAttributeHandler()))
                .authorizeHttpRequests(auth -> auth
                        .dispatcherTypeMatchers(jakarta.servlet.DispatcherType.ERROR).permitAll()
                        .requestMatchers("/actuator/health", "/actuator/health/**", "/actuator/prometheus", "/actuator/info",
                                "/api/v1/health/**", "/api/v1/auth/csrf", "/api/v1/auth/login").permitAll()
                        .anyRequest().hasAnyRole("USER", "SYSTEM_ADMIN"))
                .exceptionHandling(errors -> errors.authenticationEntryPoint((request, response, failure) -> response.sendError(401)))
                .formLogin(form -> form.loginProcessingUrl("/api/v1/auth/login")
                        .successHandler((request, response, auth) -> response.setStatus(204))
                        .failureHandler((request, response, failure) -> response.sendError(401, "Invalid username or password")))
                .logout(logout -> logout.logoutUrl("/api/v1/auth/logout").invalidateHttpSession(true)
                        .deleteCookies("JSESSIONID").logoutSuccessHandler((request, response, auth) -> response.setStatus(204)))
                .build();
    }
}
