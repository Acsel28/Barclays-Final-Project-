package com.capstone.replay.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.List;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.filter.OncePerRequestFilter;
import static org.springframework.security.config.Customizer.withDefaults;

/** Browser sessions remain owned by backend; no authentication in Kafka processing. */
@Configuration
@org.springframework.security.config.annotation.web.configuration.EnableWebSecurity
public class SecurityConfig {
    public record Session(String username, List<String> roles, String csrfToken) {}

    @Bean SecurityFilterChain replaySecurity(HttpSecurity http,
            @Value("${BACKEND_SESSION_URL:http://localhost:8080/api/v1/auth/session}") String sessionUrl) throws Exception {
        var factory = new JdkClientHttpRequestFactory(java.net.http.HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3)).build());
        factory.setReadTimeout(Duration.ofSeconds(5));
        RestClient backend = RestClient.builder().requestFactory(factory).build();
        var sessions = new OncePerRequestFilter() {
            @Override protected boolean shouldNotFilter(HttpServletRequest request) {
                return !request.getRequestURI().startsWith("/api/") || "OPTIONS".equals(request.getMethod());
            }
            @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                    FilterChain chain) throws IOException, ServletException {
                String cookie = request.getHeader("Cookie");
                if (cookie == null) { response.sendError(401); return; }
                Session session;
                try {
                    session = backend.get().uri(sessionUrl).header("Cookie", cookie).retrieve().body(Session.class);
                } catch (RestClientResponseException failure) {
                    response.sendError(failure.getStatusCode().value() == 401 ? 401 : 503); return;
                } catch (RuntimeException failure) { response.sendError(503, "Session validation unavailable"); return; }
                if (session == null || session.username() == null || session.roles() == null) {
                    response.sendError(401); return;
                }
                if (!List.of("GET", "HEAD", "OPTIONS").contains(request.getMethod())) {
                    String token = request.getHeader("X-CSRF-TOKEN");
                    if (token == null || session.csrfToken() == null || !MessageDigest.isEqual(
                            token.getBytes(StandardCharsets.UTF_8), session.csrfToken().getBytes(StandardCharsets.UTF_8))) {
                        response.sendError(403, "Invalid CSRF token"); return;
                    }
                }
                var authorities = session.roles().stream().filter(role -> List.of("USER", "SYSTEM_ADMIN").contains(role))
                        .map(role -> new SimpleGrantedAuthority("ROLE_" + role)).toList();
                SecurityContextHolder.getContext().setAuthentication(
                        new UsernamePasswordAuthenticationToken(session.username(), null, authorities));
                chain.doFilter(request, response);
            }
        };
        return http.cors(withDefaults())
                // Mutations validate the owning backend session's CSRF token above.
                .csrf(csrf -> csrf.disable()).sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .dispatcherTypeMatchers(jakarta.servlet.DispatcherType.ERROR).permitAll()
                        .requestMatchers("/actuator/health", "/actuator/health/**", "/actuator/prometheus", "/actuator/info").permitAll()
                        .requestMatchers(org.springframework.http.HttpMethod.POST, "/api/replay/**").hasRole("SYSTEM_ADMIN")
                        .anyRequest().hasAnyRole("USER", "SYSTEM_ADMIN"))
                .exceptionHandling(errors -> errors.authenticationEntryPoint((request, response, failure) -> response.sendError(401)))
                .addFilterBefore(sessions, UsernamePasswordAuthenticationFilter.class).build();
    }
}
