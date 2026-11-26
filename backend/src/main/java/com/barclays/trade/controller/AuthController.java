package com.barclays.trade.controller;

import java.util.Map;
import org.springframework.security.core.Authentication;
import org.springframework.security.web.csrf.CsrfToken;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/auth")
public class AuthController {
    @GetMapping("/csrf") public Map<String, String> csrf(CsrfToken csrf) {
        return Map.of("token", csrf.getToken());
    }
    @GetMapping("/session") public Map<String, Object> session(Authentication authentication, CsrfToken csrf) {
        return Map.of("username", authentication.getName(), "roles", authentication.getAuthorities().stream()
                .map(a -> a.getAuthority().replaceFirst("^ROLE_", "")).toList(), "csrfToken", csrf.getToken());
    }
}
