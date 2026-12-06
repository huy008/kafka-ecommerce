package com.ecommerce.gateway.controller;

import com.ecommerce.gateway.security.JwtTokenProvider;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/auth")
@RequiredArgsConstructor
@Tag(name = "Authentication & JWT API", description = "Login, token generation, and RBAC identity provider")
public class AuthController {

    private final JwtTokenProvider tokenProvider;

    @Data
    public static class LoginRequest {
        private String username;
        private String password;
    }

    /**
     * Authenticate with username and password.
     * Pre-configured users:
     * - user / password -> ROLE_USER
     * - admin / password -> ROLE_ADMIN, ROLE_USER
     */
    @PostMapping("/login")
    @Operation(summary = "Login with credentials to obtain Bearer JWT token")
    public ResponseEntity<?> login(@RequestBody LoginRequest request) {
        if ("admin".equalsIgnoreCase(request.getUsername()) && "password".equals(request.getPassword())) {
            List<String> roles = List.of("ROLE_ADMIN", "ROLE_USER");
            String token = tokenProvider.generateToken("admin_boss", roles);

            Map<String, Object> res = new HashMap<>();
            res.put("token", token);
            res.put("tokenType", "Bearer");
            res.put("username", "admin_boss");
            res.put("roles", roles);
            return ResponseEntity.ok(res);
        }

        if ("user".equalsIgnoreCase(request.getUsername()) && "password".equals(request.getPassword())) {
            List<String> roles = List.of("ROLE_USER");
            String token = tokenProvider.generateToken("customer_99", roles);

            Map<String, Object> res = new HashMap<>();
            res.put("token", token);
            res.put("tokenType", "Bearer");
            res.put("username", "customer_99");
            res.put("roles", roles);
            return ResponseEntity.ok(res);
        }

        Map<String, Object> error = new HashMap<>();
        error.put("status", 401);
        error.put("error", "Bad Credentials");
        error.put("message", "Invalid username or password! (Try: 'user/password' or 'admin/password')");
        return ResponseEntity.status(HttpStatus.UNAUTHORIZED).body(error);
    }

    /**
     * Helper endpoint generating pre-signed tokens for quick testing in Mission Control Dashboard or Swagger.
     */
    @GetMapping("/demo-tokens")
    @Operation(summary = "Get pre-signed demo tokens for USER and ADMIN roles")
    public ResponseEntity<Map<String, Object>> getDemoTokens() {
        String userToken = tokenProvider.generateToken("customer_99", List.of("ROLE_USER"));
        String adminToken = tokenProvider.generateToken("admin_boss", List.of("ROLE_ADMIN", "ROLE_USER"));

        Map<String, Object> tokens = new HashMap<>();
        tokens.put("userToken", userToken);
        tokens.put("userRole", "ROLE_USER");
        tokens.put("adminToken", adminToken);
        tokens.put("adminRole", "ROLE_ADMIN");
        tokens.put("tokenType", "Bearer");
        tokens.put("instructions", "Attach as header: Authorization: Bearer <token>");
        return ResponseEntity.ok(tokens);
    }

    /**
     * Inspect current authenticated user and roles.
     */
    @GetMapping("/me")
    @Operation(summary = "Get details of the currently authenticated principal")
    public ResponseEntity<?> getMe() {
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth == null || !auth.isAuthenticated() || "anonymousUser".equals(auth.getPrincipal())) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).body(Map.of("authenticated", false, "role", "GUEST"));
        }

        List<String> roles = auth.getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .collect(Collectors.toList());

        Map<String, Object> res = new HashMap<>();
        res.put("authenticated", true);
        res.put("username", auth.getName());
        res.put("roles", roles);
        return ResponseEntity.ok(res);
    }
}
