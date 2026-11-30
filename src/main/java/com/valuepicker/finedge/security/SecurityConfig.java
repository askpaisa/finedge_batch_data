package com.valuepicker.finedge.security;

import com.valuepicker.finedge.config.FinedgeProperties;
import org.slf4j.Logger;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.access.hierarchicalroles.RoleHierarchy;
import org.springframework.security.access.hierarchicalroles.RoleHierarchyImpl;

import java.util.List;

/**
 * Stateless HTTP Basic. Users come from configuration (bcrypt hashes only); none are defaulted - with no users configured every
 * management endpoint is denied. Roles: MONITOR, JOB_EXECUTE, SCHEDULE_ADMIN, BACKFILL, RECON_REPAIR, ADMIN (ADMIN implies all).
 */
@Configuration
@ConditionalOnWebApplication
public class SecurityConfig {
    private static final Logger log = LoggerFactory.getLogger(SecurityConfig.class);
    private static final String API = "/api/v1/finedge";
    static final List<String> ROLES = List.of("MONITOR", "JOB_EXECUTE", "SCHEDULE_ADMIN", "BACKFILL", "RECON_REPAIR", "ADMIN");

    @Bean PasswordEncoder passwordEncoder() { return new BCryptPasswordEncoder(); }

    @Bean RoleHierarchy roleHierarchy() {
        return RoleHierarchyImpl.fromHierarchy("""
                ROLE_ADMIN > ROLE_SCHEDULE_ADMIN
                ROLE_ADMIN > ROLE_BACKFILL
                ROLE_ADMIN > ROLE_RECON_REPAIR
                ROLE_ADMIN > ROLE_JOB_EXECUTE
                ROLE_SCHEDULE_ADMIN > ROLE_MONITOR
                ROLE_BACKFILL > ROLE_MONITOR
                ROLE_RECON_REPAIR > ROLE_MONITOR
                ROLE_JOB_EXECUTE > ROLE_MONITOR
                """);
    }

    @Bean UserDetailsService users(FinedgeProperties props) {
        List<UserDetails> list = props.getSecurity().getUsers().stream().map(u -> {
            if (u.getUsername() == null || u.getPasswordHash() == null || !u.getPasswordHash().startsWith("$2"))
                throw new IllegalStateException("finedge.security.users entries need a username and a bcrypt passwordHash");
            for (String r : u.getRoles()) if (!ROLES.contains(r)) throw new IllegalStateException("Unknown role " + r + " for user " + u.getUsername());
            return (UserDetails) User.withUsername(u.getUsername()).password(u.getPasswordHash()).authorities(u.getRoles().stream().map(r -> new SimpleGrantedAuthority("ROLE_" + r)).toList()).build();
        }).toList();
        if (list.isEmpty()) log.warn("No finedge.security.users configured: all management endpoints will reject requests");
        return new InMemoryUserDetailsManager(list);
    }

    @Bean SecurityFilterChain chain(HttpSecurity http) throws Exception {
        http.csrf(AbstractHttpConfigurer::disable)
            .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .httpBasic(Customizer.withDefaults())
            .authorizeHttpRequests(a -> a
                .requestMatchers("/actuator/health", "/actuator/health/**").permitAll()
                .requestMatchers("/actuator/**", "/v3/api-docs/**", "/swagger-ui/**", "/swagger-ui.html").hasRole("MONITOR")
                .requestMatchers(HttpMethod.PUT, API + "/jobs/*/schedule").hasRole("SCHEDULE_ADMIN")
                .requestMatchers(HttpMethod.POST, API + "/jobs/*/pause", API + "/jobs/*/resume").hasRole("SCHEDULE_ADMIN")
                .requestMatchers(HttpMethod.POST, API + "/jobs/*/backfill").hasRole("BACKFILL")
                .requestMatchers(HttpMethod.POST, API + "/jobs/*/execute", API + "/executions/*/stop", API + "/executions/*/restart",
                        API + "/retries/*/retry", API + "/retries/*/cancel", API + "/reconciliation/execute").hasRole("JOB_EXECUTE")
                .requestMatchers(HttpMethod.PUT, API + "/reconciliation/config/*").hasRole("RECON_REPAIR")
                .requestMatchers(HttpMethod.POST, API + "/reconciliation/discrepancies/*/repair").hasRole("RECON_REPAIR")
                .requestMatchers(HttpMethod.PUT, API + "/retry-policies/*", API + "/datasets/*/config").hasRole("ADMIN")
                .requestMatchers(HttpMethod.GET, API + "/**").hasRole("MONITOR")
                .anyRequest().denyAll());
        return http.build();
    }
}
