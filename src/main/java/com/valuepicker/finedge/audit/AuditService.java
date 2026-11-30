package com.valuepicker.finedge.audit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.valuepicker.finedge.persistence.Tx;
import org.slf4j.MDC;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;

@Service
public class AuditService {
    private final JdbcTemplate jdbc; private final ObjectMapper mapper; private final Tx tx;
    public AuditService(JdbcTemplate jdbc, ObjectMapper mapper, Tx tx) { this.jdbc = jdbc; this.mapper = mapper; this.tx = tx; }

    public static String currentActor() {
        Authentication a = SecurityContextHolder.getContext().getAuthentication();
        return a != null && a.isAuthenticated() ? a.getName() : "system";
    }

    public void record(String action, String entityType, String entityId, Object oldValue, Object newValue) {
        String actor = currentActor(), corr = MDC.get("correlationId");
        tx.requiresNew(() -> jdbc.update("INSERT INTO finedge_audit_log (actor, action, entity_type, entity_id, old_value, new_value, correlation_id) VALUES (?,?,?,?,?::jsonb,?::jsonb,?)",
                actor, action, entityType, entityId, json(oldValue), json(newValue), corr));
    }

    private String json(Object o) {
        if (o == null) return null;
        try { return mapper.writeValueAsString(o); } catch (JsonProcessingException e) { return "\"<unserializable>\""; }
    }
}
