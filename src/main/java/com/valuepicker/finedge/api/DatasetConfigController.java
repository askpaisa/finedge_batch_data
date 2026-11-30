package com.valuepicker.finedge.api;

import com.valuepicker.finedge.audit.AuditService;
import com.valuepicker.finedge.exception.FinedgeExceptions.BadRequestException;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

@RestController
@RequestMapping("/api/v1/finedge/datasets")
@Tag(name = "Datasets")
public class DatasetConfigController {
    private static final Pattern SYMBOL = Pattern.compile("[A-Za-z0-9&._-]{1,30}");
    private final ReadModel rm; private final AuditService audit;
    public DatasetConfigController(ReadModel rm, AuditService audit) { this.rm = rm; this.audit = audit; }

    public record ConfigRequest(Boolean enabled, List<String> symbolAllowlist, Integer lookbackDays, Integer windowDays, Integer chunkSize, String dqPolicy, Integer staleAfterHours) {}

    /** Role ADMIN. symbolAllowlist = [] clears the restriction. Narrowing scope is the safe direction; widening needs the key to be entitled. */
    @PutMapping("/{datasetId}/config")
    public Map<String, Object> update(@PathVariable String datasetId, @RequestBody ConfigRequest r) {
        String id = datasetId.toUpperCase();
        Map<String, Object> old = rm.one("SELECT * FROM finedge_dataset_config WHERE dataset_id=?", "Dataset " + datasetId, id);
        if (r.dqPolicy() != null && !Set.of("QUARANTINE", "FAIL").contains(r.dqPolicy())) throw new BadRequestException("dqPolicy must be QUARANTINE or FAIL");
        for (Integer v : new Integer[]{r.lookbackDays(), r.windowDays(), r.chunkSize(), r.staleAfterHours()}) if (v != null && (v < 0 || v > 100_000)) throw new BadRequestException("numeric settings must be within 0..100000");
        if (r.windowDays() != null && r.windowDays() < 1) throw new BadRequestException("windowDays must be >= 1");
        if (r.chunkSize() != null && r.chunkSize() < 1) throw new BadRequestException("chunkSize must be >= 1");
        String allow = null; boolean setAllow = r.symbolAllowlist() != null;
        if (setAllow) {
            for (String s : r.symbolAllowlist()) if (!SYMBOL.matcher(s).matches()) throw new BadRequestException("invalid symbol '" + s + "'");
            allow = r.symbolAllowlist().isEmpty() ? null : String.join(",", r.symbolAllowlist().stream().map(String::toUpperCase).toList());
        }
        rm.jdbc().update("""
                UPDATE finedge_dataset_config SET enabled=COALESCE(?,enabled), lookback_days=COALESCE(?,lookback_days), window_days=COALESCE(?,window_days),
                       chunk_size=COALESCE(?,chunk_size), dq_policy=COALESCE(?,dq_policy), stale_after_hours=COALESCE(?,stale_after_hours),
                       symbol_allowlist = CASE WHEN ? THEN ? ELSE symbol_allowlist END, updated_at=now() WHERE dataset_id=?""",
                r.enabled(), r.lookbackDays(), r.windowDays(), r.chunkSize(), r.dqPolicy(), r.staleAfterHours(), setAllow, allow, id);
        Map<String, Object> now = rm.one("SELECT * FROM finedge_dataset_config WHERE dataset_id=?", "Dataset", id);
        audit.record("DATASET_CONFIG_UPDATE", "dataset", id, old, now);
        return now;
    }
}
