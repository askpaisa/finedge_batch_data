package com.valuepicker.finedge.dataset;

import com.valuepicker.finedge.exception.FinedgeExceptions.NotFoundResourceException;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class DatasetRegistry {
    private final Map<String, Dataset> byId = new LinkedHashMap<>();

    public DatasetRegistry() {
        for (Dataset d : Datasets.all()) byId.put(d.id(), d);
        detectCycles(byId);
    }
    public Dataset get(String id) {
        Dataset d = byId.get(id);
        if (d == null) throw new NotFoundResourceException("Unknown dataset " + id);
        return d;
    }
    public Collection<Dataset> all() { return byId.values(); }

    /** Fails fast when declared dependencies form a cycle or reference an unknown dataset. */
    public static void detectCycles(Map<String, Dataset> ds) {
        Map<String, Integer> state = new HashMap<>();   // 1 = visiting, 2 = done
        for (String id : ds.keySet()) visit(id, ds, state, new ArrayDeque<>());
    }
    private static void visit(String id, Map<String, Dataset> ds, Map<String, Integer> state, Deque<String> path) {
        Integer s = state.get(id);
        if (s != null && s == 2) return;
        if (s != null && s == 1) throw new IllegalStateException("Dataset dependency cycle: " + path + " -> " + id);
        Dataset d = ds.get(id);
        if (d == null) throw new IllegalStateException("Unknown dependency dataset " + id);
        state.put(id, 1); path.addLast(id);
        for (String dep : d.dependsOn()) visit(dep, ds, state, path);
        path.removeLast(); state.put(id, 2);
    }
}
