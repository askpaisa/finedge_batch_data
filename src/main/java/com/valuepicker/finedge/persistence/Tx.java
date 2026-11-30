package com.valuepicker.finedge.persistence;

import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.function.Supplier;

/** Runs work in an independent transaction so audit/log/queue writes survive a rolled-back chunk. */
@Component
public class Tx {
    private final TransactionTemplate requiresNew;
    public Tx(PlatformTransactionManager tm) {
        this.requiresNew = new TransactionTemplate(tm);
        this.requiresNew.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }
    public <T> T requiresNew(Supplier<T> work) { return requiresNew.execute(s -> work.get()); }
    public void requiresNew(Runnable work) { requiresNew.executeWithoutResult(s -> work.run()); }
}
