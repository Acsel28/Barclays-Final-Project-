package com.barclays.trade.service;

import com.barclays.trade.enums.*;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.repository.ExceptionRepository;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class ExceptionService {
    private final ExceptionRepository repository;

    public ExceptionService(ExceptionRepository repository) {
        this.repository = repository;
    }

    public TradeException create(String tradeId, List<String> reasons) {
        TradeException exception = new TradeException();
        String id = "EXC-" + UUID.randomUUID();
        exception.setId(id);
        exception.setExceptionId(id);
        exception.setTradeId(tradeId);
        exception.setEvidence(reasons);
        exception.setDescription(String.join("; ", reasons));

        String combined = exception.getDescription().toLowerCase();
        if (combined.contains("template")) {
            exception.setCategory(ExceptionCategory.TEMPLATE_ISSUE);
            exception.setOwnerQueue("TEMPLATE_MAINTENANCE");
            exception.setRecommendedAction("Review or create the appropriate confirmation template.");
        } else if (combined.contains("counterparty") || combined.contains("reference")) {
            exception.setCategory(ExceptionCategory.MISSING_STATIC_REFERENCE_DATA);
            exception.setOwnerQueue("REFERENCE_DATA");
            exception.setRecommendedAction("Verify and correct the relevant reference data, then retry processing.");
        } else if (combined.contains("notional") || combined.contains("strike") || combined.contains("missing")) {
            exception.setCategory(ExceptionCategory.MISSING_ECONOMIC_DATA);
            exception.setOwnerQueue("DATA_REMEDIATION");
            exception.setRecommendedAction("Obtain the missing trade economics and replay after correction.");
        } else {
            exception.setCategory(ExceptionCategory.BUSINESS_RULE_FAILURE);
            exception.setOwnerQueue("OPERATIONS_REVIEW");
            exception.setRecommendedAction("Review the failed STP rule and determine the required manual action.");
        }

        exception.setPriority(reasons.size() >= 3 ? Priority.HIGH : Priority.MEDIUM);
        exception.setSubCategory(exception.getCategory().name());
        exception.setCreatedAt(Instant.now());
        return repository.save(exception);
    }
}
