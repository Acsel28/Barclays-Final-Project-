package com.barclays.trade.dto.request;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

public record TradeRequest(
        @NotNull @Valid MessageHeader messageHeader,
        @NotNull @Valid TradePayload trade
) {
    public record MessageHeader(
            @NotBlank String messageId,
            String correlationId,
            @NotBlank String eventType,
            @NotBlank String schemaVersion,
            Instant createdTimestamp
    ) {}

    public record Party(
            @NotBlank String partyRole,
            @NotBlank String partyId
    ) {}

    public record Economics(
            Double notionalAmount,
            String notionalCurrency,
            String buySell,
            String optionType,
            Double strike,
            String underlier,
            Double premiumAmount,
            String premiumCurrency
    ) {}

    public record NonEconomicTerms(
            String jurisdiction,
            String confirmationMethod,
            String templateHint
    ) {}

    public record TradePayload(
            @NotBlank String tradeId,
            String sourceSystemTradeId,
            @NotBlank String productType,
            LocalDate tradeDate,
            LocalDate effectiveDate,
            LocalDate maturityDate,
            List<@Valid Party> parties,
            @NotNull @Valid Economics economics,
            @Valid NonEconomicTerms nonEconomicTerms
    ) {}
}
