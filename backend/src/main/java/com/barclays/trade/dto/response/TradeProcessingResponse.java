package com.barclays.trade.dto.response;

import com.barclays.trade.enums.TradeStatus;

public record TradeProcessingResponse(
        String tradeId,
        TradeStatus status,
        String confirmationId,
        String exceptionId,
        String message
) {}
