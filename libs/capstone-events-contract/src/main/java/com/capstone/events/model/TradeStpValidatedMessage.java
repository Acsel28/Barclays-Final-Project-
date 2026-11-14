package com.capstone.events.model;

import java.util.List;

/** Phase-0 stp.validated body: original message header and trade plus PASS/FAIL result. */
public record TradeStpValidatedMessage(
        MessageHeader messageHeader,
        TradeMessage.Trade trade,
        StpResult stpResult
) {
    public enum Status { PASS, FAIL }
    public record StpResult(Status status, List<Reason> reasons) {}
    public record Reason(String code, String message) {}
}
