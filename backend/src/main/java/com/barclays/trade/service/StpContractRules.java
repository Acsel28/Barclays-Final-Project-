package com.barclays.trade.service;

import com.capstone.events.EventType;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeMessage;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Currency;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Contract-level STP rules for the Kafka path, run alongside the enrichment and confirmation-method checks.
 *
 * <p>Each rule reads only the event's own fields and configured reference values. The rules never read the
 * system clock, so a redelivered event always gets the same reasons and the STP stage's idempotent
 * comparison stays stable. Reason wording is chosen so that {@link ExceptionService#classify(List)}
 * assigns the matching exception category.
 */
@Component
public class StpContractRules {
    public record StrikeRange(BigDecimal min, BigDecimal max) {
        boolean contains(BigDecimal value) { return value.compareTo(min) >= 0 && value.compareTo(max) <= 0; }
    }

    private final Set<String> supportedJurisdictions;
    private final Set<String> bankPartyIds;
    private final Map<String, StrikeRange> underlierStrikeRanges;
    private final long maxEventAgeDays;
    private final long maxEffectiveLagDays;

    @Autowired
    public StpContractRules(
            @Value("${app.stp.supported-jurisdictions:GENERIC,UK,US,EU}") String supportedJurisdictions,
            @Value("${app.stp.bank-party-ids:PTY-BANK-001,BARCLAYS}") String bankPartyIds,
            @Value("${app.stp.underlier-strike-ranges:EUR/USD=0.5:2.0,GBP/USD=0.5:2.5,USD/JPY=50:300}") String ranges,
            @Value("${app.stp.max-event-age-days:30}") long maxEventAgeDays,
            @Value("${app.stp.max-effective-lag-days:30}") long maxEffectiveLagDays) {
        this(csv(supportedJurisdictions), csv(bankPartyIds), parseRanges(ranges), maxEventAgeDays, maxEffectiveLagDays);
    }

    public StpContractRules(Set<String> supportedJurisdictions, Set<String> bankPartyIds,
                            Map<String, StrikeRange> underlierStrikeRanges,
                            long maxEventAgeDays, long maxEffectiveLagDays) {
        if (maxEventAgeDays < 0 || maxEffectiveLagDays < 0) {
            throw new IllegalArgumentException("STP day thresholds must not be negative.");
        }
        this.supportedJurisdictions = upper(supportedJurisdictions);
        this.bankPartyIds = Set.copyOf(bankPartyIds);
        this.underlierStrikeRanges = Map.copyOf(underlierStrikeRanges);
        this.maxEventAgeDays = maxEventAgeDays;
        this.maxEffectiveLagDays = maxEffectiveLagDays;
    }

    /** The same defaults as the Spring configuration, for callers outside the application context. */
    public static StpContractRules defaults() {
        return new StpContractRules("GENERIC,UK,US,EU", "PTY-BANK-001,BARCLAYS",
                "EUR/USD=0.5:2.0,GBP/USD=0.5:2.5,USD/JPY=50:300", 30, 30);
    }

    /** Returns every failed rule in a stable order; an empty list means the contract is STP-eligible. */
    public List<String> evaluate(MessageHeader header, TradeMessage.Trade trade) {
        if (trade == null) return List.of("trade terms are missing");
        // A cancellation never generates a confirmation, so its economics are not re-validated.
        if (header != null && header.eventType() == EventType.CANCEL) return List.of();

        List<String> reasons = new ArrayList<>();
        checkParties(trade, reasons);
        checkEconomics(trade, reasons);
        checkDates(header, trade, reasons);
        checkDocumentation(trade.nonEconomicTerms(), reasons);
        return List.copyOf(reasons);
    }

    private void checkParties(TradeMessage.Trade trade, List<String> reasons) {
        var bank = trade.parties() == null ? null : trade.parties().stream()
                .filter(party -> party != null && "BANK".equalsIgnoreCase(party.partyRole()))
                .findFirst().orElse(null);
        if (bank == null) {
            reasons.add("BANK party is missing");
        } else if (blank(bank.partyId()) || !bankPartyIds.contains(bank.partyId())) {
            reasons.add("BANK party reference " + display(bank.partyId()) + " is not recognised");
        }
    }

    private void checkEconomics(TradeMessage.Trade trade, List<String> reasons) {
        var economics = trade.economics();
        if (economics == null) {
            reasons.add("economics section is missing");
            return;
        }
        BigDecimal notional = economics.notionalAmount();
        if (notional == null) reasons.add("notionalAmount is missing");
        else if (notional.signum() <= 0) reasons.add("notionalAmount " + notional.toPlainString() + " is invalid: it must be positive");

        String notionalCurrency = economics.notionalCurrency();
        boolean notionalCurrencyValid = checkCurrency("notionalCurrency", notionalCurrency, reasons);

        if (blank(economics.buySell())) reasons.add("buySell is missing");
        else if (!List.of("BUY", "SELL").contains(economics.buySell())) {
            reasons.add("buySell value " + economics.buySell() + " is invalid");
        }

        BigDecimal premium = economics.premiumAmount();
        if (premium == null) reasons.add("premiumAmount is missing");
        else if (premium.signum() <= 0) {
            reasons.add("premium amount discrepancy: premiumAmount must be greater than zero");
        }
        String premiumCurrency = economics.premiumCurrency();
        boolean premiumCurrencyValid = checkCurrency("premiumCurrency", premiumCurrency, reasons);

        if (!"FX_OPTION".equalsIgnoreCase(trade.productType())) return;

        if (blank(economics.optionType())) reasons.add("optionType is missing for FX_OPTION");
        else if (!List.of("CALL", "PUT").contains(economics.optionType())) {
            reasons.add("optionType " + economics.optionType() + " is not eligible for FX_OPTION STP");
        }

        BigDecimal strike = economics.strike();
        if (strike == null) reasons.add("strike is missing for FX_OPTION");
        else if (strike.signum() <= 0) reasons.add("strike " + strike.toPlainString() + " is invalid: it must be positive");

        String underlier = economics.underlier();
        if (blank(underlier)) {
            reasons.add("underlier is missing for FX_OPTION");
            return;
        }
        StrikeRange range = underlierStrikeRanges.get(underlier);
        if (range == null) {
            reasons.add("terms mismatch: underlier " + underlier + " is not a recognised FX option instrument");
            return;
        }
        if (strike != null && strike.signum() > 0 && !range.contains(strike)) {
            reasons.add("terms mismatch: strike " + strike.toPlainString() + " is outside the expected range "
                    + range.min().toPlainString() + "-" + range.max().toPlainString() + " for underlier " + underlier);
        }
        List<String> pair = Arrays.asList(underlier.split("/"));
        if (notionalCurrencyValid && !pair.contains(notionalCurrency)) {
            reasons.add("terms mismatch: notionalCurrency " + notionalCurrency + " is not part of underlier " + underlier);
        }
        if (premiumCurrencyValid && !pair.contains(premiumCurrency)) {
            reasons.add("terms mismatch: premiumCurrency " + premiumCurrency + " is not part of underlier " + underlier);
        } else if (premiumCurrencyValid && notionalCurrencyValid && !premiumCurrency.equals(notionalCurrency)) {
            reasons.add("currency discrepancy: premiumCurrency " + premiumCurrency
                    + " differs from notionalCurrency " + notionalCurrency);
        }
    }

    /** Adds a reason and returns false when the currency is absent or not an ISO 4217 code. */
    private static boolean checkCurrency(String field, String code, List<String> reasons) {
        if (blank(code)) {
            reasons.add(field + " is missing");
            return false;
        }
        try {
            if (Currency.getInstance(code).getCurrencyCode().equals(code)) return true;
        } catch (IllegalArgumentException ignored) {
            // Reported below.
        }
        reasons.add(field + " " + code + " is not a valid ISO currency code");
        return false;
    }

    private void checkDates(MessageHeader header, TradeMessage.Trade trade, List<String> reasons) {
        LocalDate tradeDate = trade.tradeDate();
        LocalDate effectiveDate = trade.effectiveDate();
        LocalDate maturityDate = trade.maturityDate();
        if (tradeDate == null) reasons.add("tradeDate is missing");
        if (effectiveDate == null) reasons.add("effectiveDate is missing");
        if (maturityDate == null) reasons.add("maturityDate is missing");

        if (tradeDate != null && effectiveDate != null) {
            if (effectiveDate.isBefore(tradeDate)) reasons.add("effectiveDate cannot be before tradeDate");
            long lag = ChronoUnit.DAYS.between(tradeDate, effectiveDate);
            if (lag > maxEffectiveLagDays) {
                reasons.add("processing delay: effectiveDate is " + lag + " days after tradeDate (limit "
                        + maxEffectiveLagDays + ")");
            }
        }
        if (maturityDate != null && effectiveDate != null && maturityDate.isBefore(effectiveDate)) {
            reasons.add("maturityDate cannot be before effectiveDate");
        } else if (maturityDate != null && tradeDate != null && maturityDate.isBefore(tradeDate)) {
            reasons.add("maturityDate cannot be before tradeDate");
        }

        // Only a new booking is expected near its trade date; amendments legitimately arrive later.
        if (header != null && header.eventType() == EventType.NEW_TRADE
                && header.createdTimestamp() != null && tradeDate != null) {
            LocalDate created = header.createdTimestamp().atZone(ZoneOffset.UTC).toLocalDate();
            long gap = Math.abs(ChronoUnit.DAYS.between(tradeDate, created));
            if (gap > maxEventAgeDays) {
                reasons.add("processing delay: event createdTimestamp is " + gap + " days away from tradeDate (limit "
                        + maxEventAgeDays + ")");
            }
        }
    }

    private void checkDocumentation(TradeMessage.NonEconomicTerms terms, List<String> reasons) {
        String jurisdiction = terms == null ? null : terms.jurisdiction();
        if (blank(jurisdiction)) reasons.add("documentation: jurisdiction is missing");
        else if (!supportedJurisdictions.contains(jurisdiction.toUpperCase(Locale.ROOT))) {
            reasons.add("documentation: jurisdiction " + jurisdiction + " is not supported");
        }
        if (terms == null || blank(terms.confirmationMethod())) {
            reasons.add("documentation: confirmationMethod is missing");
        }
    }

    static Map<String, StrikeRange> parseRanges(String value) {
        Map<String, StrikeRange> ranges = new LinkedHashMap<>();
        for (String entry : csv(value)) {
            String[] pairAndRange = entry.split("=", 2);
            String[] bounds = pairAndRange.length == 2 ? pairAndRange[1].split(":", 2) : new String[0];
            if (bounds.length != 2) {
                throw new IllegalArgumentException("Underlier strike range must look like EUR/USD=0.5:2.0, got: " + entry);
            }
            var range = new StrikeRange(new BigDecimal(bounds[0].trim()), new BigDecimal(bounds[1].trim()));
            if (range.min().compareTo(range.max()) > 0) {
                throw new IllegalArgumentException("Underlier strike range minimum exceeds maximum: " + entry);
            }
            ranges.put(pairAndRange[0].trim(), range);
        }
        return ranges;
    }

    private static Set<String> csv(String value) {
        if (value == null) return Set.of();
        return Arrays.stream(value.split(",")).map(String::trim).filter(item -> !item.isEmpty())
                .collect(Collectors.toCollection(java.util.LinkedHashSet::new));
    }

    private static Set<String> upper(Set<String> values) {
        return values.stream().filter(Objects::nonNull).map(value -> value.toUpperCase(Locale.ROOT))
                .collect(Collectors.toUnmodifiableSet());
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }

    private static String display(String value) { return blank(value) ? "(blank)" : value; }
}
