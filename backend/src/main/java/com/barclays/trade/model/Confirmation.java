package com.barclays.trade.model;

import com.capstone.events.model.TradeMessage;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;
import java.util.Map;

public class Confirmation extends CouchDocument {
    private String documentType = "confirmations";
    private String confirmationId;
    private String tradeId;
    private String templateId;
    private String status;
    private String content;
    private Instant generatedAt;
    private Integer tradeVersion;
    private String format;
    private TradeMessage.Trade contractTermsSnapshot;
    private Map<String, String> contractFinancialDecimals;

    public String getDocumentType() { return documentType; }
    public String getConfirmationId() { return confirmationId; }
    public void setConfirmationId(String confirmationId) { this.confirmationId = confirmationId; }
    public String getTradeId() { return tradeId; }
    public void setTradeId(String tradeId) { this.tradeId = tradeId; }
    public String getTemplateId() { return templateId; }
    public void setTemplateId(String templateId) { this.templateId = templateId; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }
    public Instant getGeneratedAt() { return generatedAt; }
    public void setGeneratedAt(Instant generatedAt) { this.generatedAt = generatedAt; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Integer getTradeVersion() { return tradeVersion; }
    public void setTradeVersion(Integer value) { tradeVersion = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getFormat() { return format; }
    public void setFormat(String value) { format = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public TradeMessage.Trade getContractTermsSnapshot() {
        return ExactContractDecimals.restore(contractTermsSnapshot, contractFinancialDecimals);
    }
    public void setContractTermsSnapshot(TradeMessage.Trade value) {
        contractTermsSnapshot = value;
        if (contractFinancialDecimals == null) contractFinancialDecimals = ExactContractDecimals.capture(value);
    }
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public Map<String, String> getContractFinancialDecimals() { return contractFinancialDecimals; }
    public void setContractFinancialDecimals(Map<String, String> value) { contractFinancialDecimals = value; }
}
