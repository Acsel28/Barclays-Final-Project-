package com.barclays.trade.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

public abstract class CouchDocument {
    @JsonProperty("_id")
    private String id;

    @JsonProperty("_rev")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String rev;

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getRev() { return rev; }
    public void setRev(String rev) { this.rev = rev; }
}
