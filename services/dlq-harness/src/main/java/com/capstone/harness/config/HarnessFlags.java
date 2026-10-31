package com.capstone.harness.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

/** Runtime toggles for the harness, flippable via REST for the replay demo. */
@Component
public class HarnessFlags {

    private final AtomicBoolean exhaust;

    public HarnessFlags(@Value("${harness.exhaust:false}") boolean initial) {
        this.exhaust = new AtomicBoolean(initial);
    }

    public boolean exhaust() { return exhaust.get(); }

    public void setExhaust(boolean value) { exhaust.set(value); }
}
