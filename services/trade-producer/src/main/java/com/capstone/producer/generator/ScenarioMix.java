package com.capstone.producer.generator;

import java.util.Random;

/** Weighted random selection. Weights sum to 95 (the remaining 5% is DUPLICATE). */
public class ScenarioMix {

    private static final Scenario[] ORDER = {
            Scenario.VALID,             // 50
            Scenario.MISSING_ECONOMIC,  //  8
            Scenario.UNKNOWN_REFERENCE, //  8
            Scenario.NO_TEMPLATE,       //  6
            Scenario.INELIGIBLE,        //  6
            Scenario.SIMULATE_TIMEOUT,  //  4
            Scenario.ECONOMIC_DISCREPANCY, // 4
            Scenario.MALFORMED,         //  4
            Scenario.DELAYED,           //  3
            Scenario.OUT_OF_ORDER_AMEND //  2
    };
    private static final int[] WEIGHTS = { 50, 8, 8, 6, 6, 4, 4, 4, 3, 2 };

    private final int[] cumulative;

    public ScenarioMix() {
        cumulative = new int[WEIGHTS.length];
        int sum = 0;
        for (int i = 0; i < WEIGHTS.length; i++) {
            sum += WEIGHTS[i];
            cumulative[i] = sum;
        }
    }

    public Scenario pick(Random rng) {
        int r = rng.nextInt(cumulative[cumulative.length - 1]); // 0..94
        for (int i = 0; i < cumulative.length; i++) {
            if (r < cumulative[i]) return ORDER[i];
        }
        return Scenario.VALID;
    }
}
