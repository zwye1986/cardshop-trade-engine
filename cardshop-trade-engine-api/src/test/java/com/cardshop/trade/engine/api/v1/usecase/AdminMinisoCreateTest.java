package com.cardshop.trade.engine.api.v1.usecase;

import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class AdminMinisoCreateTest {
    @Test void onlyCanonicalSingleCouponCommandsAreValid() {
        assertThat(command("SG_demo", 1).valid()).isTrue();
        assertThat(command("demo", 1).valid()).isFalse();
        assertThat(command("SG_", 1).valid()).isFalse();
        assertThat(command("SG_demo", 2).valid()).isFalse();
        assertThat(new AdminMinisoCreate("A35", "app", "SG_demo", "202611210101010000000001",
                "parent", "13800000000", 1).valid()).isFalse();
    }

    private AdminMinisoCreate command(String sn, int num) {
        return new AdminMinisoCreate("A35", "app", sn, "A202611210101010000000001", "parent", "13800000000", num);
    }
}
