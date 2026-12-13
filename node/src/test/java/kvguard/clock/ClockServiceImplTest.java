
package kvguard.clock;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ClockServiceImplTest {

    @Test
    void lamportTickIncreasesClock() {
        ClockServiceImpl clock =
                new ClockServiceImpl("node1", "localhost:9001");

        assertEquals(1, clock.lamportTick());
        assertEquals(2, clock.lamportTick());
    }

    @Test
    void lamportOnReceiveUpdatesClock() {
        ClockServiceImpl clock =
                new ClockServiceImpl("node1", "localhost:9001");

        clock.lamportTick();

        assertEquals(6, clock.lamportOnReceive(5));
    }

    @Test
    void setSkewMillisAdjustsWallClock() {
        ClockServiceImpl clock =
                new ClockServiceImpl("node1", "localhost:9001");

        long before = clock.now();

        clock.setSkewMillis(-5000);

        long after = clock.now();

        assertTrue(after - before < -4000);
        assertTrue(after - before > -6000);
    }

    @Test
    void invalidTimeServerIdIsRejected() {
        ClockServiceImpl clock =
                new ClockServiceImpl("node1", "localhost:9001");

        assertThrows(
                IllegalArgumentException.class,
                () -> clock.syncWith("invalidNode")
        );
    }
}

