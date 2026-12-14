
package kvguard.clock;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class LamportClockTest {

    @Test
    void initialClockValueIsZero() {
        LamportClock clock = new LamportClock();

        assertEquals(0, clock.getTime());
    }

    @Test
    void tickIncreasesClockByOne() {
        LamportClock clock = new LamportClock();

        assertEquals(1, clock.tick());
        assertEquals(2, clock.tick());
        assertEquals(2, clock.getTime());
    }

    @Test
    void onSendIncreasesClockByOne() {
        LamportClock clock = new LamportClock();

        assertEquals(1, clock.onSend());
        assertEquals(2, clock.onSend());
    }

    @Test
    void onReceiveUsesMaximumTimestampPlusOne() {
        LamportClock clock = new LamportClock();

        clock.tick(); // Local clock = 1

        assertEquals(6, clock.onReceive(5));
        assertEquals(6, clock.getTime());
    }

    @Test
    void multipleOperationsMaintainExpectedValues() {
        LamportClock clock = new LamportClock();

        assertEquals(1, clock.tick());
        assertEquals(2, clock.onSend());
        assertEquals(6, clock.onReceive(5));
        assertEquals(7, clock.tick());
    }
}

