package kvguard.failure;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import kvguard.proto.FaultConfig;

public class FaultInjectionTest {
    @Test
    void blockedPeerCannotSendMessage() throws InterruptedException {
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
                .addBlockedPeers("node2")
                .build();

        faults.configure(config);
        assertFalse(faults.beforeSend("node2"));
    }

    @Test
    void dropProbabilityOneAlwaysDropsMessages(){
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
                .setDropProbability(1.0)
                .build();

        faults.configure(config);
        assertTrue(faults.shouldDrop("node2"));
    }

    @Test
    void dropProbabilityZeroDoesNotDropMessages(){
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
                .setDropProbability(0.0)
                .build();

        faults.configure(config);
        assertFalse(faults.shouldDrop("node2"));
    }

    @Test
    void configureDelayIsApplied() throws InterruptedException {
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
                .setDelayMs(100)
                .build();

        faults.configure(config);
        long start = System.nanoTime();
        boolean allowed = faults.beforeSend("node2");
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertTrue(allowed);
        assertTrue(elapsedMs >= 80);

    }

    @Test
    void clearingFaultsAllorwsPreviouslyBlockedPeer() throws InterruptedException {
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
                .addBlockedPeers("node2")
                .build();

        faults.configure(config);
        assertFalse(faults.beforeSend("node2"));

        faults.clearAll();
        assertTrue(faults.beforeSend("node2"));
    }
}
