package kvguard.failure;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;

import kvguard.proto.FaultConfig;

public class FaultManagerTest {
    @Test
    void negativeDelayIsRejected(){
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
                .setDelayMs(-100)
                .build();

        assertThrows(IllegalArgumentException.class,
             () -> faults.configure(config));
    } 

    @Test
    void invalidDropProbabilityIsRejected(){
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
                .setDropProbability(1.5)
                .build();

        assertThrows(IllegalArgumentException.class,
                () -> faults.configure(config));
    }

    @Test
    void negativeDropProbabilityIsRejected(){
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
                .setDropProbability(-0.5)
                .build();

        assertThrows(IllegalArgumentException.class,
                () -> faults.configure(config));
    }

    @Test
    void networkDelayConfigurationIsApplied(){
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
        .setDelayMs(500)
        .build();

        faults.configure(config);
        assertTrue(faults.getDelayMs() == 500);    }

    @Test
    void clockSkewAdjustsCurrentTime(){
        FaultManager faults = new FaultManager();
        FaultConfig config = FaultConfig.newBuilder()
        .setClockSkewMs(2000)
        .build();

        faults.configure(config);
        long before = System.currentTimeMillis();
        long adjusted = faults.currentTimeMillis();
        long after = System.currentTimeMillis();

        assertTrue(adjusted >= before + 2000);
        assertTrue(adjusted <= after + 2000);
        assertTrue(faults.getClockSkewMs() == 2000L);  
      }
    
}
