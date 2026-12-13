package kvguard.failure;

import static org.junit.jupiter.api.Assertions.assertThrows;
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
        
    }
    
}
