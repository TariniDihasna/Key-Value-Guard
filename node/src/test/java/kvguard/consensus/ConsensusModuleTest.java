package kvguard.consensus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import kvguard.clock.ClockServiceImpl;
import kvguard.failure.FaultManager;
import kvguard.proto.FaultConfig;
import kvguard.proto.LogEntry;
import kvguard.proto.Operation;
import kvguard.proto.RequestVoteRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConsensusModuleTest {
    // There are five configured members, but only this local module is running.
    // Block all outbound peer messages: no live service or network timing is needed.
    private static final String SELF = "consensus-test-node";
    private static final List<ConsensusModule.Peer> PEERS = List.of(
            new ConsensusModule.Peer(SELF, "localhost:9101"),
            new ConsensusModule.Peer("node2", "localhost:9102"),
            new ConsensusModule.Peer("node3", "localhost:9103"),
            new ConsensusModule.Peer("node4", "localhost:9104"),
            new ConsensusModule.Peer("node5", "localhost:9105"));

    @TempDir
    Path dataDir;

    private ConsensusModule isolatedModule(List<LogEntry> applied) throws IOException {
        FaultManager faults = new FaultManager();
        faults.configure(FaultConfig.newBuilder()
                .addAllBlockedPeers(List.of("node2", "node3", "node4", "node5"))
                .build());
        return new ConsensusModule(SELF, PEERS, dataDir.toString(),
                applied::add, faults, new ClockServiceImpl(SELF, ""));
    }

    @Test
    void isolatedMemberCannotElectItselfOrCommitWithoutMajority() throws Exception {
        List<LogEntry> applied = new CopyOnWriteArrayList<>();
        try (ConsensusModule module = isolatedModule(applied)) {
            // Observe an actual election attempt rather than just the initial follower state.
            long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
            while (module.term() == 0 && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(25);
            }
            assertTrue(module.term() > 0, "An election attempt must have occurred");
            assertFalse(module.isLeader(), "One of five members is not a majority");
            LogEntry write = LogEntry.newBuilder()
                    .setOp(Operation.OP_PUT).setKey("consensus_test")
                    .setValue("1").setRequestId("isolated-write").build();
            assertThrows(ConsensusModule.NotLeaderException.class, () -> module.propose(write));
            assertEquals(0L, module.commitIndex());
            assertEquals(0L, module.lastApplied());
            assertTrue(applied.isEmpty());
        }
    }

    @Test
    void secondCandidateInSameTermIsRejectedEvenAfterRestart() throws Exception {
        List<LogEntry> applied = new CopyOnWriteArrayList<>();
        long term = 100;
        try (ConsensusModule module = isolatedModule(applied)) {
            assertTrue(module.onRequestVote(vote("node2", term)).getVoteGranted());
            assertFalse(module.onRequestVote(vote("node3", term)).getVoteGranted());
        }
        // Reopening with the same temporary Raft state verifies the persisted vote.
        try (ConsensusModule module = isolatedModule(applied)) {
            assertEquals(term, module.term());
            assertFalse(module.onRequestVote(vote("node3", term)).getVoteGranted());
            assertTrue(module.onRequestVote(vote("node3", term + 1)).getVoteGranted());
        }
    }

    private RequestVoteRequest vote(String candidate, long term) {
        return RequestVoteRequest.newBuilder().setCandidateId(candidate)
                .setTerm(term).setLastLogIndex(0).setLastLogTerm(0).setLamport(1)
                .build();
    }
}
