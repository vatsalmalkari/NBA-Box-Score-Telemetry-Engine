package com.nba.engine.raft;

import com.nba.engine.grpc.AppendRequest;
import com.nba.engine.grpc.AppendResponse;
import com.nba.engine.grpc.PeerClient;
import com.nba.engine.grpc.VoteRequest;
import com.nba.engine.grpc.VoteResponse;
import java.util.Optional;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import com.nba.engine.grpc.LogEntry;
import com.nba.engine.grpc.PlayEvent;
import com.nba.engine.raft.GameStatsSink;


public class RaftNode {

    private static final int LEADER_LEASE_MS = 400;

    private final String nodeId;
    private final List<PeerClient> peers;
    private final RaftStateStore stateStore;
    private final RaftLog raftLog;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    private final ExecutorService rpcExecutor = Executors.newVirtualThreadPerTaskExecutor();

    private final Map<PeerClient, AtomicBoolean> heartbeatInFlight;

    private final int clusterSize;
    private final int majority;

    private long lastApplied = 0;

    private RaftRole role = RaftRole.FOLLOWER;

    private long currentTerm;
    private String votedFor;
    private String leaderId;

    private ScheduledFuture<?> electionTask;
    private ScheduledFuture<?> heartbeatTask;

    private final Set<String> votesGranted = new HashSet<>();
    private volatile GameStatsSink gameStatsSink;


    private long electionRound = 0;
    private int preVotesReceived = 0;
    private long commitIndex = 0;
    private static final int MAX_BATCH = 100;
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final PlayerStatsStateMachine stateMachine = new PlayerStatsStateMachine();
    private record Replication(PeerClient peer, AppendRequest request, long term, long lastSent) {}

    public record IngestResult(boolean accepted, long index, long term, String leaderHint) {}
    private long lastLeaderContactMillis = 0;

    public enum CommitStatus { COMMITTED, PENDING, SUPERSEDED }

    private final Set<String> flushedGames = new HashSet<>();
    private final Set<String> flushing = new HashSet<>();

    private record PendingFlush(String gameId, List<PlayerStatsStateMachine.PlayerLine> rows) {}

    public RaftNode(String nodeId, List<PeerClient> peers, RaftStateStore stateStore, RaftLog raftLog) 
    throws IOException {

        this.nodeId = nodeId;
        this.peers = peers;
        this.stateStore = stateStore;
        this.raftLog = raftLog;

        this.currentTerm = stateStore.loadTerm();
        this.votedFor = stateStore.loadVotedFor();

        this.clusterSize = peers.size() + 1;
        this.majority = clusterSize / 2 + 1;

        this.heartbeatInFlight = new HashMap<>();
        for (PeerClient peer : peers) {
            heartbeatInFlight.put(peer, new AtomicBoolean(false));
        }

        System.out.println(nodeId + " recovered term=" + currentTerm + ", votedFor=" + votedFor);
    }

    public synchronized void start() {
        if (gameStatsSink != null) {
            scheduler.scheduleAtFixedRate(this::flushFinishedGames, 1, 1, TimeUnit.SECONDS);
        }
        resetElectionTimer();
    }

    public synchronized long getCommitIndex() {
    return commitIndex;
}

    private synchronized void resetElectionTimer() {
        if (role == RaftRole.LEADER) {
            return;
        }

        if (electionTask != null) {
            electionTask.cancel(false);
        }

        int timeoutMs = ThreadLocalRandom.current().nextInt(500, 801);

        electionTask = scheduler.schedule( this::startElection, timeoutMs, TimeUnit.MILLISECONDS);
    }

    private void startElection() {
        final long round;
        final long proposedTerm;

        synchronized (this) {
            if (role == RaftRole.LEADER) {
                return;
            }

            if (heardFromLeaderRecently()) {
                resetElectionTimer();
                return;
            }

            round = ++electionRound;
            proposedTerm = currentTerm + 1;
            preVotesReceived = 1; // vote for self
            resetElectionTimer();

            if (preVotesReceived >= majority) {
                beginRealElection();
                return;
            }
        }

        for (PeerClient peer : peers) {
            rpcExecutor.execute(() -> preVoteFromPeer(peer, round, proposedTerm));
        }
    }

    private void preVoteFromPeer(PeerClient peer, long round, long proposedTerm) {
        VoteRequest request = buildVoteRequest(proposedTerm);

        try {
            VoteResponse response = peer.preVote(request);

            synchronized (this) {
                if (response.getTerm() > currentTerm) {
                    stepDown(response.getTerm());
                    return;
                }

                if (round != electionRound || role == RaftRole.LEADER || proposedTerm != currentTerm + 1 || !response.getVoteGranted()) {
                    return;
                }

                preVotesReceived++;

                if (preVotesReceived >= majority) {
                    beginRealElection();
                }
            }
        } catch (Exception e) {
            System.out.println(nodeId + " pre-vote failed: " + e.getMessage());
        }
    }

    // Caller must hold the RaftNode monitor.
    private void beginRealElection() {
        if (role == RaftRole.LEADER) {
            return;
        }

        // Invalidate any remaining pre-vote replies for this round.
        electionRound++;

        role = RaftRole.CANDIDATE;
        currentTerm++;
        votedFor = nodeId;
        leaderId = null;
        votesGranted.clear();
        votesGranted.add(nodeId);
        persistState();

        final long electionTerm = currentTerm;

        System.out.println(nodeId + " became CANDIDATE for term " + currentTerm);

        if (votesGranted.size() >= majority) {
            becomeLeader();
            return;
        }

        for (PeerClient peer : peers) {
            rpcExecutor.execute(() -> requestVoteFromPeer(peer, electionTerm));
        }
    }

    private void requestVoteFromPeer(PeerClient peer, long electionTerm) {
        VoteRequest request = buildVoteRequest(electionTerm);

        try {
            VoteResponse response = peer.requestVote(request);

            synchronized (this) {
                if (response.getTerm() > currentTerm) {
                    stepDown(response.getTerm());
                    return;
                }

                if (role != RaftRole.CANDIDATE || currentTerm != electionTerm) {
                    return;
                }

                // add() returns false if this peer already counted, so a
                // duplicate or late reply can't push the count over the line.
                if (response.getVoteGranted() && votesGranted.add(peer.getPeerAddress())) {
                    System.out.println(nodeId + " received vote for term " + electionTerm + " (" + votesGranted.size() + "/" + majority + ")");

                    if (votesGranted.size() >= majority) {
                        becomeLeader();
                    }
                }
            }
        } catch (Exception e) {
            System.out.println(nodeId + " could not obtain vote from peer: " + e.getMessage());
        }
    }

    public synchronized VoteResponse handlePreVote(VoteRequest request) {
        // A pre-vote never changes local state. Deny it if we are the leader,
        // or if we heard from a leader recently. Only a proposed term above ours can win.
        boolean grant = role != RaftRole.LEADER && request.getTerm() > currentTerm && !heardFromLeaderRecently() && isCandidateLogUpToDate(request);

        return VoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(grant).build();
    }

    public synchronized VoteResponse handleVoteRequest(VoteRequest request) {
        // Reject candidates from older terms outright.
        if (request.getTerm() < currentTerm) {
            return VoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
        }

        // Leader stickiness: while we hear from a leader, refuse to let a
        // higher term disrupt the cluster. Do not update our term here.
        if (heardFromLeaderRecently() && request.getTerm() > currentTerm) {
            return VoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
        }

        if (request.getTerm() > currentTerm) {
            updateTerm(request.getTerm());
        }

        if (!isCandidateLogUpToDate(request)) {
            return VoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
        }

        // The log is not implemented yet, so both nodes have empty logs.
        boolean candidateLogIsUpToDate = isCandidateLogUpToDate(request);

        boolean canVote = votedFor == null || votedFor.equals(request.getCandidateId());

        boolean grantVote = canVote && candidateLogIsUpToDate;

        if (grantVote) {
            votedFor = request.getCandidateId();
            persistState();

            role = RaftRole.FOLLOWER;
            leaderId = null;

            resetElectionTimer();

            System.out.println(nodeId + " voted for " + request.getCandidateId() + " in term " + currentTerm);
        }

        return VoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(grantVote).build();
    }

    public synchronized AppendResponse handleAppendEntries(AppendRequest request) {
    // 1. Reject stale leaders.
    if (request.getTerm() < currentTerm) {
        return AppendResponse.newBuilder()
                .setTerm(currentTerm)
                .setSuccess(false)
                .build();
    }

    // 2. Record valid leader contact.
    lastLeaderContactMillis = System.currentTimeMillis();

    if (request.getTerm() > currentTerm) {
        updateTerm(request.getTerm());
    }

    // A candidate or former leader must become a follower.
    if (role != RaftRole.FOLLOWER) {
        System.out.println(
                nodeId + " demoted by leader " + request.getLeaderId()
                        + " in term " + request.getTerm()
        );
    }

    role = RaftRole.FOLLOWER;
    leaderId = request.getLeaderId();

    if (heartbeatTask != null) {
        heartbeatTask.cancel(false);
        heartbeatTask = null;
    }

    resetElectionTimer();

    try {
        // 3. Validate previous log index.
        long prevIndex = request.getPrevLogIndex();
        long prevTerm = request.getPrevLogTerm();

        if (prevIndex < 0) {
            return AppendResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setSuccess(false)
                    .setConflictIndex(1)
                    .setConflictTerm(0)
                    .build();
        }

        if (prevIndex > raftLog.lastIndex()) {
            return AppendResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setSuccess(false)
                    .setConflictIndex(raftLog.lastIndex() + 1)
                    .setConflictTerm(0)
                    .build();
        }

        // 4. Validate previous log term.
        if (prevIndex > 0 && raftLog.termAt(prevIndex) != prevTerm) {
            long conflictTerm = raftLog.termAt(prevIndex);
            long conflictIndex = prevIndex;

            while (conflictIndex > 1 && raftLog.termAt(conflictIndex - 1) == conflictTerm) {
                conflictIndex--;
            }

            return AppendResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setSuccess(false)
                    .setConflictIndex(conflictIndex)
                    .setConflictTerm(conflictTerm)
                    .build();
        }


        // 5. Validate incoming entries before modifying the WAL.
        long expectedIndex = prevIndex + 1;

        for (var entry : request.getEntriesList()) {
            if (entry.getIndex() != expectedIndex) {
                return AppendResponse.newBuilder().setTerm(currentTerm).setSuccess(false).build();
            }

            if (entry.getTerm() <= 0 || entry.getTerm() > request.getTerm()) {
                return AppendResponse.newBuilder().setTerm(currentTerm).setSuccess(false).build();
            }

            expectedIndex++;
        }

        // 6. Append new entries and resolve conflicts.
        boolean conflictFound = false;

        for (var entry : request.getEntriesList()) {
            long index = entry.getIndex();

            if (!conflictFound && index <= raftLog.lastIndex()) {
                var existing = raftLog.getEntry(index);

                if (existing.isEmpty()) {
                    return AppendResponse.newBuilder().setTerm(currentTerm).setSuccess(false).build();
                }

                // Same index and term means this entry is already present.
                if (existing.get().getTerm() == entry.getTerm()) {
                    continue;
                }

                // Different terms: remove this entry and everything after it.
                raftLog.truncateSuffix(index);
                conflictFound = true;
            }

            // Append the new entry to persistent storage.
            raftLog.append(entry);
        }

        // 7. Advance commit index based on the leader's commit index.
        long lastNewIndex = prevIndex + request.getEntriesCount();
        long newCommitIndex = Math.min(request.getLeaderCommit(), lastNewIndex);

        if (newCommitIndex > commitIndex) {
            commitIndex = newCommitIndex;
            applyCommitted();
        }

        return AppendResponse.newBuilder().setTerm(currentTerm).setSuccess(true).build();

    } catch (IOException e) {
        System.err.println(nodeId + " failed to process AppendEntries: " + e.getMessage());

        return AppendResponse.newBuilder().setTerm(currentTerm).setSuccess(false).build();
    }
}

    private void becomeLeader() {
        if (role != RaftRole.CANDIDATE) {
            return;
        }

        role = RaftRole.LEADER;
        leaderId = nodeId;

        if (electionTask != null) {
            electionTask.cancel(false);
        }
        long noopIndex = lastLogIndex() + 1;

        for (PeerClient peer : peers) {
            nextIndex.put(peer.getPeerAddress(), noopIndex);
            matchIndex.put(peer.getPeerAddress(), 0L);
        }

        try {
            raftLog.append(LogEntry.newBuilder().setTerm(currentTerm).setIndex(noopIndex).build());
        } catch (IOException e) {
            System.out.println(nodeId + " could not append leader no-op: " + e.getMessage());
            role = RaftRole.FOLLOWER;
            leaderId = null;
            resetElectionTimer();
            return;
        }

        System.out.println(nodeId + " became LEADER for term " + currentTerm);

        heartbeatTask = scheduler.scheduleAtFixedRate(this::replicateToPeers, 0, 75, TimeUnit.MILLISECONDS);
    }

    private void replicateToPeers() {
    final List<Replication> work = new ArrayList<>();

    synchronized (this) {
        if (role != RaftRole.LEADER) {
            return;
        }

        for (PeerClient peer : peers) {
            AtomicBoolean busy = heartbeatInFlight.get(peer);
            if (!busy.compareAndSet(false, true)) {
                continue; // previous RPC to this peer is still pending
            }
            try {
                work.add(buildReplication(peer, currentTerm));
            } catch (IOException e) {
                busy.set(false);
                System.out.println(nodeId + " could not build replication: " + e.getMessage());
            }
        }
    }

        for (Replication r : work) {
            rpcExecutor.execute(() -> sendReplication(r));
        }
    }

    private Replication buildReplication(PeerClient peer, long term) throws IOException {
        String key = peer.getPeerAddress();
        long next = nextIndex.get(key);
        long prevIndex = next - 1;
        long prevTerm = raftLog.termAt(prevIndex);

        List<LogEntry> entries = raftLog.entriesFrom(next, MAX_BATCH);

        AppendRequest request = AppendRequest.newBuilder().setTerm(term).setLeaderId(nodeId).setPrevLogIndex(prevIndex).setPrevLogTerm(prevTerm).addAllEntries(entries).setLeaderCommit(commitIndex).build();

        return new Replication(peer, request, term, prevIndex + entries.size());
    }

    private void sendReplication(Replication r) {
        try {
            AppendResponse response = r.peer().appendEntries(r.request());

            synchronized (this) {
                if (response.getTerm() > currentTerm) {
                    stepDown(response.getTerm());
                    return;
                }

                // Ignore replies from a previous term or after losing leadership.
                if (role != RaftRole.LEADER || currentTerm != r.term()) {
                    return;
                }

                String key = r.peer().getPeerAddress();

                if (response.getSuccess()) {
                    matchIndex.merge(key, r.lastSent(), Math::max);
                    nextIndex.put(key, matchIndex.get(key) + 1);
                    advanceCommitIndex();
                    applyCommitted();
                } else {
                    // Jump back to the follower's conflict point, but always move
                    // strictly backward so the retry loop makes progress.
                    long next = nextIndex.get(key);
                    long hint = response.getConflictIndex() > 0 ? response.getConflictIndex() : next - 1;
                    nextIndex.put(key, Math.max(1, Math.min(hint, next - 1)));
                }
            }
        } catch (Exception e) {
            System.out.println(nodeId + " replication to " + r.peer().getPeerAddress() + " failed: " + e.getMessage());
        } finally {
            heartbeatInFlight.get(r.peer()).set(false);
        }
    }

    private void advanceCommitIndex() throws IOException {
        for (long n = raftLog.lastIndex(); n > commitIndex; n--) {
            if (raftLog.termAt(n) != currentTerm) {
                break;
            }

            int replicas = 1;
            for (PeerClient peer : peers) {
                if (matchIndex.getOrDefault(peer.getPeerAddress(), 0L) >= n) {
                    replicas++;
                }
            }

            if (replicas >= majority) {
                commitIndex = n;
                return;
            }
        }
    }

    private void applyCommitted() throws IOException {
        while (lastApplied < commitIndex) {
            lastApplied++;
            LogEntry entry = raftLog.getEntry(lastApplied).orElseThrow(() -> new IllegalStateException("Committed index missing: " + lastApplied));
            stateMachine.apply(entry);
        }
    }


    public synchronized IngestResult ingest(PlayEvent event) throws IOException {
        if (role != RaftRole.LEADER) {
            return new IngestResult(false, 0, currentTerm, leaderId);
        }

        long index = raftLog.lastIndex() + 1;

        raftLog.append(LogEntry.newBuilder().setTerm(currentTerm).setIndex(index).setEvent(event).build());

        advanceCommitIndex();
        applyCommitted();

        return new IngestResult(true, index, currentTerm, nodeId);
    }

    public synchronized PlayerStatsStateMachine.Line stats(String gameId, int playerId) {
        return stateMachine.get(gameId, playerId);
    }

    public synchronized Optional<PlayerStatsStateMachine.Line> leaderStats(String gameId, int playerId) {
        if (role != RaftRole.LEADER) {
            return Optional.empty();
        }
        return Optional.of(stateMachine.get(gameId, playerId));
    }

    private synchronized void stepDown(long newTerm) {
        updateTerm(newTerm);
        role = RaftRole.FOLLOWER;
        leaderId = null;

        if (heartbeatTask != null) {
            heartbeatTask.cancel(false);
            heartbeatTask = null;
        }

        resetElectionTimer();

        System.out.println(nodeId + " stepped down; current term=" + currentTerm);
    }

    private void updateTerm(long newTerm) {
        currentTerm = newTerm;
        votedFor = null;
        role = RaftRole.FOLLOWER;
        leaderId = null;

        if (heartbeatTask != null) {
            heartbeatTask.cancel(false);
            heartbeatTask = null;
        }

        persistState();
    }

    private void persistState() {
        try {
            stateStore.save(currentTerm, votedFor);
        } catch (IOException e) {
            throw new IllegalStateException("Could not persist Raft state", e);
        }
    }

    private long lastLogIndex() {
        return raftLog.lastIndex();
    }

    private long lastLogTerm() {
        try {
                return raftLog.lastTerm();
        }   
        catch (IOException e) {
                throw new IllegalStateException("Failed to read last log term", e);
        }
    }

    private VoteRequest buildVoteRequest(long term) {
        return VoteRequest.newBuilder().setTerm(term).setCandidateId(nodeId).setLastLogIndex(lastLogIndex()).setLastLogTerm(lastLogTerm()).build();
    }

    private boolean isCandidateLogUpToDate(VoteRequest request) {
        long localLastTerm = lastLogTerm();
        long localLastIndex = lastLogIndex();

        if (request.getLastLogTerm() != localLastTerm) {
            return request.getLastLogTerm() > localLastTerm;
        }

        return request.getLastLogIndex() >= localLastIndex;
    }

    public void setGameStatsSink(GameStatsSink sink) {
    this.gameStatsSink = sink;
}

    private void flushFinishedGames() {
        List<PendingFlush> work = new ArrayList<>();

        synchronized (this) {
            if (role != RaftRole.LEADER) {
                return;
            }

            for (String gameId : stateMachine.finishedGames()) {
                if (flushedGames.contains(gameId) || flushing.contains(gameId)) {
                    continue;
                }
                flushing.add(gameId);
                work.add(new PendingFlush(gameId, stateMachine.snapshot(gameId)));
            }
        }

        for (PendingFlush p : work) {
            rpcExecutor.execute(() -> writeGame(p));
        }
    }

    private void writeGame(PendingFlush p) {
        boolean ok = false;
        try {
            gameStatsSink.upsertGame(p.gameId(), p.rows());
            ok = true;
        } catch (Exception e) {
            System.out.println(nodeId + " flush failed for " + p.gameId() + ": " + e.getMessage());
        } finally {
            synchronized (this) {
                flushing.remove(p.gameId());
                if (ok) {
                    flushedGames.add(p.gameId());
                }
            }
        }
    }

    public synchronized CommitStatus status(long index, long term) throws IOException {
        if (commitIndex >= index) {
            if (raftLog.termAt(index) == term) {
                return CommitStatus.COMMITTED;
            }
            else {
                return CommitStatus.SUPERSEDED;
            }
        }
        if (role != RaftRole.LEADER || currentTerm != term) {
            return CommitStatus.SUPERSEDED;
        }
        return CommitStatus.PENDING;
    }

    private boolean heardFromLeaderRecently() {
        return System.currentTimeMillis() - lastLeaderContactMillis < LEADER_LEASE_MS;
    }

    public synchronized String getNodeId() {
        return nodeId;
    }

    public synchronized long getCurrentTerm() {
        return currentTerm;
    }

    public synchronized RaftRole getRole() {
        return role;
    }

    public synchronized String getLeaderId() {
        return leaderId;
    }

    public synchronized Optional<Long> leaderTermIfLeader() {
        if (role == RaftRole.LEADER) {
            return Optional.of(currentTerm);
        }
        else {
            return Optional.empty();
        }
    }

    public void shutdown() {
        heartbeatTask = null;
        scheduler.shutdownNow();
        rpcExecutor.shutdownNow();
    }
}