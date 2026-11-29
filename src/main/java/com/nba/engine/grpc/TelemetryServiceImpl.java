package com.nba.engine.grpc;

import com.nba.engine.raft.RaftNode;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import io.grpc.Status;

public class TelemetryServiceImpl
        extends RaftTelemetryServiceGrpc.RaftTelemetryServiceImplBase {

    private final String nodeId;
    private final RaftNode raftNode;

    private static final long COMMIT_TIMEOUT_MS = 2_000;

    public TelemetryServiceImpl(String nodeId, RaftNode raftNode) {
        this.nodeId = nodeId;
        this.raftNode = raftNode;
    }

    @Override
    public void ping(PingRequest request, StreamObserver<PingResponse> responseObserver) {

        System.out.println(nodeId + " received ping from " + request.getSenderId());
        PingResponse response = PingResponse.newBuilder().setReceiverId(nodeId).setSuccess(true).build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void requestVote(VoteRequest request, StreamObserver<VoteResponse> responseObserver) {

        VoteResponse response = raftNode.handleVoteRequest(request);

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void appendEntries(AppendRequest request, StreamObserver<AppendResponse> responseObserver) {

        AppendResponse response = raftNode.handleAppendEntries(request);
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override 
    public void preVote(VoteRequest request, StreamObserver<VoteResponse> observer) {
        observer.onNext(raftNode.handlePreVote(request));
        observer.onCompleted();
    }

    @Override
    public void ingestPlayEvent(PlayEvent event, StreamObserver<IngestAck> responseObserver) {
        responseObserver.onNext(ingestAndWait(event));
        responseObserver.onCompleted();
    }

    private IngestAck ingestAndWait(PlayEvent event) {
        if (event.getEventId().isBlank()) {
            return reject(nodeId, 0);
        }

        try {
            RaftNode.IngestResult result = raftNode.ingest(event);

            if (!result.accepted()) {
                return reject(result.leaderHint(), 0);
            }

            long deadline = System.currentTimeMillis() + COMMIT_TIMEOUT_MS;

            while (true) {
                RaftNode.CommitStatus status = raftNode.status(result.index(), result.term());

                if (status == RaftNode.CommitStatus.COMMITTED) {
                    return IngestAck.newBuilder().setAccepted(true).setLeaderHint(nodeId).setLogIndex(result.index()).build();
                }

                if (status == RaftNode.CommitStatus.SUPERSEDED) {
                    return reject(raftNode.getLeaderId(), result.index());
                }

                if (System.currentTimeMillis() >= deadline) {
                    // Still pending: not confirmed. Retry with the same event_id.
                    return reject(nodeId, result.index());
                }

                Thread.sleep(10);
            }
        } catch (IOException e) {
            return reject(nodeId, 0);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return reject(nodeId, 0);
        }
    }

    @Override
    public void getPlayerStats(PlayerQuery request, StreamObserver<PlayerBoxScore> responseObserver) {
        var line = raftNode.leaderStats(request.getGameId(), request.getPlayerId());

        if (line.isEmpty()) {
            responseObserver.onError(Status.FAILED_PRECONDITION.withDescription("not leader; leader is " + raftNode.getLeaderId()).asRuntimeException());
            return;
        }

        responseObserver.onNext(PlayerBoxScore.newBuilder().setGameId(request.getGameId()).setPlayerId(request.getPlayerId()).setPoints(line.get().points()).setRebounds(line.get().rebounds()).setAssists(line.get().assists()).build());
        responseObserver.onCompleted();
    }

    private IngestAck reject(String leaderHint, long logIndex) {
        return IngestAck.newBuilder().setAccepted(false).setLeaderHint(leaderHint == null ? "" : leaderHint).setLogIndex(logIndex).build();
    }
}