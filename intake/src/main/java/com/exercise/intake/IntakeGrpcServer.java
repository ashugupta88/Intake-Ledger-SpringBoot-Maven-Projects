package com.exercise.intake;

import com.exercise.instruction.v1.*;
import com.exercise.common.v1.*;
import com.exercise.ledger.v1.*;
import com.google.rpc.*;
import io.grpc.*;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

@Configuration
public class IntakeGrpcServer {

    @Value("${grpc.port:9090}")
    int port;

    @Value("${ledger.address:localhost:9091}")
    String ledgerAddress;

    @Value("${ledger.deadline-ms:1500}")
    long deadlineMs;

    Server server;
    ManagedChannel channel;

    final Map<String, Instruction> instructions = new ConcurrentHashMap<>();
    final Map<String, Instruction> refs = new ConcurrentHashMap<>();
    final Map<String, Map<String, InstructionEvent>> eventStore = new ConcurrentHashMap<>();
    final Map<String, AtomicLong> seq = new ConcurrentHashMap<>();
    final Map<String, List<StreamObserver<InstructionEvent>>> subscribers = new ConcurrentHashMap<>();

    static String key(String t, String id) {
        return t + "|" + id;
    }

    static class Instruction {
        String tenant, id, ref, account, reservation, currency, correlation, reason = "";
        long amount, accepted, closed;
        InstructionState state;

        Instruction(String t, String i, String r, String a, long n, String c, String corr) {
            tenant = t;
            id = i;
            ref = r;
            account = a;
            amount = n;
            currency = c;
            correlation = corr;
        }
    }

    @PostConstruct
    void start() {
        channel = ManagedChannelBuilder.forTarget(ledgerAddress).usePlaintext().build();
        server = ServerBuilder.forPort(port).addService(new Service()).build();
        try {
            server.start();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @PreDestroy
    void stop() {
        if (server != null) server.shutdown();
        if (channel != null) channel.shutdown();
    }

    RuntimeException error(io.grpc.Status.Code code, String reason, String msg, Envelope e) {
        ErrorDetail d = ErrorDetail.newBuilder().setReasonCode(reason).setMessage(msg).setCorrelationId(e == null ? "" : e.getCorrelationId()).build();
        com.google.rpc.Status s = com.google.rpc.Status.newBuilder().setCode(code.value()).setMessage(msg).addDetails(com.google.protobuf.Any.pack(d)).build();
        return StatusProto.toStatusRuntimeException(s);
    }

    boolean valid(Envelope e) {
        return e != null && !e.getTenantId().isBlank() && !e.getMessageId().isBlank() && !e.getCorrelationId().isBlank();
    }

    Envelope child(Envelope e, String key) {
        return Envelope.newBuilder().setMessageId(UUID.randomUUID().toString()).setTenantId(e.getTenantId()).setCorrelationId(e.getCorrelationId()).setIdempotencyKey(key).setOccurredAtNs(System.nanoTime()).build();
    }

    void emit(Instruction i, Envelope e) {
        long n = seq.computeIfAbsent(i.tenant, x -> new AtomicLong()).incrementAndGet();
        InstructionEvent ev = InstructionEvent.newBuilder()
                .setSequence(n)
                .setTenantId(i.tenant)
                .setInstructionId(i.id)
                .setState(i.state)
                .setReasonCode(i.reason).setCorrelationId(e.getCorrelationId()).setOccurredAtNs(System.nanoTime()).build();
        eventStore.computeIfAbsent(i.tenant, x -> new ConcurrentSkipListMap<>()).put(String.format("%020d", n), ev);
        for (StreamObserver<InstructionEvent> s : subscribers.getOrDefault(i.tenant, List.of()))
            try {
                s.onNext(ev);
            } catch (Exception ignored) {
            }
    }

    class Service extends InstructionServiceGrpc.InstructionServiceImplBase {
        @Override
        public void submitInstruction(SubmitInstructionRequest q, StreamObserver<SubmitInstructionResponse> o) {
            Envelope e = q.getEnvelope();
            if (!valid(e) || q.getClientReference().isBlank() || q.getClientReference().length() > 20 || q.getAccountId().isBlank() || q.getAmount().getMinorUnits() <= 0 || q.getAmount().getCurrency().isBlank()) {
                o.onError(error(io.grpc.Status.Code.INVALID_ARGUMENT, "INTAKE_INVALID_REQUEST", "Malformed request", e));
                return;
            }
            synchronized (IntakeGrpcServer.this) {
                String rk = key(e.getTenantId(), q.getClientReference());
                Instruction prior = refs.get(rk);
                if (prior != null) {
                    if (prior.account.equals(q.getAccountId()) && prior.amount == q.getAmount().getMinorUnits() && prior.currency.equals(q.getAmount().getCurrency())) {
                        o.onNext(response(prior));
                        o.onCompleted();
                        return;
                    }
                    o.onError(error(io.grpc.Status.Code.ALREADY_EXISTS, "INTAKE_DUPLICATE_REFERENCE", "Reference reused with different payload", e));
                    return;
                }
                Instruction i = new Instruction(e.getTenantId(), UUID.randomUUID().toString(), q.getClientReference(), q.getAccountId(), q.getAmount().getMinorUnits(), q.getAmount().getCurrency(), e.getCorrelationId());
                i.accepted = System.nanoTime();
                try {
                    ReserveResponse rr = LedgerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS).reserve(ReserveRequest.newBuilder().setEnvelope(child(e, "reserve-" + i.id)).setAccountId(i.account).setAmount(q.getAmount()).build());
                    i.reservation = rr.getReservationId();
                    i.state = InstructionState.ACCEPTED;
                } catch (StatusRuntimeException ex) {
                    if (ex.getStatus().getCode() == io.grpc.Status.Code.FAILED_PRECONDITION) {
                        i.state = InstructionState.REJECTED;
                        i.reason = "INTAKE_INSUFFICIENT_FUNDS";
                    } else {
                        o.onError(error(io.grpc.Status.Code.UNAVAILABLE, "INTAKE_LEDGER_UNAVAILABLE", "Ledger unavailable or deadline exceeded", e));
                        return;
                    }
                }
                instructions.put(key(i.tenant, i.id), i);
                refs.put(rk, i);
                emit(i, e);
                o.onNext(response(i));
                o.onCompleted();
            }
        }

        SubmitInstructionResponse response(Instruction i) {
            return SubmitInstructionResponse.newBuilder().setInstructionId(i.id).setState(i.state).setReasonCode(i.reason).build();
        }

        Instruction get(Envelope e, String id) {
            Instruction i = instructions.get(key(e.getTenantId(), id));
            if (i == null)
                throw error(io.grpc.Status.Code.NOT_FOUND, "INTAKE_INSTRUCTION_NOT_FOUND", "Instruction not found", e);
            return i;
        }

        @Override
        public void settleInstruction(SettleInstructionRequest q, StreamObserver<SettleInstructionResponse> o) {
            Envelope e = q.getEnvelope();
            synchronized (IntakeGrpcServer.this) {
                try {
                    Instruction i = get(e, q.getInstructionId());
                    if (i.state != InstructionState.ACCEPTED)
                        throw error(io.grpc.Status.Code.FAILED_PRECONDITION, "INTAKE_ILLEGAL_TRANSITION", "Only ACCEPTED can settle", e);
                    LedgerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS).commit(CommitRequest.newBuilder().setEnvelope(child(e, "commit-" + i.id)).setReservationId(i.reservation).build());
                    i.state = InstructionState.SETTLED;
                    i.closed = System.nanoTime();
                    emit(i, e);
                    o.onNext(SettleInstructionResponse.newBuilder().setState(i.state).build());
                    o.onCompleted();
                } catch (Throwable t) {
                    o.onError(t);
                }
            }
        }

        @Override
        public void cancelInstruction(CancelInstructionRequest q, StreamObserver<CancelInstructionResponse> o) {
            Envelope e = q.getEnvelope();
            synchronized (IntakeGrpcServer.this) {
                try {
                    Instruction i = get(e, q.getInstructionId());
                    if (i.state != InstructionState.ACCEPTED)
                        throw error(io.grpc.Status.Code.FAILED_PRECONDITION, "INTAKE_ILLEGAL_TRANSITION", "Only ACCEPTED can cancel", e);
                    LedgerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS).release(ReleaseRequest.newBuilder().setEnvelope(child(e, "release-" + i.id)).setReservationId(i.reservation).build());
                    i.state = InstructionState.CANCELLED;
                    i.closed = System.nanoTime();
                    emit(i, e);
                    o.onNext(CancelInstructionResponse.newBuilder().setState(i.state).build());
                    o.onCompleted();
                } catch (Throwable t) {
                    o.onError(t);
                }
            }
        }

        @Override
        public void getInstruction(GetInstructionRequest q, StreamObserver<GetInstructionResponse> o) {
            try {
                Instruction i = get(q.getEnvelope(), q.getInstructionId());
                o.onNext(GetInstructionResponse.newBuilder().setInstructionId(i.id).setClientReference(i.ref).setAccountId(i.account).setAmount(Money.newBuilder().setMinorUnits(i.amount).setCurrency(i.currency)).setState(i.state).setReasonCode(i.reason).setReservationId(i.reservation).setAcceptedAtNs(i.accepted).setClosedAtNs(i.closed).build());
                o.onCompleted();
            } catch (Throwable t) {
                o.onError(t);
            }
        }

        @Override
        public void streamEvents(StreamEventsRequest q, StreamObserver<InstructionEvent> o) {
            String t = q.getEnvelope().getTenantId();
            Map<String, InstructionEvent> evs = eventStore.getOrDefault(t, Map.of());
            for (InstructionEvent ev : evs.values()) if (ev.getSequence() > q.getFromSequence()) o.onNext(ev);
            subscribers.computeIfAbsent(t, x -> new CopyOnWriteArrayList<>()).add(o);
        }
    }
}
