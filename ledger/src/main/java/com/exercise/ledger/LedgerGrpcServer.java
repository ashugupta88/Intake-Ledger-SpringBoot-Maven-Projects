package com.exercise.ledger;

import com.exercise.common.v1.ErrorDetail;
import com.exercise.ledger.v1.*;
import com.exercise.common.v1.*;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.BufferedReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Configuration
public class LedgerGrpcServer {

    @Value("${grpc.port:9091}")
    int port;

    @Value("${ledger.seed-file:../seed/accounts.csv}")
    String seedFile;

    private Server server;
    final Map<String, Account> accounts = new ConcurrentHashMap<>();
    final Map<String, Reservation> reservations = new ConcurrentHashMap<>();
    final Map<String, Object> idem = new ConcurrentHashMap<>();

    private static String key(String t, String a) {
        return t + "|" + a;
    }

    static class Account {
        long balance, reserved;
        String currency;

        Account(long b, String c) {
            balance = b;
            currency = c;
        }
    }

    static class Reservation {
        String tenant, account, id, currency;
        long amount;
        String status = "OPEN";

        Reservation(String t, String a, String i, long n, String c) {
            tenant = t;
            account = a;
            id = i;
            amount = n;
            currency = c;
        }
    }

    @PostConstruct
    void start() throws Exception {
        Path p = Paths.get(seedFile);
        if (!p.isAbsolute()) p = p.toAbsolutePath().normalize();
        try (BufferedReader r = Files.newBufferedReader(p)) {
            String line = r.readLine();
            while ((line = r.readLine()) != null) {
                String[] x = line.split(",");
                accounts.put(key(x[0], x[1]), new Account(Long.parseLong(x[3]), x[2]));
            }
        }
        server = ServerBuilder.forPort(port).addService(new Service()).build().start();
    }

    @PreDestroy
    void stop() {
        if (server != null) server.shutdown();
    }

    RuntimeException error(Status.Code code, String reason, String message, Envelope e) {
        ErrorDetail d = ErrorDetail.newBuilder().setReasonCode(reason).setMessage(message).setCorrelationId(e == null ? "" : e.getCorrelationId()).build();
        com.google.rpc.Status s = com.google.rpc.Status.newBuilder().setCode(code.value()).setMessage(message).addDetails(com.google.protobuf.Any.pack(d)).build();
        return StatusProto.toStatusRuntimeException(s);
    }

    boolean valid(Envelope e) {
        return e != null && !e.getTenantId().isBlank() && !e.getMessageId().isBlank() && !e.getCorrelationId().isBlank();
    }

    class Service extends LedgerServiceGrpc.LedgerServiceImplBase {

        @Override
        public void reserve(ReserveRequest q, StreamObserver<ReserveResponse> o) {
            synchronized (LedgerGrpcServer.this) {
                Envelope e = q.getEnvelope();
                if (!valid(e) || e.getIdempotencyKey().isBlank()) {
                    o.onError(error(Status.Code.INVALID_ARGUMENT, "LEDGER_INVALID_ENVELOPE", "Missing envelope field", e));
                    return;
                }
                String ik = key(e.getTenantId(), e.getIdempotencyKey());
                Object old = idem.get(ik);
                if (old instanceof ReserveResponse) {
                    o.onNext((ReserveResponse) old);
                    o.onCompleted();
                    return;
                }
                if (q.getAmount().getMinorUnits() <= 0) {
                    o.onError(error(Status.Code.INVALID_ARGUMENT, "LEDGER_INVALID_AMOUNT", "Amount must be positive", e));
                    return;
                }
                Account a = accounts.get(key(e.getTenantId(), q.getAccountId()));
                if (a == null) {
                    o.onError(error(Status.Code.NOT_FOUND, "LEDGER_ACCOUNT_NOT_FOUND", "Account not found", e));
                    return;
                }
                if (!a.currency.equals(q.getAmount().getCurrency())) {
                    o.onError(error(Status.Code.INVALID_ARGUMENT, "LEDGER_CURRENCY_MISMATCH", "Currency mismatch", e));
                    return;
                }
                long available = a.balance - a.reserved;
                if (available < q.getAmount().getMinorUnits()) {
                    o.onError(error(Status.Code.FAILED_PRECONDITION, "LEDGER_INSUFFICIENT_FUNDS", "Insufficient funds", e));
                    return;
                }
                a.reserved += q.getAmount().getMinorUnits();
                String id = UUID.randomUUID().toString();
                reservations.put(key(e.getTenantId(), id), new Reservation(e.getTenantId(), q.getAccountId(), id, q.getAmount().getMinorUnits(), a.currency));
                ReserveResponse res = ReserveResponse.newBuilder().setReservationId(id).setAvailableAfter(Money.newBuilder().setMinorUnits(a.balance - a.reserved).setCurrency(a.currency)).build();
                idem.put(ik, res);
                o.onNext(res);
                o.onCompleted();
            }
        }

        @Override
        public void release(ReleaseRequest q, StreamObserver<ReleaseResponse> o) {
            synchronized (LedgerGrpcServer.this) {
                Envelope e = q.getEnvelope();
                if (!valid(e) || e.getIdempotencyKey().isBlank()) {
                    o.onError(error(Status.Code.INVALID_ARGUMENT, "LEDGER_INVALID_ENVELOPE", "Missing envelope field", e));
                    return;
                }
                String ik = key(e.getTenantId(), e.getIdempotencyKey());
                Object old = idem.get(ik);
                if (old instanceof ReleaseResponse) {
                    o.onNext((ReleaseResponse) old);
                    o.onCompleted();
                    return;
                }
                Reservation r = reservations.get(key(e.getTenantId(), q.getReservationId()));
                if (r == null) {
                    o.onError(error(Status.Code.NOT_FOUND, "LEDGER_RESERVATION_NOT_FOUND", "Reservation not found", e));
                    return;
                }
                if (!r.status.equals("OPEN")) {
                    o.onError(error(Status.Code.FAILED_PRECONDITION, "LEDGER_RESERVATION_CLOSED", "Reservation is closed", e));
                    return;
                }
                Account a = accounts.get(key(r.tenant, r.account));
                a.reserved -= r.amount;
                r.status = "RELEASED";
                ReleaseResponse res = ReleaseResponse.newBuilder().setAvailableAfter(Money.newBuilder().setMinorUnits(a.balance - a.reserved).setCurrency(a.currency)).build();
                idem.put(ik, res);
                o.onNext(res);
                o.onCompleted();
            }
        }

        @Override
        public void commit(CommitRequest q, StreamObserver<CommitResponse> o) {
            synchronized (LedgerGrpcServer.this) {
                Envelope e = q.getEnvelope();
                if (!valid(e) || e.getIdempotencyKey().isBlank()) {
                    o.onError(error(Status.Code.INVALID_ARGUMENT, "LEDGER_INVALID_ENVELOPE", "Missing envelope field", e));
                    return;
                }
                String ik = key(e.getTenantId(), e.getIdempotencyKey());
                Object old = idem.get(ik);
                if (old instanceof CommitResponse) {
                    o.onNext((CommitResponse) old);
                    o.onCompleted();
                    return;
                }
                Reservation r = reservations.get(key(e.getTenantId(), q.getReservationId()));
                if (r == null) {
                    o.onError(error(Status.Code.NOT_FOUND, "LEDGER_RESERVATION_NOT_FOUND", "Reservation not found", e));
                    return;
                }
                if (!r.status.equals("OPEN")) {
                    o.onError(error(Status.Code.FAILED_PRECONDITION, "LEDGER_RESERVATION_CLOSED", "Reservation is closed", e));
                    return;
                }
                Account a = accounts.get(key(r.tenant, r.account));
                a.balance -= r.amount;
                a.reserved -= r.amount;
                r.status = "COMMITTED";
                CommitResponse res = CommitResponse.newBuilder().setBalanceAfter(Money.newBuilder().setMinorUnits(a.balance).setCurrency(a.currency)).setAvailableAfter(Money.newBuilder().setMinorUnits(a.balance - a.reserved).setCurrency(a.currency)).build();
                idem.put(ik, res);
                o.onNext(res);
                o.onCompleted();
            }
        }

        @Override
        public void getBalance(GetBalanceRequest q, StreamObserver<GetBalanceResponse> o) {
            Envelope e = q.getEnvelope();
            if (!valid(e)) {
                o.onError(error(Status.Code.INVALID_ARGUMENT, "LEDGER_INVALID_ENVELOPE", "Missing envelope field", e));
                return;
            }
            Account a = accounts.get(key(e.getTenantId(), q.getAccountId()));
            if (a == null) {
                o.onError(error(Status.Code.NOT_FOUND, "LEDGER_ACCOUNT_NOT_FOUND", "Account not found", e));
                return;
            }
            o.onNext(GetBalanceResponse.newBuilder().setBalance(Money.newBuilder().setMinorUnits(a.balance).setCurrency(a.currency)).setReserved(Money.newBuilder().setMinorUnits(a.reserved).setCurrency(a.currency)).setAvailable(Money.newBuilder().setMinorUnits(a.balance - a.reserved).setCurrency(a.currency)).build());
            o.onCompleted();
        }
    }
}
