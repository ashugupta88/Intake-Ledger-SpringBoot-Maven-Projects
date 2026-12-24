package com.exercise.ledger;
import org.springframework.web.bind.annotation.*;

@RestController
public class HealthController {
    @GetMapping("/health")
    public String health() {
        return "LEDGER_UP";
    }
}
