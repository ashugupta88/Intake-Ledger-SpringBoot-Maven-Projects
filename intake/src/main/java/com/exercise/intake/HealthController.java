package com.exercise.intake;

import org.springframework.web.bind.annotation.*;

@RestController
public class HealthController {
    @GetMapping("/health")
    public String health() {
        return "INTAKE_UP";
    }
}
