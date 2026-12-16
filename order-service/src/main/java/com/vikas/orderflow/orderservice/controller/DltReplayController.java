package com.vikas.orderflow.orderservice.controller;

import com.vikas.orderflow.orderservice.dto.DltReplayRequest;
import com.vikas.orderflow.orderservice.service.DltReplayService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/dlt")
public class DltReplayController {

    private final DltReplayService dltReplayService;

    public DltReplayController(DltReplayService dltReplayService) {
        this.dltReplayService = dltReplayService;
    }

    @PostMapping("/replay")
    public ResponseEntity<String> replay(
            @Valid @RequestBody DltReplayRequest request
    ) throws Exception {

        dltReplayService.replay(request);

        return ResponseEntity.accepted()
                .body("Event successfully submitted for replay");
    }
}