package ru.nsu.klochikhina.raft.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.*;
import ru.nsu.klochikhina.raft.dto.AddEntries;
import ru.nsu.klochikhina.raft.dto.AddEntriesResponse;
import ru.nsu.klochikhina.raft.dto.HashtableCasInput;
import ru.nsu.klochikhina.raft.dto.HashtablePostInput;
import ru.nsu.klochikhina.raft.dto.HashtablePostOutput;
import ru.nsu.klochikhina.raft.dto.LockInput;
import ru.nsu.klochikhina.raft.dto.ReleaseInput;
import ru.nsu.klochikhina.raft.service.ClientService;

import java.util.List;

@RequiredArgsConstructor
@RestController
public class ClientController {

    private final ClientService clientService;

    @PostMapping("/query")
    public ResponseEntity<?> query(@RequestBody HashtablePostInput query) {
        return clientService.put(query);
    }

    @PostMapping("/add_entries")
    public ResponseEntity<AddEntriesResponse> addEntries(@RequestBody AddEntries batch) {
        return write(batch.entries());
    }

    @PostMapping("/cas")
    public ResponseEntity<?> compareAndSwap(@RequestBody HashtableCasInput request) {
        return clientService.compareAndSwap(request);
    }

    @PostMapping("/lock")
    public ResponseEntity<?> lock(@RequestBody LockInput request) {
        return clientService.lock(request);
    }

    @PostMapping("/release")
    public ResponseEntity<?> release(@RequestBody ReleaseInput request) {
        return clientService.release(request);
    }

    @GetMapping("/query")
    public ResponseEntity<?> query(@RequestParam String key)
            throws MissingServletRequestParameterException {
        if (key.isEmpty()) {
            throw new MissingServletRequestParameterException("key", "String");
        }
        return clientService.getQuery(key);
    }

    @GetMapping("/log")
    public List<HashtablePostOutput> log() {
        return clientService.showLog();
    }

    private ResponseEntity<AddEntriesResponse> write(List<HashtablePostInput> entries) {
        AddEntriesResponse response = clientService.addEntries(entries);
        if (response.status() == HttpStatus.TEMPORARY_REDIRECT) {
            return ResponseEntity.status(response.status()).build();
        }
        return ResponseEntity.status(response.status()).body(response);
    }
}
