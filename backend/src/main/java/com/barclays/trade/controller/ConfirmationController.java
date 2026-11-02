package com.barclays.trade.controller;

import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.repository.ConfirmationRepository;
import org.springframework.web.bind.annotation.*;
import com.barclays.trade.service.ConfirmationDocumentService;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import java.io.IOException;

@RestController
@RequestMapping("/api/v1/confirmations")
public class ConfirmationController {
    private final ConfirmationRepository repository;

    private final ConfirmationDocumentService documents;

    public ConfirmationController(ConfirmationRepository repository, ConfirmationDocumentService documents) {
        this.repository = repository;
        this.documents = documents;
    }

    @GetMapping
    public ApiResponse<?> getAll() {
        return ApiResponse.success("Confirmations retrieved.", repository.findAll());
    }

    @GetMapping("/{confirmationId}/document")
    public ResponseEntity<byte[]> downloadDocument(@PathVariable String confirmationId) throws IOException {
        byte[] pdf = documents.download(confirmationId);
        String filename = "confirmation-" + confirmationId.replaceAll("[^A-Za-z0-9._-]", "_") + ".pdf";
        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_PDF)
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + filename + "\"")
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .contentLength(pdf.length)
                .body(pdf);
    }

    @GetMapping("/{confirmationId}")
    public ApiResponse<?> getById(@PathVariable String confirmationId) {
        return ApiResponse.success("Confirmation retrieved.", repository.findById(confirmationId));
    }
}
