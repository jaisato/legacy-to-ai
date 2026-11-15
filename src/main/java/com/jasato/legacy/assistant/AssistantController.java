package com.jasato.legacy.assistant;

import com.jasato.legacy.security.Actor;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.http.*;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

@RestController
public class AssistantController {
  public record Question(@NotBlank @Size(max = 1000) String question) {}

  private final AssistantService assistant;

  public AssistantController(AssistantService assistant) {
    this.assistant = assistant;
  }

  @PostMapping("/api/v1/assistant")
  public ResponseEntity<AssistantService.Answer> answer(
      @AuthenticationPrincipal Actor actor, @Valid @RequestBody Question question) {
    var answer = assistant.answer(actor, question.question());
    return ResponseEntity.status(answer.status().equals("unavailable") ? 503 : 200)
        .cacheControl(CacheControl.noStore())
        .body(answer);
  }
}
