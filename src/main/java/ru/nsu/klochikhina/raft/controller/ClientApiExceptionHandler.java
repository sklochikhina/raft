package ru.nsu.klochikhina.raft.controller;

import org.springframework.http.HttpStatus;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import tools.jackson.core.JacksonException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@RestControllerAdvice(assignableTypes = ClientController.class)
public class ClientApiExceptionHandler {

    @ExceptionHandler(HttpMessageNotReadableException.class)
    @ResponseStatus(HttpStatus.UNPROCESSABLE_CONTENT)
    Map<String, List<ValidationError>> invalidBody(HttpMessageNotReadableException error) {
        List<Object> location = new ArrayList<>(List.of("body"));
        String message = "Expected a JSON request body matching the client API";
        if (error.getCause() instanceof JacksonException json) {
            for (JacksonException.Reference field : json.getPath()) {
                location.add(field.getPropertyName() == null ? field.getIndex() : field.getPropertyName());
            }
            if (json.getCause() instanceof IllegalArgumentException invalid) {
                message = invalid.getMessage();
            }
        }
        return Map.of("detail", List.of(new ValidationError(location, message, "value_error")));
    }

    @ExceptionHandler(MissingServletRequestParameterException.class)
    @ResponseStatus(HttpStatus.UNPROCESSABLE_CONTENT)
    Map<String, List<ValidationError>> missingQueryParameter(MissingServletRequestParameterException error) {
        return Map.of("detail", List.of(new ValidationError(List.of("query", error.getParameterName()),
                "Expected a non-empty query parameter", "value_error")));
    }

    private record ValidationError(List<Object> loc, String msg, String type) {}
}
