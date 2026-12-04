package com.example.cdc.service;

/** «Ядовитое» сообщение: не парсится и не вылечится повтором — уходит в DLQ. */
public class PayloadParseException extends RuntimeException {

    public PayloadParseException(String message) {
        super(message);
    }

    public PayloadParseException(String message, Throwable cause) {
        super(message, cause);
    }
}
