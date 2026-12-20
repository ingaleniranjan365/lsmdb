package com.vertx.http;

import com.lsmdb.exception.HardLimitBreachedException;
import com.lsmdb.exception.PayloadTooLargeException;
import com.lsmdb.service.LSMService;
import io.vertx.core.Vertx;
import io.vertx.ext.web.RoutingContext;
import lombok.extern.slf4j.Slf4j;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Optional;

import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static io.netty.handler.codec.http.HttpResponseStatus.INTERNAL_SERVER_ERROR;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;
import static io.netty.handler.codec.http.HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE;
import static io.netty.handler.codec.http.HttpResponseStatus.SERVICE_UNAVAILABLE;

@Slf4j
public class HttpHandler {

        private final LSMService lsmService;
        private final Vertx vertx;

        public HttpHandler(LSMService lsmService, Vertx vertx) {
                this.lsmService = lsmService;
                this.vertx = vertx;
        }

        public void handleUpdate(final RoutingContext context) {
                final var id = context.pathParam("id");
                final var timestamp = context.pathParam("timestamp");
                // TODO : Verify payload for present of timestamp and id
                final var payload = context.body().buffer();
                // insert() returns only once the write is in the WAL and the memtable; only then acknowledge.
                vertx.executeBlocking(
                        fut -> {
                                lsmService.insert(id, Instant.parse(timestamp), payload).join();
                                fut.complete();
                        },
                        false,
                        res -> {
                                if (res.succeeded()) {
                                        context.response().setStatusCode(OK.code()).end();
                                } else {
                                        log.error("Write failed for id {}", id, res.cause());
                                        context.fail(statusFor(res.cause()), res.cause());
                                }
                        }
                );
        }

        private static int statusFor(final Throwable cause) {
                if (cause instanceof PayloadTooLargeException) {
                        return REQUEST_ENTITY_TOO_LARGE.code();
                }
                if (cause instanceof HardLimitBreachedException) {
                        return SERVICE_UNAVAILABLE.code();
                }
                if (cause instanceof DateTimeParseException || cause instanceof IllegalArgumentException) {
                        return BAD_REQUEST.code();
                }
                return INTERNAL_SERVER_ERROR.code();
        }

        public void handleRead(final RoutingContext context) {
                final var id = context.pathParam("id");
                vertx.executeBlocking(
                        fut -> fut.complete(lsmService.getData(id)),
                        false,
                        res -> {
                                if (res.succeeded()) {
                                        final var data = Optional.ofNullable((String) res.result()).orElse("{}");
                                        context.response().putHeader("content-type", "application/json").end(data);
                                } else {
                                        log.error(res.cause().toString());
                                        context.response().setStatusCode(NOT_FOUND.code()).end();
                                }
                        }
                );
        }

}
