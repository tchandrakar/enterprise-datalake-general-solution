package com.hilabs.lakehouse.control.exception

/**
 * Domain exceptions, ported from the Java `exception` package. They are plain
 * `RuntimeException`s thrown by services; [[JsonHttpErrorHandler]] maps each to
 * the matching HTTP status + stable `code` in the `ApiError` envelope.
 */

final class NotFoundException(message: String) extends RuntimeException(message)

final class BadRequestException(message: String, cause: Throwable = null)
    extends RuntimeException(message, cause)

final class QueryException(message: String, cause: Throwable = null)
    extends RuntimeException(message, cause)

/**
 * Thrown when a downstream system (Spark master, Kafka, Trino, producer-svc)
 * returns an error that isn't the user's fault.
 */
final class UpstreamException(val upstream: String, message: String, cause: Throwable = null)
    extends RuntimeException(message, cause)
