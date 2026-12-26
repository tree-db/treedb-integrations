/**
 * Error hierarchy for the TreeDB TypeScript/Node.js document service client.
 */

export interface ProtocolErrorOptions {
  statusCode?: number;
  responseBody?: string;
  nativeErrorCode?: number;
  retryable?: boolean;
  cause?: unknown;
}

export interface ServiceErrorOptions {
  statusCode?: number;
  responseBody?: string;
  cause?: unknown;
}

/** Base class for all TreeDB client errors. */
export class TreeDBClientError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** Raised when client configuration or local call arguments are invalid. */
export class TreeDBConfigError extends TreeDBClientError {}

/** Raised when a filter cannot be represented safely by the service. */
export class InvalidFilterError extends TreeDBClientError {}

/** Raised when the client cannot reach the TreeDB service or a socket fails. */
export class TreeDBTransportError extends TreeDBClientError {}

/** Raised when a TreeDB HTTP or native TDB1 request times out. */
export class TreeDBTimeoutError extends TreeDBTransportError {}

/**
 * Raised when a response or binary TDB1 frame violates the protocol contract,
 * or when a native TDB1 server returns an ERROR frame.
 */
export class TreeDBProtocolError extends TreeDBClientError {
  readonly statusCode?: number;
  readonly responseBody?: string;
  readonly nativeErrorCode?: number;
  readonly retryable?: boolean;

  constructor(message: string, options?: ProtocolErrorOptions) {
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.statusCode = options?.statusCode;
    this.responseBody = options?.responseBody;
    this.nativeErrorCode = options?.nativeErrorCode;
    this.retryable = options?.retryable;
  }
}

/** Base class for structured errors returned by the TreeDB document service. */
export class TreeDBServiceError extends TreeDBClientError {
  readonly code: string;
  readonly serverMessage: string;
  readonly statusCode?: number;
  readonly responseBody?: string;

  constructor(code: string, message: string, options?: ServiceErrorOptions) {
    super(message ? `${code}: ${message}` : code, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.code = code;
    this.serverMessage = message;
    this.statusCode = options?.statusCode;
    this.responseBody = options?.responseBody;
  }
}

export class InvalidRequestError extends TreeDBServiceError {
  static readonly CODE = "invalid_request";
}

export class MalformedJSONError extends TreeDBServiceError {
  static readonly CODE = "malformed_json";
}

export class IndexNotFoundError extends TreeDBServiceError {
  static readonly CODE = "index_not_found";
}

export class IndexUnavailableError extends TreeDBServiceError {
  static readonly CODE = "index_unavailable";
}

export class IndexStaleError extends TreeDBServiceError {
  static readonly CODE = "index_stale";
}

export class SnapshotMismatchError extends TreeDBServiceError {
  static readonly CODE = "snapshot_mismatch";
}

export class ConflictError extends TreeDBServiceError {
  static readonly CODE = "conflict";
}

export class UnsupportedError extends TreeDBServiceError {
  static readonly CODE = "unsupported";
}

export class CommitAmbiguousError extends TreeDBServiceError {
  static readonly CODE = "commit_ambiguous";
}

export class RecoveryRequiredError extends TreeDBServiceError {
  static readonly CODE = "recovery_required";
}

export class InternalServiceError extends TreeDBServiceError {
  static readonly CODE = "internal";
}

type ServiceErrorConstructor = new (
  code: string,
  message: string,
  options?: ServiceErrorOptions,
) => TreeDBServiceError;

export const ERROR_CLASS_BY_CODE: Readonly<Record<string, ServiceErrorConstructor>> = {
  [InvalidRequestError.CODE]: InvalidRequestError,
  [MalformedJSONError.CODE]: MalformedJSONError,
  [IndexNotFoundError.CODE]: IndexNotFoundError,
  [IndexUnavailableError.CODE]: IndexUnavailableError,
  [IndexStaleError.CODE]: IndexStaleError,
  [SnapshotMismatchError.CODE]: SnapshotMismatchError,
  [ConflictError.CODE]: ConflictError,
  [UnsupportedError.CODE]: UnsupportedError,
  [CommitAmbiguousError.CODE]: CommitAmbiguousError,
  [RecoveryRequiredError.CODE]: RecoveryRequiredError,
  [InternalServiceError.CODE]: InternalServiceError,
};

/** Build the narrowest TreeDBServiceError subclass for a service error code. */
export function serviceErrorFromCode(
  code: string,
  message: string,
  options?: ServiceErrorOptions,
): TreeDBServiceError {
  const Ctor = Object.hasOwn(ERROR_CLASS_BY_CODE, code)
    ? ERROR_CLASS_BY_CODE[code]
    : TreeDBServiceError;
  return new Ctor(code, message, options);
}
