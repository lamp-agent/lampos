export class LamposError extends Error {
  readonly status: number;
  readonly code?: string;
  readonly details?: unknown;

  constructor(status: number, message: string, code?: string, details?: unknown) {
    super(message);
    this.name = "LamposError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}
