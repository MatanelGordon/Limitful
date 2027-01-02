// Names that belong to the reader's application in the examples of the React
// pages. They exist so that the examples type-check.
export {};

declare global {
  type User = Readonly<{ id: string; name: string }>;
  type Photo = Readonly<{ id: string; url: string }>;

  /** The reader's HTTP helpers. They reject for a response that is not 2xx. */
  function getJson<Value>(url: string, signal?: AbortSignal): Promise<Value>;
  function postJson<Value>(
    url: string,
    body: unknown,
    signal?: AbortSignal,
  ): Promise<Value>;
  function uploadFile(file: File, signal: AbortSignal): Promise<Photo>;
  function showError(message: string): void;
}
