// Resolves after `ms`: a backoff's or a poll's pause.
export const sleep = (ms: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, ms));
