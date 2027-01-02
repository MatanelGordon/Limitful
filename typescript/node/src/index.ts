/**
 * Closes Limitful resources when Node receives a process signal.
 *
 * @packageDocumentation
 */

export type {
  Closable,
  CloseOnSignalsOptions,
  CloseOnSignalsResources,
  ShutdownError,
} from "./close-on-signals.js";
export { closeOnSignals } from "./close-on-signals.js";
